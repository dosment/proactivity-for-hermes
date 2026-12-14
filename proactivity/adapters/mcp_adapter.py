"""Source adapters backed by Hermes's existing connectors (issues #40, #43-#46).

Two thin adapters share one mapping engine:
  McpAdapter   calls `ctx.call_mcp(server, tool, args)` (requires the
               server to be listed under
               `plugins.entries.proactivity.mcp_allowlist` in Hermes's
               config.yaml).
  ToolAdapter  calls `ctx.dispatch_tool(tool, args)` so native Hermes
               plugins (such as the bundled `google` plugin) can also
               feed proactivity looks without duplicate credentials.

Both implement poll(since), fetch(source_id), upcoming(start, end), and
optional fingerprint() with declarative dotted-path field mappings,
local-timezone date-only overlap (#43), configurable nested status
filtering (#45), batch verification caching, and max_items caps (#46).
"""

from __future__ import annotations

import hashlib
import json
import time
from datetime import datetime, timedelta, timezone, tzinfo
from typing import Any, Callable, Optional
from zoneinfo import ZoneInfo

from .base import Item, SourceAdapter, SourceUnavailable

_FETCH_CACHE_SECONDS = 60.0
_DEFAULT_DONE_VALUES = frozenset({"cancelled", "canceled", "done", "completed"})
_CANCELLED_VALUES = frozenset({"cancelled", "canceled"})


def _resolve_tz(tz: Optional[tzinfo | str] = None) -> tzinfo:
    if isinstance(tz, str) and tz.strip():
        try:
            return ZoneInfo(tz.strip())
        except Exception:
            pass
    if isinstance(tz, tzinfo):
        return tz
    return datetime.now().astimezone().tzinfo


def _extract_path(obj: Any, path: Any) -> Any:
    """Resolve a dotted path (or list of fallback paths) inside a dict."""
    if path is None:
        return None
    if isinstance(path, (list, tuple)):
        for candidate in path:
            val = _extract_path(obj, candidate)
            if val is not None:
                return val
        return None
    cur = obj
    for part in str(path).split("."):
        if not part:
            continue
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return None
    return cur


def _parse_ts_range(value: Any, tz: Optional[tzinfo | str] = None
                    ) -> Optional[tuple[float, float]]:
    """Parse an epoch number, ISO datetime, or date-only YYYY-MM-DD into
    a `(start_ts, end_ts)` range in local/configured timezone (#43).

    Date-only values span the entire local day `[00:00 local, next_day
    00:00 local)`, so items due today match a morning look in non-UTC
    timezones. Floating datetimes resolve in local/configured tz;
    offset/Z-aware datetimes keep their explicit offset.
    """
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        ts = float(value)
        # Heuristic: HubSpot/Gmail internalDate often arrive in epoch ms.
        if ts > 1e12:
            ts = ts / 1000.0
        return ts, ts
    raw = str(value).strip()
    if not raw:
        return None
    try:
        ts = float(raw)
        if ts > 1e12:
            ts = ts / 1000.0
        return ts, ts
    except ValueError:
        pass
    local_tz = _resolve_tz(tz)
    try:
        if "T" in raw or " " in raw:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=local_tz)
            ts = dt.timestamp()
            return ts, ts
        start_dt = datetime.fromisoformat(raw).replace(tzinfo=local_tz)
        end_dt = start_dt + timedelta(days=1)
        return start_dt.timestamp(), end_dt.timestamp()
    except ValueError:
        return None


def _parse_ts(value: Any, tz: Optional[tzinfo | str] = None) -> Optional[float]:
    rng = _parse_ts_range(value, tz=tz)
    return None if rng is None else rng[0]


def _iso_utc(ts: float) -> str:
    return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ")


def _unwrap_response(raw: Any) -> Any:
    """Unwrap Hermes call_mcp envelopes (`{"ok": True, "data": ...}`) or
    JSON tool strings into plain Python structures."""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError as exc:
            raise SourceUnavailable(
                f"connector returned non-JSON text: {exc}") from exc
    if isinstance(raw, dict):
        if raw.get("ok") is False or raw.get("success") is False:
            raise SourceUnavailable(
                str(raw.get("error") or "connector call failed"))
        if "error" in raw and raw["error"]:
            raise SourceUnavailable(str(raw["error"]))
        if "data" in raw and ("ok" in raw or "truncated" in raw):
            data = raw["data"]
            if isinstance(data, str):
                try:
                    return json.loads(data)
                except ValueError:
                    return data
            return data
        if "result" in raw and len(raw) <= 2:
            return raw["result"]
    return raw


class _MappedConnectorAdapter(SourceAdapter):
    """Shared declarative mapping logic for MCP and native Hermes tool
    adapters."""

    def __init__(self, name: str, settings: dict,
                 invoker: Callable[[str, dict], Any],
                 tz: Optional[tzinfo | str] = None):
        self.name = name
        self.settings = dict(settings)
        self._invoke = invoker
        self.tz = settings.get("timezone") or tz
        self.kind = str(settings.get("kind", "item"))
        self.list_tool = str(settings.get("list_tool", ""))
        self.list_args = dict(settings.get("list_args") or {})
        self.since_arg = settings.get("since_arg")
        self.since_format = str(settings.get("since_format", "iso"))
        self.get_tool = settings.get("get_tool")
        self.get_id_arg = str(settings.get("get_id_arg", "id"))
        self.get_args = dict(settings.get("get_args") or {})
        self.upcoming_tool = settings.get("upcoming_tool") or self.list_tool
        self.upcoming_args = dict(
            settings.get("upcoming_args") or self.list_args)
        self.upcoming_start_arg = settings.get("upcoming_start_arg")
        self.upcoming_end_arg = settings.get("upcoming_end_arg")
        self.monitor_tool = settings.get("monitor_tool")
        self.monitor_args = dict(
            settings.get("monitor_args") or self.list_args)
        self.urgent_monitor = bool(
            settings.get("urgent_monitor", bool(self.monitor_tool)))
        self.items_path = settings.get("items_path", "items")
        self.fields = dict(settings.get("fields") or {})
        self.id_field = self.fields.get("id", "id")
        self.timestamp_field = self.fields.get(
            "timestamp", ["updated", "updated_at", "modified", "date"])
        self.starts_at_field = self.fields.get(
            "starts_at", ["start.dateTime", "start.date", "starts_at", "due"])
        self.ends_at_field = self.fields.get(
            "ends_at", ["end.dateTime", "end.date", "ends_at"])
        self.status_field = self.fields.get("status", "status")
        raw_done = settings.get("done_values")
        if raw_done is not None:
            self.done_values = frozenset(
                str(v).strip().lower() for v in raw_done if str(v).strip())
        else:
            self.done_values = _DEFAULT_DONE_VALUES
        raw_max = settings.get("max_items")
        try:
            self.max_items: Optional[int] = (
                max(1, int(raw_max)) if raw_max is not None else None
            )
        except (TypeError, ValueError):
            self.max_items = None
        self.last_overflow: int = 0
        self._fetch_cache: Optional[tuple[float, list[dict]]] = None
        self.payload_fields = {
            k: v for k, v in self.fields.items()
            if k not in ("id", "timestamp", "starts_at", "ends_at", "status")
        }

    def _coverage_origin(self) -> str:
        return f"the {self.list_tool!r} tool"

    def coverage(self, live: bool = False) -> Optional[dict]:
        sees = f"what {self._coverage_origin()} returns"
        if self.list_args:
            sees += " with " + ", ".join(
                f"{k}={v}" for k, v in sorted(self.list_args.items()))
        return {"sees": sees,
                "cannot_see": "anything that tool does not return"}

    def estimated_calls_per_look(self) -> str:
        """Approximate connector API calls per scheduled look (#46)."""
        base = "1 list"
        if self.upcoming_start_arg or self.kind in ("event", "task"):
            base = "1-2 list"
        if self.get_tool:
            return f"{base} + 1 get/verified item"
        return f"{base} (batched verification)"

    def _call(self, tool: str, args: dict) -> Any:
        if not tool:
            raise SourceUnavailable(
                f"adapter {self.name!r} has no tool configured")
        try:
            raw = self._invoke(tool, args)
        except SourceUnavailable:
            raise
        except Exception as exc:
            raise SourceUnavailable(
                f"adapter {self.name!r} call {tool!r} failed: {exc}") from exc
        return _unwrap_response(raw)

    def _extract_records(self, data: Any) -> list[dict]:
        if isinstance(data, list):
            return [r for r in data if isinstance(r, dict)]
        if isinstance(data, dict):
            if self.items_path:
                found = _extract_path(data, self.items_path)
                if isinstance(found, list):
                    return [r for r in found if isinstance(r, dict)]
            for fallback in ("items", "events", "messages", "tasks",
                             "issues", "results"):
                val = data.get(fallback)
                if isinstance(val, list):
                    return [r for r in val if isinstance(r, dict)]
        return []

    def _extract_status(self, rec: dict) -> Optional[str]:
        val = _extract_path(rec, self.status_field)
        if val is None:
            return None
        s = str(val).strip()
        return s if s else None

    def _record_to_item(self, rec: dict) -> Optional[Item]:
        raw_id = _extract_path(rec, self.id_field)
        if raw_id is None or str(raw_id).strip() == "":
            return None
        ts = _parse_ts(_extract_path(rec, self.timestamp_field), tz=self.tz)
        starts_ts = _parse_ts(
            _extract_path(rec, self.starts_at_field), tz=self.tz)
        ends_ts = _parse_ts(
            _extract_path(rec, self.ends_at_field), tz=self.tz)
        if ts is None:
            ts = starts_ts if starts_ts is not None else time.time()
        payload: dict[str, Any] = {}
        if self.payload_fields:
            for out_key, path in self.payload_fields.items():
                val = _extract_path(rec, path)
                if val is not None:
                    payload[out_key] = val
        else:
            for key in ("summary", "title", "subject", "description",
                        "snippet", "from", "due"):
                if key in rec and rec[key] is not None:
                    payload[key] = rec[key]
        status = self._extract_status(rec)
        if status is not None:
            payload["status"] = status
        if starts_ts is not None:
            payload["starts_at"] = starts_ts
        if ends_ts is not None:
            payload["ends_at"] = ends_ts
        return Item(
            source=self.name,
            source_id=str(raw_id),
            timestamp=float(ts),
            kind=self.kind,
            payload=payload,
        )

    def _apply_cap(self, items: list[Item]) -> list[Item]:
        if self.max_items is not None and len(items) > self.max_items:
            ordered = sorted(items, key=lambda i: i.timestamp, reverse=True)
            self.last_overflow += len(ordered) - self.max_items
            return ordered[:self.max_items]
        return items

    def poll(self, since: float) -> list[Item]:
        # Invalidate batch-verification cache on every fresh poll (#46).
        self._fetch_cache = None
        self.last_overflow = 0
        args = dict(self.list_args)
        if self.since_arg:
            args[self.since_arg] = (
                _iso_utc(since) if self.since_format == "iso" else float(since)
            )
        data = self._call(self.list_tool, args)
        out: list[Item] = []
        for rec in self._extract_records(data):
            item = self._record_to_item(rec)
            if item is not None and item.timestamp > since:
                out.append(item)
        return self._apply_cap(out)

    def _batch_list_records(self) -> list[dict]:
        """Single cached list_tool call per verification pass when
        get_tool is not configured (#46)."""
        now = time.time()
        if self._fetch_cache is not None \
                and now - self._fetch_cache[0] < _FETCH_CACHE_SECONDS:
            return self._fetch_cache[1]
        data = self._call(self.list_tool, dict(self.list_args))
        records = self._extract_records(data)
        self._fetch_cache = (now, records)
        return records

    def fetch(self, source_id: str) -> Optional[Item]:
        if self.get_tool:
            args = dict(self.get_args)
            args[self.get_id_arg] = source_id
            try:
                data = self._call(self.get_tool, args)
            except SourceUnavailable as exc:
                msg = str(exc).lower()
                if "not found" in msg or "404" in msg:
                    return None
                raise
            if data is None:
                return None
            if isinstance(data, dict):
                status = (self._extract_status(data) or "").lower()
                if status in _CANCELLED_VALUES:
                    return None
                item = self._record_to_item(data)
                if item is not None:
                    return item
            return None
        # Batched fallback when no get_tool is configured (#46).
        for rec in self._batch_list_records():
            item = self._record_to_item(rec)
            if item is not None and item.source_id == source_id:
                status = (self._extract_status(rec) or "").lower()
                if status in _CANCELLED_VALUES:
                    return None
                return item
        return None

    def upcoming(self, window_start: float, window_end: float) -> list[Item]:
        if not self.upcoming_start_arg and self.kind not in ("event", "task"):
            return []
        self._fetch_cache = None
        args = dict(self.upcoming_args)
        if self.upcoming_start_arg:
            args[self.upcoming_start_arg] = (
                _iso_utc(window_start) if self.since_format == "iso"
                else float(window_start)
            )
        if self.upcoming_end_arg:
            args[self.upcoming_end_arg] = (
                _iso_utc(window_end) if self.since_format == "iso"
                else float(window_end)
            )
        data = self._call(self.upcoming_tool, args)
        out: list[Item] = []
        for rec in self._extract_records(data):
            status = (self._extract_status(rec) or "").lower()
            if status and status in self.done_values:
                continue
            raw_starts = _extract_path(rec, self.starts_at_field)
            rng = _parse_ts_range(raw_starts, tz=self.tz)
            if rng is None:
                continue
            starts_lo, starts_hi = rng
            if starts_hi < window_start or starts_lo > window_end:
                continue
            item = self._record_to_item(rec)
            if item is not None:
                out.append(item)
        return self._apply_cap(out)

    def fingerprint(self) -> Optional[str]:
        """Cheap deterministic fingerprint for urgent-lane monitoring
        (#44). Uses `monitor_tool` if configured, else `list_tool`."""
        tool = self.monitor_tool or self.list_tool
        if not tool:
            return None
        args = dict(self.monitor_args) if self.monitor_tool \
            else dict(self.list_args)
        data = self._call(tool, args)
        records = self._extract_records(data)
        if records:
            tokens = []
            for rec in records:
                item = self._record_to_item(rec)
                if item is not None:
                    tokens.append(
                        f"{item.source_id}:{item.content_hash()[:12]}")
            if not tokens:
                return ""
            tokens.sort()
            digest = hashlib.sha256("\n".join(tokens).encode()).hexdigest()
            return digest[:16]
        canonical = json.dumps(data, sort_keys=True, default=str)
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]


class McpAdapter(_MappedConnectorAdapter):
    """Adapter backed by `ctx.call_mcp(server, tool, args)` (issue #40)."""

    def __init__(self, name: str, settings: dict, ctx=None,
                 tz: Optional[tzinfo | str] = None):
        self.server = str(settings["server"])
        call_mcp = settings.get("_call_mcp")
        if call_mcp is None and ctx is not None:
            call_mcp = getattr(ctx, "call_mcp", None)
        timeout = float(settings.get("timeout", 30.0))

        def _invoke(tool: str, args: dict) -> Any:
            if call_mcp is None:
                raise SourceUnavailable(
                    f"MCP adapter {name!r} has no Hermes ctx.call_mcp")
            try:
                return call_mcp(self.server, tool, args, timeout=timeout)
            except TypeError:
                return call_mcp(self.server, tool, args)

        super().__init__(name=name, settings=settings, invoker=_invoke, tz=tz)

    def _coverage_origin(self) -> str:
        return f"the {self.list_tool!r} tool on MCP server {self.server!r}"


class ToolAdapter(_MappedConnectorAdapter):
    """Adapter backed by `ctx.dispatch_tool(tool, args)` for native
    Hermes plugins such as the bundled `google` plugin (issue #40)."""

    def __init__(self, name: str, settings: dict, ctx=None,
                 tz: Optional[tzinfo | str] = None):
        dispatch = settings.get("_dispatch_tool")
        if dispatch is None and ctx is not None:
            dispatch = getattr(ctx, "dispatch_tool", None)

        def _invoke(tool: str, args: dict) -> Any:
            if dispatch is None:
                raise SourceUnavailable(
                    f"tool adapter {name!r} has no Hermes ctx.dispatch_tool")
            return dispatch(tool, args)

        super().__init__(name=name, settings=settings, invoker=_invoke, tz=tz)
