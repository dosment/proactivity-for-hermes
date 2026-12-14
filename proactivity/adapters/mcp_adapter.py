"""Source adapters backed by Hermes's existing connectors (issue #40).

Two thin adapters share one mapping engine:
  McpAdapter   calls `ctx.call_mcp(server, tool, args)` (requires the
               server to be listed under
               `plugins.entries.proactivity.mcp_allowlist` in Hermes's
               config.yaml).
  ToolAdapter  calls `ctx.dispatch_tool(tool, args)` so native Hermes
               plugins (such as the bundled `google` plugin) can also
               feed proactivity looks without duplicate credentials.

Both implement poll(since), fetch(source_id), and upcoming(start, end)
with declarative dotted-path field mappings in config.json.
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from typing import Any, Callable, Optional

from .base import Item, SourceAdapter, SourceUnavailable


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


def _parse_ts(value: Any) -> Optional[float]:
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return float(value)
    raw = str(value).strip()
    if not raw:
        return None
    try:
        return float(raw)
    except ValueError:
        pass
    try:
        if "T" in raw or " " in raw:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        dt = datetime.fromisoformat(raw).replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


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
                 invoker: Callable[[str, dict], Any]):
        self.name = name
        self.settings = dict(settings)
        self._invoke = invoker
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
        self.items_path = settings.get("items_path", "items")
        self.fields = dict(settings.get("fields") or {})
        self.id_field = self.fields.get("id", "id")
        self.timestamp_field = self.fields.get(
            "timestamp", ["updated", "updated_at", "modified", "date"])
        self.starts_at_field = self.fields.get(
            "starts_at", ["start.dateTime", "start.date", "starts_at", "due"])
        self.ends_at_field = self.fields.get(
            "ends_at", ["end.dateTime", "end.date", "ends_at"])
        self.payload_fields = {
            k: v for k, v in self.fields.items()
            if k not in ("id", "timestamp", "starts_at", "ends_at")
        }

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
            for fallback in ("items", "events", "messages", "tasks", "results"):
                val = data.get(fallback)
                if isinstance(val, list):
                    return [r for r in val if isinstance(r, dict)]
        return []

    def _record_to_item(self, rec: dict) -> Optional[Item]:
        raw_id = _extract_path(rec, self.id_field)
        if raw_id is None or str(raw_id).strip() == "":
            return None
        ts = _parse_ts(_extract_path(rec, self.timestamp_field))
        starts_ts = _parse_ts(_extract_path(rec, self.starts_at_field))
        ends_ts = _parse_ts(_extract_path(rec, self.ends_at_field))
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
                        "snippet", "from", "status", "due"):
                if key in rec and rec[key] is not None:
                    payload[key] = rec[key]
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

    def poll(self, since: float) -> list[Item]:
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
        return out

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
                if str(data.get("status", "")).lower() == "cancelled":
                    return None
                item = self._record_to_item(data)
                if item is not None:
                    return item
            return None
        # Fallback when no get_tool is configured: scan list_tool.
        data = self._call(self.list_tool, dict(self.list_args))
        for rec in self._extract_records(data):
            item = self._record_to_item(rec)
            if item is not None and item.source_id == source_id:
                if str(rec.get("status", "")).lower() == "cancelled":
                    return None
                return item
        return None

    def upcoming(self, window_start: float, window_end: float) -> list[Item]:
        if not self.upcoming_start_arg and self.kind not in ("event", "task"):
            return []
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
            if str(rec.get("status", "")).lower() in (
                    "cancelled", "canceled", "done", "completed"):
                continue
            item = self._record_to_item(rec)
            if item is None:
                continue
            starts = item.payload.get("starts_at")
            if starts is not None and window_start <= float(starts) <= window_end:
                out.append(item)
        return out


class McpAdapter(_MappedConnectorAdapter):
    """Adapter backed by `ctx.call_mcp(server, tool, args)` (issue #40)."""

    def __init__(self, name: str, settings: dict, ctx=None):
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

        super().__init__(name=name, settings=settings, invoker=_invoke)


class ToolAdapter(_MappedConnectorAdapter):
    """Adapter backed by `ctx.dispatch_tool(tool, args)` for native
    Hermes plugins such as the bundled `google` plugin (issue #40)."""

    def __init__(self, name: str, settings: dict, ctx=None):
        dispatch = settings.get("_dispatch_tool")
        if dispatch is None and ctx is not None:
            dispatch = getattr(ctx, "dispatch_tool", None)

        def _invoke(tool: str, args: dict) -> Any:
            if dispatch is None:
                raise SourceUnavailable(
                    f"tool adapter {name!r} has no Hermes ctx.dispatch_tool")
            return dispatch(tool, args)

        super().__init__(name=name, settings=settings, invoker=_invoke)
