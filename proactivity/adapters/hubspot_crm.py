"""HubSpot CRM v3 source adapter, standard library only (#48).

Authenticates with a HubSpot Private App access token / service key
(`Authorization: Bearer <token>`) read from an environment variable
(`token_env`, default `"HUBSPOT_ACCESS_TOKEN"`).

Supports deals, tasks, and optional tickets for both change polling
(`poll`) and look-ahead (`upcoming`: approaching deal close dates and
open HubSpot tasks), plus per-record verification (`fetch`).
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, tzinfo
from typing import Any, Optional
from zoneinfo import ZoneInfo

from .base import Item, SourceAdapter, SourceUnavailable

_OBJECT_PROPS: dict[str, list[str]] = {
    "deals": [
        "dealname", "dealstage", "amount", "closedate",
        "hs_is_closed", "hs_is_closed_won",
        "hs_lastmodifieddate", "hubspot_owner_id",
    ],
    "tasks": [
        "hs_task_subject", "hs_task_body", "hs_task_status",
        "hs_task_priority", "hs_timestamp",
        "hs_lastmodifieddate", "hubspot_owner_id",
    ],
    "tickets": [
        "subject", "content", "hs_pipeline_stage", "hs_ticket_priority",
        "hs_lastmodifieddate", "hubspot_owner_id",
    ],
}

_OBJECT_KINDS: dict[str, str] = {
    "deals": "deal",
    "tasks": "task",
    "tickets": "ticket",
}

_DEFAULT_CLOSED_STAGES = frozenset({"closedwon", "closedlost"})


def _resolve_tz(tz: Optional[tzinfo | str] = None) -> tzinfo:
    if isinstance(tz, str) and tz.strip():
        try:
            return ZoneInfo(tz.strip())
        except Exception:
            pass
    if isinstance(tz, tzinfo):
        return tz
    return datetime.now().astimezone().tzinfo


def _parse_hs_ts_range(value: Any, tz: Optional[tzinfo | str] = None
                       ) -> Optional[tuple[float, float]]:
    """Parse HubSpot timestamps (epoch ms, ISO datetime, or YYYY-MM-DD)
    into `(start_ts, end_ts)` in seconds using local/configured tz."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        ts = float(value)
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


def _parse_hs_ts(value: Any, tz: Optional[tzinfo | str] = None) -> Optional[float]:
    rng = _parse_hs_ts_range(value, tz=tz)
    return None if rng is None else rng[0]


class HubSpotAdapter(SourceAdapter):
    name = "hubspot"

    def __init__(self, settings: dict):
        self.token_env = str(
            settings.get("token_env", "HUBSPOT_ACCESS_TOKEN"))
        self.base_url = str(
            settings.get("base_url", "https://api.hubapi.com")).rstrip("/")
        raw_objs = settings.get("objects") or ["deals", "tasks"]
        self.objects = [
            str(o).strip().lower() for o in raw_objs
            if str(o).strip().lower() in _OBJECT_PROPS
        ] or ["deals", "tasks"]
        self.owner_id = str(settings.get("owner_id") or "").strip() or None
        raw_closed = settings.get("closed_deal_stages")
        self.closed_deal_stages = frozenset(
            str(s).strip().lower() for s in raw_closed if str(s).strip()
        ) if raw_closed is not None else _DEFAULT_CLOSED_STAGES
        self.tz = settings.get("timezone")
        # Test seam: callable(method, path, body_dict_or_none) -> parsed JSON dict.
        self._request = settings.get("_request")
        self._owner_cache: dict[str, str] = {}
        self._owners_failed = False
        self._owners_retry_at = 0.0

    def coverage(self, live: bool = False) -> Optional[dict]:
        owner = (f"owned by owner {self.owner_id}" if self.owner_id
                 else "for all owners")
        others = sorted(set(_OBJECT_PROPS) - set(self.objects))
        cannot = "conversations and email about these records"
        if others:
            cannot = f"{', '.join(others)}, and {cannot}"
        return {"sees": f"{', '.join(self.objects)} {owner}",
                "cannot_see": cannot}

    def estimated_calls_per_look(self) -> str:
        n = len(self.objects)
        return f"~{n}-{2 * n} search + 1 get/verified item"

    def _api(self, method: str, path: str,
             body: Optional[dict[str, Any]] = None) -> Optional[dict]:
        if self._request is not None:
            try:
                return self._request(method, path, body)
            except SourceUnavailable:
                raise
            except Exception as exc:
                raise SourceUnavailable(
                    f"HubSpot {method} {path} failed: {exc}") from exc

        token = os.environ.get(self.token_env)
        if not token:
            raise SourceUnavailable(
                f"environment variable {self.token_env} is not set")
        url = f"{self.base_url}{path}"
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            url, data=data, headers=headers, method=method)
        req.add_unredirected_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
            return json.loads(raw) if raw.strip() else {}
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            if exc.code == 429:
                raise SourceUnavailable(
                    "HubSpot rate limited (429)") from exc
            raise SourceUnavailable(
                f"HubSpot HTTP {exc.code} on {method} {path}") from exc
        except Exception as exc:
            raise SourceUnavailable(
                f"HubSpot {method} {path} failed: {exc}") from exc

    def _record_to_item(self, obj_type: str, rec: dict) -> Optional[Item]:
        if not isinstance(rec, dict) or rec.get("archived"):
            return None
        rid = str(rec.get("id") or "").strip()
        if not rid:
            return None
        props = rec.get("properties") or {}
        mod_ts = _parse_hs_ts(
            props.get("hs_lastmodifieddate") or rec.get("updatedAt"),
            tz=self.tz,
        ) or 0.0

        if obj_type == "deals":
            close_ts = _parse_hs_ts(props.get("closedate"), tz=self.tz)
            payload: dict[str, Any] = {
                "object": "deals",
                "title": str(props.get("dealname") or ""),
                "stage": str(props.get("dealstage") or ""),
                "amount": props.get("amount"),
                "closedate": props.get("closedate"),
            }
            if close_ts is not None:
                payload["starts_at"] = close_ts
        elif obj_type == "tasks":
            due_ts = _parse_hs_ts(props.get("hs_timestamp"), tz=self.tz)
            payload = {
                "object": "tasks",
                "title": str(props.get("hs_task_subject") or ""),
                "body": str(props.get("hs_task_body") or ""),
                "status": str(props.get("hs_task_status") or ""),
                "priority": str(props.get("hs_task_priority") or ""),
                "due": props.get("hs_timestamp"),
            }
            if due_ts is not None:
                payload["starts_at"] = due_ts
        else:
            payload = {
                "object": obj_type,
                "title": str(props.get("subject") or ""),
                "body": str(props.get("content") or ""),
                "stage": str(props.get("hs_pipeline_stage") or ""),
                "priority": str(props.get("hs_ticket_priority") or ""),
            }

        owner_id = str(props.get("hubspot_owner_id") or "").strip()
        if owner_id:
            # Issue #58: who owns the record, for People matching.
            payload["owner_id"] = owner_id
            payload["owner_name"] = self._owner_name(owner_id)
        return Item(
            source=self.name,
            source_id=f"{obj_type}:{rid}",
            timestamp=float(mod_ts),
            kind=_OBJECT_KINDS.get(obj_type, "crm"),
            payload=payload,
        )

    _OWNER_RETRY_SECONDS = 600.0

    def _owner_name(self, owner_id: str) -> str:
        """Cached owner display name (GET /crm/v3/owners/{id}). Falls
        back to the id when the lookup is unavailable. A missing scope
        or bad token stops lookups for the life of the process; a
        transient error is retried after 10 minutes, and the id
        fallback is not cached so the real name can replace it."""
        if owner_id in self._owner_cache:
            return self._owner_cache[owner_id]
        if self._owners_failed or time.time() < self._owners_retry_at:
            return owner_id
        try:
            data = self._api("GET", f"/crm/v3/owners/{owner_id}")
        except SourceUnavailable as exc:
            from ..health import classify_error
            if classify_error(exc)[0] == "auth":
                self._owners_failed = True
            else:
                self._owners_retry_at = \
                    time.time() + self._OWNER_RETRY_SECONDS
            return owner_id
        name = owner_id
        if isinstance(data, dict):
            full = " ".join(p for p in (
                str(data.get("firstName") or "").strip(),
                str(data.get("lastName") or "").strip()) if p)
            name = full or str(data.get("email") or owner_id)
        self._owner_cache[owner_id] = name
        return name

    def _owner_filter(self) -> list[dict]:
        if not self.owner_id:
            return []
        return [{
            "propertyName": "hubspot_owner_id",
            "operator": "EQ",
            "value": self.owner_id,
        }]

    def poll(self, since: float) -> list[Item]:
        since_ms = str(int(float(since) * 1000))
        items: list[Item] = []
        for obj_type in self.objects:
            filters = [{
                "propertyName": "hs_lastmodifieddate",
                "operator": "GT",
                "value": since_ms,
            }] + self._owner_filter()
            body = {
                "filterGroups": [{"filters": filters}],
                "properties": _OBJECT_PROPS[obj_type],
                "sorts": [{"propertyName": "hs_lastmodifieddate",
                           "direction": "ASCENDING"}],
                "limit": 100,
            }
            data = self._api(
                "POST", f"/crm/v3/objects/{obj_type}/search", body) or {}
            for rec in data.get("results") or []:
                item = self._record_to_item(obj_type, rec)
                if item is not None and item.timestamp > since:
                    items.append(item)
        return items

    def upcoming(self, window_start: float, window_end: float) -> list[Item]:
        """Approaching open deal close dates and due HubSpot tasks (#34, #48)."""
        # Pad server search by 1 day on the left so local-TZ date-only
        # values covering today are never filtered out server-side.
        search_start_ms = str(int((window_start - 86400.0) * 1000))
        search_end_ms = str(int((window_end + 86400.0) * 1000))
        items: list[Item] = []

        for obj_type in self.objects:
            if obj_type == "deals":
                date_prop = "closedate"
            elif obj_type == "tasks":
                date_prop = "hs_timestamp"
            else:
                continue
            filters = [{
                "propertyName": date_prop,
                "operator": "BETWEEN",
                "value": search_start_ms,
                "highValue": search_end_ms,
            }] + self._owner_filter()
            if obj_type == "deals":
                filters.append({
                    "propertyName": "hs_is_closed",
                    "operator": "NEQ",
                    "value": "true",
                })
            elif obj_type == "tasks":
                filters.append({
                    "propertyName": "hs_task_status",
                    "operator": "NEQ",
                    "value": "COMPLETED",
                })
            body = {
                "filterGroups": [{"filters": filters}],
                "properties": _OBJECT_PROPS[obj_type],
                "limit": 100,
            }
            data = self._api(
                "POST", f"/crm/v3/objects/{obj_type}/search", body) or {}
            for rec in data.get("results") or []:
                props = rec.get("properties") or {}
                if obj_type == "deals":
                    if str(props.get("hs_is_closed") or "").strip().lower() == "true" \
                            or str(props.get("hs_is_closed_won") or "").strip().lower() == "true":
                        continue
                    stage = str(props.get("dealstage") or "").strip().lower()
                    if stage in self.closed_deal_stages:
                        continue
                elif obj_type == "tasks":
                    st = str(props.get("hs_task_status") or "").strip().upper()
                    if st == "COMPLETED":
                        continue
                rng = _parse_hs_ts_range(props.get(date_prop), tz=self.tz)
                if rng is None:
                    continue
                lo, hi = rng
                if hi < window_start or lo > window_end:
                    continue
                item = self._record_to_item(obj_type, rec)
                if item is not None:
                    items.append(item)
        return items

    def fetch(self, source_id: str) -> Optional[Item]:
        if ":" not in source_id:
            return None
        obj_type, rid = source_id.split(":", 1)
        obj_type = obj_type.strip().lower()
        if obj_type not in _OBJECT_PROPS or not rid.strip():
            return None
        props_qs = urllib.parse.urlencode(
            {"properties": ",".join(_OBJECT_PROPS[obj_type])})
        data = self._api(
            "GET", f"/crm/v3/objects/{obj_type}/{rid.strip()}?{props_qs}")
        if data is None:
            return None
        return self._record_to_item(obj_type, data)
