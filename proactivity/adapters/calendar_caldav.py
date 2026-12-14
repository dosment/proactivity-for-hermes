"""Calendar adapter over CalDAV, standard library only.

No third-party CalDAV client is bundled: the adapter issues one REPORT
request with a calendar-query time-range filter via urllib, then parses
the returned iCalendar data with a small built-in parser covering the
VEVENT fields the plugin needs (UID, SUMMARY, DTSTART, DTEND, DTSTAMP,
LAST-MODIFIED, DESCRIPTION, RECURRENCE-ID). That covers mainstream
CalDAV servers (Nextcloud, Radicale, iCloud, Fastmail). Servers needing
discovery or sync-token flows are out of scope for this reference
backend; installs can implement the same poll/fetch interface with a
fuller client.

Config (under adapters.calendar in config.json):
  url: full calendar collection URL
  username
  password_env: name of the environment variable holding the password

poll(since) queries a window from (since - 7 days) to (+370 days) and
returns events whose LAST-MODIFIED (or DTSTAMP, when a server omits
LAST-MODIFIED) is after the watermark.

Parser notes (issues #14 and #23):
  * Nested components (VALARM and friends) are tracked by depth, so a
    reminder's DESCRIPTION can never overwrite the event's own fields.
  * Text values are unescaped (\\n, \\,, \\;) back to plain text.
  * DTSTART with a TZID is read in that zone (via zoneinfo), not the
    host's. Floating times and plain dates are read as UTC so results
    do not depend on the host either.
  * A recurring occurrence (RECURRENCE-ID) gets its own item id,
    uid#recurrence-id, so an override never collides with its master.
  * DTSTAMP is deliberately not part of the item payload, so servers
    that regenerate it on every fetch (Google does) do not make the
    content hash flap; it only feeds the changed-since poll filter.
  * fetch() reuses one cached calendar query per minute instead of
    downloading two years of calendar per evidence item; poll()
    invalidates that cache, so a verification pass never reads a
    snapshot older than the poll that opened the look.
"""

from __future__ import annotations

import base64
import os
import re
import time
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone, tzinfo
from typing import Optional
from zoneinfo import ZoneInfo

from .base import Item, SourceAdapter, SourceUnavailable

REPORT_BODY = """<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT">
        <C:time-range start="{start}" end="{end}"/>
      </C:comp-filter>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>"""

_FETCH_CACHE_SECONDS = 60.0


def _ical_unfold(text: str) -> list[str]:
    lines: list[str] = []
    for raw in text.replace("\r\n", "\n").split("\n"):
        if raw.startswith((" ", "\t")) and lines:
            lines[-1] += raw[1:]
        elif raw:
            lines.append(raw)
    return lines


_TEXT_ESCAPES = {"n": "\n", "N": "\n", ",": ",", ";": ";", "\\": "\\"}


def _unescape_text(value: str) -> str:
    return re.sub(r"\\(.)",
                  lambda m: _TEXT_ESCAPES.get(m.group(1), m.group(1)),
                  value)


def _split_prop(line: str) -> tuple[str, dict, str]:
    """Split a content line into (name, params, value)."""
    left, _, value = line.partition(":")
    parts = left.split(";")
    name = parts[0].upper()
    params = {}
    for part in parts[1:]:
        if "=" in part:
            key, val = part.split("=", 1)
            # RFC 5545 allows quoted parameter values, and Outlook
            # and Exchange emit them (TZID="America/Chicago"): the
            # quotes are syntax, not part of the value (issue #14).
            if len(val) >= 2 and val.startswith('"') \
                    and val.endswith('"'):
                val = val[1:-1]
            params[key.upper()] = val
    return name, params, value


def _parse_ical_dt(value: str, params: Optional[dict] = None,
                   default_tz: Optional[tzinfo] = None) -> Optional[float]:
    value = value.strip()
    params = params or {}
    fallback_tz = default_tz if default_tz is not None else timezone.utc
    try:
        if value.endswith("Z") and "T" in value:
            dt = datetime.strptime(value, "%Y%m%dT%H%M%SZ")
            dt = dt.replace(tzinfo=timezone.utc)
        elif "T" in value:
            dt = datetime.strptime(value, "%Y%m%dT%H%M%S")
            tzid = params.get("TZID")
            if tzid:
                try:
                    dt = dt.replace(tzinfo=ZoneInfo(tzid))
                except Exception:
                    dt = dt.replace(tzinfo=fallback_tz)
            else:
                dt = dt.replace(tzinfo=fallback_tz)
        else:
            dt = datetime.strptime(value, "%Y%m%d")
            dt = dt.replace(tzinfo=fallback_tz)
    except ValueError:
        return None
    return dt.timestamp()


def _expand_rrule(event: dict, window_start: float,
                  window_end: float) -> list[float]:
    """Bounded stdlib expansion of basic RFC 5545 RRULEs (DAILY, WEEKLY,
    MONTHLY with optional INTERVAL, COUNT, UNTIL, BYDAY) into occurrence
    start timestamps within [window_start, window_end] (issue #34)."""
    rrule_raw = event.get("rrule")
    dtstart = event.get("dtstart")
    if not rrule_raw or dtstart is None:
        return []
    parts: dict[str, str] = {}
    for token in str(rrule_raw).split(";"):
        if "=" in token:
            k, v = token.split("=", 1)
            parts[k.strip().upper()] = v.strip().upper()
    freq = parts.get("FREQ")
    if freq not in ("DAILY", "WEEKLY", "MONTHLY"):
        return []
    try:
        interval = max(1, int(parts.get("INTERVAL", "1")))
    except ValueError:
        interval = 1
    count: Optional[int] = None
    if "COUNT" in parts:
        try:
            count = max(1, int(parts["COUNT"]))
        except ValueError:
            count = None
    until: Optional[float] = None
    if "UNTIL" in parts:
        until = _parse_ical_dt(parts["UNTIL"])
    byday_map = {"MO": 0, "TU": 1, "WE": 2, "TH": 3, "FR": 4, "SA": 5, "SU": 6}
    bydays: Optional[list[int]] = None
    if "BYDAY" in parts:
        parsed_days = [byday_map[d[-2:]] for d in parts["BYDAY"].split(",")
                       if len(d) >= 2 and d[-2:] in byday_map]
        if parsed_days:
            bydays = sorted(set(parsed_days))

    exdates = set(event.get("exdates") or [])
    start_dt = datetime.fromtimestamp(float(dtstart), tz=timezone.utc)
    limit_end = min(window_end, until) if until is not None else window_end
    if dtstart > limit_end:
        return []

    out: list[float] = []
    emitted = 0
    max_steps = 2000

    def _add_candidate(cand_dt: datetime) -> bool:
        nonlocal emitted
        ts = cand_dt.timestamp()
        if ts < dtstart:
            return True
        if until is not None and ts > until:
            return False
        emitted += 1
        if count is not None and emitted > count:
            return False
        if ts > window_end:
            return False
        if ts >= window_start and ts not in exdates:
            out.append(ts)
        return True

    if freq == "DAILY":
        cur = start_dt
        for _ in range(max_steps):
            if not _add_candidate(cur):
                break
            cur = cur + timedelta(days=interval)
    elif freq == "WEEKLY":
        days = bydays or [start_dt.weekday()]
        week_start = start_dt - timedelta(days=start_dt.weekday())
        for _ in range(max_steps):
            stop = False
            for wd in days:
                cand = week_start + timedelta(days=wd)
                if not _add_candidate(cand):
                    stop = True
                    break
            if stop:
                break
            week_start = week_start + timedelta(weeks=interval)
    elif freq == "MONTHLY":
        year, month, day = start_dt.year, start_dt.month, start_dt.day
        for _ in range(max_steps):
            # Clamp day to valid end of month when needed (e.g. 31st -> 28/30).
            d = day
            cand = None
            while d >= 28:
                try:
                    cand = start_dt.replace(year=year, month=month, day=d)
                    break
                except ValueError:
                    d -= 1
            if cand is None or not _add_candidate(cand):
                break
            total_months = (year * 12 + (month - 1)) + interval
            year, month = divmod(total_months, 12)
            month += 1
    return out


def _occ_id_from_ts(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def parse_vevents(ical_text: str,
                  default_tz: Optional[tzinfo] = None) -> list[dict]:
    """Extract VEVENTs as dicts with uid, changed_ts, and display fields.

    Sub-components nested inside a VEVENT (VALARM, for example) are
    skipped by depth tracking: their SUMMARY and DESCRIPTION lines
    belong to the reminder, not the event.
    """
    events: list[dict] = []
    current: Optional[dict] = None
    depth = 0  # nested BEGIN:* components inside the current VEVENT
    for line in _ical_unfold(ical_text):
        if current is None:
            if line == "BEGIN:VEVENT":
                current = {}
                depth = 0
            continue
        if line.startswith("BEGIN:"):
            depth += 1
            continue
        if line.startswith("END:"):
            if depth > 0:
                depth -= 1
            else:  # END:VEVENT
                if current.get("uid"):
                    events.append(current)
                current = None
            continue
        if depth > 0 or ":" not in line:
            continue
        name, params, value = _split_prop(line)
        if name == "UID":
            current["uid"] = value.strip()
        elif name == "SUMMARY":
            current["summary"] = _unescape_text(value.strip())
        elif name == "DESCRIPTION":
            current["description"] = _unescape_text(value.strip())
        elif name == "RECURRENCE-ID":
            current["recurrence_id"] = value.strip()
            ts = _parse_ical_dt(value, params, default_tz=default_tz)
            if ts is not None:
                current["recurrence_ts"] = ts
        elif name == "RRULE":
            current["rrule"] = value.strip()
        elif name == "EXDATE":
            for part in value.split(","):
                ts = _parse_ical_dt(part, params, default_tz=default_tz)
                if ts is not None:
                    current.setdefault("exdates", []).append(ts)
        elif name in ("DTSTAMP", "LAST-MODIFIED", "DTSTART", "DTEND"):
            tz_for_field = (
                default_tz if name in ("DTSTART", "DTEND") else timezone.utc
            )
            ts = _parse_ical_dt(value, params, default_tz=tz_for_field)
            if ts is not None:
                current[name.lower().replace("-", "_")] = ts
                if name == "DTSTART" and "T" not in value.strip():
                    current["all_day"] = True
    for event in events:
        # LAST-MODIFIED is the change signal when the server provides
        # it. DTSTAMP is only a fallback: some servers regenerate it
        # on every response, and taking the max of the two made every
        # event look changed on every poll (issue #14).
        last_modified = event.get("last_modified")
        event["changed_ts"] = last_modified if last_modified \
            else event.get("dtstamp", 0.0)
    return events


class CalendarAdapter(SourceAdapter):
    name = "calendar"

    def __init__(self, settings: dict):
        self.url = settings["url"]
        self.username = settings.get("username", "")
        self.password_env = settings.get(
            "password_env", "PROACTIVITY_CALDAV_PASSWORD")
        # Optional IANA zone for floating / VALUE=DATE events; empty
        # uses the host's local timezone (issue #34).
        tz_raw = settings.get("timezone")
        if isinstance(tz_raw, tzinfo):
            self._tz: Optional[tzinfo] = tz_raw
        elif isinstance(tz_raw, str) and tz_raw.strip():
            try:
                self._tz = ZoneInfo(tz_raw.strip())
            except Exception:
                self._tz = None
        else:
            self._tz = None
        # Test seam: callable(url, body, headers) -> response text.
        self._request = settings.get("_request")
        self._fetch_cache: Optional[tuple[float, list]] = None

    def coverage(self, live: bool = False):
        return {"sees": "the one configured CalDAV calendar",
                "cannot_see": "other calendars on the same account"}

    def _effective_tz(self) -> tzinfo:
        if self._tz is not None:
            return self._tz
        return datetime.now().astimezone().tzinfo

    def _report(self, start: datetime, end: datetime) -> str:
        fmt = "%Y%m%dT%H%M%SZ"
        body = REPORT_BODY.format(
            start=start.strftime(fmt), end=end.strftime(fmt)).encode()
        if self._request is not None:
            return self._request(self.url, body, {})
        password = os.environ.get(self.password_env)
        if password is None:
            raise SourceUnavailable(
                f"environment variable {self.password_env} is not set")
        headers = {"Content-Type": "application/xml; charset=utf-8",
                   "Depth": "1"}
        req = urllib.request.Request(
            self.url, data=body, headers=headers, method="REPORT")
        if self.username:
            token = base64.b64encode(
                f"{self.username}:{password}".encode()).decode()
            # add_unredirected_header: urllib's redirect handler does
            # not forward unredirected headers, so the credential can
            # never leak to a different host on a redirect (issue #23).
            req.add_unredirected_header("Authorization", f"Basic {token}")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.read().decode("utf-8", errors="replace")
        except Exception as exc:
            raise SourceUnavailable(f"CalDAV request failed: {exc}") from exc

    def _query_events(self, start: datetime, end: datetime) -> list[dict]:
        xml_text = self._report(start, end)
        events: list[dict] = []
        try:
            root = ET.fromstring(xml_text)
        except ET.ParseError as exc:
            raise SourceUnavailable(
                f"CalDAV response was not XML: {exc}") from exc
        tz = self._effective_tz()
        for elem in root.iter():
            if elem.tag.endswith("calendar-data") and elem.text:
                events.extend(parse_vevents(elem.text, default_tz=tz))
        return events

    def _fetch_window_events(self) -> list[dict]:
        """The wide fetch window, cached briefly: one download serves
        every evidence check in a look (issue #14)."""
        now = time.time()
        if self._fetch_cache is not None \
                and now - self._fetch_cache[0] < _FETCH_CACHE_SECONDS:
            return self._fetch_cache[1]
        start = datetime.now(timezone.utc) - timedelta(days=370)
        end = datetime.now(timezone.utc) + timedelta(days=370)
        events = self._query_events(start, end)
        self._fetch_cache = (now, events)
        return events

    @staticmethod
    def _event_id(event: dict) -> str:
        recurrence = event.get("recurrence_id")
        if recurrence:
            return f"{event['uid']}#{recurrence}"
        return event["uid"]

    def _to_item(self, event: dict) -> Item:
        return Item(
            source=self.name,
            source_id=self._event_id(event),
            timestamp=float(event["changed_ts"]),
            kind="event",
            payload={
                "summary": event.get("summary", ""),
                "description": event.get("description", ""),
                "starts_at": event.get("dtstart"),
                "ends_at": event.get("dtend"),
            },
        )

    def poll(self, since: float) -> list[Item]:
        # A poll is a fresh look at the server: drop the fetch cache
        # so evidence checks after this poll cannot verify against a
        # snapshot taken before it (issue #14). The cache still
        # serves the fetches within one verification pass.
        self._fetch_cache = None
        start = datetime.fromtimestamp(since, tz=timezone.utc) - timedelta(days=7)
        end = datetime.now(timezone.utc) + timedelta(days=370)
        return [self._to_item(e) for e in self._query_events(start, end)
                if e["changed_ts"] > since]

    def fetch(self, source_id: str) -> Optional[Item]:
        if "#" in source_id:
            uid, recurrence = source_id.split("#", 1)
        else:
            uid, recurrence = source_id, None
        matches = [e for e in self._fetch_window_events()
                   if e["uid"] == uid]
        if not matches:
            return None
        if recurrence is not None:
            for event in matches:
                if event.get("recurrence_id") == recurrence:
                    return self._to_item(event)
            # Check whether a recurring master generates this occurrence
            # (issue #34: look-ahead verifies expanded RRULE instances).
            occ_ts = _parse_ical_dt(recurrence)
            if occ_ts is not None:
                overridden = {
                    e.get("recurrence_ts") for e in matches
                    if e.get("recurrence_ts") is not None
                }
                for event in matches:
                    if event.get("rrule") and not event.get("recurrence_id"):
                        expanded = _expand_rrule(
                            event, occ_ts - 1.0, occ_ts + 1.0)
                        if any(abs(t - occ_ts) < 1.0 for t in expanded) \
                                and occ_ts not in overridden:
                            return self._occurrence_item(
                                event, occ_ts, recurrence)
            return None
        for event in matches:
            if not event.get("recurrence_id"):
                return self._to_item(event)
        return self._to_item(matches[0])

    def _occurrence_item(self, master: dict, occ_ts: float,
                         rec_id: str) -> Item:
        duration = 0.0
        if master.get("dtstart") is not None and master.get("dtend") is not None:
            duration = max(0.0, float(master["dtend"]) - float(master["dtstart"]))
        ends_at = (occ_ts + duration) if master.get("dtend") is not None else None
        return Item(
            source=self.name,
            source_id=f"{master['uid']}#{rec_id}",
            timestamp=float(master["changed_ts"]),
            kind="event",
            payload={
                "summary": master.get("summary", ""),
                "description": master.get("description", ""),
                "starts_at": occ_ts,
                "ends_at": ends_at,
            },
        )

    def upcoming(self, window_start: float, window_end: float) -> list[Item]:
        """Events starting within [window_start, window_end], including
        RECURRENCE-ID overrides and expanded RRULE instances (issue #34)."""
        self._fetch_cache = None
        start = datetime.fromtimestamp(window_start, tz=timezone.utc) - timedelta(days=1)
        end = datetime.fromtimestamp(window_end, tz=timezone.utc) + timedelta(days=1)
        events = self._query_events(start, end)
        overrides_by_uid: dict[str, set[float]] = {}
        for e in events:
            if e.get("recurrence_ts") is not None:
                overrides_by_uid.setdefault(e["uid"], set()).add(
                    float(e["recurrence_ts"]))
        items: list[Item] = []
        seen_ids: set[str] = set()
        for e in events:
            if e.get("rrule") and not e.get("recurrence_id"):
                overridden = overrides_by_uid.get(e["uid"], set())
                span = 86400.0 if e.get("all_day") else 0.0
                for occ_ts in _expand_rrule(
                        e, window_start - span, window_end):
                    if occ_ts in overridden:
                        continue
                    occ_end = occ_ts + span
                    if occ_end < window_start or occ_ts > window_end:
                        continue
                    rec_id = _occ_id_from_ts(occ_ts)
                    item = self._occurrence_item(e, occ_ts, rec_id)
                    if item.source_id not in seen_ids:
                        seen_ids.add(item.source_id)
                        items.append(item)
            else:
                dtstart = e.get("dtstart")
                if dtstart is None:
                    continue
                if e.get("all_day"):
                    dtend = e.get("dtend") or (dtstart + 86400.0)
                    overlaps = dtend >= window_start and dtstart <= window_end
                else:
                    overlaps = window_start <= dtstart <= window_end
                if overlaps:
                    item = self._to_item(e)
                    if item.source_id not in seen_ids:
                        seen_ids.add(item.source_id)
                        items.append(item)
        return items
