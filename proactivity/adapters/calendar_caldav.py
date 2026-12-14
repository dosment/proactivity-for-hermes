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
from datetime import datetime, timedelta, timezone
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


def _parse_ical_dt(value: str, params: Optional[dict] = None) -> Optional[float]:
    value = value.strip()
    params = params or {}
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
                    dt = dt.replace(tzinfo=timezone.utc)
            else:
                # Floating time: read as UTC so the result does not
                # depend on the host's local zone.
                dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = datetime.strptime(value, "%Y%m%d")
            dt = dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    return dt.timestamp()


def parse_vevents(ical_text: str) -> list[dict]:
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
            ts = _parse_ical_dt(value, params)
            if ts is not None:
                current["recurrence_ts"] = ts
        elif name in ("DTSTAMP", "LAST-MODIFIED", "DTSTART", "DTEND"):
            ts = _parse_ical_dt(value, params)
            if ts is not None:
                current[name.lower().replace("-", "_")] = ts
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
        # Test seam: callable(url, body, headers) -> response text.
        self._request = settings.get("_request")
        self._fetch_cache: Optional[tuple[float, list]] = None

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
        for elem in root.iter():
            if elem.tag.endswith("calendar-data") and elem.text:
                events.extend(parse_vevents(elem.text))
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
            return None
        for event in matches:
            if not event.get("recurrence_id"):
                return self._to_item(event)
        return self._to_item(matches[0])
