"""Calendar adapter over CalDAV, standard library only.

No third-party CalDAV client is bundled: the adapter issues one REPORT
request with a calendar-query time-range filter via urllib, then parses
the returned iCalendar data with a small built-in parser covering the
VEVENT fields the plugin needs (UID, SUMMARY, DTSTART, DTEND, DTSTAMP,
LAST-MODIFIED, DESCRIPTION). That covers mainstream CalDAV servers
(Nextcloud, Radicale, iCloud, Fastmail). Servers needing discovery or
sync-token flows are out of scope for this reference backend; installs
can implement the same poll/fetch interface with a fuller client.

Config (under adapters.calendar in config.json):
  url: full calendar collection URL
  username
  password_env: name of the environment variable holding the password

poll(since) queries a window from (since - 7 days) to (+370 days) and
returns events whose DTSTAMP or LAST-MODIFIED is after the watermark.
"""

from __future__ import annotations

import base64
import os
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from typing import Optional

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


def _ical_unfold(text: str) -> list[str]:
    lines: list[str] = []
    for raw in text.replace("\r\n", "\n").split("\n"):
        if raw.startswith((" ", "\t")) and lines:
            lines[-1] += raw[1:]
        elif raw:
            lines.append(raw)
    return lines


def _parse_ical_dt(value: str) -> Optional[float]:
    value = value.strip()
    for fmt, aware in (("%Y%m%dT%H%M%SZ", True),
                       ("%Y%m%dT%H%M%S", False),
                       ("%Y%m%d", False)):
        try:
            dt = datetime.strptime(value, fmt)
            if aware:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        except ValueError:
            continue
    return None


def parse_vevents(ical_text: str) -> list[dict]:
    """Extract VEVENTs as dicts with uid, changed_ts, and display fields."""
    events: list[dict] = []
    current: Optional[dict] = None
    for line in _ical_unfold(ical_text):
        if line == "BEGIN:VEVENT":
            current = {}
        elif line == "END:VEVENT":
            if current is not None and current.get("uid"):
                events.append(current)
            current = None
        elif current is not None and ":" in line:
            name, _, value = line.partition(":")
            name = name.split(";")[0].upper()
            if name == "UID":
                current["uid"] = value.strip()
            elif name == "SUMMARY":
                current["summary"] = value.strip()
            elif name == "DESCRIPTION":
                current["description"] = value.strip()
            elif name in ("DTSTAMP", "LAST-MODIFIED", "DTSTART", "DTEND"):
                ts = _parse_ical_dt(value)
                if ts is not None:
                    current[name.lower().replace("-", "_")] = ts
    for event in events:
        event["changed_ts"] = max(
            event.get("last_modified", 0.0), event.get("dtstamp", 0.0))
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
        if self.username:
            token = base64.b64encode(
                f"{self.username}:{password}".encode()).decode()
            headers["Authorization"] = f"Basic {token}"
        req = urllib.request.Request(
            self.url, data=body, headers=headers, method="REPORT")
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

    def _to_item(self, event: dict) -> Item:
        return Item(
            source=self.name,
            source_id=event["uid"],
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
        start = datetime.fromtimestamp(since, tz=timezone.utc) - timedelta(days=7)
        end = datetime.now(timezone.utc) + timedelta(days=370)
        return [self._to_item(e) for e in self._query_events(start, end)
                if e["changed_ts"] > since]

    def fetch(self, source_id: str) -> Optional[Item]:
        start = datetime.now(timezone.utc) - timedelta(days=370)
        end = datetime.now(timezone.utc) + timedelta(days=370)
        for event in self._query_events(start, end):
            if event["uid"] == source_id:
                return self._to_item(event)
        return None
