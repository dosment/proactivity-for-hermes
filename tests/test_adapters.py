import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from proactivity.adapters.calendar_caldav import CalendarAdapter, parse_vevents
from proactivity.adapters.email_imap import EmailAdapter
from proactivity.adapters.tasks_local import TasksAdapter


class TasksAdapterTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "tasks.json"
        self.adapter = TasksAdapter(self.path)

    def tearDown(self):
        self.tmp.cleanup()

    def test_poll_fetch_roundtrip(self):
        self.adapter.upsert_task({"id": "t1", "title": "Old",
                                  "status": "open"})
        import time
        first_ts = self.adapter.fetch("t1").timestamp
        time.sleep(0.01)
        self.adapter.upsert_task({"id": "t1", "title": "New",
                                  "status": "open"})
        self.adapter.upsert_task({"id": "t2", "title": "Other",
                                  "status": "done"})
        items = self.adapter.poll(first_ts)
        ids = sorted(i.source_id for i in items)
        self.assertEqual(ids, ["t1", "t2"])
        self.assertEqual(self.adapter.fetch("t1").payload["title"], "New")
        self.assertIsNone(self.adapter.fetch("missing"))
        self.assertEqual(self.adapter.poll(9e18), [])


HEADER = (b"Message-ID: <m1@example.com>\r\n"
          b"Subject: Hello there\r\n"
          b"From: Sender <s@example.com>\r\n"
          b"Date: Mon, 14 Dec 2026 10:00:00 +0000\r\n\r\n")


FETCH_META = (b'1 (UID 1 INTERNALDATE "14-Dec-2026 10:00:00 +0000" '
              b'BODY[HEADER.FIELDS (MESSAGE-ID SUBJECT FROM DATE)] {120})')


class FakeIMAP:
    def __init__(self):
        self.logged_out = False
        self.searches = []
        self.selected = None

    def select(self, folder, readonly=False):
        self.selected = folder
        return "OK", [b"1"]

    def response(self, code):
        return code, [b"4242"]

    def search(self, charset, criteria):
        self.searches.append(criteria)
        if "Message-ID" in criteria:
            return "OK", [b"1"] if "<m1@example.com>" in criteria else [b""]
        return "OK", [b"1"]

    def fetch(self, num, spec):
        return "OK", [(FETCH_META, HEADER)]

    def uid(self, command, uid, spec):
        return "OK", [(FETCH_META, HEADER)]

    def logout(self):
        self.logged_out = True


class EmailAdapterTests(unittest.TestCase):
    def setUp(self):
        self.adapter = EmailAdapter({
            "host": "imap.example.com", "username": "u@example.com",
            "_connect_factory": lambda: FakeIMAP(),
        })
        self.since = datetime(2026, 12, 13, tzinfo=timezone.utc).timestamp()
        self.after = datetime(2026, 12, 15, tzinfo=timezone.utc).timestamp()

    def test_poll_returns_new_messages(self):
        items = self.adapter.poll(self.since)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].source_id, "<m1@example.com>")
        self.assertEqual(items[0].payload["subject"], "Hello there")

    def test_poll_filters_by_watermark(self):
        self.assertEqual(self.adapter.poll(self.after), [])

    def test_fetch_by_message_id(self):
        item = self.adapter.fetch("<m1@example.com>")
        self.assertIsNotNone(item)
        self.assertIsNone(self.adapter.fetch("<nope@example.com>"))


ICAL = """BEGIN:VCALENDAR
BEGIN:VEVENT
UID:evt-1
SUMMARY: Dentist appointment
DTSTART:20261220T150000Z
DTEND:20261220T160000Z
DTSTAMP:20261214T120000Z
END:VEVENT
END:VCALENDAR
"""

MULTISTATUS = f"""<?xml version="1.0"?>
<D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:response><D:propstat><D:prop>
    <C:calendar-data>{ICAL}</C:calendar-data>
  </D:prop></D:propstat></D:response>
</D:multistatus>"""


class CalendarAdapterTests(unittest.TestCase):
    def setUp(self):
        self.adapter = CalendarAdapter({
            "url": "https://cal.example.com/cal/",
            "_request": lambda url, body, headers: MULTISTATUS,
        })
        self.since = datetime(2026, 12, 13, tzinfo=timezone.utc).timestamp()
        self.after = datetime(2026, 12, 15, tzinfo=timezone.utc).timestamp()

    def test_parse_vevents(self):
        events = parse_vevents(ICAL)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["uid"], "evt-1")
        self.assertGreater(events[0]["changed_ts"], self.since)

    def test_poll_and_fetch(self):
        items = self.adapter.poll(self.since)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].payload["summary"], "Dentist appointment")
        self.assertEqual(self.adapter.poll(self.after), [])
        self.assertIsNotNone(self.adapter.fetch("evt-1"))
        self.assertIsNone(self.adapter.fetch("evt-missing"))


if __name__ == "__main__":
    unittest.main()
