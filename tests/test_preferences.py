import tempfile
import unittest
from datetime import date
from pathlib import Path

from proactivity.preferences import (PreferencesFile, parse_preferences)


SAMPLE = """# Proactivity preferences

## Tell me about
- visa deadlines
- school closures

## Never tell me about
- celebrity news

## Delivery windows
- mornings only

## Permits
- file_write
- calendar_hold

## Paused until

2026-12-21
"""


class PreferencesTests(unittest.TestCase):
    def test_parse(self):
        prefs = parse_preferences(SAMPLE)
        self.assertEqual(prefs.tell_about, ["visa deadlines", "school closures"])
        self.assertEqual(prefs.never_about, ["celebrity news"])
        self.assertEqual(prefs.windows, ["mornings only"])
        self.assertEqual(prefs.permits, {"file_write", "calendar_hold"})
        self.assertEqual(prefs.paused_until, "2026-12-21")

    def test_is_blocked(self):
        prefs = parse_preferences(SAMPLE)
        self.assertTrue(prefs.is_blocked("More Celebrity News today"))
        self.assertFalse(prefs.is_blocked("Your visa deadline moved"))

    def test_is_paused(self):
        prefs = parse_preferences(SAMPLE)
        self.assertTrue(prefs.is_paused(today=date(2026, 12, 20)))
        self.assertTrue(prefs.is_paused(today=date(2026, 12, 21)))
        self.assertFalse(prefs.is_paused(today=date(2026, 12, 22)))

    def test_file_roundtrip_and_updates(self):
        with tempfile.TemporaryDirectory() as tmp:
            pf = PreferencesFile(Path(tmp) / "PROACTIVITY.md")
            prefs = pf.load()  # creates the default file
            self.assertEqual(prefs.never_about, [])
            pf.update("add_never", "lottery results")
            pf.update("add_permit", "file_write")
            pf.update("pause_until", "2027-01-05")
            reloaded = pf.load()
            self.assertEqual(reloaded.never_about, ["lottery results"])
            self.assertEqual(reloaded.permits, {"file_write"})
            self.assertEqual(reloaded.paused_until, "2027-01-05")
            pf.update("resume", "")
            self.assertIsNone(pf.load().paused_until)
            pf.update("remove_permit", "file_write")
            self.assertEqual(pf.load().permits, set())

    def test_unknown_action_raises(self):
        with tempfile.TemporaryDirectory() as tmp:
            pf = PreferencesFile(Path(tmp) / "PROACTIVITY.md")
            with self.assertRaises(ValueError):
                pf.update("explode", "x")


if __name__ == "__main__":
    unittest.main()
