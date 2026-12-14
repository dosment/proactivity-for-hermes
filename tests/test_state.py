import tempfile
import unittest
from pathlib import Path

from proactivity.state import StateStore
from tests.fakes import make_item


class StateStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = StateStore(Path(self.tmp.name) / "state.db")

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_watermark_roundtrip(self):
        self.assertIsNone(self.store.get_watermark("tasks"))
        self.store.set_watermark("tasks", 123.5)
        self.assertEqual(self.store.get_watermark("tasks"), 123.5)
        self.store.set_watermark("tasks", 200.0)
        self.assertEqual(self.store.get_watermark("tasks"), 200.0)

    def test_seen_dedupe_and_change_detection(self):
        item = make_item()
        self.assertTrue(self.store.is_new_or_changed(
            item.dedupe_key, item.content_hash()))
        self.store.mark_seen(item)
        self.assertFalse(self.store.is_new_or_changed(
            item.dedupe_key, item.content_hash()))
        changed = make_item(title="Changed")
        self.assertTrue(self.store.is_new_or_changed(
            changed.dedupe_key, changed.content_hash()))

    def test_pending_lifecycle(self):
        pid = self.store.add_pending(
            "delete", "Delete the draft", {"category": "delete"},
            evidence=[{"source": "tasks", "source_id": "a1"}])
        pending = self.store.list_pending()
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["id"], pid)
        self.assertEqual(pending[0]["action"], {"category": "delete"})
        self.store.set_pending_status(pid, "approved")
        entry = self.store.get_pending(pid)
        self.assertEqual(entry["status"], "approved")
        self.assertIsNotNone(entry["decided_ts"])
        self.assertEqual(self.store.list_pending(), [])

    def test_delivered_log(self):
        self.store.record_delivered("information", "Hello", "chat")
        rows = self.store.delivered()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["summary"], "Hello")

    def test_lookback_due_logic(self):
        self.store.record_session_end("s1", ended_ts=1000.0)
        self.store.record_session_end("s2", ended_ts=5000.0)
        due = self.store.due_lookbacks(now=3000.0, delay_seconds=1800.0)
        self.assertEqual([d["session_id"] for d in due], ["s1"])
        self.store.mark_lookback_done("s1")
        due = self.store.due_lookbacks(now=9000.0, delay_seconds=1800.0)
        self.assertEqual([d["session_id"] for d in due], ["s2"])

    def test_run_log(self):
        self.store.log("error", "adapter_poll_failed", "tasks: down")
        rows = self.store.run_log()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["event"], "adapter_poll_failed")


if __name__ == "__main__":
    unittest.main()
