import json
import tempfile
import unittest
from pathlib import Path

from proactivity.config import Config
from proactivity.runtime import PluginRuntime


class PendingResumeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        config = Config(data_dir=Path(self.tmp.name))
        self.runtime = PluginRuntime(ctx=None, config=config)
        self.state = self.runtime.state
        # The evidence item must exist: approval re-verifies it (#20).
        self.runtime.adapters["tasks"].upsert_task(
            {"id": "a1", "title": "Lease renewal", "status": "open"})
        self.pid = self.state.add_pending(
            "send_message", "Email the landlord",
            {"category": "send_message", "description": "Send it"},
            evidence=[{"source": "tasks", "source_id": "a1"}])

    def tearDown(self):
        self.state.close()
        self.tmp.cleanup()

    def test_approve_returns_action_then_done(self):
        out = json.loads(self.runtime.tool_resolve_pending(
            {"id": self.pid, "decision": "approve"}))
        self.assertEqual(out["status"], "approved")
        self.assertEqual(out["action"]["category"], "send_message")
        out = json.loads(self.runtime.tool_resolve_pending(
            {"id": self.pid, "decision": "done"}))
        self.assertEqual(out["status"], "done")
        self.assertEqual(self.state.get_pending(self.pid)["status"], "done")
        self.assertEqual(self.state.list_pending(), [])

    def test_decline_closes_without_action(self):
        out = json.loads(self.runtime.tool_resolve_pending(
            {"id": self.pid, "decision": "decline"}))
        self.assertEqual(out["status"], "declined")
        self.assertNotIn("action", out)
        self.assertEqual(self.state.list_pending(), [])

    def test_unknown_id_reports_error(self):
        out = json.loads(self.runtime.tool_resolve_pending(
            {"id": 9999, "decision": "approve"}))
        self.assertIn("error", out)

    def test_list_pending_tool(self):
        out = json.loads(self.runtime.tool_list_pending({}))
        self.assertEqual(len(out["pending"]), 1)
        self.assertEqual(out["pending"][0]["summary"], "Email the landlord")

    def test_command_surface(self):
        out = self.runtime.command_proactivity("never lottery results")
        self.assertIn("lottery results",
                      json.loads(out)["never_about"])
        out = self.runtime.command_proactivity("status")
        self.assertIn("pending_actions", out)


if __name__ == "__main__":
    unittest.main()
