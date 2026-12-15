"""Issue #60: each source says what it can and cannot see."""

import json
import tempfile
import unittest
from pathlib import Path

from proactivity.adapters.hubspot_crm import HubSpotAdapter
from proactivity.adapters.mcp_adapter import McpAdapter
from proactivity.adapters.slack_web import SlackAdapter
from tests.fakes import EngineFixture, FakeAdapter


def slack(names=None, fail=False, **extra):
    names = names or {}
    calls = []

    def request(method, params):
        calls.append(method)
        if fail:
            raise RuntimeError("network down")
        if method == "conversations.info":
            return {"ok": True,
                    "channel": {"name": names.get(params["channel"])}}
        return {"ok": True, "messages": []}

    settings = {"channels": list(names) or ["C1"], "_request": request}
    settings.update(extra)
    adapter = SlackAdapter(settings)
    adapter.calls = calls
    return adapter


class AdapterCoverageTests(unittest.TestCase):
    def test_slack_resolves_names_and_states_boundary(self):
        a = slack({"C1": "sales", "C2": "ops", "C3": "clients"})
        cov = a.coverage(live=True)
        self.assertEqual(
            cov["sees"], "3 channels the bot is in: #sales, #ops, #clients")
        self.assertIn("DMs", cov["cannot_see"])
        self.assertIn("@mentions of you outside the watched channels",
                      cov["cannot_see"])
        self.assertIn("private", cov["cannot_see"])
        # Cached: a second call makes no new lookups.
        n = len(a.calls)
        a.coverage(live=True)
        self.assertEqual(len(a.calls), n)

    def test_slack_falls_back_to_ids_and_stops_after_failure(self):
        a = slack({"C1": "x", "C2": "y"}, fail=True)
        cov = a.coverage(live=True)
        self.assertIn("C1, C2", cov["sees"])
        self.assertEqual(len(a.calls), 1)
        a.coverage(live=True)
        self.assertEqual(len(a.calls), 1)

    def test_transient_failure_retries_scope_failure_latches(self):
        import time as _t
        a = slack({"C1": "x"}, fail=True)
        a.coverage(live=True)
        self.assertFalse(a._names_failed)
        self.assertGreater(a._names_retry_at, _t.time())
        a._names_retry_at = 0.0
        a._request = lambda m, p: {"ok": True, "channel": {"name": "x"}}
        self.assertIn("#x", a.coverage(live=True)["sees"])

        def no_scope(method, params):
            return {"ok": False, "error": "missing_scope"}
        b = slack({"C1": "x"})
        b._request = no_scope
        b.coverage(live=True)
        self.assertTrue(b._names_failed)

    def test_coverage_only_look_shows_in_log(self):
        import json as _j
        import tempfile as _tf
        from pathlib import Path as _P
        from proactivity.config import Config
        from proactivity.runtime import PluginRuntime
        with _tf.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=_P(tmp)))
            try:
                rt.state.record_look_history("r1", "morning", {
                    "delivered": [], "coverage_notes": ["slack"]})
                text = _j.loads(rt.tool_activity_log(
                    {"period": "today"}))["summary_text"]
                self.assertIn("coverage note sent for: slack", text)
            finally:
                rt.close()

    def test_slack_bot_dms_wording(self):
        cov = slack({"C1": "x"}, include_bot_dms=True).coverage()
        self.assertIn("plus DMs with the bot", cov["sees"])
        self.assertTrue(cov["cannot_see"].startswith("coworker DMs"))

    def test_hubspot_objects_and_owner(self):
        cov = HubSpotAdapter({"objects": ["tasks"], "owner_id": "42",
                              "_request": lambda *a: {}}).coverage()
        self.assertEqual(cov["sees"], "tasks owned by owner 42")
        self.assertIn("deals", cov["cannot_see"])
        cov = HubSpotAdapter({"_request": lambda *a: {}}).coverage()
        self.assertIn("for all owners", cov["sees"])

    def test_mcp_names_server_and_tool(self):
        a = McpAdapter("linear", {"server": "linear", "list_tool":
                                  "list_issues",
                                  "list_args": {"assignee": "me"}})
        cov = a.coverage()
        self.assertIn("'list_issues' tool on MCP server 'linear'",
                      cov["sees"])
        self.assertIn("assignee=me", cov["sees"])


class CoverageNoteTests(unittest.TestCase):
    def setUp(self):
        self.fx = EngineFixture(adapters={
            "fake": FakeAdapter("fake"),
            "slack": slack({"C1": "sales"}),
        })
        for name in self.fx.adapters:
            self.fx.state.set_watermark(name, 1e12)

    def tearDown(self):
        self.fx.cleanup()

    def _coverage_msgs(self):
        return [t for t, _c in self.fx.transport.sent if "Just so you know," in t]

    def test_note_fires_once_even_on_an_otherwise_silent_look(self):
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.coverage_notes, ["slack"])
        text = self.fx.transport.sent[-1][0]
        self.assertIn("Just so you know, Slack can see 1 channel the bot is in: "
                      "#sales", text)
        self.assertIn("can't see DMs", text)
        for window in ("afternoon", "evening", "morning"):
            self.fx.engine.run_look(window)
        self.assertEqual(len(self._coverage_msgs()), 1)

    def test_new_source_gets_its_own_note_only(self):
        self.fx.engine.run_look("morning")
        self.fx.adapters["hubspot"] = HubSpotAdapter(
            {"_request": lambda *a: {"results": []}})
        self.fx.state.set_watermark("hubspot", 1e12)
        report = self.fx.engine.run_look("afternoon")
        self.assertEqual(report.coverage_notes, ["hubspot"])
        text = self.fx.transport.sent[-1][0]
        self.assertIn("HubSpot can see", text)
        self.assertNotIn("Slack can see", text)

    def test_not_on_urgent_or_lookback(self):
        for window in ("urgent", "lookback"):
            report = self.fx.engine.run_look(window)
            self.assertEqual(report.coverage_notes, [])
        self.assertEqual(self.fx.state.announced_coverage(), set())

    def test_failed_delivery_and_dry_run_do_not_mark(self):
        self.fx.router.deliver = lambda text: False
        self.fx.engine.run_look("morning")
        self.assertEqual(self.fx.state.announced_coverage(), set())
        fx = EngineFixture(adapters={"slack": slack({"C1": "x"})},
                           dry_run=True)
        try:
            report = fx.engine.run_look("morning")
            self.assertEqual(report.coverage_notes, ["slack"])
            self.assertEqual(fx.state.announced_coverage(), set())
        finally:
            fx.cleanup()

    def test_quiet_hours_hold_the_note(self):
        self.fx.engine._is_quiet_for = lambda window: True
        self.fx.engine.run_look("morning")
        self.assertEqual(self.fx.transport.sent, [])
        self.assertEqual(self.fx.state.announced_coverage(), set())

    def test_note_survives_finalize(self):
        brief = self.fx.engine.collect_brief("morning")
        report = self.fx.engine.submit_candidates(
            "morning", [], brief_id=brief["brief_id"],
            delivery_mode="final_response")
        out = self.fx.engine.finalize_report(report.report_id)
        self.assertIn("Slack can see", out["final_response"])


class StatusCoverageTests(unittest.TestCase):
    def test_status_shows_slack_and_hubspot_lines(self):
        from proactivity.config import Config
        from proactivity.runtime import PluginRuntime
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.adapters["slack"] = slack({"C1": "sales", "C2": "ops"})
                rt.adapters["hubspot"] = HubSpotAdapter(
                    {"objects": ["deals"], "_request": lambda *a: {}})
                cov = json.loads(rt.tool_status({}))["coverage"]
                self.assertIn("#sales, #ops", cov["slack"]["sees"])
                self.assertIn("DMs", cov["slack"]["cannot_see"])
                self.assertEqual(cov["hubspot"]["sees"],
                                 "deals for all owners")
                self.assertIn("tasks", cov)
            finally:
                rt.close()


if __name__ == "__main__":
    unittest.main()
