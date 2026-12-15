import unittest

from proactivity.gates import Candidate
from proactivity.preferences import Preferences
from tests.fakes import EngineFixture, FakeAdapter, make_item, past_ts


def info_judge(summary="Deadline moved"):
    def judge(brief):
        items = brief["items"]
        if not items:
            return []
        from proactivity.adapters.base import Item
        first = Item.from_dict(items[0])
        return [Candidate(kind="information", summary=summary,
                          evidence=[first])]
    return judge


class LookEngineTests(unittest.TestCase):
    def setUp(self):
        self.fx = EngineFixture()
        self.adapter = self.fx.adapters["fake"]
        # Baseline the watermark in the past so items are briefed.
        self.fx.state.set_watermark("fake", 1000.0)

    def tearDown(self):
        self.fx.cleanup()

    def test_end_to_end_delivery_and_bookkeeping(self):
        self.adapter.set_item(make_item(ts=2000.0))
        report = self.fx.engine.run_look("morning", judge=info_judge())
        self.assertEqual(report.delivered, ["Deadline moved"])
        self.assertEqual(len(self.fx.transport.sent), 1)
        self.assertIn("Deadline moved", self.fx.transport.sent[0][0])
        self.assertEqual(len(self.fx.state.delivered()), 1)
        self.assertEqual(self.fx.state.get_watermark("fake"), 2000.0)

    def test_second_look_is_quiet(self):
        self.adapter.set_item(make_item(ts=2000.0))
        self.fx.engine.run_look("morning", judge=info_judge())
        report = self.fx.engine.run_look("afternoon", judge=info_judge())
        self.assertEqual(report.items_briefed, 0)
        self.assertEqual(report.delivered, [])
        self.assertEqual(len(self.fx.transport.sent), 1)

    def test_first_run_baselines_without_flooding(self):
        fx = EngineFixture()
        try:
            fx.adapters["fake"].set_item(make_item(ts=2000.0))
            report = fx.engine.run_look("morning", judge=info_judge())
            self.assertEqual(report.items_briefed, 0)
            self.assertEqual(fx.transport.sent, [])
            self.assertIsNotNone(fx.state.get_watermark("fake"))
        finally:
            fx.cleanup()

    def test_adapter_failure_keeps_watermark_and_logs(self):
        self.adapter.available = False
        report = self.fx.engine.run_look("morning", judge=info_judge())
        self.assertEqual(report.items_briefed, 0)
        self.assertEqual(self.fx.state.get_watermark("fake"), 1000.0)
        events = [r["event"] for r in self.fx.state.run_log()]
        self.assertIn("adapter_poll_failed", events)
        self.assertEqual(self.fx.transport.sent, [])

    def test_never_list_blocks_candidate(self):
        prefs = Preferences(never_about=["lottery"])
        fx = EngineFixture(preferences=prefs)
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(make_item(ts=2000.0))
            report = fx.engine.run_look(
                "morning", judge=info_judge("Lottery results are in"))
            self.assertEqual(report.blocked_by_preferences, 1)
            self.assertEqual(report.delivered, [])
            self.assertEqual(fx.transport.sent, [])
        finally:
            fx.cleanup()

    def test_paused_look_does_nothing(self):
        from datetime import date, timedelta
        tomorrow = (date.today() + timedelta(days=1)).isoformat()
        prefs = Preferences(paused_until=tomorrow)
        fx = EngineFixture(preferences=prefs)
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(make_item(ts=2000.0))
            report = fx.engine.run_look("morning", judge=info_judge())
            self.assertTrue(report.paused)
            self.assertEqual(fx.transport.sent, [])
        finally:
            fx.cleanup()

    def test_unverifiable_candidate_is_held_not_delivered(self):
        self.adapter.set_item(make_item(ts=2000.0))

        def judge(brief):
            self.adapter.available = False  # source dies before verify
            return info_judge()(brief)

        report = self.fx.engine.run_look("morning", judge=judge)
        self.assertEqual(report.held, 1)
        self.assertEqual(report.delivered, [])
        self.assertEqual(self.fx.transport.sent, [])

    def test_consequential_action_becomes_decision(self):
        self.adapter.set_item(make_item(ts=2000.0))

        def judge(brief):
            from proactivity.adapters.base import Item
            first = Item.from_dict(brief["items"][0])
            return [Candidate(
                kind="decision", summary="Email the landlord?",
                evidence=[first],
                action={"category": "send_message",
                        "description": "Send the staged email"})]

        report = self.fx.engine.run_look("morning", judge=judge)
        self.assertEqual(len(report.decisions), 1)
        pending = self.fx.state.list_pending()
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["category"], "send_message")
        self.assertIn("Email the landlord?", self.fx.transport.sent[0][0])
        self.assertNotIn("Decision needed", self.fx.transport.sent[0][0])
        self.assertEqual(report.outreach_items[0]["type"], "decision")

    def test_dry_run_reports_without_delivering(self):
        fx = EngineFixture(dry_run=True)
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(make_item(ts=2000.0))
            report = fx.engine.run_look("morning", judge=info_judge())
            self.assertTrue(report.dry_run)
            self.assertIn("Deadline moved", report.text)
            self.assertEqual(fx.transport.sent, [])
            self.assertEqual(len(fx.router.dry_run_log), 1)
        finally:
            fx.cleanup()

    def test_collect_and_submit_flow(self):
        self.adapter.set_item(make_item(ts=2000.0))
        brief = self.fx.engine.collect_brief("morning")
        self.assertEqual(len(brief["items"]), 1)
        report = self.fx.engine.submit_candidates("morning", [{
            "kind": "information",
            "summary": "From the agent session",
            "evidence": [{"source": "fake", "source_id": "a1"}],
        }])
        self.assertEqual(report.delivered, ["From the agent session"])
        self.assertEqual(len(self.fx.transport.sent), 1)

    def test_submit_final_response_mode_skips_router(self):
        # Scheduled looks run in cron sessions with no conversation for
        # post_message; the gated text rides back as final_response.
        self.adapter.set_item(make_item(ts=2000.0))
        self.fx.engine.collect_brief("morning")
        report = self.fx.engine.submit_candidates("morning", [{
            "kind": "information",
            "summary": "From the cron session",
            "evidence": [{"source": "fake", "source_id": "a1"}],
        }], delivery_mode="final_response")
        self.assertEqual(self.fx.transport.sent, [])
        self.assertIn("From the cron session", report.final_response)
        self.assertFalse(report.delivery_failed)
        self.assertEqual(len(self.fx.state.delivered()), 1)

    def test_submit_final_response_silent_when_nothing_survives(self):
        self.fx.engine.collect_brief("morning")
        report = self.fx.engine.submit_candidates(
            "morning", [], delivery_mode="final_response")
        self.assertEqual(report.final_response, "[SILENT]")

    def test_lookback_reviews_due_sessions(self):
        self.fx.state.record_session_end(
            "sess-1", ended_ts=past_ts(3600), context={"platform": "cli"})
        brief = self.fx.engine.collect_brief("lookback")
        self.assertEqual(len(brief["lookbacks"]), 1)
        self.assertEqual(brief["lookbacks"][0]["session_id"], "sess-1")
        report = self.fx.engine.run_look("lookback", judge=lambda b: [])
        self.assertEqual(
            self.fx.state.due_lookbacks(past_ts(-10), 1800.0), [])


if __name__ == "__main__":
    unittest.main()
