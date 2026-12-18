"""Issue #55: broken sources are told apart from quiet ones."""

import time
import unittest

from proactivity import health
from proactivity.adapters.base import Item, SourceUnavailable
from proactivity.gates import Candidate
from tests.fakes import EngineFixture, FakeAdapter, make_item


class ClassifyErrorTests(unittest.TestCase):
    def test_auth_rate_network_other(self):
        cases = [
            (SourceUnavailable("HubSpot HTTP 401 on GET /crm"), "auth"),
            (SourceUnavailable("Slack conversations.history error: "
                               "invalid_auth"), "auth"),
            (SourceUnavailable("environment variable HUBSPOT_ACCESS_TOKEN"
                               " is not set"), "auth"),
            (SourceUnavailable("IMAP connect failed: b'[AUTHENTICATIONFAILED]"
                               " Invalid credentials'"), "auth"),
            (SourceUnavailable("HubSpot rate limited (429)"), "rate_limit"),
            (SourceUnavailable("CalDAV request failed: <urlopen error "
                               "timed out>"), "network"),
            (TimeoutError(), "network"),
            (SourceUnavailable("fake source is down"), "other"),
        ]
        for exc, expected in cases:
            self.assertEqual(health.classify_error(exc)[0], expected, exc)

    def test_permission_and_wrapped_causes(self):
        try:
            try:
                raise PermissionError("server not in mcp_allowlist")
            except PermissionError as inner:
                raise SourceUnavailable("MCP call failed") from inner
        except SourceUnavailable as exc:
            self.assertEqual(health.classify_error(exc),
                             ("auth", "permission_denied"))
        self.assertEqual(health.classify_error(FileNotFoundError("x"))[0],
                         "other")
        try:
            try:
                raise ConnectionResetError()
            except ConnectionResetError as inner:
                raise SourceUnavailable("poll failed") from inner
        except SourceUnavailable as exc:
            self.assertEqual(health.classify_error(exc)[0], "network")

    def test_when_keeps_hour_zero_padding(self):
        from datetime import datetime
        ts = datetime(2026, 12, 15, 9, 5).timestamp()
        self.assertEqual(health._when(ts), "Tue Dec 15, 09:05")

    def test_code_never_echoes_exception_text(self):
        exc = SourceUnavailable("HTTP 401 token=sk-SECRET-123")
        cls, code = health.classify_error(exc)
        self.assertEqual(cls, "auth")
        self.assertNotIn("SECRET", code)

    def test_slack_fixed_vocabulary_error_codes(self):
        cases = [
            ("Slack conversations.history error (C01234567): channel_not_found",
             ("other", "channel_not_found")),
            ("Slack conversations.history error (C01234567): not_in_channel",
             ("other", "not_in_channel")),
            ("Slack conversations.history error (C01234567): is_archived",
             ("other", "is_archived")),
            ("Slack conversations.replies error (C01234567): thread_not_found",
             ("other", "thread_not_found")),
            ("Slack conversations.history error (C01234567): "
             "method_not_supported_for_channel_type",
             ("other", "method_not_supported_for_channel_type")),
            ("Slack conversations.history error (C01234567): invalid_auth",
             ("auth", "invalid_auth")),
            ("Slack conversations.history error (C01234567): missing_scope",
             ("auth", "missing_scope")),
            ("Slack conversations.list error: not_allowed_token_type",
             ("auth", "not_allowed_token_type")),
            ("Slack conversations.history error (C01234567): ratelimited",
             ("rate_limit", "rate_limited")),
        ]
        for message, expected in cases:
            cls, code = health.classify_error(SourceUnavailable(message))
            self.assertEqual((cls, code), expected, message)
            self.assertNotIn("C01234567", code)


def info_judge(brief):
    if not brief["items"]:
        return []
    return [Candidate(kind="information", summary="Something changed",
                      evidence=[Item.from_dict(brief["items"][0])])]


class SourceHealthLookTests(unittest.TestCase):
    def setUp(self):
        self.fx = EngineFixture(adapters={
            "fake": FakeAdapter("fake"),
            "hubspot": FakeAdapter("hubspot"),
        })
        for name in self.fx.adapters:
            self.fx.state.set_watermark(name, 1000.0)
        self.hub = self.fx.adapters["hubspot"]

    def tearDown(self):
        self.fx.cleanup()

    def _break_hubspot(self, message="HubSpot HTTP 401 on POST /search"):
        def poll(since):
            raise SourceUnavailable(message)
        self.hub.poll = poll

    def _notices(self):
        return [t for t, _r in self.fx.transport.sent
                if "has been unreachable" in t]

    def test_one_notice_after_three_failed_looks(self):
        self._break_hubspot()
        for window in ("morning", "afternoon"):
            report = self.fx.engine.run_look(window, judge=info_judge)
            self.assertEqual(report.health_notices, [])
        self.assertEqual(self.fx.transport.sent, [])
        report = self.fx.engine.run_look("evening", judge=info_judge)
        self.assertEqual(len(report.health_notices), 1)
        text = self.fx.transport.sent[-1][0]
        self.assertIn("HubSpot has been unreachable since", text)
        self.assertIn("sign-in or permission error", text)
        self.assertIn("running without it", text)
        self.assertNotIn("401", text)
        # Further failing looks stay quiet (once per 7 days).
        for _ in range(3):
            self.fx.engine.run_look("morning", judge=info_judge)
        self.assertEqual(len(self._notices()), 1)

    def test_notice_after_24h_even_with_fewer_looks(self):
        self._break_hubspot()
        self.fx.engine.run_look("morning", judge=info_judge)
        row = self.fx.state.get_source_health("hubspot")
        self.assertEqual(row["consecutive_failures"], 1)
        self.fx.state._conn.execute(
            "UPDATE source_health SET first_fail_ts = ?",
            (time.time() - 25 * 3600,))
        report = self.fx.engine.run_look("morning", judge=info_judge)
        self.assertEqual(len(report.health_notices), 1)

    def test_renotify_after_seven_days(self):
        self._break_hubspot()
        for _ in range(3):
            self.fx.engine.run_look("morning", judge=info_judge)
        self.assertEqual(len(self._notices()), 1)
        self.fx.state._conn.execute(
            "UPDATE source_health SET last_notified_ts = ?",
            (time.time() - 8 * 86400,))
        self.fx.engine.run_look("morning", judge=info_judge)
        self.assertEqual(len(self._notices()), 2)

    def test_recovery_note_only_after_notice(self):
        # Short outage, never reported: silent recovery.
        self._break_hubspot()
        self.fx.engine.run_look("morning", judge=info_judge)
        del self.hub.poll
        self.fx.engine.run_look("afternoon", judge=info_judge)
        self.assertEqual(self.fx.transport.sent, [])
        row = self.fx.state.get_source_health("hubspot")
        self.assertEqual(row["consecutive_failures"], 0)
        # Long outage, reported: exactly one recovery note.
        self._break_hubspot()
        for _ in range(3):
            self.fx.engine.run_look("morning", judge=info_judge)
        del self.hub.poll
        report = self.fx.engine.run_look("afternoon", judge=info_judge)
        self.assertEqual([h["type"] for h in report.health_notices],
                         ["recovery"])
        self.assertIn("HubSpot is reachable again",
                      self.fx.transport.sent[-1][0])
        report = self.fx.engine.run_look("evening", judge=info_judge)
        self.assertEqual(report.health_notices, [])

    def test_urgent_lane_does_not_count_failures(self):
        self._break_hubspot()
        for _ in range(5):
            self.fx.engine.run_look("urgent", judge=info_judge)
        self.assertIsNone(self.fx.state.get_source_health("hubspot"))

    def test_baseline_is_not_a_success(self):
        fx = EngineFixture()
        try:
            fx.engine.run_look("morning", judge=info_judge)
            self.assertIsNone(fx.state.get_source_health("fake"))
            fx.engine.run_look("morning", judge=info_judge)
            self.assertIsNotNone(
                fx.state.get_source_health("fake")["last_ok_ts"])
        finally:
            fx.cleanup()

    def test_notice_survives_low_volume_dial(self):
        self.fx.preferences.level = "low"
        self._break_hubspot()
        for _ in range(3):
            report = self.fx.engine.run_look("morning", judge=info_judge)
        self.assertEqual(len(report.health_notices), 1)

    def test_failed_delivery_does_not_mark_notified(self):
        self._break_hubspot()
        self.fx.engine.run_look("morning", judge=info_judge)
        self.fx.engine.run_look("morning", judge=info_judge)
        self.fx.router.deliver = lambda text: False
        report = self.fx.engine.run_look("morning", judge=info_judge)
        self.assertTrue(report.delivery_failed)
        self.assertIsNone(
            self.fx.state.get_source_health("hubspot")["last_notified_ts"])

    def test_dry_run_records_nothing(self):
        fx = EngineFixture(dry_run=True)
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].available = False
            fx.engine.run_look("morning", judge=info_judge)
            self.assertEqual(fx.state.list_source_health(), {})
        finally:
            fx.cleanup()

    def test_agent_path_notice_in_final_response(self):
        self._break_hubspot()
        for _ in range(2):
            self.fx.engine.run_look("morning", judge=info_judge)
        brief = self.fx.engine.collect_brief("morning")
        report = self.fx.engine.submit_candidates(
            "morning", [], brief_id=brief["brief_id"],
            delivery_mode="final_response")
        self.assertIn("HubSpot has been unreachable", report.final_response)
        finalized = self.fx.engine.finalize_report(report.report_id)
        self.assertIn("HubSpot has been unreachable",
                      finalized["final_response"])


class HeldDuringOutageTests(unittest.TestCase):
    def test_held_items_wait_while_source_is_down_then_age_out(self):
        fx = EngineFixture()
        try:
            fx.engine.held_max_attempts = 1
            fx.state.set_watermark("fake", 1000.0)
            adapter = fx.adapters["fake"]
            adapter.set_item(make_item(ts=2000.0))

            def judge(brief):
                adapter.available = False
                return info_judge(brief)

            fx.engine.run_look("morning", judge=judge)
            self.assertEqual(len(fx.state.list_held()), 1)
            for _ in range(4):
                fx.engine.run_look("morning", judge=lambda b: [])
            self.assertEqual(len(fx.state.list_held()), 1)
            # The notice mentions the waiting item.
            notices = [t for t, _r in fx.transport.sent
                       if "has been unreachable" in t]
            self.assertTrue(notices)
            self.assertIn("1 held item is waiting", notices[0])
            # Past the hard age cap the row expires even while down.
            fx.state._conn.execute(
                "UPDATE held_candidates SET created_ts = ?",
                (time.time() - 15 * 86400,))
            fx.engine.run_look("morning", judge=lambda b: [])
            self.assertEqual(fx.state.list_held(), [])
        finally:
            fx.cleanup()

    def test_notice_does_not_count_rows_aging_out_this_look(self):
        fx = EngineFixture()
        try:
            fx.state.add_held("morning", {"candidate": {}, "items": [
                make_item(ts=2000.0).to_dict()]})
            fx.state._conn.execute(
                "UPDATE held_candidates SET created_ts = ?",
                (time.time() - 15 * 86400,))
            self.assertEqual(fx.engine._held_counts_by_source(), {})
        finally:
            fx.cleanup()


class ActivityLogTests(unittest.TestCase):
    def test_health_only_look_shows_in_log(self):
        import json
        import tempfile
        from pathlib import Path
        from proactivity.config import Config
        from proactivity.runtime import PluginRuntime
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.state.record_look_history("r1", "morning", {
                    "delivered": [], "health_notices": [
                        "Source health: HubSpot has been unreachable"]})
                text = json.loads(rt.tool_activity_log(
                    {"period": "today"}))["summary_text"]
                self.assertIn("source health: HubSpot has been unreachable",
                              text)
                self.assertNotIn("nothing to surface", text)
            finally:
                rt.close()


class StatusTests(unittest.TestCase):
    def test_status_reports_per_source_health(self):
        import json
        import tempfile
        from pathlib import Path
        from proactivity.config import Config
        from proactivity.runtime import PluginRuntime
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config(data_dir=Path(tmp) / "data")
            rt = PluginRuntime(ctx=None, config=cfg)
            try:
                rt.adapters.clear()
                rt.adapters.update({"fake": FakeAdapter("fake"),
                                    "hubspot": FakeAdapter("hubspot")})
                rt.state.record_source_ok("fake")
                rt.state.record_source_failure("hubspot", "auth", "http_401")
                st = json.loads(rt.tool_status({}))["source_health"]
                self.assertEqual(st["fake"]["state"], "ok")
                self.assertIsNotNone(st["fake"]["last_ok"])
                self.assertEqual(st["hubspot"]["state"], "failing")
                self.assertEqual(st["hubspot"]["error"], "auth")
                self.assertEqual(st["hubspot"]["consecutive_failed_looks"], 1)
            finally:
                rt.close()


if __name__ == "__main__":
    unittest.main()
