"""Tests for silent background look-backs and natural conversational outreach."""

from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path

from proactivity.config import Config
from proactivity.gates import Candidate
from proactivity.preferences import Preferences
from proactivity.runtime import PluginRuntime
from proactivity.triggers import desired_jobs
from tests.fakes import EngineFixture, make_item


def _past_ts(seconds: float) -> float:
    return time.time() - seconds


class SilentLookbackTests(unittest.TestCase):
    def test_lookback_parks_decision_silently_and_next_scheduled_look_surfaces_it(self):
        fx = EngineFixture()
        try:
            fx.state.record_session_end(
                "sess-1", ended_ts=_past_ts(3600), context={"platform": "local"})
            lb_brief = fx.engine.collect_brief("lookback")
            lb_report = fx.engine.submit_candidates("lookback", [{
                "kind": "decision",
                "summary": "The follow-up note to Alex never went out — want me to draft it?",
                "session_id": "sess-1",
                "action": {
                    "category": "send_message",
                    "description": "Draft and send note to Alex",
                },
            }], brief_id=lb_brief["brief_id"], delivery_mode="final_response")

            # Look-back is completely silent: nothing sent, [SILENT] response.
            self.assertFalse(lb_report.should_deliver)
            self.assertEqual(lb_report.final_response, "[SILENT]")
            self.assertEqual(lb_report.text, "")
            self.assertEqual(fx.transport.sent, [])
            self.assertEqual(len(lb_report.decisions), 1)
            pid = lb_report.decisions[0]

            row = fx.state.get_pending(pid)
            self.assertEqual(row["status"], "pending")
            self.assertEqual(row["awaiting_first_surface"], 1)
            self.assertEqual(row["remind_count"], 0)

            # Next scheduled look brings it up immediately (no 24h wait),
            # attributed naturally to the earlier chat.
            morning_brief = fx.engine.collect_brief("morning")
            morning = fx.engine.submit_candidates(
                "morning", [], brief_id=morning_brief["brief_id"],
                delivery_mode="final_response")
            self.assertTrue(morning.should_deliver)
            self.assertIn(pid, morning.decisions)
            self.assertEqual(morning.reminded, [])
            self.assertIn("From our earlier chat:", morning.final_response)
            self.assertIn("Alex", morning.final_response)
            self.assertEqual(len(morning.outreach_items), 1)
            self.assertEqual(morning.outreach_items[0]["type"], "decision")
            self.assertTrue(morning.outreach_items[0]["first_surface"])
            self.assertTrue(morning.outreach_items[0]["from_conversation"])

            # Marked surfaced without incrementing remind_count, so the
            # afternoon look stays quiet instead of re-surfacing it.
            row_after = fx.state.get_pending(pid)
            self.assertEqual(row_after["awaiting_first_surface"], 0)
            self.assertEqual(row_after["remind_count"], 0)

            afternoon_brief = fx.engine.collect_brief("afternoon")
            afternoon = fx.engine.submit_candidates(
                "afternoon", [], brief_id=afternoon_brief["brief_id"],
                delivery_mode="final_response")
            self.assertFalse(afternoon.should_deliver)
            self.assertEqual(afternoon.final_response, "[SILENT]")
        finally:
            fx.cleanup()

    def test_lookback_queues_carry_forward_notes_and_scheduled_look_consumes_them(self):
        fx = EngineFixture()
        try:
            fx.state.record_session_end(
                "sess-2", ended_ts=_past_ts(3600), context={"platform": "slack"})
            lb_brief = fx.engine.collect_brief("lookback")
            lb_report = fx.engine.submit_candidates("lookback", [{
                "kind": "information",
                "summary": "The gateway still needs a restart after the config edit",
                "detail": "Mentioned near the end of the session",
                "session_id": "sess-2",
                "topic": "gateway restart",
            }], brief_id=lb_brief["brief_id"], delivery_mode="final_response")

            self.assertEqual(lb_report.final_response, "[SILENT]")
            self.assertEqual(fx.transport.sent, [])
            self.assertEqual(len(fx.state.list_lookback_notes("queued")), 1)

            # Scheduled look sees carry_forwards and can cite session_id.
            brief = fx.engine.collect_brief("morning")
            self.assertEqual(len(brief["carry_forwards"]), 1)
            self.assertEqual(brief["carry_forwards"][0]["session_id"], "sess-2")

            # Unknown session_id is still rejected by VerificationGate.
            morning = fx.engine.submit_candidates("morning", [
                {
                    "kind": "information",
                    "summary": "Fabricated chat note",
                    "session_id": "sess-unknown",
                },
                {
                    "kind": "information",
                    "summary": "The gateway still needs a restart after the config edit",
                    "session_id": "sess-2",
                },
            ], brief_id=brief["brief_id"], delivery_mode="final_response")
            self.assertEqual(morning.rejected, 1)
            self.assertTrue(morning.should_deliver)
            self.assertIn("From our earlier chat:", morning.final_response)
            self.assertNotIn("Fabricated", morning.final_response)

            # Queued carry-forwards are consumed after the scheduled look.
            self.assertEqual(fx.state.list_lookback_notes("queued"), [])
            self.assertEqual(len(fx.state.list_lookback_notes("consumed")), 1)
        finally:
            fx.cleanup()

    def test_lookback_brief_includes_pending_decisions_to_avoid_meta_duplicates(self):
        fx = EngineFixture()
        try:
            pid = fx.state.add_pending(
                "send_message", "Draft note to Alex",
                {"category": "send_message", "description": "Draft note"},
                awaiting_first_surface=True)
            fx.state.record_session_end(
                "sess-3", ended_ts=_past_ts(3600), context={"platform": "local"})
            brief = fx.engine.collect_brief("lookback")
            self.assertEqual(
                brief["pending_decisions"],
                [{"id": pid, "category": "send_message",
                  "summary": "Draft note to Alex"}])
        finally:
            fx.cleanup()

    def test_lookback_permitted_action_executes_silently_without_messaging(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.prefs_file.update("add_permit", "save_memory")
                rt.refresh_preferences()
                rt.state.record_session_end(
                    "sess-mem", ended_ts=_past_ts(3600),
                    context={"platform": "local"})
                brief = json.loads(rt.tool_collect_brief({"window": "lookback"}))
                submit = json.loads(rt.tool_submit_candidates({
                    "window": "lookback",
                    "brief_id": brief["brief_id"],
                    "delivery_mode": "final_response",
                    "candidates": [{
                        "kind": "prepared",
                        "summary": "Remember we chose Vendor B for Q2",
                        "session_id": "sess-mem",
                        "action": {
                            "category": "save_memory",
                            "description": "Save vendor decision",
                            "content": "Chose Vendor B for Q2",
                        },
                    }],
                }))
                self.assertEqual(submit["final_response"], "[SILENT]")
                self.assertFalse(submit["should_deliver"])
                self.assertEqual(len(submit["execute_actions"]), 1)
                self.assertIn("[SILENT]", submit["instruction"])
                self.assertNotIn("proactivity_finalize_report",
                                 submit["instruction"])

                # Issue #73: resolving the silent look-back action queues a
                # one-time notice surfaced on the next scheduled check-in.
                act_id = submit["execute_actions"][0]["id"]
                resolved = json.loads(rt.tool_resolve_pending({
                    "id": act_id, "decision": "done",
                }))
                self.assertEqual(resolved["status"], "done")

                morning_brief = json.loads(
                    rt.tool_collect_brief({"window": "morning"}))
                # Executed action notices are surfaced deterministically,
                # not passed in carry_forwards for the judge to duplicate.
                self.assertNotIn("carry_forwards", morning_brief)
                morning = json.loads(rt.tool_submit_candidates({
                    "window": "morning",
                    "brief_id": morning_brief["brief_id"],
                    "delivery_mode": "final_response",
                    "candidates": [],
                }))
                self.assertTrue(morning["should_deliver"])
                self.assertIn("Remember we chose Vendor B for Q2",
                              morning["final_response"])
                self.assertEqual(morning["outreach_items"][0]["type"],
                                 "executed")
                self.assertTrue(
                    morning["outreach_items"][0]["from_conversation"])

                # Once mentioned, the following look stays quiet.
                afternoon_brief = json.loads(
                    rt.tool_collect_brief({"window": "afternoon"}))
                afternoon = json.loads(rt.tool_submit_candidates({
                    "window": "afternoon",
                    "brief_id": afternoon_brief["brief_id"],
                    "delivery_mode": "final_response",
                    "candidates": [],
                }))
                self.assertFalse(afternoon["should_deliver"])
                self.assertEqual(afternoon["final_response"], "[SILENT]")
            finally:
                rt.close()

    def test_lookback_code_executor_queues_next_check_in_notice(self):
        fx = EngineFixture(preferences=Preferences(permits={"save_memory"}))
        try:
            fx.state.record_session_end(
                "sess-exec", ended_ts=_past_ts(3600),
                context={"platform": "local"})
            ran = []
            lb = fx.engine.run_look(
                "lookback",
                judge=lambda b: [Candidate(
                    kind="prepared",
                    summary="Saved project preference",
                    session_id="sess-exec",
                    action={"category": "save_memory",
                            "description": "Save preference"},
                )],
                executor=lambda c: ran.append(c),
            )
            self.assertEqual(len(ran), 1)
            self.assertEqual(lb.final_response, "[SILENT]")
            self.assertEqual(fx.transport.sent, [])

            morning = fx.engine.run_look("morning")
            self.assertTrue(morning.should_deliver)
            self.assertIn("Saved project preference", fx.transport.sent[-1][0])
            # Consumed after delivery.
            afternoon = fx.engine.run_look("afternoon")
            self.assertFalse(afternoon.should_deliver)
        finally:
            fx.cleanup()

    def test_unseen_expired_lookback_decision_expires_silently(self):
        # Issue #73: if a decision parked silently by a look-back passes its
        # deadline grace window before the user ever saw it, expire it
        # silently instead of announcing "letting go of an older item".
        fx = EngineFixture()
        try:
            pid = fx.state.add_pending(
                "send_message", "Confirm expired follow-up",
                {"category": "send_message", "description": "Send note"},
                deadline_ts=_past_ts(5 * 86400),
                awaiting_first_surface=True,
            )
            report = fx.engine.run_look("morning")
            self.assertEqual(report.expired, [pid])
            self.assertEqual(fx.state.get_pending(pid)["status"], "expired")
            self.assertFalse(report.should_deliver)
            self.assertEqual(fx.transport.sent, [])
        finally:
            fx.cleanup()

    def test_lookback_dry_run_changes_no_state(self):
        fx = EngineFixture(dry_run=True)
        try:
            fx.state.record_session_end(
                "sess-dry", ended_ts=_past_ts(3600),
                context={"platform": "local"})
            brief = fx.engine.collect_brief("lookback")
            report = fx.engine.submit_candidates("lookback", [{
                "kind": "information",
                "summary": "Dry run note",
                "session_id": "sess-dry",
            }], brief_id=brief["brief_id"], delivery_mode="final_response")
            self.assertEqual(report.final_response, "[SILENT]")
            self.assertEqual(fx.state.list_lookback_notes("queued"), [])
            self.assertEqual(len(fx.state.due_lookbacks(time.time(), 1800.0)), 1)
        finally:
            fx.cleanup()

    def test_activity_log_records_silent_lookback_captures(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.state.record_session_end(
                    "sess-log", ended_ts=_past_ts(3600),
                    context={"platform": "local"})
                brief = json.loads(rt.tool_collect_brief({"window": "lookback"}))
                rt.tool_submit_candidates({
                    "window": "lookback",
                    "brief_id": brief["brief_id"],
                    "delivery_mode": "final_response",
                    "candidates": [{
                        "kind": "information",
                        "summary": "Check Q2 renewal status",
                        "session_id": "sess-log",
                    }],
                })
                log = json.loads(rt.tool_activity_log({"period": "today"}))
                self.assertIn("captured silently: Check Q2 renewal status",
                              log["summary_text"])
            finally:
                rt.close()


class NaturalOutreachFormattingTests(unittest.TestCase):
    def test_outreach_has_no_robotic_log_scaffolding(self):
        fx = EngineFixture(preferences=Preferences(permits={"file_write"}))
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(make_item("a1", ts=2000.0, title="Q2 renewal"))
            fx.adapters["fake"].set_item(make_item("a2", ts=2000.0, title="Vendor note"))
            brief = fx.engine.collect_brief("morning")
            report = fx.engine.submit_candidates("morning", [
                {
                    "kind": "information",
                    "summary": "The Q2 renewal deal closes Friday and hasn't moved since Monday.",
                    "evidence": [{"source": "fake", "source_id": "a1"}],
                },
                {
                    "kind": "decision",
                    "summary": "Send the updated timeline to Jordan",
                    "evidence": [{"source": "fake", "source_id": "a2"}],
                    "action": {"category": "send_message",
                               "description": "Send timeline to Jordan"},
                },
            ], brief_id=brief["brief_id"], delivery_mode="final_response")

            self.assertTrue(report.should_deliver)
            text = report.final_response
            self.assertNotIn("Proactivity morning look:", text)
            self.assertNotIn("Decision needed", text)
            self.assertNotIn("/proactivity approve", text)
            self.assertNotIn("(unverified)", text)
            self.assertFalse(any(ln.startswith("- ") for ln in text.splitlines()))
            self.assertIn("Q2 renewal deal closes Friday", text)
            self.assertIn("Send the updated timeline to Jordan — want me to go ahead with this?",
                          text)
            self.assertEqual([i["type"] for i in report.outreach_items],
                             ["info", "decision"])
        finally:
            fx.cleanup()

    def test_channel_agnostic_delivery_keeps_lookback_local(self):
        for target in ("inbox", "slack:D01234567", "telegram", "discord:#updates"):
            cfg = Config(
                data_dir=Path("/tmp/unused"),
                delivery_route="channel",
                delivery_channel=target,
            )
            jobs = {j["name"]: j for j in desired_jobs(cfg)}
            self.assertEqual(jobs["proactivity-look-morning"]["deliver"], target)
            self.assertEqual(jobs["proactivity-lookback-sweep"]["deliver"], "local")
            self.assertFalse(jobs["proactivity-lookback-sweep"]["attach_to_session"])

    def test_activity_log_exposes_recent_delivered_ids_for_feedback(self):
        # Issue #75: conversational feedback needs delivered_id lookup.
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.state.set_watermark("tasks", 1000.0)
                rt.adapters["tasks"].upsert_task(
                    {"id": "t1", "title": "Renew contract", "status": "open"})
                brief = json.loads(rt.tool_collect_brief({"window": "morning"}))
                rt.tool_submit_candidates({
                    "window": "morning",
                    "brief_id": brief["brief_id"],
                    "delivery_mode": "final_response",
                    "candidates": [{
                        "kind": "information",
                        "summary": "Contract renewal is open",
                        "topic": "contract renewals",
                        "evidence": [{"source": "tasks", "source_id": "t1"}],
                    }],
                })
                log = json.loads(rt.tool_activity_log({"period": "today"}))
                recent = log["recent_delivered"]
                self.assertEqual(len(recent), 1)
                did = recent[0]["id"]
                self.assertEqual(recent[0]["summary"], "Contract renewal is open")
                self.assertEqual(recent[0]["topic"], "contract renewals")
                fb = json.loads(rt.tool_feedback({
                    "delivered_id": did, "feedback": "handled",
                }))
                self.assertTrue(fb["ok"])
                self.assertEqual(fb["delivered_id"], did)
            finally:
                rt.close()

    def test_old_lookback_decision_does_not_double_ping_after_first_surface(self):
        # Issue #76: a decision parked Friday evening (60h ago) and first
        # shown Monday morning must not re-remind 3h later Monday afternoon.
        fx = EngineFixture()
        try:
            pid = fx.state.add_pending(
                "send_message", "Send follow-up note to Alex",
                {"category": "send_message", "description": "Send note"},
                awaiting_first_surface=True,
            )
            fx.state._conn.execute(
                "UPDATE pending_actions SET created_ts = ? WHERE id = ?",
                (_past_ts(60 * 3600), pid),
            )
            morning = fx.engine.run_look("morning")
            self.assertIn(pid, morning.decisions)
            self.assertEqual(morning.reminded, [])
            row = fx.state.get_pending(pid)
            self.assertEqual(row["awaiting_first_surface"], 0)
            self.assertIsNotNone(row["surfaced_ts"])

            # Next look a few hours later stays silent (24h clock started at surfaced_ts).
            afternoon = fx.engine.run_look("afternoon")
            self.assertEqual(afternoon.reminded, [])
            self.assertFalse(afternoon.should_deliver)

            # Once 25h pass after surfaced_ts, the normal undated reminder fires.
            fx.state._conn.execute(
                "UPDATE pending_actions SET surfaced_ts = ? WHERE id = ?",
                (_past_ts(25 * 3600), pid),
            )
            next_day = fx.engine.run_look("morning")
            self.assertEqual(next_day.reminded, [pid])
        finally:
            fx.cleanup()

    def test_silent_lookback_runs_during_quiet_hours(self):
        # Issue #77: quiet hours defer user-facing outreach, not silent capture.
        from datetime import datetime
        prefs = Preferences(quiet_hours="21:00-08:00")
        fx = EngineFixture(preferences=prefs)
        try:
            fx.engine._now_fn = lambda: datetime(2026, 12, 15, 22, 30)
            fx.state.record_session_end(
                "sess-night", ended_ts=_past_ts(3600),
                context={"platform": "local"})
            lb_brief = fx.engine.collect_brief("lookback")
            self.assertFalse(lb_brief.get("paused", False))
            lb_report = fx.engine.submit_candidates("lookback", [{
                "kind": "information",
                "summary": "Check deployment logs tomorrow",
                "session_id": "sess-night",
            }], brief_id=lb_brief["brief_id"], delivery_mode="final_response")
            self.assertFalse(lb_report.paused)
            self.assertEqual(lb_report.final_response, "[SILENT]")
            self.assertEqual(len(fx.state.list_lookback_notes("queued")), 1)
            # Scheduled look still respects quiet hours.
            scheduled = fx.engine.collect_brief("evening")
            self.assertTrue(scheduled.get("quiet_hours"))
        finally:
            fx.cleanup()

    def test_low_cap_preserves_overflowed_carry_forward_notes(self):
        # Issue #79: overflowed carry-forwards stay queued under level='low'.
        fx = EngineFixture(preferences=Preferences(level="low"))
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(make_item("a1", ts=2000.0, title="Deal A"))
            fx.adapters["fake"].set_item(make_item("a2", ts=2000.0, title="Deal B"))
            fx.state.add_lookback_note(
                "sess-cf", "decision", "Check on vendor proposal")
            brief = fx.engine.collect_brief("morning")
            self.assertEqual(len(brief["carry_forwards"]), 1)
            report = fx.engine.submit_candidates("morning", [
                {
                    "kind": "decision",
                    "summary": "Approve Deal A",
                    "evidence": [{"source": "fake", "source_id": "a1"}],
                    "action": {"category": "send_message", "description": "Send A"},
                },
                {
                    "kind": "decision",
                    "summary": "Approve Deal B",
                    "evidence": [{"source": "fake", "source_id": "a2"}],
                    "action": {"category": "send_message", "description": "Send B"},
                },
                {
                    "kind": "decision",
                    "summary": "Check on vendor proposal",
                    "session_id": "sess-cf",
                },
            ], brief_id=brief["brief_id"], delivery_mode="final_response")
            self.assertEqual(report.capped_by_level, 1)
            # Overflowed carry-forward stays queued for the next check-in.
            queued = fx.state.list_lookback_notes("queued")
            self.assertEqual(len(queued), 1)
            self.assertEqual(queued[0]["session_id"], "sess-cf")
        finally:
            fx.cleanup()

    def test_low_cap_preserves_second_overflowed_note_from_same_session(self):
        # PR #80 nit 2: if one note from a session is delivered and a second
        # note from the same session overflows low_cap, keep the second queued.
        fx = EngineFixture(preferences=Preferences(level="low"))
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(make_item("a1", ts=2000.0, title="Deal A"))
            fx.state.add_lookback_note("sess-shared", "decision", "First open loop")
            fx.state.add_lookback_note("sess-shared", "decision", "Second open loop")
            brief = fx.engine.collect_brief("morning")
            self.assertEqual(len(brief["carry_forwards"]), 2)
            report = fx.engine.submit_candidates("morning", [
                {
                    "kind": "decision",
                    "summary": "Approve Deal A",
                    "evidence": [{"source": "fake", "source_id": "a1"}],
                    "action": {"category": "send_message", "description": "Send A"},
                },
                {
                    "kind": "decision",
                    "summary": "First open loop",
                    "session_id": "sess-shared",
                },
                {
                    "kind": "decision",
                    "summary": "Second open loop",
                    "session_id": "sess-shared",
                },
            ], brief_id=brief["brief_id"], delivery_mode="final_response")
            self.assertEqual(report.capped_by_level, 1)
            queued = fx.state.list_lookback_notes("queued")
            self.assertEqual([n["summary"] for n in queued], ["Second open loop"])
        finally:
            fx.cleanup()

    def test_activity_log_timestamps_use_configured_timezone(self):
        # PR #80 nit 1: activity log / recent_delivered timestamps honor
        # config.timezone rather than the host server's clock.
        from datetime import datetime
        from zoneinfo import ZoneInfo
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(
                ctx=None,
                config=Config(data_dir=Path(tmp), timezone="Pacific/Auckland"),
            )
            try:
                did = rt.state.record_delivered(
                    "information", "Timezone check", "cron_final_response", [])
                row = rt.state.get_delivered(did)
                expected = datetime.fromtimestamp(
                    float(row["ts"]), tz=ZoneInfo("Pacific/Auckland")
                ).strftime("%Y-%m-%d %H:%M")
                log = json.loads(rt.tool_activity_log({"period": "week"}))
                self.assertEqual(log["recent_delivered"][0]["when"], expected)
            finally:
                rt.close()

    def test_tool_schemas_align_with_natural_outreach_contract(self):
        # Issue #78: tool descriptions must not contradict natural outreach.
        import importlib
        mod = importlib.import_module("__init__")
        registered = {}

        class FakeCtx:
            def register_tool(self, **kw):
                registered[kw["name"]] = kw["schema"]["description"]
            def register_hook(self, *a, **kw):
                pass
            def register_command(self, *a, **kw):
                pass
            def register_skill(self, *a, **kw):
                pass
            def on_unload(self, fn):
                self._unload = fn
            def dispatch_tool(self, *a, **kw):
                raise RuntimeError("unused")

        with tempfile.TemporaryDirectory() as tmp:
            import os
            old = os.environ.get("PROACTIVITY_DATA_DIR")
            os.environ["PROACTIVITY_DATA_DIR"] = tmp
            ctx = FakeCtx()
            try:
                mod.register(ctx)
                self.assertNotIn("verbatim",
                                 registered["proactivity_finalize_report"].lower())
                self.assertNotIn("Tuned:", registered["proactivity_undo_tune"])
                self.assertIn("recent_delivered",
                              registered["proactivity_activity_log"])
            finally:
                if hasattr(ctx, "_unload"):
                    ctx._unload()
                if old is None:
                    os.environ.pop("PROACTIVITY_DATA_DIR", None)
                else:
                    os.environ["PROACTIVITY_DATA_DIR"] = old


if __name__ == "__main__":
    unittest.main()
