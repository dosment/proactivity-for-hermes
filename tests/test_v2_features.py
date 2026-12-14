"""Comprehensive test suite for Muse-parity v2 features (issues #34 to #41)."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from proactivity.adapters import McpAdapter, ToolAdapter, build_adapters
from proactivity.adapters.base import Item
from proactivity.adapters.calendar_caldav import CalendarAdapter
from proactivity.adapters.tasks_local import TasksAdapter
from proactivity.config import Config
from proactivity.delivery import DeliveryRouter, RecordingTransport
from proactivity.gates import Candidate, PermissionsGate
from proactivity.look import LookEngine
from proactivity.preferences import Preferences, PreferencesFile
from proactivity.runtime import PluginRuntime
from proactivity.state import StateStore
from proactivity.triggers import (
    URGENT_MONITOR_SCRIPT,
    desired_jobs,
    register_triggers,
)
from tests.fakes import EngineFixture, FakeAdapter, make_item


def _caldav_xml(ical: str) -> str:
    return (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">'
        '<D:response><D:propstat><D:prop>'
        f'<C:calendar-data>{ical}</C:calendar-data>'
        '</D:prop></D:propstat></D:response>'
        '</D:multistatus>'
    )


# ---------------------------------------------------------------- #34

class LookAheadTests(unittest.TestCase):
    def test_unchanged_upcoming_task_briefed_once_and_verified(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config(data_dir=Path(tmp))
            rt = PluginRuntime(ctx=None, config=cfg)
            try:
                due_dt = (datetime.now(timezone.utc) + timedelta(hours=12)).strftime(
                    "%Y-%m-%dT%H:%M:%SZ")
                rt.adapters["tasks"].upsert_task({
                    "id": "tryout",
                    "title": "Soccer tryout sign-up",
                    "status": "open",
                    "due": due_dt,
                })
                # Advance watermark past the task's updated_at so it is
                # NOT returned by _poll_new() as changed.
                rt.state.set_watermark("tasks", time.time() + 10.0)

                brief1 = rt.engine.collect_brief("morning")
                self.assertEqual(brief1["changed"], [])
                self.assertEqual(
                    [i["source_id"] for i in brief1["upcoming"]], ["tryout"])

                report1 = rt.engine.submit_candidates("morning", [{
                    "kind": "information",
                    "summary": "Soccer tryout sign-up closes in 12 hours",
                    "evidence": [{"source": "tasks", "source_id": "tryout"}],
                }], brief_id=brief1["brief_id"],
                    delivery_mode="final_response")
                self.assertEqual(report1.delivered,
                                 ["Soccer tryout sign-up closes in 12 hours"])

                # Second look: same occurrence is deduped.
                brief2 = rt.engine.collect_brief("morning")
                self.assertEqual(brief2["upcoming"], [])
            finally:
                rt.close()

    def test_cancelled_upcoming_event_dropped_by_verification(self):
        now = datetime.now(timezone.utc)
        start_str = (now + timedelta(hours=6)).strftime("%Y%m%dT%H%M%SZ")
        end_str = (now + timedelta(hours=7)).strftime("%Y%m%dT%H%M%SZ")
        old_stamp = (now - timedelta(days=10)).strftime("%Y%m%dT%H%M%SZ")

        ical_active = (
            "BEGIN:VCALENDAR\nBEGIN:VEVENT\n"
            "UID:evt-tryout\nSUMMARY:Tryout registration\n"
            f"DTSTART:{start_str}\nDTEND:{end_str}\n"
            f"LAST-MODIFIED:{old_stamp}\n"
            "END:VEVENT\nEND:VCALENDAR\n"
        )
        ical_empty = "BEGIN:VCALENDAR\nEND:VCALENDAR\n"
        state_box = {"xml": _caldav_xml(ical_active)}

        cal = CalendarAdapter({
            "url": "https://cal.example.com/cal/",
            "_request": lambda u, b, h: state_box["xml"],
        })
        fx = EngineFixture(adapters={"calendar": cal})
        try:
            fx.state.set_watermark("calendar", time.time())
            brief = fx.engine.collect_brief("morning")
            self.assertEqual(
                [i["source_id"] for i in brief["upcoming"]], ["evt-tryout"])

            # Event gets cancelled before submit verification!
            state_box["xml"] = _caldav_xml(ical_empty)
            cal._fetch_cache = None
            report = fx.engine.submit_candidates("morning", [{
                "kind": "information",
                "summary": "Tryout registration soon",
                "evidence": [{"source": "calendar", "source_id": "evt-tryout"}],
            }], brief_id=brief["brief_id"])
            self.assertEqual(report.dropped, 1)
            self.assertEqual(report.delivered, [])
        finally:
            fx.cleanup()

    def test_caldav_recurring_event_upcoming_and_fetch_verify(self):
        now = datetime.now(timezone.utc).replace(microsecond=0)
        first_occ = now - timedelta(days=7) + timedelta(hours=4)
        expected_occ = now + timedelta(hours=4)
        ical = (
            "BEGIN:VCALENDAR\nBEGIN:VEVENT\n"
            "UID:evt-weekly\nSUMMARY:Weekly standup\n"
            f"DTSTART:{first_occ.strftime('%Y%m%dT%H%M%SZ')}\n"
            f"DTEND:{(first_occ + timedelta(minutes=30)).strftime('%Y%m%dT%H%M%SZ')}\n"
            "RRULE:FREQ=WEEKLY;INTERVAL=1\n"
            f"LAST-MODIFIED:{(now - timedelta(days=14)).strftime('%Y%m%dT%H%M%SZ')}\n"
            "END:VEVENT\nEND:VCALENDAR\n"
        )
        cal = CalendarAdapter({
            "url": "https://cal.example.com/cal/",
            "_request": lambda u, b, h: _caldav_xml(ical),
        })
        upcoming = cal.upcoming(now.timestamp(), (now + timedelta(hours=24)).timestamp())
        self.assertEqual(len(upcoming), 1)
        self.assertTrue(upcoming[0].source_id.startswith("evt-weekly#"))
        self.assertAlmostEqual(
            upcoming[0].payload["starts_at"], expected_occ.timestamp(), delta=2.0)
        # Verification gate fetch() resolves the expanded occurrence cleanly.
        fetched = cal.fetch(upcoming[0].source_id)
        self.assertIsNotNone(fetched)
        self.assertEqual(fetched.content_hash(), upcoming[0].content_hash())


# ---------------------------------------------------------------- #35

class UrgentLaneTests(unittest.TestCase):
    def test_urgent_leaves_non_urgent_for_scheduled_look_and_dedupes_urgent(self):
        fx = EngineFixture()
        try:
            fx.state.set_watermark("fake", 1000.0)
            adapter = fx.adapters["fake"]
            urgent_item = make_item(source_id="u1", ts=2000.0, title="Flight delayed 2h")
            normal_item = make_item(source_id="n1", ts=2100.0, title="Newsletter arrived")
            adapter.set_item(urgent_item)
            adapter.set_item(normal_item)

            # Urgent look picks up both, delivers ONLY u1.
            u_brief = fx.engine.collect_brief("urgent")
            self.assertEqual(
                sorted(i["source_id"] for i in u_brief["items"]), ["n1", "u1"])
            u_report = fx.engine.submit_candidates("urgent", [{
                "kind": "information",
                "summary": "Your flight is delayed 2 hours",
                "evidence": [{"source": "fake", "source_id": "u1"}],
            }], brief_id=u_brief["brief_id"])
            self.assertEqual(u_report.delivered, ["Your flight is delayed 2 hours"])
            # Watermark did NOT advance past n1!
            self.assertEqual(fx.state.get_watermark("fake"), 1000.0)

            # Next urgent tick sees nothing new (neither u1 nor n1 re-wakes urgent).
            u_brief2 = fx.engine.collect_brief("urgent")
            self.assertEqual(u_brief2["items"], [])

            # Next scheduled look still sees n1, and does NOT repeat u1!
            m_brief = fx.engine.collect_brief("morning")
            self.assertEqual([i["source_id"] for i in m_brief["items"]], ["n1"])
        finally:
            fx.cleanup()

    def test_urgent_cron_job_and_monitor_script_quiet_when_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            hermes_home = Path(tmp)
            data_dir = hermes_home / "plugin-data" / "proactivity"
            cfg = Config(
                data_dir=data_dir,
                urgent={"enabled": True, "interval_minutes": 10,
                        "override_quiet_hours": False},
            )
            state = StateStore(cfg.state_db_path)

            class Ctx:
                def __init__(self, d):
                    self.state = type("S", (), {"data_dir": d})()
                    self.calls = []

                def dispatch_tool(self, name, args):
                    self.calls.append(dict(args))
                    if args.get("action") == "list":
                        return json.dumps({"jobs": []})
                    return json.dumps({"ok": True})

            try:
                state.set_watermark("tasks", time.time())
                ctx = Ctx(data_dir)
                register_triggers(ctx, cfg, state)
                creates = {c["name"]: c for c in ctx.calls
                           if c.get("action") == "create"}
                self.assertIn("proactivity-urgent-sweep", creates)
                self.assertEqual(
                    creates["proactivity-urgent-sweep"]["schedule"],
                    "*/10 * * * *")
                self.assertEqual(
                    creates["proactivity-urgent-sweep"]["monitor"],
                    URGENT_MONITOR_SCRIPT)

                script = hermes_home / "scripts" / URGENT_MONITOR_SCRIPT
                self.assertTrue(script.is_file())
                # Empty -> zero output -> Hermes skips agent run.
                p0 = subprocess.run([sys.executable, str(script)],
                                    capture_output=True, text=True, check=True)
                self.assertEqual(p0.stdout, "")

                # Add a new task -> monitor outputs deterministic fingerprint.
                time.sleep(0.01)
                TasksAdapter(cfg.tasks_path).upsert_task(
                    {"id": "urg-1", "title": "Server down", "status": "open"})
                p1 = subprocess.run([sys.executable, str(script)],
                                    capture_output=True, text=True, check=True)
                self.assertIn("tasks:urg-1:", p1.stdout)
            finally:
                state.close()


# ---------------------------------------------------------------- #36

class VolumeAndQuietHoursTests(unittest.TestCase):
    def test_low_level_drops_non_deadline_info_and_caps_candidates(self):
        prefs = Preferences(level="low")
        fx = EngineFixture(preferences=prefs)
        try:
            fx.state.set_watermark("fake", 1000.0)
            a = fx.adapters["fake"]
            a.set_item(make_item(source_id="i1", ts=2000.0, title="No deadline"))
            a.set_item(Item("fake", "i2", 2001.0, "task", {"title": "Due 1", "due": "2027-01-01"}))
            a.set_item(Item("fake", "i3", 2002.0, "task", {"title": "Due 2", "due": "2027-01-02"}))
            a.set_item(Item("fake", "i4", 2003.0, "task", {"title": "Due 3", "due": "2027-01-03"}))
            brief = fx.engine.collect_brief("morning")
            report = fx.engine.submit_candidates("morning", [
                {"kind": "information", "summary": "Chatter",
                 "evidence": [{"source": "fake", "source_id": "i1"}]},
                {"kind": "information", "summary": "Deadline 1",
                 "evidence": [{"source": "fake", "source_id": "i2"}]},
                {"kind": "information", "summary": "Deadline 2",
                 "evidence": [{"source": "fake", "source_id": "i3"}]},
                {"kind": "information", "summary": "Deadline 3",
                 "evidence": [{"source": "fake", "source_id": "i4"}]},
            ], brief_id=brief["brief_id"])
            # i1 dropped (no deadline/action), i4 dropped by cap=2.
            self.assertEqual(report.delivered, ["Deadline 1", "Deadline 2"])
            self.assertEqual(report.capped_by_level, 2)
        finally:
            fx.cleanup()

    def test_quiet_hours_defers_without_consuming_items(self):
        prefs = Preferences(quiet_hours="21:00-06:30")
        fx = EngineFixture(preferences=prefs)
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(make_item(ts=2000.0))
            # 22:15 local time -> inside overnight quiet hours.
            fx.engine._now_fn = lambda: datetime(2026, 12, 14, 22, 15)
            report = fx.engine.run_look("evening", judge=lambda b: [
                Candidate("information", "Late note",
                          evidence=[Item.from_dict(b["items"][0])])
            ])
            self.assertTrue(report.deferred_quiet_hours)
            self.assertEqual(report.delivered, [])
            self.assertEqual(fx.state.get_watermark("fake"), 1000.0)
            self.assertEqual(fx.transport.sent, [])

            # 07:00 local time -> outside quiet hours -> item is delivered!
            fx.engine._now_fn = lambda: datetime(2026, 12, 15, 7, 0)
            report2 = fx.engine.run_look("morning", judge=lambda b: [
                Candidate("information", "Morning note",
                          evidence=[Item.from_dict(b["items"][0])])
            ])
            self.assertFalse(report2.deferred_quiet_hours)
            self.assertEqual(report2.delivered, ["Morning note"])
        finally:
            fx.cleanup()

    def test_dial_commands_more_less_off_quiet(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                self.assertEqual(json.loads(rt.command_proactivity("less"))["level"], "low")
                self.assertEqual(json.loads(rt.command_proactivity("more"))["level"], "normal")
                self.assertEqual(json.loads(rt.command_proactivity("more"))["level"], "high")
                self.assertEqual(json.loads(rt.command_proactivity("off"))["level"], "off")
                self.assertTrue(rt.preferences.is_paused())
                self.assertEqual(json.loads(rt.command_proactivity("resume"))["level"], "normal")
                q = json.loads(rt.command_proactivity("quiet 21:00-06:30"))
                self.assertEqual(q["quiet_hours"], "21:00-06:30")
            finally:
                rt.close()


# ---------------------------------------------------------------- #37

class GoalsTests(unittest.TestCase):
    def test_goals_round_trip_auto_archive_and_park_proposals(self):
        with tempfile.TemporaryDirectory() as tmp:
            pf = PreferencesFile(Path(tmp) / "PROACTIVITY.md")
            pf.update("add_goal", "Spartan 10K, 2027-05-15")
            pf.update("add_goal", "Old race, 2025-01-01")
            # Loading archives expired goals automatically.
            loaded = pf.load(today=date(2026, 12, 14))
            self.assertEqual(loaded.goals, ["Spartan 10K, 2027-05-15"])
            self.assertEqual(loaded.archived_goals, ["Old race, 2025-01-01"])

            # A proposed goal from look-back always parks (add_goal is consequential).
            st = StateStore(Path(tmp) / "state.db")
            try:
                gate = PermissionsGate(st, permits={"add_goal"})
                verdict, _reason = gate.classify(Candidate(
                    kind="decision",
                    summary="Track 'Learn piano' as a goal?",
                    session_id="s1",
                    action={"category": "add_goal", "description": "Learn piano"},
                ))
                self.assertEqual(verdict, "park")
            finally:
                st.close()


# ---------------------------------------------------------------- #38

class OneTapApprovalTests(unittest.TestCase):
    def test_decision_line_shows_handle_and_slash_approve_decline_work(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.state.set_watermark("tasks", 1000.0)
                rt.adapters["tasks"].upsert_task(
                    {"id": "t1", "title": "Renew lease", "status": "open"})
                brief = rt.engine.collect_brief("morning")
                report = rt.engine.submit_candidates("morning", [{
                    "kind": "decision",
                    "summary": "Email landlord",
                    "evidence": [{"source": "tasks", "source_id": "t1"}],
                    "action": {"category": "send_message",
                               "description": "Email landlord"},
                }], brief_id=brief["brief_id"],
                    delivery_mode="final_response")
                pid = report.decisions[0]
                self.assertIn(f"(#{pid})", report.final_response)
                self.assertIn(f"/proactivity approve {pid}", report.final_response)

                # Approve directly via slash command (no model guessing).
                out = json.loads(rt.command_proactivity(f"approve {pid}"))
                self.assertEqual(out["status"], "approved")
                self.assertEqual(out["action"]["category"], "send_message")
            finally:
                rt.close()

    def test_interactive_decide_uses_ctx_ask_choice(self):
        with tempfile.TemporaryDirectory() as tmp:
            answers = iter(["1", "decline"])

            class ChoiceCtx:
                def ask_choice(self, question, choices):
                    return next(answers)

            rt = PluginRuntime(ctx=ChoiceCtx(), config=Config(data_dir=Path(tmp)))
            try:
                pid = rt.state.add_pending(
                    "send_message", "Send invite",
                    {"category": "send_message", "description": "Send"})
                self.assertEqual(pid, 1)
                out = json.loads(rt.command_proactivity("decide"))
                self.assertEqual(out["status"], "declined")
                self.assertEqual(rt.state.get_pending(pid)["status"], "declined")
            finally:
                rt.close()


# ---------------------------------------------------------------- #39

class ActivityLogAndPermitsTests(unittest.TestCase):
    def test_activity_log_and_permits_timeline(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.command_proactivity("permit file_write")
                rt.command_proactivity("never crypto")
                permits_text = rt.command_proactivity("permits")
                self.assertIn("file_write", permits_text)
                self.assertIn("granted", permits_text)

                rt.state.set_watermark("tasks", 1000.0)
                rt.adapters["tasks"].upsert_task(
                    {"id": "t1", "title": "Write report", "status": "open"})
                rt.adapters["tasks"].upsert_task(
                    {"id": "t2", "title": "Crypto alert", "status": "open"})
                brief = rt.engine.collect_brief("morning")
                report = rt.engine.submit_candidates("morning", [
                    {"kind": "prepared", "summary": "Drafted report",
                     "evidence": [{"source": "tasks", "source_id": "t1"}],
                     "action": {"category": "file_write", "description": "Write"}},
                    {"kind": "information", "summary": "Crypto market moved",
                     "evidence": [{"source": "tasks", "source_id": "t2"}]},
                ], brief_id=brief["brief_id"],
                    delivery_mode="final_response")
                rt.tool_resolve_pending(
                    {"id": report.to_execute[0]["id"], "decision": "done"})

                log_text = rt.command_proactivity("log week")
                self.assertIn("morning look", log_text)
                self.assertIn("Drafted report (done)", log_text)
                self.assertIn("1 blocked (crypto)", log_text)
            finally:
                rt.close()


# ---------------------------------------------------------------- #40

class McpAndToolAdapterTests(unittest.TestCase):
    def test_mcp_calendar_adapter_poll_fetch_and_upcoming(self):
        now = datetime.now(timezone.utc).replace(microsecond=0)
        start_iso = (now + timedelta(hours=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
        end_iso = (now + timedelta(hours=6)).strftime("%Y-%m-%dT%H:%M:%SZ")
        updated_iso = (now - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
        event_rec = {
            "id": "gcal-1",
            "summary": "Dentist appointment",
            "description": "Bring insurance card",
            "updated": updated_iso,
            "start": {"dateTime": start_iso},
            "end": {"dateTime": end_iso},
        }
        calls = []

        def fake_call_mcp(server, tool, args, timeout=30.0):
            calls.append((server, tool, args))
            if tool == "get_event":
                return {"ok": True, "data": event_rec}
            return {"ok": True, "data": {"items": [event_rec]}}

        adapter = McpAdapter("google_calendar", {
            "server": "google-calendar",
            "kind": "event",
            "list_tool": "list_events",
            "list_args": {"calendarId": "primary"},
            "get_tool": "get_event",
            "get_id_arg": "eventId",
            "upcoming_start_arg": "timeMin",
            "upcoming_end_arg": "timeMax",
            "fields": {
                "id": "id",
                "timestamp": "updated",
                "starts_at": ["start.dateTime", "start.date"],
                "ends_at": ["end.dateTime", "end.date"],
                "summary": "summary",
                "description": "description",
            },
            "_call_mcp": fake_call_mcp,
        })
        polled = adapter.poll((now - timedelta(hours=1)).timestamp())
        self.assertEqual(len(polled), 1)
        self.assertEqual(polled[0].source_id, "gcal-1")
        self.assertEqual(polled[0].payload["summary"], "Dentist appointment")

        fetched = adapter.fetch("gcal-1")
        self.assertIsNotNone(fetched)
        self.assertEqual(fetched.content_hash(), polled[0].content_hash())

        up = adapter.upcoming(now.timestamp(), (now + timedelta(hours=12)).timestamp())
        self.assertEqual([i.source_id for i in up], ["gcal-1"])

    def test_build_adapters_wires_mcp_and_tool_adapters(self):
        with tempfile.TemporaryDirectory() as tmp:
            class FakeCtx:
                def call_mcp(self, server, tool, args, timeout=30.0):
                    return {"ok": True, "data": {"items": []}}

                def dispatch_tool(self, tool, args):
                    return json.dumps({"items": []})

            cfg = Config(data_dir=Path(tmp), adapters={
                "gcal": {"type": "mcp", "server": "google-calendar", "list_tool": "list_events"},
                "google_native": {"type": "tool", "list_tool": "google_calendar_list"},
            })
            adapters = build_adapters(cfg, ctx=FakeCtx())
            self.assertIsInstance(adapters["gcal"], McpAdapter)
            self.assertIsInstance(adapters["google_native"], ToolAdapter)


# ---------------------------------------------------------------- #41

class DeliveredFeedbackTests(unittest.TestCase):
    def test_handled_suppresses_resurfacing_and_never_adds_to_never_list(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.state.set_watermark("tasks", 1000.0)
                rt.adapters["tasks"].upsert_task(
                    {"id": "hoa-1", "title": "HOA dues notice", "status": "open"})
                brief = rt.engine.collect_brief("morning")
                rt.engine.submit_candidates("morning", [{
                    "kind": "information",
                    "summary": "HOA dues notice arrived",
                    "evidence": [{"source": "tasks", "source_id": "hoa-1"}],
                }], brief_id=brief["brief_id"],
                    delivery_mode="final_response")

                delivered_id = rt.state.delivered()[0]["id"]
                fb1 = json.loads(rt.command_proactivity(
                    f"feedback {delivered_id} handled"))
                self.assertTrue(fb1["ok"])

                # Unrelated edit to the same item must NOT resurface it.
                time.sleep(0.01)
                rt.adapters["tasks"].upsert_task({
                    "id": "hoa-1",
                    "title": "HOA dues notice (minor note added)",
                    "status": "open",
                })
                brief2 = rt.engine.collect_brief("afternoon")
                self.assertEqual(brief2["items"], [])

                # `never` adds topic to never-list in one step.
                fb2 = json.loads(rt.command_proactivity(
                    f"feedback {delivered_id} never HOA"))
                self.assertTrue(fb2["ok"])
                self.assertIn("HOA", rt.preferences.never_about)

                # Recent feedback appears in future briefs.
                brief3 = rt.engine.collect_brief("evening")
                self.assertGreaterEqual(len(brief3["recent_feedback"]), 2)
            finally:
                rt.close()


if __name__ == "__main__":
    unittest.main()
