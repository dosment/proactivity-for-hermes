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
            pf.update("add_goal", "Spring 10K, 2027-05-15")
            pf.update("add_goal", "Old race, 2025-01-01")
            # Loading archives expired goals automatically.
            loaded = pf.load(today=date(2026, 12, 14))
            self.assertEqual(loaded.goals, ["Spring 10K, 2027-05-15"])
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
                self.assertIn("Email landlord", report.final_response)
                self.assertNotIn("/proactivity approve", report.final_response)
                self.assertEqual(report.outreach_items[0]["pending_id"], pid)

                # Approve directly via slash command: returns plain text
                # (never raw tool JSON), queues execution if inject_message
                # is available, and surfaces in approved_pending_execution.
                out_text = rt.command_proactivity(f"approve {pid}")
                self.assertIn(f"Approved #{pid}", out_text)
                self.assertIn(f"run #{pid}", out_text)
                self.assertNotIn("Execute this action now", out_text)
                self.assertEqual(
                    rt.state.get_pending(pid)["status"], "approved")
                approved_list = json.loads(
                    rt.tool_list_pending({"status": "approved"}))
                self.assertEqual(
                    [p["id"] for p in approved_list["pending"]], [pid])
                brief2 = rt.engine.collect_brief("afternoon")
                self.assertEqual(
                    [p["id"] for p in brief2["approved_pending_execution"]],
                    [pid])
            finally:
                rt.close()

    def test_slash_approve_queues_turn_via_ctx_inject_message(self):
        with tempfile.TemporaryDirectory() as tmp:
            injected = []

            class InjectCtx:
                def inject_message(self, content, role="user", **kwargs):
                    injected.append(content)
                    return True

            rt = PluginRuntime(ctx=InjectCtx(), config=Config(data_dir=Path(tmp)))
            try:
                rt.adapters["tasks"].upsert_task(
                    {"id": "t1", "title": "Renew lease", "status": "open"})
                pid = rt.state.add_pending(
                    "send_message", "Email landlord",
                    {"category": "send_message", "description": "Send email"},
                    evidence=[{"source": "tasks", "source_id": "t1"}])
                out_text = rt.command_proactivity(f"approve {pid}")
                self.assertIn("Queued an agent turn", out_text)
                self.assertEqual(len(injected), 1)
                self.assertIn(f"#{pid}", injected[0])
                self.assertIn("proactivity_resolve_pending", injected[0])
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


# ---------------------------------------------------------------- PR #42 review fixes

class PR42ReviewFixTests(unittest.TestCase):
    def test_lookahead_uses_local_timezone_for_today_date_only_and_floating(self):
        # Issue #34 review: in America/Chicago (UTC-6), a task due today
        # ("2026-12-15") and a floating datetime ("2026-12-15T09:00") must
        # both appear in the 07:00 CST morning look, not vanish as "past UTC".
        from zoneinfo import ZoneInfo
        chi = ZoneInfo("America/Chicago")
        morning_7am = datetime(2026, 12, 15, 7, 0, tzinfo=chi).timestamp()
        window_end = morning_7am + 36 * 3600.0

        with tempfile.TemporaryDirectory() as tmp:
            tasks = TasksAdapter(Path(tmp) / "tasks.json", tz="America/Chicago")
            tasks.upsert_task({
                "id": "due-today", "title": "Pay rent today",
                "status": "open", "due": "2026-12-15",
            })
            tasks.upsert_task({
                "id": "due-9am", "title": "Call dentist",
                "status": "open", "due": "2026-12-15T09:00",
            })
            tasks.upsert_task({
                "id": "due-yesterday", "title": "Already past",
                "status": "open", "due": "2026-12-14",
            })
            up = tasks.upcoming(morning_7am, window_end)
            self.assertEqual(
                sorted(i.source_id for i in up), ["due-9am", "due-today"])

        # Same for CalDAV VALUE=DATE all-day event today in America/Chicago.
        ical_allday = (
            "BEGIN:VCALENDAR\nBEGIN:VEVENT\n"
            "UID:allday-today\nSUMMARY:Tax filing deadline\n"
            "DTSTART;VALUE=DATE:20261215\n"
            "DTSTAMP:20261201T000000Z\n"
            "END:VEVENT\nEND:VCALENDAR\n"
        )
        cal = CalendarAdapter({
            "url": "https://cal.example.com/cal/",
            "timezone": "America/Chicago",
            "_request": lambda u, b, h: _caldav_xml(ical_allday),
        })
        cal_up = cal.upcoming(morning_7am, window_end)
        self.assertEqual([i.source_id for i in cal_up], ["allday-today"])

    def test_low_level_cap_ranks_decisions_first_and_keeps_capped_unseen(self):
        # Issue #36 review: when low level caps at 2, a decision proposed
        # third must outrank pure deadline info, and the capped candidate's
        # evidence must remain unseen for the next look.
        prefs = Preferences(level="low")
        fx = EngineFixture(preferences=prefs)
        try:
            fx.state.set_watermark("fake", 1000.0)
            a = fx.adapters["fake"]
            a.set_item(Item("fake", "d1", 2001.0, "task", {"title": "Deadline 1", "due": "2027-01-01"}))
            a.set_item(Item("fake", "d2", 2002.0, "task", {"title": "Deadline 2", "due": "2027-01-02"}))
            a.set_item(Item("fake", "dec1", 2003.0, "task", {"title": "Approve contract"}))
            brief = fx.engine.collect_brief("morning")
            report = fx.engine.submit_candidates("morning", [
                {"kind": "information", "summary": "Deadline 1",
                 "evidence": [{"source": "fake", "source_id": "d1"}]},
                {"kind": "information", "summary": "Deadline 2",
                 "evidence": [{"source": "fake", "source_id": "d2"}]},
                {"kind": "decision", "summary": "Send signed contract",
                 "evidence": [{"source": "fake", "source_id": "dec1"}],
                 "action": {"category": "send_message",
                            "description": "Send contract"}},
            ], brief_id=brief["brief_id"])
            # Decision won slot 1, Deadline 1 won slot 2, Deadline 2 was capped!
            self.assertEqual(len(report.decisions), 1)
            self.assertEqual(report.delivered, ["Deadline 1"])
            self.assertEqual(report.capped_by_level, 1)

            # Capped Deadline 2 must resurface on the next look!
            brief2 = fx.engine.collect_brief("afternoon")
            self.assertEqual([i["source_id"] for i in brief2["items"]], ["d2"])
        finally:
            fx.cleanup()

    def test_urgent_monitor_fingerprints_caldav_and_imap_when_configured(self):
        # Issue #35 review: urgent monitor script fingerprints remote
        # CalDAV (PROPFIND getctag/getetag) and embeds IMAP coordinates
        # without storing secrets.
        import http.server
        import os
        import threading
        from proactivity.triggers import ensure_urgent_monitor_script

        ctag_box = {"val": "ctag-v1"}

        class DavHandler(http.server.BaseHTTPRequestHandler):
            def do_PROPFIND(self):
                body = (
                    '<?xml version="1.0" encoding="utf-8"?>'
                    '<D:multistatus xmlns:D="DAV:" xmlns:CS="http://calendarserver.org/ns/">'
                    '<D:response><D:propstat><D:prop>'
                    f'<CS:getctag>{ctag_box["val"]}</CS:getctag>'
                    '<D:getetag>"etag-1"</D:getetag>'
                    '</D:prop></D:propstat></D:response>'
                    '</D:multistatus>'
                ).encode()
                self.send_response(207)
                self.send_header("Content-Type", "application/xml")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(("127.0.0.1", 0), DavHandler)
        port = server.server_address[1]
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                cfg = Config(
                    data_dir=base / "plugin-data" / "proactivity",
                    urgent={"enabled": True, "interval_minutes": 15,
                            "override_quiet_hours": False},
                    adapters={
                        "calendar": {
                            "url": f"http://127.0.0.1:{port}/cal/",
                            "username": "u",
                            "password_env": "TEST_PROACTIVITY_DAV_PW",
                        },
                        "email": {
                            "host": "imap.example.invalid",
                            "port": 993,
                            "username": "u@example.com",
                            "password_env": "TEST_PROACTIVITY_IMAP_PW",
                        },
                    },
                )
                st = StateStore(cfg.state_db_path)
                try:
                    scripts_dir = base / "scripts"
                    name = ensure_urgent_monitor_script(cfg, scripts_dir)
                    script = scripts_dir / name
                    script_src = script.read_text(encoding="utf-8")
                    # Secrets must never be written into the script file.
                    self.assertIn("TEST_PROACTIVITY_DAV_PW", script_src)
                    self.assertIn("TEST_PROACTIVITY_IMAP_PW", script_src)
                    self.assertNotIn("super-secret", script_src)

                    env = dict(os.environ)
                    env["TEST_PROACTIVITY_DAV_PW"] = "super-secret"
                    env.pop("TEST_PROACTIVITY_IMAP_PW", None)
                    p1 = subprocess.run([sys.executable, str(script)],
                                        capture_output=True, text=True,
                                        env=env, check=True)
                    self.assertIn("calendar:", p1.stdout)

                    # Changing the server ctag changes the fingerprint!
                    ctag_box["val"] = "ctag-v2"
                    p2 = subprocess.run([sys.executable, str(script)],
                                        capture_output=True, text=True,
                                        env=env, check=True)
                    self.assertIn("calendar:", p2.stdout)
                    self.assertNotEqual(p1.stdout, p2.stdout)
                finally:
                    st.close()
        finally:
            server.shutdown()
            server.server_close()

    def test_atomic_claim_prevents_double_execution_across_two_stores(self):
        # Concurrent queued turn and scheduled look racing to claim the
        # same slash-approved action: only one wins approved -> running.
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config(data_dir=Path(tmp))
            rt1 = PluginRuntime(ctx=None, config=cfg)
            rt2 = PluginRuntime(ctx=None, config=cfg)
            try:
                pid = rt1.state.add_pending(
                    "send_message", "Send contract",
                    {"category": "send_message", "description": "Send"})
                rt1.state.transition_pending_status(pid, "pending", "approved")
                r1 = json.loads(rt1.tool_resolve_pending(
                    {"id": pid, "decision": "claim"}))
                r2 = json.loads(rt2.tool_resolve_pending(
                    {"id": pid, "decision": "claim"}))
                self.assertEqual(r1["status"], "running")
                self.assertIn("action", r1)
                self.assertIn("error", r2)
                self.assertIn("running", r2["error"])
                # Winner marks done from running.
                rd = json.loads(rt1.tool_resolve_pending(
                    {"id": pid, "decision": "done"}))
                self.assertEqual(rd["status"], "done")
            finally:
                rt1.close()
                rt2.close()

    def test_status_reports_urgent_monitor_env_passthrough_note(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config(
                data_dir=Path(tmp),
                urgent={"enabled": True, "interval_minutes": 15,
                        "override_quiet_hours": False},
                adapters={
                    "email": {
                        "host": "imap.example.com", "username": "u",
                        "password_env": "MY_IMAP_PW",
                    },
                    "calendar": {
                        "url": "https://cal.example.com/cal/",
                        "password_env": "MY_CAL_PW",
                    },
                },
            )
            rt = PluginRuntime(ctx=None, config=cfg)
            try:
                st = json.loads(rt.tool_status({}))
                self.assertTrue(st["urgent_enabled"])
                note = st.get("urgent_monitor_note", "")
                self.assertIn("terminal.env_passthrough", note)
                self.assertIn("MY_IMAP_PW", note)
                self.assertIn("MY_CAL_PW", note)
            finally:
                rt.close()


if __name__ == "__main__":
    unittest.main()
