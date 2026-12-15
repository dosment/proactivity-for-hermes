"""Issue #56: parked decisions re-surface, expire, and never rot."""

import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from proactivity.adapters.base import Item
from proactivity.state import StateStore
from tests.fakes import EngineFixture, FakeAdapter


def event(source_id="e1", starts_in=12 * 3600, status="open", title="Call"):
    return Item(source="fake", source_id=source_id, timestamp=2000.0,
                kind="task",
                payload={"title": title, "status": status,
                         "starts_at": time.time() + starts_in})


class PendingLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.fx = EngineFixture()
        self.fx.state.set_watermark("fake", 1e12)  # nothing new to poll
        self.adapter = self.fx.adapters["fake"]

    def tearDown(self):
        self.fx.cleanup()

    def _park(self, item, age_hours=30, summary="Confirm the call"):
        self.adapter.set_item(item)
        self.fx.state.mark_seen(item)
        pid = self.fx.state.add_pending(
            "send_message", summary,
            {"category": "send_message", "description": "Reply yes"},
            evidence=[{"source": "fake", "source_id": item.source_id}])
        self.fx.state._conn.execute(
            "UPDATE pending_actions SET created_ts = ? WHERE id = ?",
            (time.time() - age_hours * 3600, pid))
        return pid

    def _sent(self):
        return [t for t, _c in self.fx.transport.sent]

    def test_approaching_deadline_resurfaces_once_per_cooldown(self):
        pid = self._park(event())
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.reminded, [pid])
        self.assertIn("Checking back in (due", self._sent()[-1])
        self.assertIn("Confirm the call", self._sent()[-1])
        self.assertEqual(report.outreach_items[0]["type"], "reminder")
        self.assertEqual(report.outreach_items[0]["pending_id"], pid)
        # Inside the 48h cooldown: quiet.
        report = self.fx.engine.run_look("afternoon")
        self.assertEqual(report.reminded, [])
        self.assertEqual(len(self._sent()), 1)
        row = self.fx.state.get_pending(pid)
        self.assertEqual(row["remind_count"], 1)
        self.assertIsNotNone(row["deadline_ts"])
        # Past the cooldown it may re-surface again.
        self.fx.state._conn.execute(
            "UPDATE pending_actions SET last_reminded_ts = ?",
            (time.time() - 49 * 3600,))
        report = self.fx.engine.run_look("evening")
        self.assertEqual(report.reminded, [pid])

    def test_fresh_or_far_decisions_are_not_reminded(self):
        self._park(event("e1"), age_hours=2)                 # too new
        self._park(event("e2", starts_in=10 * 86400))        # too far
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.reminded, [])
        self.assertEqual(self.fx.transport.sent, [])

    def test_stale_deadline_expires_and_is_logged(self):
        pid = self._park(event(starts_in=-3 * 86400))
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.expired, [pid])
        self.assertEqual(self.fx.state.get_pending(pid)["status"], "expired")
        self.assertEqual(self.fx.state.get_pending(pid)["expired_reason"],
                         "deadline_passed")
        events = [r["event"] for r in self.fx.state.run_log()]
        self.assertIn("pending_expired", events)
        self.assertIn("Letting go of an older item",
                      self._sent()[-1])
        self.assertIn("Confirm the call", self._sent()[-1])
        history = self.fx.state.list_look_history()
        self.assertEqual(history[-1]["expired_ids"], [pid])

    def test_gone_and_completed_expire(self):
        gone = self._park(event("e1"))
        done = self._park(event("e2"))
        self.adapter.remove("e1")
        finished = event("e2", status="done")
        self.adapter.set_item(finished)  # done also changes the hash
        report = self.fx.engine.run_look("morning")
        self.assertEqual(sorted(report.expired), sorted([gone, done]))
        self.assertEqual(self.fx.state.get_pending(gone)["expired_reason"],
                         "gone")
        self.assertEqual(self.fx.state.get_pending(done)["expired_reason"],
                         "completed")

    def test_expiries_aggregate_into_one_line(self):
        for sid in ("e1", "e2", "e3"):
            self._park(event(sid, starts_in=-5 * 86400))
        self.fx.engine.run_look("morning")
        text = self._sent()[-1]
        self.assertIn("Letting go of 3 older items", text)
        self.assertEqual(text.count("Letting go of"), 1)
        self.assertEqual(len(text.strip().splitlines()), 1)

    def test_changed_evidence_is_not_reraised_verbatim(self):
        pid = self._park(event(title="Call at 3pm"))
        moved = event(title="Call moved to 5pm")
        self.adapter.set_item(moved)
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.reminded, [])
        self.assertEqual(report.expired, [pid])
        self.assertEqual(self.fx.state.get_pending(pid)["expired_reason"],
                         "evidence_changed")
        self.assertNotIn("Reminder", self._sent()[-1])

    def test_unreachable_source_never_expires(self):
        pid = self._park(event(starts_in=-5 * 86400))
        self.adapter.available = False
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.expired, [])
        self.assertEqual(self.fx.state.get_pending(pid)["status"], "pending")

    def test_evidence_free_decisions_expire_after_ttl(self):
        # Muse parity: an undated decision past the TTL expires only
        # after it has actually been reminded and given a grace window
        # to answer. A never-reminded item is reminded, not expired, and
        # intervening looks inside the 48h grace window stay quiet
        # instead of re-reminding and resetting the clock forever.
        pid = self.fx.state.add_pending(
            "save_memory", "Remember the gate code",
            {"category": "save_memory", "description": "save it"})
        self.fx.engine.run_look("morning")
        self.assertEqual(self.fx.state.get_pending(pid)["status"], "pending")
        self.fx.state._conn.execute(
            "UPDATE pending_actions SET created_ts = ?",
            (time.time() - 22 * 86400,))
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.expired, [])
        self.assertEqual(report.reminded, [pid])
        first_reminded = self.fx.state.get_pending(pid)["last_reminded_ts"]
        # Intervening looks during the 48h grace window must not spam
        # or overwrite last_reminded_ts.
        self.fx.state._conn.execute(
            "UPDATE pending_actions SET last_reminded_ts = ?",
            (time.time() - 6 * 3600,))
        mid = self.fx.engine.run_look("afternoon")
        self.assertEqual(mid.reminded, [])
        self.assertEqual(mid.expired, [])
        self.assertNotEqual(
            self.fx.state.get_pending(pid)["last_reminded_ts"], first_reminded)
        self.assertEqual(self.fx.state.get_pending(pid)["remind_count"], 1)
        self.fx.state._conn.execute(
            "UPDATE pending_actions SET last_reminded_ts = ?",
            (time.time() - 49 * 3600,))
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.expired, [pid])

    def test_evidence_free_decision_resurfaces_after_a_day(self):
        # Live case (Dec 15, 2026): a decision about drafting a note
        # was parked with no evidence and no deadline; the user said
        # "I'll decide when it pings me" and it never pinged.
        pid = self.fx.state.add_pending(
            "send_message", "Draft a note to a contact",
            {"category": "send_message", "description": "Draft it"})
        self.fx.state._conn.execute(
            "UPDATE pending_actions SET created_ts = ? WHERE id = ?",
            (time.time() - 30 * 3600, pid))
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.reminded, [pid])
        self.assertIn("still waiting on you", self._sent()[-1])
        self.assertIn("Draft a note to a contact", self._sent()[-1])
        # Weekly cadence for undated items: quiet the next look and at 3d,
        # resurfaces again after 7d.
        report = self.fx.engine.run_look("afternoon")
        self.assertEqual(report.reminded, [])
        self.fx.state._conn.execute(
            "UPDATE pending_actions SET last_reminded_ts = ? WHERE id = ?",
            (time.time() - 3 * 86400, pid))
        self.assertEqual(self.fx.engine.run_look("morning").reminded, [])
        self.fx.state._conn.execute(
            "UPDATE pending_actions SET last_reminded_ts = ? WHERE id = ?",
            (time.time() - 8 * 86400, pid))
        self.assertEqual(self.fx.engine.run_look("morning").reminded, [pid])

    def test_undated_evidence_decision_resurfaces(self):
        item = Item(source="fake", source_id="e9", timestamp=2000.0,
                    kind="task", payload={"title": "Call",
                                          "status": "open"})
        pid = self._park(item, summary="Confirm the undated call")
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.reminded, [pid])
        self.assertIn("still waiting on you", self._sent()[-1])
        self.assertIn("Confirm the undated call", self._sent()[-1])

    def test_muted_undated_decision_expires_silently_at_ttl(self):
        pid = self.fx.state.add_pending(
            "send_message", "Send HOA update",
            {"category": "send_message", "description": "HOA note"})
        self.fx.preferences.never_about.append("HOA")
        self.fx.state._conn.execute(
            "UPDATE pending_actions SET created_ts = ? WHERE id = ?",
            (time.time() - 30 * 3600, pid))
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.reminded, [])
        self.assertEqual(self._sent(), [])
        # Past TTL it expires cleanly without leaking the muted topic.
        self.fx.state._conn.execute(
            "UPDATE pending_actions SET created_ts = ? WHERE id = ?",
            (time.time() - 22 * 86400, pid))
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.expired, [pid])
        self.assertEqual(self.fx.state.get_pending(pid)["status"], "expired")
        self.assertEqual(self._sent(), [])

    def test_user_deadline_on_evidence_free_decision_is_honored(self):
        pid = self.fx.state.add_pending(
            "send_message", "Follow up on proposal",
            {"category": "send_message", "description": "Send email"})
        # Far-out custom deadline suppresses the 24h undated cadence.
        self.assertTrue(self.fx.state.set_pending_deadline(
            pid, time.time() + 5 * 86400))
        self.fx.state._conn.execute(
            "UPDATE pending_actions SET created_ts = ? WHERE id = ?",
            (time.time() - 30 * 3600, pid))
        self.assertEqual(self.fx.engine.run_look("morning").reminded, [])
        # Near custom deadline fires even on a freshly parked decision
        # (< 24h old), using dated wording.
        fresh = self.fx.state.add_pending(
            "send_message", "Ping tomorrow morning",
            {"category": "send_message", "description": "Send email"})
        self.assertTrue(self.fx.state.set_pending_deadline(
            fresh, time.time() + 12 * 3600))
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.reminded, [fresh])
        self.assertIn("due ", self._sent()[-1])
        self.assertNotIn("parked with no deadline set", self._sent()[-1])
        # Past deadline + 48h grace expires as deadline_passed.
        self.assertTrue(self.fx.state.set_pending_deadline(
            fresh, time.time() - 72 * 3600))
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.expired, [fresh])
        self.assertEqual(
            self.fx.state.get_pending(fresh)["expired_reason"],
            "deadline_passed")

    def test_user_deadline_overrides_evidence_deadline_and_still_verifies(self):
        item = event("e10", starts_in=12 * 3600, title="Review deck")
        pid = self._park(item, summary="Approve deck review")
        # Snoozing past the lookahead horizon suppresses today's reminder.
        self.assertTrue(self.fx.state.set_pending_deadline(
            pid, time.time() + 5 * 86400))
        self.assertEqual(self.fx.engine.run_look("morning").reminded, [])
        # Underlying completion still expires the snoozed decision.
        self.adapter.set_item(
            event("e10", starts_in=12 * 3600, status="done",
                  title="Review deck"))
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.expired, [pid])
        self.assertEqual(
            self.fx.state.get_pending(pid)["expired_reason"], "completed")

    def test_dry_run_and_failed_delivery_change_nothing(self):
        fx = EngineFixture(dry_run=True)
        try:
            fx.state.set_watermark("fake", 1e12)
            item = event(starts_in=-5 * 86400)
            fx.adapters["fake"].set_item(item)
            pid = fx.state.add_pending(
                "x", "Old", {"category": "x"},
                evidence=[{"source": "fake", "source_id": "e1"}])
            report = fx.engine.run_look("morning")
            self.assertEqual(report.expired, [pid])
            self.assertEqual(fx.state.get_pending(pid)["status"], "pending")
        finally:
            fx.cleanup()
        pid = self._park(event())
        self.fx.router.deliver = lambda text: False
        report = self.fx.engine.run_look("morning")
        self.assertTrue(report.delivery_failed)
        self.assertIsNone(self.fx.state.get_pending(pid)["last_reminded_ts"])

    def test_urgent_and_lookback_skip_the_review(self):
        self._park(event(starts_in=-5 * 86400))
        for window in ("urgent", "lookback"):
            report = self.fx.engine.run_look(window)
            self.assertEqual(report.expired, [])

    def test_low_level_reminders_count_against_cap(self):
        self.fx.preferences.level = "low"
        far = self._park(event("e1", starts_in=30 * 3600))
        soon = self._park(event("e2", starts_in=2 * 3600))
        mid = self._park(event("e3", starts_in=10 * 3600))
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.reminded, [soon, mid])
        self.assertNotIn(far, report.reminded)

    def test_low_level_keeps_a_slot_for_new_work(self):
        self.fx.preferences.level = "low"
        for sid in ("e1", "e2"):
            self._park(event(sid))
        new = Item(source="fake", source_id="n1", timestamp=2e12,
                   kind="task", payload={"title": "New", "status": "open"})
        self.adapter.set_item(new)
        self.fx.state.set_watermark("fake", 1e12)

        def judge(brief):
            from proactivity.gates import Candidate
            return [Candidate(kind="decision", summary="New thing",
                              evidence=[Item.from_dict(brief["items"][0])])]
        report = self.fx.engine.run_look("morning", judge=judge)
        self.assertEqual(len(report.reminded), 1)
        self.assertEqual(report.delivered, ["New thing"])

    def test_closed_hubspot_deal_counts_as_completed(self):
        deal = Item(source="fake", source_id="d1", timestamp=2000.0,
                    kind="deal", payload={"title": "Deal",
                                          "stage": "appointmentscheduled",
                                          "starts_at": time.time() + 3600})
        pid = self._park(deal)
        closed = Item(source="fake", source_id="d1", timestamp=2001.0,
                      kind="deal", payload={"title": "Deal",
                                            "stage": "closedwon",
                                            "starts_at": time.time() + 3600})
        self.adapter.set_item(closed)
        report = self.fx.engine.run_look("morning")
        self.assertEqual(report.expired, [pid])
        self.assertEqual(self.fx.state.get_pending(pid)["expired_reason"],
                         "completed")

    def test_reminder_lines_survive_finalize(self):
        pid = self._park(event())
        brief = self.fx.engine.collect_brief("morning")
        report = self.fx.engine.submit_candidates(
            "morning", [], brief_id=brief["brief_id"],
            delivery_mode="final_response")
        self.assertIn("Checking back in (due", report.final_response)
        self.assertIn("Confirm the call", report.final_response)
        out = self.fx.engine.finalize_report(report.report_id)
        self.assertIn("Checking back in (due", out["final_response"])
        self.assertIn("Confirm the call", out["final_response"])
        self.assertEqual(out["outreach_items"][0]["pending_id"], pid)


class PendingMigrationTests(unittest.TestCase):
    def test_old_state_db_gains_lifecycle_columns(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "state.db"
            conn = sqlite3.connect(str(db))
            conn.execute("""CREATE TABLE pending_actions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_ts REAL NOT NULL, category TEXT NOT NULL,
                summary TEXT NOT NULL, action_json TEXT NOT NULL,
                evidence_json TEXT NOT NULL DEFAULT '[]',
                status TEXT NOT NULL DEFAULT 'pending', decided_ts REAL)""")
            conn.execute(
                "INSERT INTO pending_actions (created_ts, category, summary,"
                " action_json) VALUES (1, 'x', 'old row', '{}')")
            conn.commit()
            conn.close()
            for _ in range(2):  # idempotent
                store = StateStore(db)
                row = store.get_pending(1)
                self.assertEqual(row["remind_count"], 0)
                self.assertIsNone(row["last_reminded_ts"])
                self.assertEqual(row["deadline_user_set"], 0)
                store.close()
            store = StateStore(db)
            self.assertTrue(store.expire_pending(1, "ttl"))
            self.assertEqual(store.get_pending(1)["status"], "expired")
            store.close()


class PendingListTests(unittest.TestCase):
    def test_list_shows_age_and_deadline(self):
        from proactivity.config import Config
        from proactivity.runtime import PluginRuntime
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.state.add_pending("x", "Do it", {"category": "x"},
                                     deadline_ts=time.time() + 3600)
                rows = json.loads(rt.tool_list_pending({}))["pending"]
                self.assertEqual(rows[0]["age"], "0h")
                self.assertTrue(rows[0]["deadline"].endswith("UTC"))
            finally:
                rt.close()

    def test_set_deadline_via_tool_and_slash_command(self):
        from proactivity.config import Config
        from proactivity.runtime import PluginRuntime
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(
                ctx=None,
                config=Config(data_dir=Path(tmp), timezone="UTC"))
            try:
                pid = rt.state.add_pending(
                    "send_message", "Send note",
                    {"category": "send_message", "description": "Send it"})
                res = json.loads(rt.tool_resolve_pending({
                    "id": pid,
                    "decision": "set_deadline",
                    "deadline": "2027-01-15T09:00",
                }))
                self.assertEqual(res["status"], "pending")
                self.assertEqual(res["deadline"], "2027-01-15 09:00 UTC")
                row = rt.state.get_pending(pid)
                self.assertEqual(row["deadline_user_set"], 1)
                self.assertIsNotNone(row["deadline_ts"])

                # Slash command updates and clears deadline.
                res = json.loads(rt.command_proactivity(
                    f"deadline {pid} 2027-01-20"))
                self.assertEqual(res["deadline"], "2027-01-20 00:00 UTC")
                res = json.loads(rt.command_proactivity(
                    f"deadline {pid} off"))
                self.assertIsNone(res["deadline"])
                self.assertEqual(
                    rt.state.get_pending(pid)["deadline_user_set"], 0)

                # Invalid deadline is rejected cleanly.
                bad = json.loads(rt.tool_resolve_pending({
                    "id": pid,
                    "decision": "set_deadline",
                    "deadline": "not-a-date",
                }))
                self.assertIn("error", bad)

                # Issue #72: bare numeric strings, numbers, and past
                # dates/times are rejected so typos never expire a row.
                for bad_val in ("3", 3, 1700000000, "2020-01-01",
                                "2020-01-01T09:00"):
                    res_bad = json.loads(rt.tool_resolve_pending({
                        "id": pid,
                        "decision": "set_deadline",
                        "deadline": bad_val,
                    }))
                    self.assertIn("error", res_bad, f"should reject {bad_val!r}")
                # Slash command rejects bare numbers too.
                res_cmd = json.loads(rt.command_proactivity(f"deadline {pid} 3"))
                self.assertIn("error", res_cmd)
                self.assertIsNone(rt.state.get_pending(pid)["deadline_ts"])

                # Non-pending row refuses set_deadline.
                rt.tool_resolve_pending({"id": pid, "decision": "decline"})
                refused = json.loads(rt.tool_resolve_pending({
                    "id": pid,
                    "decision": "set_deadline",
                    "deadline": "2027-01-20",
                }))
                self.assertIn("error", refused)
                self.assertEqual(refused["status"], "declined")
            finally:
                rt.close()


if __name__ == "__main__":
    unittest.main()
