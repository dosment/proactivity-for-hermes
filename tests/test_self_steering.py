"""Issue #54: preferences that steer themselves from feedback."""

import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from proactivity.adapters.base import Item
from proactivity.config import Config
from proactivity.gates import Candidate, PermissionsGate
from proactivity.preferences import PreferencesFile, parse_preferences
from proactivity.runtime import PluginRuntime
from proactivity.state import StateStore
from tests.fakes import EngineFixture, FakeAdapter, make_item

TOPIC = "hubspot ticket updates"


def judge_for(*specs):
    """Each spec: (summary, topic, kind, with_deadline)."""
    def judge(brief):
        if not brief["items"]:
            return []
        out = []
        for i, (summary, topic, kind, deadline) in enumerate(specs):
            item = Item.from_dict(brief["items"][i % len(brief["items"])])
            if deadline:
                item.payload["due"] = "2030-01-01"
            out.append(Candidate(kind=kind, summary=summary, topic=topic,
                                 evidence=[item]))
        return out
    return judge


class SteeringFixture:
    def __init__(self, auto_tune="soft", level="normal", text_extra=""):
        self.fx = EngineFixture()
        self.path = Path(self.fx.tmp.name) / "PROACTIVITY.md"
        self.prefs_file = PreferencesFile(self.path)
        prefs = self.prefs_file.load()
        prefs.auto_tune = auto_tune
        prefs.level = level
        self.prefs_file.save(prefs)
        if text_extra:
            self.path.write_text(self.path.read_text() + text_extra)
        self.reload()
        self.fx.engine.prefs_file = self.prefs_file
        self.fx.state.set_watermark("fake", 1000.0)
        self.counter = 0

    def reload(self):
        self.fx.engine.preferences = self.prefs_file.load()

    @property
    def prefs(self):
        return self.prefs_file.load()

    def not_useful(self, topic=TOPIC, n=3, feedback="not_useful",
                   source="hubspot"):
        for _ in range(n):
            did = self.fx.state.record_delivered(
                "information", f"{topic} item", "chat", topic=topic,
                source=source)
            self.fx.state.record_feedback(did, feedback, topic=topic,
                                          source=source)

    def new_item(self):
        self.counter += 1
        self.fx.adapters["fake"].set_item(
            make_item(source_id=f"i{self.counter}", ts=2000.0 + self.counter))

    def look(self, judge=None, window="morning"):
        self.new_item()
        judge = judge or judge_for(("Lease renewal is due", "lease",
                                    "information", True))
        return self.fx.engine.run_look(window, judge=judge)

    def sent(self):
        return [t for t, _c in self.fx.transport.sent]

    def cleanup(self):
        self.fx.cleanup()


class PatternTests(unittest.TestCase):
    def test_aggregation_counts_per_topic(self):
        s = SteeringFixture()
        try:
            s.not_useful(n=3)
            s.not_useful(n=1, feedback="useful")
            s.not_useful(topic="client onboarding", n=1, source="slack")
            pats = {p["topic"]: p for p in
                    s.fx.state.feedback_patterns(30)}
            self.assertEqual(pats[TOPIC]["not_useful"], 3)
            self.assertEqual(pats[TOPIC]["useful"], 1)
            self.assertEqual(pats[TOPIC]["sources"], ["hubspot"])
            self.assertEqual(len(pats[TOPIC]["delivered_ids"]), 4)
            self.assertEqual(pats["client onboarding"]["not_useful"], 1)
            brief = s.fx.engine.build_brief("morning", [])
            self.assertEqual(brief["feedback_patterns"][0]["topic"], TOPIC)
        finally:
            s.cleanup()


class AutoTuneTests(unittest.TestCase):
    def setUp(self):
        self.s = SteeringFixture()

    def tearDown(self):
        self.s.cleanup()

    def test_soft_tune_applies_with_notice_on_a_delivered_look(self):
        self.s.not_useful()
        report = self.s.look()
        self.assertEqual(report.tune["mode"], "auto")
        self.assertIn("less about hubspot ticket updates going forward "
                      "(3 marked not useful in 30 days)", self.s.sent()[-1])
        self.assertIn("undo", self.s.sent()[-1])
        self.assertIn(TOPIC, self.s.prefs.less_about)
        self.assertIn("## Less about\n\n- hubspot ticket updates",
                      self.s.path.read_text())
        changes = self.s.fx.state.list_preference_changes("active")
        self.assertEqual(changes[0]["origin"], "auto")
        # Once applied, never re-applied.
        self.s.look(window="afternoon")
        self.assertNotIn("less about hubspot ticket updates",
                         self.s.sent()[-1])

    def test_no_tune_only_ping(self):
        self.s.not_useful()
        report = self.s.fx.engine.run_look("morning", judge=lambda b: [])
        self.assertIsNone(report.tune)
        self.assertEqual(self.s.sent(), [])
        self.assertEqual(self.s.prefs.less_about, [])

    def test_below_threshold_or_offset_by_useful(self):
        self.s.not_useful(n=2)
        self.assertIsNone(self.s.look().tune)
        self.s.not_useful(n=1)
        self.s.not_useful(n=3, feedback="useful")
        self.assertIsNone(self.s.look().tune)

    def test_dry_run_and_failed_delivery_write_nothing(self):
        self.s.not_useful()
        self.s.fx.router.deliver = lambda text: False
        report = self.s.look()
        self.assertTrue(report.delivery_failed)
        self.assertEqual(self.s.prefs.less_about, [])
        self.assertEqual(self.s.fx.state.list_preference_changes(), [])
        self.s.fx.router.dry_run = True
        self.s.look()
        self.assertEqual(self.s.prefs.less_about, [])

    def test_tell_list_and_goal_topics_are_never_tuned(self):
        s = SteeringFixture(text_extra="")
        try:
            s.prefs_file.update("add_tell", "HubSpot ticket updates")
            s.reload()
            s.not_useful()
            self.assertIsNone(s.look().tune)
            s.prefs_file.update("add_goal", "client onboarding, 2030-01-01")
            s.reload()
            s.not_useful(topic="client onboarding")
            self.assertIsNone(s.look().tune)
        finally:
            s.cleanup()

    def test_one_change_per_look(self):
        self.s.not_useful()
        self.s.not_useful(topic="slack standup chatter")
        self.s.look()
        self.assertEqual(len(self.s.prefs.less_about), 1)
        self.s.look(window="afternoon")
        self.assertEqual(len(self.s.prefs.less_about), 2)

    def test_decay_after_sixty_days_spares_hand_written(self):
        self.s.prefs_file.update("add_less", "hand written topic")
        self.s.not_useful()
        self.s.look()
        self.s.fx.state._conn.execute(
            "UPDATE preference_changes SET reinforced_ts = ?",
            (time.time() - 61 * 86400,))
        self.s.fx.state._conn.execute(
            "UPDATE delivered_feedback SET ts = ?",
            (time.time() - 40 * 86400,))
        self.s.reload()
        self.s.look(window="afternoon")
        self.assertEqual(self.s.prefs.less_about, ["hand written topic"])
        self.assertEqual(
            self.s.fx.state.list_preference_changes()[0]["status"],
            "decayed")


class LessAboutTests(unittest.TestCase):
    def test_pure_info_suppressed_deadline_and_high_kept(self):
        s = SteeringFixture()
        try:
            s.prefs_file.update("add_less", TOPIC)
            s.reload()
            report = s.look(judge=judge_for(
                ("Ticket 42 was updated", TOPIC, "information", False)))
            self.assertEqual(report.deprioritized, 1)
            self.assertEqual(s.sent(), [])
            report = s.look(judge=judge_for(
                ("Ticket 43 is due", TOPIC, "information", True)))
            self.assertEqual(report.deprioritized, 0)
            self.assertEqual(len(report.delivered), 1)
            s.prefs_file.update("set_level", "high")
            s.reload()
            report = s.look(judge=judge_for(
                ("Ticket 44 was updated", TOPIC, "information", False)))
            self.assertEqual(report.deprioritized, 0)
        finally:
            s.cleanup()

    def test_less_about_items_rank_last_under_low_cap(self):
        s = SteeringFixture(level="low")
        try:
            s.prefs_file.update("add_less", TOPIC)
            s.reload()
            report = s.look(judge=judge_for(
                ("Ticket due", TOPIC, "information", True),
                ("Lease due", "lease", "information", True),
                ("Car service due", "car", "information", True)))
            self.assertEqual(report.delivered, ["Lease due",
                                                "Car service due"])
        finally:
            s.cleanup()


class ParkedProposalTests(unittest.TestCase):
    def test_ask_mode_parks_instead_of_applying(self):
        s = SteeringFixture(auto_tune="ask")
        try:
            s.not_useful()
            report = s.look()
            self.assertEqual(report.tune["mode"], "park")
            pid = report.tune["id"]
            self.assertIn("Show fewer hubspot ticket updates items?",
                          s.sent()[-1])
            self.assertNotIn("Decision needed", s.sent()[-1])
            self.assertEqual(s.prefs.less_about, [])
            row = s.fx.state.get_pending(pid)
            self.assertEqual(row["category"], "update_preference")
            # Not proposed twice while pending.
            self.assertIsNone(s.look(window="afternoon").tune)
        finally:
            s.cleanup()

    def test_escalates_to_parked_never_after_more_not_useful(self):
        s = SteeringFixture()
        try:
            s.not_useful()
            s.look()
            s.fx.state._conn.execute(
                "UPDATE preference_changes SET ts = ?",
                (time.time() - 60,))
            s.not_useful()
            report = s.look(window="afternoon")
            self.assertEqual(report.tune["operation"], "add_never")
            self.assertEqual(report.tune["mode"], "park")
            self.assertIn("Stop surfacing hubspot ticket updates entirely?",
                          s.sent()[-1])
            self.assertEqual(s.prefs.never_about, [])
        finally:
            s.cleanup()

    def test_update_preference_never_runs_under_a_permit(self):
        cand = Candidate(kind="decision", summary="x", action={
            "category": "update_preference", "operation": "add_never",
            "value": "x"})
        gate = PermissionsGate(None, {"update_preference"})
        self.assertEqual(gate.classify(cand)[0], "park")


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.rt = PluginRuntime(ctx=None,
                                config=Config(data_dir=Path(self.tmp.name)))

    def tearDown(self):
        self.rt.close()
        self.tmp.cleanup()

    def _park(self, op="add_never", value=TOPIC):
        return self.rt.state.add_pending(
            "update_preference", f"Stop surfacing {value}?",
            {"category": "update_preference", "operation": op,
             "value": value, "signal": "3 marked not useful"})

    def test_approve_applies_exact_operation_in_code(self):
        pid = self._park()
        out = self.rt._slash_approve(pid)
        self.assertIn(f"Applied #{pid}", out)
        self.assertIn(TOPIC, self.rt.prefs_file.load().never_about)
        self.assertEqual(self.rt.state.get_pending(pid)["status"], "done")
        log = json.loads(self.rt.tool_activity_log({"period": "today"}))
        self.assertIn("add_never 'hubspot ticket updates', approved, "
                      "applied", log["summary_text"])

    def test_decline_starts_cooldown(self):
        pid = self._park(op="add_less")
        out = json.loads(self.rt.tool_resolve_pending(
            {"id": pid, "decision": "decline"}))
        self.assertEqual(out["status"], "declined")
        self.assertTrue(self.rt.state.preference_change_blocked(
            "add_less", TOPIC))
        self.rt.state._conn.execute(
            "UPDATE preference_changes SET cooldown_until = ?",
            (time.time() - 1,))
        self.assertFalse(self.rt.state.preference_change_blocked(
            "add_less", TOPIC))

    def test_set_level_may_only_lower(self):
        pid = self._park(op="set_level", value="high")
        out = json.loads(self.rt.tool_resolve_pending(
            {"id": pid, "decision": "approve"}))
        self.assertIn("only lower", out["error"])
        self.assertEqual(self.rt.state.get_pending(pid)["status"], "pending")

    def test_undo_reverses_latest_and_blocks_repeat(self):
        self.rt.prefs_file.update("add_less", TOPIC)
        cid = self.rt.state.add_preference_change(
            "add_less", TOPIC, origin="auto", status="active")
        out = json.loads(self.rt.command_proactivity("undo"))
        self.assertEqual(out["undone"], cid)
        self.assertEqual(self.rt.prefs_file.load().less_about, [])
        self.assertTrue(self.rt.state.preference_change_blocked(
            "add_less", TOPIC))
        out = json.loads(self.rt.tool_undo_tune({}))
        self.assertIn("error", out)

    def test_feedback_inherits_topic_and_reinforces(self):
        did = self.rt.state.record_delivered(
            "information", "Ticket 9 updated", "chat",
            refs=[{"source": "hubspot", "source_id": "9"}], topic=TOPIC)
        cid = self.rt.state.add_preference_change(
            "add_less", TOPIC, origin="auto", status="active")
        self.rt.state._conn.execute(
            "UPDATE preference_changes SET reinforced_ts = 1")
        out = json.loads(self.rt.tool_feedback(
            {"delivered_id": did, "feedback": "not_useful"}))
        self.assertEqual(out["topic"], TOPIC)
        pat = self.rt.state.feedback_patterns(30)[0]
        self.assertEqual(pat["sources"], ["hubspot"])
        self.assertGreater(
            self.rt.state.get_preference_change(cid)["reinforced_ts"], 1)
        out = json.loads(self.rt.tool_feedback(
            {"delivered_id": did, "feedback": "useful"}))
        self.assertTrue(out["ok"])

    def test_auto_tune_setting_round_trips(self):
        self.rt.command_proactivity("autotune ask")
        prefs = self.rt.prefs_file.load()
        self.assertEqual(prefs.auto_tune, "ask")
        self.assertIn("auto_tune: ask", self.rt.prefs_file.path.read_text())
        self.assertEqual(parse_preferences(
            "## Settings\n- auto_tune: bogus\n").auto_tune, "soft")


class ReviewFixTests(unittest.TestCase):
    def test_escalation_respects_window_and_useful(self):
        s = SteeringFixture()
        try:
            s.not_useful()
            s.look()
            s.fx.state._conn.execute(
                "UPDATE delivered_feedback SET ts = ?", (time.time() - 120,))
            s.fx.state._conn.execute(
                "UPDATE preference_changes SET ts = ?", (time.time() - 60,))
            s.not_useful()
            s.not_useful(n=3, feedback="useful")
            self.assertIsNone(s.look(window="afternoon").tune)
            # Old marks outside 30 days do not count toward escalation.
            s.fx.state._conn.execute(
                "UPDATE preference_changes SET ts = ?",
                (time.time() - 200 * 86400,))
            s.fx.state._conn.execute(
                "UPDATE delivered_feedback SET ts = ?",
                (time.time() - 100 * 86400,))
            s.not_useful(n=2)
            self.assertIsNone(s.look(window="evening").tune)
        finally:
            s.cleanup()

    def test_manual_remove_less_marks_change_undone(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.prefs_file.update("add_less", "a topic")
                old = rt.state.add_preference_change(
                    "add_less", "b topic", origin="auto", status="active")
                cid = rt.state.add_preference_change(
                    "add_less", "a topic", origin="auto", status="active")
                rt.tool_update_preferences(
                    {"action": "remove_less", "value": "A topic"})
                self.assertEqual(
                    rt.state.get_preference_change(cid)["status"], "undone")
                out = json.loads(rt.tool_undo_tune({}))
                self.assertEqual(out["undone"], old)
            finally:
                rt.close()

    def test_log_sections_stay_separate(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.state.add_preference_change(
                    "add_less", "x", origin="auto", status="active")
                text = json.loads(rt.tool_activity_log(
                    {"period": "today"}))["summary_text"]
                lines = text.splitlines()
                self.assertLess(lines.index(
                    "- No looks recorded in this period."),
                    lines.index("Preference changes:"))
            finally:
                rt.close()

    def test_mixed_case_topics_group_on_read(self):
        s = SteeringFixture()
        try:
            did = s.fx.state.record_delivered("information", "x", "chat")
            for t in ("HubSpot Tickets", "hubspot tickets.", "hubspot tickets"):
                s.fx.state.record_feedback(did, "not_useful", topic=t)
            pats = s.fx.state.feedback_patterns(30)
            self.assertEqual(pats[0]["topic"], "hubspot tickets")
            self.assertEqual(pats[0]["not_useful"], 3)
        finally:
            s.cleanup()

    def test_resolve_refreshes_level_before_checking(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.prefs_file.update("set_level", "low")  # hand edit
                pid = rt.state.add_pending(
                    "update_preference", "q",
                    {"category": "update_preference",
                     "operation": "set_level", "value": "low"})
                out = json.loads(rt.tool_resolve_pending(
                    {"id": pid, "decision": "approve"}))
                self.assertIn("only lower", out["error"])
            finally:
                rt.close()


class MigrationTests(unittest.TestCase):
    def test_old_delivered_tables_gain_topic_and_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "state.db"
            conn = sqlite3.connect(str(db))
            conn.execute("""CREATE TABLE delivered (
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL,
                kind TEXT NOT NULL, summary TEXT NOT NULL,
                route TEXT NOT NULL, refs TEXT NOT NULL DEFAULT '[]')""")
            conn.execute("""CREATE TABLE delivered_feedback (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                delivered_id INTEGER NOT NULL, ts REAL NOT NULL,
                feedback TEXT NOT NULL, topic TEXT NOT NULL DEFAULT '',
                summary TEXT NOT NULL DEFAULT '',
                kind TEXT NOT NULL DEFAULT '',
                refs_json TEXT NOT NULL DEFAULT '[]')""")
            conn.execute("INSERT INTO delivered (ts, kind, summary, route)"
                         " VALUES (?, 'information', 'old', 'chat')",
                         (time.time(),))
            conn.commit()
            conn.close()
            store = StateStore(db)
            try:
                self.assertEqual(store.get_delivered(1)["topic"], "")
                did = store.record_delivered(
                    "information", "new", "chat",
                    refs=[{"source": "slack", "source_id": "x"}],
                    topic="t")
                self.assertEqual(store.get_delivered(did)["source"], "slack")
                store.record_feedback(did, "not_useful", topic="t",
                                      source="slack")
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
