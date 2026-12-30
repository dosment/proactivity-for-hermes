"""Regression tests for the 2026-12-14 external review (issues #1-#25).

Each test names the issue it covers. Several reproduce the exact
scenarios from the issue reports.
"""

import importlib.util
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from proactivity.adapters.base import Item, SourceUnavailable
from proactivity.adapters.calendar_caldav import CalendarAdapter, parse_vevents
from proactivity.adapters.email_imap import EmailAdapter
from proactivity.adapters.tasks_local import TasksAdapter
from proactivity.config import Config, cron_expression, default_data_dir
from proactivity.delivery import DeliveryRouter
from proactivity.gates import Candidate, PermissionsGate
from proactivity.preferences import (Preferences, PreferencesFile,
                                     parse_preferences)
from proactivity.runtime import PluginRuntime
from proactivity.state import StateStore
from proactivity.triggers import desired_jobs, register_triggers
from tests.fakes import EngineFixture, FakeAdapter, make_item, past_ts
from tests.test_registration import FakeCtx

REPO_ROOT = Path(__file__).resolve().parent.parent


# ---------------------------------------------------------------- #1

class ThreadingTests(unittest.TestCase):
    def test_state_store_works_from_another_thread(self):
        # Issue #1: the connection is opened at plugin load; Hermes
        # calls the tools from worker and cron threads.
        with tempfile.TemporaryDirectory() as tmp:
            store = StateStore(Path(tmp) / "state.db")
            errors = []

            def work():
                try:
                    store.set_watermark("tasks", 5.0)
                    store.log("info", "from_thread", "")
                    store.record_session_end("s1", time.time(), {})
                    assert store.get_watermark("tasks") == 5.0
                except Exception as exc:  # noqa: BLE001
                    errors.append(exc)

            thread = threading.Thread(target=work)
            thread.start()
            thread.join()
            self.assertEqual(errors, [])
            store.close()

    def test_runtime_tool_works_from_another_thread(self):
        with tempfile.TemporaryDirectory() as tmp:
            runtime = PluginRuntime(
                ctx=None, config=Config(data_dir=Path(tmp)))
            results = {}

            def work():
                results["status"] = runtime.tool_status({})

            thread = threading.Thread(target=work)
            thread.start()
            thread.join()
            self.assertIn("pending_actions", results["status"])
            runtime.close()


# ---------------------------------------------------------------- #17

class HermesImportTests(unittest.TestCase):
    def test_import_the_way_hermes_loads_plugins(self):
        # Issue #17: Hermes loads directory plugins as the package
        # hermes_plugins.<slug> with submodule_search_locations set to
        # the plugin dir, WITHOUT adding the repo root to sys.path.
        root = str(REPO_ROOT)
        saved_path = list(sys.path)
        saved = {k: sys.modules[k] for k in list(sys.modules)
                 if k == "proactivity" or k.startswith("proactivity.")}
        for key in saved:
            del sys.modules[key]
        sys.path = [p for p in sys.path
                    if os.path.abspath(p or ".") != root]
        try:
            with tempfile.TemporaryDirectory() as tmp:
                os.environ["PROACTIVITY_DATA_DIR"] = tmp
                try:
                    import types
                    parent = types.ModuleType("hermes_plugins")
                    parent.__path__ = []
                    sys.modules["hermes_plugins"] = parent
                    spec = importlib.util.spec_from_file_location(
                        "hermes_plugins.proactivity",
                        REPO_ROOT / "__init__.py",
                        submodule_search_locations=[root])
                    module = importlib.util.module_from_spec(spec)
                    sys.modules["hermes_plugins.proactivity"] = module
                    spec.loader.exec_module(module)
                    ctx = FakeCtx()
                    module.register(ctx)
                    self.assertIn("proactivity_status", ctx.tools)
                    # Close what register opened (issue #1): leaving
                    # the runtime's SQLite connection open leaks a
                    # ResourceWarning at GC time.
                    for callback in ctx.unload_callbacks:
                        callback()
                finally:
                    del os.environ["PROACTIVITY_DATA_DIR"]
        finally:
            sys.path = saved_path
            sys.modules.update(saved)
            for key in [k for k in list(sys.modules)
                        if k.startswith("hermes_plugins")]:
                del sys.modules[key]


# ---------------------------------------------------------------- #2, #3

class LookbackIsolationTests(unittest.TestCase):
    def setUp(self):
        self.fx = EngineFixture()
        self.fx.state.set_watermark("fake", 1000.0)
        self.adapter = self.fx.adapters["fake"]

    def tearDown(self):
        self.fx.cleanup()

    def test_lookback_does_not_consume_source_items(self):
        # The exact repro from issue #2.
        self.adapter.set_item(make_item(ts=2000.0))
        brief = self.fx.engine.collect_brief("lookback")
        self.assertEqual(brief["items"], [])
        self.fx.engine.submit_candidates(
            "lookback", [], brief_id=brief["brief_id"])
        morning = self.fx.engine.collect_brief("morning")
        self.assertEqual(len(morning["items"]), 1)

    def test_lookback_brief_explains_session_search(self):
        self.fx.state.record_session_end(
            "sess-1", ended_ts=past_ts(3600), context={"platform": "cli"})
        brief = self.fx.engine.collect_brief("lookback")
        self.assertEqual(
            [e["session_id"] for e in brief["lookbacks"]], ["sess-1"])
        self.assertIn("session_search", brief["lookback_note"])

    def test_lookback_candidate_cites_session_and_passes_unverified(self):
        self.fx.state.record_session_end(
            "sess-1", ended_ts=past_ts(3600), context={"platform": "cli"})
        brief = self.fx.engine.collect_brief("lookback")
        report = self.fx.engine.submit_candidates("lookback", [{
            "kind": "information",
            "summary": "You promised to send the draft Friday",
            "session_id": "sess-1",
        }], brief_id=brief["brief_id"])
        self.assertEqual(
            report.captured, ["You promised to send the draft Friday"])
        self.assertEqual(report.delivered, [])
        self.assertEqual(report.final_response, "[SILENT]")
        self.assertFalse(report.should_deliver)
        self.assertEqual(report.rejected, 0)
        # Only the briefed look-back was marked done.
        self.assertEqual(
            self.fx.state.due_lookbacks(time.time() + 10, 1800.0), [])
        # The carry-forward is queued for the next scheduled look.
        notes = self.fx.state.list_lookback_notes()
        self.assertEqual(len(notes), 1)
        self.assertEqual(notes[0]["summary"],
                         "You promised to send the draft Friday")


# ---------------------------------------------------------------- #18, #11

class FailingTransport:
    def __init__(self):
        self.sent = []
        self.fail = True

    def __call__(self, text, channel=None):
        if self.fail:
            raise RuntimeError("transport is down")
        self.sent.append((text, channel))


def info_candidate(item, summary="Deadline moved"):
    return Candidate(kind="information", summary=summary, evidence=[item])


class DeliveryFailureTests(unittest.TestCase):
    def _fixture(self, transport, **kwargs):
        fx = EngineFixture(**kwargs)
        fx.router = DeliveryRouter(transport, route="chat")
        fx.engine.router = fx.router
        fx.state.set_watermark("fake", 1000.0)
        return fx

    def test_failed_delivery_consumes_nothing(self):
        # Issue #18: watermarks, seen state, pending rows, and
        # look-backs all stay put so the next look retries.
        transport = FailingTransport()
        fx = self._fixture(transport)
        try:
            adapter = fx.adapters["fake"]
            item = make_item(ts=2000.0)
            adapter.set_item(item)
            fx.state.record_session_end(
                "sess-9", ended_ts=past_ts(3600),
                context={"platform": "cli"})

            def judge(brief):
                first = Item.from_dict(brief["items"][0])
                return [Candidate(
                    kind="decision", summary="Email the landlord?",
                    evidence=[first],
                    action={"category": "send_message",
                            "description": "Send the staged email"})]

            report = fx.engine.run_look("morning", judge=judge)
            self.assertTrue(report.delivery_failed)
            self.assertEqual(fx.state.get_watermark("fake"), 1000.0)
            self.assertTrue(fx.state.is_new_or_changed(
                item.dedupe_key, item.content_hash()))
            self.assertEqual(fx.state.delivered(), [])
            self.assertEqual(fx.state.list_pending(), [])

            transport.fail = False
            report = fx.engine.run_look("morning", judge=judge)
            self.assertFalse(report.delivery_failed)
            self.assertEqual(len(report.decisions), 1)
            self.assertEqual(len(fx.state.list_pending()), 1)
            self.assertEqual(fx.state.get_watermark("fake"), 2000.0)
        finally:
            fx.cleanup()

    def test_dry_run_changes_no_state(self):
        # Issue #11: a dry run must not record deliveries, mark items
        # seen, advance watermarks, create pending rows, or finish
        # look-backs.
        fx = EngineFixture(dry_run=True)
        try:
            fx.state.set_watermark("fake", 1000.0)
            item = make_item(ts=2000.0)
            fx.adapters["fake"].set_item(item)
            fx.state.record_session_end(
                "sess-1", ended_ts=past_ts(3600),
                context={"platform": "cli"})
            report = fx.engine.run_look(
                "morning",
                judge=lambda b: [info_candidate(
                    Item.from_dict(b["items"][0]))])
            self.assertTrue(report.dry_run)
            self.assertIn("Deadline moved", report.text)
            self.assertEqual(fx.state.get_watermark("fake"), 1000.0)
            self.assertTrue(fx.state.is_new_or_changed(
                item.dedupe_key, item.content_hash()))
            self.assertEqual(fx.state.delivered(), [])
            self.assertEqual(fx.state.list_pending(), [])
            self.assertEqual(fx.transport.sent, [])
            lookback = fx.engine.run_look("lookback", judge=lambda b: [])
            self.assertTrue(lookback.dry_run)
            due = fx.state.due_lookbacks(time.time() + 10, 1800.0)
            self.assertEqual([d["session_id"] for d in due], ["sess-1"])
        finally:
            fx.cleanup()


# ---------------------------------------------------------------- #7

class HeldCandidateTests(unittest.TestCase):
    def test_held_candidate_is_persisted_and_retried(self):
        fx = EngineFixture()
        try:
            fx.state.set_watermark("fake", 1000.0)
            adapter = fx.adapters["fake"]
            adapter.set_item(make_item(ts=2000.0))

            def judge(brief):
                adapter.available = False  # source dies before verify
                return [info_candidate(Item.from_dict(brief["items"][0]))]

            report = fx.engine.run_look("morning", judge=judge)
            self.assertEqual(report.held, 1)
            self.assertEqual(len(fx.state.list_held()), 1)
            self.assertEqual(fx.transport.sent, [])

            adapter.available = True
            report = fx.engine.run_look("afternoon", judge=lambda b: [])
            self.assertEqual(report.delivered, ["Deadline moved"])
            self.assertEqual(len(fx.transport.sent), 1)
            self.assertEqual(fx.state.list_held(), [])
        finally:
            fx.cleanup()

    def test_held_candidate_expires_after_max_attempts(self):
        fx = EngineFixture()
        try:
            fx.engine.held_max_attempts = 1
            fx.state.set_watermark("fake", 1000.0)
            adapter = fx.adapters["fake"]
            adapter.set_item(make_item(ts=2000.0))

            def judge(brief):
                adapter.available = False
                return [info_candidate(Item.from_dict(brief["items"][0]))]

            fx.engine.run_look("morning", judge=judge)
            self.assertEqual(len(fx.state.list_held()), 1)
            # Issue #55: the source is still down at the afternoon poll,
            # so the attempt counter is frozen instead of expiring.
            fx.engine.run_look("afternoon", judge=lambda b: [])
            self.assertEqual(len(fx.state.list_held()), 1)
            # The poll recovers but the single item still cannot be
            # fetched: now the attempt counts, and the row expires.
            adapter.poll = lambda since: []
            fx.engine.run_look("evening", judge=lambda b: [])
            self.assertEqual(fx.state.list_held(), [])
        finally:
            fx.cleanup()


# ---------------------------------------------------------------- #5, #6, #25

class EvidenceStrictnessTests(unittest.TestCase):
    def setUp(self):
        self.fx = EngineFixture()
        self.fx.state.set_watermark("fake", 1000.0)
        self.fx.adapters["fake"].set_item(make_item(ts=2000.0))

    def tearDown(self):
        self.fx.cleanup()

    def test_made_up_source_id_is_rejected_not_delivered(self):
        # The exact repro from issue #5.
        brief = self.fx.engine.collect_brief("afternoon")
        report = self.fx.engine.submit_candidates("afternoon", [{
            "kind": "information",
            "summary": "Your flight moved to 6am",
            "evidence": [{"source": "fake", "source_id": "<made-up>"}],
        }], brief_id=brief["brief_id"])
        self.assertEqual(report.rejected, 1)
        self.assertEqual(report.delivered, [])
        self.assertEqual(self.fx.transport.sent, [])

    def test_candidate_without_evidence_is_rejected(self):
        brief = self.fx.engine.collect_brief("morning")
        report = self.fx.engine.submit_candidates("morning", [{
            "kind": "information", "summary": "Trust me",
        }], brief_id=brief["brief_id"])
        self.assertEqual(report.rejected, 1)
        self.assertEqual(self.fx.transport.sent, [])

    def test_dict_returning_rebuild_judge_does_not_crash(self):
        # Issue #6, code path: judges return dicts; the rebuild used
        # to hand a raw dict to the permissions gate.
        adapter = self.fx.adapters["fake"]

        def judge(brief):
            if "rebuild" in brief:
                fresh = brief["rebuild"]["fresh_items"][0]
                return [{
                    "kind": "information",
                    "summary": "Rebuilt from a dict",
                    "evidence": [{"source": fresh["source"],
                                  "source_id": fresh["source_id"]}],
                }]
            first = Item.from_dict(brief["items"][0])
            adapter.set_item(make_item(ts=2000.0, title="Moved"))
            return [{"kind": "information", "summary": "Stale claim",
                     "evidence": [{"source": first.source,
                                   "source_id": first.source_id}]}]

        report = self.fx.engine.run_look("morning", judge=judge)
        self.assertEqual(report.delivered, ["Rebuilt from a dict"])

    def test_changed_candidate_surfaces_for_resubmit_in_agent_path(self):
        adapter = self.fx.adapters["fake"]
        brief = self.fx.engine.collect_brief("morning")
        adapter.set_item(make_item(ts=2000.0, title="Moved"))
        report = self.fx.engine.submit_candidates("morning", [{
            "kind": "information", "summary": "Stale claim",
            "evidence": [{"source": "fake", "source_id": "a1"}],
        }], brief_id=brief["brief_id"])
        self.assertEqual(report.delivered, [])
        self.assertEqual(len(report.changed), 1)
        _cand, fresh_items = report.changed[0]
        self.assertEqual(fresh_items[0].payload["title"], "Moved")

    def test_malformed_candidates_are_skipped_individually(self):
        # Issue #25: one bad dict must not abort the batch or lose
        # the brief.
        brief = self.fx.engine.collect_brief("morning")
        report = self.fx.engine.submit_candidates("morning", [
            {"kind": "information"},  # missing summary
            "garbage",
            {"kind": "information", "summary": "The good one",
             "evidence": [{"source": "fake", "source_id": "a1"}]},
        ], brief_id=brief["brief_id"])
        self.assertEqual(report.invalid_candidates, 2)
        self.assertEqual(report.delivered, ["The good one"])


# ---------------------------------------------------------------- #12

class BriefPersistenceTests(unittest.TestCase):
    def test_submit_with_unknown_brief_id_errors(self):
        fx = EngineFixture()
        try:
            with self.assertRaises(ValueError):
                fx.engine.submit_candidates(
                    "morning", [], brief_id="no-such-brief")
        finally:
            fx.cleanup()

    def test_only_briefed_lookbacks_are_marked_done(self):
        fx = EngineFixture()
        try:
            fx.state.record_session_end(
                "sess-a", ended_ts=past_ts(3600),
                context={"platform": "cli"})
            brief = fx.engine.collect_brief("lookback")
            # sess-b becomes due after the brief was collected.
            fx.state.record_session_end(
                "sess-b", ended_ts=past_ts(3600),
                context={"platform": "cli"})
            fx.engine.submit_candidates(
                "lookback", [], brief_id=brief["brief_id"])
            due = fx.state.due_lookbacks(time.time() + 10, 1800.0)
            self.assertEqual([d["session_id"] for d in due], ["sess-b"])
        finally:
            fx.cleanup()


# ---------------------------------------------------------------- #4

class PermittedActionHandoffTests(unittest.TestCase):
    def test_agent_path_hands_back_instead_of_claiming_done(self):
        prefs = Preferences(permits={"file_write"})
        fx = EngineFixture(preferences=prefs)
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(make_item(ts=2000.0))
            brief = fx.engine.collect_brief("morning")
            report = fx.engine.submit_candidates("morning", [{
                "kind": "prepared", "summary": "Wrote the notes file",
                "evidence": [{"source": "fake", "source_id": "a1"}],
                "action": {"category": "file_write",
                           "description": "Write the notes file"},
            }], brief_id=brief["brief_id"])
            self.assertEqual(len(report.to_execute), 1)
            self.assertEqual(report.executed, [])
            self.assertNotIn("Took care of this", report.text)
            self.assertIn("Running now", report.text)
            pid = report.to_execute[0]["id"]
            self.assertIsNotNone(pid)
            self.assertEqual(
                fx.state.get_pending(pid)["status"], "approved")
        finally:
            fx.cleanup()

    def test_code_path_with_executor_still_reports_done(self):
        prefs = Preferences(permits={"file_write"})
        fx = EngineFixture(preferences=prefs)
        try:
            fx.state.set_watermark("fake", 1000.0)
            item = make_item(ts=2000.0)
            fx.adapters["fake"].set_item(item)
            ran = []

            def judge(brief):
                return [Candidate(
                    kind="prepared", summary="Wrote the notes file",
                    evidence=[Item.from_dict(brief["items"][0])],
                    action={"category": "file_write",
                            "description": "Write the notes file"})]

            report = fx.engine.run_look(
                "morning", judge=judge, executor=lambda c: ran.append(c))
            self.assertEqual(len(ran), 1)
            self.assertEqual(report.executed, ["Wrote the notes file"])
            self.assertIn("Took care of this:", report.text)
        finally:
            fx.cleanup()


# ---------------------------------------------------------------- #20

class PendingTransitionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.runtime = PluginRuntime(
            ctx=None, config=Config(data_dir=Path(self.tmp.name)))
        self.state = self.runtime.state
        self.tasks = self.runtime.adapters["tasks"]
        self.tasks.upsert_task(
            {"id": "a1", "title": "Lease renewal", "status": "open"})
        self.pid = self.state.add_pending(
            "send_message", "Email the landlord",
            {"category": "send_message", "description": "Send it"},
            evidence=[{"source": "tasks", "source_id": "a1"}])

    def tearDown(self):
        # Close through the runtime that owns the store (issue #1).
        self.runtime.close()
        self.tmp.cleanup()

    def _resolve(self, decision, pid=None):
        return json.loads(self.runtime.tool_resolve_pending(
            {"id": pid or self.pid, "decision": decision}))

    def test_double_approve_is_an_error(self):
        self.assertEqual(self._resolve("approve")["status"], "approved")
        out = self._resolve("approve")
        self.assertIn("error", out)
        self.assertEqual(
            self.state.get_pending(self.pid)["status"], "approved")

    def test_done_from_pending_is_an_error(self):
        out = self._resolve("done")
        self.assertIn("error", out)
        self.assertEqual(
            self.state.get_pending(self.pid)["status"], "pending")

    def test_decline_after_approve_is_an_error(self):
        self._resolve("approve")
        out = self._resolve("decline")
        self.assertIn("error", out)
        self.assertEqual(
            self.state.get_pending(self.pid)["status"], "approved")

    def test_approve_blocks_when_evidence_changed(self):
        item = self.tasks.fetch("a1")
        self.state.mark_seen(item)  # the hash from briefing time
        self.tasks.upsert_task(
            {"id": "a1", "title": "Lease terminated", "status": "open"})
        out = self._resolve("approve")
        self.assertIn("error", out)
        self.assertTrue(out.get("evidence_stale"))
        self.assertEqual(
            self.state.get_pending(self.pid)["status"], "pending")

    def test_approve_blocks_when_evidence_gone(self):
        self.tasks._write([])
        out = self._resolve("approve")
        self.assertIn("error", out)
        self.assertEqual(
            self.state.get_pending(self.pid)["status"], "pending")

    def test_resolved_closes_pending_when_evidence_gone(self):
        self.tasks._write([])
        approve_out = self._resolve("approve")
        self.assertTrue(approve_out.get("evidence_stale"))
        self.assertIn("resolved", approve_out.get("hint", ""))
        self.assertIn("error", self._resolve("done"))

        res = self._resolve("resolved")
        self.assertEqual(res, {"id": self.pid, "status": "resolved"})
        row = self.state.get_pending(self.pid)
        self.assertEqual(row["status"], "resolved")
        self.assertIsNotNone(row["decided_ts"])
        self.assertEqual(self.state.list_pending("pending"), [])
        self.assertEqual(
            [r["id"] for r in self.state.list_pending("resolved")],
            [self.pid],
        )

    def test_resolved_rejects_non_pending_status(self):
        self._resolve("approve")
        out = self._resolve("resolved")
        self.assertIn("error", out)
        self.assertEqual(
            self.state.get_pending(self.pid)["status"], "approved")

        pid2 = self.state.add_pending(
            "send_message", "Already resolved test",
            {"category": "send_message", "description": "Send it"},
            evidence=[{"source": "tasks", "source_id": "a1"}])
        self.assertEqual(self._resolve("resolved", pid=pid2)["status"],
                         "resolved")
        out2 = self._resolve("resolved", pid=pid2)
        self.assertIn("error", out2)
        self.assertEqual(
            self.state.get_pending(pid2)["status"], "resolved")

    def test_slash_resolved_command(self):
        bad = json.loads(self.runtime.command_proactivity("resolved nope"))
        self.assertIn("error", bad)
        out = json.loads(
            self.runtime.command_proactivity(f"resolved {self.pid}"))
        self.assertEqual(out, {"id": self.pid, "status": "resolved"})
        self.assertEqual(
            self.state.get_pending(self.pid)["status"], "resolved")


# ---------------------------------------------------------------- #10, #22

class PreferencesReviewTests(unittest.TestCase):
    def test_pause_until_rejects_non_iso_dates(self):
        with tempfile.TemporaryDirectory() as tmp:
            pf = PreferencesFile(Path(tmp) / "PROACTIVITY.md")
            pf.load()
            with self.assertRaises(ValueError):
                pf.update("pause_until", "next monday")
            self.assertIsNone(pf.load().paused_until)

    def test_never_list_matches_word_boundaries(self):
        prefs = Preferences(never_about=["art"])
        self.assertFalse(prefs.is_blocked("Party starts at 7"))
        self.assertTrue(prefs.is_blocked("The art show opens Friday"))

    def test_duplicate_and_empty_updates(self):
        with tempfile.TemporaryDirectory() as tmp:
            pf = PreferencesFile(Path(tmp) / "PROACTIVITY.md")
            pf.load()
            pf.update("add_never", "lottery results")
            pf.update("add_never", "lottery results")  # no-op, no raise
            self.assertEqual(pf.load().never_about, ["lottery results"])
            with self.assertRaises(ValueError) as ctx:
                pf.update("add_never", "")
            self.assertIn("needs a value", str(ctx.exception))

    def test_save_preserves_hand_written_sections(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "PROACTIVITY.md"
            path.write_text(
                "# Proactivity preferences\n\n"
                "## Tell me about\n\n- visa deadlines\n\n"
                "## My own notes\n\n"
                "Remember the thing about Tuesdays.\n",
                encoding="utf-8")
            pf = PreferencesFile(path)
            pf.update("add_never", "spam")
            text = path.read_text(encoding="utf-8")
            self.assertIn("My own notes", text)
            self.assertIn("Remember the thing about Tuesdays.", text)
            prefs = parse_preferences(text)
            self.assertEqual(prefs.tell_about, ["visa deadlines"])
            self.assertEqual(prefs.never_about, ["spam"])

    def test_star_bullets_and_case_insensitive_headings(self):
        prefs = parse_preferences(
            "## never tell me about\n\n* Lottery Results\n")
        self.assertEqual(prefs.never_about, ["Lottery Results"])

    def test_windows_are_steerable_and_briefed(self):
        with tempfile.TemporaryDirectory() as tmp:
            pf = PreferencesFile(Path(tmp) / "PROACTIVITY.md")
            pf.load()
            pf.update("add_window", "mornings only")
            self.assertEqual(pf.load().windows, ["mornings only"])
        fx = EngineFixture(
            preferences=Preferences(windows=["mornings only"]))
        try:
            brief = fx.engine.build_brief("morning", [])
            self.assertEqual(
                brief["preferences"]["windows"], ["mornings only"])
        finally:
            fx.cleanup()


# ---------------------------------------------------------------- #13

class CategoryNormalizationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = StateStore(Path(self.tmp.name) / "state.db")

    def tearDown(self):
        self.state.close()
        self.tmp.cleanup()

    def _classify(self, permits, category, description=""):
        gate = PermissionsGate(self.state, permits)
        cand = Candidate(
            kind="prepared", summary="Do the thing",
            action={"category": category, "description": description})
        return gate.classify(cand)[0]

    def test_case_and_separator_normalization(self):
        self.assertEqual(
            self._classify({"File-Write"}, "file_write"), "execute")
        self.assertEqual(
            self._classify({"file_write"}, "FILE WRITE"), "execute")

    def test_unknown_category_parks_even_when_permitted(self):
        # Issue #13: a send labelled "email" must not run on an
        # "email" permit; the category is not in the vocabulary.
        self.assertEqual(self._classify({"email"}, "email"), "park")

    def test_consequential_description_backstop(self):
        self.assertEqual(
            self._classify({"file_write"}, "file_write",
                           "Send the file to the client"), "park")
        self.assertEqual(
            self._classify({"draft_reply"}, "draft_reply",
                           "Draft an email to the client"), "execute")


# ---------------------------------------------------------------- #9

class ExplodingAdapter(FakeAdapter):
    def poll(self, since):
        raise ValueError("parser exploded")


class AdapterContainmentTests(unittest.TestCase):
    def test_one_broken_adapter_does_not_abort_the_look(self):
        good = FakeAdapter("good")
        bad = ExplodingAdapter("bad")
        fx = EngineFixture(adapters={"good": good, "bad": bad})
        try:
            fx.state.set_watermark("good", 1000.0)
            fx.state.set_watermark("bad", 1000.0)
            good.set_item(make_item(source="good", ts=2000.0))

            def judge(brief):
                return [info_candidate(Item.from_dict(brief["items"][0]))]

            report = fx.engine.run_look("morning", judge=judge)
            self.assertEqual(report.delivered, ["Deadline moved"])
            self.assertEqual(fx.state.get_watermark("bad"), 1000.0)
            events = [r["event"] for r in fx.state.run_log()]
            self.assertIn("adapter_poll_failed", events)
        finally:
            fx.cleanup()

    def test_malformed_tasks_file_is_unavailable_not_fatal(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tasks.json"
            path.write_text("{oops", encoding="utf-8")
            adapter = TasksAdapter(path)
            with self.assertRaises(SourceUnavailable):
                adapter.poll(0.0)


# ---------------------------------------------------------------- #8, #21, #3

class CronCtx:
    """A cronjob_manage stand-in with structured list output."""

    def __init__(self, jobs=(), fail_list=False):
        self.jobs = {j["name"]: dict(j) for j in jobs}
        self.calls = []
        self.fail_list = fail_list

    def dispatch_tool(self, name, args):
        self.calls.append(dict(args))
        action = args["action"]
        if action == "list":
            if self.fail_list:
                raise RuntimeError("list broke")
            return json.dumps({"jobs": list(self.jobs.values())})
        if action in ("create", "update"):
            self.jobs[args["name"]] = {
                "name": args["name"], "schedule": args["schedule"],
                "prompt": args["prompt"], "deliver": args.get("deliver")}
            return json.dumps({"ok": True})
        if action == "remove":
            self.jobs.pop(args["name"], None)
            return json.dumps({"ok": True})
        return json.dumps({"ok": True})


class CronReconciliationTests(unittest.TestCase):
    def _register(self, ctx, config=None):
        with tempfile.TemporaryDirectory() as tmp:
            state = StateStore(Path(tmp) / "state.db")
            try:
                backend, lines = register_triggers(
                    ctx, config or Config(data_dir=Path(tmp)), state)
                return backend, lines
            finally:
                state.close()

    def test_matching_jobs_are_left_alone(self):
        cfg = Config(data_dir=Path("/tmp/unused"))
        ctx = CronCtx(jobs=desired_jobs(cfg))
        _backend, lines = self._register(ctx, cfg)
        self.assertTrue(all("present" in l for l in lines))
        self.assertEqual(
            [c for c in ctx.calls if c["action"] == "create"], [])

    def test_config_change_updates_the_job(self):
        cfg = Config(data_dir=Path("/tmp/unused"))
        existing = desired_jobs(cfg)
        changed = Config(data_dir=Path("/tmp/unused"),
                         look_times={"morning": "08:30",
                                     "afternoon": "13:00",
                                     "evening": "19:00"})
        ctx = CronCtx(jobs=existing)
        _backend, lines = self._register(ctx, changed)
        updates = [c for c in ctx.calls if c["action"] == "update"]
        self.assertEqual(len(updates), 1)
        self.assertEqual(updates[0]["name"], "proactivity-look-morning")
        self.assertEqual(updates[0]["schedule"], "30 8 * * *")
        self.assertTrue(any("updated" in l for l in lines))

    def test_stale_proactivity_jobs_are_removed(self):
        cfg = Config(data_dir=Path("/tmp/unused"))
        jobs = desired_jobs(cfg) + [{
            "name": "proactivity-look-brunch", "schedule": "0 11 * * *",
            "prompt": "old", "deliver": None}]
        ctx = CronCtx(jobs=jobs)
        self._register(ctx, cfg)
        removes = [c for c in ctx.calls if c["action"] == "remove"]
        self.assertEqual([r["name"] for r in removes],
                         ["proactivity-look-brunch"])

    def test_failed_list_creates_nothing_and_falls_back(self):
        ctx = CronCtx(fail_list=True)
        backend, lines = self._register(ctx)
        self.assertEqual(
            [c for c in ctx.calls if c["action"] == "create"], [])
        self.assertIn("manifest", lines[0])

    def test_jobs_preload_skill_and_combine_deliver_targets(self):
        jobs = desired_jobs(Config(data_dir=Path("/tmp/unused")))
        for job in jobs:
            self.assertEqual(job["skills"], ["proactivity:proactivity"])
            # Issue #8: attach_to_session is the real Hermes
            # argument; continuable was unknown and ignored.
            if job["window"] == "lookback":
                self.assertFalse(job["attach_to_session"])
                self.assertEqual(job["deliver"], "local")
            else:
                self.assertTrue(job["attach_to_session"])
            self.assertNotIn("continuable", job)
            # Issue #3: no monitor field. Hermes requires a string
            # there and the dict form crashed cronjob_manage.
            self.assertNotIn("monitor", job)
        both = desired_jobs(Config(
            data_dir=Path("/tmp/unused"), delivery_route="both",
            delivery_channel="telegram"))
        scheduled = [j for j in both if j["window"] != "lookback"]
        lookback = [j for j in both if j["window"] == "lookback"][0]
        self.assertTrue(
            all(j["deliver"] == "origin,telegram" for j in scheduled))
        self.assertEqual(lookback["deliver"], "local")


# ---------------------------------------------------------------- #14, #23

ICAL_VALARM = """BEGIN:VCALENDAR
BEGIN:VEVENT
UID:evt-alarm
SUMMARY: Real summary
DESCRIPTION: Real description
DTSTART:20261220T150000Z
DTSTAMP:20261214T120000Z
BEGIN:VALARM
ACTION:DISPLAY
DESCRIPTION: Reminder text
SUMMARY: Alarm summary
TRIGGER:-PT15M
END:VALARM
END:VEVENT
END:VCALENDAR
"""

ICAL_TZID = """BEGIN:VCALENDAR
BEGIN:VEVENT
UID:evt-tz
SUMMARY: Call
DTSTART;TZID=America/Chicago:20261215T090000
DTSTAMP:20261214T120000Z
END:VEVENT
END:VCALENDAR
"""

ICAL_RECURRING = """BEGIN:VCALENDAR
BEGIN:VEVENT
UID:evt-rec
SUMMARY: Weekly sync
DTSTART:20261220T150000Z
DTSTAMP:20261214T120000Z
END:VEVENT
BEGIN:VEVENT
UID:evt-rec
RECURRENCE-ID:20261220T150000Z
SUMMARY: Weekly sync (moved)
DTSTART:20261220T170000Z
DTSTAMP:20261214T120000Z
END:VEVENT
END:VCALENDAR
"""


def caldav_xml(ical: str) -> str:
    return f"""<?xml version="1.0"?>
<D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:response><D:propstat><D:prop>
    <C:calendar-data>{ical}</C:calendar-data>
  </D:prop></D:propstat></D:response>
</D:multistatus>"""


class CalDAVReviewTests(unittest.TestCase):
    def test_valarm_does_not_overwrite_event_fields(self):
        events = parse_vevents(ICAL_VALARM)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["summary"], "Real summary")
        self.assertEqual(events[0]["description"], "Real description")

    def test_tzid_is_read_in_its_own_zone(self):
        events = parse_vevents(ICAL_TZID)
        expected = datetime(2026, 12, 15, 15, 0,
                            tzinfo=timezone.utc).timestamp()
        self.assertEqual(events[0]["dtstart"], expected)

    def test_text_escapes_are_decoded(self):
        events = parse_vevents(
            "BEGIN:VEVENT\nUID:e1\nSUMMARY:Meet\\, greet\\nNow\n"
            "DTSTAMP:20261214T120000Z\nEND:VEVENT\n")
        self.assertEqual(events[0]["summary"], "Meet, greet\nNow")

    def test_recurring_override_has_its_own_id(self):
        adapter = CalendarAdapter({
            "url": "https://cal.example.com/cal/",
            "_request": lambda url, body, headers: caldav_xml(ICAL_RECURRING),
        })
        items = adapter.poll(0.0)
        ids = sorted(i.source_id for i in items)
        self.assertEqual(ids, ["evt-rec", "evt-rec#20261220T150000Z"])
        master = adapter.fetch("evt-rec")
        self.assertEqual(master.payload["summary"], "Weekly sync")
        override = adapter.fetch("evt-rec#20261220T150000Z")
        self.assertEqual(override.payload["summary"], "Weekly sync (moved)")


# ---------------------------------------------------------------- #15, #19

LATE_HEADER = (b"Message-ID: <late@example.com>\r\n"
               b"Subject: =?UTF-8?B?UsOpdW5pb24=?=\r\n"
               b"From: Sender <s@example.com>\r\n"
               b"Date: Mon, 01 Dec 2026 10:00:00 +0000\r\n\r\n")

NOID_HEADER = (b"Subject: No identifier\r\n"
               b"From: Sender <s@example.com>\r\n"
               b"Date: Mon, 14 Dec 2026 10:00:00 +0000\r\n\r\n")


class FakeIMAP2:
    """Configurable IMAP fake: one message, given header and meta."""

    def __init__(self, header, internaldate="14-Dec-2026 10:00:00 +0000",
                 uid=7):
        self.header = header
        self.meta = (f'1 (UID {uid} INTERNALDATE "{internaldate}" '
                     "BODY[HEADER.FIELDS (MESSAGE-ID SUBJECT FROM DATE)] "
                     "{120})").encode()
        self.searches = []
        self.selected = None

    def select(self, folder, readonly=False):
        self.selected = folder
        return "OK", [b"1"]

    def response(self, code):
        return code, [b"4242"]

    def search(self, charset, criteria):
        self.searches.append(criteria)
        if "Message-ID" in criteria:
            found = "<late@example.com>" in criteria
            return "OK", [b"1"] if found else [b""]
        return "OK", [b"1"]

    def fetch(self, num, spec):
        return "OK", [(self.meta, self.header)]

    def uid(self, command, uid, spec):
        return "OK", [(self.meta, self.header)]

    def logout(self):
        pass


class IMAPReviewTests(unittest.TestCase):
    def _adapter(self, fake):
        return EmailAdapter({
            "host": "imap.example.com", "username": "u@example.com",
            "folder": "[Gmail]/All Mail",
            "_connect_factory": lambda: fake,
        })

    def test_watermark_uses_internaldate_not_sender_date(self):
        # Issue #15: the Date header is a month old, but the message
        # arrived today, so it must be polled.
        fake = FakeIMAP2(LATE_HEADER)
        adapter = self._adapter(fake)
        since = datetime(2026, 12, 13, tzinfo=timezone.utc).timestamp()
        items = adapter.poll(since)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].source_id, "<late@example.com>")
        # Issue #19: RFC 2047 headers arrive decoded.
        self.assertEqual(items[0].payload["subject"], "Réunion")
        # Issue #19: SINCE is built from a fixed English month table.
        self.assertIn("SINCE", fake.searches[0])
        self.assertIn("-Dec-", fake.searches[0])
        # Issue #19: the folder name was quoted for select.
        self.assertEqual(fake.selected, '"[Gmail]/All Mail"')

    def test_missing_message_id_falls_back_to_uid(self):
        fake = FakeIMAP2(NOID_HEADER)
        adapter = self._adapter(fake)
        since = datetime(2026, 12, 13, tzinfo=timezone.utc).timestamp()
        items = adapter.poll(since)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].source_id, "uid:4242:7")
        fetched = adapter.fetch("uid:4242:7")
        self.assertIsNotNone(fetched)

    def test_fetch_escapes_quotes_in_message_id(self):
        # Issue #19: a quote in the id must not break out of the
        # SEARCH string.
        fake = FakeIMAP2(LATE_HEADER)
        adapter = self._adapter(fake)
        adapter.fetch('<a"b@example.com>')
        criteria = fake.searches[-1]
        self.assertIn('\\"', criteria)

    def test_fetch_rejects_control_characters(self):
        fake = FakeIMAP2(LATE_HEADER)
        adapter = self._adapter(fake)
        with self.assertRaises(SourceUnavailable):
            adapter.fetch("<a>\r\nDELETE 1:*")


# ---------------------------------------------------------------- #16, #24, #25

class RuntimeReviewTests(unittest.TestCase):
    def test_session_end_without_id_queues_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            runtime = PluginRuntime(
                ctx=None, config=Config(data_dir=Path(tmp)))
            runtime.hook_session_end(platform="cli")
            due = runtime.state.due_lookbacks(time.time() + 99999, 0)
            self.assertEqual(due, [])
            runtime.close()

    def test_upsert_task_tool(self):
        with tempfile.TemporaryDirectory() as tmp:
            runtime = PluginRuntime(
                ctx=None, config=Config(data_dir=Path(tmp)))
            out = json.loads(runtime.tool_upsert_task(
                {"title": "Renew the passport"}))
            self.assertTrue(out["ok"])
            adapter = runtime.adapters["tasks"]
            items = adapter.poll(0.0)
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0].payload["title"],
                             "Renew the passport")
            runtime.close()

    def test_task_without_updated_at_uses_file_mtime(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tasks.json"
            path.write_text(json.dumps({"tasks": [
                {"id": "hand", "title": "Hand written",
                 "status": "open"}]}), encoding="utf-8")
            adapter = TasksAdapter(path)
            items = adapter.poll(time.time() - 60)
            self.assertEqual([i.source_id for i in items], ["hand"])

    def test_data_dir_resolution(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.dict(
                    os.environ, {"HERMES_HOME": tmp}, clear=False):
                os.environ.pop("PROACTIVITY_DATA_DIR", None)
                self.assertEqual(
                    default_data_dir(),
                    Path(tmp) / "plugin-data" / "proactivity")

            class CtxState:
                data_dir = str(Path(tmp) / "ctx-dir")

            class Ctx:
                state = CtxState()

            with mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop("PROACTIVITY_DATA_DIR", None)
                cfg = Config.load(ctx=Ctx())
                self.assertEqual(cfg.data_dir, Path(tmp) / "ctx-dir")

    def test_manifest_has_no_unknown_fields(self):
        text = (REPO_ROOT / "plugin.yaml").read_text(encoding="utf-8")
        self.assertNotIn("provides_commands", text)


class ConfigValidationTests(unittest.TestCase):
    def test_bad_json_falls_back_to_defaults(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "config.json").write_text("{not json")
            cfg = Config.load(Path(tmp))
            self.assertEqual(cfg.delivery_route, "home")
            self.assertIsNotNone(cfg.config_error)

    def test_bad_look_time_falls_back_per_window(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "config.json").write_text(json.dumps(
                {"look_times": {"morning": "25:99"}}))
            cfg = Config.load(Path(tmp))
            self.assertEqual(cfg.look_times["morning"], "07:00")
            self.assertIn("look_times", cfg.config_error)

    def test_cron_expression_validates(self):
        with self.assertRaises(ValueError):
            cron_expression("7am")
        with self.assertRaises(ValueError):
            cron_expression("25:99")


class WatermarkClampTests(unittest.TestCase):
    def test_future_skewed_item_cannot_poison_the_watermark(self):
        fx = EngineFixture()
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(
                make_item(ts=time.time() + 100000.0))
            fx.engine.run_look("morning", judge=lambda b: [])
            watermark = fx.state.get_watermark("fake")
            self.assertLessEqual(watermark, time.time() + 5)
        finally:
            fx.cleanup()


# ================================================================
# Round 2: leftovers from the re-review of fix/review-issues.
# ================================================================

# ---------------------------------------------------------------- #1

class WrapGuardTests(unittest.TestCase):
    def test_tool_error_survives_a_broken_state_log(self):
        # Issue #1: wrap() logs the failure through the state store;
        # when the store itself is the failure, the log call must not
        # become a second exception escaping into the host.
        root = str(REPO_ROOT)
        name = "root_plugin_round2"
        spec = importlib.util.spec_from_file_location(
            name, REPO_ROOT / "__init__.py",
            submodule_search_locations=[root])
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with mock.patch.dict(
                        os.environ, {"PROACTIVITY_DATA_DIR": tmp}):
                    spec.loader.exec_module(module)
                    ctx = FakeCtx()
                    module.register(ctx)
                    try:
                        handler = ctx.tools[
                            "proactivity_resolve_pending"]
                        with mock.patch.object(
                                StateStore, "log",
                                side_effect=RuntimeError("db gone")):
                            # Missing "id": the tool itself raises,
                            # then the guarded log raises too. The
                            # handler must still return its error.
                            out = handler({})
                        self.assertIn("proactivity tool error", out)
                    finally:
                        for callback in ctx.unload_callbacks:
                            callback()
        finally:
            for key in [k for k in list(sys.modules)
                        if k == name or k.startswith(name + ".")]:
                del sys.modules[key]


# ---------------------------------------------------------------- #3, #8

class ErrorDispatchCtx:
    """cronjob_manage stand-in whose mutations fail the way Hermes'
    registry reports handler failures: a JSON error string."""

    def __init__(self, payload):
        self.payload = payload
        self.calls = []

    def dispatch_tool(self, name, args):
        self.calls.append(dict(args))
        if args.get("action") == "list":
            return json.dumps({"jobs": []})
        return self.payload


class CronDispatchErrorTests(unittest.TestCase):
    def test_error_payloads_raise_instead_of_reporting_success(self):
        # Issue #8: {"success": false, ...} and {"error": ...}
        # payloads are failures, not results.
        from proactivity.triggers import DispatchCronBackend
        for payload in (
                json.dumps({"success": False, "error": "exploded"}),
                json.dumps({"error": "exploded"})):
            backend = DispatchCronBackend(ErrorDispatchCtx(payload))
            with self.assertRaises(RuntimeError):
                backend._dispatch({"action": "create", "name": "x"})

    def test_failed_mutations_fall_back_to_manifest(self):
        # Issue #3 and #8 together: when every create fails (the old
        # monitor dict crashed cronjob_manage exactly this way),
        # registration must fall back, never report jobs created.
        ctx = ErrorDispatchCtx(
            json.dumps({"success": False, "error": "bad monitor"}))
        with tempfile.TemporaryDirectory() as tmp:
            state = StateStore(Path(tmp) / "state.db")
            try:
                backend, lines = register_triggers(
                    ctx, Config(data_dir=Path(tmp)), state)
            finally:
                state.close()
            self.assertEqual(type(backend).__name__,
                             "ManifestCronBackend")
            self.assertTrue(
                (Path(tmp) / "cron-jobs.json").exists())
            self.assertFalse(any("created" in l for l in lines))


# ---------------------------------------------------------------- #4

class FinalResponseWordingTests(unittest.TestCase):
    def test_final_response_never_claims_done_before_resolution(self):
        # Issues #4 and #27: at submit time nothing has run yet. The
        # initial final_response must never claim "Done:"; completion
        # wording appears only after resolving done and finalizing.
        prefs = Preferences(permits={"file_write"})
        fx = EngineFixture(preferences=prefs)
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(make_item(ts=2000.0))
            brief = fx.engine.collect_brief("morning")
            report = fx.engine.submit_candidates("morning", [{
                "kind": "prepared", "summary": "Wrote the notes file",
                "evidence": [{"source": "fake", "source_id": "a1"}],
                "action": {"category": "file_write",
                           "description": "Write the notes file"},
            }], brief_id=brief["brief_id"],
                delivery_mode="final_response")
            self.assertEqual(len(report.to_execute), 1)
            self.assertNotIn("Took care of this:", report.final_response)
            self.assertIn("Approved to run (not done yet)",
                          report.final_response)

            # Even if finalize_report is called while unresolved, it
            # still must not claim completion.
            unresolved = fx.engine.finalize_report(report.report_id)
            self.assertNotIn("Took care of this:", unresolved["final_response"])
            self.assertIn("Approved to run (not done yet)",
                          unresolved["final_response"])
            self.assertEqual(unresolved["outreach_items"][0]["type"],
                             "execution_pending")

            # Once resolved done, finalize_report claims completion truthfully.
            pid = report.to_execute[0]["id"]
            self.assertTrue(fx.state.transition_pending_status(
                pid, "approved", "done"))
            finalized = fx.engine.finalize_report(report.report_id)
            self.assertIn("Took care of this: Wrote the notes file",
                          finalized["final_response"])
            self.assertNotIn("not done yet", finalized["final_response"])
            self.assertEqual(finalized["outreach_items"][0]["type"],
                             "executed")
        finally:
            fx.cleanup()


# ---------------------------------------------------------------- #6

class ChangedResubmissionTests(unittest.TestCase):
    def test_changed_candidate_resubmits_via_follow_up_brief(self):
        # Issue #6: collect, submit, changed, resubmit must work end
        # to end. The original brief is consumed by the first submit;
        # the follow-up brief carries the fresh items.
        fx = EngineFixture()
        try:
            fx.state.set_watermark("fake", 1000.0)
            adapter = fx.adapters["fake"]
            adapter.set_item(make_item(ts=2000.0, title="Old title"))
            brief = fx.engine.collect_brief("morning")
            adapter.set_item(make_item(ts=2000.0, title="New title"))
            candidate = {
                "kind": "information", "summary": "Deadline moved",
                "evidence": [{"source": "fake", "source_id": "a1"}],
            }
            report = fx.engine.submit_candidates(
                "morning", [candidate], brief_id=brief["brief_id"])
            self.assertEqual(len(report.changed), 1)
            self.assertIsNotNone(report.follow_up_brief_id)
            self.assertEqual(report.delivered, [])
            # The original brief is gone; resubmitting against it is
            # the exact "unknown or expired" failure from the review.
            with self.assertRaises(ValueError):
                fx.engine.submit_candidates(
                    "morning", [candidate], brief_id=brief["brief_id"])
            rebuilt = dict(candidate, summary="Deadline moved to Friday")
            report2 = fx.engine.submit_candidates(
                "morning", [rebuilt],
                brief_id=report.follow_up_brief_id)
            self.assertEqual(report2.delivered,
                             ["Deadline moved to Friday"])
            self.assertTrue(fx.transport.sent)
        finally:
            fx.cleanup()


class DeliveryTimeBlockTests(unittest.TestCase):
    """Issue #6: the never-list is re-checked at delivery time, on
    rebuilt text, on held candidates, and on action text."""

    def _fx(self, never):
        prefs = Preferences(never_about=never)
        fx = EngineFixture(preferences=prefs)
        fx.state.set_watermark("fake", 1000.0)
        return fx

    def test_rebuilt_candidate_is_block_checked(self):
        fx = self._fx(["crypto"])
        try:
            adapter = fx.adapters["fake"]
            adapter.set_item(make_item(ts=2000.0, title="Version one"))

            def judge(arg):
                if "rebuild" in arg:
                    fresh = Item.from_dict(
                        arg["rebuild"]["fresh_items"][0])
                    return [Candidate(
                        kind="information",
                        summary="Crypto scams surge", evidence=[fresh])]
                item = Item.from_dict(arg["items"][0])
                adapter.set_item(
                    make_item(ts=2000.0, title="Version two"))
                return [Candidate(kind="information",
                                  summary="Deadline moved",
                                  evidence=[item])]

            report = fx.engine.run_look("morning", judge=judge)
            self.assertEqual(report.delivered, [])
            self.assertEqual(report.blocked_by_preferences, 1)
            self.assertEqual(fx.transport.sent, [])
        finally:
            fx.cleanup()

    def test_rebuild_without_evidence_is_dropped(self):
        # Issue #6: a rebuild must carry evidence on non-lookback
        # looks, not merely avoid unresolved citations.
        fx = self._fx([])
        try:
            adapter = fx.adapters["fake"]
            adapter.set_item(make_item(ts=2000.0, title="Version one"))

            def judge(arg):
                if "rebuild" in arg:
                    return [Candidate(kind="information",
                                      summary="A fresh claim",
                                      evidence=[])]
                item = Item.from_dict(arg["items"][0])
                adapter.set_item(
                    make_item(ts=2000.0, title="Version two"))
                return [Candidate(kind="information",
                                  summary="Deadline moved",
                                  evidence=[item])]

            report = fx.engine.run_look("morning", judge=judge)
            self.assertEqual(report.dropped, 1)
            self.assertEqual(report.delivered, [])
        finally:
            fx.cleanup()

    def test_held_candidate_is_block_checked_on_retry(self):
        prefs = Preferences()
        fx = EngineFixture(preferences=prefs)
        try:
            fx.state.set_watermark("fake", 1000.0)
            adapter = fx.adapters["fake"]
            adapter.set_item(make_item(ts=2000.0))

            def judge(brief):
                adapter.available = False  # verification will fail
                return [Candidate(
                    kind="information", summary="Crypto party tonight",
                    evidence=[Item.from_dict(brief["items"][0])])]

            first = fx.engine.run_look("morning", judge=judge)
            self.assertEqual(first.held, 1)
            # The topic joins the never list while the candidate sits
            # held; the retry must honor it.
            prefs.never_about.append("crypto")
            adapter.available = True
            second = fx.engine.run_look("afternoon")
            self.assertEqual(second.delivered, [])
            self.assertEqual(second.blocked_by_preferences, 1)
            self.assertEqual(fx.transport.sent, [])
        finally:
            fx.cleanup()

    def test_action_text_is_block_checked(self):
        fx = self._fx(["crypto"])
        try:
            fx.adapters["fake"].set_item(make_item(ts=2000.0))

            def judge(brief):
                return [Candidate(
                    kind="prepared", summary="Notes are ready",
                    evidence=[Item.from_dict(brief["items"][0])],
                    action={"category": "note",
                            "description": "Summarize the crypto feed"})]

            report = fx.engine.run_look("morning", judge=judge)
            self.assertEqual(report.blocked_by_preferences, 1)
            self.assertEqual(report.delivered, [])
            self.assertEqual(fx.transport.sent, [])
        finally:
            fx.cleanup()


# ---------------------------------------------------------------- #10

class BlockedBoundaryTests(unittest.TestCase):
    def test_needles_with_punctuation_edges(self):
        # Issue #10: \b cannot bound a needle that starts or ends
        # with a non-word character.
        prefs = Preferences(never_about=["C++", "#crypto", "@spam.com"])
        self.assertTrue(prefs.is_blocked("New C++ course announced"))
        self.assertTrue(prefs.is_blocked("I love C++."))
        self.assertTrue(prefs.is_blocked("all about #crypto today"))
        self.assertFalse(prefs.is_blocked("#cryptography weekly"))
        self.assertTrue(prefs.is_blocked("mail from @spam.com today"))

    def test_word_needles_still_respect_boundaries(self):
        prefs = Preferences(never_about=["art"])
        self.assertTrue(prefs.is_blocked("the art show"))
        self.assertFalse(prefs.is_blocked("Party starts at 7"))


# ---------------------------------------------------------------- #11

class DryRunExecutorTests(unittest.TestCase):
    def test_dry_run_never_calls_the_executor(self):
        # Issue #11: dry run plus a permitted action plus an executor
        # must produce zero executor calls and no "Done" claim.
        prefs = Preferences(permits={"file_write"})
        fx = EngineFixture(preferences=prefs, dry_run=True)
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(make_item(ts=2000.0))
            ran = []

            def judge(brief):
                return [Candidate(
                    kind="prepared", summary="Wrote the notes file",
                    evidence=[Item.from_dict(brief["items"][0])],
                    action={"category": "file_write",
                            "description": "Write the notes file"})]

            report = fx.engine.run_look(
                "morning", judge=judge,
                executor=lambda c: ran.append(c))
            self.assertEqual(ran, [])
            self.assertEqual(report.executed, [])
            self.assertNotIn("Done:", report.text)
            self.assertEqual(fx.state.list_pending(), [])
        finally:
            fx.cleanup()


# ---------------------------------------------------------------- #13

class PermitNormalizationTests(unittest.TestCase):
    def test_add_and_remove_permit_share_a_normalized_form(self):
        # Issue #13: add_permit("File-Write") then
        # remove_permit("file_write") must address the same entry.
        with tempfile.TemporaryDirectory() as tmp:
            prefs_file = PreferencesFile(Path(tmp) / "PROACTIVITY.md")
            prefs_file.update("add_permit", "File-Write")
            self.assertEqual(prefs_file.load().permits, {"file_write"})
            prefs_file.update("remove_permit", "file_write")
            self.assertEqual(prefs_file.load().permits, set())
            prefs_file.update("add_permit", "file_write")
            prefs_file.update("remove_permit", "File-Write")
            self.assertEqual(prefs_file.load().permits, set())


# ---------------------------------------------------------------- #14

ICAL_QUOTED_TZID = """BEGIN:VCALENDAR
BEGIN:VEVENT
UID:evt-quoted
SUMMARY: Quoted zone
DTSTART;TZID="America/Chicago":20261220T090000
DTSTAMP:20261214T120000Z
END:VEVENT
END:VCALENDAR
"""

ICAL_STAMPS = """BEGIN:VCALENDAR
BEGIN:VEVENT
UID:evt-stamps
SUMMARY: Both stamps
DTSTART:20261220T150000Z
LAST-MODIFIED:20261201T000000Z
DTSTAMP:20261214T120000Z
END:VEVENT
BEGIN:VEVENT
UID:evt-stamp-only
SUMMARY: Stamp only
DTSTART:20261220T150000Z
DTSTAMP:20261210T120000Z
END:VEVENT
END:VCALENDAR
"""


class CalDAVRoundTwoTests(unittest.TestCase):
    def test_quoted_tzid_is_unquoted(self):
        # Issue #14: RFC 5545 quoted parameter values, as emitted by
        # Outlook and Exchange. December in Chicago is UTC-6, so
        # 09:00 local is 15:00 UTC.
        events = parse_vevents(ICAL_QUOTED_TZID)
        self.assertEqual(len(events), 1)
        expected = datetime(2026, 12, 20, 15, 0,
                            tzinfo=timezone.utc).timestamp()
        self.assertEqual(events[0]["dtstart"], expected)

    def test_changed_ts_prefers_last_modified(self):
        # Issue #14: a server that regenerates DTSTAMP on every
        # response must not make every event look changed.
        events = {e["uid"]: e for e in parse_vevents(ICAL_STAMPS)}
        expected_lm = datetime(2026, 12, 1,
                               tzinfo=timezone.utc).timestamp()
        self.assertEqual(events["evt-stamps"]["changed_ts"], expected_lm)
        expected_stamp = datetime(2026, 12, 10, 12, 0,
                                  tzinfo=timezone.utc).timestamp()
        self.assertEqual(events["evt-stamp-only"]["changed_ts"],
                         expected_stamp)

    def test_poll_invalidates_the_fetch_cache(self):
        # Issue #14: after a poll, fetch must not verify against the
        # snapshot cached before it.
        ical_v1 = ICAL_STAMPS.replace("Both stamps", "First version")
        ical_v2 = ICAL_STAMPS.replace("Both stamps", "Second version")
        responses = [ical_v1, ical_v1, ical_v2, ical_v2]
        calls = []

        def request(url, body, headers):
            calls.append(1)
            return caldav_xml(responses[min(len(calls) - 1, 3)])

        adapter = CalendarAdapter({
            "url": "https://cal.example.com/cal/", "_request": request})
        self.assertEqual(adapter.fetch("evt-stamps").payload["summary"],
                         "First version")
        self.assertEqual(adapter.fetch("evt-stamps").payload["summary"],
                         "First version")
        self.assertEqual(len(calls), 1)  # second fetch hit the cache
        adapter.poll(0.0)
        self.assertEqual(adapter.fetch("evt-stamps").payload["summary"],
                         "Second version")


# ---------------------------------------------------------------- #15

class StrictIMAP:
    """A real-server stand-in: the UID appears in a fetch response
    only when the fetch spec asks for it (issue #15)."""

    def __init__(self, header, uidvalidity="4242", uid=7):
        self.header = header
        self.uidvalidity = uidvalidity
        self.uid_num = uid
        self.specs = []

    def select(self, folder, readonly=False):
        return "OK", [b"1"]

    def response(self, code):
        return code, [self.uidvalidity.encode()]

    def search(self, charset, criteria):
        return "OK", [b"1"]

    def fetch(self, num, spec):
        self.specs.append(spec)
        uid_part = f"UID {self.uid_num} " if "UID" in spec else ""
        meta = (f'1 ({uid_part}INTERNALDATE "14-Dec-2026 10:00:00 '
                '+0000" BODY[HEADER] {120})').encode()
        return "OK", [(meta, self.header)]

    def uid(self, command, uid, spec):
        return self.fetch(uid, spec)

    def logout(self):
        pass


class IMAPRoundTwoTests(unittest.TestCase):
    def _adapter(self, fake):
        return EmailAdapter({
            "host": "imap.example.com", "username": "u@example.com",
            "_connect_factory": lambda: fake,
        })

    def test_poll_requests_uid_so_id_less_messages_survive(self):
        # Issue #15: without UID in the fetch spec, a real server
        # omits it and messages without a Message-ID are dropped.
        fake = StrictIMAP(NOID_HEADER)
        adapter = self._adapter(fake)
        since = datetime(2026, 12, 13, tzinfo=timezone.utc).timestamp()
        items = adapter.poll(since)
        self.assertIn("UID", fake.specs[0])
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].source_id, "uid:4242:7")

    def test_fetch_rejects_a_stale_uidvalidity(self):
        # Issue #15: the mailbox was recreated (UIDVALIDITY moved),
        # so the UID in the stored id names a different message now.
        fake = StrictIMAP(NOID_HEADER, uidvalidity="9999")
        adapter = self._adapter(fake)
        self.assertIsNone(adapter.fetch("uid:4242:7"))
        matching = StrictIMAP(NOID_HEADER, uidvalidity="4242")
        adapter = self._adapter(matching)
        self.assertIsNotNone(adapter.fetch("uid:4242:7"))


# ================================================================
# Round 3 review fixes (issues #27 to #31)
# ================================================================


# ---------------------------------------------------------------- #27

class FinalizeReportTests(unittest.TestCase):
    def test_failed_and_done_actions_finalize_truthfully(self):
        # Issue #27: runtime tool_finalize_report renders each permitted
        # action from its real post-execution DB status.
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config(data_dir=Path(tmp))
            rt = PluginRuntime(ctx=None, config=cfg)
            try:
                rt.prefs_file.update("add_permit", "file_write")
                rt.refresh_preferences()
                rt.state.set_watermark("tasks", 1000.0)
                rt.adapters["tasks"].upsert_task(
                    {"id": "t1", "title": "Draft notes", "status": "open"})
                rt.adapters["tasks"].upsert_task(
                    {"id": "t2", "title": "Update index", "status": "open"})
                brief = json.loads(rt.tool_collect_brief({"window": "morning"}))
                submit = json.loads(rt.tool_submit_candidates({
                    "window": "morning",
                    "brief_id": brief["brief_id"],
                    "delivery_mode": "final_response",
                    "candidates": [
                        {
                            "kind": "prepared",
                            "summary": "Wrote notes",
                            "evidence": [{"source": "tasks", "source_id": "t1"}],
                            "action": {"category": "file_write",
                                       "description": "Write notes"},
                        },
                        {
                            "kind": "prepared",
                            "summary": "Updated index",
                            "evidence": [{"source": "tasks", "source_id": "t2"}],
                            "action": {"category": "file_write",
                                       "description": "Update index"},
                        },
                    ],
                }))
                # Before execution: nothing claims Done.
                self.assertNotIn("Done:", submit["final_response"])
                self.assertIn("proactivity_finalize_report",
                              submit["instruction"])
                id1 = submit["execute_actions"][0]["id"]
                id2 = submit["execute_actions"][1]["id"]

                # First succeeds, second fails.
                r1 = json.loads(rt.tool_resolve_pending(
                    {"id": id1, "decision": "done"}))
                r2 = json.loads(rt.tool_resolve_pending(
                    {"id": id2, "decision": "failed"}))
                self.assertEqual(r1["status"], "done")
                self.assertEqual(r2["status"], "failed")

                final = json.loads(rt.tool_finalize_report(
                    {"report_id": submit["report_id"]}))
                self.assertIn("Took care of this: Wrote notes",
                              final["final_response"])
                self.assertIn("didn't go through: Updated index",
                              final["final_response"])
                self.assertEqual(
                    [i["type"] for i in final["outreach_items"]],
                    ["executed", "execution_failed"])
            finally:
                rt.close()

    def test_dry_run_changed_does_not_write_follow_up_brief(self):
        # Non-blocking nit from round 2: dry_run must write nothing.
        fx = EngineFixture(dry_run=True)
        try:
            fx.state.set_watermark("fake", 1000.0)
            adapter = fx.adapters["fake"]
            adapter.set_item(make_item(ts=2000.0, title="Old title"))
            brief = fx.engine.collect_brief("morning")
            adapter.set_item(make_item(ts=2000.0, title="New title"))
            report = fx.engine.submit_candidates("morning", [{
                "kind": "information", "summary": "Deadline moved",
                "evidence": [{"source": "fake", "source_id": "a1"}],
            }], brief_id=brief["brief_id"])
            self.assertEqual(len(report.changed), 1)
            self.assertIsNone(report.follow_up_brief_id)
        finally:
            fx.cleanup()


# ---------------------------------------------------------------- #28

class LookbackUnverifiedLabelTests(unittest.TestCase):
    def test_lookback_lines_carry_unverified_label_in_text_and_final_response(self):
        # Look-backs capture silently in the background; when the next
        # scheduled look surfaces a conversation-sourced carry-forward,
        # it attributes it naturally ("From our earlier chat:") and sets
        # from_conversation=True on outreach_items.
        fx = EngineFixture()
        try:
            fx.state.record_session_end(
                "sess-42", ended_ts=past_ts(3600),
                context={"platform": "cli"})
            lb_brief = fx.engine.collect_brief("lookback")
            lb_report = fx.engine.submit_candidates("lookback", [{
                "kind": "information",
                "summary": "You promised Kim the receipts",
                "session_id": "sess-42",
            }], brief_id=lb_brief["brief_id"],
                delivery_mode="final_response")
            self.assertEqual(lb_report.final_response, "[SILENT]")
            self.assertEqual(lb_report.text, "")
            self.assertFalse(lb_report.should_deliver)

            # Next scheduled look receives the carry-forward and attributes it.
            brief = fx.engine.collect_brief("morning")
            self.assertEqual(len(brief["carry_forwards"]), 1)
            report = fx.engine.submit_candidates("morning", [{
                "kind": "information",
                "summary": "You promised Kim the receipts",
                "session_id": "sess-42",
            }], brief_id=brief["brief_id"],
                delivery_mode="final_response")
            self.assertIn("From our earlier chat: "
                          "You promised Kim the receipts", report.text)
            self.assertIn("From our earlier chat: "
                          "You promised Kim the receipts",
                          report.final_response)
            self.assertTrue(report.outreach_items[0]["from_conversation"])
        finally:
            fx.cleanup()

    def test_source_verified_lines_do_not_carry_unverified_label(self):
        fx = EngineFixture()
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(make_item(ts=2000.0))
            brief = fx.engine.collect_brief("morning")
            report = fx.engine.submit_candidates("morning", [{
                "kind": "information",
                "summary": "Verified calendar change",
                "evidence": [{"source": "fake", "source_id": "a1"}],
            }], brief_id=brief["brief_id"],
                delivery_mode="final_response")
            self.assertNotIn("unverified", report.text.lower())
            self.assertIn("Verified calendar change", report.final_response)
        finally:
            fx.cleanup()


# ---------------------------------------------------------------- #29

class ExpiredHeldResurfaceTests(unittest.TestCase):
    def test_expired_held_item_resurfaces_after_source_recovers(self):
        # Exact repro from issue #29: hold a candidate when fetch raises
        # SourceUnavailable, run 3 looks so the hold expires, then
        # restore fetch and collect a brief. The item must resurface
        # while already-delivered sibling items stay deduped.
        fx = EngineFixture()
        try:
            fx.engine.held_max_attempts = 3
            fx.state.set_watermark("fake", 1000.0)
            adapter = fx.adapters["fake"]
            held_item = make_item(source_id="held-1", ts=2000.0,
                                  title="Important flight")
            ok_item = make_item(source_id="ok-2", ts=2500.0,
                                title="Already seen sibling")
            adapter.set_item(held_item)
            adapter.set_item(ok_item)

            orig_fetch = adapter.fetch

            def flaky_fetch(source_id):
                if source_id == "held-1":
                    raise SourceUnavailable("temporary outage")
                return orig_fetch(source_id)

            adapter.fetch = flaky_fetch
            brief1 = fx.engine.collect_brief("morning")
            r1 = fx.engine.submit_candidates("morning", [
                {"kind": "information", "summary": "Flight change",
                 "evidence": [{"source": "fake", "source_id": "held-1"}]},
                {"kind": "information", "summary": "Sibling update",
                 "evidence": [{"source": "fake", "source_id": "ok-2"}]},
            ], brief_id=brief1["brief_id"])
            self.assertEqual(r1.held, 1)
            self.assertEqual(r1.delivered, ["Sibling update"])
            self.assertEqual(len(fx.state.list_held()), 1)

            # Run 3 looks while held-1's fetch stays unavailable.
            for win in ("afternoon", "evening", "morning"):
                fx.engine.run_look(win, judge=lambda b: [])
            self.assertEqual(fx.state.list_held(), [])

            # Restore fetch and collect a fresh brief: held-1 resurfaces,
            # ok-2 does not duplicate.
            adapter.fetch = orig_fetch
            resurfaced = fx.engine.collect_brief("afternoon")
            ids = [i["source_id"] for i in resurfaced["items"]]
            self.assertEqual(ids, ["held-1"])
        finally:
            fx.cleanup()


# ---------------------------------------------------------------- #30

class LookbackMonitorScriptTests(unittest.TestCase):
    def test_register_creates_monitor_script_and_attaches_to_sweep(self):
        # Issue #30: when a Hermes profile scripts dir is resolved,
        # register_triggers writes proactivity-lookback-monitor.py into
        # <HERMES_HOME>/scripts/ and attaches it via relative filename.
        import subprocess
        import sys
        from proactivity.triggers import LOOKBACK_MONITOR_SCRIPT

        with tempfile.TemporaryDirectory() as tmp:
            hermes_home = Path(tmp)
            data_dir = hermes_home / "plugin-data" / "proactivity"
            cfg = Config(data_dir=data_dir, idle_delay_minutes=30)
            state = StateStore(cfg.state_db_path)

            class ProfileCtx:
                def __init__(self, d):
                    self.state = type("S", (), {"data_dir": d})()
                    self.calls = []

                def dispatch_tool(self, name, args):
                    self.calls.append(dict(args))
                    if args.get("action") == "list":
                        return json.dumps({"jobs": []})
                    return json.dumps({"ok": True})

            try:
                ctx = ProfileCtx(data_dir)
                _backend, _lines = register_triggers(ctx, cfg, state)
                script = hermes_home / "scripts" / LOOKBACK_MONITOR_SCRIPT
                self.assertTrue(script.is_file())

                creates = {c["name"]: c for c in ctx.calls
                           if c.get("action") == "create"}
                sweep = creates["proactivity-lookback-sweep"]
                self.assertEqual(sweep.get("monitor"), LOOKBACK_MONITOR_SCRIPT)
                self.assertNotIn("monitor", creates["proactivity-look-morning"])

                # No due sessions -> empty stdout, exit 0.
                proc0 = subprocess.run(
                    [sys.executable, str(script)],
                    capture_output=True, text=True, check=True)
                self.assertEqual(proc0.stdout, "")

                # Due sessions -> sorted deterministic stdout.
                state.record_session_end("sess-b", time.time() - 2400)
                state.record_session_end("sess-a", time.time() - 2400)
                state.record_session_end("sess-fresh", time.time() - 60)
                proc1 = subprocess.run(
                    [sys.executable, str(script)],
                    capture_output=True, text=True, check=True)
                self.assertEqual(proc1.stdout, "sess-a\nsess-b\n")

                # Overdue session past retry bucket gets a retry marker so
                # a failed agent run does not suppress forever.
                state.record_session_end("sess-old", time.time() - 6000)
                proc2 = subprocess.run(
                    [sys.executable, str(script)],
                    capture_output=True, text=True, check=True)
                self.assertIn("sess-old retry:1", proc2.stdout)

                # Once marked done, stdout returns to empty.
                for sid in ("sess-a", "sess-b", "sess-old"):
                    state.mark_lookback_done(sid)
                proc3 = subprocess.run(
                    [sys.executable, str(script)],
                    capture_output=True, text=True, check=True)
                self.assertEqual(proc3.stdout, "")
            finally:
                state.close()

    def test_error_null_payload_is_not_treated_as_failure(self):
        # Non-blocking nit from round 2: {"error": null} on success.
        from proactivity.triggers import DispatchCronBackend
        DispatchCronBackend._raise_for_error_payload(
            json.dumps({"success": True, "error": None}))


# ---------------------------------------------------------------- #31

class AtomicPendingResolutionTests(unittest.TestCase):
    def test_concurrent_two_store_approvals_only_one_wins(self):
        # Issue #31: two independent StateStore instances on the same
        # SQLite file (simulating gateway + CLI) racing to approve the
        # same pending action must yield exactly one approval payload
        # and one "already approved" error.
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config(data_dir=Path(tmp))
            rt1 = PluginRuntime(ctx=None, config=cfg)
            rt2 = PluginRuntime(ctx=None, config=cfg)
            try:
                rt1.adapters["tasks"].upsert_task(
                    {"id": "a1", "title": "Send contract", "status": "open"})
                pid = rt1.state.add_pending(
                    "send_message", "Send contract to Alex",
                    {"category": "send_message", "description": "Send it"},
                    evidence=[{"source": "tasks", "source_id": "a1"}])

                # Synchronize both runtimes right after evidence verification
                # so both enter the SQL transition simultaneously.
                barrier = threading.Barrier(2)
                orig1 = rt1._verify_pending_evidence
                orig2 = rt2._verify_pending_evidence

                def sync1(entry):
                    res = orig1(entry)
                    barrier.wait(timeout=5.0)
                    return res

                def sync2(entry):
                    res = orig2(entry)
                    barrier.wait(timeout=5.0)
                    return res

                rt1._verify_pending_evidence = sync1
                rt2._verify_pending_evidence = sync2

                results = []

                def worker(rt):
                    results.append(json.loads(rt.tool_resolve_pending(
                        {"id": pid, "decision": "approve"})))

                t1 = threading.Thread(target=worker, args=(rt1,))
                t2 = threading.Thread(target=worker, args=(rt2,))
                t1.start()
                t2.start()
                t1.join(timeout=5.0)
                t2.join(timeout=5.0)

                winners = [r for r in results if r.get("status") == "approved"
                           and "action" in r]
                losers = [r for r in results if "error" in r]
                self.assertEqual(len(winners), 1)
                self.assertEqual(len(losers), 1)
                self.assertIn("already approved", losers[0]["error"])
            finally:
                rt1.close()
                rt2.close()

    def test_atomic_decline_and_done_across_two_stores(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "state.db"
            s1 = StateStore(db)
            s2 = StateStore(db)
            try:
                p1 = s1.add_pending("send_message", "Msg 1", {"category": "send_message"})
                self.assertTrue(s1.transition_pending_status(p1, "pending", "declined"))
                self.assertFalse(s2.transition_pending_status(p1, "pending", "declined"))
                self.assertFalse(s2.transition_pending_status(p1, "pending", "approved"))

                p2 = s1.add_pending("file_write", "File 1", {"category": "file_write"})
                self.assertTrue(s1.transition_pending_status(p2, "pending", "approved"))
                self.assertTrue(s2.transition_pending_status(p2, "approved", "done"))
                self.assertFalse(s1.transition_pending_status(p2, "approved", "done"))
            finally:
                s1.close()
                s2.close()


# ================================================================
# Live-pass findings (real Hermes v1.0.4 scratch install)
# ================================================================

class LivePassFindingsTests(unittest.TestCase):
    def test_differs_matches_real_hermes_list_shape_without_spurious_updates(self):
        # Live Hermes cronjob_manage(action="list") returns truncated
        # prompt_preview (100 chars + "...") instead of full prompt, and
        # defaults deliver to "local"/"origin" when created without one.
        from proactivity.triggers import DispatchCronBackend, LOOKBACK_MONITOR_SCRIPT
        cfg = Config(data_dir=Path("/tmp/unused"))
        jobs = desired_jobs(cfg, monitor_script=LOOKBACK_MONITOR_SCRIPT)
        for job in jobs:
            hermes_listed = {
                "job_id": "abc123",
                "name": job["name"],
                "schedule": job["schedule"],
                "prompt_preview": job["prompt"][:100] + "...",
                "deliver": "local",
                "monitor_script": job.get("monitor"),
            }
            self.assertFalse(DispatchCronBackend._differs(hermes_listed, job))
            hermes_listed["deliver"] = "origin"
            if job["window"] == "lookback":
                # Look-back sweep is always pinned to "local", so an old
                # "origin" target must diff and be corrected to "local".
                self.assertTrue(
                    DispatchCronBackend._differs(hermes_listed, job))
            else:
                self.assertFalse(
                    DispatchCronBackend._differs(hermes_listed, job))
            # Switching back from an explicit channel to chat must diff
            # and clear the explicit channel on update.
            hermes_listed["deliver"] = "telegram"
            self.assertTrue(DispatchCronBackend._differs(hermes_listed, job))
            upd_args = DispatchCronBackend._job_args("update", job, hermes_listed)
            expected_deliver = "local" if job["window"] == "lookback" else "origin"
            self.assertEqual(upd_args["deliver"], expected_deliver)

    def test_start_baselines_sources_so_new_tasks_before_first_look_survive(self):
        # Fresh install: tasks upserted after start() must be captured by
        # the very first collect_brief instead of swallowed by a lazy baseline.
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.start()
                self.assertIsNotNone(rt.state.get_watermark("tasks"))
                time.sleep(0.01)
                rt.tool_upsert_task(
                    {"id": "t-first", "title": "First live task", "status": "open"})
                brief = json.loads(rt.tool_collect_brief({"window": "morning"}))
                ids = [i["source_id"] for i in brief["items"]]
                self.assertEqual(ids, ["t-first"])
            finally:
                rt.close()


if __name__ == "__main__":
    unittest.main()
