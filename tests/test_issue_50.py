"""Tests for issue #50: Slack gateway fingerprinting, save_memory,
in-turn proactivity skill guidance, and prepared-work artifacts."""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

from proactivity.adapters import SlackAdapter
from proactivity.config import Config
from proactivity.delivery import DeliveryRouter, RecordingTransport
from proactivity.gates import CONSEQUENTIAL_CATEGORIES, KNOWN_CATEGORIES
from proactivity.look import LookEngine
from proactivity.preferences import Preferences
from proactivity.runtime import PluginRuntime, skill_path
from proactivity.state import StateStore

from .fakes import FakeAdapter, make_item


class _FailingTransport:
    def send_chat(self, text: str) -> bool:
        return False

    def send_channel(self, channel: str, text: str) -> bool:
        return False


class _FakeCtx:
    def __init__(self, data_dir: Path):
        self.state = SimpleNamespace(data_dir=str(data_dir))

    def post_message(self, text: str) -> bool:
        return True

    def dispatch_tool(self, name: str, params: dict):
        return {"ok": True}


class SlackGatewayFingerprintTests(unittest.TestCase):
    def test_slack_fingerprint_detects_new_message_and_ignores_no_channels(self):
        empty = SlackAdapter({"channels": []}, state=None)
        self.assertEqual(empty.fingerprint(), "")

        latest_ts = ["1700000100.000100"]

        def fake_req(method, params):
            self.assertEqual(method, "conversations.history")
            self.assertEqual(params.get("limit"), 1)
            return {
                "ok": True,
                "messages": [{"ts": latest_ts[0], "text": "hi"}],
            }

        adapter = SlackAdapter(
            {"channels": ["C1", "C2"], "_request": fake_req},
            state=None,
        )
        self.assertTrue(adapter.urgent_monitor)
        fp1 = adapter.fingerprint()
        fp2 = adapter.fingerprint()
        self.assertIsNotNone(fp1)
        self.assertEqual(fp1, fp2)

        latest_ts[0] = "1700000200.000100"
        fp3 = adapter.fingerprint()
        self.assertNotEqual(fp1, fp3)

    def test_status_reports_gateway_fingerprint_for_default_slack_token(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            cfg = {
                "urgent": {"enabled": True, "interval_minutes": 15},
                "adapters": {
                    "slack": {
                        "channels": ["C_TEAM"],
                        "token_env": "SLACK_BOT_TOKEN",
                    },
                },
            }
            (data_dir / "config.json").write_text(
                json.dumps(cfg), encoding="utf-8")
            rt = PluginRuntime(_FakeCtx(data_dir), config=Config.load(data_dir))
            try:
                # Replace SlackAdapter's network hook with deterministic fake
                rt.adapters["slack"]._request = lambda m, p: {
                    "ok": True,
                    "messages": [{"ts": "1700000500.000001"}],
                }
                updated = rt.refresh_urgent_fingerprints()
                self.assertIn("slack", updated)
                status = json.loads(rt.tool_status({}))
                self.assertTrue(
                    status["urgent_coverage"]["slack"].startswith(
                        "gateway_fingerprint (last_refreshed:"))
                # Must NOT recommend SLACK_BOT_TOKEN in urgent_monitor_note
                # because Hermes Tier-1 always strips it.
                self.assertNotIn(
                    "SLACK_BOT_TOKEN",
                    status.get("urgent_monitor_note") or "")
            finally:
                rt.close()

    def test_status_keeps_direct_passthrough_for_custom_slack_token_env(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            cfg = {
                "urgent": {"enabled": True, "interval_minutes": 15},
                "adapters": {
                    "slack": {
                        "channels": ["C_TEAM"],
                        "token_env": "CUSTOM_SLACK_READ_TOKEN",
                    },
                },
            }
            (data_dir / "config.json").write_text(
                json.dumps(cfg), encoding="utf-8")
            rt = PluginRuntime(_FakeCtx(data_dir), config=Config.load(data_dir))
            try:
                status = json.loads(rt.tool_status({}))
                self.assertEqual(
                    status["urgent_coverage"]["slack"],
                    "direct (env_passthrough: CUSTOM_SLACK_READ_TOKEN)")
                self.assertIn(
                    "CUSTOM_SLACK_READ_TOKEN",
                    status.get("urgent_monitor_note") or "")
            finally:
                rt.close()


class SaveMemoryLookbackTests(unittest.TestCase):
    def test_save_memory_is_known_non_consequential_category(self):
        self.assertIn("save_memory", KNOWN_CATEGORIES)
        self.assertNotIn("save_memory", CONSEQUENTIAL_CATEGORIES)

    def test_save_memory_parks_by_default_and_executes_when_permitted(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            state = StateStore(base / "state.db")
            prefs = Preferences()
            transport = RecordingTransport()
            router = DeliveryRouter(transport, route="chat")
            engine = LookEngine(
                state, {"fake": FakeAdapter()}, prefs, router,
                artifacts_dir=base / "artifacts")
            try:
                # 1. Default: parks as pending decision
                state.record_session_end("sess-1", ended_ts=time.time() - 3600)
                brief1 = engine.collect_brief("lookback")
                rep1 = engine.submit_candidates(
                    "lookback",
                    [{
                        "kind": "prepared",
                        "summary": "Remember preference for morning briefs",
                        "session_id": "sess-1",
                        "action": {
                            "category": "save_memory",
                            "target": "user",
                            "entry": "Prefers concise morning briefs.",
                        },
                    }],
                    brief_id=brief1["brief_id"],
                    delivery_mode="final_response",
                )
                self.assertEqual(len(rep1.decisions), 1)
                self.assertEqual(len(rep1.executed), 0)
                pending = state.list_pending("pending")
                self.assertEqual(len(pending), 1)
                self.assertEqual(pending[0]["category"], "save_memory")

                # 2. Opt-in via permit: executes automatically
                prefs.permits.add("save_memory")
                state.record_session_end("sess-2", ended_ts=time.time() - 3600)
                brief2 = engine.collect_brief("lookback")
                rep2 = engine.submit_candidates(
                    "lookback",
                    [{
                        "kind": "prepared",
                        "summary": "Remember preference for dark mode",
                        "session_id": "sess-2",
                        "action": {
                            "category": "save_memory",
                            "target": "user",
                            "entry": "Uses dark mode.",
                        },
                    }],
                    brief_id=brief2["brief_id"],
                    delivery_mode="final_response",
                )
                self.assertEqual(len(rep2.to_execute), 1)
                self.assertEqual(len(rep2.decisions), 0)
                self.assertEqual(
                    rep2.to_execute[0]["action"]["category"], "save_memory")
            finally:
                state.close()


class PreparedArtifactsTests(unittest.TestCase):
    def _make_engine(self, base: Path, *, dry_run: bool = False,
                     failing: bool = False, permits: list[str] | None = None):
        state = StateStore(base / "state.db")
        state.set_watermark("fake", 1.0)
        prefs = Preferences(permits=set(permits or []))
        adapter = FakeAdapter(items=[
            make_item("t1", ts=time.time() + 10, title="Q4 Kickoff"),
        ])
        transport = _FailingTransport() if failing else RecordingTransport()
        router = DeliveryRouter(transport, route="chat", dry_run=dry_run)
        engine = LookEngine(
            state, {"fake": adapter}, prefs, router,
            artifacts_dir=base / "artifacts")
        return state, engine, transport

    def test_prepared_detail_materializes_artifact_and_links_in_response(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            state, engine, _ = self._make_engine(base)
            try:
                brief = engine.collect_brief("morning")
                rep = engine.submit_candidates(
                    "morning",
                    [{
                        "kind": "prepared",
                        "summary": "Kickoff brief ready",
                        "detail": "# Q4 Kickoff\n\n- Milestone A\n- Milestone B\n",
                        "evidence": [{"source": "fake", "source_id": "t1"}],
                    }],
                    brief_id=brief["brief_id"],
                    delivery_mode="final_response",
                )
                self.assertEqual(len(rep.artifacts), 1)
                art = Path(rep.artifacts[0]["path"])
                self.assertTrue(art.exists())
                self.assertEqual(art.parent, base / "artifacts")
                self.assertIn("Milestone A", art.read_text(encoding="utf-8"))
                self.assertIn(f"(Saved to {art})", rep.text)
                self.assertIn(f"(Saved to {art})", rep.final_response)
                # Issue #52: inline preview appears in delivered text
                self.assertIn("Milestone A", rep.text)
                self.assertIn("Milestone B", rep.final_response)
                self.assertEqual(
                    rep.artifacts[0]["preview"],
                    "# Q4 Kickoff\n\n- Milestone A\n- Milestone B")
            finally:
                state.close()

    def test_permitted_action_content_artifact_preserved_across_finalize(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            state, engine, _ = self._make_engine(base, permits=["draft_reply"])
            try:
                brief = engine.collect_brief("morning")
                rep = engine.submit_candidates(
                    "morning",
                    [{
                        "kind": "prepared",
                        "summary": "Drafted kickoff memo",
                        "evidence": [{"source": "fake", "source_id": "t1"}],
                        "action": {
                            "category": "draft_reply",
                            "content": "# Memo\n\nPrepared body text.",
                        },
                    }],
                    brief_id=brief["brief_id"],
                    delivery_mode="final_response",
                )
                self.assertEqual(len(rep.artifacts), 1)
                art = Path(rep.artifacts[0]["path"])
                self.assertTrue(art.exists())
                pid = rep.to_execute[0]["id"]
                self.assertTrue(state.transition_pending_status(
                    pid, "approved", "done"))
                final = engine.finalize_report(rep.report_id)
                self.assertIn("Took care of this: Drafted kickoff memo",
                              final["final_response"])
                self.assertIn(f"(Saved to {art})", final["final_response"])
                self.assertIn("Prepared body text.", final["final_response"])
                self.assertEqual(final["outreach_items"][0]["type"], "executed")
            finally:
                state.close()

    def test_long_artifact_preview_is_truncated_with_ellipsis(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            state, engine, _ = self._make_engine(base)
            try:
                long_body = "Section " + ("x" * 700) + " TAIL_MARKER"
                brief = engine.collect_brief("morning")
                rep = engine.submit_candidates(
                    "morning",
                    [{
                        "kind": "prepared",
                        "summary": "Long research brief",
                        "detail": long_body,
                        "evidence": [{"source": "fake", "source_id": "t1"}],
                    }],
                    brief_id=brief["brief_id"],
                    delivery_mode="final_response",
                )
                art = Path(rep.artifacts[0]["path"])
                # Full text is on disk; inline preview is capped (~500 chars)
                self.assertIn("TAIL_MARKER", art.read_text(encoding="utf-8"))
                self.assertNotIn("TAIL_MARKER", rep.final_response)
                self.assertIn("…", rep.final_response)
                self.assertLessEqual(len(rep.artifacts[0]["preview"]), 501)
            finally:
                state.close()

    def test_dry_run_writes_no_artifacts(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            state, engine, _ = self._make_engine(base, dry_run=True)
            try:
                brief = engine.collect_brief("morning")
                rep = engine.submit_candidates(
                    "morning",
                    [{
                        "kind": "prepared",
                        "summary": "Kickoff brief ready",
                        "detail": "# Dry run content",
                        "evidence": [{"source": "fake", "source_id": "t1"}],
                    }],
                    brief_id=brief["brief_id"],
                    delivery_mode="final_response",
                )
                self.assertEqual(rep.artifacts, [])
                self.assertFalse((base / "artifacts").exists())
            finally:
                state.close()

    def test_delivery_failure_rolls_back_created_artifacts(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            state, engine, _ = self._make_engine(base, failing=True)
            try:
                brief = engine.collect_brief("morning")
                rep = engine.submit_candidates(
                    "morning",
                    [{
                        "kind": "prepared",
                        "summary": "Kickoff brief ready",
                        "detail": "# Should be rolled back",
                        "evidence": [{"source": "fake", "source_id": "t1"}],
                    }],
                    brief_id=brief["brief_id"],
                    delivery_mode="router",
                )
                self.assertTrue(rep.delivery_failed)
                self.assertEqual(rep.artifacts, [])
                if (base / "artifacts").exists():
                    self.assertEqual(list((base / "artifacts").glob("*")), [])
            finally:
                state.close()


class SkillGuidanceTests(unittest.TestCase):
    def test_skill_covers_in_turn_proactivity_memory_and_artifacts(self):
        text = skill_path().read_text(encoding="utf-8")
        self.assertIn("## In-turn proactivity", text)
        self.assertIn("save_memory", text)
        self.assertIn("actually stated", text)
        self.assertIn("do\nnot propose inferences", text)
        self.assertIn("artifacts/", text)


class HermesReviewFixesTests(unittest.TestCase):
    def test_resolve_scripts_dir_ignores_unrelated_hermes_home(self):
        from unittest import mock
        from proactivity.triggers import resolve_scripts_dir

        with tempfile.TemporaryDirectory() as fake_home, \
                tempfile.TemporaryDirectory() as test_data:
            cfg = Config(data_dir=Path(test_data))
            with mock.patch.dict(
                    os.environ, {"HERMES_HOME": fake_home}, clear=False):
                # Standalone temp data_dir outside plugin-data must NOT
                # resolve to $HERMES_HOME/scripts — even when TMPDIR itself
                # lives inside $HERMES_HOME (e.g. /opt/data/cache/scratch).
                self.assertIsNone(resolve_scripts_dir(None, cfg))
                nested_tmp = Config(
                    data_dir=Path(fake_home) / "cache" / "scratch" / "tmp123")
                self.assertIsNone(resolve_scripts_dir(None, nested_tmp))
                nested_ctx = SimpleNamespace(
                    state=SimpleNamespace(data_dir=str(nested_tmp.data_dir)))
                self.assertIsNone(resolve_scripts_dir(nested_ctx, nested_tmp))
                # A real plugin-data dir (via ctx or config) DOES resolve.
                profile_cfg = Config(
                    data_dir=Path(fake_home) / "plugin-data" / "agent-plugin-proactivity-1234")
                self.assertEqual(
                    resolve_scripts_dir(None, profile_cfg),
                    Path(fake_home) / "scripts")
                # A profile ctx.state.data_dir under plugin-data resolves
                # to its own profile's scripts/ regardless of HERMES_HOME.
                profile_ctx = SimpleNamespace(
                    state=SimpleNamespace(
                        data_dir=str(Path(test_data) / "plugin-data" / "p")))
                self.assertEqual(
                    resolve_scripts_dir(profile_ctx, cfg),
                    Path(test_data) / "scripts")

    def test_cron_jobs_receive_and_reconcile_config_timezone(self):
        from proactivity.triggers import DispatchCronBackend, desired_jobs

        cfg = Config(data_dir=Path("/tmp/unused"), timezone="America/Chicago")
        jobs = desired_jobs(cfg)
        self.assertTrue(all(j.get("timezone") == "America/Chicago" for j in jobs))

        # Matching timezone -> no update needed
        existing = {
            "name": jobs[0]["name"],
            "schedule": jobs[0]["schedule"],
            "prompt": jobs[0]["prompt"],
            "deliver": "local",
            "timezone": "America/Chicago",
        }
        self.assertFalse(DispatchCronBackend._differs(existing, jobs[0]))

        # Changed timezone -> differs
        existing_utc = dict(existing, timezone="UTC")
        self.assertTrue(DispatchCronBackend._differs(existing_utc, jobs[0]))

        # Clearing config.timezone -> differs and sends timezone="" to unpin
        cfg_clear = Config(data_dir=Path("/tmp/unused"), timezone="")
        job_clear = desired_jobs(cfg_clear)[0]
        self.assertNotIn("timezone", job_clear)
        self.assertTrue(DispatchCronBackend._differs(existing, job_clear))
        upd_args = DispatchCronBackend._job_args("update", job_clear, existing)
        self.assertEqual(upd_args.get("timezone"), "")

    def test_upsert_task_merges_partial_updates_and_preserves_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            rt = PluginRuntime(_FakeCtx(data_dir), config=Config.load(data_dir))
            try:
                created = json.loads(rt.tool_upsert_task({
                    "id": "t-partial",
                    "title": "Submit taxes",
                    "due": "2026-04-15",
                    "notes": "Gather W-2 first",
                }))
                self.assertTrue(created["ok"])

                # Update status only without resending title, due, or notes
                updated = json.loads(rt.tool_upsert_task({
                    "id": "t-partial",
                    "status": "done",
                }))
                self.assertTrue(updated["ok"])
                task = updated["task"]
                self.assertEqual(task["title"], "Submit taxes")
                self.assertEqual(task["status"], "done")
                self.assertEqual(task["due"], "2026-04-15")
                self.assertEqual(task["notes"], "Gather W-2 first")

                # Explicit empty string clears optional due field
                cleared = json.loads(rt.tool_upsert_task({
                    "id": "t-partial",
                    "due": "",
                }))
                self.assertTrue(cleared["ok"])
                self.assertNotIn("due", cleared["task"])
                self.assertEqual(cleared["task"]["notes"], "Gather W-2 first")

                # Creating a brand-new task without title still errors
                err = json.loads(rt.tool_upsert_task({
                    "id": "brand-new",
                    "status": "open",
                }))
                self.assertIn("error", err)
            finally:
                rt.close()

    def test_cron_fallback_retries_once_on_session_start(self):
        from proactivity.triggers import DispatchCronBackend, ManifestCronBackend

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            ready = [False]
            calls = []

            class DelayedBuiltinsCtx:
                state = SimpleNamespace(data_dir=str(data_dir))

                def post_message(self, text: str) -> bool:
                    return True

                def dispatch_tool(self, name: str, args: dict):
                    calls.append((name, args.get("action")))
                    if not ready[0]:
                        return json.dumps({"error": "unknown tool: cronjob_manage"})
                    if args.get("action") == "list":
                        return json.dumps({"jobs": []})
                    return json.dumps({"ok": True})

            rt = PluginRuntime(DelayedBuiltinsCtx(), config=Config.load(data_dir))
            try:
                rt.start()
                self.assertIsInstance(rt.cron_backend, ManifestCronBackend)
                manifest = data_dir / "cron-jobs.json"
                self.assertTrue(manifest.exists())

                # Built-in tools become available before the first session starts
                ready[0] = True
                rt.hook_session_start(session_id="sess-1")
                self.assertIsInstance(rt.cron_backend, DispatchCronBackend)
                self.assertFalse(manifest.exists())
                # Second session start does not re-register
                count_after_first = len(calls)
                rt.hook_session_start(session_id="sess-2")
                self.assertEqual(len(calls), count_after_first)
            finally:
                rt.close()


if __name__ == "__main__":
    unittest.main()
