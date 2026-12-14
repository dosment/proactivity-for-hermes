"""Tests for issue #50: Slack gateway fingerprinting, save_memory,
in-turn proactivity skill guidance, and prepared-work artifacts."""

from __future__ import annotations

import json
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
                self.assertIn(f"[artifact: {art}]", rep.text)
                self.assertIn(f"[artifact: {art}]", rep.final_response)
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
                self.assertIn("Done: Drafted kickoff memo", final["final_response"])
                self.assertIn(f"[artifact: {art}]", final["final_response"])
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
        self.assertIn("artifacts/", text)


if __name__ == "__main__":
    unittest.main()
