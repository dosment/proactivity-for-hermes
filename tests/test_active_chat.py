"""Tests for delivery_route='active_chat' with home-channel fallback."""

from __future__ import annotations

import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from proactivity.config import Config
from proactivity.live_context import find_most_recent_live_session
from proactivity.runtime import PluginRuntime
from proactivity.triggers import LOOK_PROMPT, URGENT_PROMPT, desired_jobs


class _FakeCtx:
    def __init__(self, data_dir: Path, inject_result: bool = True):
        self.state = type("State", (), {"data_dir": str(data_dir)})()
        self.inject_result = inject_result
        self.injected: list[tuple[str, dict]] = []

    def inject_message(self, content: str, **kwargs) -> bool:
        self.injected.append((content, kwargs))
        return self.inject_result


def _make_hermes_state_db(path: Path, sessions: list[tuple]):
    conn = sqlite3.connect(str(path))
    conn.execute(
        "CREATE TABLE sessions ("
        "id TEXT PRIMARY KEY, source TEXT, last_activity_at REAL, hidden INTEGER,"
        " session_key TEXT, origin_json TEXT"
        ")"
    )
    normalized = []
    for row in sessions:
        sid, source, ts, hidden = row[:4]
        session_key = row[4] if len(row) > 4 else None
        origin_json = row[5] if len(row) > 5 else None
        normalized.append((sid, source, ts, hidden, session_key, origin_json))
    conn.executemany(
        "INSERT INTO sessions (id, source, last_activity_at, hidden, "
        "session_key, origin_json) VALUES (?, ?, ?, ?, ?, ?)",
        normalized,
    )
    conn.commit()
    conn.close()


class ActiveChatRouteTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.data_dir = self.root / "plugin-data" / "proactivity"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.hermes_db = self.root / "state.db"

    def tearDown(self):
        self.tmp.cleanup()

    def _runtime(self, route: str = "active_chat", inject_result: bool = True,
                 dry_run: bool = False):
        cfg = Config(
            data_dir=self.data_dir,
            delivery_route=route,
            delivery_channel="slack:C123",
            dry_run=dry_run,
            recent_chat_hours=3.0,
        )
        ctx = _FakeCtx(self.data_dir, inject_result=inject_result)
        rt = PluginRuntime(ctx, config=cfg)
        rt.engine.hermes_state_db = self.hermes_db
        return rt, ctx

    def test_config_accepts_active_chat_and_defaults_to_home(self):
        default_cfg = Config.load(self.data_dir)
        self.assertEqual(default_cfg.delivery_route, "home")

        (self.data_dir / "config.json").write_text(
            json.dumps({"delivery_route": "active_chat"}), encoding="utf-8")
        cfg = Config.load(self.data_dir)
        self.assertEqual(cfg.delivery_route, "active_chat")
        self.assertIsNone(cfg.config_error)

    def test_triggers_use_home_fallback_and_prompt_mentions_active_chat(self):
        cfg = Config(
            data_dir=self.data_dir,
            delivery_route="active_chat",
            delivery_channel="",
        )
        jobs = desired_jobs(cfg, home_target="slack")
        morning = next(j for j in jobs if j["window"] == "morning")
        self.assertEqual(morning["deliver"], "slack")
        for prompt in (LOOK_PROMPT, URGENT_PROMPT):
            self.assertIn("active_chat_ready", prompt)
            self.assertIn("proactivity_deliver_active_chat", prompt)

    def test_find_most_recent_live_session_skips_cron_unrouted_and_stale(self):
        now = time.time()
        _make_hermes_state_db(self.hermes_db, [
            ("cron_1", "cron", now - 60, 0, "agent:main:cron:1", None),
            ("sess_cli", "cli", now - 90, 0, None, None),
            ("sess_hidden", "slack", now - 120, 1,
             "agent:main:slack:dm:T1:D1", None),
            ("20261228_120000_abcd1234", "slack", now - 300, 0,
             "agent:main:slack:dm:T1:D2", None),
            ("sess_old", "slack", now - 5 * 3600, 0,
             "agent:main:slack:dm:T1:D3", None),
        ])
        found = find_most_recent_live_session(
            self.hermes_db, window_hours=3.0, now=now)
        self.assertIsNotNone(found)
        self.assertEqual(found["session_id"], "20261228_120000_abcd1234")
        self.assertEqual(found["session_key"], "agent:main:slack:dm:T1:D2")
        self.assertEqual(found["source"], "slack")

    def test_submit_and_deliver_active_chat_uses_session_key(self):
        now = time.time()
        _make_hermes_state_db(self.hermes_db, [
            ("20261228_120000_abcd1234", "telegram", now - 120, 0,
             "agent:main:telegram:dm:42", None),
        ])
        rt, ctx = self._runtime(route="active_chat", inject_result=True)
        try:
            rt.state.set_watermark("tasks", time.time() - 10)
            rt.tool_upsert_task({"id": "t1", "title": "Renew lease", "status": "open"})
            brief = json.loads(rt.tool_collect_brief({"window": "morning"}))
            report = json.loads(rt.tool_submit_candidates({
                "window": "morning",
                "brief_id": brief["brief_id"],
                "delivery_mode": "final_response",
                "candidates": [{
                    "kind": "information",
                    "summary": "Lease renewal task is open.",
                    "evidence": [{"source": "tasks", "source_id": "t1"}],
                }],
            }))
            self.assertTrue(report.get("active_chat_ready"))
            self.assertEqual(
                report.get("active_chat_session_id"), "20261228_120000_abcd1234")
            self.assertEqual(
                report.get("active_chat_session_key"), "agent:main:telegram:dm:42")
            self.assertIn("proactivity_deliver_active_chat", report["instruction"])

            res = json.loads(rt.tool_deliver_active_chat({
                "report_id": report["report_id"],
                "message": "Quick heads-up — your lease renewal task is still open.",
            }))
            self.assertTrue(res["injected"])
            self.assertEqual(res["session_id"], "20261228_120000_abcd1234")
            self.assertEqual(res["session_key"], "agent:main:telegram:dm:42")
            self.assertEqual(len(ctx.injected), 1)
            text, kwargs = ctx.injected[0]
            self.assertIn("lease renewal task is still open", text)
            self.assertEqual(kwargs.get("session_key"), "agent:main:telegram:dm:42")
            self.assertEqual(kwargs.get("role"), "user")
        finally:
            rt.close()

    def test_origin_only_session_injects_via_origin(self):
        now = time.time()
        origin = {
            "platform": "slack",
            "chat_id": "D999",
            "chat_type": "dm",
            "scope_id": "T123",
        }
        _make_hermes_state_db(self.hermes_db, [
            ("20261228_120500_efgh5678", "slack", now - 60, 0,
             None, json.dumps(origin)),
        ])
        rt, ctx = self._runtime(route="active_chat", inject_result=True)
        try:
            res = json.loads(rt.tool_deliver_active_chat({
                "report_id": "rep-origin",
                "message": "Quick origin-routed check-in.",
            }))
            self.assertTrue(res["injected"])
            self.assertEqual(res["origin"], origin)
            self.assertEqual(len(ctx.injected), 1)
            _text, kwargs = ctx.injected[0]
            self.assertEqual(kwargs.get("origin"), origin)
            self.assertNotIn("session_key", kwargs)
        finally:
            rt.close()

    def test_unrouted_only_sessions_fall_back_without_injecting(self):
        now = time.time()
        _make_hermes_state_db(self.hermes_db, [
            ("sess_cli_only", "cli", now - 60, 0, None, None),
        ])
        rt, ctx = self._runtime(route="active_chat", inject_result=True)
        try:
            rt.tool_upsert_task({"id": "t9", "title": "Check report", "status": "open"})
            brief = json.loads(rt.tool_collect_brief({"window": "morning"}))
            report = json.loads(rt.tool_submit_candidates({
                "window": "morning",
                "brief_id": brief["brief_id"],
                "delivery_mode": "final_response",
                "candidates": [{
                    "kind": "information",
                    "summary": "Report task is open.",
                    "evidence": [{"source": "tasks", "source_id": "t9"}],
                }],
            }))
            self.assertFalse(report.get("active_chat_ready", False))
            res = json.loads(rt.tool_deliver_active_chat({
                "report_id": report["report_id"],
                "message": "Should fall back.",
            }))
            self.assertFalse(res["injected"])
            self.assertEqual(ctx.injected, [])
        finally:
            rt.close()

    def test_legacy_sessions_table_without_routing_columns_falls_back(self):
        now = time.time()
        conn = sqlite3.connect(str(self.hermes_db))
        conn.execute(
            "CREATE TABLE sessions ("
            "id TEXT PRIMARY KEY, source TEXT, last_activity_at REAL, hidden INTEGER"
            ")"
        )
        conn.execute(
            "INSERT INTO sessions VALUES (?, ?, ?, ?)",
            ("legacy_id_1", "slack", now - 60, 0),
        )
        conn.commit()
        conn.close()
        self.assertIsNone(
            find_most_recent_live_session(self.hermes_db, window_hours=3.0, now=now)
        )

    def test_deliver_active_chat_falls_back_when_refused(self):
        now = time.time()
        _make_hermes_state_db(self.hermes_db, [
            ("sess_live_99", "slack", now - 60, 0,
             "agent:main:slack:dm:T1:D99", None),
        ])
        rt, ctx = self._runtime(route="active_chat", inject_result=False)
        try:
            res = json.loads(rt.tool_deliver_active_chat({
                "report_id": "rep-1",
                "message": "Quick check-in.",
            }))
            self.assertFalse(res["injected"])
            self.assertEqual(len(ctx.injected), 1)
            self.assertEqual(
                ctx.injected[0][1].get("session_key"),
                "agent:main:slack:dm:T1:D99",
            )
        finally:
            rt.close()

    def test_home_route_never_sets_active_chat_ready(self):
        now = time.time()
        _make_hermes_state_db(self.hermes_db, [
            ("sess_live_1", "slack", now - 60, 0,
             "agent:main:slack:dm:T1:D1", None),
        ])
        rt, _ctx = self._runtime(route="home")
        try:
            rt.tool_upsert_task({"id": "t2", "title": "Call dentist", "status": "open"})
            brief = json.loads(rt.tool_collect_brief({"window": "morning"}))
            report = json.loads(rt.tool_submit_candidates({
                "window": "morning",
                "brief_id": brief["brief_id"],
                "delivery_mode": "final_response",
                "candidates": [{
                    "kind": "information",
                    "summary": "Dentist task is open.",
                    "evidence": [{"source": "tasks", "source_id": "t2"}],
                }],
            }))
            self.assertFalse(report.get("active_chat_ready", False))
        finally:
            rt.close()

    def test_lookbacks_fallback_requires_routable_session_key_or_origin(self):
        rt, ctx = self._runtime(route="active_chat", inject_result=True)
        try:
            # Raw session_id only must NOT be passed as session_key.
            rt.state.record_session_end(
                "sess_hook_unrouted", time.time() - 60,
                {"platform": "slack", "chat_id": "C999"})
            res_unrouted = json.loads(rt.tool_deliver_active_chat({
                "report_id": "rep-2a",
                "message": "Should not inject raw session_id.",
            }))
            self.assertFalse(res_unrouted["injected"])
            self.assertEqual(ctx.injected, [])

            # When context carries session_key, fallback injects by session_key.
            rt.state.record_session_end(
                "sess_hook_7", time.time() - 30,
                {
                    "platform": "slack",
                    "chat_id": "C999",
                    "session_key": "agent:main:slack:group:T1:C999",
                })
            res = json.loads(rt.tool_deliver_active_chat({
                "report_id": "rep-2b",
                "message": "Heads-up from look.",
            }))
            self.assertTrue(res["injected"])
            self.assertEqual(res["session_id"], "sess_hook_7")
            self.assertEqual(res["session_key"], "agent:main:slack:group:T1:C999")
            self.assertEqual(
                ctx.injected[0][1].get("session_key"),
                "agent:main:slack:group:T1:C999",
            )
        finally:
            rt.close()

    def test_status_reports_active_chat_fallback_target(self):
        rt, _ctx = self._runtime(route="active_chat")
        try:
            status = json.loads(rt.tool_status({}))
            self.assertEqual(status["delivery_route"], "active_chat")
            self.assertEqual(status["delivery_target"], "slack:C123")
        finally:
            rt.close()


if __name__ == "__main__":
    unittest.main()
