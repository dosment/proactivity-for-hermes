"""Tests for connector hardening (#43-#46), SlackAdapter (#47), and HubSpotAdapter (#48)."""

from __future__ import annotations

import http.server
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from proactivity.adapters import (
    HubSpotAdapter,
    McpAdapter,
    SlackAdapter,
    SourceUnavailable,
    build_adapters,
)
from proactivity.config import Config
from proactivity.runtime import PluginRuntime
from proactivity.state import StateStore
from proactivity.triggers import ensure_urgent_monitor_script


# ---------------------------------------------------------------- #43, #45, #46

class McpHardeningTests(unittest.TestCase):
    def test_mcp_date_only_and_floating_use_local_timezone_for_today(self):
        # Issue #43: in America/Chicago (UTC-6), a Linear issue with
        # dueDate="2026-12-15" must match the 07:00 CST morning look.
        chi = ZoneInfo("America/Chicago")
        morning_7am = datetime(2026, 12, 15, 7, 0, tzinfo=chi).timestamp()
        window_end = morning_7am + 36 * 3600.0

        issues = [
            {"id": "LIN-1", "title": "Ship release", "dueDate": "2026-12-15",
             "updatedAt": "2026-12-01T12:00:00Z", "state": {"type": "started"}},
            {"id": "LIN-2", "title": "Floating call", "dueDate": "2026-12-15T09:00",
             "updatedAt": "2026-12-01T12:00:00Z", "state": {"type": "started"}},
            {"id": "LIN-3", "title": "Yesterday", "dueDate": "2026-12-14",
             "updatedAt": "2026-12-01T12:00:00Z", "state": {"type": "started"}},
        ]
        adapter = McpAdapter("linear", {
            "server": "linear",
            "kind": "task",
            "list_tool": "list_issues",
            "items_path": "issues",
            "fields": {
                "id": "id",
                "timestamp": "updatedAt",
                "starts_at": "dueDate",
                "status": "state.type",
                "summary": "title",
            },
            "_call_mcp": lambda s, t, a, timeout=30.0: {"ok": True, "data": {"issues": issues}},
        }, tz="America/Chicago")

        up = adapter.upcoming(morning_7am, window_end)
        self.assertEqual(sorted(i.source_id for i in up), ["LIN-1", "LIN-2"])

    def test_nested_status_and_custom_done_values_filter_upcoming(self):
        # Issue #45: Linear nested state.type and HubSpot properties.dealstage
        # must filter closed items out of upcoming() and expose payload["status"].
        chi = ZoneInfo("America/Chicago")
        now = datetime(2026, 12, 15, 7, 0, tzinfo=chi).timestamp()
        end = now + 36 * 3600.0

        deals = [
            {"id": "d1", "properties": {
                "dealname": "Open Deal", "dealstage": "contractsent",
                "closedate": "2026-12-15", "hs_lastmodifieddate": "2026-12-10T10:00:00Z"}},
            {"id": "d2", "properties": {
                "dealname": "Won Deal", "dealstage": "closedwon",
                "closedate": "2026-12-15", "hs_lastmodifieddate": "2026-12-10T10:00:00Z"}},
        ]
        adapter = McpAdapter("hs_mcp", {
            "server": "hubspot",
            "kind": "task",
            "list_tool": "search_deals",
            "items_path": "results",
            "done_values": ["closedwon", "closedlost"],
            "fields": {
                "id": "id",
                "timestamp": "properties.hs_lastmodifieddate",
                "starts_at": "properties.closedate",
                "status": "properties.dealstage",
                "summary": "properties.dealname",
            },
            "_call_mcp": lambda s, t, a, timeout=30.0: {"ok": True, "data": {"results": deals}},
        }, tz="America/Chicago")

        up = adapter.upcoming(now, end)
        self.assertEqual([i.source_id for i in up], ["d1"])
        self.assertEqual(up[0].payload["status"], "contractsent")

    def test_batch_verification_caches_list_tool_when_no_get_tool(self):
        # Issue #46: without get_tool, verifying N items hits list_tool once.
        calls = []
        records = [
            {"id": "m1", "updated": 2000.0, "summary": "First"},
            {"id": "m2", "updated": 2001.0, "summary": "Second"},
            {"id": "m3", "updated": 2002.0, "summary": "Third"},
        ]

        def fake_mcp(server, tool, args, timeout=30.0):
            calls.append(tool)
            return {"ok": True, "data": {"items": records}}

        adapter = McpAdapter("slack_mcp", {
            "server": "slack",
            "kind": "message",
            "list_tool": "search_messages",
            "max_items": 2,
            "_call_mcp": fake_mcp,
        })
        polled = adapter.poll(1000.0)
        # max_items=2 keeps the 2 newest (m3, m2) and records overflow=1.
        self.assertEqual([i.source_id for i in polled], ["m3", "m2"])
        self.assertEqual(adapter.last_overflow, 1)
        self.assertEqual(len(calls), 1)

        # Two fetch() calls reuse ONE cached list call (total calls = 2, not 3).
        f1 = adapter.fetch("m3")
        f2 = adapter.fetch("m2")
        self.assertIsNotNone(f1)
        self.assertIsNotNone(f2)
        self.assertEqual(len(calls), 2)

    def test_brief_reports_truncated_sources_and_status_reports_costs(self):
        with tempfile.TemporaryDirectory() as tmp:
            records = [
                {"id": f"i{k}", "updated": 2000.0 + k, "summary": f"Item {k}"}
                for k in range(5)
            ]

            class FakeCtx:
                def call_mcp(self, server, tool, args, timeout=30.0):
                    return {"ok": True, "data": {"items": records}}

            cfg = Config(data_dir=Path(tmp), adapters={
                "linear": {
                    "type": "mcp",
                    "server": "linear",
                    "kind": "task",
                    "list_tool": "list_issues",
                    "max_items": 2,
                },
            })
            rt = PluginRuntime(ctx=FakeCtx(), config=cfg)
            try:
                rt.state.set_watermark("linear", 1000.0)
                brief = rt.engine.collect_brief("morning")
                self.assertEqual(brief.get("truncated_sources"), {"linear": 3})

                st = json.loads(rt.tool_status({}))
                self.assertIn("source_costs", st)
                self.assertIn("batched verification", st["source_costs"]["linear"])
            finally:
                rt.close()


# ---------------------------------------------------------------- #47

class SlackAdapterTests(unittest.TestCase):
    def test_poll_threads_fetch_edit_delete_and_filters(self):
        state = {
            "history": [
                {"ts": "2000.000100", "user": "U_ALEX", "text": "Can we move launch?",
                 "reply_count": 1, "latest_reply": "2010.000200"},
                {"ts": "2001.000100", "user": "U_BOT", "bot_id": "B1",
                 "text": "Automated deploy log"},
                {"ts": "2002.000100", "user": "U_ALEX", "subtype": "channel_join",
                 "text": "joined the channel"},
                {"ts": "2003.000100", "user": "U_ME", "text": "My own message"},
            ],
            "replies": [
                {"ts": "2000.000100", "user": "U_ALEX", "text": "Can we move launch?"},
                {"ts": "2010.000200", "user": "U_KIM", "text": "Yes, Friday works"},
            ],
            "users_ok": True,
            "rate_limited": False,
        }
        user_calls = []

        def fake_request(method, params):
            if state["rate_limited"]:
                raise SourceUnavailable("Slack rate limited (429)")
            if method == "auth.test":
                return {"ok": True, "user_id": "U_BOT"}
            if method == "users.info":
                user_calls.append(params["user"])
                if not state["users_ok"]:
                    return {"ok": False, "error": "missing_scope"}
                names = {"U_ALEX": "Alex", "U_KIM": "Kim"}
                return {"ok": True, "user": {
                    "profile": {"display_name": names.get(params["user"], params["user"])}
                }}
            if method == "conversations.history":
                if params.get("inclusive") == "true":
                    matches = [m for m in state["history"] if m["ts"] == params["latest"]]
                    return {"ok": True, "messages": matches}
                return {"ok": True, "messages": list(state["history"])}
            if method == "conversations.replies":
                if params.get("inclusive") == "true":
                    matches = [m for m in state["replies"] if m["ts"] == params["latest"]]
                    return {"ok": True, "messages": matches}
                return {"ok": True, "messages": list(state["replies"])}
            return {"ok": False, "error": f"unexpected_{method}"}

        adapter = SlackAdapter({
            "channels": ["C123"],
            "include_threads": True,
            "ignore_bots": True,
            "ignore_user_ids": ["U_ME"],
            "_request": fake_request,
        })
        items = adapter.poll(1500.0)
        by_id = {i.source_id: i for i in items}
        self.assertEqual(set(by_id.keys()), {"C123:2000.000100", "C123:2000.000100:2010.000200"})
        self.assertEqual(by_id["C123:2000.000100"].payload["user_name"], "Alex")
        self.assertEqual(by_id["C123:2000.000100:2010.000200"].payload["user_name"], "Kim")

        # fetch() matches poll() content_hash for both top-level and reply,
        # and reuses cached user names (no extra users.info calls).
        f_top = adapter.fetch("C123:2000.000100")
        f_rep = adapter.fetch("C123:2000.000100:2010.000200")
        self.assertEqual(f_top.content_hash(), by_id["C123:2000.000100"].content_hash())
        self.assertEqual(f_rep.content_hash(), by_id["C123:2000.000100:2010.000200"].content_hash())
        self.assertEqual(len(user_calls), 2)

        # Edit changes content_hash.
        state["history"][0]["text"] = "Never mind, keep launch Thursday"
        f_edited = adapter.fetch("C123:2000.000100")
        self.assertNotEqual(f_edited.content_hash(), by_id["C123:2000.000100"].content_hash())

        # Deletion returns None.
        state["history"] = []
        self.assertIsNone(adapter.fetch("C123:2000.000100"))

        # Rate limit raises SourceUnavailable.
        state["rate_limited"] = True
        with self.assertRaises(SourceUnavailable):
            adapter.fetch("C123:2000.000100")

    def test_slack_urgent_monitor_and_status_note(self):
        latest_ts = {"val": "1734192000.000100"}

        class SlackHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                body = json.dumps({
                    "ok": True,
                    "messages": [{"ts": latest_ts["val"], "text": "hi"}],
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(("127.0.0.1", 0), SlackHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                cfg = Config(
                    data_dir=base / "plugin-data" / "proactivity",
                    urgent={"enabled": True, "interval_minutes": 15,
                            "override_quiet_hours": False},
                    adapters={
                        "slack": {
                            "token_env": "TEST_SLACK_BOT_TOKEN",
                            "channels": ["C999"],
                            "base_url": f"http://127.0.0.1:{port}",
                        }
                    },
                )
                rt = PluginRuntime(ctx=None, config=cfg)
                try:
                    self.assertIsInstance(rt.adapters["slack"], SlackAdapter)
                    st = json.loads(rt.tool_status({}))
                    self.assertIn("TEST_SLACK_BOT_TOKEN", st["urgent_monitor_note"])
                    self.assertIn("direct", st["urgent_coverage"]["slack"])

                    scripts_dir = base / "scripts"
                    name = ensure_urgent_monitor_script(cfg, scripts_dir)
                    script = scripts_dir / name
                    src = script.read_text(encoding="utf-8")
                    self.assertIn("TEST_SLACK_BOT_TOKEN", src)
                    self.assertNotIn("xoxb-secret", src)

                    env = dict(os.environ)
                    env["TEST_SLACK_BOT_TOKEN"] = "xoxb-secret"
                    p1 = subprocess.run([sys.executable, str(script)],
                                        capture_output=True, text=True,
                                        env=env, check=True)
                    self.assertIn("slack:C999:1734192000.000100", p1.stdout)

                    latest_ts["val"] = "1734192500.000200"
                    p2 = subprocess.run([sys.executable, str(script)],
                                        capture_output=True, text=True,
                                        env=env, check=True)
                    self.assertIn("slack:C999:1734192500.000200", p2.stdout)
                    self.assertNotEqual(p1.stdout, p2.stdout)
                finally:
                    rt.close()
        finally:
            server.shutdown()
            server.server_close()


# ---------------------------------------------------------------- #48

class HubSpotAdapterTests(unittest.TestCase):
    def test_poll_upcoming_fetch_and_archived(self):
        chi = ZoneInfo("America/Chicago")
        morning_7am = datetime(2026, 12, 15, 7, 0, tzinfo=chi).timestamp()
        window_end = morning_7am + 36 * 3600.0

        deals = {
            "101": {
                "id": "101", "archived": False,
                "properties": {
                    "dealname": "Acme Renewal",
                    "dealstage": "decisionmakerboughtin",
                    "amount": "25000",
                    "closedate": "2026-12-15",
                    "hs_lastmodifieddate": str(int(2000.0 * 1000)),
                    "hubspot_owner_id": "owner-7",
                },
            },
            "102": {
                "id": "102", "archived": False,
                "properties": {
                    "dealname": "Closed Deal",
                    "dealstage": "closedwon",
                    "amount": "10000",
                    "closedate": "2026-12-15",
                    "hs_lastmodifieddate": str(int(2005.0 * 1000)),
                    "hubspot_owner_id": "owner-7",
                },
            },
        }
        tasks = {
            "201": {
                "id": "201", "archived": False,
                "properties": {
                    "hs_task_subject": "Send proposal to Acme",
                    "hs_task_body": "Include Q1 pricing",
                    "hs_task_status": "NOT_STARTED",
                    "hs_task_priority": "HIGH",
                    "hs_timestamp": "2026-12-15T14:00",
                    "hs_lastmodifieddate": str(int(2010.0 * 1000)),
                    "hubspot_owner_id": "owner-7",
                },
            },
            "202": {
                "id": "202", "archived": False,
                "properties": {
                    "hs_task_subject": "Finished call",
                    "hs_task_status": "COMPLETED",
                    "hs_timestamp": "2026-12-15T14:00",
                    "hs_lastmodifieddate": str(int(2015.0 * 1000)),
                    "hubspot_owner_id": "owner-7",
                },
            },
        }
        seen_bodies = []

        def fake_request(method, path, body):
            if method == "POST":
                seen_bodies.append((path, body))
                if "/deals/search" in path:
                    return {"results": list(deals.values())}
                if "/tasks/search" in path:
                    return {"results": list(tasks.values())}
            if method == "GET":
                if "/deals/101" in path:
                    return deals.get("101")
                if "/tasks/201" in path:
                    return tasks.get("201")
                return None
            return None

        adapter = HubSpotAdapter({
            "objects": ["deals", "tasks"],
            "owner_id": "owner-7",
            "timezone": "America/Chicago",
            "_request": fake_request,
        })

        # poll(since) converts seconds -> ms and includes owner filter.
        polled = adapter.poll(1500.0)
        self.assertEqual(
            sorted(i.source_id for i in polled),
            ["deals:101", "deals:102", "tasks:201", "tasks:202"])
        first_filters = seen_bodies[0][1]["filterGroups"][0]["filters"]
        self.assertTrue(any(f["propertyName"] == "hubspot_owner_id"
                            and f["value"] == "owner-7" for f in first_filters))

        # upcoming() returns open deal closing today & open task today,
        # excluding closedwon deal and COMPLETED task.
        up = adapter.upcoming(morning_7am, window_end)
        self.assertEqual(sorted(i.source_id for i in up), ["deals:101", "tasks:201"])

        # fetch() matches poll() content_hash.
        f_deal = adapter.fetch("deals:101")
        polled_deal = [i for i in polled if i.source_id == "deals:101"][0]
        self.assertEqual(f_deal.content_hash(), polled_deal.content_hash())

        # Archived record returns None (dropped by verification).
        deals["101"]["archived"] = True
        self.assertIsNone(adapter.fetch("deals:101"))
        # Missing record (404) returns None.
        self.assertIsNone(adapter.fetch("deals:999"))

    def test_hubspot_urgent_monitor_and_status_note(self):
        mod_box = {"val": "1797270000000"}

        class HSHandler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                self.rfile.read(length)
                body = json.dumps({
                    "results": [{"id": "101", "properties": {
                        "hs_lastmodifieddate": mod_box["val"]}}]
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(("127.0.0.1", 0), HSHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                cfg = Config(
                    data_dir=base / "plugin-data" / "proactivity",
                    urgent={"enabled": True, "interval_minutes": 15,
                            "override_quiet_hours": False},
                    adapters={
                        "hubspot": {
                            "token_env": "TEST_HS_TOKEN",
                            "objects": ["deals"],
                            "base_url": f"http://127.0.0.1:{port}",
                        }
                    },
                )
                rt = PluginRuntime(ctx=None, config=cfg)
                try:
                    self.assertIsInstance(rt.adapters["hubspot"], HubSpotAdapter)
                    st = json.loads(rt.tool_status({}))
                    self.assertIn("TEST_HS_TOKEN", st["urgent_monitor_note"])
                    self.assertIn("direct", st["urgent_coverage"]["hubspot"])

                    scripts_dir = base / "scripts"
                    name = ensure_urgent_monitor_script(cfg, scripts_dir)
                    script = scripts_dir / name
                    src = script.read_text(encoding="utf-8")
                    self.assertIn("TEST_HS_TOKEN", src)
                    self.assertNotIn("pat-secret", src)

                    env = dict(os.environ)
                    env["TEST_HS_TOKEN"] = "pat-secret"
                    p1 = subprocess.run([sys.executable, str(script)],
                                        capture_output=True, text=True,
                                        env=env, check=True)
                    self.assertIn("hubspot:deals:101:1797270000000", p1.stdout)

                    mod_box["val"] = "1797279999000"
                    p2 = subprocess.run([sys.executable, str(script)],
                                        capture_output=True, text=True,
                                        env=env, check=True)
                    self.assertNotEqual(p1.stdout, p2.stdout)
                finally:
                    rt.close()
        finally:
            server.shutdown()
            server.server_close()


# ---------------------------------------------------------------- #44

class McpUrgentFingerprintTests(unittest.TestCase):
    def test_mcp_urgent_fingerprint_wakes_monitor_on_change_only(self):
        # Issue #44: plugin refreshes MCP fingerprint into state.db;
        # urgent monitor reads source_fingerprints and changes stdout
        # only when the connector state actually changes.
        issues_box = {"items": [
            {"id": "LIN-1", "updatedAt": "2026-12-14T10:00:00Z", "title": "Init"}
        ]}

        class FakeCtx:
            def call_mcp(self, server, tool, args, timeout=30.0):
                return {"ok": True, "data": {"issues": list(issues_box["items"])}}

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = Config(
                data_dir=base / "plugin-data" / "proactivity",
                urgent={"enabled": True, "interval_minutes": 15,
                        "override_quiet_hours": False},
                adapters={
                    "linear": {
                        "type": "mcp",
                        "server": "linear",
                        "kind": "task",
                        "list_tool": "list_issues",
                        "items_path": "issues",
                        "urgent_monitor": True,
                        "fields": {"id": "id", "timestamp": "updatedAt",
                                   "summary": "title"},
                    }
                },
            )
            rt = PluginRuntime(ctx=FakeCtx(), config=cfg)
            try:
                st = json.loads(rt.tool_status({}))
                # Before first refresh, status must report pending rather
                # than falsely claiming active coverage (PR #49).
                self.assertIn("pending", st["urgent_coverage"]["linear"])

                scripts_dir = base / "scripts"
                name = ensure_urgent_monitor_script(cfg, scripts_dir)
                script = scripts_dir / name

                # Initial fingerprint refresh -> status flips to active
                # with last_refreshed timestamp, and monitor outputs line.
                fp1 = json.loads(rt.tool_urgent_fingerprint({}))
                self.assertTrue(fp1["ok"])
                st2 = json.loads(rt.tool_status({}))
                self.assertIn("last_refreshed:", st2["urgent_coverage"]["linear"])
                p1 = subprocess.run([sys.executable, str(script)],
                                    capture_output=True, text=True, check=True)
                self.assertIn("connector:linear:", p1.stdout)

                # Unchanged refresh -> identical monitor stdout (no wake).
                rt.tool_urgent_fingerprint({})
                p2 = subprocess.run([sys.executable, str(script)],
                                    capture_output=True, text=True, check=True)
                self.assertEqual(p1.stdout, p2.stdout)

                # New urgent issue arrives -> fingerprint changes -> wakes monitor!
                issues_box["items"].append({
                    "id": "LIN-9", "updatedAt": "2026-12-14T22:00:00Z",
                    "title": "SEV-1 production outage",
                })
                rt.tool_urgent_fingerprint({})
                p3 = subprocess.run([sys.executable, str(script)],
                                    capture_output=True, text=True, check=True)
                self.assertNotEqual(p2.stdout, p3.stdout)
            finally:
                rt.close()

    def test_daemon_refresher_runs_from_non_loop_thread_and_stops_on_close(self):
        # PR #49 review #1: Hermes runs register() on a plain worker thread
        # with no asyncio loop. start() must still refresh fingerprints via
        # a daemon thread and stop cleanly on close().
        refreshed = threading.Event()

        class FakeCtx:
            def call_mcp(self, server, tool, args, timeout=30.0):
                refreshed.set()
                return {"ok": True, "data": {"issues": [
                    {"id": "LIN-7", "updatedAt": "2026-12-14T10:00:00Z", "title": "Ping"}
                ]}}

        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config(
                data_dir=Path(tmp),
                urgent={"enabled": True, "interval_minutes": 15,
                        "fingerprint_interval_seconds": 60.0,
                        "override_quiet_hours": False},
                adapters={
                    "linear": {
                        "type": "mcp",
                        "server": "linear",
                        "kind": "task",
                        "list_tool": "list_issues",
                        "items_path": "issues",
                        "urgent_monitor": True,
                        "fields": {"id": "id", "timestamp": "updatedAt",
                                   "summary": "title"},
                    }
                },
            )
            rt = PluginRuntime(ctx=FakeCtx(), config=cfg)
            try:
                # Call start() on a separate thread with no asyncio loop,
                # mirroring Hermes's plugins_loader thread.
                loader = threading.Thread(target=rt.start)
                loader.start()
                loader.join(timeout=5.0)
                self.assertTrue(refreshed.wait(timeout=3.0))
                # Wait briefly for SQLite write to commit.
                deadline = time.time() + 2.0
                while "linear" not in rt.state.list_source_fingerprints() \
                        and time.time() < deadline:
                    time.sleep(0.02)
                self.assertIn("linear", rt.state.list_source_fingerprints())
                st = json.loads(rt.tool_status({}))
                self.assertIn("last_refreshed:", st["urgent_coverage"]["linear"])
            finally:
                rt.close()
                self.assertFalse(
                    rt._fp_thread is not None and rt._fp_thread.is_alive())


# ---------------------------------------------------------------- PR #49 Slack & HubSpot review fixes

class PR49ReviewFixTests(unittest.TestCase):
    def test_slack_catches_reply_in_preexisting_thread_across_looks(self):
        # PR #49 review #2: parent posted in look 1; reply posted in look 2
        # when conversations.history(oldest=look1_end) no longer returns the parent.
        look = {"step": 1}

        def fake_request(method, params):
            if method == "auth.test":
                return {"ok": True, "user_id": "U_BOT"}
            if method == "users.info":
                return {"ok": True, "user": {"profile": {"display_name": params["user"]}}}
            if method == "conversations.history":
                if look["step"] == 1:
                    return {"ok": True, "messages": [
                        {"ts": "2000.000100", "user": "U_ALEX",
                         "text": "Starting thread yesterday", "reply_count": 0}
                    ]}
                return {"ok": True, "messages": []}
            if method == "conversations.replies":
                if look["step"] == 2 and params["ts"] == "2000.000100":
                    return {"ok": True, "messages": [
                        {"ts": "2000.000100", "user": "U_ALEX",
                         "text": "Starting thread yesterday"},
                        {"ts": "3000.000200", "user": "U_KIM",
                         "text": "Following up today!"},
                    ]}
                return {"ok": True, "messages": []}
            return {"ok": False, "error": "unexpected"}

        with tempfile.TemporaryDirectory() as tmp:
            st = StateStore(Path(tmp) / "state.db")
            try:
                adapter = SlackAdapter({
                    "channels": ["C1"], "include_threads": True,
                    "_request": fake_request,
                }, state=st)
                items1 = adapter.poll(1500.0)
                self.assertEqual([i.source_id for i in items1], ["C1:2000.000100"])

                # Look 2: history is empty, but active thread tracking catches reply!
                look["step"] = 2
                items2 = adapter.poll(2500.0)
                self.assertEqual(
                    [i.source_id for i in items2],
                    ["C1:2000.000100:3000.000200"])
            finally:
                st.close()

    def test_slack_paginates_conversations_history_and_tracks_overflow(self):
        # PR #49 review #3: follow response_metadata.next_cursor up to max_pages.
        def fake_request(method, params):
            if method == "auth.test":
                return {"ok": True, "user_id": "U_BOT"}
            if method == "users.info":
                return {"ok": True, "user": {"profile": {"display_name": "Alex"}}}
            if method == "conversations.history":
                cur = params.get("cursor")
                if not cur:
                    return {
                        "ok": True,
                        "messages": [{"ts": "2002.000000", "user": "U1", "text": "Page 1"}],
                        "response_metadata": {"next_cursor": "cur-2"},
                    }
                if cur == "cur-2":
                    return {
                        "ok": True,
                        "messages": [{"ts": "2001.000000", "user": "U1", "text": "Page 2"}],
                        "response_metadata": {"next_cursor": "cur-3"},
                    }
                return {"ok": True, "messages": []}
            return {"ok": False, "error": "unexpected"}

        adapter = SlackAdapter({
            "channels": ["C1"], "include_threads": False, "max_pages": 2,
            "_request": fake_request,
        })
        items = adapter.poll(1500.0)
        self.assertEqual(
            sorted(i.source_id for i in items),
            ["C1:2001.000000", "C1:2002.000000"])
        # Still had cur-3 after max_pages=2 -> overflow recorded.
        self.assertEqual(adapter.last_overflow, 1)

    def test_hubspot_excludes_custom_pipeline_closed_deal_via_hs_is_closed(self):
        # PR #49 minor: custom pipelines use numeric stage IDs, so hs_is_closed
        # must exclude closed deals even when dealstage isn't "closedwon".
        chi = ZoneInfo("America/Chicago")
        morning_7am = datetime(2026, 12, 15, 7, 0, tzinfo=chi).timestamp()
        window_end = morning_7am + 36 * 3600.0

        def fake_request(method, path, body):
            return {"results": [
                {"id": "301", "archived": False, "properties": {
                    "dealname": "Custom Pipeline Closed",
                    "dealstage": "98765432",
                    "hs_is_closed": "true",
                    "closedate": "2026-12-15",
                    "hs_lastmodifieddate": "1797270000000",
                }},
                {"id": "302", "archived": False, "properties": {
                    "dealname": "Custom Pipeline Open",
                    "dealstage": "12345678",
                    "hs_is_closed": "false",
                    "closedate": "2026-12-15",
                    "hs_lastmodifieddate": "1797270000000",
                }},
            ]}

        adapter = HubSpotAdapter({
            "objects": ["deals"],
            "timezone": "America/Chicago",
            "_request": fake_request,
        })
        up = adapter.upcoming(morning_7am, window_end)
        self.assertEqual([i.source_id for i in up], ["deals:302"])


if __name__ == "__main__":
    unittest.main()
