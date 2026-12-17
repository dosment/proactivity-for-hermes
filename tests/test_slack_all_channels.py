"""Tests for Slack all_channels discovery, exclude_channels, and user-token support."""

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
from pathlib import Path
from unittest import mock

from proactivity.adapters.slack_web import SlackAdapter
from proactivity.config import Config
from proactivity.runtime import PluginRuntime
from proactivity.triggers import ensure_urgent_monitor_script


class SlackAllChannelsAndUserTokenTests(unittest.TestCase):
    def test_all_channels_paginated_discovery_excludes_and_caching(self):
        list_calls = []
        history_channels = []

        def fake_request(method, params):
            if method == "auth.test":
                return {"ok": True, "user_id": "U_OWNER"}
            if method == "conversations.list":
                list_calls.append(dict(params))
                cursor = params.get("cursor")
                if not cursor:
                    return {
                        "ok": True,
                        "channels": [
                            {"id": "C_ENG", "name": "engineering", "is_member": True},
                            {"id": "C_UNJOINED", "name": "other-team", "is_member": False},
                            {"id": "C_SOCIAL", "name": "social", "is_member": True},
                        ],
                        "response_metadata": {"next_cursor": "page2"},
                    }
                return {
                    "ok": True,
                    "channels": [
                        {"id": "C_OPS", "name": "ops", "is_member": True},
                        {"id": "C_NOISY", "name": "alerts-raw", "is_member": True},
                    ],
                    "response_metadata": {"next_cursor": ""},
                }
            if method == "conversations.history":
                cid = params["channel"]
                history_channels.append(cid)
                return {
                    "ok": True,
                    "messages": [
                        {"ts": "2000.000100", "user": "U_TEAMMATE",
                         "text": f"update in {cid}"},
                    ],
                }
            if method == "users.info":
                return {"ok": True, "user": {"profile": {"display_name": "Sam"}}}
            return {"ok": False, "error": f"unexpected_{method}"}

        adapter = SlackAdapter({
            "token_env": "SLACK_USER_TOKEN",
            "channels": ["C_PINNED"],
            "all_channels": True,
            "exclude_channels": ["#Social", "C_NOISY"],
            "channel_discovery_ttl": 300.0,
            "include_threads": False,
            "_request": fake_request,
        })
        self.assertTrue(adapter.urgent_monitor)

        items = adapter.poll(1000.0)
        self.assertEqual(len(list_calls), 2)
        self.assertEqual(history_channels, ["C_PINNED", "C_ENG", "C_OPS"])
        self.assertEqual(
            {i.payload["channel"] for i in items},
            {"C_PINNED", "C_ENG", "C_OPS"},
        )

        # Second call within TTL reuses cached discovery (no new conversations.list).
        fp = adapter.fingerprint()
        self.assertTrue(fp)
        self.assertEqual(len(list_calls), 2)

        # Expiring the cache triggers fresh discovery.
        adapter._discovered_at = time.time() - 600.0
        adapter.fingerprint()
        self.assertEqual(len(list_calls), 4)

    def test_ignore_self_independent_from_ignore_bots_with_user_token(self):
        messages = [
            {"ts": "2001.000100", "user": "U_OWNER", "text": "my own note"},
            {"ts": "2002.000100", "user": "U_BOT", "bot_id": "B_CI", "text": "build green"},
            {"ts": "2003.000100", "user": "U_PEER", "text": "can you review?"},
        ]

        def make_adapter(**overrides):
            def fake_request(method, params):
                if method == "auth.test":
                    return {"ok": True, "user_id": "U_OWNER"}
                if method == "conversations.history":
                    return {"ok": True, "messages": list(messages)}
                if method == "users.info":
                    return {"ok": True, "user": {"name": params["user"]}}
                return {"ok": False, "error": f"unexpected_{method}"}

            settings = {
                "token_env": "SLACK_USER_TOKEN",
                "channels": ["C_TEAM"],
                "include_threads": False,
                "_request": fake_request,
            }
            settings.update(overrides)
            return SlackAdapter(settings)

        # Default (ignore_bots=True, ignore_self=True): only peer message.
        default_items = make_adapter().poll(1000.0)
        self.assertEqual([i.payload["user"] for i in default_items], ["U_PEER"])

        # ignore_bots=True, ignore_self=False: keep own + peer, skip bot.
        keep_self = make_adapter(ignore_bots=True, ignore_self=False).poll(1000.0)
        self.assertEqual(
            [i.payload["user"] for i in keep_self], ["U_OWNER", "U_PEER"])

        # ignore_bots=False, ignore_self=True: keep bot + peer, skip own.
        keep_bots = make_adapter(ignore_bots=False, ignore_self=True).poll(1000.0)
        self.assertEqual(
            [i.payload["user"] for i in keep_bots], ["U_BOT", "U_PEER"])

    def test_include_dms_paginates_and_respects_exclude(self):
        def fake_request(method, params):
            if method == "auth.test":
                return {"ok": True, "user_id": "U_OWNER"}
            if method == "conversations.list" and params.get("types") == "im":
                if not params.get("cursor"):
                    return {
                        "ok": True,
                        "channels": [{"id": "D_ONE"}, {"id": "D_SKIP"}],
                        "response_metadata": {"next_cursor": "dm2"},
                    }
                return {
                    "ok": True,
                    "channels": [{"id": "D_TWO"}],
                    "response_metadata": {"next_cursor": ""},
                }
            if method == "conversations.history":
                return {
                    "ok": True,
                    "messages": [
                        {"ts": "3000.000100", "user": "U_PEER", "text": "ping"}
                    ],
                }
            if method == "users.info":
                return {"ok": True, "user": {"name": "peer"}}
            return {"ok": False, "error": f"unexpected_{method}"}

        adapter = SlackAdapter({
            "token_env": "SLACK_USER_TOKEN",
            "include_dms": True,
            "exclude_channels": ["D_SKIP"],
            "include_threads": False,
            "_request": fake_request,
        })
        self.assertTrue(adapter.urgent_monitor)
        items = adapter.poll(1000.0)
        self.assertEqual({i.payload["channel"] for i in items}, {"D_ONE", "D_TWO"})

    def test_user_token_all_channels_coverage_wording_and_truncation(self):
        channels = [
            {"id": f"C{i:02d}", "name": f"chan-{i:02d}", "is_member": True}
            for i in range(12)
        ]

        def fake_request(method, params):
            if method == "conversations.list":
                return {"ok": True, "channels": channels, "response_metadata": {}}
            return {"ok": True, "messages": []}

        adapter = SlackAdapter({
            "token_env": "SLACK_USER_TOKEN",
            "all_channels": True,
            "exclude_channels": ["chan-11"],
            "include_dms": True,
            "_request": fake_request,
        })
        cov = adapter.coverage(live=True)
        self.assertIn("all 11 channels you're in:", cov["sees"])
        self.assertIn("(+3 more)", cov["sees"])
        self.assertIn("(excluding 1)", cov["sees"])
        self.assertIn("plus DMs", cov["sees"])
        self.assertIn("channels you haven't joined", cov["cannot_see"])
        self.assertIn("excluded channels", cov["cannot_see"])
        self.assertNotIn("DMs", cov["cannot_see"])

        # Token prefix detection also identifies xoxp- even on custom env names.
        with mock.patch.dict(os.environ, {"CUSTOM_TOKEN": "xoxp-test"}, clear=False):
            custom = SlackAdapter({
                "token_env": "CUSTOM_TOKEN",
                "all_channels": True,
                "_request": fake_request,
            })
            self.assertTrue(custom._is_user_token())
            cov2 = custom.coverage(live=False)
            self.assertIn("all channels you're in", cov2["sees"])
            self.assertIn("DMs", cov2["cannot_see"])

    def test_status_and_urgent_monitor_support_all_channels_and_user_token(self):
        class MockSlackHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                if "/conversations.list" in self.path:
                    payload = {
                        "ok": True,
                        "channels": [
                            {"id": "C_ENG", "name": "engineering", "is_member": True},
                            {"id": "C_SOC", "name": "social", "is_member": True},
                            {"id": "C_OTHER", "name": "other", "is_member": False},
                        ],
                        "response_metadata": {},
                    }
                else:
                    payload = {
                        "ok": True,
                        "messages": [{"ts": "1734192000.000100", "text": "hello"}],
                    }
                body = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(("127.0.0.1", 0), MockSlackHandler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                # 1. SLACK_USER_TOKEN uses gateway_fingerprint (Tier-1 secret).
                cfg_user = Config(
                    data_dir=base / "p1",
                    urgent={"enabled": True, "interval_minutes": 15},
                    adapters={
                        "slack": {
                            "token_env": "SLACK_USER_TOKEN",
                            "all_channels": True,
                            "exclude_channels": ["social"],
                            "base_url": f"http://127.0.0.1:{port}",
                        }
                    },
                )
                rt = PluginRuntime(ctx=None, config=cfg_user)
                try:
                    rt.adapters["slack"]._request = lambda m, p: (
                        {"ok": True, "channels": [
                            {"id": "C_ENG", "name": "engineering", "is_member": True}
                        ]}
                        if m == "conversations.list"
                        else {"ok": True, "messages": [{"ts": "1734192000.000100"}]}
                    )
                    updated = rt.refresh_urgent_fingerprints()
                    self.assertIn("slack", updated)
                    st = json.loads(rt.tool_status({}))
                    self.assertTrue(
                        st["urgent_coverage"]["slack"].startswith(
                            "gateway_fingerprint (last_refreshed:"))
                    self.assertNotIn(
                        "SLACK_USER_TOKEN",
                        st.get("urgent_monitor_note") or "")
                finally:
                    rt.close()

                # 2. Urgent monitor script discovers C_ENG and excludes social.
                cfg_custom = Config(
                    data_dir=base / "p2",
                    urgent={"enabled": True, "interval_minutes": 15},
                    adapters={
                        "slack": {
                            "token_env": "TEST_SLACK_USER_TOKEN",
                            "all_channels": True,
                            "exclude_channels": ["#social"],
                            "base_url": f"http://127.0.0.1:{port}",
                        }
                    },
                )
                rt2 = PluginRuntime(ctx=None, config=cfg_custom)
                try:
                    scripts_dir = base / "scripts"
                    name = ensure_urgent_monitor_script(cfg_custom, scripts_dir)
                    script = scripts_dir / name
                    env = dict(os.environ)
                    env["TEST_SLACK_USER_TOKEN"] = "xoxp-secret"
                    proc = subprocess.run(
                        [sys.executable, str(script)],
                        capture_output=True, text=True, env=env, check=True,
                    )
                    self.assertIn("slack:C_ENG:1734192000.000100", proc.stdout)
                    self.assertNotIn("C_SOC", proc.stdout)
                    self.assertNotIn("C_OTHER", proc.stdout)
                finally:
                    rt2.close()
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
