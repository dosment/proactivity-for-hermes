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

from proactivity.adapters.base import SourceUnavailable
from proactivity.adapters.slack_web import SlackAdapter
from proactivity.config import Config
from proactivity.runtime import PluginRuntime
from proactivity.triggers import ensure_urgent_monitor_script
from tests.fakes import EngineFixture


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


class SlackChannelIsolationTests(unittest.TestCase):
    """Issue #94: per-channel & per-thread error isolation in SlackAdapter."""

    def test_multi_channel_poll_isolates_not_found_and_skips_retries(self):
        history_calls = []

        def fake_request(method, params):
            if method == "auth.test":
                return {"ok": True, "user_id": "U_OWNER"}
            if method == "conversations.list":
                if params.get("types") == "im":
                    return {"ok": True, "channels": [{"id": "D_GONE"}]}
                return {
                    "ok": True,
                    "channels": [
                        {"id": "C_BAD", "name": "gone", "is_member": True},
                        {"id": "C_GOOD", "name": "eng", "is_member": True},
                        {"id": "C_ARCH", "name": "old", "is_member": True},
                    ],
                }
            if method == "conversations.history":
                cid = params["channel"]
                history_calls.append(cid)
                if cid == "C_BAD":
                    return {"ok": False, "error": "channel_not_found"}
                if cid == "C_ARCH":
                    return {"ok": False, "error": "not_in_channel"}
                if cid == "D_GONE":
                    return {"ok": False, "error": "channel_not_found"}
                return {
                    "ok": True,
                    "messages": [
                        {"ts": "2000.000100", "user": "U_PEER",
                         "text": "ship is ready"},
                    ],
                }
            if method == "users.info":
                return {"ok": True, "user": {"name": "peer"}}
            return {"ok": False, "error": f"unexpected_{method}"}

        fx = EngineFixture(adapters={})
        try:
            adapter = SlackAdapter({
                "all_channels": True,
                "include_dms": True,
                "include_threads": False,
                "channel_discovery_ttl": 300.0,
                "channel_skip_ttl": 3600.0,
                "_request": fake_request,
            }, state=fx.state)
            fx.adapters["slack"] = adapter
            fx.engine.adapters["slack"] = adapter
            fx.state.set_watermark("slack", 1000.0)

            brief = fx.engine.collect_brief("morning")
            # Healthy channel item was returned; Slack health is OK.
            self.assertEqual(len(brief["items"]), 1)
            self.assertEqual(brief["items"][0]["payload"]["channel"], "C_GOOD")
            row = fx.state.get_source_health("slack")
            self.assertIsNotNone(row)
            self.assertEqual(row["consecutive_failures"], 0)
            self.assertIsNotNone(row["last_ok_ts"])

            # Bad channels were dropped from discovered cache & logged once by ID.
            self.assertEqual(adapter._discovered_channels, ["C_GOOD"])
            skip_logs = [
                e for e in fx.state.run_log()
                if e["event"] == "slack_channel_skipped"
            ]
            self.assertEqual(len(skip_logs), 3)
            self.assertTrue(all(e["level"] == "info" for e in skip_logs))
            details = " | ".join(e["detail"] for e in skip_logs)
            self.assertIn("C_BAD", details)
            self.assertIn("channel_not_found", details)
            self.assertIn("C_ARCH", details)
            self.assertIn("not_in_channel", details)
            self.assertIn("D_GONE", details)

            # Second poll does not retry any skipped channel (even uncached DM).
            history_calls.clear()
            adapter.poll(1000.0)
            self.assertEqual(history_calls, ["C_GOOD"])
            self.assertEqual(
                len([e for e in fx.state.run_log()
                     if e["event"] == "slack_channel_skipped"]),
                3,
            )

            # After skip TTL expires, a still-broken channel is re-suppressed
            # without emitting duplicate run_log noise.
            adapter._skipped_channels["D_GONE"] = time.time() - 10.0
            history_calls.clear()
            adapter.poll(1000.0)
            self.assertEqual(history_calls, ["C_GOOD", "D_GONE"])
            self.assertEqual(
                len([e for e in fx.state.run_log()
                     if e["event"] == "slack_channel_skipped"]),
                3,
            )
        finally:
            fx.cleanup()

    def test_healthy_empty_channel_still_isolates_not_found(self):
        def fake_request(method, params):
            if method == "conversations.history":
                if params["channel"] == "C_BAD":
                    return {"ok": False, "error": "is_archived"}
                return {"ok": True, "messages": []}
            return {"ok": True}

        adapter = SlackAdapter({
            "channels": ["C_BAD", "C_QUIET"],
            "include_threads": False,
            "_request": fake_request,
        })
        items = adapter.poll(1000.0)
        self.assertEqual(items, [])
        self.assertIn("C_BAD", adapter._skipped_channels)

    def test_all_channels_failing_still_fails_source_and_classifies_error(self):
        def fake_request(method, params):
            if method == "conversations.history":
                return {"ok": False, "error": "channel_not_found"}
            return {"ok": True}

        fx = EngineFixture(adapters={})
        try:
            adapter = SlackAdapter({
                "channels": ["C_TYPO"],
                "include_threads": False,
                "_request": fake_request,
            }, state=fx.state)
            fx.adapters["slack"] = adapter
            fx.engine.adapters["slack"] = adapter
            fx.state.set_watermark("slack", 1000.0)

            fx.engine.collect_brief("morning")
            row = fx.state.get_source_health("slack")
            self.assertEqual(row["consecutive_failures"], 1)
            self.assertEqual(row["last_error_class"], "other")
            self.assertEqual(row["last_error_code"], "channel_not_found")

            # Run log identifies the failing channel by ID.
            fail_logs = [
                e for e in fx.state.run_log()
                if e["event"] == "adapter_poll_failed"
            ]
            self.assertEqual(len(fail_logs), 1)
            self.assertIn("C_TYPO", fail_logs[0]["detail"])
            self.assertIn("channel_not_found", fail_logs[0]["detail"])

            # Next look STILL retries (C_TYPO was not silently suppressed).
            fx.engine.collect_brief("afternoon")
            row2 = fx.state.get_source_health("slack")
            self.assertEqual(row2["consecutive_failures"], 2)
        finally:
            fx.cleanup()

    def test_source_wide_auth_failures_still_fail_and_classify_as_auth(self):
        # 1. Auth failure during discovery.
        fx1 = EngineFixture(adapters={})
        try:
            adapter = SlackAdapter({
                "all_channels": True,
                "include_threads": False,
                "_request": lambda m, p: {"ok": False, "error": "invalid_auth"},
            }, state=fx1.state)
            fx1.adapters["slack"] = adapter
            fx1.engine.adapters["slack"] = adapter
            fx1.state.set_watermark("slack", 1000.0)

            fx1.engine.collect_brief("morning")
            row = fx1.state.get_source_health("slack")
            self.assertEqual(row["consecutive_failures"], 1)
            self.assertEqual(row["last_error_class"], "auth")
            self.assertEqual(row["last_error_code"], "invalid_auth")
        finally:
            fx1.cleanup()

        # 2. Auth / missing_scope failure during history on a second channel.
        fx2 = EngineFixture(adapters={})
        try:
            def history_auth_fail(method, params):
                if method == "conversations.history":
                    if params["channel"] == "C_OK":
                        return {"ok": True, "messages": []}
                    return {"ok": False, "error": "missing_scope"}
                return {"ok": True}

            adapter2 = SlackAdapter({
                "channels": ["C_OK", "C_PRIV"],
                "include_threads": False,
                "_request": history_auth_fail,
            }, state=fx2.state)
            fx2.adapters["slack"] = adapter2
            fx2.engine.adapters["slack"] = adapter2
            fx2.state.set_watermark("slack", 1000.0)

            fx2.engine.collect_brief("morning")
            row2 = fx2.state.get_source_health("slack")
            self.assertEqual(row2["consecutive_failures"], 1)
            self.assertEqual(row2["last_error_class"], "auth")
            self.assertEqual(row2["last_error_code"], "missing_scope")
        finally:
            fx2.cleanup()

    def test_replies_isolate_thread_not_found_and_mid_poll_channel_loss(self):
        def fake_request(method, params):
            if method == "auth.test":
                return {"ok": True, "user_id": "U_BOT"}
            if method == "conversations.history":
                return {"ok": True, "messages": []}
            if method == "conversations.replies":
                if params["channel"] == "C_VANISHED":
                    return {"ok": False, "error": "channel_not_found"}
                if params["ts"] == "1500.000100":
                    return {"ok": False, "error": "thread_not_found"}
                return {
                    "ok": True,
                    "messages": [
                        {"ts": params["ts"], "user": "U_A", "text": "parent"},
                        {"ts": "2100.000100", "user": "U_B", "text": "alive reply"},
                    ],
                }
            if method == "users.info":
                return {"ok": True, "user": {"name": params["user"]}}
            return {"ok": False, "error": f"unexpected_{method}"}

        adapter = SlackAdapter({
            "channels": ["C_GOOD", "C_VANISHED"],
            "include_threads": True,
            "_request": fake_request,
        })
        adapter._record_thread("C_GOOD", "1500.000100", 1900.0)
        adapter._record_thread("C_GOOD", "1600.000100", 1950.0)
        adapter._record_thread("C_VANISHED", "1700.000100", 1960.0)

        items = adapter.poll(2000.0)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].source_id, "C_GOOD:1600.000100:2100.000100")
        self.assertIn("C_VANISHED", adapter._skipped_channels)
        self.assertNotIn("C_GOOD", adapter._skipped_channels)

    def test_fingerprint_isolates_not_found_channel_and_fails_on_all_bad(self):
        calls = []

        def fake_request(method, params):
            if method == "conversations.history":
                cid = params["channel"]
                calls.append(cid)
                if cid == "C_GONE":
                    return {"ok": False, "error": "channel_not_found"}
                return {"ok": True, "messages": [{"ts": "3000.000100"}]}
            return {"ok": True}

        adapter = SlackAdapter({
            "channels": ["C_GONE", "C_LIVE"],
            "_request": fake_request,
        })
        fp1 = adapter.fingerprint()
        self.assertTrue(fp1)
        self.assertEqual(calls, ["C_GONE", "C_LIVE"])

        # Second fingerprint does not retry C_GONE.
        calls.clear()
        fp2 = adapter.fingerprint()
        self.assertEqual(fp1, fp2)
        self.assertEqual(calls, ["C_LIVE"])

        # All channels failing still raises with channel ID.
        bad_only = SlackAdapter({
            "channels": ["C_GONE"],
            "_request": fake_request,
        })
        with self.assertRaises(SourceUnavailable) as ctx:
            bad_only.fingerprint()
        self.assertIn("C_GONE", str(ctx.exception))
        self.assertIn("channel_not_found", str(ctx.exception))

    def test_resolve_channel_names_skips_single_not_found_channel(self):
        def fake_request(method, params):
            if method == "conversations.info":
                if params["channel"] == "C_GONE":
                    return {"ok": False, "error": "channel_not_found"}
                return {"ok": True, "channel": {"name": "general"}}
            return {"ok": True}

        adapter = SlackAdapter({
            "channels": ["C_GONE", "C_GEN"],
            "_request": fake_request,
        })
        adapter._resolve_channel_names()
        self.assertEqual(adapter._channel_names["C_GONE"], "")
        self.assertEqual(adapter._channel_names["C_GEN"], "general")


if __name__ == "__main__":
    unittest.main()
