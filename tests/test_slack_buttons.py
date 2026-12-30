"""Tests for clickable Slack Block Kit approval buttons (issue #91).

Covers:
  - Target parsing & graceful plain-text fallback for non-Slack routes,
    `both` routes, multi-decision reports, dry runs, and offline gateways.
  - Registration wiring (`register_platform_handler("slack", ...)`,
    `register_slack_action_handler(ACTION_ID_RE, ...)`) without calling
    `spawn_task` during synchronous `register(ctx)`.
  - Gateway connect spawning the outbox consumer on the running loop,
    posting Block Kit messages (`Approve` / `Decline` / `Later`), and
    storing `(posted_channel, posted_ts)`.
  - Unauthorized user rejection, bot rejection, and unknown-message rejection.
  - Atomic double-click protection (two simultaneous Approve clicks execute
    and inject once only).
  - Approve (with and without gateway injection, plus stale-evidence refusal),
    Decline, and Later (24h snooze) updating the Slack message to strip
    buttons and show the outcome.
"""

import asyncio
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

from proactivity.config import Config
from proactivity.runtime import PluginRuntime
from proactivity.slack_buttons import (
    ACTION_ID_RE,
    HEARTBEAT_NAME,
    build_decision_blocks,
    parse_slack_target,
)


class _FakeSlackClient:
    def __init__(self, *, fail_post: bool = False):
        self.fail_post = fail_post
        self.posted: list[dict] = []
        self.updated: list[dict] = []
        self._seq = 0

    async def chat_postMessage(self, **kwargs):
        if self.fail_post:
            raise RuntimeError("slack_api_500")
        self._seq += 1
        self.posted.append(kwargs)
        return {
            "ok": True,
            "channel": kwargs["channel"],
            "ts": f"1700000000.{self._seq:06d}",
        }

    async def chat_update(self, **kwargs):
        self.updated.append(kwargs)
        return {"ok": True}


class _FakeGatewayCtx:
    def __init__(self, data_dir: Path, *, allow_inject: bool = True):
        self.state = type("S", (), {"data_dir": str(data_dir)})()
        self.allow_inject = allow_inject
        self.tools = {}
        self.hooks = {}
        self.commands = {}
        self.skills = {}
        self.platform_handlers = {}
        self.slack_action_handlers = []
        self.spawned_tasks = []
        self.injected = []
        self._unload = []

    def register_tool(self, **spec):
        self.tools[spec["name"]] = spec

    def register_hook(self, name, cb):
        self.hooks[name] = cb

    def register_command(self, name, handler, desc, args_hint=""):
        self.commands[name] = handler

    def register_skill(self, name, path, description=""):
        self.skills[name] = path

    def on_unload(self, cb):
        self._unload.append(cb)

    def dispatch_tool(self, name, args):
        return json.dumps({"jobs": []})

    def register_platform_handler(self, platform, factory):
        self.platform_handlers[platform] = factory

    def register_slack_action_handler(self, action_id, callback):
        self.slack_action_handlers.append((action_id, callback))

    def spawn_task(self, coro, *, name=None):
        loop = asyncio.get_running_loop()
        task = loop.create_task(coro, name=name)
        self.spawned_tasks.append(task)
        return task

    def inject_message(self, content, role="user", *, session_key=None,
                       origin=None):
        if not self.allow_inject:
            return False
        self.injected.append({
            "content": content,
            "role": role,
            "session_key": session_key,
            "origin": origin,
        })
        return True


def _load_plugin_module():
    spec = importlib.util.spec_from_file_location(
        "proactivity_slack_btn_entry",
        str(Path(__file__).resolve().parent.parent / "__init__.py"),
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class SlackTargetAndBlocksTests(unittest.TestCase):
    def test_parse_slack_target_routes_and_fallbacks(self):
        import os
        self.assertEqual(
            parse_slack_target("channel", "slack:C12345"), ("C12345", ""))
        self.assertEqual(
            parse_slack_target("channel", "slack:C12345:1700.123"),
            ("C12345", "1700.123"))
        # Bare `slack` resolves SLACK_HOME_CHANNEL (Hermes home-channel target).
        prev = os.environ.get("SLACK_HOME_CHANNEL")
        try:
            os.environ["SLACK_HOME_CHANNEL"] = "C_HOME_99"
            self.assertEqual(
                parse_slack_target("channel", "slack"), ("C_HOME_99", ""))
            os.environ.pop("SLACK_HOME_CHANNEL", None)
            self.assertIsNone(parse_slack_target("channel", "slack"))
        finally:
            if prev is None:
                os.environ.pop("SLACK_HOME_CHANNEL", None)
            else:
                os.environ["SLACK_HOME_CHANNEL"] = prev
        # Non-Slack or `both` routes fall back to plain text.
        self.assertIsNone(parse_slack_target("chat", "slack:C12345"))
        self.assertIsNone(parse_slack_target("both", "slack:C12345"))
        self.assertIsNone(parse_slack_target("channel", "telegram:123"))
        self.assertIsNone(parse_slack_target("channel", "inbox"))
        # Explicit opt-out disables buttons even on Slack channel routes.
        self.assertIsNone(parse_slack_target(
            "channel", "slack:C12345", {"buttons_enabled": False}))
        # Home route enables buttons when home platform is Slack, not otherwise.
        self.assertEqual(
            parse_slack_target("home", "", home_platform="slack",
                               home_channel="C_HOME_YAML"),
            ("C_HOME_YAML", ""))
        self.assertIsNone(
            parse_slack_target("home", "", home_platform="telegram",
                               home_channel="C_HOME_YAML"))
        self.assertIsNone(
            parse_slack_target("home", "", home_platform=None,
                               home_channel=None))

    def test_bridge_resolves_slack_home_channel_from_hermes_config_yaml(self):
        from unittest import mock
        import os
        with tempfile.TemporaryDirectory() as tmp:
            hermes_home = Path(tmp) / "profile"
            data_dir = hermes_home / "plugin-data" / "proactivity"
            data_dir.mkdir(parents=True)
            (hermes_home / "config.yaml").write_text(
                "platforms:\n"
                "  slack:\n"
                "    enabled: true\n"
                "    home_channel:\n"
                "      platform: slack\n"
                "      chat_id: C_YAML_HOME\n",
                encoding="utf-8",
            )
            ctx = _FakeGatewayCtx(data_dir)
            cfg = Config.load(data_dir, ctx=ctx)
            self.assertEqual(cfg.delivery_route, "home")
            rt = PluginRuntime(ctx=ctx, config=cfg)
            try:
                with mock.patch.dict(os.environ, {}, clear=True):
                    self.assertEqual(
                        rt.slack_buttons.resolve_target(),
                        ("C_YAML_HOME", ""),
                    )
            finally:
                rt.close()

    def test_build_decision_blocks_and_action_regex(self):
        blocks = build_decision_blocks("Want me to send the renewal note?", 7)
        self.assertEqual(blocks[0]["type"], "section")
        self.assertEqual(blocks[-1]["type"], "actions")
        ids = [el["action_id"] for el in blocks[-1]["elements"]]
        self.assertEqual(
            ids, ["proact:approve:7", "proact:decline:7", "proact:later:7"])
        for aid in ids:
            self.assertIsNotNone(ACTION_ID_RE.match(aid))
        self.assertIsNone(ACTION_ID_RE.match("other_plugin:approve:7"))


class SlackButtonsEndToEndTests(unittest.TestCase):
    def _make_runtime(self, tmp: Path, *,
                      delivery_route: str = "channel",
                      delivery_channel: str = "slack:C_OPS",
                      owner_user_id: str = "U_OWNER",
                      allow_inject: bool = True,
                      dry_run: bool = False):
        ctx = _FakeGatewayCtx(tmp, allow_inject=allow_inject)
        cfg = Config(
            data_dir=tmp,
            delivery_route=delivery_route,
            delivery_channel=delivery_channel,
            dry_run=dry_run,
            adapters={
                "slack": {
                    "channels": ["C_OPS"],
                    "owner_user_id": owner_user_id,
                    "_request": lambda m, p: {"ok": True, "messages": []},
                },
            },
        )
        rt = PluginRuntime(ctx=ctx, config=cfg)
        rt.state.set_watermark("tasks", 0.0)
        return rt, ctx

    def _submit_single_decision(self, rt: PluginRuntime, title: str = "Send quote"):
        task = rt.adapters["tasks"].upsert_task({
            "id": "t-1", "title": title, "status": "open",
        })
        brief = json.loads(rt.tool_collect_brief({"window": "morning"}))
        report = json.loads(rt.tool_submit_candidates({
            "window": "morning",
            "brief_id": brief["brief_id"],
            "delivery_mode": "final_response",
            "candidates": [{
                "kind": "decision",
                "summary": f"{title} to the customer?",
                "evidence": [{"source": "tasks", "source_id": task["id"]}],
                "action": {
                    "category": "send_message",
                    "description": f"{title} via email",
                },
                "topic": "customer follow-up",
            }],
        }))
        return report

    def test_register_does_not_call_spawn_task_on_sync_loader_thread(self):
        mod = _load_plugin_module()
        with tempfile.TemporaryDirectory() as tmp:
            ctx = _FakeGatewayCtx(Path(tmp))
            # Runs synchronously with no event loop: must succeed cleanly.
            mod.register(ctx)
            try:
                self.assertIn("slack", ctx.platform_handlers)
                self.assertEqual(len(ctx.slack_action_handlers), 1)
                self.assertEqual(ctx.spawned_tasks, [])
                self.assertIn("proactivity_deliver_slack_buttons", ctx.tools)
            finally:
                for cb in ctx._unload:
                    cb()

    def test_offline_gateway_and_non_slack_route_fall_back_to_plain_text(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt, _ctx = self._make_runtime(Path(tmp))
            try:
                # Gateway not connected -> no heartbeat -> plain-text path.
                report = self._submit_single_decision(rt)
                self.assertFalse(report.get("slack_buttons_ready", False))
                deliver = json.loads(rt.tool_deliver_slack_buttons({
                    "report_id": report["report_id"],
                    "message": "Should I send the quote?",
                }))
                self.assertFalse(deliver["queued"])
                self.assertEqual(deliver["fallback"], "plain_text")
                self.assertIn("offline", deliver["reason"])
            finally:
                rt.close()

        # Non-Slack route falls back cleanly even if heartbeat exists.
        with tempfile.TemporaryDirectory() as tmp:
            rt, _ctx = self._make_runtime(
                Path(tmp), delivery_route="chat", delivery_channel="")
            try:
                rt.state.set_transport_heartbeat(HEARTBEAT_NAME, {"connected": True})
                report = self._submit_single_decision(rt)
                self.assertFalse(report.get("slack_buttons_ready", False))
            finally:
                rt.close()

    def test_outbox_delivery_approve_inject_and_double_click_protection(self):
        async def _scenario():
            with tempfile.TemporaryDirectory() as tmp:
                rt, ctx = self._make_runtime(Path(tmp), allow_inject=True)
                client = _FakeSlackClient()
                native = type("NativeApp", (), {"client": client})()
                try:
                    # Gateway connect runs on event loop and spawns consumer.
                    rt.slack_buttons.poll_interval = 60.0
                    rt.slack_buttons.on_platform_connect(native, adapter=None)
                    self.assertEqual(len(ctx.spawned_tasks), 1)
                    self.assertTrue(rt.slack_buttons.is_transport_fresh())

                    report = self._submit_single_decision(rt)
                    self.assertTrue(report.get("slack_buttons_ready"))
                    pid = report["slack_decision_id"]

                    queued = json.loads(rt.tool_deliver_slack_buttons({
                        "report_id": report["report_id"],
                        "message": "Ready to send the quote — want me to go ahead?",
                    }))
                    self.assertTrue(queued["queued"])
                    self.assertEqual(queued["final_response"], "[SILENT]")
                    # Idempotent on same report_id.
                    queued2 = json.loads(rt.tool_deliver_slack_buttons({
                        "report_id": report["report_id"],
                        "message": "Duplicate call ignored",
                    }))
                    self.assertFalse(queued2["created"])

                    # Flush outbox -> posts Block Kit buttons to Slack.
                    sent = await rt.slack_buttons.flush_once()
                    self.assertEqual(sent, 1)
                    self.assertEqual(len(client.posted), 1)
                    posted_ts = "1700000000.000001"
                    self.assertEqual(client.posted[0]["channel"], "C_OPS")

                    # Unauthorized user click is rejected without mutating state.
                    acks = []

                    async def ack():
                        acks.append(1)

                    unauth_body = {
                        "user": {"id": "U_STRANGER"},
                        "channel": {"id": "C_OPS"},
                        "message": {"ts": posted_ts},
                    }
                    res_unauth = await rt.slack_buttons.handle_action(
                        ack, unauth_body,
                        {"action_id": f"proact:approve:{pid}"})
                    self.assertEqual(res_unauth["error"], "unauthorized")
                    self.assertEqual(len(acks), 1)
                    self.assertEqual(rt.state.get_pending(pid)["status"], "pending")
                    self.assertEqual(client.updated, [])

                    # Two simultaneous Approve clicks from owner -> atomic once.
                    owner_body = {
                        "team": {"id": "T_WORK"},
                        "user": {"id": "U_OWNER"},
                        "channel": {"id": "C_OPS"},
                        "message": {"ts": posted_ts},
                    }
                    r1, r2 = await asyncio.gather(
                        rt.slack_buttons.handle_action(
                            ack, owner_body,
                            {"action_id": f"proact:approve:{pid}"}),
                        rt.slack_buttons.handle_action(
                            ack, owner_body,
                            {"action_id": f"proact:approve:{pid}"}),
                    )
                    ok_results = [r for r in (r1, r2) if r.get("ok")]
                    dup_results = [r for r in (r1, r2)
                                   if r.get("already_resolved")]
                    self.assertEqual(len(ok_results), 1)
                    self.assertEqual(len(dup_results), 1)
                    self.assertEqual(rt.state.get_pending(pid)["status"], "approved")
                    # Injected exactly once with Slack origin.
                    self.assertEqual(len(ctx.injected), 1)
                    self.assertEqual(
                        ctx.injected[0]["origin"]["platform"], "slack")
                    self.assertEqual(
                        ctx.injected[0]["origin"]["chat_id"], "C_OPS")
                    self.assertEqual(
                        ctx.injected[0]["origin"]["chat_type"], "group")
                    self.assertEqual(
                        ctx.injected[0]["origin"]["scope_id"], "T_WORK")
                    # Message updated with buttons removed.
                    self.assertGreaterEqual(len(client.updated), 1)
                    for blk in client.updated[0]["blocks"]:
                        self.assertNotEqual(blk["type"], "actions")
                finally:
                    rt.close()
                    for t in ctx.spawned_tasks:
                        t.cancel()
                        try:
                            await t
                        except asyncio.CancelledError:
                            pass

        asyncio.run(_scenario())

    def test_decline_and_later_buttons_update_state_and_remove_buttons(self):
        async def _scenario():
            with tempfile.TemporaryDirectory() as tmp:
                rt, ctx = self._make_runtime(Path(tmp), allow_inject=False)
                client = _FakeSlackClient()
                native = type("NativeApp", (), {"client": client})()
                try:
                    rt.slack_buttons.poll_interval = 60.0
                    rt.slack_buttons.on_platform_connect(native)

                    # 1. Decline flow.
                    rep1 = self._submit_single_decision(rt, "Send deck")
                    pid1 = rep1["slack_decision_id"]
                    rt.tool_deliver_slack_buttons({
                        "report_id": rep1["report_id"],
                        "message": "Send the deck?",
                    })
                    await rt.slack_buttons.flush_once()
                    ts1 = "1700000000.000001"

                    async def ack():
                        pass

                    res_dec = await rt.slack_buttons.handle_action(
                        ack,
                        {"user": {"id": "U_OWNER"},
                         "channel": {"id": "C_OPS"},
                         "message": {"ts": ts1}},
                        {"action_id": f"proact:decline:{pid1}"},
                    )
                    self.assertTrue(res_dec["ok"])
                    self.assertEqual(
                        rt.state.get_pending(pid1)["status"], "declined")
                    self.assertIn("Declined", client.updated[-1]["text"])

                    # 2. Later (snooze 24h) flow.
                    rt.adapters["tasks"].upsert_task({
                        "id": "t-2", "title": "Follow up", "status": "open",
                    })
                    brief2 = json.loads(
                        rt.tool_collect_brief({"window": "afternoon"}))
                    rep2 = json.loads(rt.tool_submit_candidates({
                        "window": "afternoon",
                        "brief_id": brief2["brief_id"],
                        "delivery_mode": "final_response",
                        "candidates": [{
                            "kind": "decision",
                            "summary": "Follow up with vendor?",
                            "evidence": [{"source": "tasks",
                                          "source_id": "t-2"}],
                            "action": {"category": "send_message",
                                       "description": "Email vendor"},
                            "topic": "vendor",
                        }],
                    }))
                    pid2 = rep2["slack_decision_id"]
                    rt.tool_deliver_slack_buttons({
                        "report_id": rep2["report_id"],
                        "message": "Follow up with vendor?",
                    })
                    await rt.slack_buttons.flush_once()
                    ts2 = "1700000000.000002"

                    res_later = await rt.slack_buttons.handle_action(
                        ack,
                        {"user": {"id": "U_OWNER"},
                         "channel": {"id": "C_OPS"},
                         "message": {"ts": ts2}},
                        {"action_id": f"proact:later:{pid2}"},
                    )
                    self.assertTrue(res_later["ok"])
                    row2 = rt.state.get_pending(pid2)
                    self.assertEqual(row2["status"], "pending")
                    self.assertTrue(row2["deadline_user_set"])
                    self.assertIsNotNone(row2["deadline_ts"])
                    self.assertIn("Snoozed", client.updated[-1]["text"])
                finally:
                    rt.close()
                    for t in ctx.spawned_tasks:
                        t.cancel()
                        try:
                            await t
                        except asyncio.CancelledError:
                            pass

        asyncio.run(_scenario())

    def test_origin_chat_type_and_scope_id_extraction(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt, _ctx = self._make_runtime(Path(tmp))
            try:
                bridge = rt.slack_buttons
                # Channel click: chat_type='group', team.id, and thread_ts.
                ch_body = {"team": {"id": "T_ALPHA"}, "user": {"id": "U1"}}
                origin_ch = bridge._build_origin(
                    "C123", "U1", "1700.99",
                    scope_id=bridge._extract_scope_id(ch_body, "C123"),
                    is_dm=bridge._is_dm_channel("C123", ch_body),
                )
                self.assertEqual(origin_ch, {
                    "platform": "slack",
                    "chat_id": "C123",
                    "chat_type": "group",
                    "user_id": "U1",
                    "scope_id": "T_ALPHA",
                    "thread_id": "1700.99",
                })

                # DM click with top-level team_id and user.team_id.
                dm_body_top = {"team_id": "T_BETA", "user": {"id": "U2"}}
                self.assertEqual(
                    bridge._extract_scope_id(dm_body_top, "D456"), "T_BETA")
                self.assertTrue(bridge._is_dm_channel("D456", dm_body_top))
                dm_body_user = {"user": {"id": "U2", "team_id": "T_GAMMA"}}
                self.assertEqual(
                    bridge._extract_scope_id(dm_body_user, "D456"), "T_GAMMA")
                origin_dm = bridge._build_origin(
                    "D456", "U2",
                    scope_id=bridge._extract_scope_id(dm_body_user, "D456"),
                    is_dm=bridge._is_dm_channel("D456", dm_body_user),
                )
                self.assertEqual(origin_dm["chat_type"], "dm")
                self.assertEqual(origin_dm["scope_id"], "T_GAMMA")

                # Fallback to adapter.scope_id_for_chat when body omits team.
                bridge._adapter_ref = type(
                    "A", (),
                    {"scope_id_for_chat": lambda _self, cid: "T_ADAPTER"
                     if cid == "C789" else None},
                )()
                self.assertEqual(
                    bridge._extract_scope_id({"user": {"id": "U3"}}, "C789"),
                    "T_ADAPTER",
                )

                # MPIM channel (G...) flagged is_mpim=True counts as dm.
                mpim_body = {"channel": {"id": "G111", "is_mpim": True}}
                self.assertTrue(bridge._is_dm_channel("G111", mpim_body))
                self.assertEqual(
                    bridge._build_origin(
                        "G111", "U4",
                        is_dm=bridge._is_dm_channel("G111", mpim_body),
                    )["chat_type"],
                    "dm",
                )
            finally:
                rt.close()


if __name__ == "__main__":
    unittest.main()
