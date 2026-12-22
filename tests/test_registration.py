"""Smoke test: register(ctx) against a fake Hermes context.

Verifies the plugin binds its tools, hooks, command, and skill, and
that cron registration goes through the dispatch backend when the
cronjob tool answers.
"""

import importlib.util
import json
import os
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


class FakeState:
    """Stands in for ctx.state: Hermes exposes the profile-scoped
    plugin data directory here (issue #24)."""

    def __init__(self, data_dir):
        self.data_dir = data_dir


class FakeCtx:
    def __init__(self, data_dir=None):
        self.tools = {}
        self.hooks = {}
        self.commands = {}
        self.command_kwargs = {}
        self.skills = {}
        self.skill_kwargs = {}
        self.messages = []
        self.cron_calls = []
        self.unload_callbacks = []
        self.state = FakeState(data_dir) if data_dir else None

    def register_tool(self, name, toolset, schema, handler):
        self.tools[name] = handler

    def register_hook(self, name, callback):
        self.hooks[name] = callback

    def register_command(self, name, handler, description="", **kwargs):
        self.commands[name] = handler
        self.command_kwargs[name] = kwargs

    def register_skill(self, name, path, **kwargs):
        self.skills[name] = path
        self.skill_kwargs[name] = kwargs

    def on_unload(self, callback):
        self.unload_callbacks.append(callback)

    def post_message(self, text, channel=None):
        self.messages.append((text, channel))

    def dispatch_tool(self, name, args):
        self.cron_calls.append((name, args))
        if args.get("action") == "list":
            return json.dumps({"jobs": []})
        return json.dumps({"ok": True})


class RegistrationTests(unittest.TestCase):
    def test_register_binds_everything(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.environ["PROACTIVITY_DATA_DIR"] = tmp
            try:
                spec = importlib.util.spec_from_file_location(
                    "hermes_proactivity_plugin", REPO_ROOT / "__init__.py")
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)
                ctx = FakeCtx()
                module.register(ctx)
            finally:
                del os.environ["PROACTIVITY_DATA_DIR"]

            self.assertEqual(set(ctx.tools), {
                "proactivity_status",
                "proactivity_collect_brief",
                "proactivity_submit_candidates",
                "proactivity_finalize_report",
                "proactivity_deliver_active_chat",
                "proactivity_deliver_slack_buttons",
                "proactivity_list_pending",
                "proactivity_resolve_pending",
                "proactivity_update_preferences",
                "proactivity_activity_log",
                "proactivity_feedback",
                "proactivity_undo_tune",
                "proactivity_lookback_due",
                "proactivity_urgent_fingerprint",
                "proactivity_upsert_task",
            })
            self.assertEqual(set(ctx.hooks),
                             {"on_session_start", "on_session_end"})
            # plugin.yaml provides_tools must match every registered tool so
            # `hermes plugins validate` stays green when tools are added.
            manifest_tools = set()
            in_tools = False
            for raw_line in (REPO_ROOT / "plugin.yaml").read_text(
                    encoding="utf-8").splitlines():
                stripped = raw_line.strip()
                if stripped == "provides_tools:":
                    in_tools = True
                    continue
                if in_tools:
                    if raw_line.startswith("  - "):
                        manifest_tools.add(raw_line[4:].strip())
                    elif stripped and not stripped.startswith("#"):
                        in_tools = False
            self.assertEqual(manifest_tools, set(ctx.tools))
            self.assertIn("proactivity", ctx.commands)
            # Issue #24: the slash command carries an args_hint so
            # platforms like Discord register it with arguments.
            self.assertIn("args_hint", ctx.command_kwargs["proactivity"])
            self.assertIn("proactivity", ctx.skills)
            # Issue #21: the skill registers with a description.
            self.assertTrue(
                ctx.skill_kwargs["proactivity"].get("description"))
            # Issue #24: unload cleanup is registered.
            self.assertEqual(len(ctx.unload_callbacks), 1)
            creates = [c for c in ctx.cron_calls
                       if c[1].get("action") == "create"]
            self.assertEqual(len(creates), 4)

            status = json.loads(ctx.tools["proactivity_status"]({}))
            self.assertEqual(status["adapters"], ["tasks"])
            self.assertEqual(status["pending_actions"], 0)

            # Session end hook queues a look-back without raising.
            ctx.hooks["on_session_end"](session_id="s-9", platform="cli")

            # Invoke registered unload callbacks so the SQLite connection
            # closes cleanly without leaking a ResourceWarning.
            for cb in ctx.unload_callbacks:
                cb()


if __name__ == "__main__":
    unittest.main()
