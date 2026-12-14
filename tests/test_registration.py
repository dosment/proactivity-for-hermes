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


class FakeCtx:
    def __init__(self):
        self.tools = {}
        self.hooks = {}
        self.commands = {}
        self.skills = {}
        self.messages = []
        self.cron_calls = []

    def register_tool(self, name, toolset, schema, handler):
        self.tools[name] = handler

    def register_hook(self, name, callback):
        self.hooks[name] = callback

    def register_command(self, name, handler, description=""):
        self.commands[name] = handler

    def register_skill(self, name, path):
        self.skills[name] = path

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
                "proactivity_list_pending",
                "proactivity_resolve_pending",
                "proactivity_update_preferences",
            })
            self.assertEqual(set(ctx.hooks),
                             {"on_session_start", "on_session_end"})
            self.assertIn("proactivity", ctx.commands)
            self.assertIn("proactivity", ctx.skills)
            creates = [c for c in ctx.cron_calls
                       if c[1].get("action") == "create"]
            self.assertEqual(len(creates), 4)

            status = json.loads(ctx.tools["proactivity_status"]({}))
            self.assertEqual(status["adapters"], ["tasks"])
            self.assertEqual(status["pending_actions"], 0)

            # Session end hook queues a look-back without raising.
            ctx.hooks["on_session_end"](session_id="s-9", platform="cli")


if __name__ == "__main__":
    unittest.main()
