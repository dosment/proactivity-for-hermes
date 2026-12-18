import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from proactivity.config import (Config, cron_expression,
                                resolve_home_channel_chat_id,
                                resolve_home_channel_platform)
from proactivity.delivery import (DeliveryRouter, RecordingTransport,
                                  hermes_transport)
from proactivity.state import StateStore
from proactivity.triggers import (ManifestCronBackend, desired_jobs,
                                  register_triggers)


class DeliveryRouterTests(unittest.TestCase):
    def test_chat_route(self):
        transport = RecordingTransport()
        router = DeliveryRouter(transport, route="chat")
        self.assertTrue(router.deliver("hello"))
        self.assertEqual(transport.sent, [("hello", None)])

    def test_both_route_hits_chat_and_channel(self):
        transport = RecordingTransport()
        router = DeliveryRouter(transport, route="both", channel="telegram")
        self.assertTrue(router.deliver("hello"))
        self.assertEqual(transport.sent,
                         [("hello", None), ("hello", "telegram")])

    def test_retry_once_then_gives_up(self):
        calls = []

        def failing(text, channel=None):
            calls.append(text)
            raise RuntimeError("nope")

        router = DeliveryRouter(failing, route="chat")
        self.assertFalse(router.deliver("hello"))
        self.assertEqual(len(calls), 2)  # initial attempt plus one retry

    def test_retry_recovers(self):
        attempts = []

        def flaky(text, channel=None):
            attempts.append(text)
            if len(attempts) == 1:
                raise RuntimeError("once")

        router = DeliveryRouter(flaky, route="chat")
        self.assertTrue(router.deliver("hello"))
        self.assertEqual(len(attempts), 2)

    def test_dry_run_records_without_sending(self):
        transport = RecordingTransport()
        router = DeliveryRouter(transport, route="chat", dry_run=True)
        self.assertTrue(router.deliver("hello"))
        self.assertEqual(transport.sent, [])
        self.assertEqual(router.dry_run_log, [("hello", None)])


class HermesTransportTests(unittest.TestCase):
    def test_refused_post_raises_instead_of_silent_loss(self):
        # Hermes post_message never raises; a cron run gets ok=False
        # with no_conversation. That must surface as a failure.
        class Handle:
            ok = False
            error = "no_conversation"

        class Ctx:
            def post_message(self, text):
                return Handle()

        with self.assertRaises(RuntimeError):
            hermes_transport(Ctx())("hello")

    def test_channel_target_is_refused(self):
        class Ctx:
            def post_message(self, text):
                raise AssertionError("must not be called for a channel")

        with self.assertRaises(RuntimeError):
            hermes_transport(Ctx())("hello", channel="telegram")


class ConfigTests(unittest.TestCase):
    def test_cron_expression(self):
        self.assertEqual(cron_expression("07:30"), "30 7 * * *")
        self.assertEqual(cron_expression("19:00"), "0 19 * * *")

    def test_defaults(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config.load(Path(tmp))
            self.assertEqual(cfg.delivery_route, "home")
            self.assertEqual(cfg.idle_delay_minutes, 30)
            self.assertFalse(cfg.dry_run)
            self.assertEqual(set(cfg.look_times),
                             {"morning", "afternoon", "evening"})

    def test_json_overrides(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "config.json").write_text(json.dumps({
                "delivery_route": "both",
                "delivery_channel": "telegram",
                "dry_run": True,
                "look_times": {"morning": "06:30"},
            }))
            cfg = Config.load(Path(tmp))
            self.assertEqual(cfg.delivery_route, "both")
            self.assertEqual(cfg.delivery_channel, "telegram")
            self.assertTrue(cfg.dry_run)
            self.assertEqual(cfg.look_times["morning"], "06:30")
            self.assertEqual(cfg.look_times["evening"], "19:00")


class TriggerTests(unittest.TestCase):
    def test_desired_jobs(self):
        cfg = Config(data_dir=Path("/tmp/unused"))
        jobs = desired_jobs(cfg)
        names = [j["name"] for j in jobs]
        self.assertEqual(names, [
            "proactivity-look-morning",
            "proactivity-look-afternoon",
            "proactivity-look-evening",
            "proactivity-lookback-sweep",
        ])
        self.assertEqual(jobs[0]["schedule"], "0 7 * * *")
        self.assertEqual(jobs[-1]["schedule"], "*/15 * * * *")
        self.assertIn("final_response", jobs[0]["prompt"])
        self.assertIsNone(jobs[0]["deliver"])

    def test_channel_route_sets_cron_deliver_target(self):
        cfg = Config(data_dir=Path("/tmp/unused"),
                     delivery_route="channel",
                     delivery_channel="telegram")
        jobs = desired_jobs(cfg)
        scheduled = [j for j in jobs if j["window"] != "lookback"]
        lookback = [j for j in jobs if j["window"] == "lookback"][0]
        self.assertTrue(all(j["deliver"] == "telegram" for j in scheduled))
        self.assertEqual(lookback["deliver"], "local")

    def test_manifest_backend_writes_jobs(self):
        with tempfile.TemporaryDirectory() as tmp:
            backend = ManifestCronBackend(Path(tmp))
            lines = backend.register([{"name": "x", "schedule": "0 7 * * *",
                                       "prompt": "p", "window": "morning"}])
            written = json.loads(
                (Path(tmp) / "cron-jobs.json").read_text())
            self.assertEqual(written[0]["name"], "x")
            self.assertIn("manifest", lines[0])

    def test_home_route_auto_detects_from_hermes_config_yaml_and_reconciles_origin(self):
        with tempfile.TemporaryDirectory() as tmp:
            hermes_home = Path(tmp) / "hermes-profile"
            data_dir = hermes_home / "plugin-data" / "proactivity"
            data_dir.mkdir(parents=True)
            (hermes_home / "config.yaml").write_text(
                "platforms:\n"
                "  slack:\n"
                "    enabled: true\n"
                "    home_channel:\n"
                "      platform: slack\n"
                "      chat_id: C0HOME123\n"
                "      name: Home\n",
                encoding="utf-8",
            )
            cfg = Config.load(data_dir)
            self.assertEqual(cfg.delivery_route, "home")
            with mock.patch.dict(os.environ, {}, clear=True):
                plat, cid = resolve_home_channel_platform(cfg)
                self.assertEqual((plat, cid), ("slack", "C0HOME123"))
                self.assertEqual(
                    resolve_home_channel_chat_id("slack", cfg), "C0HOME123")

                # Existing job pinned to "origin" is reconciled to "slack".
                calls = []

                class FakeCtx:
                    state = type("S", (), {"data_dir": str(data_dir)})()

                    def dispatch_tool(self, name, args):
                        calls.append(dict(args))
                        if args.get("action") == "list":
                            return json.dumps({
                                "jobs": [{
                                    "id": "job-1",
                                    "name": "proactivity-look-morning",
                                    "schedule": "0 7 * * *",
                                    "prompt": desired_jobs(cfg)[0]["prompt"],
                                    "deliver": "origin",
                                }]
                            })
                        return json.dumps({"success": True})

                st = StateStore(cfg.state_db_path)
                try:
                    _backend, _lines = register_triggers(FakeCtx(), cfg, st)
                finally:
                    st.close()

                updates = [c for c in calls if c.get("action") == "update"]
                creates = [c for c in calls if c.get("action") == "create"]
                self.assertEqual(len(updates), 1)
                self.assertEqual(updates[0]["name"], "proactivity-look-morning")
                self.assertEqual(updates[0]["deliver"], "slack")
                scheduled_creates = [
                    c for c in creates
                    if c["name"] != "proactivity-lookback-sweep"
                ]
                self.assertTrue(scheduled_creates)
                self.assertTrue(
                    all(c["deliver"] == "slack" for c in scheduled_creates))

    def test_home_route_env_priority_override_and_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config.load(Path(tmp))
            # Priority matches Hermes: telegram precedes slack.
            plat, cid = resolve_home_channel_platform(
                cfg, env={"SLACK_HOME_CHANNEL": "C_SLACK",
                          "TELEGRAM_HOME_CHANNEL": "12345"})
            self.assertEqual((plat, cid), ("telegram", "12345"))

            # Explicit delivery_channel overrides auto-detection on home route.
            cfg_override = Config(
                data_dir=Path(tmp),
                delivery_route="home",
                delivery_channel="slack",
            )
            jobs = desired_jobs(cfg_override, home_target="telegram")
            scheduled = [j for j in jobs if j["window"] != "lookback"]
            self.assertTrue(all(j["deliver"] == "slack" for j in scheduled))

            # No home channel configured -> falls back cleanly to None.
            with mock.patch.dict(os.environ, {}, clear=True):
                self.assertEqual(
                    resolve_home_channel_platform(cfg), (None, None))
                fallback_jobs = desired_jobs(cfg, home_target=None)
                self.assertIsNone(fallback_jobs[0]["deliver"])

            # Explicit "chat" route keeps deliver=None even if home exists.
            cfg_chat = Config(data_dir=Path(tmp), delivery_route="chat")
            chat_jobs = desired_jobs(cfg_chat, home_target="slack")
            self.assertIsNone(chat_jobs[0]["deliver"])


if __name__ == "__main__":
    unittest.main()
