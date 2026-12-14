"""Issue #59: weekday-only looks and the longest scheduled gap."""

import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from proactivity.adapters.base import Item
from proactivity.config import (Config, cron_days, cron_expression,
                                longest_gap, parse_days)
from proactivity.gates import Candidate
from proactivity.triggers import desired_jobs
from tests.fakes import EngineFixture, make_item

CHI = ZoneInfo("America/Chicago")
WEEKDAYS = [1, 2, 3, 4, 5]


def write_config(base: Path, raw: dict) -> Config:
    (base / "config.json").write_text(json.dumps(raw), encoding="utf-8")
    return Config.load(data_dir=base)


class ConfigTests(unittest.TestCase):
    def test_parse_days_forms(self):
        self.assertEqual(parse_days("weekdays"), WEEKDAYS)
        self.assertEqual(parse_days("weekends"), [0, 6])
        self.assertEqual(parse_days(["Mon", "wednesday", "fri"]), [1, 3, 5])
        self.assertEqual(parse_days("mon, tue"), [1, 2])
        with self.assertRaises(ValueError):
            parse_days(["funday"])
        with self.assertRaises(ValueError):
            parse_days(["monolith"])
        with self.assertRaises(ValueError):
            parse_days([True])
        self.assertEqual(parse_days(["Tues", "THURSDAY", 0]), [0, 2, 4])

    def test_cron_fields_are_numeric_and_canonical(self):
        self.assertEqual(cron_days(WEEKDAYS), "1-5")
        self.assertEqual(cron_days([0, 6]), "0,6")
        self.assertEqual(cron_days([1, 3, 5]), "1,3,5")
        self.assertEqual(cron_days(None), "*")
        self.assertEqual(cron_days(list(range(7))), "*")
        self.assertEqual(cron_expression("09:00", WEEKDAYS), "0 9 * * 1-5")
        self.assertEqual(cron_expression("16:30"), "30 16 * * *")

    def test_look_times_accept_both_forms(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = write_config(Path(tmp), {"look_times": {
                "morning": {"time": "09:00", "days": "weekdays"},
                "afternoon": "12:00",
                "evening": {"time": "16:00", "days": ["mon", "xyz"]},
            }})
            self.assertEqual(cfg.look_times["morning"], "09:00")
            self.assertEqual(cfg.look_days["morning"], WEEKDAYS)
            self.assertNotIn("afternoon", cfg.look_days)
            self.assertNotIn("evening", cfg.look_days)
            self.assertIn("look_times.evening.days", cfg.config_error)

    def test_jobs_carry_day_fields_and_urgent_follows(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = write_config(Path(tmp), {
                "timezone": "America/Chicago",
                "urgent": {"enabled": True},
                "look_times": {w: {"time": t, "days": "weekdays"}
                               for w, t in (("morning", "09:00"),
                                            ("afternoon", "12:00"),
                                            ("evening", "16:00"))}})
            jobs = {j["name"]: j for j in desired_jobs(cfg)}
            self.assertEqual(jobs["proactivity-look-morning"]["schedule"],
                             "0 9 * * 1-5")
            self.assertEqual(jobs["proactivity-urgent-sweep"]["schedule"],
                             "*/15 * * * 1-5")
            self.assertEqual(jobs["proactivity-lookback-sweep"]["schedule"],
                             "*/15 * * * *")
            cfg.urgent["days"] = list(range(7))
            jobs = {j["name"]: j for j in desired_jobs(cfg)}
            self.assertEqual(jobs["proactivity-urgent-sweep"]["schedule"],
                             "*/15 * * * *")


class LongestGapTests(unittest.TestCase):
    def test_weekday_only_gap_is_friday_to_monday(self):
        gap = longest_gap(
            {"morning": "09:00", "afternoon": "12:00", "evening": "16:00"},
            {w: WEEKDAYS for w in ("morning", "afternoon", "evening")})
        self.assertEqual(gap, {"from": "Fri 16:00", "to": "Mon 09:00",
                               "hours": 65.0})

    def test_daily_and_single_slot(self):
        gap = longest_gap({"morning": "09:00", "evening": "16:00"}, {})
        self.assertEqual(gap["hours"], 17.0)
        gap = longest_gap({"morning": "09:00"}, {"morning": [1]})
        self.assertEqual(gap["hours"], 168.0)
        self.assertIsNone(longest_gap({}, {}))

    def test_status_prints_the_gap(self):
        from proactivity.runtime import PluginRuntime
        with tempfile.TemporaryDirectory() as tmp:
            cfg = write_config(Path(tmp), {"look_times": {
                w: {"time": t, "days": "weekdays"}
                for w, t in (("morning", "09:00"), ("afternoon", "12:00"),
                             ("evening", "16:00"))}})
            rt = PluginRuntime(ctx=None, config=cfg)
            try:
                st = json.loads(rt.tool_status({}))["schedule"]
                self.assertEqual(st["longest_gap"],
                                 "Fri 16:00 to Mon 09:00 (65h)")
                self.assertEqual(st["looks"]["morning"]["days"],
                                 ["mon", "tue", "wed", "thu", "fri"])
            finally:
                rt.close()


def judge(brief):
    return [Candidate(kind="information", summary=f"Item {i['source_id']}",
                      evidence=[Item.from_dict(i)])
            for i in brief["items"]]


class WeekendSkipTests(unittest.TestCase):
    """A Fri-to-Mon span in America/Chicago."""

    def setUp(self):
        self.fx = EngineFixture()
        self.clock = [datetime(2026, 12, 18, 16, 0, tzinfo=CHI)]  # Fri
        self.fx.engine._now_fn = lambda: self.clock[0]
        self.fx.engine._tz = "America/Chicago"
        self.fx.engine.day_rules = {w: WEEKDAYS for w in
                                    ("morning", "afternoon", "evening")}
        self.fx.state.set_watermark("fake", 1000.0)
        self.adapter = self.fx.adapters["fake"]

    def tearDown(self):
        self.fx.cleanup()

    def test_weekend_looks_do_nothing_monday_briefs_once(self):
        self.adapter.set_item(make_item("fri", ts=2000.0))
        report = self.fx.engine.run_look("evening", judge=judge)
        self.assertEqual(report.delivered, ["Item fri"])
        mark = self.fx.state.get_watermark("fake")
        # Saturday and Sunday: items arrive, looks skip, nothing moves.
        self.adapter.set_item(make_item("sat", ts=3000.0))
        self.adapter.set_item(make_item("sun", ts=4000.0))
        for day in (19, 20):
            for hour, window in ((9, "morning"), (12, "afternoon"),
                                 (16, "evening")):
                self.clock[0] = datetime(2026, 12, day, hour, tzinfo=CHI)
                report = self.fx.engine.run_look(window, judge=judge)
                self.assertTrue(report.deferred_day_rule)
                brief = self.fx.engine.collect_brief(window)
                self.assertTrue(brief.get("day_rule"))
        self.assertEqual(self.fx.state.get_watermark("fake"), mark)
        self.assertEqual(len(self.fx.transport.sent), 1)
        # Monday morning briefs the weekend's items, once.
        self.clock[0] = datetime(2026, 12, 21, 9, tzinfo=CHI)
        report = self.fx.engine.run_look("morning", judge=judge)
        self.assertEqual(sorted(report.delivered), ["Item sat", "Item sun"])
        report = self.fx.engine.run_look("afternoon", judge=judge)
        self.assertEqual(report.delivered, [])

    def test_saturday_late_utc_is_still_friday_in_chicago(self):
        # 03:00 UTC Saturday is 21:00 Friday in Chicago: allowed.
        self.clock[0] = datetime(2026, 12, 19, 3, 0, tzinfo=ZoneInfo("UTC")
                                 ).astimezone(CHI)
        self.assertFalse(self.fx.engine._day_excluded("evening"))

    def test_predicate_is_pure_and_dry_run_logs_nothing(self):
        self.clock[0] = datetime(2026, 12, 19, 9, tzinfo=CHI)  # Sat
        self.assertTrue(self.fx.engine._day_excluded("morning"))
        self.assertEqual(self.fx.state.run_log(), [])
        self.fx.router.dry_run = True
        report = self.fx.engine.run_look("morning", judge=judge)
        self.assertTrue(report.deferred_day_rule)
        self.assertEqual(self.fx.state.run_log(), [])
        self.fx.router.dry_run = False
        self.fx.engine.run_look("morning", judge=judge)
        self.assertEqual([r["event"] for r in self.fx.state.run_log()],
                         ["look_skipped_day_rule"])

    def test_lookback_ignores_day_rules(self):
        self.clock[0] = datetime(2026, 12, 19, 9, tzinfo=CHI)
        self.assertFalse(self.fx.engine._day_excluded("lookback"))


if __name__ == "__main__":
    unittest.main()
