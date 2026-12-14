"""Issue #57: one event seen in two sources is delivered once."""

import json
import tempfile
import time
import unittest
from pathlib import Path

from proactivity import dedupe
from proactivity.adapters.base import Item
from proactivity.gates import Candidate
from tests.fakes import EngineFixture, FakeAdapter

NOW = time.time()


def hub_task(title="Send Wingman access form to Riverside Ford",
             sid="h1", ts=None):
    return Item(source="hubspot", source_id=sid, timestamp=ts or NOW - 600,
                kind="task", payload={"title": title, "status": "open"})


def slack_msg(text="Has anyone sent the Wingman access form to Riverside "
                   "Ford yet?", sid="C1:1.0", ts=None):
    return Item(source="slack", source_id=sid, timestamp=ts or NOW - 300,
                kind="message", payload={"text": text, "user_name": "Mohi"})


class HintTests(unittest.TestCase):
    def test_title_inside_message_text_is_hinted(self):
        items = [hub_task().to_dict(), slack_msg().to_dict()]
        dedupe.duplicate_hints(items)
        self.assertEqual(items[0]["possible_duplicate_of"],
                         ["slack:C1:1.0"])
        self.assertEqual(items[1]["possible_duplicate_of"], ["hubspot:h1"])

    def test_generic_or_unrelated_titles_are_not_hinted(self):
        items = [hub_task("Follow up call").to_dict(),
                 slack_msg("can we follow up on the call later").to_dict(),
                 hub_task("Renew Riverside Ford contract", sid="h2")
                 .to_dict(),
                 slack_msg("Riverside Toyota contract is renewed",
                           sid="C1:2.0").to_dict()]
        dedupe.duplicate_hints(items)
        for item in items:
            self.assertNotIn("possible_duplicate_of", item)

    def test_far_apart_items_are_not_hinted(self):
        items = [hub_task(ts=NOW - 5 * 86400).to_dict(),
                 slack_msg().to_dict()]
        dedupe.duplicate_hints(items)
        self.assertNotIn("possible_duplicate_of", items[0])

    def test_already_delivered_hint(self):
        items = [slack_msg().to_dict()]
        dedupe.duplicate_hints(items, delivered=[{
            "id": 7, "refs": [{"source": "hubspot", "source_id": "h1"}],
            "summary": "HubSpot task due today: send Wingman access form "
                       "to Riverside Ford"}])
        # Title-less Slack text echoing a HubSpot delivery is hinted.
        self.assertEqual(items[0]["possibly_already_delivered_as"], 7)
        # ...but not against a delivery from the same source, and not
        # when the overlap is thin.
        items = [slack_msg().to_dict()]
        dedupe.duplicate_hints(items, delivered=[{
            "id": 8, "refs": [{"source": "slack", "source_id": "C1:0.5"}],
            "summary": "Wingman access form for Riverside Ford"}])
        self.assertNotIn("possibly_already_delivered_as", items[0])
        items = [slack_msg("Riverside Ford lunch is at noon").to_dict()]
        dedupe.duplicate_hints(items, delivered=[{
            "id": 9, "refs": [{"source": "hubspot", "source_id": "h1"}],
            "summary": "Send Wingman access form to Riverside Ford"}])
        self.assertNotIn("possibly_already_delivered_as", items[0])
        items = [hub_task(sid="h9").to_dict()]
        dedupe.duplicate_hints(items, delivered=[{
            "id": 7, "refs": [{"source": "slack", "source_id": "C1:1.0"}],
            "summary": "Mohi asked whether the Wingman access form went to "
                       "Riverside Ford"}])
        self.assertEqual(items[0]["possibly_already_delivered_as"], 7)


def twin_judge(summaries=("Wingman access form for Riverside Ford is due",
                          "Wingman access form for Riverside Ford is due"),
               kinds=("information", "information")):
    def judge(brief):
        by_src = {i["source"]: Item.from_dict(i) for i in brief["items"]}
        if len(by_src) < 2:
            return []
        return [
            Candidate(kind=kinds[0], summary=summaries[0],
                      evidence=[by_src["hubspot"]]),
            Candidate(kind=kinds[1], summary=summaries[1],
                      evidence=[by_src["slack"]]),
        ]
    return judge


class MergeTests(unittest.TestCase):
    def setUp(self):
        self.fx = EngineFixture(adapters={
            "hubspot": FakeAdapter("hubspot", [hub_task()]),
            "slack": FakeAdapter("slack", [slack_msg()]),
        })
        for name in self.fx.adapters:
            self.fx.state.set_watermark(name, 1000.0)

    def tearDown(self):
        self.fx.cleanup()

    def test_brief_carries_hints(self):
        brief = self.fx.engine.collect_brief("morning")
        hinted = {i["source"]: i.get("possible_duplicate_of")
                  for i in brief["items"]}
        self.assertEqual(hinted["hubspot"], ["slack:C1:1.0"])

    def test_same_event_delivered_once_citing_both_sources(self):
        report = self.fx.engine.run_look("morning", judge=twin_judge())
        self.assertEqual(len(report.delivered), 1)
        self.assertEqual(len(report.merged), 1)
        self.assertEqual(report.merged[0]["sources"], ["hubspot", "slack"])
        row = self.fx.state.delivered()[-1]
        refs = {f"{r['source']}:{r['source_id']}"
                for r in json.loads(row["refs"])}
        self.assertEqual(refs, {"hubspot:h1", "slack:C1:1.0"})
        events = [r["event"] for r in self.fx.state.run_log()]
        self.assertIn("candidates_merged", events)

    def test_actionable_candidate_wins(self):
        judge = twin_judge(
            summaries=("Wingman access form for Riverside Ford is due",
                       "Wingman access form for Riverside Ford is due today"),
            kinds=("information", "decision"))
        report = self.fx.engine.run_look("morning", judge=judge)
        self.assertEqual(len(report.merged), 1)
        self.assertEqual(report.merged[0]["kept"],
                         "Wingman access form for Riverside Ford is due today")
        self.assertEqual(len(self.fx.transport.sent[-1][0].splitlines()), 2)

    def test_different_summaries_are_not_merged(self):
        judge = twin_judge(summaries=(
            "Wingman access form for Riverside Ford is due",
            "Mohi is out sick tomorrow, reschedule the dealer demo"))
        report = self.fx.engine.run_look("morning", judge=judge)
        self.assertEqual(len(report.delivered), 2)
        self.assertEqual(report.merged, [])

    def test_distinct_actions_are_not_merged(self):
        def judge(brief):
            by_src = {i["source"]: Item.from_dict(i) for i in brief["items"]}
            s = "Wingman access form for Riverside Ford is due"
            return [
                Candidate(kind="decision", summary=s,
                          evidence=[by_src["hubspot"]],
                          action={"category": "update_task",
                                  "description": "mark done"}),
                Candidate(kind="decision", summary=s,
                          evidence=[by_src["slack"]],
                          action={"category": "draft_reply",
                                  "description": "reply in thread"}),
            ]
        report = self.fx.engine.run_look("morning", judge=judge)
        self.assertEqual(report.merged, [])

    def test_dry_run_logs_no_merge(self):
        self.fx.router.dry_run = True
        report = self.fx.engine.run_look("morning", judge=twin_judge())
        self.assertEqual(len(report.merged), 1)
        events = [r["event"] for r in self.fx.state.run_log()]
        self.assertNotIn("candidates_merged", events)

    def test_similarity_uses_stems(self):
        self.assertEqual(dedupe.summary_similarity(
            "Ticket updates for Riverside", "Ticket updated for Riverside"),
            1.0)

    def test_merge_visible_in_activity_log(self):
        from proactivity.config import Config
        from proactivity.runtime import PluginRuntime
        self.fx.engine.run_look("morning", judge=twin_judge())
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                rt.state.close()
                rt.state = self.fx.state
                text = json.loads(rt.tool_activity_log(
                    {"period": "today"}))["summary_text"]
                self.assertIn("merged duplicates", text)
                self.assertIn("hubspot + slack", text)
            finally:
                rt.adapters.clear()


if __name__ == "__main__":
    unittest.main()
