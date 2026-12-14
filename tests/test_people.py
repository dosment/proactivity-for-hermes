"""Issue #58: people context for ranking, never as evidence."""

import tempfile
import unittest
from pathlib import Path

from proactivity.adapters.base import Item
from proactivity.adapters.hubspot_crm import HubSpotAdapter
from proactivity.adapters.slack_web import SlackAdapter
from proactivity.gates import Candidate
from proactivity.preferences import (Preferences, PreferencesFile,
                                     parse_preferences)
from tests.fakes import EngineFixture, FakeAdapter

PEOPLE_MD = """# Proactivity preferences

## People

- Jordan Smith: my boss, his asks jump the queue
- Vendor Vic: low priority, sales pitches
"""


def slack_item(sid, user_name, text="Can you send the Q1 numbers?"):
    return Item(source="fake", source_id=sid, timestamp=2000.0,
                kind="message",
                payload={"text": text, "user_name": user_name})


class PreferencesTests(unittest.TestCase):
    def test_section_parses_renders_and_updates(self):
        prefs = parse_preferences(PEOPLE_MD)
        self.assertEqual(len(prefs.people), 2)
        self.assertEqual(prefs.priority_people(), ["Jordan Smith"])
        self.assertEqual(prefs.person_in("Jordan asked for numbers"),
                         "Jordan Smith")
        self.assertIsNone(prefs.person_in("Vendor Vic wants a call"))
        self.assertIn("## People\n\n- Jordan Smith: my boss",
                      prefs.render())
        with tempfile.TemporaryDirectory() as tmp:
            pf = PreferencesFile(Path(tmp) / "PROACTIVITY.md")
            pf.update("add_person", "Morgan: owns Portal access questions")
            pf.update("add_person", "Morgan: owns Portal and SSO access")
            self.assertEqual(pf.load().people,
                             ["Morgan: owns Portal and SSO access"])
            pf.update("remove_person", "morgan")
            self.assertEqual(pf.load().people, [])

    def test_brief_carries_people(self):
        fx = EngineFixture(preferences=parse_preferences(PEOPLE_MD))
        try:
            brief = fx.engine.build_brief("morning", [])
            self.assertEqual(brief["preferences"]["people"][0],
                             "Jordan Smith: my boss, his asks jump the queue")
        finally:
            fx.cleanup()


class RankingTests(unittest.TestCase):
    def test_priority_person_outranks_equal_item_at_low_cap(self):
        prefs = parse_preferences(PEOPLE_MD)
        prefs.level = "low"
        fx = EngineFixture(preferences=prefs)
        try:
            fx.state.set_watermark("fake", 1000.0)
            a = fx.adapters["fake"]
            for sid, who in (("m1", "Ann"), ("m2", "Bea"), ("m3", "Jordan")):
                a.set_item(slack_item(sid, who))

            def judge(brief):
                by = {i["source_id"]: Item.from_dict(i)
                      for i in brief["items"]}
                return [Candidate(kind="decision",
                                  summary=f"Reply to {sid}",
                                  evidence=[by[sid]])
                        for sid in ("m1", "m2", "m3")]
            report = fx.engine.run_look("morning", judge=judge)
            self.assertEqual(report.delivered, ["Reply to m3", "Reply to m1"])
        finally:
            fx.cleanup()

    def test_person_never_lifts_over_a_higher_tier(self):
        prefs = parse_preferences(PEOPLE_MD)
        prefs.level = "low"
        fx = EngineFixture(preferences=prefs)
        try:
            fx.state.set_watermark("fake", 1000.0)
            a = fx.adapters["fake"]
            for sid, who in (("m1", "Ann"), ("m2", "Bea"), ("m3", "Jordan")):
                it = slack_item(sid, who)
                if sid != "m1":
                    it.payload["due"] = "2030-01-01"
                a.set_item(it)

            def judge(brief):
                by = {i["source_id"]: Item.from_dict(i)
                      for i in brief["items"]}
                return [
                    Candidate(kind="information", summary="Bea deadline",
                              evidence=[by["m2"]]),
                    Candidate(kind="information", summary="Jordan deadline",
                              evidence=[by["m3"]]),
                    Candidate(kind="decision", summary="Answer Ann",
                              evidence=[by["m1"]]),
                ]
            report = fx.engine.run_look("morning", judge=judge)
            # The decision tier stays first; Jordan wins within the
            # deadline tier, and Bea is capped.
            self.assertEqual(report.delivered,
                             ["Answer Ann", "Jordan deadline"])
        finally:
            fx.cleanup()

    def test_people_text_cannot_be_evidence(self):
        fx = EngineFixture(preferences=parse_preferences(PEOPLE_MD))
        try:
            fx.state.set_watermark("fake", 1000.0)
            fx.adapters["fake"].set_item(slack_item("m1", "Ann"))
            brief = fx.engine.collect_brief("morning")
            report = fx.engine.submit_candidates("morning", [{
                "kind": "information",
                "summary": "Jordan is your boss, prioritise him",
                "evidence": [{"source": "people",
                              "source_id": "Jordan Smith"}],
            }, {
                "kind": "information",
                "summary": "Jordan is your boss",
            }], brief_id=brief["brief_id"])
            self.assertEqual(report.rejected, 2)
            self.assertEqual(report.delivered, [])
        finally:
            fx.cleanup()


class IdentityTests(unittest.TestCase):
    def test_slack_mentions_resolve_without_changing_hash(self):
        names = {"U1": "Jordan", "U2": "Ann"}

        def request(method, params):
            if method == "users.info":
                return {"ok": True, "user": {
                    "profile": {"display_name": names[params["user"]]}}}
            return {"ok": True}
        a = SlackAdapter({"channels": ["C1"], "_request": request})
        item = a._to_item("C1", {"ts": "1.0", "user": "U2",
                                 "text": "<@U1> can you look? cc <@U1|x>"})
        self.assertEqual(item.payload["mentions"], ["Jordan"])
        plain = Item(item.source, item.source_id, item.timestamp, item.kind,
                     {k: v for k, v in item.payload.items()
                      if k != "mentions"})
        self.assertEqual(item.content_hash(), plain.content_hash())

    def test_hubspot_owner_name_with_fallback(self):
        calls = []

        def request(method, path, body):
            calls.append(path)
            if path.startswith("/crm/v3/owners/"):
                return {"firstName": "Jordan", "lastName": "Smith"}
            return {}
        a = HubSpotAdapter({"_request": request})
        rec = {"id": "9", "properties": {
            "hs_task_subject": "Call", "hubspot_owner_id": "77",
            "hs_lastmodifieddate": "2026-12-14T10:00:00Z"}}
        item = a._record_to_item("tasks", rec)
        self.assertEqual(item.payload["owner_name"], "Jordan Smith")
        a._record_to_item("tasks", rec)
        self.assertEqual(sum(p.startswith("/crm/v3/owners/")
                             for p in calls), 1)
        no_hash = dict(item.payload)
        no_hash.pop("owner_name")
        no_hash.pop("owner_id")
        self.assertEqual(item.content_hash(),
                         Item(item.source, item.source_id, item.timestamp,
                              item.kind, no_hash).content_hash())

        def denied(method, path, body):
            from proactivity.adapters.base import SourceUnavailable
            raise SourceUnavailable("HubSpot HTTP 403 on GET owners")
        b = HubSpotAdapter({"_request": denied})
        self.assertEqual(b._record_to_item("tasks", rec)
                         .payload["owner_name"], "77")
        self.assertTrue(b._owners_failed)

    def test_hubspot_owner_lookup_retries_transient_errors(self):
        from proactivity.adapters.base import SourceUnavailable
        state = {"fail": True, "calls": 0}

        def request(method, path, body):
            state["calls"] += 1
            if state["fail"]:
                raise SourceUnavailable("HubSpot HTTP 503 on GET owners")
            return {"firstName": "Jordan", "lastName": "Smith"}
        a = HubSpotAdapter({"_request": request})
        self.assertEqual(a._owner_name("77"), "77")
        self.assertFalse(a._owners_failed)
        self.assertNotIn("77", a._owner_cache)
        self.assertEqual(a._owner_name("77"), "77")  # cooling down
        self.assertEqual(state["calls"], 1)
        state["fail"] = False
        a._owners_retry_at = 0.0
        self.assertEqual(a._owner_name("77"), "Jordan Smith")

    def test_first_name_fallback_skips_short_and_shared_names(self):
        prefs = parse_preferences(
            "## People\n\n- Alex Chen: my boss\n"
            "- Alex Vendor: low priority\n- Al Green: key client\n"
            "- Dr. Patel: advisor\n- Jordan Smith: my boss\n")
        self.assertIsNone(prefs.person_in("Alex wants a call"))
        self.assertEqual(prefs.person_in("Alex Chen wants a call"),
                         "Alex Chen")
        self.assertIsNone(prefs.person_in("Al sent the file"))
        self.assertIsNone(prefs.person_in("Dr. Smith called"))
        self.assertEqual(prefs.person_in("Jordan asked"), "Jordan Smith")


if __name__ == "__main__":
    unittest.main()
