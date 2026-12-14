import tempfile
import unittest
from pathlib import Path

from proactivity.gates import (Candidate, PermissionsGate, VerificationGate)
from proactivity.state import StateStore
from tests.fakes import FakeAdapter, make_item


def candidate_for(item, **kwargs):
    return Candidate(kind="information", summary="News",
                     evidence=[item], **kwargs)


class VerificationGateTests(unittest.TestCase):
    def setUp(self):
        self.adapter = FakeAdapter()
        self.gate = VerificationGate({"fake": self.adapter})
        self.item = make_item()
        self.adapter.set_item(self.item)

    def test_fresh_evidence_passes(self):
        outcome = self.gate.check([candidate_for(self.item)])
        self.assertEqual(len(outcome.passed), 1)
        self.assertEqual(outcome.dropped, [])
        self.assertEqual(outcome.held, [])

    def test_changed_evidence_without_judge_is_surfaced(self):
        # Issue #6: with no judge (the agent path) a changed candidate
        # is not silently dropped; it comes back in `changed` with the
        # fresh items so the session can resubmit it once.
        self.adapter.set_item(make_item(title="Moved"))
        outcome = self.gate.check([candidate_for(self.item)])
        self.assertEqual(len(outcome.changed), 1)
        self.assertEqual(outcome.changed[0][1][0].payload["title"], "Moved")
        self.assertEqual(outcome.dropped, [])
        self.assertEqual(outcome.passed, [])

    def test_changed_evidence_rebuilds_once(self):
        self.adapter.set_item(make_item(title="Moved"))

        def judge(ctx):
            from proactivity.adapters.base import Item
            fresh = Item.from_dict(ctx["rebuild"]["fresh_items"][0])
            return [Candidate(kind="information", summary="Rebuilt",
                              evidence=[fresh])]

        outcome = self.gate.check([candidate_for(self.item)], judge=judge)
        self.assertEqual(len(outcome.passed), 1)
        self.assertTrue(outcome.passed[0].rebuilt)
        self.assertEqual(outcome.passed[0].candidate.summary, "Rebuilt")

    def test_changed_evidence_judge_declines_drops(self):
        self.adapter.set_item(make_item(title="Moved"))
        outcome = self.gate.check(
            [candidate_for(self.item)], judge=lambda ctx: None)
        self.assertEqual(len(outcome.dropped), 1)

    def test_gone_evidence_drops(self):
        self.adapter.remove("a1")
        outcome = self.gate.check([candidate_for(self.item)])
        self.assertEqual(len(outcome.dropped), 1)

    def test_unavailable_source_holds(self):
        self.adapter.available = False
        outcome = self.gate.check([candidate_for(self.item)])
        self.assertEqual(len(outcome.held), 1)
        self.assertEqual(outcome.passed, [])

    def test_no_evidence_is_rejected(self):
        # Issue #5: outside a look-back, a candidate with no evidence
        # cannot be verified and must not be delivered.
        outcome = self.gate.check([Candidate(kind="information",
                                             summary="Plain")])
        self.assertEqual(len(outcome.rejected), 1)
        self.assertEqual(outcome.passed, [])


class PermissionsGateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = StateStore(Path(self.tmp.name) / "state.db")

    def tearDown(self):
        self.state.close()
        self.tmp.cleanup()

    def _verified(self, candidate):
        from proactivity.gates import VerifiedCandidate
        return [VerifiedCandidate(candidate)]

    def test_permitted_category_executes(self):
        gate = PermissionsGate(self.state, {"file_write"})
        cand = Candidate(kind="prepared", summary="Write the file",
                         action={"category": "file_write"})
        executed = []
        verdicts = gate.apply(self._verified(cand),
                              executor=lambda c: executed.append(c))
        self.assertEqual(verdicts[0].verdict, "execute")
        self.assertEqual(executed, [cand])
        self.assertEqual(self.state.list_pending(), [])

    def test_consequential_parks_even_when_permitted(self):
        gate = PermissionsGate(self.state, {"delete"})
        cand = Candidate(kind="prepared", summary="Delete the draft",
                         action={"category": "delete"})
        executed = []
        verdicts = gate.apply(self._verified(cand),
                              executor=lambda c: executed.append(c))
        self.assertEqual(verdicts[0].verdict, "park")
        self.assertEqual(executed, [])
        pending = self.state.list_pending()
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["category"], "delete")
        self.assertEqual(verdicts[0].pending_id, pending[0]["id"])

    def test_unpermitted_category_parks(self):
        gate = PermissionsGate(self.state, set())
        cand = Candidate(kind="prepared", summary="Write the file",
                         action={"category": "file_write"})
        verdicts = gate.apply(self._verified(cand))
        self.assertEqual(verdicts[0].verdict, "park")
        self.assertEqual(len(self.state.list_pending()), 1)

    def test_information_candidate_needs_no_action(self):
        gate = PermissionsGate(self.state, set())
        cand = Candidate(kind="information", summary="Just news")
        verdicts = gate.apply(self._verified(cand))
        self.assertEqual(verdicts[0].verdict, "execute")
        self.assertEqual(self.state.list_pending(), [])


if __name__ == "__main__":
    unittest.main()
