"""The two gates every candidate passes before anything reaches the user.

Verification gate: re-polls each candidate's evidence items. A candidate
whose facts are unchanged passes. A candidate whose evidence changed is
rebuilt once from fresh data by the judge, or dropped. A candidate whose
evidence vanished is dropped. A candidate whose source cannot be reached
is held for the next look, never delivered unverified.

Permissions gate: a proposed action executes only when its category is
on the user's permit list AND is not a consequential category.
Consequential categories are never executed by a look, permit list or
not; they are parked as pending actions and delivered as decisions.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Optional

from .adapters.base import Item, SourceAdapter, SourceUnavailable

# Categories a look must never execute on its own. A user decision is
# always required first, so these park even when a permit names them.
CONSEQUENTIAL_CATEGORIES = frozenset({
    "contact_person",
    "send_message",
    "spend_money",
    "purchase",
    "delete",
    "sign_up",
    "irreversible",
})


@dataclass
class Candidate:
    kind: str                       # information | prepared | decision
    summary: str
    evidence: list = field(default_factory=list)   # list[Item]
    action: Optional[dict] = None   # {"category": str, ...payload}
    detail: str = ""

    def evidence_refs(self) -> list[dict]:
        return [{"source": i.source, "source_id": i.source_id}
                for i in self.evidence]

    @classmethod
    def from_dict(cls, data: dict, items_by_key: dict) -> "Candidate":
        evidence = []
        for ref in data.get("evidence", []):
            key = f"{ref['source']}:{ref['source_id']}"
            item = items_by_key.get(key)
            if item is not None:
                evidence.append(item)
        return cls(
            kind=data["kind"],
            summary=data["summary"],
            evidence=evidence,
            action=data.get("action"),
            detail=data.get("detail", ""),
        )

    def to_dict(self) -> dict:
        return {
            "kind": self.kind,
            "summary": self.summary,
            "evidence": self.evidence_refs(),
            "action": self.action,
            "detail": self.detail,
        }


# A judge inspects a brief context and returns candidates. The model is
# the usual judge; tests inject fakes. Rebuild calls pass fresh_items.
Judge = Callable[[dict], Optional[list]]


@dataclass
class VerifiedCandidate:
    candidate: Candidate
    rebuilt: bool = False


@dataclass
class GateOutcome:
    passed: list = field(default_factory=list)    # list[VerifiedCandidate]
    dropped: list = field(default_factory=list)   # list[Candidate]
    held: list = field(default_factory=list)      # list[Candidate]


class VerificationGate:
    def __init__(self, adapters: dict[str, SourceAdapter]):
        self.adapters = adapters

    def check(self, candidates: list[Candidate],
              judge: Optional[Judge] = None,
              context: Optional[dict] = None) -> GateOutcome:
        outcome = GateOutcome()
        for candidate in candidates:
            status, fresh = self._verify_evidence(candidate)
            if status == "held":
                outcome.held.append(candidate)
            elif status == "fresh":
                outcome.passed.append(VerifiedCandidate(candidate))
            elif status == "gone":
                outcome.dropped.append(candidate)
            elif status == "changed":
                rebuilt = self._rebuild(candidate, fresh, judge, context)
                if rebuilt is None:
                    outcome.dropped.append(candidate)
                else:
                    outcome.passed.append(
                        VerifiedCandidate(rebuilt, rebuilt=True))
        return outcome

    def _verify_evidence(self, candidate: Candidate):
        """Returns (status, fresh_items). Status is one of fresh,
        changed, gone, held."""
        fresh: list[Item] = []
        changed = False
        for item in candidate.evidence:
            adapter = self.adapters.get(item.source)
            if adapter is None:
                return "held", fresh
            try:
                current = adapter.fetch(item.source_id)
            except SourceUnavailable:
                return "held", fresh
            if current is None:
                return "gone", fresh
            fresh.append(current)
            if current.content_hash() != item.content_hash():
                changed = True
        return ("changed" if changed else "fresh"), fresh

    def _rebuild(self, candidate: Candidate, fresh: list[Item],
                 judge: Optional[Judge], context: Optional[dict]):
        if judge is None:
            return None
        ctx = dict(context or {})
        ctx["rebuild"] = {
            "candidate": candidate.to_dict(),
            "fresh_items": [i.to_dict() for i in fresh],
        }
        try:
            results = judge(ctx)
        except Exception:
            return None
        if not results:
            return None
        return results[0]


@dataclass
class ActionVerdict:
    candidate: Candidate
    verdict: str            # execute | park
    reason: str
    pending_id: Optional[int] = None


class PermissionsGate:
    """Decides whether a candidate's action may run now or must park.

    Execution itself belongs to the agent (it owns the tools); this gate
    only renders the verdict and records parked actions in the state
    store. Callers pass an executor callback for the code-driven path.
    """

    def __init__(self, state, permits: set):
        self.state = state
        self.permits = set(permits)

    def classify(self, candidate: Candidate) -> tuple[str, str]:
        if not candidate.action:
            return "execute", "no action proposed"
        category = str(candidate.action.get("category", ""))
        if category in CONSEQUENTIAL_CATEGORIES:
            return "park", f"category '{category}' is consequential"
        if category not in self.permits:
            return "park", f"category '{category}' is not on the permit list"
        return "execute", f"category '{category}' is permitted"

    def apply(self, verified: list[VerifiedCandidate],
              executor: Optional[Callable[[Candidate], None]] = None
              ) -> list[ActionVerdict]:
        verdicts: list[ActionVerdict] = []
        for vc in verified:
            verdict, reason = self.classify(vc.candidate)
            pending_id = None
            if verdict == "park" and vc.candidate.action:
                pending_id = self.state.add_pending(
                    category=str(vc.candidate.action.get("category", "")),
                    summary=vc.candidate.summary,
                    action=vc.candidate.action,
                    evidence=vc.candidate.evidence_refs(),
                )
            elif verdict == "execute" and executor is not None \
                    and vc.candidate.action:
                executor(vc.candidate)
            verdicts.append(ActionVerdict(
                candidate=vc.candidate, verdict=verdict,
                reason=reason, pending_id=pending_id))
        return verdicts
