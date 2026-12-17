"""The two gates every candidate passes before anything reaches the user.

Verification gate: re-polls each candidate's evidence items. A candidate
whose facts are unchanged passes. A candidate whose evidence changed is
rebuilt once from fresh data by the judge, or dropped. A candidate whose
evidence vanished is dropped. A candidate whose source cannot be reached
is held for the next look, never delivered unverified.

Evidence is strict (issue #5): a citation that does not resolve to a
briefed item rejects the candidate outright instead of being silently
dropped, and a non-look-back candidate with no evidence at all is
rejected. Look-back candidates are the one exception: a conversation is
not an adapter item, so they cite their session id instead and pass
flagged as unverified. The docs say so; they are never presented as
source-verified.

Permissions gate: a proposed action executes only when its category is
in the fixed vocabulary, is on the user's permit list, and is not a
consequential category. Consequential categories are never executed by
a look, permit list or not; they are parked as pending actions and
delivered as decisions. Categories are normalized before comparison
(issue #13), and unknown categories park rather than run.
"""

from __future__ import annotations

import re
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
    "add_goal",
    # Preference changes proposed by a look (issue #54). Never
    # permittable: the soft auto-tune tier covers routine tuning.
    "update_preference",
})

# The fixed action category vocabulary, published in SKILL.md. A
# category outside this set is model invention (for example labelling a
# send as "email") and parks for a decision instead of running.
KNOWN_CATEGORIES = CONSEQUENTIAL_CATEGORIES | frozenset({
    "file_write",
    "calendar_hold",
    "create_task",
    "update_task",
    "draft_reply",
    "reminder",
    "note",
    "save_memory",
})

# Backstop for mislabelled categories: a benign category whose own
# description talks about sending, deleting, paying, and similar parks
# too. Deliberately verb-based so "draft an email" does not trip it.
_CONSEQUENTIAL_WORDS = re.compile(
    r"\b(send|sending|delete|deleting|purchase|purchasing|buy|buying|"
    r"pay|paying|charge|charging|sign up|signing up|publish|publishing)\b",
    re.IGNORECASE)


def normalize_topic(raw) -> str:
    """Canonical form for feedback grouping (issue #54): lowercase,
    punctuation to spaces, collapsed whitespace, at most 60 chars, so
    "HubSpot ticket updates." and "hubspot  ticket updates" agree."""
    text = re.sub(r"[^\w\s-]", " ", str(raw or "").lower())
    text = re.sub(r"\s+", " ", text).strip()
    return text[:60].strip()


def normalize_category(raw) -> str:
    """Canonical form for category comparison: lowercase, with runs of
    spaces and hyphens folded to single underscores."""
    return re.sub(r"[\s\-]+", "_", str(raw or "").strip().lower())


@dataclass
class Candidate:
    kind: str                       # information | prepared | decision
    summary: str
    evidence: list = field(default_factory=list)   # list[Item]
    action: Optional[dict] = None   # {"category": str, ...payload}
    detail: str = ""
    # Look-back candidates cite the finished session instead of
    # adapter evidence; they pass the gate flagged unverified.
    session_id: Optional[str] = None
    # Evidence refs from the model that did not resolve to briefed
    # items. Any entry here rejects the candidate (issue #5).
    unresolved_evidence: list = field(default_factory=list)
    # Short canonical topic ("hubspot ticket updates") so feedback on
    # delivered items can be grouped into patterns (issue #54).
    topic: str = ""

    def evidence_refs(self) -> list[dict]:
        return [{"source": i.source, "source_id": i.source_id}
                for i in self.evidence]

    @classmethod
    def from_dict(cls, data: dict, items_by_key: dict) -> "Candidate":
        if not isinstance(data, dict):
            raise ValueError("candidate must be a JSON object")
        kind = data.get("kind")
        summary = data.get("summary")
        if not kind or not summary:
            raise ValueError("candidate needs both kind and summary")
        evidence = []
        unresolved = []
        for ref in data.get("evidence") or []:
            if not isinstance(ref, dict) \
                    or "source" not in ref or "source_id" not in ref:
                raise ValueError(
                    "evidence entries need source and source_id")
            key = f"{ref['source']}:{ref['source_id']}"
            item = items_by_key.get(key)
            if item is None:
                unresolved.append({"source": ref["source"],
                                   "source_id": ref["source_id"]})
            else:
                evidence.append(item)
        action = data.get("action")
        if action is not None and not isinstance(action, dict):
            raise ValueError("candidate action must be a JSON object")
        session_id = data.get("session_id")
        return cls(
            kind=str(kind),
            summary=str(summary),
            evidence=evidence,
            action=action,
            detail=str(data.get("detail", "")),
            session_id=str(session_id) if session_id else None,
            unresolved_evidence=unresolved,
            topic=normalize_topic(data.get("topic", "")),
        )

    def to_dict(self) -> dict:
        return {
            "kind": self.kind,
            "summary": self.summary,
            "evidence": self.evidence_refs(),
            "action": self.action,
            "detail": self.detail,
            "session_id": self.session_id,
            "topic": self.topic,
        }


# A judge inspects a brief context and returns candidates (Candidate
# objects or plain dicts). The model is the usual judge; tests inject
# fakes. Rebuild calls pass fresh_items.
Judge = Callable[[dict], Optional[list]]


@dataclass
class VerifiedCandidate:
    candidate: Candidate
    rebuilt: bool = False
    # False only for look-back candidates, which rest on a session
    # transcript rather than a re-polled source item.
    verified: bool = True


@dataclass
class GateOutcome:
    passed: list = field(default_factory=list)    # list[VerifiedCandidate]
    dropped: list = field(default_factory=list)   # list[Candidate]
    held: list = field(default_factory=list)      # list[Candidate]
    # Candidates refused on evidence grounds (issue #5): unresolvable
    # citations, or no evidence where evidence is required.
    rejected: list = field(default_factory=list)   # list[Candidate]
    # (candidate, fresh_items) whose evidence changed while no judge
    # was available to rebuild: the caller surfaces them so the agent
    # session can resubmit once with the fresh facts (issue #6).
    changed: list = field(default_factory=list)


# HubSpot deals carry closure in `stage`, not `status`.
CLOSED_STAGES = frozenset({"closedwon", "closedlost"})

DONE_STATUSES = frozenset(
    {"done", "completed", "complete", "cancelled", "canceled", "closed",
     "resolved"})

# Code-owned adapter-health / all-clear filler backstop (issue #83).
# Health reporting belongs strictly to _health_lines; models may not
# submit status-only or adapter-health candidates dressed up with
# unrelated fresh evidence or neutral topics.
_ALL_CLEAR_FILLER_RULES: tuple[tuple[str, re.Pattern], ...] = (
    ("all_clear_phrase", re.compile(
        r"\ball\s+clear\b"
        r"|\bnothing\s+(?:held|new\s+to\s+report|to\s+report|needs?\s+attention)\b"
        r"|\bno\s+(?:adapter\s+|source\s+)?failures?\b"
        r"|\bno\s+new\s+(?:items|updates|alerts|signals)\b",
        re.IGNORECASE,
    )),
    ("adapter_health_check", re.compile(
        r"\b(?:adapter|source|plugin|proactivity)\s+health\s*check\b"
        r"|\bhealth\s*check\s+(?:after|for|complete|completed|passed|ok|okay|clean)\b"
        r"|\b(?:all\s+(?:three|two|four|five|\d+)\s+)?(?:adapters?|sources?)\s+"
        r"(?:are|is|look(?:ing)?|remain(?:s|ing)?)\s+(?:all\s+)?"
        r"(?:ok|okay|healthy|fine|up|good|running(?:\s+fine)?|working(?:\s+fine)?|reachable)\b",
        re.IGNORECASE,
    )),
)

_BASE_ADAPTER_NAMES = frozenset({
    "adapter", "adapters", "source", "sources", "connector", "connectors",
    "slack", "hubspot", "email", "imap", "calendar", "caldav", "tasks",
})

_PLUMBING_STATUS_TAIL = (
    r"(?:\s*(?:,|and|&)\s*(?:{names}))*"
    r"\s+(?:is|are|look(?:s|ing)?|remain(?:s|ing)?)\s+"
    r"(?:all\s+|still\s+)?"
    r"(?:ok|okay|healthy|fine|up|up\s+and\s+running|running(?:\s+fine|\s+well|\s+normally)?"
    r"|working(?:\s+fine|\s+well|\s+normally)?|reachable|unreachable|down|failing|broken|offline)\b"
)

_HOST_JOB_CONTEXT_RE = re.compile(
    r"\b(?:cron\s*jobs?|host\s+jobs?|scheduled\s+jobs?|automation\s+jobs?)\b",
    re.IGNORECASE,
)


def match_status_filler(candidate: Candidate,
                        known_sources=()) -> Optional[str]:
    """Return a matched rule name if *candidate* is an adapter-health or
    all-clear status filler claim that code owns, else None (issue #83).

    Checks candidate summary and detail directly (ignoring topic so a
    neutral topic cannot bypass the guard). Candidates carrying an
    action are never treated as status-only filler, and candidates
    grounded in host_jobs evidence are exempt from the adapter-status
    rule so genuine host-automation alerts pass through.
    """
    if candidate.action:
        return None
    text = f"{candidate.summary}\n{candidate.detail}".strip()
    if not text:
        return None
    for rule_name, pattern in _ALL_CLEAR_FILLER_RULES:
        if pattern.search(text):
            return rule_name
    evidence_sources = {item.source for item in candidate.evidence}
    if "host_jobs" in evidence_sources or _HOST_JOB_CONTEXT_RE.search(text):
        return None
    names = set(_BASE_ADAPTER_NAMES)
    for src in known_sources or ():
        s = str(src).strip().lower()
        if s and s != "host_jobs":
            names.add(s)
    escaped = "|".join(re.escape(n) for n in sorted(names, key=len, reverse=True))
    adapter_status_re = re.compile(
        rf"\b(?:{escaped})" + _PLUMBING_STATUS_TAIL.format(names=escaped),
        re.IGNORECASE,
    )
    if adapter_status_re.search(text):
        return "adapter_status_claim"
    return None


@dataclass
class PendingEvidenceCheck:
    """Outcome of re-checking a parked action's evidence (issues #20,
    #56). status is one of:

      ok           every evidence item still exists, unchanged
      changed      an item exists but its content moved since parking
      completed    an item exists but is now done/closed/cancelled
      gone         an item no longer exists
      unavailable  a source could not be reached (transient; never
                   grounds for expiring anything)
      no_adapter   the source is not configured any more
    """
    status: str
    detail: str = ""
    items: list = field(default_factory=list)


def check_pending_evidence(adapters: dict, state,
                           entry: dict) -> PendingEvidenceCheck:
    items: list[Item] = []
    changed_detail = ""
    completed_detail = ""
    for ref in entry.get("evidence", []):
        source = ref.get("source")
        source_id = ref.get("source_id")
        adapter = adapters.get(source)
        if adapter is None:
            return PendingEvidenceCheck(
                "no_adapter", f"no adapter for source {source!r}", items)
        try:
            current = adapter.fetch(source_id)
        except Exception as exc:
            return PendingEvidenceCheck(
                "unavailable",
                f"evidence {source}:{source_id} could not be "
                f"re-checked: {exc}", items)
        if current is None:
            return PendingEvidenceCheck(
                "gone", f"evidence {source}:{source_id} is gone", items)
        items.append(current)
        status = str(current.payload.get("status") or "").strip().lower()
        stage = str(current.payload.get("stage") or "").strip().lower()
        if stage in CLOSED_STAGES:
            status = stage
        if status in DONE_STATUSES | CLOSED_STAGES and not completed_detail:
            completed_detail = (f"evidence {source}:{source_id} is "
                                f"{status}")
        seen_hash = state.get_seen_hash(f"{source}:{source_id}")
        if seen_hash is not None and current.content_hash() != seen_hash \
                and not changed_detail:
            changed_detail = (f"evidence {source}:{source_id} changed "
                              "since the action was parked")
    # Completion is checked first: marking an item done also changes
    # its content hash, and "completed" is the more specific reason.
    if completed_detail:
        return PendingEvidenceCheck("completed", completed_detail, items)
    if changed_detail:
        return PendingEvidenceCheck("changed", changed_detail, items)
    return PendingEvidenceCheck("ok", "", items)


class VerificationGate:
    def __init__(self, adapters: dict[str, SourceAdapter]):
        self.adapters = adapters

    def check(self, candidates: list[Candidate],
              judge: Optional[Judge] = None,
              context: Optional[dict] = None) -> GateOutcome:
        context = context or {}
        window = context.get("window")
        lookback_ids = context.get("lookback_ids") or set()
        carry_forward_sessions = context.get("carry_forward_sessions") or set()
        outcome = GateOutcome()
        for candidate in candidates:
            if candidate.unresolved_evidence:
                outcome.rejected.append(candidate)
                continue
            if not candidate.evidence:
                if window == "lookback" and candidate.session_id \
                        and candidate.session_id in lookback_ids:
                    outcome.passed.append(
                        VerifiedCandidate(candidate, verified=False))
                elif window not in ("lookback", "urgent") \
                        and candidate.session_id \
                        and candidate.session_id in carry_forward_sessions:
                    outcome.passed.append(
                        VerifiedCandidate(candidate, verified=False))
                else:
                    outcome.rejected.append(candidate)
                continue
            status, fresh = self._verify_evidence(candidate)
            if status == "held":
                outcome.held.append(candidate)
            elif status == "fresh":
                outcome.passed.append(VerifiedCandidate(candidate))
            elif status == "gone":
                outcome.dropped.append(candidate)
            elif status == "changed":
                rebuilt = self._rebuild(candidate, fresh, judge, context)
                if rebuilt is not None:
                    outcome.passed.append(
                        VerifiedCandidate(rebuilt, rebuilt=True))
                elif judge is None:
                    outcome.changed.append((candidate, fresh))
                else:
                    outcome.dropped.append(candidate)
        return outcome

    def _verify_evidence(self, candidate: Candidate):
        """Returns (status, fresh_items). Status is one of fresh,
        changed, gone, held. Any adapter failure, not just
        SourceUnavailable, holds the candidate (issue #9)."""
        fresh: list[Item] = []
        changed = False
        for item in candidate.evidence:
            adapter = self.adapters.get(item.source)
            if adapter is None:
                return "held", fresh
            try:
                current = adapter.fetch(item.source_id)
            except Exception:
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
        first = results[0]
        if isinstance(first, Candidate):
            rebuilt = first
        elif isinstance(first, dict):
            # Judges return dicts on the code path too; convert against
            # the fresh items instead of crashing downstream (issue #6).
            try:
                rebuilt = Candidate.from_dict(
                    first, {i.dedupe_key: i for i in fresh})
            except ValueError:
                return None
        else:
            return None
        if rebuilt.unresolved_evidence:
            return None
        if not rebuilt.evidence:
            # A rebuild must rest on evidence too (issue #6): a judge
            # that answers a changed candidate with an evidence-free
            # rewrite has produced a new unverified claim, not a
            # rebuild. Look-back candidates never reach this path
            # (they carry no adapter evidence to change), so requiring
            # evidence here costs them nothing.
            return None
        return rebuilt


@dataclass
class ActionVerdict:
    candidate: Candidate
    verdict: str            # execute | park
    reason: str
    pending_id: Optional[int] = None
    # Preserved from VerifiedCandidate so delivery labels unverified
    # look-back notes as conversation notes (issue #28).
    verified: bool = True


class PermissionsGate:
    """Decides whether a candidate's action may run now or must park.

    Execution itself belongs to the agent (it owns the tools); this gate
    only renders the verdict and, when asked to persist, records parked
    actions in the state store. Callers pass an executor callback for
    the code-driven path.
    """

    def __init__(self, state, permits: set):
        self.state = state
        self.permits = {normalize_category(p) for p in permits}

    def classify(self, candidate: Candidate) -> tuple[str, str]:
        if not candidate.action:
            return "execute", "no action proposed"
        category = normalize_category(candidate.action.get("category", ""))
        if category in CONSEQUENTIAL_CATEGORIES:
            return "park", f"category '{category}' is consequential"
        if category not in KNOWN_CATEGORIES:
            return "park", f"category '{category}' is not in the known vocabulary"
        if category not in self.permits:
            return "park", f"category '{category}' is not on the permit list"
        description = str(candidate.action.get("description", ""))
        if _CONSEQUENTIAL_WORDS.search(description):
            return "park", ("the action description suggests a "
                            "consequential action despite its category")
        return "execute", f"category '{category}' is permitted"

    def apply(self, verified: list[VerifiedCandidate],
              executor: Optional[Callable[[Candidate], None]] = None,
              persist: bool = True
              ) -> list[ActionVerdict]:
        """Render verdicts. With persist=False nothing is written and
        no executor runs: the caller persists parked actions and hands
        permitted ones back only once delivery is assured, so a failed
        delivery can neither duplicate a decision nor lose track of an
        execution (issues #4 and #18)."""
        verdicts: list[ActionVerdict] = []
        for vc in verified:
            verdict, reason = self.classify(vc.candidate)
            pending_id = None
            if verdict == "park" and vc.candidate.action and persist:
                pending_id = self._persist_pending(vc.candidate)
            elif verdict == "execute" and executor is not None \
                    and persist and vc.candidate.action:
                # The persist check belongs on this branch too (issue
                # #11): with persist=False the caller is doing a dry
                # run or deferring side effects until delivery is
                # assured, and an executor firing here would perform
                # real work the user was told would not happen.
                executor(vc.candidate)
            verdicts.append(ActionVerdict(
                candidate=vc.candidate, verdict=verdict,
                reason=reason, pending_id=pending_id,
                verified=vc.verified))
        return verdicts

    def _persist_pending(self, candidate: Candidate) -> int:
        category = normalize_category(
            candidate.action.get("category", "")) if candidate.action else ""
        existing = self.state.find_pending(
            category, candidate.summary, candidate.action or {})
        if existing is not None:
            return int(existing["id"])
        return self.state.add_pending(
            category=category,
            summary=candidate.summary,
            action=candidate.action,
            evidence=candidate.evidence_refs(),
        )
