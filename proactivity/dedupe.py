"""Cross-source duplicate detection (issue #57).

Per-source dedupe (`source:source_id`) cannot tell that a HubSpot task
and a Slack thread discussing that exact task are one event. This module
holds the pure pieces of the fix:

  * duplicate_hints marks brief items that look like the same event in
    another source (same normalized title, or one item's specific title
    appearing inside another's message text, within a time window), and
    items that look like something delivered in the last 48 hours. The
    skill tells the judge to merge hinted items into one candidate that
    cites both sources, or to skip a repeat.
  * merge_duplicates is the code-side backstop on surviving candidates:
    two that cite different sources but say nearly the same thing are
    merged into one, with their evidence unioned so a later "handled"
    suppresses both sources.

Matching is deliberately conservative: a title must carry at least
MIN_SPECIFIC_TOKENS meaningful words before it can match inside other
text, so generic titles ("Follow up", "Call") never merge unrelated items.
"""

from __future__ import annotations

import json
import re
from typing import Any, Iterable, Optional

HINT_WINDOW_SECONDS = 48 * 3600.0
DELIVERED_WINDOW_SECONDS = 48 * 3600.0
MIN_SPECIFIC_TOKENS = 2
MIN_SPECIFIC_CHARS = 10
SUMMARY_SIMILARITY = 0.8

_STOPWORDS = frozenset("""
a an and are as at be been but by for from has have in into is it its of on
or our re the their this to was were will with you your we i me my about
fw fwd re: please pls hi hello thanks thank update new call meeting task
follow up followup check reminder todo note
""".split())

_TITLE_KEYS = ("title", "subject", "summary", "name")
_TEXT_KEYS = ("text", "body", "snippet", "description", "content")


def tokens(text: str) -> list[str]:
    words = re.findall(r"[a-z0-9]+", str(text or "").lower())
    return [w for w in words if len(w) >= 3 and w not in _STOPWORDS]


def _title(payload: dict) -> str:
    for key in _TITLE_KEYS:
        val = payload.get(key)
        if isinstance(val, str) and val.strip():
            return val
    return ""


def _all_text(payload: dict) -> str:
    parts = [str(payload.get(k) or "") for k in _TITLE_KEYS + _TEXT_KEYS]
    return " ".join(p for p in parts if p)


def _specific(title_tokens: list[str]) -> bool:
    return len(set(title_tokens)) >= MIN_SPECIFIC_TOKENS \
        and sum(len(t) for t in set(title_tokens)) >= MIN_SPECIFIC_CHARS


def _stem(tok: str) -> str:
    for suffix in ("ing", "ed", "es", "s"):
        if len(tok) > len(suffix) + 3 and tok.endswith(suffix):
            return tok[:-len(suffix)]
    return tok


def _contains_phrase(haystack: list[str], needle: list[str]) -> bool:
    """True when a specific title's words appear in the other text,
    after light stemming. Titles of five or more words may miss one, so
    "Send the Wingman access form to Riverside Ford" still matches "has
    anyone sent the Wingman access form to Riverside Ford?"."""
    want = {_stem(t) for t in needle}
    if not want:
        return False
    have = {_stem(t) for t in haystack}
    missing = len(want - have)
    # Short titles must match completely; longer ones may miss one word
    # (a verb tense, a filler word), never a distinguishing name.
    allowed = 1 if len(want) >= 5 else 0
    return missing <= allowed


def items_match(a: dict, b: dict,
                window: float = HINT_WINDOW_SECONDS) -> bool:
    """Do two brief item dicts from different sources look like one
    event?"""
    if a.get("source") == b.get("source"):
        return False
    try:
        if abs(float(a.get("timestamp", 0)) - float(b.get("timestamp", 0))) \
                > window:
            return False
    except (TypeError, ValueError):
        return False
    pa, pb = a.get("payload") or {}, b.get("payload") or {}
    ta, tb = tokens(_title(pa)), tokens(_title(pb))
    if ta and tb and ta == tb and _specific(ta):
        return True
    for title_toks, other in ((ta, pb), (tb, pa)):
        if title_toks and _specific(title_toks) and _contains_phrase(
                tokens(_all_text(other)), title_toks):
            return True
    return False


def summary_similarity(a: str, b: str) -> float:
    ta = {_stem(t) for t in tokens(a)}
    tb = {_stem(t) for t in tokens(b)}
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / len(ta | tb)


MIN_TEXT_OVERLAP = 4
TEXT_OVERLAP_SHARE = 0.5


def _text_echoes_summary(text_toks: list[str], summary: str) -> bool:
    """For title-less items (Slack messages): does the message text
    share enough specific words with a delivered summary? At least
    MIN_TEXT_OVERLAP distinct words, making up at least half of the
    message's own meaningful words."""
    have = {_stem(t) for t in text_toks}
    if len(have) < MIN_TEXT_OVERLAP:
        return False
    shared = have & {_stem(t) for t in tokens(summary)}
    return len(shared) >= MIN_TEXT_OVERLAP \
        and len(shared) / len(have) >= TEXT_OVERLAP_SHARE


def duplicate_hints(items: list[dict],
                    delivered: Optional[Iterable[dict]] = None) -> None:
    """Annotate brief item dicts in place.

    Adds `possible_duplicate_of` (dedupe keys of likely same-event items
    from other sources) and `possibly_already_delivered_as` (id of a
    delivered message in the last 48h whose summary carries this item's
    specific title).
    """
    for i, a in enumerate(items):
        for b in items[i + 1:]:
            if items_match(a, b):
                ka = f"{a['source']}:{a['source_id']}"
                kb = f"{b['source']}:{b['source_id']}"
                a.setdefault("possible_duplicate_of", [])
                b.setdefault("possible_duplicate_of", [])
                if kb not in a["possible_duplicate_of"]:
                    a["possible_duplicate_of"].append(kb)
                if ka not in b["possible_duplicate_of"]:
                    b["possible_duplicate_of"].append(ka)
    recent = list(delivered or [])
    if not recent:
        return
    for item in items:
        payload = item.get("payload") or {}
        title_toks = tokens(_title(payload))
        titled = _specific(title_toks)
        text_toks = [] if titled else tokens(_all_text(payload))
        key = f"{item['source']}:{item['source_id']}"
        for row in recent:
            refs = [r for r in row.get("refs") or [] if isinstance(r, dict)]
            if any(f"{r.get('source')}:{r.get('source_id')}" == key
                   for r in refs):
                continue  # same item re-briefed; normal dedupe covers it
            summary = row.get("summary", "")
            if titled:
                hit = _contains_phrase(tokens(summary), title_toks)
            else:
                # Title-less items (Slack messages) are matched by text,
                # and only against deliveries from another source.
                other_source = refs and all(
                    r.get("source") != item.get("source") for r in refs)
                hit = bool(other_source) \
                    and _text_echoes_summary(text_toks, summary)
            if hit:
                item["possibly_already_delivered_as"] = row["id"]
                break


def _sources(vc) -> frozenset:
    return frozenset(i.source for i in vc.candidate.evidence)


def _rank(vc, deadline_of) -> tuple:
    c = vc.candidate
    actionable = 0 if (c.kind == "decision" or c.action) else 1
    deadline = deadline_of(c.evidence)
    return (actionable, -len(c.evidence),
            deadline if deadline is not None else float("inf"))


def merge_duplicates(verified: list, deadline_of) -> tuple[list, list[dict]]:
    """Merge surviving candidates that cite different sources but carry
    near-identical summaries. Returns (kept, merges). The kept candidate
    is the actionable one first, then the one with more evidence, then
    the one with the earlier deadline; it gains the other's evidence."""
    kept: list = []
    merges: list[dict] = []
    for vc in verified:
        if not vc.candidate.evidence:
            kept.append(vc)
            continue
        twin_idx = None
        for idx, other in enumerate(kept):
            if not other.candidate.evidence:
                continue
            if _sources(vc) & _sources(other):
                continue  # same source: per-source dedupe owns this
            a_act, b_act = vc.candidate.action, other.candidate.action
            if a_act and b_act and a_act != b_act:
                continue  # two different proposed actions: keep both
            if summary_similarity(vc.candidate.summary,
                                  other.candidate.summary) \
                    >= SUMMARY_SIMILARITY:
                twin_idx = idx
                break
        if twin_idx is None:
            kept.append(vc)
            continue
        other = kept[twin_idx]
        winner, loser = (vc, other) \
            if _rank(vc, deadline_of) < _rank(other, deadline_of) \
            else (other, vc)
        have = {i.dedupe_key for i in winner.candidate.evidence}
        for item in loser.candidate.evidence:
            if item.dedupe_key not in have:
                winner.candidate.evidence.append(item)
                have.add(item.dedupe_key)
        winner.verified = winner.verified and loser.verified
        kept[twin_idx] = winner
        merges.append({"kept": winner.candidate.summary,
                       "dropped": loser.candidate.summary,
                       "sources": sorted(_sources(winner))})
    return kept, merges


def recent_delivered(rows: list[dict[str, Any]], now: float,
                     window: float = DELIVERED_WINDOW_SECONDS) -> list[dict]:
    out = []
    for row in rows:
        if now - float(row.get("ts", 0)) > window:
            continue
        refs = row.get("refs")
        if isinstance(refs, str):
            try:
                refs = json.loads(refs)
            except ValueError:
                refs = []
        out.append({"id": row["id"], "summary": row.get("summary", ""),
                    "refs": refs or []})
    return out
