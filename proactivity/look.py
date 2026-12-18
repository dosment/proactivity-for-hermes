"""The look pipeline: poll, dedupe, judge, gate, deliver, record.

Two entry points share one tail:

  run_look(window, judge)      code-driven path. The judge is a callable;
                               tests inject fakes, and installs may wire
                               any local model runner.
  collect_brief(window) plus   agent-driven path. A Hermes cron session
  submit_candidates(...)       calls collect, judges with its own model,
                               then submits candidates for gating and
                               delivery. This is how scheduled looks run
                               on a live install.

Bookkeeping rules from the design, tightened by the 2026-12-14 review:

  * The look-back window never polls adapters, marks items seen, or
    moves watermarks (issue #2). It reviews finished conversations
    only; source items belong to the scheduled looks.
  * A watermark advances only for adapters that polled successfully,
    only after the look's delivery succeeded, and never past "now", so
    one future-skewed item cannot poison it (issues #18, #25).
  * A failed delivery consumes nothing: items stay unseen, watermarks
    stay put, look-backs stay queued, and no pending actions are
    created. The next look retries from the unchanged state.
  * A dry run changes no state at all (issue #11).
  * Briefs are persisted under a brief_id (issue #12), so a submit
    after a restart, or from another process, still finds its items;
    only the look-backs named in the brief are marked done.
  * Candidates whose source is unreachable are persisted as held
    candidates and re-verified by later looks (issue #7).
  * Permitted actions in the agent path are never reported "Done" by
    the plugin (issue #4): they are handed back in the report's
    execute_actions for the session to run and confirm.
"""

from __future__ import annotations

import os
import re
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

from .adapters.base import Item, SourceAdapter
from .adapters.tasks_local import parse_due_timestamp
from .delivery import DeliveryRouter
from . import dedupe
from . import health as source_health
from .live_context import (DEFAULT_RECENT_CHAT_HOURS,
                           RECENT_LIVE_CONTEXT_NOTE,
                           read_recent_live_context)
from .gates import (ActionVerdict, Candidate, Judge, PermissionsGate,
                    VerificationGate, VerifiedCandidate,
                    check_pending_evidence, match_status_filler,
                    normalize_category)
from .preferences import Preferences, _match_entry
from .state import StateStore

LOW_LEVEL_CAP = 2

# Self-steering from feedback (issue #54).
TUNE_MIN_NOT_USEFUL = 3          # not_useful marks on one topic
TUNE_WINDOW_DAYS = 30.0
TUNE_DECAY_SECONDS = 60 * 86400.0
TUNE_COOLDOWN_SECONDS = 30 * 86400.0

# Pending decision lifecycle (issue #56).
PENDING_REMIND_AFTER = 24 * 3600.0      # parked at least this long
PENDING_REMIND_COOLDOWN = 48 * 3600.0   # at most one reminder per 48h
PENDING_DEADLINE_GRACE = 48 * 3600.0    # expire this long past deadline
PENDING_TTL = 21 * 86400.0              # expire undated decisions
PENDING_UNDATED_REMIND_COOLDOWN = 7 * 86400.0  # undated: weekly, not 48h
PENDING_UNDATED_MAX_NUDGES = 2          # rest quietly after N nudges (#86)
PENDING_REVIEW_LIMIT = 25               # evidence fetches per look
PENDING_MIN_HORIZON_HOURS = 24.0

_EXPIRY_REASONS = {
    "gone": "its item is gone",
    "completed": "its item was completed or closed",
    "evidence_changed": "its item changed; any new decision will come "
                        "from the updated item",
    "deadline_passed": "its deadline passed",
    "ttl": "no reply in 21 days",
}

LOOKBACK_NOTE = (
    "These are finished conversations, not source items. Read each "
    "one with session_search (pass the session_id) before judging it. "
    "Look-backs run silently in the background and never message the "
    "user directly: anything you submit is captured quietly for the "
    "next scheduled look (or executed silently if permitted). Check "
    "pending_decisions so you do not duplicate or create meta-decisions "
    "about something already parked. Candidates cite the session_id "
    "field and carry no source evidence."
)


def _format_line(line: str, verified: bool) -> str:
    """Attribute conversation-sourced items naturally without pretending
    they were freshly verified against a live source."""
    if verified:
        return line
    return f"From our earlier chat: {line}"


def _ask_if_needed(text: str, prompt: str) -> str:
    """Append a natural conversational question when a decision summary
    is not already phrased as a question."""
    cleaned = str(text or "").strip()
    if not cleaned:
        return prompt
    if cleaned.endswith("?"):
        return cleaned
    return f"{cleaned.rstrip('.')} — {prompt}"


def _occurrence_start(item: Item, tz=None) -> float:
    """Stable occurrence timestamp for an upcoming item (issue #34)."""
    starts = item.payload.get("starts_at")
    if starts is not None:
        return float(starts)
    due_ts = parse_due_timestamp(item.payload.get("due"), tz=tz)
    if due_ts is not None:
        return due_ts
    return float(item.timestamp)


def _deadline_of(items: list[Item], tz=None) -> Optional[float]:
    """Earliest due/start time among evidence items, if any."""
    found: list[float] = []
    for item in items:
        starts = item.payload.get("starts_at")
        if starts is not None:
            try:
                found.append(float(starts))
            except (TypeError, ValueError):
                pass
            continue
        due = item.payload.get("due")
        if due:
            ts = parse_due_timestamp(due, tz=tz)
            if ts is not None:
                found.append(ts)
    return min(found) if found else None


def _has_deadline(cand: Candidate) -> bool:
    for item in cand.evidence:
        if item.payload.get("due") or item.payload.get("starts_at") is not None:
            return True
    return False


@dataclass
class LookReport:
    window: str
    paused: bool = False
    deferred_quiet_hours: bool = False
    deferred_day_rule: bool = False   # outside the window's days (#59)
    items_briefed: int = 0
    upcoming_briefed: int = 0
    candidates: int = 0
    delivered: list = field(default_factory=list)   # summaries delivered
    decisions: list = field(default_factory=list)   # pending ids delivered
    executed: list = field(default_factory=list)    # summaries executed
    # Permitted actions handed back to the agent session to run and
    # confirm (issue #4): {"id", "summary", "action"} dicts.
    to_execute: list = field(default_factory=list)
    dropped: int = 0
    rejected: int = 0          # refused on evidence/filler grounds (#5, #83)
    rejected_status_filler: int = 0  # adapter-health / all-clear filler (#83)
    invalid_candidates: int = 0  # malformed dicts skipped (issue #25)
    held: int = 0
    blocked_by_preferences: int = 0
    blocked_topics: list = field(default_factory=list)
    capped_by_level: int = 0
    # (candidate, fresh_items) pairs whose evidence changed in the
    # agent path: the session resubmits them once (issue #6).
    changed: list = field(default_factory=list)
    delivery_failed: bool = False
    dry_run: bool = False
    brief_id: Optional[str] = None
    # When the report lists changed candidates, a one-shot follow-up
    # brief holding their fresh items, so the session can resubmit
    # once against current facts (issue #6).
    follow_up_brief_id: Optional[str] = None
    # Materialized prepared-work artifact files (issue #50 Finding 4):
    # [{"summary": str, "path": str}, ...].
    artifacts: list = field(default_factory=list)
    # Source health lines carried by this look (issue #55):
    # [{"source": str, "type": "notice"|"recovery", "text": str}, ...].
    health_notices: list = field(default_factory=list)
    # Candidates held back by a "Less about" topic (issue #54).
    deprioritized: int = 0
    deprioritized_topics: list = field(default_factory=list)
    # Preference change this look applied or proposed (issue #54):
    # {"mode": "auto"|"park", "operation", "value", "signal", "id"}.
    tune: Optional[dict] = None
    # Cross-source duplicates merged by the backstop (issue #57).
    merged: list = field(default_factory=list)
    # Sources whose one-time coverage note this look carried (#60).
    coverage_notes: list = field(default_factory=list)
    # Pending decisions re-surfaced or expired by this look (issue #56).
    reminded: list = field(default_factory=list)    # pending ids
    expired: list = field(default_factory=list)     # pending ids
    # Summaries captured silently during a background look-back.
    captured: list = field(default_factory=list)
    # Structured approved items for the agent to compose into a natural
    # outreach message (empty when nothing should be sent).
    outreach_items: list = field(default_factory=list)
    should_deliver: bool = False
    report_id: str = ""
    text: str = ""                                  # composed message
    # Clean plain-prose fallback (or [SILENT] when nothing should be sent).
    final_response: str = "[SILENT]"

    def to_dict(self) -> dict:
        return {
            "window": self.window,
            "report_id": self.report_id,
            "brief_id": self.brief_id,
            "follow_up_brief_id": self.follow_up_brief_id,
            "paused": self.paused,
            "deferred_quiet_hours": self.deferred_quiet_hours,
            "deferred_day_rule": self.deferred_day_rule,
            "items_briefed": self.items_briefed,
            "upcoming_briefed": self.upcoming_briefed,
            "candidates": self.candidates,
            "delivered": self.delivered,
            "decisions": self.decisions,
            "executed": self.executed,
            "execute_actions": self.to_execute,
            "captured": self.captured,
            "dropped": self.dropped,
            "rejected": self.rejected,
            "rejected_status_filler": self.rejected_status_filler,
            "invalid_candidates": self.invalid_candidates,
            "held": self.held,
            "blocked_by_preferences": self.blocked_by_preferences,
            "blocked_topics": self.blocked_topics,
            "capped_by_level": self.capped_by_level,
            "changed": [
                {"candidate": cand.to_dict(),
                 "fresh_items": [i.to_dict() for i in fresh]}
                for cand, fresh in self.changed],
            "delivery_failed": self.delivery_failed,
            "dry_run": self.dry_run,
            "artifacts": self.artifacts,
            "health_notices": self.health_notices,
            "deprioritized": self.deprioritized,
            "deprioritized_topics": self.deprioritized_topics,
            "tune": self.tune,
            "merged": self.merged,
            "coverage_notes": self.coverage_notes,
            "reminded": self.reminded,
            "expired": self.expired,
            "should_deliver": self.should_deliver,
            "outreach_items": self.outreach_items,
            "text": self.text,
            "final_response": self.final_response,
        }


class LookEngine:
    def __init__(self, state: StateStore, adapters: dict[str, SourceAdapter],
                 preferences: Preferences, router: DeliveryRouter,
                 idle_delay_seconds: float = 1800.0,
                 held_max_attempts: int = 3,
                 lookahead_hours: Optional[dict] = None,
                 urgent_overrides_quiet_hours: bool = False,
                 now_fn: Optional[Callable[[], datetime]] = None,
                 tz=None,
                 artifacts_dir: Optional[Path] = None,
                 prefs_file=None,
                 day_rules: Optional[dict] = None,
                 undated_max_nudges: int = PENDING_UNDATED_MAX_NUDGES,
                 hermes_state_db: Optional[Path] = None,
                 recent_chat_hours: float = DEFAULT_RECENT_CHAT_HOURS):
        self.state = state
        # window -> allowed cron day numbers (0=Sunday); issue #59.
        self.day_rules = dict(day_rules or {})
        self.undated_max_nudges = max(1, int(undated_max_nudges))
        self.hermes_state_db = Path(hermes_state_db) \
            if hermes_state_db is not None else None
        self.recent_chat_hours = max(0.0, float(recent_chat_hours))
        # PROACTIVITY.md writer for auto-tune (issue #54). Without one
        # the engine never changes preferences on its own.
        self.prefs_file = prefs_file
        self.adapters = adapters
        self.preferences = preferences
        self.router = router
        self.idle_delay_seconds = idle_delay_seconds
        self.held_max_attempts = held_max_attempts
        self.lookahead_hours = dict(lookahead_hours) if lookahead_hours is not None else {
            "morning": 36.0,
            "afternoon": 0.0,
            "evening": 30.0,
        }
        self.urgent_overrides_quiet_hours = bool(urgent_overrides_quiet_hours)
        self._now_fn = now_fn or datetime.now
        self._tz = tz
        self.artifacts_dir = Path(artifacts_dir) if artifacts_dir is not None else None
        # window -> brief_id, a convenience so submit can find the
        # persisted brief when the caller does not pass the id.
        self._window_briefs: dict[str, str] = {}

    def _day_excluded(self, window: str) -> bool:
        """True when today (in the configured timezone) is outside the
        window's day rule (issue #59). Enforced in code as well as in
        the cron schedule, so manual runs and manifest-only installs
        skip excluded days too. Nothing is consumed: items wait for the
        next allowed look and watermarks stay put."""
        days = self.day_rules.get(window)
        if not days or len(days) >= 7:
            return False
        tz = self._display_tz()
        now = self._now_fn()
        if tz is not None:
            if now.tzinfo is not None:
                now = now.astimezone(tz)
            elif self._now_fn is datetime.now:
                now = datetime.now(tz)
        cron_day = (now.weekday() + 1) % 7  # 0=Sunday, like cron
        return cron_day not in days

    def _log_day_skip(self, window: str) -> None:
        # Logged at the deferral sites, never in a dry run (issue #11).
        if not self.router.dry_run:
            self.state.log("info", "look_skipped_day_rule",
                           f"window={window}")

    def _is_quiet_for(self, window: str) -> bool:
        if window == "lookback":
            # Issue #77: look-backs are silent background capture only and
            # never notify the user, so quiet hours do not defer them.
            return False
        if window == "urgent" and self.urgent_overrides_quiet_hours:
            return False
        return self.preferences.is_quiet(self._now_fn())

    def _lookahead_hours_for(self, window: str) -> float:
        if window in ("lookback", "urgent"):
            return 0.0
        hours = float(self.lookahead_hours.get(window, 0.0))
        if self.preferences.level == "low" and window != "morning":
            return 0.0
        if self.preferences.level == "high" and hours <= 0.0:
            return 36.0
        return hours

    # -- polling ------------------------------------------------------------

    def _poll_new(self, urgent: bool = False,
                  health: Optional[dict] = None
                  ) -> tuple[list[Item], dict[str, float], list[str]]:
        """Returns (new_items, new_watermarks, ok_adapters).

        Any adapter exception is contained per adapter (issue #9): one
        broken source never takes down the whole look. When `health` is
        given, each adapter that really polled is recorded in it: None
        for success, (error_class, code) for failure (issue #55). The
        first-sight baseline is not a poll and records nothing.
        """
        items: list[Item] = []
        watermarks: dict[str, float] = {}
        ok: list[str] = []
        now = time.time()
        for name, adapter in self.adapters.items():
            watermark = self.state.get_watermark(name)
            if watermark is None:
                # First sight of this adapter: baseline at now.
                self.state.set_watermark(name, now)
                ok.append(name)
                continue
            try:
                polled = adapter.poll(watermark)
            except Exception as exc:
                self.state.log("error", "adapter_poll_failed",
                               f"{name}: {exc}")
                if health is not None:
                    health[name] = source_health.classify_error(exc)
                continue
            ok.append(name)
            if health is not None:
                health.setdefault(name, None)
            if polled:
                # Clamp to now: a future-skewed item must not push the
                # watermark past items created later (issue #25).
                watermarks[name] = max(
                    watermark,
                    min(max(i.timestamp for i in polled), now))
            for item in polled:
                if self.state.is_handled(item.dedupe_key):
                    continue
                content_hash = item.content_hash()
                if not self.state.is_new_or_changed(
                        item.dedupe_key, content_hash):
                    continue
                if urgent and not self.state.is_urgent_new(
                        item.dedupe_key, content_hash):
                    continue
                items.append(item)
        return items, watermarks, ok

    def _poll_upcoming(self, window: str, health: Optional[dict] = None
                       ) -> list[tuple[Item, float]]:
        """Poll adapters for upcoming events/tasks inside the window's
        configured look-ahead horizon (issue #34)."""
        hours = self._lookahead_hours_for(window)
        if hours <= 0.0:
            return []
        now = time.time()
        end = now + hours * 3600.0
        results: list[tuple[Item, float]] = []
        seen_pairs: set[tuple[str, float]] = set()
        for name, adapter in self.adapters.items():
            try:
                upcoming = adapter.upcoming(now, end)
            except Exception as exc:
                self.state.log("error", "adapter_upcoming_failed",
                               f"{name}: {exc}")
                if health is not None:
                    health[name] = source_health.classify_error(exc)
                continue
            for item in upcoming or []:
                if self.state.is_handled(item.dedupe_key):
                    continue
                occ_start = _occurrence_start(item, tz=self._tz)
                pair = (item.dedupe_key, occ_start)
                if pair in seen_pairs:
                    continue
                if self.state.is_upcoming_seen(item.dedupe_key, occ_start):
                    continue
                seen_pairs.add(pair)
                results.append((item, occ_start))
        return results

    def _record_health(self, health: dict) -> None:
        """Persist one scheduled look's per-source poll outcome (issue
        #55). Only scheduled looks call this: the urgent lane and the
        fingerprint thread run far more often, and counting their
        failures would trip the notice threshold in under an hour. A
        dry run changes no state (issue #11)."""
        if self.router.dry_run:
            return
        for name, err in health.items():
            if err is None:
                self.state.record_source_ok(name)
            else:
                error_class, code = err
                self.state.record_source_failure(name, error_class, code)

    def _held_counts_by_source(self) -> dict[str, int]:
        """Held rows still waiting per source. Rows past the hard age
        cap are left out: this look's held plan expires them, so a
        notice must not promise they will be checked again."""
        counts: dict[str, int] = {}
        now = time.time()
        for row in self.state.list_held():
            if now - float(row["created_ts"]) \
                    >= source_health.HELD_MAX_AGE_SECONDS:
                continue
            sources = {d.get("source") for d in row["payload"].get("items", [])
                       if isinstance(d, dict)}
            for src in sources:
                if src:
                    counts[src] = counts.get(src, 0) + 1
        return counts

    def _health_lines(self) -> list[dict]:
        """Health notices and recovery notes due on this look."""
        now = time.time()
        out: list[dict] = []
        held_counts: Optional[dict[str, int]] = None
        rows = self.state.list_source_health()
        for name in self.adapters:
            row = rows.get(name)
            if source_health.notice_due(row, now):
                if held_counts is None:
                    held_counts = self._held_counts_by_source()
                out.append({
                    "source": name, "type": "notice",
                    "text": source_health.notice_line(
                        name, row, held_counts.get(name, 0),
                        tz=self._display_tz()),
                })
            elif source_health.recovery_due(row):
                out.append({
                    "source": name, "type": "recovery",
                    "text": source_health.recovery_line(
                        name, row, tz=self._display_tz()),
                })
        return out

    def _coverage_lines(self) -> list[dict]:
        """One-time notes saying what each newly added source can and
        cannot see (issue #60). Keyed by source name, so editing a
        source's scope does not re-announce it. The always-on local
        tasks list needs no note."""
        announced = self.state.announced_coverage()
        out: list[dict] = []
        for name, adapter in self.adapters.items():
            if name == "tasks" or name in announced:
                continue
            try:
                cov = adapter.coverage(live=True)
            except Exception:
                cov = None
            if not cov:
                continue
            text = (f"Just so you know, {source_health.display_name(name)} "
                    f"can see {cov['sees']}")
            if cov.get("cannot_see"):
                text += f", and can't see {cov['cannot_see']}."
            else:
                text += "."
            out.append({"source": name, "text": text})
        return out

    def _display_tz(self):
        if not self._tz:
            return None
        if isinstance(self._tz, str):
            try:
                from zoneinfo import ZoneInfo
                return ZoneInfo(self._tz)
            except Exception:
                return None
        return self._tz

    # -- pending decision lifecycle (issue #56) -----------------------------


    def _review_undated(self, entry, age, reminders, expiries) -> None:
        """Lifecycle for a parked decision with no deadline.

        Muse parity (live case, Dec 15 2026): an undated, evidence-free
        decision used to sit silent and expire at the TTL, even after
        the user said "I'll decide when it pings me" and the agent
        replied "leaving it parked". A parked decision the user is
        expected to decide must actually resurface, and it must never
        expire unreminded.

        Rules: first reminder once it is PENDING_REMIND_AFTER old, then
        at most weekly (an unanswered item rests; it is not nagged on
        the 48h dated cadence). At the TTL it expires only if it has
        been reminded and that reminder has had the deadline grace to
        be answered; a never-reminded item is reminded instead of
        expired, however old it is. A decision whose topic was later
        muted via the never list never reminds and expires silently at
        the TTL so it does not rot in pending_actions.
        """
        now = time.time()
        last = entry.get("last_reminded_ts")
        remind_count = int(entry.get("remind_count") or 0)
        reminded = remind_count > 0
        text = " ".join([
            entry["summary"],
            str((entry.get("action") or {}).get("description", "")),
        ])
        blocked = self.preferences.blocked_by(text) is not None
        if age >= PENDING_TTL:
            if blocked or self.undated_max_nudges <= 0:
                expiries.append({"entry": entry, "reason": "ttl",
                                 "silent": True})
                return
            if reminded and last is not None \
                    and now - float(last) >= PENDING_DEADLINE_GRACE:
                expiries.append({"entry": entry, "reason": "ttl"})
                return
        if blocked:
            return
        if remind_count >= self.undated_max_nudges:
            # Issue #86 (epistemic humility): unanswered undated offers
            # cap out after undated_max_nudges and rest quietly until TTL.
            return
        if age < PENDING_REMIND_AFTER:
            return
        if last is not None and \
                now - float(last) < PENDING_UNDATED_REMIND_COOLDOWN:
            return
        reminders.append({"entry": entry, "deadline": None, "when": None})

    def _review_pending(self) -> tuple[list[dict], list[dict]]:
        """Decide which parked decisions to re-surface or expire.

        Pure planning: nothing is written here. The caller applies the
        plan only after the look's message is delivered, and never in a
        dry run (issues #11, #18). Evidence is re-verified first, so a
        changed fact is expired (and re-briefed by the normal poll as a
        changed item) rather than re-raised in its old form. A source
        that cannot be reached never expires anything.
        """
        now = time.time()
        horizon = max(float(self.lookahead_hours.get("morning", 0.0)),
                      PENDING_MIN_HORIZON_HOURS) * 3600.0
        reminders: list[dict] = []
        expiries: list[dict] = []
        tz = self._display_tz()
        for entry in self.state.list_pending()[:PENDING_REVIEW_LIMIT]:
            # Issue #76: for silently parked look-back decisions, start the
            # reminder/TTL clock from when the user first saw it.
            age = now - float(entry.get("surfaced_ts") or entry["created_ts"])
            user_deadline = (
                float(entry["deadline_ts"])
                if entry.get("deadline_user_set")
                and entry.get("deadline_ts") is not None
                else None
            )
            evidence_deadline = None
            if entry.get("evidence"):
                check = check_pending_evidence(
                    self.adapters, self.state, entry)
                if check.status == "unavailable":
                    continue
                if check.status in ("gone", "completed"):
                    expiries.append({"entry": entry, "reason": check.status})
                    continue
                if check.status == "changed":
                    expiries.append({"entry": entry,
                                     "reason": "evidence_changed"})
                    continue
                if check.status == "ok":
                    evidence_deadline = _deadline_of(
                        check.items, tz=self._tz)
            # Precedence: explicit user-set deadline > live evidence
            # deadline > stored deadline_ts (including evidence-free or
            # no_adapter rows).
            if user_deadline is not None:
                deadline = user_deadline
            elif evidence_deadline is not None:
                deadline = evidence_deadline
            elif entry.get("deadline_ts") is not None:
                deadline = float(entry["deadline_ts"])
            else:
                deadline = None
            text = " ".join([
                entry["summary"],
                str((entry.get("action") or {}).get("description", "")),
            ])
            blocked = self.preferences.blocked_by(text) is not None
            if int(entry.get("awaiting_first_surface") or 0) == 1:
                if blocked:
                    if age >= PENDING_TTL:
                        expiries.append({"entry": entry, "reason": "ttl",
                                         "silent": True})
                    continue
                if deadline is not None and now > deadline + PENDING_DEADLINE_GRACE:
                    # Issue #73: an unseen decision from a silent look-back
                    # whose grace window already elapsed expires silently so
                    # the user isn't told "letting go of an older item" they
                    # never heard about.
                    expiries.append({"entry": entry, "reason": "deadline_passed",
                                     "silent": True})
                    continue
                reminders.append({
                    "entry": entry,
                    "deadline": deadline,
                    "when": (source_health._when(deadline, tz)
                             if deadline is not None else None),
                    "first_surface": True,
                })
                continue
            if deadline is None:
                self._review_undated(entry, age, reminders, expiries)
                continue
            if now > deadline + PENDING_DEADLINE_GRACE:
                expiries.append({"entry": entry, "reason": "deadline_passed",
                                 "silent": blocked})
                continue
            if blocked:
                continue
            last = entry.get("last_reminded_ts")
            # A user-requested reminder time (e.g. "ask me tomorrow
            # morning") fires when its window arrives without waiting
            # for the 24h minimum age.
            min_age_ok = (user_deadline is not None
                          or age >= PENDING_REMIND_AFTER)
            if deadline - now <= horizon and min_age_ok \
                    and (last is None
                         or now - float(last) >= PENDING_REMIND_COOLDOWN):
                reminders.append({"entry": entry, "deadline": deadline,
                                  "when": source_health._when(deadline, tz)})
        return reminders, expiries

    @staticmethod
    def _reminder_line(rem: dict) -> str:
        entry = rem["entry"]
        summary = entry["summary"]
        if rem.get("first_surface"):
            body = _ask_if_needed(summary, "want me to go ahead with this?")
            if entry.get("evidence"):
                return body
            return _format_line(body, False)
        if rem.get("deadline") is None:
            body = _ask_if_needed(summary, "still want to go ahead with it?")
            return f"Checking back in on something still waiting on you: {body}"
        overdue = rem["deadline"] < time.time()
        due = "was due" if overdue else "due"
        body = _ask_if_needed(summary, "want me to go ahead with this?")
        return f"Checking back in ({due} {rem['when']}): {body}"

    @staticmethod
    def _expiry_line(expiries: list[dict]) -> str:
        n = len(expiries)
        parts = [f"{e['entry']['summary']} "
                 f"({_EXPIRY_REASONS.get(e['reason'], e['reason'])})"
                 for e in expiries]
        if n == 1:
            return ("Letting go of an older item that didn't get a "
                    f"go-ahead: {parts[0]}.")
        return (f"Letting go of {n} older items that didn't get a "
                "go-ahead: " + "; ".join(parts) + ".")

    # -- self-steering (issue #54) -----------------------------------------

    def _goal_linked(self, text: str) -> bool:
        goals = [g.split(",", 1)[0].strip() for g in self.preferences.goals]
        return _match_entry([g for g in goals if g], text) is not None

    def _tune_conflicts(self, topic: str) -> bool:
        """Never tune a topic the user asked to hear about, a goal, or
        one already on the never list."""
        p = self.preferences
        for entries in (p.tell_about,
                        [g.split(",", 1)[0].strip() for g in p.goals],
                        p.never_about):
            entries = [e for e in entries if e.strip()]
            if _match_entry(entries, topic) is not None:
                return True
            if _match_entry([topic], " ".join(entries)) is not None:
                return True
        return False

    def _pending_preference(self, operation: str, value: str) -> bool:
        for row in self.state.list_pending():
            act = row.get("action") or {}
            if row["category"] == "update_preference" \
                    and act.get("operation") == operation \
                    and str(act.get("value", "")).lower() == value.lower():
                return True
        return False

    def _plan_tune(self) -> Optional[dict]:
        """At most one preference change per look, found by code from
        aggregated feedback, never by the model's memory.

        Soft mode adds a topic to "Less about" automatically (the
        caller attaches a notice and records undo metadata); ask mode
        parks the same change as a decision. A topic already in "Less
        about" that keeps drawing not_useful marks escalates to a
        parked add_never proposal: global or blocking changes are
        never applied without the user. Nothing here ever removes or
        loosens a preference.
        """
        mode = self.preferences.auto_tune
        if mode == "off" or self.prefs_file is None:
            return None
        less = {e.lower() for e in self.preferences.less_about}
        for pat in self.state.feedback_patterns(TUNE_WINDOW_DAYS):
            topic = pat["topic"]
            if pat["not_useful"] < TUNE_MIN_NOT_USEFUL \
                    or pat["not_useful"] <= pat["useful"]:
                continue
            if self._tune_conflicts(topic):
                continue
            if topic.lower() in less:
                since = None
                for ch in self.state.list_preference_changes("active"):
                    if ch["operation"] == "add_less" \
                            and ch["value"].lower() == topic.lower():
                        since = ch["ts"]
                if since is None:
                    continue  # hand-written entry: leave it alone
                # Same window and useful offset as the first tune.
                since = max(float(since),
                            time.time() - TUNE_WINDOW_DAYS * 86400.0)
                recent = [p for p in self.state.feedback_patterns(
                    since_ts=since) if p["topic"] == topic]
                n = recent[0]["not_useful"] if recent else 0
                useful = recent[0]["useful"] if recent else 0
                if n >= TUNE_MIN_NOT_USEFUL and n > useful \
                        and not self.state.preference_change_blocked(
                            "add_never", topic) \
                        and not self._pending_preference("add_never", topic):
                    return {"mode": "park", "operation": "add_never",
                            "value": topic,
                            "signal": f"{n} more marked not useful since "
                                      "it moved to Less about"}
                continue
            if self.state.preference_change_blocked("add_less", topic):
                continue
            signal = (f"{pat['not_useful']} marked not useful in "
                      f"{int(TUNE_WINDOW_DAYS)} days")
            if mode == "soft":
                return {"mode": "auto", "operation": "add_less",
                        "value": topic, "signal": signal}
            if self._pending_preference("add_less", topic):
                continue
            return {"mode": "park", "operation": "add_less",
                    "value": topic, "signal": signal}
        return None

    @staticmethod
    def _tune_question(tune: dict) -> str:
        if tune["operation"] == "add_never":
            return (f"Stop surfacing {tune['value']} entirely? "
                    f"({tune['signal']})")
        return f"Show fewer {tune['value']} items? ({tune['signal']})"

    def _decay_tunes(self) -> None:
        """Auto-applied Less about entries lapse after 60 days without
        reinforcement. Hand-written entries are never touched."""
        if self.prefs_file is None:
            return
        now = time.time()
        for ch in self.state.list_preference_changes("active"):
            if ch["origin"] != "auto" or ch["operation"] != "add_less":
                continue
            if now - float(ch["reinforced_ts"] or ch["ts"]) \
                    < TUNE_DECAY_SECONDS:
                continue
            self.preferences = self.prefs_file.update(
                "remove_less", ch["value"])
            self.state.set_preference_change_status(ch["id"], "decayed")
            self.state.log("info", "preference_decayed",
                           f"#{ch['id']} less about {ch['value']!r}")

    # -- brief ----------------------------------------------------------------

    def build_brief(self, window: str, items: list[Item],
                    upcoming_items: Optional[list[Item]] = None) -> dict:
        upcoming_list = [i.to_dict() for i in (upcoming_items or [])]
        changed_list = [i.to_dict() for i in items]
        # Issue #57: hint likely cross-source duplicates and repeats of
        # something delivered in the last 48h. Changed and upcoming
        # lists may hold the same item, so hint each list on its own
        # and the combined set for cross-list pairs.
        now = time.time()
        recent = dedupe.recent_delivered(
            self.state.delivered_since(now - dedupe.DELIVERED_WINDOW_SECONDS),
            now)
        dedupe.duplicate_hints(changed_list + [
            u for u in upcoming_list
            if u["source"] + ":" + u["source_id"] not in
            {c["source"] + ":" + c["source_id"] for c in changed_list}
        ], delivered=recent)
        brief = {
            "window": window,
            "items": changed_list,
            "changed": changed_list,
            "upcoming": upcoming_list,
            "preferences": {
                "tell_about": self.preferences.tell_about,
                "never_about": self.preferences.never_about,
                "less_about": self.preferences.less_about,
                "auto_tune": self.preferences.auto_tune,
                "goals": self.preferences.goals,
                # Context for ranking and phrasing only, never evidence
                # (issue #58).
                "people": self.preferences.people,
                "windows": self.preferences.windows,
                "level": self.preferences.level,
                "quiet_hours": self.preferences.quiet_hours,
                "permits": sorted(self.preferences.permits),
            },
            "recent_feedback": self.state.recent_feedback(),
            "feedback_patterns": self.state.feedback_patterns(
                TUNE_WINDOW_DAYS),
            "approved_pending_execution": self.state.list_pending(
                status="approved"),
        }
        truncated = {
            name: int(getattr(adapter, "last_overflow", 0))
            for name, adapter in self.adapters.items()
            if int(getattr(adapter, "last_overflow", 0)) > 0
        }
        if truncated:
            brief["truncated_sources"] = truncated
        if window == "lookback":
            brief["lookbacks"] = self.state.due_lookbacks(
                time.time(), self.idle_delay_seconds)
            brief["lookback_note"] = LOOKBACK_NOTE
            brief["pending_decisions"] = [
                {"id": r["id"], "category": r["category"],
                 "summary": r["summary"]}
                for r in self.state.list_pending()
            ]
        elif window != "urgent":
            carry = [
                n for n in self.state.list_lookback_notes(status="queued")
                if n.get("kind") not in ("executed", "execution_failed")
                and self.preferences.blocked_by(
                    f"{n.get('summary', '')} {n.get('detail', '')}") is None
            ]
            if carry:
                brief["carry_forwards"] = carry
        # Issue #87 (Option 1): read-only recent live-chat check so
        # scheduled and urgent looks do not ping about items the user
        # just discussed or resolved in a live session.
        if window != "lookback" and self.hermes_state_db is not None \
                and self.recent_chat_hours > 0:
            recent_live = read_recent_live_context(
                self.hermes_state_db,
                window_hours=self.recent_chat_hours,
                now=now,
            )
            if recent_live:
                brief["recent_live_context"] = recent_live
                brief["recent_live_context_note"] = RECENT_LIVE_CONTEXT_NOTE
        return brief

    def collect_brief(self, window: str) -> dict:
        if self.preferences.is_paused():
            return {"window": window, "paused": True, "items": [],
                    "changed": [], "upcoming": []}
        if self._day_excluded(window):
            self._log_day_skip(window)
            return {"window": window, "paused": True, "day_rule": True,
                    "items": [], "changed": [], "upcoming": []}
        if self._is_quiet_for(window):
            self.state.log("info", "look_deferred_quiet_hours",
                           f"window={window}")
            return {"window": window, "paused": True, "quiet_hours": True,
                    "items": [], "changed": [], "upcoming": []}
        if window == "lookback":
            # Issue #2: the look-back reviews conversations only. It
            # must not consume source items the scheduled looks need.
            items, watermarks = [], {}
            upcoming_pairs: list[tuple[Item, float]] = []
        elif window == "urgent":
            # Issue #35: urgent lane polls since current watermarks but
            # never advances watermarks.
            items, _wm, _ok = self._poll_new(urgent=True)
            watermarks = {}
            upcoming_pairs = []
        else:
            health: dict = {}
            items, watermarks, _ok = self._poll_new(health=health)
            upcoming_pairs = self._poll_upcoming(window, health=health)
            self._record_health(health)
        upcoming_items = [it for it, _occ in upcoming_pairs]
        brief = self.build_brief(window, items, upcoming_items=upcoming_items)
        brief_id = uuid.uuid4().hex
        lookback_ids = [e["session_id"] for e in brief.get("lookbacks", [])]
        carry_forwards = list(brief.get("carry_forwards") or [])
        upcoming_payload = [
            {"item": it.to_dict(), "occurrence_start": occ}
            for it, occ in upcoming_pairs
        ]
        self.state.save_brief(
            brief_id, window, [i.to_dict() for i in items],
            watermarks, lookback_ids, upcoming=upcoming_payload,
            carry_forwards=carry_forwards)
        self._window_briefs[window] = brief_id
        brief["brief_id"] = brief_id
        return brief

    @staticmethod
    def _block_text(cand: Candidate) -> str:
        """Everything the never-list check reads for a candidate:
        summary, detail, and the proposed action's own text, so an
        action cannot smuggle a blocked topic past the filter."""
        parts = [cand.summary, cand.detail]
        if cand.action:
            parts.append(str(cand.action.get("description", "")))
            parts.append(str(cand.action.get("category", "")))
        return " ".join(parts)

    # -- candidate parsing ------------------------------------------------------

    @staticmethod
    def _parse_candidates(raw_list, items_by_key) -> tuple[list, int]:
        """Parse model or judge output into Candidates. Malformed
        entries are counted and skipped, never fatal (issue #25)."""
        candidates: list[Candidate] = []
        invalid = 0
        for raw in raw_list or []:
            if isinstance(raw, Candidate):
                candidates.append(raw)
            elif isinstance(raw, dict):
                try:
                    candidates.append(Candidate.from_dict(raw, items_by_key))
                except (ValueError, KeyError, TypeError):
                    invalid += 1
            else:
                invalid += 1
        return candidates, invalid

    # -- held candidates ----------------------------------------------------------

    def _retry_held(self, gate: VerificationGate, context: dict,
                    judge: Optional[Judge]):
        """Re-verify persisted held candidates.

        Returns (passed VerifiedCandidates, still_held_count,
        changed_pairs). State rows are only mutated when `apply` is
        called after successful delivery, via the returned plan.
        """
        passed: list[VerifiedCandidate] = []
        changed: list = []
        still_held = 0
        plan: list[tuple[dict, str]] = []  # (row, outcome) for bookkeeping
        for row in self.state.list_held():
            payload = row["payload"]
            items = [Item.from_dict(d) for d in payload.get("items", [])]
            items_by_key = {i.dedupe_key: i for i in items}
            try:
                cand = Candidate.from_dict(payload["candidate"], items_by_key)
            except (ValueError, KeyError, TypeError):
                plan.append((row, "delete"))
                continue
            outcome = gate.check([cand], judge=judge, context=context)
            if outcome.passed:
                passed.append(outcome.passed[0])
                plan.append((row, "delete"))
            elif outcome.held:
                still_held += 1
                plan.append((row, "held"))
            elif outcome.changed:
                changed.extend(outcome.changed)
                plan.append((row, "delete"))
            else:  # dropped or rejected: the hold has resolved itself
                plan.append((row, "delete"))
        return passed, still_held, changed, plan

    def _apply_held_plan(self, plan: list) -> None:
        expired_rows: list[dict] = []
        now = time.time()
        health_rows = self.state.list_source_health()
        for row, outcome in plan:
            if outcome == "delete":
                self.state.delete_held(row["id"])
            elif outcome == "held":
                # Issue #55: while a source is known to be down, its held
                # candidates do not burn attempts (an outage should not
                # silently expire them), but a hard age cap still applies.
                sources = {d.get("source")
                           for d in row["payload"].get("items", [])
                           if isinstance(d, dict)}
                source_down = any(
                    source_health.is_failing(health_rows.get(src))
                    for src in sources if src)
                too_old = now - float(row["created_ts"]) \
                    >= source_health.HELD_MAX_AGE_SECONDS
                attempts = int(row["attempts"]) + (0 if source_down else 1)
                if too_old or attempts >= self.held_max_attempts:
                    self.state.delete_held(row["id"])
                    expired_rows.append(row)
                    self.state.log(
                        "info", "held_candidate_expired",
                        f"held #{row['id']} expired after {attempts} "
                        "attempts" + (" (age cap)" if too_old else ""))
                else:
                    self.state.set_held_attempts(row["id"], attempts)
        if not expired_rows:
            return
        # Issue #29: an expired held candidate's evidence items must be
        # able to resurface once its source recovers. Because the
        # watermark already moved past those items when they were first
        # briefed, unmark them and rewind each affected source's
        # watermark just behind the expired item's timestamp (skipping
        # any item still referenced by another active held row). Already
        # processed sibling items remain in seen_items, so dedupe skips
        # them cleanly.
        still_held_keys = {
            f"{d['source']}:{d['source_id']}"
            for row in self.state.list_held()
            for d in row["payload"].get("items", [])
            if isinstance(d, dict) and "source" in d and "source_id" in d
        }
        for row in expired_rows:
            for item_dict in row["payload"].get("items", []):
                try:
                    item = Item.from_dict(item_dict)
                except (ValueError, KeyError, TypeError):
                    continue
                if item.dedupe_key in still_held_keys:
                    continue
                self.state.unmark_seen(item.dedupe_key)
                self.state.rewind_watermark(item.source, item.timestamp - 1e-3)

    @staticmethod
    def _artifact_content(cand: Candidate) -> str:
        """Prepared-work body to materialize as an artifact file, if any
        (issue #50 Finding 4)."""
        if cand.action and str(cand.action.get("content") or "").strip():
            return str(cand.action["content"]).strip()
        if cand.kind == "prepared" and cand.detail.strip():
            return cand.detail.strip()
        return ""

    _ARTIFACT_PREVIEW_CHARS = 500

    @classmethod
    def _artifact_preview(cls, body: str) -> str:
        text = str(body or "").strip()
        if not text:
            return ""
        if len(text) > cls._ARTIFACT_PREVIEW_CHARS:
            text = text[:cls._ARTIFACT_PREVIEW_CHARS].rstrip() + "…"
        return text

    @staticmethod
    def _format_artifact_block(art_path: Optional[Path],
                               preview: str) -> str:
        if art_path is None:
            return ""
        if preview:
            return f"\n\n{preview}\n(Saved to {art_path})"
        return f"\n(Saved to {art_path})"

    def _write_artifact(self, report_id: str, index: int,
                        cand: Candidate) -> tuple[Optional[Path], str]:
        if self.artifacts_dir is None:
            return None, ""
        body = self._artifact_content(cand)
        if not body:
            return None, ""
        self.artifacts_dir.mkdir(parents=True, exist_ok=True)
        slug = re.sub(r"[^a-z0-9]+", "-", cand.summary.lower()).strip("-")[:40]
        filename = f"{report_id}-{index}-{slug or 'artifact'}.md"
        target = self.artifacts_dir / filename
        doc = f"# {cand.summary}\n\n{body}\n"
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.artifacts_dir), prefix=".artifact-", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(doc)
            os.replace(tmp_name, target)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
        return target, self._artifact_preview(body)

    # -- shared tail ------------------------------------------------------------

    def _finish(self, window: str, items: list[Item],
                watermarks: dict[str, float], candidates: list[Candidate],
                judge: Optional[Judge] = None,
                executor: Optional[Callable] = None,
                delivery_mode: str = "router",
                lookback_ids: Optional[list] = None,
                invalid_candidates: int = 0,
                upcoming_pairs: Optional[list[tuple[Item, float]]] = None,
                carry_forwards: Optional[list[dict]] = None,
                ) -> LookReport:
        dry = self.router.dry_run
        upcoming_pairs = upcoming_pairs or []
        carry_forwards = carry_forwards or []
        report = LookReport(window=window, items_briefed=len(items),
                            upcoming_briefed=len(upcoming_pairs),
                            candidates=len(candidates),
                            dry_run=dry,
                            invalid_candidates=invalid_candidates)
        report.report_id = uuid.uuid4().hex[:12]

        # Issue #36: enforce quiet hours in code. Deferring here consumes
        # nothing so items stay ready for the next look outside quiet hours.
        if self._day_excluded(window):
            self._log_day_skip(window)
            report.paused = True
            report.deferred_day_rule = True
            return report
        if self._is_quiet_for(window):
            report.paused = True
            report.deferred_quiet_hours = True
            self.state.log("info", "look_deferred_quiet_hours",
                           f"window={window}")
            return report

        carry_sessions = {
            str(c.get("session_id")) for c in carry_forwards
            if c.get("session_id")
        }
        context = {"window": window,
                   "lookback_ids": set(lookback_ids or []),
                   "carry_forward_sessions": carry_sessions}

        # Preferences enforcement: never-surface topics die here, in code,
        # regardless of what the model proposed.
        # Issue #83: adapter-health and all-clear filler candidates are
        # rejected outright in code regardless of cited evidence or topic.
        visible: list[Candidate] = []
        blocked_topics: list[str] = []
        known_sources = list(self.adapters.keys())
        for cand in candidates:
            filler_rule = match_status_filler(cand, known_sources=known_sources)
            if filler_rule is not None:
                report.rejected += 1
                report.rejected_status_filler += 1
                self.state.log(
                    "info", "candidate_rejected_status_filler",
                    f"window={window} rule={filler_rule}: {cand.summary}")
                continue
            topic = self.preferences.blocked_by(self._block_text(cand))
            if topic is not None:
                report.blocked_by_preferences += 1
                blocked_topics.append(topic)
            else:
                visible.append(cand)

        gate = VerificationGate(self.adapters)
        outcome = gate.check(visible, judge=judge, context=context)
        report.dropped = len(outcome.dropped)
        report.rejected += len(outcome.rejected)
        report.changed = list(outcome.changed)
        for cand in outcome.rejected:
            self.state.log("info", "candidate_rejected",
                           f"window={window}: {cand.summary}")

        # Held candidates from earlier looks get re-verified too (skipped
        # in the urgent lane so urgent stays focused on time-critical items).
        if window == "urgent":
            held_passed, still_held, held_changed, held_plan = [], 0, [], []
        else:
            held_passed, still_held, held_changed, held_plan = \
                self._retry_held(gate, context, judge)
        report.changed.extend(held_changed)
        report.held = len(outcome.held) + still_held

        # Issue #6: the never-list check runs again at delivery time
        # on everything that passed verification. Rebuilt candidates
        # are new text the first check never saw, and a topic may
        # have been added to the never list while a candidate sat
        # held; neither may slip through on the strength of the
        # earlier check.
        def unblocked(verified_list):
            kept = []
            for vc in verified_list:
                topic = self.preferences.blocked_by(
                    self._block_text(vc.candidate))
                if topic is not None:
                    report.blocked_by_preferences += 1
                    blocked_topics.append(topic)
                else:
                    kept.append(vc)
            return kept

        passed_now = unblocked(outcome.passed)
        held_passed = unblocked(held_passed)
        report.blocked_topics = blocked_topics

        # Issue #57: backstop for cross-source duplicates the judge did
        # not merge. Evidence is unioned onto the kept candidate.
        merged_all, merges = dedupe.merge_duplicates(
            passed_now + held_passed,
            lambda items: _deadline_of(items, tz=self._tz))
        if merges:
            kept_ids = {id(vc) for vc in merged_all}
            passed_now = [vc for vc in passed_now if id(vc) in kept_ids]
            held_passed = [vc for vc in held_passed if id(vc) in kept_ids]
            report.merged = merges
            if not dry:  # a dry run changes no state (issue #11)
                for m in merges:
                    self.state.log(
                        "info", "candidates_merged",
                        f"window={window}: kept {m['kept']!r}, merged "
                        f"{m['dropped']!r} ({', '.join(m['sources'])})")

        # Issue #36: enforce volume dial in code (low level drops pure
        # info without action/deadline, ranks decisions and deadlines
        # ahead of lower-priority candidates, caps at LOW_LEVEL_CAP, and
        # leaves capped candidates' evidence unseen so nothing is lost).
        surviving = passed_now + held_passed
        capped_items: list[Item] = []
        capped_sessions: set[str] = set()
        capped_note_keys: set[tuple[str, str]] = set()

        # Issue #54: lapse expired auto-tunes first, so an entry past its
        # 60 days no longer suppresses anything on this look.
        if window not in ("urgent", "lookback") and not dry:
            self._decay_tunes()

        # Issue #54: "Less about" topics are deprioritised, not blocked.
        # Below `high`, pure information on them (no action, decision,
        # deadline, or goal link) is suppressed; everything else on them
        # is ranked after other candidates.
        if self.preferences.less_about:
            plain: list[VerifiedCandidate] = []
            later: list[VerifiedCandidate] = []
            for vc in surviving:
                c = vc.candidate
                text = f"{self._block_text(c)} {c.topic}"
                topic = self.preferences.deprioritized_by(text)
                if topic is None:
                    plain.append(vc)
                elif self.preferences.level != "high" \
                        and c.kind == "information" and not c.action \
                        and not _has_deadline(c) \
                        and not self._goal_linked(text):
                    report.deprioritized += 1
                    report.deprioritized_topics.append(topic)
                else:
                    later.append(vc)
            surviving = plain + later

        # Issue #56: parked decisions get a lifecycle review on
        # scheduled looks. Reminders count against the volume cap.
        reminders: list[dict] = []
        expiries: list[dict] = []
        if window not in ("urgent", "lookback"):
            reminders, expiries = self._review_pending()
        # A candidate this look re-delivers already re-raises its parked
        # row, so its reminder is dropped before it can take a cap slot.
        redelivered: set[int] = set()
        for vc in surviving:
            c = vc.candidate
            if c.action:
                row = self.state.find_pending(
                    normalize_category(c.action.get("category", "")),
                    c.summary, c.action)
                if row is not None:
                    redelivered.add(int(row["id"]))
        reminders = sorted(
            (r for r in reminders if r["entry"]["id"] not in redelivered),
            key=lambda r: (not r.get("first_surface"),
                           r["deadline"] is None, r["deadline"] or 0.0))
        low_cap = LOW_LEVEL_CAP
        if self.preferences.level == "low":
            # Soonest deadlines first; when the look has new work, at
            # least one slot stays free for it so reminders never
            # starve a fresh decision or an imminent deadline.
            reserve = 1 if surviving else 0
            reminders = reminders[:LOW_LEVEL_CAP - reserve]
            low_cap = LOW_LEVEL_CAP - len(reminders)
        if self.preferences.level == "low":
            permits_preview = PermissionsGate(
                self.state, self.preferences.permits)
            filtered: list[VerifiedCandidate] = []
            for vc in surviving:
                c = vc.candidate
                if c.kind == "information" and not c.action \
                        and not _has_deadline(c):
                    report.capped_by_level += 1
                else:
                    filtered.append(vc)

            def _priority(vc: VerifiedCandidate) -> int:
                c = vc.candidate
                verdict, _r = permits_preview.classify(c)
                if c.kind == "decision" or (c.action and verdict == "park"):
                    return 0
                if _has_deadline(c):
                    return 1
                return 2

            # Issue #58: within a tier, items from or about a priority
            # person in People rank first. A person never lifts an item
            # over a decision or a deadline from another tier.
            def _person_rank(vc: VerifiedCandidate) -> int:
                c = vc.candidate
                text = " ".join([self._block_text(c)] + [
                    " ".join(str(v) for v in (
                        i.payload.get("user_name"), i.payload.get("owner_name"),
                        i.payload.get("from"),
                        " ".join(i.payload.get("mentions") or [])) if v)
                    for i in c.evidence])
                return 0 if self.preferences.person_in(text) else 1

            # Python's sort is stable, preserving model order within each tier.
            ranked = sorted(filtered,
                            key=lambda vc: (_priority(vc), _person_rank(vc)))
            if len(ranked) > low_cap:
                overflow = ranked[low_cap:]
                report.capped_by_level += len(overflow)
                for vc in overflow:
                    capped_items.extend(vc.candidate.evidence)
                    if not vc.candidate.evidence and vc.candidate.session_id:
                        capped_sessions.add(vc.candidate.session_id)
                        norm_sum = " ".join(vc.candidate.summary.lower().split())
                        capped_note_keys.add((vc.candidate.session_id, norm_sum))
                ranked = ranked[:low_cap]
            surviving = ranked

        # Persist newly held candidates (never in dry-run). This is
        # safe even if delivery later fails: nothing was delivered,
        # the candidate simply waits (issue #7).
        if not dry:
            for cand in outcome.held:
                self.state.add_held(window, {
                    "candidate": cand.to_dict(),
                    "items": [i.to_dict() for i in cand.evidence],
                })

        permits = PermissionsGate(self.state, self.preferences.permits)
        verdicts: list[ActionVerdict] = permits.apply(
            surviving, executor=executor, persist=False)

        # Look-backs run silently in the background: they capture tasks,
        # memories, parked decisions (marked awaiting_first_surface), and
        # carry-forward notes for the next scheduled look without ever
        # posting a chat or channel message.
        if window == "lookback":
            return self._finish_silent_lookback(
                report=report,
                verdicts=verdicts,
                executor=executor,
                lookback_ids=lookback_ids or [],
                dry=dry,
            )

        # Pre-allocate decision IDs and materialize prepared-work
        # artifacts so outreach items carry both pending IDs and artifact
        # files (#50 Finding 4). Track newly created rows/files so a
        # failed delivery rolls them back cleanly (#18).
        decision_pids: dict[int, Optional[int]] = {}
        newly_created_pids: list[int] = []
        artifact_paths: dict[int, Path] = {}
        artifact_previews: dict[int, str] = {}
        created_artifacts: list[Path] = []
        if not dry:
            for idx, verdict in enumerate(verdicts):
                cand = verdict.candidate
                art_path, art_preview = self._write_artifact(
                    report.report_id, idx + 1, cand)
                if art_path is not None:
                    artifact_paths[idx] = art_path
                    artifact_previews[idx] = art_preview
                    created_artifacts.append(art_path)
                if verdict.verdict != "execute" and cand.action:
                    category = normalize_category(
                        cand.action.get("category", ""))
                    existing = self.state.find_pending(
                        category, cand.summary, cand.action or {})
                    if existing is not None:
                        decision_pids[idx] = int(existing["id"])
                    else:
                        pid = self.state.add_pending(
                            category=category,
                            summary=cand.summary,
                            action=cand.action,
                            evidence=cand.evidence_refs(),
                            deadline_ts=_deadline_of(
                                cand.evidence, tz=self._tz),
                        )
                        decision_pids[idx] = pid
                        newly_created_pids.append(pid)

        # Compose natural outreach prose and structured outreach_items.
        # State changes for verdicts (execution hand-back rows, delivered
        # log) happen only after delivery is assured.
        lines: list[str] = []
        outreach_items: list[dict] = []
        report_entries: list[dict] = []
        delivered_summaries: list[str] = []
        pending_verdicts: list[tuple[int, ActionVerdict]] = []
        execute_verdicts: list[tuple[ActionVerdict, dict]] = []
        for idx, verdict in enumerate(verdicts):
            cand = verdict.candidate
            art_path = artifact_paths.get(idx)
            art_preview = artifact_previews.get(idx, "")
            art_suffix = self._format_artifact_block(art_path, art_preview)
            art_meta = {
                "artifact_path": str(art_path) if art_path else None,
                "artifact_preview": art_preview or None,
            }
            if verdict.verdict == "execute":
                if cand.action:
                    if executor is not None:
                        if dry:
                            line = _format_line(
                                f"Would handle (dry run): {cand.summary}",
                                verdict.verified)
                            item_dict = {
                                "type": "execution_dry_run",
                                "summary": cand.summary,
                                "text": line,
                                "from_conversation": not verdict.verified,
                                **art_meta,
                            }
                            lines.append(line)
                            outreach_items.append(item_dict)
                            report_entries.append(
                                {"type": "static", "text": line,
                                 "item": item_dict})
                        else:
                            executor(cand)
                            report.executed.append(cand.summary)
                            line = _format_line(
                                f"Took care of this: {cand.summary}{art_suffix}",
                                verdict.verified)
                            item_dict = {
                                "type": "executed",
                                "summary": cand.summary,
                                "text": line,
                                "from_conversation": not verdict.verified,
                                **art_meta,
                            }
                            lines.append(line)
                            outreach_items.append(item_dict)
                            report_entries.append(
                                {"type": "static", "text": line,
                                 "item": item_dict})
                    else:
                        entry = {
                            "type": "execute",
                            "pending_id": None,
                            "summary": cand.summary,
                            "verified": verdict.verified,
                            "artifact_path": str(art_path) if art_path else None,
                            "artifact_preview": art_preview or None,
                        }
                        execute_verdicts.append((verdict, entry))
                        report_entries.append(entry)
                        if delivery_mode == "final_response":
                            line = _format_line(
                                f"Approved to run (not done yet): "
                                f"{cand.summary}{art_suffix}",
                                verdict.verified)
                        else:
                            line = _format_line(
                                f"Running now: {cand.summary}{art_suffix}",
                                verdict.verified)
                        lines.append(line)
                        outreach_items.append({
                            "type": "execution_pending",
                            "summary": cand.summary,
                            "text": line,
                            "from_conversation": not verdict.verified,
                            **art_meta,
                        })
                else:
                    delivered_summaries.append(cand.summary)
                    line = _format_line(
                        f"{cand.summary}{art_suffix}", verdict.verified)
                    item_dict = {
                        "type": ("prepared" if cand.kind == "prepared"
                                 else "info"),
                        "summary": cand.summary,
                        "text": line,
                        "from_conversation": not verdict.verified,
                        **art_meta,
                    }
                    lines.append(line)
                    outreach_items.append(item_dict)
                    report_entries.append(
                        {"type": "static", "text": line, "item": item_dict})
            else:
                if cand.action:
                    pending_verdicts.append((idx, verdict))
                    pid = decision_pids.get(idx)
                    body = _ask_if_needed(
                        cand.summary, "want me to go ahead with this?")
                    line = _format_line(f"{body}{art_suffix}", verdict.verified)
                    item_dict = {
                        "type": "decision",
                        "pending_id": pid,
                        "summary": cand.summary,
                        "text": line,
                        "from_conversation": not verdict.verified,
                        **art_meta,
                    }
                    lines.append(line)
                    outreach_items.append(item_dict)
                    report_entries.append(
                        {"type": "static", "text": line, "item": item_dict})
                else:
                    delivered_summaries.append(cand.summary)
                    body = _ask_if_needed(
                        cand.summary, "how would you like to handle this?")
                    line = _format_line(f"{body}{art_suffix}", verdict.verified)
                    item_dict = {
                        "type": "decision",
                        "pending_id": None,
                        "summary": cand.summary,
                        "text": line,
                        "from_conversation": not verdict.verified,
                        **art_meta,
                    }
                    lines.append(line)
                    outreach_items.append(item_dict)
                    report_entries.append(
                        {"type": "static", "text": line, "item": item_dict})

        # Issue #56: reminders (and first-surface items captured silently
        # by look-backs) plus one aggregated expiry note.
        fresh_pids = {pid for pid in decision_pids.values()
                      if pid is not None}
        reminders = [r for r in reminders
                     if r["entry"]["id"] not in fresh_pids]
        for rem in reminders:
            line = self._reminder_line(rem)
            is_first = bool(rem.get("first_surface"))
            item_dict = {
                "type": "decision" if is_first else "reminder",
                "pending_id": rem["entry"]["id"],
                "summary": rem["entry"]["summary"],
                "text": line,
                "first_surface": is_first,
                "from_conversation": not bool(rem["entry"].get("evidence")),
                "deadline": rem.get("when"),
            }
            lines.append(line)
            outreach_items.append(item_dict)
            report_entries.append(
                {"type": "static", "text": line, "item": item_dict})
        visible_expiries = [e for e in expiries if not e.get("silent")]
        if visible_expiries:
            line = self._expiry_line(visible_expiries)
            item_dict = {
                "type": "expired",
                "summary": line,
                "text": line,
                "expired_ids": [e["entry"]["id"] for e in visible_expiries],
            }
            lines.append(line)
            outreach_items.append(item_dict)
            report_entries.append(
                {"type": "static", "text": line, "item": item_dict})

        # Issue #73: mention permitted actions executed silently during a
        # background look-back once on the next scheduled check-in so they
        # don't happen invisibly.
        lookback_action_note_ids: list[int] = []
        blocked_action_note_ids: list[int] = []
        if window != "urgent":
            for note in self.state.list_lookback_notes(status="queued"):
                kind = note.get("kind")
                if kind not in ("executed", "execution_failed"):
                    continue
                if self.preferences.blocked_by(
                        f"{note.get('summary', '')} {note.get('detail', '')}"
                ) is not None:
                    blocked_action_note_ids.append(int(note["id"]))
                    continue
                summary = str(note.get("summary") or "")
                if kind == "executed":
                    line = (f"From our earlier chat, I went ahead and took "
                            f"care of this: {summary}")
                else:
                    line = (f"From our earlier chat, I tried to handle this "
                            f"but it didn't go through: {summary}")
                item_dict = {
                    "type": kind,
                    "summary": summary,
                    "text": line,
                    "from_conversation": True,
                }
                lines.append(line)
                outreach_items.append(item_dict)
                report_entries.append(
                    {"type": "static", "text": line, "item": item_dict})
                lookback_action_note_ids.append(int(note["id"]))

        # Issue #55: source health lines ride on scheduled looks only.
        # Issue #60: one-time coverage notes follow the same rules.
        health_lines: list[dict] = []
        coverage_lines: list[dict] = []
        if window != "urgent":
            coverage_lines = self._coverage_lines()
            for c in coverage_lines:
                item_dict = {
                    "type": "coverage",
                    "source": c["source"],
                    "summary": c["text"],
                    "text": c["text"],
                }
                lines.append(c["text"])
                outreach_items.append(item_dict)
                report_entries.append(
                    {"type": "static", "text": c["text"], "item": item_dict})
            health_lines = self._health_lines()
            for h in health_lines:
                item_dict = {
                    "type": "health",
                    "source": h["source"],
                    "health_type": h["type"],
                    "summary": h["text"],
                    "text": h["text"],
                }
                lines.append(h["text"])
                outreach_items.append(item_dict)
                report_entries.append(
                    {"type": "static", "text": h["text"], "item": item_dict})

        # Issue #54: one preference change per scheduled look. It rides
        # a message the look is sending anyway, never a tune-only ping,
        # and a parked proposal respects the low volume cap.
        tune: Optional[dict] = None
        if window != "urgent" and lines:
            tune = self._plan_tune()
            if tune and tune["mode"] == "park" \
                    and self.preferences.level == "low" \
                    and len(surviving) + len(reminders) >= LOW_LEVEL_CAP:
                tune = None
        if tune is not None:
            if tune["mode"] == "auto":
                line = (f"I'll bring up less about {tune['value']} going "
                        f"forward ({tune['signal']}) — just say undo if "
                        "you'd rather keep seeing it.")
                item_dict = {
                    "type": "tuned",
                    "summary": line,
                    "text": line,
                    "value": tune["value"],
                    "signal": tune["signal"],
                }
            else:
                question = self._tune_question(tune)
                pid = None
                if not dry:
                    pid = self.state.add_pending(
                        category="update_preference", summary=question,
                        action={"category": "update_preference",
                                "operation": tune["operation"],
                                "value": tune["value"],
                                "signal": tune["signal"],
                                "description": question})
                    newly_created_pids.append(pid)
                tune["id"] = pid
                line = question
                item_dict = {
                    "type": "decision",
                    "pending_id": pid,
                    "summary": question,
                    "text": line,
                    "from_conversation": False,
                }
            lines.append(line)
            outreach_items.append(item_dict)
            report_entries.append(
                {"type": "static", "text": line, "item": item_dict})

        delivered_ok = True
        if lines:
            report.text = "\n\n".join(lines)
            report.should_deliver = True
            report.outreach_items = outreach_items
            if delivery_mode == "final_response" and not dry:
                report.final_response = report.text
            else:
                delivered_ok = self.router.deliver(report.text)
        report.delivery_failed = not delivered_ok

        if not delivered_ok:
            # Issue #18: a failed delivery consumes nothing. Roll back
            # any newly created pending rows and artifacts.
            for pid in newly_created_pids:
                self.state.delete_pending(pid)
            for art_path in created_artifacts:
                try:
                    art_path.unlink()
                except OSError:
                    pass
            self.state.log("error", "delivery_failed",
                           f"window={window} report={report.report_id}")
            return report

        report.delivered = delivered_summaries
        report.health_notices = health_lines
        report.coverage_notes = [c["source"] for c in coverage_lines]
        report.tune = tune
        first_surface_rems = [r for r in reminders if r.get("first_surface")]
        repeat_rems = [r for r in reminders if not r.get("first_surface")]
        report.reminded = [r["entry"]["id"] for r in repeat_rems]
        report.expired = [e["entry"]["id"] for e in expiries]
        report.artifacts = [
            {
                "summary": verdicts[idx].candidate.summary,
                "path": str(path),
                "preview": artifact_previews.get(idx, ""),
            }
            for idx, path in sorted(artifact_paths.items())
        ]

        if dry:
            # Issue #11: a dry run reports what would happen and
            # changes no state whatsoever.
            report.decisions = (
                [None] * len(pending_verdicts)
                + [r["entry"]["id"] for r in first_surface_rems]
            )
            report.to_execute = [
                {"id": None, "summary": v.candidate.summary,
                 "action": v.candidate.action}
                for v, _entry in execute_verdicts]
            return report

        route = "cron_final_response" \
            if delivery_mode == "final_response" else self.router.route
        if tune is not None and tune["mode"] == "auto" \
                and self.prefs_file is not None:
            self.preferences = self.prefs_file.update(
                tune["operation"], tune["value"])
            tune["id"] = self.state.add_preference_change(
                tune["operation"], tune["value"], origin="auto",
                status="active", signal=tune["signal"])
            self.state.log("info", "preference_tuned",
                           f"#{tune['id']} less about {tune['value']!r}: "
                           f"{tune['signal']}")
        elif tune is not None and tune.get("id") is not None:
            report.decisions.append(tune["id"])
        for c in coverage_lines:
            self.state.mark_coverage_announced(c["source"])
        for rem in first_surface_rems:
            self.state.mark_pending_surfaced(
                rem["entry"]["id"], deadline_ts=rem["deadline"])
            report.decisions.append(rem["entry"]["id"])
        for rem in repeat_rems:
            self.state.mark_pending_reminded(
                rem["entry"]["id"], deadline_ts=rem["deadline"])
        for exp in expiries:
            if self.state.expire_pending(exp["entry"]["id"], exp["reason"]):
                self.state.log(
                    "info", "pending_expired",
                    f"#{exp['entry']['id']} ({exp['reason']}): "
                    f"{exp['entry']['summary']}")
        for h in health_lines:
            if h["type"] == "notice":
                self.state.mark_health_notified(h["source"])
            else:
                self.state.clear_health_outage(h["source"])
        for verdict in verdicts:
            self.state.record_delivered(
                verdict.candidate.kind, verdict.candidate.summary,
                route, verdict.candidate.evidence_refs(),
                topic=verdict.candidate.topic)
        for idx, _verdict in pending_verdicts:
            report.decisions.append(decision_pids[idx])
        for verdict, entry in execute_verdicts:
            cand = verdict.candidate
            category = normalize_category(
                cand.action.get("category", "")) if cand.action else ""
            pid = self.state.add_pending(
                category=category, summary=cand.summary,
                action=cand.action, evidence=cand.evidence_refs())
            self.state.transition_pending_status(pid, "pending", "approved")
            entry["pending_id"] = pid
            report.to_execute.append(
                {"id": pid, "summary": cand.summary, "action": cand.action})
        if delivery_mode == "final_response" and report_entries:
            self.state.save_report(report.report_id, window, report_entries)

        # Bookkeeping differs for the urgent lane (issue #35): urgent
        # marks ONLY evidence items of delivered/decision/executed
        # candidates in seen_items (so they aren't repeated next look),
        # leaves non-urgent items unseen and watermarks untouched, and
        # marks all briefed items in urgent_seen so empty ticks stay quiet.
        if window == "urgent":
            urgent_delivered_keys = {
                i.dedupe_key
                for v in verdicts
                for i in v.candidate.evidence
            }
            for item in items:
                self.state.mark_urgent_seen(item)
                if item.dedupe_key in urgent_delivered_keys:
                    self.state.mark_seen(item)
        else:
            delivered_keys = {
                i.dedupe_key
                for v in verdicts
                for i in v.candidate.evidence
            }
            capped_only_items = [
                i for i in capped_items if i.dedupe_key not in delivered_keys
            ]
            capped_keys = {i.dedupe_key for i in capped_only_items}
            for item in items:
                if item.dedupe_key not in capped_keys:
                    self.state.mark_seen(item)
            for name, ts in watermarks.items():
                self.state.set_watermark(name, ts)
            for item in capped_only_items:
                self.state.rewind_watermark(item.source, item.timestamp - 1e-3)
            for u_item, occ_start in upcoming_pairs:
                if u_item.dedupe_key not in capped_keys:
                    self.state.mark_upcoming_seen(u_item.dedupe_key, occ_start)
            delivered_sessions = {
                v.candidate.session_id
                for v in verdicts
                if v.candidate.session_id
            }
            delivered_note_keys = {
                (v.candidate.session_id,
                 " ".join(v.candidate.summary.lower().split()))
                for v in verdicts
                if v.candidate.session_id
            }
            capped_only_sessions = capped_sessions - delivered_sessions
            capped_only_notes = capped_note_keys - delivered_note_keys

            def _note_capped(note: dict) -> bool:
                sid = str(note.get("session_id") or "")
                norm = " ".join(str(note.get("summary") or "").lower().split())
                return ((sid, norm) in capped_only_notes
                        or sid in capped_only_sessions)

            consumed_note_ids = [
                c["id"] for c in carry_forwards
                if c.get("id") is not None and not _note_capped(c)
            ] + lookback_action_note_ids + blocked_action_note_ids
            if consumed_note_ids:
                self.state.mark_lookback_notes_consumed(consumed_note_ids)
            self._apply_held_plan(held_plan)

        # Record structured activity log entry (issue #39).
        self.state.record_look_history(report.report_id, window, {
            "delivered": list(report.delivered),
            "executed": list(report.executed),
            "execute_action_ids": [a["id"] for a in report.to_execute
                                   if a.get("id") is not None],
            "decision_ids": [pid for pid in report.decisions
                             if pid is not None],
            "captured": list(report.captured),
            "dropped": report.dropped,
            "rejected": report.rejected,
            "held": report.held,
            "blocked_topics": list(report.blocked_topics),
            "capped_by_level": report.capped_by_level,
            "health_notices": [h["text"] for h in report.health_notices],
            "merged": list(report.merged),
            "tune": report.tune,
            "deprioritized": report.deprioritized,
            "coverage_notes": list(report.coverage_notes),
            "reminded_ids": list(report.reminded),
            "expired_ids": list(report.expired),
        })
        self.state.log(
            "info", "look_completed",
            f"report={report.report_id} window={window} "
            f"delivered={len(report.delivered)} "
            f"decisions={len(report.decisions)}")
        return report

    def _finish_silent_lookback(self, report: LookReport,
                                verdicts: list[ActionVerdict],
                                executor: Optional[Callable],
                                lookback_ids: list[str],
                                dry: bool) -> LookReport:
        """Silent background capture for finished conversations.

        Never posts to any chat or channel (final_response stays [SILENT]).
        Permitted actions execute quietly (or hand back in execute_actions),
        parked decisions are stored with awaiting_first_surface=1 so the
        next scheduled look presents them naturally, and non-action
        carry-forwards are queued in lookback_notes for the next scheduled
        look to review alongside live sources.
        """
        report.should_deliver = False
        report.text = ""
        report.final_response = "[SILENT]"
        report.outreach_items = []
        for idx, verdict in enumerate(verdicts):
            cand = verdict.candidate
            if verdict.verdict == "execute" and cand.action:
                if executor is not None:
                    if not dry:
                        executor(cand)
                        report.executed.append(cand.summary)
                        # Issue #73: queue a one-time notice so the next
                        # scheduled check-in mentions the action taken.
                        self.state.add_lookback_note(
                            session_id=cand.session_id or "",
                            kind="executed",
                            summary=cand.summary,
                            detail=cand.detail,
                            topic=cand.topic,
                        )
                else:
                    if dry:
                        report.to_execute.append({
                            "id": None, "summary": cand.summary,
                            "action": cand.action})
                    else:
                        category = normalize_category(
                            cand.action.get("category", ""))
                        pid = self.state.add_pending(
                            category=category, summary=cand.summary,
                            action=cand.action, evidence=cand.evidence_refs(),
                            awaiting_first_surface=True)
                        self.state.transition_pending_status(
                            pid, "pending", "approved")
                        report.to_execute.append({
                            "id": pid, "summary": cand.summary,
                            "action": cand.action})
            elif verdict.verdict != "execute" and cand.action:
                report.captured.append(cand.summary)
                if dry:
                    report.decisions.append(None)
                else:
                    category = normalize_category(
                        cand.action.get("category", ""))
                    existing = self.state.find_pending(
                        category, cand.summary, cand.action or {})
                    if existing is not None:
                        report.decisions.append(int(existing["id"]))
                    else:
                        pid = self.state.add_pending(
                            category=category,
                            summary=cand.summary,
                            action=cand.action,
                            evidence=cand.evidence_refs(),
                            deadline_ts=_deadline_of(
                                cand.evidence, tz=self._tz),
                            awaiting_first_surface=True,
                        )
                        report.decisions.append(pid)
            else:
                report.captured.append(cand.summary)
                if not dry:
                    self.state.add_lookback_note(
                        session_id=cand.session_id or "",
                        kind=cand.kind,
                        summary=cand.summary,
                        detail=cand.detail,
                        topic=cand.topic,
                    )

        if dry:
            return report

        for session_id in lookback_ids:
            self.state.mark_lookback_done(session_id)
        self.state.record_look_history(report.report_id, "lookback", {
            "delivered": [],
            "executed": list(report.executed),
            "execute_action_ids": [a["id"] for a in report.to_execute
                                   if a.get("id") is not None],
            "decision_ids": [pid for pid in report.decisions
                             if pid is not None],
            "captured": list(report.captured),
            "dropped": report.dropped,
            "rejected": report.rejected,
            "held": report.held,
            "blocked_topics": list(report.blocked_topics),
            "capped_by_level": report.capped_by_level,
            "health_notices": [],
            "merged": list(report.merged),
            "tune": None,
            "deprioritized": report.deprioritized,
            "coverage_notes": [],
            "reminded_ids": [],
            "expired_ids": [],
        })
        self.state.log(
            "info", "lookback_captured",
            f"report={report.report_id} captured={len(report.captured)} "
            f"decisions={len(report.decisions)} "
            f"execute={len(report.to_execute)}")
        return report

    def finalize_report(self, report_id: str) -> dict:
        """Build outreach_items and natural final_response for a scheduled
        look from the actual post-execution statuses of its permitted
        actions (issue #27)."""
        stored = self.state.get_report(report_id)
        if stored is None:
            raise ValueError(
                f"report {report_id!r} is unknown or expired")
        window = stored["window"]
        lines: list[str] = []
        outreach_items: list[dict] = []
        actions: list[dict] = []
        for entry in stored.get("entries", []):
            if entry.get("type") == "execute":
                pid = entry.get("pending_id")
                summary = str(entry.get("summary", ""))
                verified = bool(entry.get("verified", True))
                row = self.state.get_pending(int(pid)) \
                    if pid is not None else None
                status = row["status"] if row is not None else "unknown"
                actions.append({"id": pid, "status": status})
                if status == "done":
                    line = f"Took care of this: {summary}"
                    item_type = "executed"
                elif status == "failed":
                    line = (f"Tried to handle this, but it didn't go "
                            f"through: {summary}")
                    item_type = "execution_failed"
                else:
                    line = f"Approved to run (not done yet): {summary}"
                    item_type = "execution_pending"
                art = entry.get("artifact_path")
                art_preview = str(entry.get("artifact_preview") or "")
                if art:
                    line += self._format_artifact_block(
                        Path(art), art_preview)
                formatted = _format_line(line, verified)
                lines.append(formatted)
                outreach_items.append({
                    "type": item_type,
                    "pending_id": pid,
                    "summary": summary,
                    "text": formatted,
                    "from_conversation": not verified,
                    "artifact_path": art,
                    "artifact_preview": art_preview or None,
                })
            else:
                text_line = str(entry.get("text", ""))
                lines.append(text_line)
                item = entry.get("item")
                if isinstance(item, dict):
                    outreach_items.append(item)
                else:
                    outreach_items.append({
                        "type": "info", "summary": text_line,
                        "text": text_line})
        if lines:
            text = "\n\n".join(lines)
            final_response = text
            should_deliver = True
        else:
            text = ""
            final_response = "[SILENT]"
            should_deliver = False
        return {
            "report_id": report_id,
            "window": window,
            "should_deliver": should_deliver,
            "outreach_items": outreach_items,
            "text": text,
            "final_response": final_response,
            "actions": actions,
        }

    # -- entry points ---------------------------------------------------------

    def run_look(self, window: str, judge: Optional[Judge] = None,
                 executor: Optional[Callable] = None) -> LookReport:
        if self.preferences.is_paused():
            self.state.log("info", "look_skipped_paused", f"window={window}")
            return LookReport(window=window, paused=True)
        if self._day_excluded(window):
            self._log_day_skip(window)
            return LookReport(window=window, paused=True,
                              deferred_day_rule=True)
        if self._is_quiet_for(window):
            self.state.log("info", "look_deferred_quiet_hours",
                           f"window={window}")
            return LookReport(window=window, paused=True,
                              deferred_quiet_hours=True)
        if window == "lookback":
            items, watermarks = [], {}
            upcoming_pairs: list[tuple[Item, float]] = []
        elif window == "urgent":
            items, _wm, _ok = self._poll_new(urgent=True)
            watermarks = {}
            upcoming_pairs = []
        else:
            health: dict = {}
            items, watermarks, _ok = self._poll_new(health=health)
            upcoming_pairs = self._poll_upcoming(window, health=health)
            self._record_health(health)
        upcoming_items = [it for it, _occ in upcoming_pairs]
        brief = self.build_brief(window, items, upcoming_items=upcoming_items)
        lookback_ids = [e["session_id"] for e in brief.get("lookbacks", [])]
        carry_forwards = list(brief.get("carry_forwards") or [])
        candidates: list[Candidate] = []
        invalid = 0
        if judge is not None and (items or upcoming_items or lookback_ids
                                  or carry_forwards):
            try:
                raw = judge(brief) or []
            except Exception as exc:
                self.state.log("error", "judge_failed", str(exc))
                raw = []
            items_by_key = {i.dedupe_key: i for i in upcoming_items}
            items_by_key.update({i.dedupe_key: i for i in items})
            candidates, invalid = self._parse_candidates(raw, items_by_key)
        return self._finish(window, items, watermarks, candidates,
                            judge=judge, executor=executor,
                            lookback_ids=lookback_ids,
                            invalid_candidates=invalid,
                            upcoming_pairs=upcoming_pairs,
                            carry_forwards=carry_forwards)

    def submit_candidates(self, window: str, candidate_dicts: list[dict],
                          brief_id: Optional[str] = None,
                          judge: Optional[Judge] = None,
                          delivery_mode: str = "router") -> LookReport:
        # A pause or quiet window set after the brief was collected still
        # stops delivery (issues #10, #36), and the brief stays unconsumed.
        if self.preferences.is_paused():
            self.state.log("info", "submit_skipped_paused",
                           f"window={window}")
            return LookReport(window=window, paused=True,
                              brief_id=brief_id)
        if self._day_excluded(window):
            self._log_day_skip(window)
            return LookReport(window=window, paused=True,
                              deferred_day_rule=True, brief_id=brief_id)
        if self._is_quiet_for(window):
            self.state.log("info", "look_deferred_quiet_hours",
                           f"window={window}")
            return LookReport(window=window, paused=True,
                              deferred_quiet_hours=True,
                              brief_id=brief_id)
        resolved_id = brief_id or self._window_briefs.get(window)
        if resolved_id is None:
            raise ValueError(
                f"no brief has been collected for window {window!r}; "
                "call collect_brief first")
        stored = self.state.get_brief(resolved_id)
        if stored is None:
            raise ValueError(
                f"brief {resolved_id} is unknown or expired; "
                "collect a fresh brief")
        items = [Item.from_dict(d) for d in stored["items"]]
        upcoming_pairs = [
            (Item.from_dict(u["item"]), float(u["occurrence_start"]))
            for u in stored.get("upcoming") or []
        ]
        watermarks = {k: float(v)
                      for k, v in stored["watermarks"].items()}
        lookback_ids = list(stored["lookback_ids"])
        carry_forwards = list(stored.get("carry_forwards") or [])
        # Parse before consuming anything: a malformed candidate must
        # not destroy the brief or abort the batch (issue #25).
        items_by_key = {it.dedupe_key: it for it, _occ in upcoming_pairs}
        items_by_key.update({i.dedupe_key: i for i in items})
        candidates, invalid = self._parse_candidates(
            candidate_dicts, items_by_key)
        self.state.delete_brief(resolved_id)
        if self._window_briefs.get(window) == resolved_id:
            del self._window_briefs[window]
        report = self._finish(window, items, watermarks, candidates,
                              judge=judge, delivery_mode=delivery_mode,
                              lookback_ids=lookback_ids,
                              invalid_candidates=invalid,
                              upcoming_pairs=upcoming_pairs,
                              carry_forwards=carry_forwards)
        report.brief_id = resolved_id
        if report.changed and not report.dry_run:
            # Issue #6: the brief above is consumed, but changed
            # candidates are only useful if the session can resubmit
            # them once against the fresh facts. Park those fresh
            # items in a one-shot follow-up brief; the resubmission
            # resolves its evidence against them and consumes it the
            # same way. Watermarks stay empty: nothing new was polled.
            fresh_items: list[Item] = []
            seen_keys: set = set()
            for _cand, fresh in report.changed:
                for item in fresh:
                    if item.dedupe_key not in seen_keys:
                        seen_keys.add(item.dedupe_key)
                        fresh_items.append(item)
            follow_id = uuid.uuid4().hex
            self.state.save_brief(
                follow_id, window,
                [i.to_dict() for i in fresh_items], {}, lookback_ids)
            self._window_briefs[window] = follow_id
            report.follow_up_brief_id = follow_id
        return report
