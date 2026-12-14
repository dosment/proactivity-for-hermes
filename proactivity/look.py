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

import time
import uuid
from dataclasses import dataclass, field
from typing import Callable, Optional

from .adapters.base import Item, SourceAdapter
from .delivery import DeliveryRouter
from .gates import (ActionVerdict, Candidate, Judge, PermissionsGate,
                    VerificationGate, VerifiedCandidate, normalize_category)
from .preferences import Preferences
from .state import StateStore

LOOKBACK_NOTE = (
    "These are finished conversations, not source items. Read each "
    "one with session_search (pass the session_id) before judging it. "
    "Candidates from a look-back cite the session_id in their "
    "session_id field and carry no source evidence; they are "
    "delivered labelled as conversation notes, not source-verified "
    "facts."
)


def _format_line(line: str, verified: bool) -> str:
    """Prefix unverified look-back items so delivered text visibly
    distinguishes conversation notes from source-verified facts
    (issue #28)."""
    if verified:
        return line
    return f"From our conversation (unverified): {line}"


@dataclass
class LookReport:
    window: str
    paused: bool = False
    items_briefed: int = 0
    candidates: int = 0
    delivered: list = field(default_factory=list)   # summaries delivered
    decisions: list = field(default_factory=list)   # pending ids delivered
    executed: list = field(default_factory=list)    # summaries executed
    # Permitted actions handed back to the agent session to run and
    # confirm (issue #4): {"id", "summary", "action"} dicts.
    to_execute: list = field(default_factory=list)
    dropped: int = 0
    rejected: int = 0          # refused on evidence grounds (issue #5)
    invalid_candidates: int = 0  # malformed dicts skipped (issue #25)
    held: int = 0
    blocked_by_preferences: int = 0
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
    report_id: str = ""
    text: str = ""                                  # composed message
    # What a cron session must return verbatim as its final response:
    # the composed message, or [SILENT] when there is nothing to send.
    final_response: str = "[SILENT]"

    def to_dict(self) -> dict:
        return {
            "window": self.window,
            "report_id": self.report_id,
            "brief_id": self.brief_id,
            "follow_up_brief_id": self.follow_up_brief_id,
            "paused": self.paused,
            "items_briefed": self.items_briefed,
            "candidates": self.candidates,
            "delivered": self.delivered,
            "decisions": self.decisions,
            "executed": self.executed,
            "execute_actions": self.to_execute,
            "dropped": self.dropped,
            "rejected": self.rejected,
            "invalid_candidates": self.invalid_candidates,
            "held": self.held,
            "blocked_by_preferences": self.blocked_by_preferences,
            "changed": [
                {"candidate": cand.to_dict(),
                 "fresh_items": [i.to_dict() for i in fresh]}
                for cand, fresh in self.changed],
            "delivery_failed": self.delivery_failed,
            "dry_run": self.dry_run,
            "text": self.text,
            "final_response": self.final_response,
        }


class LookEngine:
    def __init__(self, state: StateStore, adapters: dict[str, SourceAdapter],
                 preferences: Preferences, router: DeliveryRouter,
                 idle_delay_seconds: float = 1800.0,
                 held_max_attempts: int = 3):
        self.state = state
        self.adapters = adapters
        self.preferences = preferences
        self.router = router
        self.idle_delay_seconds = idle_delay_seconds
        self.held_max_attempts = held_max_attempts
        # window -> brief_id, a convenience so submit can find the
        # persisted brief when the caller does not pass the id.
        self._window_briefs: dict[str, str] = {}

    # -- polling ------------------------------------------------------------

    def _poll_new(self) -> tuple[list[Item], dict[str, float], list[str]]:
        """Returns (new_items, new_watermarks, ok_adapters).

        Any adapter exception is contained per adapter (issue #9): one
        broken source never takes down the whole look.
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
                continue
            ok.append(name)
            if polled:
                # Clamp to now: a future-skewed item must not push the
                # watermark past items created later (issue #25).
                watermarks[name] = max(
                    watermark,
                    min(max(i.timestamp for i in polled), now))
            for item in polled:
                if self.state.is_new_or_changed(
                        item.dedupe_key, item.content_hash()):
                    items.append(item)
        return items, watermarks, ok

    # -- brief ----------------------------------------------------------------

    def build_brief(self, window: str, items: list[Item]) -> dict:
        brief = {
            "window": window,
            "items": [i.to_dict() for i in items],
            "preferences": {
                "tell_about": self.preferences.tell_about,
                "never_about": self.preferences.never_about,
                "windows": self.preferences.windows,
                "permits": sorted(self.preferences.permits),
            },
        }
        if window == "lookback":
            brief["lookbacks"] = self.state.due_lookbacks(
                time.time(), self.idle_delay_seconds)
            brief["lookback_note"] = LOOKBACK_NOTE
        return brief

    def collect_brief(self, window: str) -> dict:
        if window == "lookback":
            # Issue #2: the look-back reviews conversations only. It
            # must not consume source items the scheduled looks need.
            items, watermarks = [], {}
        else:
            items, watermarks, _ok = self._poll_new()
        brief = self.build_brief(window, items)
        brief_id = uuid.uuid4().hex
        lookback_ids = [e["session_id"] for e in brief.get("lookbacks", [])]
        self.state.save_brief(
            brief_id, window, [i.to_dict() for i in items],
            watermarks, lookback_ids)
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
        for row, outcome in plan:
            if outcome == "delete":
                self.state.delete_held(row["id"])
            elif outcome == "held":
                attempts = int(row["attempts"]) + 1
                if attempts >= self.held_max_attempts:
                    self.state.delete_held(row["id"])
                    expired_rows.append(row)
                    self.state.log(
                        "info", "held_candidate_expired",
                        f"held #{row['id']} expired after {attempts} "
                        "attempts")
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

    # -- shared tail ------------------------------------------------------------

    def _finish(self, window: str, items: list[Item],
                watermarks: dict[str, float], candidates: list[Candidate],
                judge: Optional[Judge] = None,
                executor: Optional[Callable] = None,
                delivery_mode: str = "router",
                lookback_ids: Optional[list] = None,
                invalid_candidates: int = 0) -> LookReport:
        dry = self.router.dry_run
        report = LookReport(window=window, items_briefed=len(items),
                            candidates=len(candidates),
                            dry_run=dry,
                            invalid_candidates=invalid_candidates)
        report.report_id = uuid.uuid4().hex[:12]
        context = {"window": window,
                   "lookback_ids": set(lookback_ids or [])}

        # Preferences enforcement: never-surface topics die here, in code,
        # regardless of what the model proposed.
        visible: list[Candidate] = []
        for cand in candidates:
            if self.preferences.is_blocked(self._block_text(cand)):
                report.blocked_by_preferences += 1
            else:
                visible.append(cand)

        gate = VerificationGate(self.adapters)
        outcome = gate.check(visible, judge=judge, context=context)
        report.dropped = len(outcome.dropped)
        report.rejected = len(outcome.rejected)
        report.changed = list(outcome.changed)
        for cand in outcome.rejected:
            self.state.log("info", "candidate_rejected",
                           f"window={window}: {cand.summary}")

        # Held candidates from earlier looks get re-verified too.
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
                if self.preferences.is_blocked(
                        self._block_text(vc.candidate)):
                    report.blocked_by_preferences += 1
                else:
                    kept.append(vc)
            return kept

        passed_now = unblocked(outcome.passed)
        held_passed = unblocked(held_passed)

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
            passed_now + held_passed, executor=executor, persist=False)

        # Compose the message and the tentative outcome lists. State
        # changes for verdicts (pending rows, execution hand-back rows,
        # delivered log) happen only after delivery is assured.
        lines: list[str] = []
        report_entries: list[dict] = []
        delivered_summaries: list[str] = []
        pending_verdicts: list[ActionVerdict] = []
        execute_verdicts: list[tuple[ActionVerdict, dict]] = []
        for verdict in verdicts:
            cand = verdict.candidate
            if verdict.verdict == "execute":
                if cand.action:
                    if executor is not None:
                        if dry:
                            # Issue #11: a dry run performs nothing.
                            # The gate was called with persist=False,
                            # so the executor has not run; do not run
                            # it here either, and do not claim "Done".
                            line = _format_line(
                                f"Would run: {cand.summary} "
                                "(dry run; nothing was executed)",
                                verdict.verified)
                            lines.append(line)
                            report_entries.append(
                                {"type": "static", "text": line})
                        else:
                            # Code-driven path: the gate rendered the
                            # verdict only (persist=False), so the
                            # executor runs here, before delivery,
                            # because its output may be the content.
                            executor(cand)
                            report.executed.append(cand.summary)
                            line = _format_line(
                                f"Done: {cand.summary}", verdict.verified)
                            lines.append(line)
                            report_entries.append(
                                {"type": "static", "text": line})
                    else:
                        entry = {
                            "type": "execute",
                            "pending_id": None,
                            "summary": cand.summary,
                            "verified": verdict.verified,
                        }
                        execute_verdicts.append((verdict, entry))
                        report_entries.append(entry)
                        if delivery_mode == "final_response":
                            # Issue #27: nothing has executed yet at
                            # submit time. Never claim "Done" before
                            # the session runs the action and confirms
                            # via proactivity_resolve_pending +
                            # proactivity_finalize_report.
                            line = _format_line(
                                f"Approved, not yet run: {cand.summary} "
                                "(permitted category; not confirmed done)",
                                verdict.verified)
                        else:
                            line = _format_line(
                                f"Approved to run: {cand.summary} "
                                "(permitted category; the session runs it "
                                "and confirms)",
                                verdict.verified)
                        lines.append(line)
                else:
                    delivered_summaries.append(cand.summary)
                    line = _format_line(cand.summary, verdict.verified)
                    lines.append(line)
                    report_entries.append({"type": "static", "text": line})
            else:
                if cand.action:
                    pending_verdicts.append(verdict)
                    line = _format_line(
                        f"Decision needed: {cand.summary} "
                        "(reply to approve or decline)",
                        verdict.verified)
                    lines.append(line)
                    report_entries.append({"type": "static", "text": line})
                else:
                    delivered_summaries.append(cand.summary)
                    line = _format_line(
                        f"Decision needed: {cand.summary}", verdict.verified)
                    lines.append(line)
                    report_entries.append({"type": "static", "text": line})

        delivered_ok = True
        if lines:
            header = f"Proactivity {window} look:"
            report.text = "\n".join([header] + [f"- {l}" for l in lines])
            if delivery_mode == "final_response" and not dry:
                # Scheduled look: ctx.post_message has no conversation
                # to post into from a cron run, so the cron session
                # returns this text as its final response and Hermes
                # delivers it to the job's target. Record it as
                # delivered on that basis; the alternative silently
                # loses the message. The report id is logged so a
                # mismatch between report and delivery can be traced
                # (issue #12).
                report.final_response = report.text
            else:
                delivered_ok = self.router.deliver(report.text)
        report.delivery_failed = not delivered_ok

        if not delivered_ok:
            # Issue #18: a failed delivery consumes nothing. No items
            # marked seen, no watermark movement, no look-backs done,
            # no pending rows, no execution hand-backs.
            self.state.log("error", "delivery_failed",
                           f"window={window} report={report.report_id}")
            return report

        report.delivered = delivered_summaries

        if dry:
            # Issue #11: a dry run reports what would happen and
            # changes no state whatsoever.
            report.decisions = [None] * len(pending_verdicts)
            report.to_execute = [
                {"id": None, "summary": v.candidate.summary,
                 "action": v.candidate.action}
                for v, _entry in execute_verdicts]
            return report

        route = "cron_final_response" \
            if delivery_mode == "final_response" else self.router.route
        for verdict in verdicts:
            self.state.record_delivered(
                verdict.candidate.kind, verdict.candidate.summary,
                route, verdict.candidate.evidence_refs())
        for verdict in pending_verdicts:
            report.decisions.append(permits._persist_pending(
                verdict.candidate))
        for verdict, entry in execute_verdicts:
            cand = verdict.candidate
            category = normalize_category(
                cand.action.get("category", "")) if cand.action else ""
            pid = self.state.add_pending(
                category=category, summary=cand.summary,
                action=cand.action, evidence=cand.evidence_refs())
            # Pre-approved by the permit list; the session executes it
            # and closes it with decision "done" or "failed" (issues #4, #27).
            self.state.transition_pending_status(pid, "pending", "approved")
            entry["pending_id"] = pid
            report.to_execute.append(
                {"id": pid, "summary": cand.summary, "action": cand.action})
        if delivery_mode == "final_response" and report_entries:
            self.state.save_report(report.report_id, window, report_entries)

        # Bookkeeping: briefed items are marked seen and watermarks
        # advance. While a candidate is held its retry rides on the
        # held_candidates row; if the hold later expires, _apply_held_plan
        # unmarks its evidence and rewinds the source watermark so it can
        # resurface once the source recovers (issue #29).
        for item in items:
            self.state.mark_seen(item)
        for name, ts in watermarks.items():
            self.state.set_watermark(name, ts)
        if window == "lookback":
            for session_id in lookback_ids or []:
                self.state.mark_lookback_done(session_id)
        self._apply_held_plan(held_plan)
        self.state.log(
            "info", "look_completed",
            f"report={report.report_id} window={window} "
            f"delivered={len(report.delivered)} "
            f"decisions={len(report.decisions)}")
        return report

    def finalize_report(self, report_id: str) -> dict:
        """Build final_response for a scheduled look from the actual
        post-execution statuses of its permitted actions (issue #27)."""
        stored = self.state.get_report(report_id)
        if stored is None:
            raise ValueError(
                f"report {report_id!r} is unknown or expired")
        window = stored["window"]
        lines: list[str] = []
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
                    line = (f"Done: {summary} "
                            "(run under your standing permit)")
                elif status == "failed":
                    line = (f"Could not run: {summary} "
                            "(permitted action failed)")
                else:
                    line = (f"Approved, not yet run: {summary} "
                            "(permitted category; not confirmed done)")
                lines.append(_format_line(line, verified))
            else:
                lines.append(str(entry.get("text", "")))
        if lines:
            header = f"Proactivity {window} look:"
            text = "\n".join([header] + [f"- {l}" for l in lines])
            final_response = text
        else:
            text = ""
            final_response = "[SILENT]"
        return {
            "report_id": report_id,
            "window": window,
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
        if window == "lookback":
            items, watermarks = [], {}
        else:
            items, watermarks, _ok = self._poll_new()
        brief = self.build_brief(window, items)
        lookback_ids = [e["session_id"] for e in brief.get("lookbacks", [])]
        candidates: list[Candidate] = []
        invalid = 0
        if judge is not None and (items or lookback_ids):
            try:
                raw = judge(brief) or []
            except Exception as exc:
                self.state.log("error", "judge_failed", str(exc))
                raw = []
            items_by_key = {i.dedupe_key: i for i in items}
            candidates, invalid = self._parse_candidates(raw, items_by_key)
        return self._finish(window, items, watermarks, candidates,
                            judge=judge, executor=executor,
                            lookback_ids=lookback_ids,
                            invalid_candidates=invalid)

    def submit_candidates(self, window: str, candidate_dicts: list[dict],
                          brief_id: Optional[str] = None,
                          judge: Optional[Judge] = None,
                          delivery_mode: str = "router") -> LookReport:
        # A pause set after the brief was collected still stops the
        # delivery (issue #10), and the brief stays unconsumed.
        if self.preferences.is_paused():
            self.state.log("info", "submit_skipped_paused",
                           f"window={window}")
            return LookReport(window=window, paused=True,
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
        watermarks = {k: float(v)
                      for k, v in stored["watermarks"].items()}
        lookback_ids = list(stored["lookback_ids"])
        # Parse before consuming anything: a malformed candidate must
        # not destroy the brief or abort the batch (issue #25).
        items_by_key = {i.dedupe_key: i for i in items}
        candidates, invalid = self._parse_candidates(
            candidate_dicts, items_by_key)
        self.state.delete_brief(resolved_id)
        if self._window_briefs.get(window) == resolved_id:
            del self._window_briefs[window]
        report = self._finish(window, items, watermarks, candidates,
                              judge=judge, delivery_mode=delivery_mode,
                              lookback_ids=lookback_ids,
                              invalid_candidates=invalid)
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
