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

Bookkeeping rules from the design:
  * A watermark advances only for adapters that polled successfully,
    and only after the look finished processing their items.
  * An adapter seen for the first time is baselined at "now" so a fresh
    install is not flooded with history.
  * Adapter failures are logged, never delivered as content.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Callable, Optional

from .adapters.base import Item, SourceAdapter, SourceUnavailable
from .delivery import DeliveryRouter
from .gates import (ActionVerdict, Candidate, Judge, PermissionsGate,
                    VerificationGate)
from .preferences import Preferences
from .state import StateStore


@dataclass
class LookReport:
    window: str
    paused: bool = False
    items_briefed: int = 0
    candidates: int = 0
    delivered: list = field(default_factory=list)   # summaries delivered
    decisions: list = field(default_factory=list)   # pending ids delivered
    executed: list = field(default_factory=list)    # summaries executed
    dropped: int = 0
    held: int = 0
    blocked_by_preferences: int = 0
    delivery_failed: bool = False
    dry_run: bool = False
    text: str = ""                                  # composed message
    # What a cron session must return verbatim as its final response:
    # the composed message, or [SILENT] when there is nothing to send.
    final_response: str = "[SILENT]"

    def to_dict(self) -> dict:
        return {
            "window": self.window,
            "paused": self.paused,
            "items_briefed": self.items_briefed,
            "candidates": self.candidates,
            "delivered": self.delivered,
            "decisions": self.decisions,
            "executed": self.executed,
            "dropped": self.dropped,
            "held": self.held,
            "blocked_by_preferences": self.blocked_by_preferences,
            "delivery_failed": self.delivery_failed,
            "dry_run": self.dry_run,
            "text": self.text,
            "final_response": self.final_response,
        }


class LookEngine:
    def __init__(self, state: StateStore, adapters: dict[str, SourceAdapter],
                 preferences: Preferences, router: DeliveryRouter,
                 idle_delay_seconds: float = 1800.0):
        self.state = state
        self.adapters = adapters
        self.preferences = preferences
        self.router = router
        self.idle_delay_seconds = idle_delay_seconds
        self._brief_cache: dict[str, tuple] = {}

    # -- polling ------------------------------------------------------------

    def _poll_new(self) -> tuple[list[Item], dict[str, float], list[str]]:
        """Returns (new_items, new_watermarks, ok_adapters)."""
        items: list[Item] = []
        watermarks: dict[str, float] = {}
        ok: list[str] = []
        for name, adapter in self.adapters.items():
            watermark = self.state.get_watermark(name)
            if watermark is None:
                # First sight of this adapter: baseline at now.
                self.state.set_watermark(name, time.time())
                ok.append(name)
                continue
            try:
                polled = adapter.poll(watermark)
            except SourceUnavailable as exc:
                self.state.log("error", "adapter_poll_failed",
                               f"{name}: {exc}")
                continue
            ok.append(name)
            watermarks[name] = max(
                [watermark] + [i.timestamp for i in polled])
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
                "permits": sorted(self.preferences.permits),
            },
        }
        if window == "lookback":
            brief["lookbacks"] = self.state.due_lookbacks(
                time.time(), self.idle_delay_seconds)
        return brief

    def collect_brief(self, window: str) -> dict:
        items, watermarks, _ok = self._poll_new()
        self._brief_cache[window] = (items, watermarks)
        return self.build_brief(window, items)

    # -- shared tail ------------------------------------------------------------

    def _finish(self, window: str, items: list[Item],
                watermarks: dict[str, float], candidates: list[Candidate],
                judge: Optional[Judge] = None,
                executor: Optional[Callable] = None,
                delivery_mode: str = "router") -> LookReport:
        report = LookReport(window=window, items_briefed=len(items),
                            candidates=len(candidates),
                            dry_run=self.router.dry_run)
        # Preferences enforcement: never-surface topics die here, in code,
        # regardless of what the model proposed.
        visible: list[Candidate] = []
        for cand in candidates:
            text = f"{cand.summary} {cand.detail}"
            if self.preferences.is_blocked(text):
                report.blocked_by_preferences += 1
            else:
                visible.append(cand)

        gate = VerificationGate(self.adapters)
        outcome = gate.check(visible, judge=judge,
                             context={"window": window})
        report.dropped = len(outcome.dropped)
        report.held = len(outcome.held)

        permits = PermissionsGate(self.state, self.preferences.permits)
        verdicts: list[ActionVerdict] = permits.apply(
            outcome.passed, executor=executor)

        lines: list[str] = []
        for verdict in verdicts:
            cand = verdict.candidate
            if verdict.verdict == "execute":
                if cand.action:
                    report.executed.append(cand.summary)
                    lines.append(f"Done: {cand.summary}")
                else:
                    report.delivered.append(cand.summary)
                    lines.append(cand.summary)
            else:
                report.decisions.append(verdict.pending_id)
                lines.append(
                    f"Decision needed: {cand.summary} "
                    f"(pending #{verdict.pending_id}; "
                    f"reply to approve or decline)")

        if lines:
            header = f"Proactivity {window} look:"
            report.text = "\n".join([header] + [f"- {l}" for l in lines])
            if delivery_mode == "final_response" and not self.router.dry_run:
                # Scheduled look: ctx.post_message has no conversation to
                # post into from a cron run, so the cron session returns
                # this text as its final response and Hermes delivers it
                # to the job's target. Record it as delivered on that
                # basis; the alternative silently loses the message.
                report.final_response = report.text
                for verdict in verdicts:
                    self.state.record_delivered(
                        verdict.candidate.kind, verdict.candidate.summary,
                        "cron_final_response",
                        verdict.candidate.evidence_refs())
            elif self.router.deliver(report.text):
                route = self.router.route
                for verdict in verdicts:
                    self.state.record_delivered(
                        verdict.candidate.kind, verdict.candidate.summary,
                        route, verdict.candidate.evidence_refs())
            else:
                report.delivery_failed = True
                self.state.log("error", "delivery_failed",
                               f"window={window}")

        # Bookkeeping: briefed items are seen; watermarks advance for the
        # adapters that polled cleanly. Held candidates' items stay seen
        # too; the hold is on the candidate, and the next look re-briefs
        # only if the source changes.
        for item in items:
            self.state.mark_seen(item)
        for name, ts in watermarks.items():
            self.state.set_watermark(name, ts)
        if window == "lookback":
            for entry in self.state.due_lookbacks(
                    time.time(), self.idle_delay_seconds):
                self.state.mark_lookback_done(entry["session_id"])
        return report

    # -- entry points ---------------------------------------------------------

    def run_look(self, window: str, judge: Optional[Judge] = None,
                 executor: Optional[Callable] = None) -> LookReport:
        if self.preferences.is_paused():
            self.state.log("info", "look_skipped_paused", f"window={window}")
            return LookReport(window=window, paused=True)
        items, watermarks, _ok = self._poll_new()
        brief = self.build_brief(window, items)
        candidates: list[Candidate] = []
        if judge is not None and items:
            try:
                raw = judge(brief) or []
            except Exception as exc:
                self.state.log("error", "judge_failed", str(exc))
                raw = []
            items_by_key = {i.dedupe_key: i for i in items}
            candidates = [Candidate.from_dict(c, items_by_key)
                          if isinstance(c, dict) else c for c in raw]
        return self._finish(window, items, watermarks, candidates,
                            judge=judge, executor=executor)

    def submit_candidates(self, window: str, candidate_dicts: list[dict],
                          judge: Optional[Judge] = None,
                          delivery_mode: str = "router") -> LookReport:
        items, watermarks = self._brief_cache.pop(window, ([], {}))
        items_by_key = {i.dedupe_key: i for i in items}
        candidates = [Candidate.from_dict(c, items_by_key)
                      for c in candidate_dicts]
        return self._finish(window, items, watermarks, candidates,
                            judge=judge, delivery_mode=delivery_mode)
