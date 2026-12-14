"""Runtime wiring: builds the engine from config and exposes the tool,
command, and hook handlers that the plugin's register(ctx) binds.

Handlers return JSON strings, matching how Hermes tool handlers report
results to the model. Every handler is defensive: a failure is logged to
the run log and reported as an error string, never raised into the host.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Optional

from .adapters import build_adapters
from .config import Config
from .delivery import DeliveryRouter, hermes_transport
from .look import LookEngine
from .preferences import PreferencesFile
from .state import StateStore
from .triggers import register_triggers


def _json(payload) -> str:
    return json.dumps(payload, indent=2, default=str)


class PluginRuntime:
    def __init__(self, ctx, config: Optional[Config] = None):
        self.ctx = ctx
        self.config = config or Config.load(ctx=ctx)
        self.state = StateStore(self.config.state_db_path)
        self.prefs_file = PreferencesFile(self.config.preferences_path)
        self.preferences = self.prefs_file.load()
        self.adapters = build_adapters(self.config)
        transport = hermes_transport(ctx) if ctx is not None else None
        self.router = DeliveryRouter(
            transport=transport,
            route=self.config.delivery_route,
            channel=self.config.delivery_channel,
            dry_run=self.config.dry_run,
            on_error=lambda msg: self.state.log(
                "error", "delivery_error", msg),
        )
        if ctx is not None and transport is not None \
                and self.config.delivery_route in ("channel", "both"):
            # ctx.post_message posts into the live conversation only;
            # it cannot target a channel (see delivery.py). Channel
            # delivery happens through the cron jobs' deliver targets
            # for scheduled looks. In a live chat, fall back to chat
            # rather than failing every delivery after a partial send
            # (issue #25).
            self.state.log(
                "info", "delivery_route_coerced",
                f"route {self.config.delivery_route!r} cannot be "
                "served by post_message in a live chat; using chat")
            self.router.route = "chat"
        self.engine = LookEngine(
            state=self.state,
            adapters=self.adapters,
            preferences=self.preferences,
            router=self.router,
            idle_delay_seconds=self.config.idle_delay_minutes * 60,
            held_max_attempts=self.config.held_max_attempts,
        )
        self.cron_backend = None
        self.cron_lines: list[str] = []

    # -- lifecycle -----------------------------------------------------------

    def start(self) -> None:
        """Baseline sources at first start and register cron triggers.
        Called once from register(ctx)."""
        now = time.time()
        for name in self.adapters:
            if self.state.get_watermark(name) is None:
                self.state.set_watermark(name, now)
        if self.ctx is not None:
            self.cron_backend, self.cron_lines = register_triggers(
                self.ctx, self.config, self.state)
            for line in self.cron_lines:
                self.state.log("info", "cron_registration", line)

    def close(self) -> None:
        """Release the state store. Bound to ctx.on_unload so a
        plugin reload or profile teardown does not leak the SQLite
        connection (issue #24)."""
        try:
            self.state.close()
        except Exception:
            pass

    def refresh_preferences(self) -> None:
        """Re-read PROACTIVITY.md so mid-session edits apply at once."""
        self.preferences = self.prefs_file.load()
        self.engine.preferences = self.preferences

    # -- tools -----------------------------------------------------------------

    def tool_status(self, params: dict) -> str:
        # Refresh first: a hand edit or another process may have
        # changed the file since the last look (issue #25).
        self.refresh_preferences()
        pending = self.state.list_pending()
        return _json({
            "data_dir": str(self.config.data_dir),
            "delivery_route": self.config.delivery_route,
            "dry_run": self.config.dry_run,
            "config_error": self.config.config_error,
            "paused_until": self.preferences.paused_until,
            "permits": sorted(self.preferences.permits),
            "adapters": list(self.adapters.keys()),
            "pending_actions": len(pending),
            "held_candidates": len(self.state.list_held()),
            "cron": self.cron_lines,
        })

    def tool_collect_brief(self, params: dict) -> str:
        window = params.get("window", "morning")
        self.refresh_preferences()
        if self.preferences.is_paused():
            return _json({"window": window, "paused": True, "items": []})
        return _json(self.engine.collect_brief(window))

    def tool_submit_candidates(self, params: dict) -> str:
        window = params.get("window", "morning")
        candidates = params.get("candidates", [])
        if isinstance(candidates, str):
            candidates = json.loads(candidates)
        self.refresh_preferences()
        delivery_mode = str(params.get("delivery_mode", "router"))
        report = self.engine.submit_candidates(
            window, candidates,
            brief_id=params.get("brief_id"),
            delivery_mode=delivery_mode)
        payload = report.to_dict()
        if payload["execute_actions"]:
            if delivery_mode == "final_response":
                payload["instruction"] = (
                    "Run each action in execute_actions with your own "
                    "tools now, call proactivity_resolve_pending with "
                    "decision \"done\" (or \"failed\" if it fails) for "
                    "each id, and then call proactivity_finalize_report "
                    f"with report_id \"{report.report_id}\" to obtain "
                    "the final_response text to return verbatim.")
            else:
                payload["instruction"] = (
                    "Run each action in execute_actions with your own "
                    "tools now, then call proactivity_resolve_pending "
                    "with decision \"done\" (or \"failed\" if it fails) "
                    "for each id. Only then is the action actually done.")
        return _json(payload)

    def tool_finalize_report(self, params: dict) -> str:
        """Rebuild a scheduled look's final_response after permitted
        actions have run and been resolved (issue #27)."""
        report_id = str(params.get("report_id", "")).strip()
        if not report_id:
            return _json({"error": "report_id is required"})
        try:
            return _json(self.engine.finalize_report(report_id))
        except ValueError as exc:
            return _json({"error": str(exc)})

    def tool_lookback_due(self, params: dict) -> str:
        due = self.state.due_lookbacks(
            time.time(), self.config.idle_delay_minutes * 60)
        return _json({
            "due": len(due),
            "sessions": [e["session_id"] for e in due],
        })

    def tool_upsert_task(self, params: dict) -> str:
        """Create or update a task in the local tasks store (issue
        #16: the always-on adapter previously had no way in)."""
        adapter = self.adapters.get("tasks")
        if adapter is None:
            return _json({"error": "the tasks adapter is not enabled"})
        title = str(params.get("title", "")).strip()
        if not title:
            return _json({"error": "a task title is required"})
        task_id = str(params.get("id") or "").strip()
        if not task_id:
            slug = "-".join(title.lower().split())[:40].strip("-")
            task_id = f"{slug or 'task'}-{int(time.time())}"
        task = {"id": task_id, "title": title,
                "status": str(params.get("status", "open"))}
        if params.get("due"):
            task["due"] = params["due"]
        if params.get("notes"):
            task["notes"] = params["notes"]
        saved = adapter.upsert_task(task)
        return _json({"ok": True, "task": saved})

    def tool_list_pending(self, params: dict) -> str:
        return _json({"pending": self.state.list_pending()})

    def _verify_pending_evidence(self, entry: dict) -> Optional[str]:
        """Re-check a parked action's evidence against its sources.

        Returns None when the evidence still stands, or a message
        explaining why approval must not proceed (issue #20): the
        fact a decision rests on may have changed or vanished while
        the action waited.
        """
        for ref in entry.get("evidence", []):
            source = ref.get("source")
            source_id = ref.get("source_id")
            adapter = self.adapters.get(source)
            if adapter is None:
                return f"no adapter for source {source!r}"
            try:
                current = adapter.fetch(source_id)
            except Exception as exc:
                return f"evidence {source}:{source_id} could not be " \
                       f"re-checked: {exc}"
            if current is None:
                return f"evidence {source}:{source_id} is gone"
            seen_hash = self.state.get_seen_hash(
                f"{source}:{source_id}")
            if seen_hash is not None \
                    and current.content_hash() != seen_hash:
                return f"evidence {source}:{source_id} changed since " \
                       "the action was parked"
        return None

    def tool_resolve_pending(self, params: dict) -> str:
        """Record the user's decision on a parked action.

        Transitions are strict (issue #20) and atomic in SQL (issue
        #31): approve and decline only from "pending", done and failed
        only from "approved". Because the UPDATE guards on the expected
        prior status, concurrent callers across threads or processes
        (gateway and CLI) cannot both win an approval and double-execute
        a consequential action. On approval the stored evidence is
        re-verified first; a stale action stays pending and says why.
        """
        pending_id = int(params["id"])
        decision = str(params["decision"])
        entry = self.state.get_pending(pending_id)
        if entry is None:
            return _json({"error": f"no pending action #{pending_id}"})
        status = entry["status"]
        if decision == "approve":
            if status != "pending":
                return _json({
                    "error": f"cannot approve action #{pending_id}: "
                             f"it is already {status}",
                    "status": status})
            problem = self._verify_pending_evidence(entry)
            if problem is not None:
                return _json({
                    "error": f"action #{pending_id} was not approved: "
                             f"{problem}",
                    "status": status,
                    "evidence_stale": True})
            if not self.state.transition_pending_status(
                    pending_id, "pending", "approved"):
                current = self.state.get_pending(pending_id)
                cur_status = current["status"] if current else "unknown"
                return _json({
                    "error": f"cannot approve action #{pending_id}: "
                             f"it is already {cur_status}",
                    "status": cur_status})
            return _json({
                "id": pending_id,
                "status": "approved",
                "action": entry["action"],
                "instruction": "Execute this action now with your own "
                               "tools, then call proactivity_resolve_"
                               "pending with decision \"done\" (or "
                               "\"failed\" if execution fails).",
            })
        if decision == "decline":
            if not self.state.transition_pending_status(
                    pending_id, "pending", "declined"):
                current = self.state.get_pending(pending_id)
                cur_status = current["status"] if current else status
                return _json({
                    "error": f"cannot decline action #{pending_id}: "
                             f"it is already {cur_status}",
                    "status": cur_status})
            return _json({"id": pending_id, "status": "declined"})
        if decision in ("done", "failed"):
            if not self.state.transition_pending_status(
                    pending_id, "approved", decision):
                current = self.state.get_pending(pending_id)
                cur_status = current["status"] if current else status
                return _json({
                    "error": f"cannot mark action #{pending_id} {decision}: "
                             f"it is {cur_status}, not approved",
                    "status": cur_status})
            return _json({"id": pending_id, "status": decision})
        return _json({"error": f"unknown decision: {decision}"})

    def tool_update_preferences(self, params: dict) -> str:
        action = str(params["action"])
        value = str(params.get("value", ""))
        prefs = self.prefs_file.update(action, value)
        self.refresh_preferences()
        return _json({
            "ok": True,
            "tell_about": prefs.tell_about,
            "never_about": prefs.never_about,
            "windows": prefs.windows,
            "permits": sorted(prefs.permits),
            "paused_until": prefs.paused_until,
        })

    # -- slash command -----------------------------------------------------------

    def command_proactivity(self, args: str = "") -> str:
        parts = (args or "").strip().split(maxsplit=1)
        cmd = parts[0] if parts else "status"
        rest = parts[1] if len(parts) > 1 else ""
        try:
            if cmd == "status":
                return self.tool_status({})
            if cmd == "pending":
                return self.tool_list_pending({})
            if cmd == "never":
                return self.tool_update_preferences(
                    {"action": "add_never", "value": rest})
            if cmd == "tell":
                return self.tool_update_preferences(
                    {"action": "add_tell", "value": rest})
            if cmd == "permit":
                return self.tool_update_preferences(
                    {"action": "add_permit", "value": rest})
            if cmd == "unpermit":
                return self.tool_update_preferences(
                    {"action": "remove_permit", "value": rest})
            if cmd == "pause":
                return self.tool_update_preferences(
                    {"action": "pause_until", "value": rest})
            if cmd == "resume":
                return self.tool_update_preferences(
                    {"action": "resume", "value": ""})
        except Exception as exc:
            return _json({"error": str(exc)})
        return ("Usage: /proactivity [status|pending|"
                "never <topic>|tell <topic>|permit <category>|"
                "unpermit <category>|pause <YYYY-MM-DD>|resume]")

    # -- hooks ---------------------------------------------------------------------

    def hook_session_start(self, **kwargs) -> None:
        self.state.log("info", "session_start",
                       str(kwargs.get("session_id", "")))

    def hook_session_end(self, **kwargs) -> None:
        """Queue the finished session for its quiet look-back.

        Hermes passes session_id, task_id, turn_id, completion flags,
        model, and platform; it does not pass a transcript path or
        chat id, so the brief carries the session id and the skill
        tells the model to read the transcript with session_search
        (issue #3). Without a session id there is nothing to review:
        queueing a made-up id would flood the queue with entries that
        can never be read (issue #16).
        """
        raw_id = kwargs.get("session_id")
        if not raw_id:
            return
        session_id = str(raw_id)
        if session_id.startswith("cron_") or \
                str(kwargs.get("platform", "")) == "cron":
            return  # a scheduled look is not a conversation to review
        context = {}
        for key in ("platform", "model", "task_id", "user_id",
                    "chat_id", "transcript_path"):
            if key in kwargs:
                context[key] = str(kwargs[key])
        self.state.record_session_end(session_id, time.time(), context)


def skill_path() -> Path:
    return Path(__file__).resolve().parent.parent / "skills" / "proactivity" / "SKILL.md"
