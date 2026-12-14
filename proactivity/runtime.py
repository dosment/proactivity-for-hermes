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
        self.config = config or Config.load()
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
        )
        self.engine = LookEngine(
            state=self.state,
            adapters=self.adapters,
            preferences=self.preferences,
            router=self.router,
            idle_delay_seconds=self.config.idle_delay_minutes * 60,
        )
        self.cron_backend = None
        self.cron_lines: list[str] = []

    # -- lifecycle -----------------------------------------------------------

    def start(self) -> None:
        """Register cron triggers. Called once from register(ctx)."""
        if self.ctx is not None:
            self.cron_backend, self.cron_lines = register_triggers(
                self.ctx, self.config, self.state)
            for line in self.cron_lines:
                self.state.log("info", "cron_registration", line)

    def refresh_preferences(self) -> None:
        """Re-read PROACTIVITY.md so mid-session edits apply at once."""
        self.preferences = self.prefs_file.load()
        self.engine.preferences = self.preferences

    # -- tools -----------------------------------------------------------------

    def tool_status(self, params: dict) -> str:
        pending = self.state.list_pending()
        return _json({
            "data_dir": str(self.config.data_dir),
            "delivery_route": self.config.delivery_route,
            "dry_run": self.config.dry_run,
            "paused_until": self.preferences.paused_until,
            "permits": sorted(self.preferences.permits),
            "adapters": list(self.adapters.keys()),
            "pending_actions": len(pending),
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
        report = self.engine.submit_candidates(
            window, candidates,
            delivery_mode=str(params.get("delivery_mode", "router")))
        return _json(report.to_dict())

    def tool_list_pending(self, params: dict) -> str:
        return _json({"pending": self.state.list_pending()})

    def tool_resolve_pending(self, params: dict) -> str:
        """Record the user's decision on a parked action.

        On approval the action payload is returned so the calling agent
        session can execute it with its own tools, then call again with
        decision "done" to close the record.
        """
        pending_id = int(params["id"])
        decision = str(params["decision"])
        entry = self.state.get_pending(pending_id)
        if entry is None:
            return _json({"error": f"no pending action #{pending_id}"})
        if decision == "approve":
            self.state.set_pending_status(pending_id, "approved")
            return _json({
                "id": pending_id,
                "status": "approved",
                "action": entry["action"],
                "instruction": "Execute this action now with your own "
                               "tools, then call proactivity_resolve_"
                               "pending with decision \"done\".",
            })
        if decision == "decline":
            self.state.set_pending_status(pending_id, "declined")
            return _json({"id": pending_id, "status": "declined"})
        if decision == "done":
            self.state.set_pending_status(pending_id, "done")
            return _json({"id": pending_id, "status": "done"})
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
            if cmd == "look":
                window = rest or "morning"
                return self.tool_collect_brief({"window": window})
        except Exception as exc:
            return _json({"error": str(exc)})
        return ("Usage: /proactivity [status|pending|look <window>|"
                "never <topic>|tell <topic>|permit <category>|"
                "unpermit <category>|pause <YYYY-MM-DD>|resume]")

    # -- hooks ---------------------------------------------------------------------

    def hook_session_start(self, **kwargs) -> None:
        self.state.log("info", "session_start",
                       str(kwargs.get("session_id", "")))

    def hook_session_end(self, **kwargs) -> None:
        """Queue the finished session for its quiet look-back."""
        session_id = str(kwargs.get("session_id")
                         or f"session-{int(time.time())}")
        if session_id.startswith("cron_") or \
                str(kwargs.get("platform", "")) == "cron":
            return  # a scheduled look is not a conversation to review
        context = {}
        for key in ("platform", "user_id", "chat_id", "transcript_path"):
            if key in kwargs:
                context[key] = str(kwargs[key])
        self.state.record_session_end(session_id, time.time(), context)


def skill_path() -> Path:
    return Path(__file__).resolve().parent.parent / "skills" / "proactivity" / "SKILL.md"
