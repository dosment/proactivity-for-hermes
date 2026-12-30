"""Runtime wiring: builds the engine from config and exposes the tool,
command, and hook handlers that the plugin's register(ctx) binds.

Handlers return JSON strings, matching how Hermes tool handlers report
results to the model. Every handler is defensive: a failure is logged to
the run log and reported as an error string, never raised into the host.
"""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from .adapters import build_adapters
from .adapters.tasks_local import parse_due_timestamp
from .config import (Config, resolve_hermes_home,
                     resolve_home_channel_platform)
from .delivery import DeliveryRouter, hermes_transport
from .gates import (check_pending_evidence, normalize_category,
                    normalize_topic)
from .live_context import find_most_recent_live_session
from .look import TUNE_COOLDOWN_SECONDS
from .look import LookEngine
from .preferences import PreferencesFile
from .slack_buttons import (ACTION_ID_RE, SlackButtonBridge,
                            report_decision_pending_id)
from .state import StateStore
from .triggers import DeferredCronBackend, ManifestCronBackend, register_triggers


CRON_HEALTH_WINDOW_SECONDS = 24 * 3600.0


def _json(payload) -> str:
    return json.dumps(payload, indent=2, default=str)


class PluginRuntime:
    def __init__(self, ctx, config: Optional[Config] = None):
        self.ctx = ctx
        self.config = config or Config.load(ctx=ctx)
        self.state = StateStore(self.config.state_db_path)
        self.prefs_file = PreferencesFile(self.config.preferences_path)
        self.preferences = self.prefs_file.load()
        self.adapters = build_adapters(
            self.config, ctx=ctx, state=self.state)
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
        hermes_home = resolve_hermes_home(ctx, self.config)
        hermes_state_db = (hermes_home / "state.db") \
            if hermes_home is not None else None
        self.engine = LookEngine(
            state=self.state,
            adapters=self.adapters,
            preferences=self.preferences,
            router=self.router,
            idle_delay_seconds=self.config.idle_delay_minutes * 60,
            held_max_attempts=self.config.held_max_attempts,
            lookahead_hours=self.config.lookahead_hours,
            urgent_overrides_quiet_hours=bool(
                self.config.urgent.get("override_quiet_hours", False)),
            tz=self.config.timezone or None,
            artifacts_dir=self.config.data_dir / "artifacts",
            prefs_file=self.prefs_file,
            day_rules={w: self.config.days_for(w)
                       for w in list(self.config.look_times) + ["urgent"]
                       if self.config.days_for(w)},
            undated_max_nudges=self.config.undated_max_nudges,
            hermes_state_db=hermes_state_db,
            recent_chat_hours=self.config.recent_chat_hours,
        )
        self.cron_backend = None
        self.cron_lines: list[str] = []
        self._cron_needs_retry = False
        self._cron_retry_failures = 0
        self._cron_deferred_attempts = 0
        self._fp_stop = threading.Event()
        self._fp_thread: Optional[threading.Thread] = None
        self.slack_buttons = SlackButtonBridge(self)

    # -- lifecycle -----------------------------------------------------------

    def start(self) -> None:
        """Baseline sources at first start, register cron triggers, and
        start the background MCP/tool fingerprint refresher if needed.
        Called once from register(ctx)."""
        now = time.time()
        for name in self.adapters:
            if self.state.get_watermark(name) is None:
                self.state.set_watermark(name, now)
        if self.ctx is not None:
            self.cron_backend, self.cron_lines = register_triggers(
                self.ctx, self.config, self.state, initial_load=True)
            self._cron_needs_retry = isinstance(
                self.cron_backend, (DeferredCronBackend, ManifestCronBackend))
            if isinstance(self.cron_backend, DeferredCronBackend):
                self._cron_deferred_attempts = 1
                self._cron_retry_failures = 0
            elif isinstance(self.cron_backend, ManifestCronBackend):
                self._cron_retry_failures = 1
                self._cron_deferred_attempts = 0
            else:
                self._cron_retry_failures = 0
                self._cron_deferred_attempts = 0
            for line in self.cron_lines:
                self.state.log("info", "cron_registration", line)
        self._maybe_start_fingerprint_thread()

    def _maybe_start_fingerprint_thread(self) -> None:
        """Run periodic MCP/tool urgent fingerprint refreshes on a daemon
        thread stopped via `close()` (bound to `ctx.on_unload`).

        Hermes runs `register(ctx)` on a synchronous loader thread with no
        running asyncio loop, and `ctx.call_mcp` is synchronous (blocking
        for up to its timeout). A daemon thread works reliably from the
        loader thread and never stalls the gateway event loop (PR #49).
        """
        if not self.config.urgent.get("enabled"):
            return
        if self._fp_thread is not None and self._fp_thread.is_alive():
            return
        has_monitored_connector = any(
            callable(getattr(a, "fingerprint", None))
            and getattr(a, "urgent_monitor", False)
            for a in self.adapters.values()
        )
        if not has_monitored_connector:
            return
        interval = float(
            self.config.urgent.get(
                "fingerprint_interval_seconds",
                max(60.0, float(
                    self.config.urgent.get("interval_minutes", 15)) * 60.0),
            )
        )
        self._fp_stop.clear()

        def _worker() -> None:
            while not self._fp_stop.is_set():
                try:
                    self.refresh_urgent_fingerprints()
                except Exception as exc:
                    try:
                        self.state.log(
                            "warning", "urgent_fingerprint_failed", str(exc))
                    except Exception:
                        pass
                if self._fp_stop.wait(interval):
                    break

        self._fp_thread = threading.Thread(
            target=_worker, name="proactivity-urgent-fingerprints",
            daemon=True)
        self._fp_thread.start()

    def refresh_urgent_fingerprints(self) -> dict[str, str]:
        """Refresh plugin-side fingerprints for MCP/tool connectors into
        state.db so proactivity-urgent-monitor.py can detect changes
        without calling MCP directly (#44)."""
        updated: dict[str, str] = {}
        for name, adapter in self.adapters.items():
            fp_fn = getattr(adapter, "fingerprint", None)
            if not callable(fp_fn):
                continue
            if not getattr(adapter, "urgent_monitor", False):
                continue
            try:
                fp = fp_fn()
            except Exception as exc:
                self.state.log("warning", "urgent_fingerprint_failed",
                               f"{name}: {exc}")
                continue
            if fp is not None:
                self.state.set_source_fingerprint(name, fp)
                updated[name] = fp
        return updated

    def close(self) -> None:
        """Stop background threads and release the state store. Bound to
        ctx.on_unload so a plugin reload or profile teardown does not leak
        threads or SQLite connections (issues #24, #44)."""
        self._fp_stop.set()
        if self._fp_thread is not None and self._fp_thread.is_alive():
            self._fp_thread.join(timeout=2.0)
        try:
            self.slack_buttons.close()
        except Exception:
            pass
        try:
            self.state.close()
        except Exception:
            pass

    def refresh_preferences(self) -> None:
        """Re-read PROACTIVITY.md so mid-session edits apply at once."""
        self.preferences = self.prefs_file.load()
        self.engine.preferences = self.preferences

    def _is_cron_session(self, session_info=None) -> bool:
        """True when the current call belongs to a Hermes cron run."""
        info = session_info if isinstance(session_info, dict) \
            or hasattr(session_info, "get") else {}
        if str(info.get("platform") or "").strip().lower() == "cron":
            return True
        if str(info.get("session_id") or "").startswith("cron_"):
            return True
        if self.ctx is not None:
            cron_exec = getattr(self.ctx, "current_cron_execution", None)
            if callable(cron_exec):
                try:
                    if cron_exec():
                        return True
                except Exception:
                    pass
        return False

    def render_system_prompt_section(self, session_info=None) -> str:
        """Compact, cache-friendly live-chat guidance registered with
        Hermes's register_system_prompt_section API (issue #85).

        Returns an empty string for cron sessions (which already preload
        proactivity:proactivity), or when proactivity is paused or off.
        """
        if self._is_cron_session(session_info):
            return ""
        try:
            self.refresh_preferences()
        except Exception:
            pass
        if self.preferences.level == "off" or self.preferences.is_paused():
            return ""

        permits = ", ".join(sorted(self.preferences.permits)) \
            if self.preferences.permits else "none (ask before acting)"
        lines = [
            "## Proactivity (live chat)",
            "In-turn follow-through: when this chat surfaces an imminent "
            "deadline, commitment, or obvious next step, execute permitted "
            "benign prep (or stage a draft) in the same turn and ask before "
            "anything consequential. Capture new commitments with "
            "`proactivity_upsert_task` and mark resolved pings with "
            "`proactivity_feedback`.",
            "Steering & feedback: when the user steers what to surface "
            "(\"stop telling me about X\", \"less of Y\", \"pause until "
            "Monday\", \"Jordan is my boss\", \"track goal ...\", \"you can "
            "do Z without asking\"), call `proactivity_update_preferences` "
            "now. On reactions (\"already handled\", \"not useful\", "
            "\"useful\", \"undo\"), look up `delivered_id` via "
            "`proactivity_activity_log` then call `proactivity_feedback` "
            "(or `proactivity_undo_tune`).",
            "Parked decisions: on replies like \"yes, go ahead\", \"skip "
            "that\", or \"remind me Friday\", call `proactivity_list_pending` "
            "first and resolve via `proactivity_resolve_pending` (ask to "
            "disambiguate if two or more match).",
            f"Current state: level={self.preferences.level}; "
            f"standing permits={permits}.",
        ]
        if self.preferences.goals:
            shown = self.preferences.goals[:5]
            goal_str = "; ".join(g[:80] for g in shown)
            if len(self.preferences.goals) > 5:
                goal_str += f" (+{len(self.preferences.goals) - 5} more)"
            lines.append(f"Active goals: {goal_str}.")
        return "\n".join(lines)

    # -- tools -----------------------------------------------------------------

    def tool_status(self, params: dict) -> str:
        # Refresh first: a hand edit or another process may have
        # changed the file since the last look (issue #25).
        self.refresh_preferences()
        pending = self.state.list_pending()
        urgent_enabled = bool(self.config.urgent.get("enabled", False))
        urgent_passthrough: list[str] = []
        urgent_coverage: dict[str, str] = {}
        source_costs: dict[str, str] = {}
        fp_meta = self.state.list_source_fingerprint_meta()
        for name, adapter in self.adapters.items():
            est = getattr(adapter, "estimated_calls_per_look", None)
            source_costs[name] = est() if callable(est) else "1 poll"
            if name == "tasks":
                urgent_coverage[name] = "direct" if urgent_enabled else "off"
            elif name == "slack":
                # Hermes Tier-1 strips SLACK_BOT_TOKEN (and SLACK_USER_TOKEN)
                # from child subprocesses even when listed in
                # terminal.env_passthrough, so Slack urgent coverage uses the
                # in-process gateway fingerprint thread (unless a non-Tier-1
                # custom token_env is used).
                raw_cfg = self.config.adapters.get("slack") or {}
                env_key = str(raw_cfg.get("token_env", "SLACK_BOT_TOKEN"))
                has_targets = bool(
                    raw_cfg.get("channels")
                    or raw_cfg.get("all_channels")
                    or raw_cfg.get("include_dms")
                    or raw_cfg.get("include_bot_dms")
                )
                if urgent_enabled and has_targets:
                    if env_key.upper() in ("SLACK_BOT_TOKEN", "SLACK_USER_TOKEN"):
                        meta = fp_meta.get(name)
                        if meta and meta.get("updated_ts"):
                            ts_iso = datetime.fromtimestamp(
                                meta["updated_ts"], tz=timezone.utc
                            ).strftime("%Y-%m-%d %H:%M UTC")
                            urgent_coverage[name] = (
                                f"gateway_fingerprint (last_refreshed: {ts_iso})")
                        else:
                            urgent_coverage[name] = (
                                "gateway_fingerprint_pending (not yet refreshed)")
                    else:
                        urgent_passthrough.append(env_key)
                        urgent_coverage[name] = (
                            f"direct (env_passthrough: {env_key})")
                else:
                    urgent_coverage[name] = "scheduled_only"
            elif callable(getattr(adapter, "fingerprint", None)):
                if urgent_enabled and getattr(adapter, "urgent_monitor", False):
                    meta = fp_meta.get(name)
                    if meta and meta.get("updated_ts"):
                        ts_iso = datetime.fromtimestamp(
                            meta["updated_ts"], tz=timezone.utc
                        ).strftime("%Y-%m-%d %H:%M UTC")
                        urgent_coverage[name] = (
                            f"gateway_fingerprint (last_refreshed: {ts_iso})")
                    else:
                        urgent_coverage[name] = (
                            "gateway_fingerprint_pending (not yet refreshed)")
                else:
                    urgent_coverage[name] = "scheduled_only"
            elif name in ("email", "calendar", "hubspot"):
                raw_cfg = self.config.adapters.get(name) or {}
                env_key = None
                if name == "email" and raw_cfg.get("host"):
                    env_key = str(raw_cfg.get(
                        "password_env", "PROACTIVITY_IMAP_PASSWORD"))
                elif name == "calendar" and raw_cfg.get("url"):
                    env_key = str(raw_cfg.get(
                        "password_env", "PROACTIVITY_CALDAV_PASSWORD"))
                elif name == "hubspot":
                    env_key = str(raw_cfg.get(
                        "token_env", "HUBSPOT_ACCESS_TOKEN"))
                if urgent_enabled and env_key:
                    urgent_passthrough.append(env_key)
                    urgent_coverage[name] = f"direct (env_passthrough: {env_key})"
                else:
                    urgent_coverage[name] = "scheduled_only"
            else:
                urgent_coverage[name] = "scheduled_only"

        resolved_delivery_target = None
        if self.config.delivery_route == "channel" and self.config.delivery_channel:
            resolved_delivery_target = self.config.delivery_channel
        elif self.config.delivery_route == "both" and self.config.delivery_channel:
            resolved_delivery_target = f"origin,{self.config.delivery_channel}"
        elif self.config.delivery_route in ("home", "active_chat"):
            if self.config.delivery_channel:
                resolved_delivery_target = self.config.delivery_channel
            else:
                resolved_delivery_target, _ = resolve_home_channel_platform(
                    self.config, ctx=self.ctx)

        payload = {
            "data_dir": str(self.config.data_dir),
            "delivery_route": self.config.delivery_route,
            "delivery_target": resolved_delivery_target or "origin",
            "dry_run": self.config.dry_run,
            "config_error": self.config.config_error,
            "paused_until": self.preferences.paused_until,
            "level": self.preferences.level,
            "quiet_hours": self.preferences.quiet_hours,
            "less_about": self.preferences.less_about,
            "auto_tune": self.preferences.auto_tune,
            "goals": self.preferences.goals,
            "people": self.preferences.people,
            "permits": sorted(self.preferences.permits),
            "adapters": list(self.adapters.keys()),
            "source_costs": source_costs,
            "pending_actions": len(pending),
            "held_candidates": len(self.state.list_held()),
            "source_health": self._source_health_status(),
            "coverage": self._coverage_status(),
            "urgent_enabled": urgent_enabled,
            "urgent_coverage": urgent_coverage,
            "cron": self.cron_lines,
            "cron_health": self._cron_health_status(),
            "schedule": self._schedule_status(),
            "slack_buttons": self.slack_buttons.status_summary(),
        }
        if urgent_passthrough:
            payload["urgent_monitor_note"] = (
                "Add these variables to terminal.env_passthrough in "
                "~/.hermes/config.yaml so proactivity-urgent-monitor.py "
                f"can watch remote sources: {', '.join(urgent_passthrough)}"
            )
        return _json(payload)

    @staticmethod
    def _iso(ts) -> Optional[str]:
        if ts is None:
            return None
        return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime(
            "%Y-%m-%d %H:%M UTC")

    def _schedule_status(self) -> dict:
        """Look times with their day rules and the longest gap between
        scheduled looks across the week (issue #59)."""
        from .config import DAY_NAMES, longest_gap
        looks = {}
        for window, hhmm in self.config.look_times.items():
            days = self.config.look_days.get(window)
            looks[window] = {
                "time": hhmm,
                "days": [DAY_NAMES[d] for d in days] if days else "daily",
            }
        gap = longest_gap(self.config.look_times, self.config.look_days)
        out = {"looks": looks, "timezone": self.config.timezone or "local"}
        if gap is not None:
            out["longest_gap"] = (f"{gap['from']} to {gap['to']} "
                                  f"({gap['hours']:g}h)")
        urgent_days = self.config.urgent_days()
        if self.config.urgent.get("enabled"):
            out["urgent_days"] = [DAY_NAMES[d] for d in urgent_days] \
                if urgent_days else "daily"
        return out

    def _coverage_status(self) -> dict:
        """What each source can and cannot see (issues #60, #84)."""
        out: dict[str, dict] = {}
        for name, adapter in self.adapters.items():
            try:
                cov = adapter.coverage(live=True)
            except Exception:
                cov = None
            if cov:
                out[name] = cov
        if "host_jobs" not in out:
            out["host_jobs"] = {
                "sees": "none (not in scope)",
                "cannot_see": "host cron jobs and their execution outputs",
            }
        return out

    def _source_health_status(self) -> dict:
        """Per-source health for status (issue #55): ok / failing /
        unknown (no scheduled look has polled it yet), last success,
        failing since, error class, and held items waiting on it."""
        rows = self.state.list_source_health()
        held = self.engine._held_counts_by_source()
        out: dict[str, dict] = {}
        for name in self.adapters:
            row = rows.get(name)
            if row is None:
                entry = {"state": "unknown"}
            elif int(row.get("consecutive_failures") or 0) > 0:
                entry = {
                    "state": "failing",
                    "failing_since": self._iso(row.get("first_fail_ts")),
                    "consecutive_failed_looks":
                        int(row["consecutive_failures"]),
                    "error": row.get("last_error_class") or "other",
                    "error_code": row.get("last_error_code") or "",
                    "notified": self._iso(row.get("last_notified_ts")),
                }
            else:
                entry = {"state": "ok"}
            if row is not None:
                entry["last_ok"] = self._iso(row.get("last_ok_ts"))
            entry["held_items"] = held.get(name, 0)
            out[name] = entry
        return out

    def _cron_health_status(self) -> dict:
        """Cron registration health for status (issues #82, #97, #106): ok when
        dispatched, deferred while awaiting a session that exposes the cron
        management tool, failing once a present cron tool returns an error."""
        now = time.time()
        window_seconds = float(CRON_HEALTH_WINDOW_SECONDS)
        recent_failures = self.state.count_run_log(
            "cron_dispatch_failed", level="error",
            since_ts=now - window_seconds)
        total_failures = self.state.count_run_log(
            "cron_dispatch_failed", level="error")
        if self._cron_needs_retry:
            state = "failing" if self._cron_retry_failures > 0 else "deferred"
        else:
            state = "ok"
        return {
            "state": state,
            "needs_retry": self._cron_needs_retry,
            "retry_failures": self._cron_retry_failures,
            "deferred_attempts": self._cron_deferred_attempts,
            "dispatch_failures": recent_failures,
            "dispatch_failures_window_hours": int(window_seconds // 3600),
            "dispatch_failures_total": total_failures,
        }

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
        if window == "lookback":
            if payload["execute_actions"]:
                payload["instruction"] = (
                    "Run each action in execute_actions quietly with your "
                    "own tools now, call proactivity_resolve_pending with "
                    "decision \"done\" (or \"failed\" if it fails) for "
                    "each id, and then respond [SILENT]. Look-backs capture "
                    "in the background and never message the user directly.")
            else:
                payload["instruction"] = (
                    "Captured silently in the background for your next "
                    "scheduled look. Respond [SILENT] and nothing else.")
        elif payload["execute_actions"]:
            if delivery_mode == "final_response":
                payload["instruction"] = (
                    "Run each action in execute_actions with your own "
                    "tools now, call proactivity_resolve_pending with "
                    "decision \"done\" (or \"failed\" if it fails) for "
                    "each id, and then call proactivity_finalize_report "
                    f"with report_id \"{report.report_id}\". After that, "
                    "write a short, natural message directly to the user "
                    "in your own voice covering ONLY the finalized "
                    "outreach_items (no headings, no bullets/numbers, no "
                    "IDs or slash commands; respond [SILENT] if "
                    "should_deliver is false).")
            else:
                payload["instruction"] = (
                    "Run each action in execute_actions with your own "
                    "tools now, then call proactivity_resolve_pending "
                    "with decision \"done\" (or \"failed\" if it fails) "
                    "for each id. Only then is the action actually done.")
        elif delivery_mode == "final_response":
            if payload.get("should_deliver"):
                active_target = self._active_chat_ready_target(payload)
                btn_pid = (
                    None if active_target is not None
                    else self.slack_buttons.eligible_pending_id(payload)
                )
                if active_target is not None:
                    payload["active_chat_ready"] = True
                    payload["active_chat_session_id"] = active_target["session_id"]
                    if active_target.get("session_key"):
                        payload["active_chat_session_key"] = active_target["session_key"]
                    payload["instruction"] = (
                        "Compose a short, natural message directly to the "
                        "user in your own voice covering ONLY outreach_items "
                        "(no headings, bullets/numbers, IDs, or slash "
                        "commands), then pass it to "
                        "proactivity_deliver_active_chat(report_id="
                        f"\"{report.report_id}\", message=...) to inject it "
                        "into the most recent active chat. If it returns "
                        "injected=true, respond [SILENT] verbatim so cron "
                        "does not double-post; otherwise send the message "
                        "as your final response (home-channel fallback).")
                elif btn_pid is not None and not self.config.dry_run:
                    payload["slack_buttons_ready"] = True
                    payload["slack_decision_id"] = btn_pid
                    payload["instruction"] = (
                        "Compose a short, natural message directly to the "
                        "user in your own voice covering ONLY outreach_items "
                        "(no headings, bullets/numbers, IDs, or slash "
                        "commands), then pass it to "
                        "proactivity_deliver_slack_buttons(report_id="
                        f"\"{report.report_id}\", message=...) so Slack "
                        "attaches clickable Approve / Decline / Later "
                        "buttons. If it returns queued=true, respond "
                        "[SILENT] verbatim so cron does not double-post; "
                        "otherwise send the message as your final response.")
                else:
                    payload["instruction"] = (
                        "Write a short, natural message directly to the user "
                        "in your own voice covering ONLY outreach_items — like "
                        "a helpful assistant DMing them. No headings, no "
                        "numbered or bulleted lists, no ID tags, and no "
                        "slash-command footers.")
            else:
                payload["instruction"] = (
                    "Nothing to surface. Respond [SILENT] verbatim.")
        return _json(payload)

    def tool_finalize_report(self, params: dict) -> str:
        """Rebuild a scheduled look's final_response after permitted
        actions have run and been resolved (issue #27)."""
        report_id = str(params.get("report_id", "")).strip()
        if not report_id:
            return _json({"error": "report_id is required"})
        try:
            payload = self.engine.finalize_report(report_id)
        except ValueError as exc:
            return _json({"error": str(exc)})
        active_target = self._active_chat_ready_target(payload)
        if active_target is not None:
            payload["active_chat_ready"] = True
            payload["active_chat_session_id"] = active_target["session_id"]
            if active_target.get("session_key"):
                payload["active_chat_session_key"] = active_target["session_key"]
            payload["instruction"] = (
                "Compose a short, natural message covering ONLY "
                "outreach_items, then call proactivity_deliver_active_chat("
                f"report_id=\"{report_id}\", message=...) to inject it into "
                "the most recent active chat. If injected=true, respond "
                "[SILENT] verbatim; otherwise send the message as your "
                "final response (home-channel fallback).")
            return _json(payload)
        btn_pid = self.slack_buttons.eligible_pending_id(payload)
        if btn_pid is not None and not self.config.dry_run:
            payload["slack_buttons_ready"] = True
            payload["slack_decision_id"] = btn_pid
            payload["instruction"] = (
                "Compose a short, natural message covering ONLY "
                "outreach_items, then call proactivity_deliver_slack_buttons("
                f"report_id=\"{report_id}\", message=...) to deliver it with "
                "clickable Slack buttons. If queued=true, respond [SILENT] "
                "verbatim; otherwise send the message as your final response.")
        return _json(payload)

    def _find_active_chat_target(self) -> Optional[dict]:
        """Find the most recent routable non-cron live session for active_chat delivery."""
        window = max(0.0, float(self.config.recent_chat_hours))
        if window <= 0:
            return None
        target = find_most_recent_live_session(
            self.engine.hermes_state_db, window_hours=window,
            require_routable=True)
        if target is not None:
            return target
        # Fallback to the latest routable session recorded by hook_session_end.
        cutoff = time.time() - window * 3600.0
        try:
            rows = self.state._conn.execute(
                "SELECT session_id, ended_ts, context_json FROM lookbacks "
                "WHERE ended_ts >= ? "
                "ORDER BY ended_ts DESC LIMIT 20",
                (cutoff,),
            ).fetchall()
        except Exception:
            return None
        for row in rows:
            sid = str(row[0] or "").strip()
            if not sid or sid.startswith("cron_"):
                continue
            try:
                ctx_data = json.loads(row[2] or "{}")
            except (TypeError, ValueError):
                continue
            if not isinstance(ctx_data, dict):
                continue
            session_key = str(ctx_data.get("session_key") or "").strip()
            if session_key.startswith("cron_"):
                session_key = ""
            raw_origin = ctx_data.get("origin")
            origin = None
            if isinstance(raw_origin, dict):
                plat = str(raw_origin.get("platform") or "").strip().lower()
                cid = str(raw_origin.get("chat_id") or "").strip()
                if plat and plat not in ("cron", "cli") and cid:
                    origin = raw_origin
            if not session_key and origin is None:
                continue
            out: dict[str, Any] = {
                "session_id": sid,
                "last_activity_ts": float(row[1]),
            }
            if session_key:
                out["session_key"] = session_key
            if origin is not None:
                out["origin"] = origin
            if ctx_data.get("platform"):
                out["source"] = str(ctx_data["platform"])
            if ctx_data.get("chat_id"):
                out["chat_id"] = str(ctx_data["chat_id"])
            return out
        return None

    def _active_chat_ready_target(self, payload: dict) -> Optional[dict]:
        if self.config.delivery_route != "active_chat" or self.config.dry_run:
            return None
        if not payload.get("should_deliver"):
            return None
        inject_fn = getattr(self.ctx, "inject_message", None) \
            if self.ctx is not None else None
        if not callable(inject_fn):
            return None
        return self._find_active_chat_target()

    def tool_deliver_active_chat(self, params: dict) -> str:
        """Inject a composed outreach message into the most recent active chat.

        Returns injected=true when Hermes accepts the injection so the cron
        session responds [SILENT] and avoids double-posting; otherwise returns
        injected=false so the cron session falls back to its normal delivery
        target (the home channel).
        """
        report_id = str(params.get("report_id") or "").strip()
        message = str(params.get("message") or "").strip()
        if not report_id or not message:
            return _json({
                "injected": False,
                "reason": "report_id and message are required",
            })
        if self.config.delivery_route != "active_chat" or self.config.dry_run:
            return _json({
                "injected": False,
                "reason": "active_chat delivery is not enabled",
            })
        inject_fn = getattr(self.ctx, "inject_message", None) \
            if self.ctx is not None else None
        if not callable(inject_fn):
            return _json({
                "injected": False,
                "reason": "inject_message is not available",
            })
        target = self._find_active_chat_target()
        if target is None:
            return _json({
                "injected": False,
                "reason": "no recent active chat found",
            })
        session_key = str(target.get("session_key") or "").strip()
        origin = target.get("origin") if isinstance(target.get("origin"), dict) else None
        if not session_key and origin is None:
            return _json({
                "injected": False,
                "reason": "no routable active chat target found",
            })
        route_label = session_key or (
            f"{origin.get('platform')}/{origin.get('chat_id')}"
        )
        framed = (
            "[proactivity check-in ready to share in this chat — relay "
            "naturally without repeating headers or IDs]\n"
            f"{message}"
        )
        try:
            if session_key:
                accepted = bool(
                    inject_fn(framed, role="user", session_key=session_key))
            else:
                accepted = bool(
                    inject_fn(framed, role="user", origin=origin))
        except TypeError:
            try:
                if session_key:
                    accepted = bool(inject_fn(framed, session_key=session_key))
                else:
                    accepted = bool(inject_fn(framed, origin=origin))
            except Exception as exc:
                self.state.log("warning", "active_chat_inject_failed",
                               f"report={report_id} target={route_label}: {exc}")
                return _json({"injected": False, "reason": str(exc)})
        except Exception as exc:
            self.state.log("warning", "active_chat_inject_failed",
                           f"report={report_id} target={route_label}: {exc}")
            return _json({"injected": False, "reason": str(exc)})
        if not accepted:
            self.state.log("info", "active_chat_inject_refused",
                           f"report={report_id} target={route_label}")
            return _json({
                "injected": False,
                "reason": "gateway injection refused or unavailable",
            })
        self.state.log("info", "active_chat_injected",
                       f"report={report_id} target={route_label}")
        res: dict[str, Any] = {"injected": True}
        if target.get("session_id"):
            res["session_id"] = target["session_id"]
        if session_key:
            res["session_key"] = session_key
        elif origin is not None:
            res["origin"] = origin
        return _json(res)

    def tool_deliver_slack_buttons(self, params: dict) -> str:
        """Queue a composed single-decision outreach message into the
        SQLite Slack outbox so the live gateway Slack adapter posts it
        with clickable Approve / Decline / Later buttons (issue #91)."""
        report_id = str((params or {}).get("report_id") or "").strip()
        message = str((params or {}).get("message") or "").strip()
        if not report_id or not message:
            return _json({
                "ok": False,
                "queued": False,
                "fallback": "plain_text",
                "reason": "report_id and message are required",
            })
        if self.config.dry_run:
            return _json({
                "ok": False,
                "queued": False,
                "fallback": "plain_text",
                "reason": "dry_run is enabled",
            })
        stored = self.state.get_report(report_id)
        if stored is None:
            return _json({
                "ok": False,
                "queued": False,
                "fallback": "plain_text",
                "reason": f"report {report_id!r} is unknown or expired",
            })
        pending_id = report_decision_pending_id(stored)
        if pending_id is None:
            return _json({
                "ok": False,
                "queued": False,
                "fallback": "plain_text",
                "reason": "report does not contain a single parked decision",
            })
        target = self.slack_buttons.resolve_target()
        if target is None:
            return _json({
                "ok": False,
                "queued": False,
                "fallback": "plain_text",
                "reason": "delivery target is not a Slack channel",
            })
        if not self.slack_buttons.is_transport_fresh():
            return _json({
                "ok": False,
                "queued": False,
                "fallback": "plain_text",
                "reason": "Slack gateway transport is offline",
            })
        channel_id, thread_ts = target
        outbox_id, created = self.state.enqueue_slack_outbox(
            report_id=report_id,
            pending_id=pending_id,
            channel_id=channel_id,
            message_text=message,
            thread_ts=thread_ts,
        )
        return _json({
            "ok": True,
            "queued": True,
            "created": created,
            "outbox_id": outbox_id,
            "pending_id": pending_id,
            "channel_id": channel_id,
            "final_response": "[SILENT]",
            "instruction": (
                "Queued Slack Block Kit delivery with approval buttons. "
                "Respond [SILENT] verbatim so cron does not double-post."
            ),
        })

    def tool_lookback_due(self, params: dict) -> str:
        due = self.state.due_lookbacks(
            time.time(), self.config.idle_delay_minutes * 60)
        return _json({
            "due": len(due),
            "sessions": [e["session_id"] for e in due],
        })

    def tool_urgent_fingerprint(self, params: dict) -> str:
        """Refresh plugin-side fingerprints for MCP/tool connectors into
        state.db so the urgent monitor script can detect changes (#44)."""
        updated = self.refresh_urgent_fingerprints()
        return _json({
            "ok": True,
            "updated": updated,
            "stored": self.state.list_source_fingerprints(),
        })

    def tool_upsert_task(self, params: dict) -> str:
        """Create or update a task in the local tasks store (issue
        #16). Updating an existing id merges only the supplied fields so
        changing status does not require resending title or wipe
        existing due/notes."""
        adapter = self.adapters.get("tasks")
        if adapter is None:
            return _json({"error": "the tasks adapter is not enabled"})
        task_id = str(params.get("id") or "").strip()
        existing = adapter.get_task(task_id) if task_id else None
        if existing is None:
            title = str(params.get("title", "")).strip()
            if not title:
                return _json({"error": "a task title is required"})
            if not task_id:
                slug = "-".join(title.lower().split())[:40].strip("-")
                task_id = f"{slug or 'task'}-{int(time.time())}"
            task = {"id": task_id, "title": title,
                    "status": str(params.get("status") or "open")}
            if params.get("due"):
                task["due"] = params["due"]
            if params.get("notes"):
                task["notes"] = params["notes"]
        else:
            task = {"id": task_id}
            if "title" in params:
                title = str(params.get("title") or "").strip()
                if not title:
                    return _json({"error": "a task title cannot be empty"})
                task["title"] = title
            if "status" in params and params["status"] is not None:
                task["status"] = str(params["status"])
            if "due" in params:
                task["due"] = params["due"] or None
            if "notes" in params:
                task["notes"] = params["notes"] or None
        saved = adapter.upsert_task(task)
        return _json({"ok": True, "task": saved})

    def tool_list_pending(self, params: dict) -> str:
        status = str((params or {}).get("status", "pending")).strip().lower()
        now = time.time()
        rows = self.state.list_pending(status=status)
        for row in rows:
            # Issue #56: age and deadline, so a stale backlog is visible.
            age_h = max(0.0, now - float(row["created_ts"])) / 3600.0
            row["age"] = (f"{age_h:.0f}h" if age_h < 48
                          else f"{age_h / 24:.0f}d")
            row["deadline"] = self._iso(row.get("deadline_ts"))
            row["last_reminded"] = self._iso(row.get("last_reminded_ts"))
        return _json({"pending": rows})

    def _verify_pending_evidence(self, entry: dict) -> Optional[str]:
        """Re-check a parked action's evidence against its sources.

        Returns None when the evidence still stands, or a message
        explaining why approval must not proceed (issue #20): the
        fact a decision rests on may have changed or vanished while
        the action waited. Shares its check with the look's pending
        lifecycle review (issue #56).
        """
        check = check_pending_evidence(self.adapters, self.state, entry)
        # A completed item blocks approval too: acting on work that was
        # finished after the decision was parked is acting on stale facts.
        if check.status == "ok":
            return None
        return check.detail

    def _parse_deadline(self, raw) -> tuple[bool, Optional[float], Optional[str]]:
        """Parse a user-supplied deadline into epoch seconds (issue #72).

        Returns (ok, ts, error). Empty/'off'/'none'/'clear' clears the
        deadline (True, None, None). Only ISO dates/datetimes (in local/
        configured tz) are accepted — bare numbers (e.g. '3') and past
        dates/times are rejected so a typo never expires a pending row.
        """
        if raw is None:
            return True, None, None
        if isinstance(raw, (bool, int, float)):
            return (
                False, None,
                "invalid deadline: pass an ISO date/time "
                "(YYYY-MM-DD or YYYY-MM-DDTHH:MM) or 'off' to clear",
            )
        text = str(raw).strip()
        if not text or text.lower() in ("off", "none", "clear"):
            return True, None, None
        ts = parse_due_timestamp(text, tz=self.config.timezone)
        if ts is None:
            return (
                False, None,
                "invalid deadline: pass an ISO date/time "
                "(YYYY-MM-DD or YYYY-MM-DDTHH:MM) or 'off' to clear",
            )
        now = time.time()
        date_only = (len(text) == 10 and text[4] == "-" and text[7] == "-")
        if date_only:
            if ts + 86400.0 <= now:
                return (
                    False, None,
                    "deadline is in the past; pass today or a future "
                    "ISO date/time (YYYY-MM-DD or YYYY-MM-DDTHH:MM) "
                    "or 'off' to clear",
                )
        elif ts < now - 60.0:
            return (
                False, None,
                "deadline is in the past; pass a future ISO date/time "
                "(YYYY-MM-DD or YYYY-MM-DDTHH:MM) or 'off' to clear",
            )
        return True, ts, None

    def tool_resolve_pending(self, params: dict) -> str:
        """Record the user's decision on a parked action.

        Transitions are strict (issue #20) and atomic in SQL (issue
        #31): approve, decline, and resolved only from "pending", done
        and failed only from "approved" or "running". Because the UPDATE
        guards on the expected prior status, concurrent callers across
        threads or processes (gateway and CLI) cannot both win an
        approval and double-execute a consequential action. On approval
        the stored evidence is re-verified first; a stale action stays
        pending and says why.
        """
        pending_id = int(params["id"])
        decision = str(params["decision"])
        entry = self.state.get_pending(pending_id)
        if entry is None:
            return _json({"error": f"no pending action #{pending_id}"})
        status = entry["status"]
        if entry["category"] == "update_preference" \
                and decision in ("approve", "decline"):
            return self._resolve_preference(entry, decision)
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
                    "evidence_stale": True,
                    "hint": (
                        "If this issue was already handled outside this "
                        "action, close the pending row with "
                        "decision='resolved' (or 'decline' to drop it)."
                    )})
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
        if decision == "claim":
            if not self.state.transition_pending_status(
                    pending_id, "approved", "running"):
                current = self.state.get_pending(pending_id)
                cur_status = current["status"] if current else status
                return _json({
                    "error": f"cannot claim action #{pending_id}: "
                             f"it is {cur_status}, not approved",
                    "status": cur_status})
            return _json({
                "id": pending_id,
                "status": "running",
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
        if decision == "resolved":
            if not self.state.transition_pending_status(
                    pending_id, "pending", "resolved"):
                current = self.state.get_pending(pending_id)
                cur_status = current["status"] if current else status
                return _json({
                    "error": f"cannot mark action #{pending_id} resolved: "
                             f"it is already {cur_status}",
                    "status": cur_status})
            return _json({"id": pending_id, "status": "resolved"})
        if decision in ("done", "failed"):
            # Accept completion from either 'running' (claimed) or
            # 'approved' (direct single-session execution).
            won = self.state.transition_pending_status(
                pending_id, "running", decision) or \
                self.state.transition_pending_status(
                    pending_id, "approved", decision)
            if not won:
                current = self.state.get_pending(pending_id)
                cur_status = current["status"] if current else status
                return _json({
                    "error": f"cannot mark action #{pending_id} {decision}: "
                             f"it is {cur_status}, not approved or running",
                    "status": cur_status})
            if int(entry.get("awaiting_first_surface") or 0) == 1:
                # Issue #73: a permitted action executed silently during a
                # background look-back queues a one-time notice for the
                # next scheduled check-in so it doesn't happen invisibly.
                self.state.mark_pending_surfaced(pending_id)
                self.state.add_lookback_note(
                    session_id="",
                    kind=("executed" if decision == "done"
                          else "execution_failed"),
                    summary=entry["summary"],
                )
            return _json({"id": pending_id, "status": decision})
        if decision == "set_deadline":
            if status != "pending":
                return _json({
                    "error": f"cannot set deadline on action #{pending_id}: "
                             f"it is already {status}",
                    "status": status})
            ok, deadline_ts, err = self._parse_deadline(params.get("deadline"))
            if not ok:
                return _json({"error": err})
            if not self.state.set_pending_deadline(pending_id, deadline_ts):
                current = self.state.get_pending(pending_id)
                cur_status = current["status"] if current else status
                return _json({
                    "error": f"cannot set deadline on action #{pending_id}: "
                             f"it is already {cur_status}",
                    "status": cur_status})
            iso = self._iso(deadline_ts)
            self.state.log("info", "pending_deadline_set",
                           f"#{pending_id}: {iso or 'cleared'}")
            return _json({
                "id": pending_id,
                "status": "pending",
                "deadline": iso,
                "deadline_ts": deadline_ts,
            })
        return _json({"error": f"unknown decision: {decision}"})

    # Operations a parked update_preference may apply. Only adding or
    # tightening: nothing proposed by a look removes or loosens a
    # preference the user set (issue #54).
    _PREFERENCE_OPS = ("add_never", "add_less", "less", "set_level")

    def _resolve_preference(self, entry: dict, decision: str) -> str:
        """Approve or decline a parked preference change in code, with
        no model turn, so /proactivity approve works on its own."""
        self.refresh_preferences()
        pid = int(entry["id"])
        action = entry.get("action") or {}
        op = str(action.get("operation", ""))
        value = str(action.get("value", ""))
        if decision == "decline":
            if not self.state.transition_pending_status(
                    pid, "pending", "declined"):
                return _json({"error": f"cannot decline #{pid}: it is "
                              "no longer pending"})
            self.state.add_preference_change(
                op, value, origin="proposal", status="declined",
                signal=str(action.get("signal", "")),
                cooldown_until=time.time() + TUNE_COOLDOWN_SECONDS)
            return _json({"id": pid, "status": "declined",
                          "note": "Not proposed again for 30 days."})
        if op not in self._PREFERENCE_OPS:
            return _json({"error": f"#{pid}: unsupported preference "
                          f"operation {op!r}"})
        previous = self.preferences.level
        if op == "set_level":
            order = ("off", "low", "normal", "high")
            if value not in order or order.index(value) \
                    >= order.index(previous):
                return _json({"error": f"#{pid}: set_level may only "
                              "lower the volume"})
        if not self.state.transition_pending_status(
                pid, "pending", "approved"):
            return _json({"error": f"cannot approve #{pid}: it is no "
                          "longer pending"})
        self.prefs_file.update(op, value)
        self.refresh_preferences()
        change_id = self.state.add_preference_change(
            op, value, origin="approved", status="active",
            signal=str(action.get("signal", "")), previous=previous)
        self.state.transition_pending_status(pid, "approved", "done")
        self.state.log("info", "preference_applied",
                       f"#{pid} {op} {value!r}")
        return _json({"id": pid, "status": "done", "applied": op,
                      "value": value, "change_id": change_id})

    def tool_undo_tune(self, params: dict) -> str:
        """Reverse an auto-tuned or approved preference change (issue
        #54). Without an id, the most recent active change. An undone
        change is not proposed again for 30 days."""
        self.refresh_preferences()
        raw_id = (params or {}).get("id")
        active = self.state.list_preference_changes("active")
        if raw_id not in (None, ""):
            change = self.state.get_preference_change(int(raw_id))
            if change is None or change["status"] != "active":
                return _json({"error": f"no active preference change "
                              f"#{raw_id}"})
        elif active:
            change = active[-1]
        else:
            return _json({"error": "no preference change to undo"})
        op, value = change["operation"], change["value"]
        if op == "add_less":
            self.prefs_file.update("remove_less", value)
        elif op == "add_never":
            self.prefs_file.update("remove_never", value)
        elif op in ("less", "set_level") and change.get("previous"):
            self.prefs_file.update("set_level", change["previous"])
        self.refresh_preferences()
        self.state.set_preference_change_status(
            change["id"], "undone",
            cooldown_until=time.time() + TUNE_COOLDOWN_SECONDS)
        self.state.log("info", "preference_undone",
                       f"#{change['id']} {op} {value!r}")
        return _json({"ok": True, "undone": change["id"],
                      "operation": op, "value": value})

    def tool_update_preferences(self, params: dict) -> str:
        action = str(params["action"])
        value = str(params.get("value", ""))
        prefs = self.prefs_file.update(action, value)
        # A tuned entry removed by hand counts as undone, so a later
        # bare "undo" targets the change the user actually means.
        reversed_op = {"remove_less": "add_less",
                       "remove_never": "add_never"}.get(action)
        if reversed_op and value.strip():
            for ch in self.state.list_preference_changes("active"):
                if ch["operation"] == reversed_op \
                        and ch["value"].lower() == value.strip().lower():
                    self.state.set_preference_change_status(
                        ch["id"], "undone",
                        cooldown_until=time.time() + TUNE_COOLDOWN_SECONDS)
        # Track permit grant/revoke timestamps for `/proactivity permits`
        # (issue #39).
        if action == "add_permit" and value.strip():
            self.state.record_permit_granted(normalize_category(value))
        elif action == "remove_permit" and value.strip():
            self.state.remove_permit_history(normalize_category(value))
        self.refresh_preferences()
        return _json({
            "ok": True,
            "tell_about": prefs.tell_about,
            "never_about": prefs.never_about,
            "less_about": prefs.less_about,
            "auto_tune": prefs.auto_tune,
            "goals": prefs.goals,
            "people": prefs.people,
            "archived_goals": prefs.archived_goals,
            "windows": prefs.windows,
            "level": prefs.level,
            "quiet_hours": prefs.quiet_hours,
            "permits": sorted(prefs.permits),
            "paused_until": prefs.paused_until,
        })

    def tool_activity_log(self, params: dict) -> str:
        """Plain-language timeline of what proactivity did and why
        (issue #39)."""
        period = str(params.get("period", "week")).strip().lower()
        if period not in ("today", "week"):
            return _json({"error": "period must be 'today' or 'week'"})
        now = time.time()
        tz = self.config.resolve_timezone()
        if period == "today":
            start_dt = datetime.now(tz=tz).replace(
                hour=0, minute=0, second=0, microsecond=0)
            since_ts = start_dt.timestamp()
        else:
            since_ts = now - 7 * 86400.0

        looks = self.state.list_look_history(since_ts)
        timeline = []
        lines = [f"Proactivity activity ({period}):"]
        for entry in looks:
            when = datetime.fromtimestamp(entry["ts"], tz=tz).strftime(
                "%Y-%m-%d %H:%M")
            exec_items = []
            for pid in entry.get("execute_action_ids", []):
                row = self.state.get_pending(int(pid))
                if row:
                    exec_items.append({
                        "summary": row["summary"],
                        "status": row["status"],
                    })
            for summary in entry.get("executed", []):
                exec_items.append({"summary": summary, "status": "done"})
            dec_items = []
            for pid in entry.get("decision_ids", []):
                row = self.state.get_pending(int(pid))
                if row:
                    dec_items.append({
                        "id": row["id"],
                        "summary": row["summary"],
                        "status": row["status"],
                    })
            item = {
                "when": when,
                "window": entry["window"],
                "delivered": entry.get("delivered", []),
                "captured": entry.get("captured", []),
                "actions": exec_items,
                "decisions": dec_items,
                "dropped": int(entry.get("dropped", 0)),
                "rejected": int(entry.get("rejected", 0)),
                "held": int(entry.get("held", 0)),
                "blocked_topics": entry.get("blocked_topics", []),
                "capped_by_level": int(entry.get("capped_by_level", 0)),
                "merged": entry.get("merged", []),
                "reminded_ids": entry.get("reminded_ids", []),
                "expired_ids": entry.get("expired_ids", []),
                "health_notices": entry.get("health_notices", []),
                "coverage_notes": entry.get("coverage_notes", []),
            }
            timeline.append(item)
            parts = []
            if item["delivered"]:
                parts.append(
                    "delivered: " + "; ".join(item["delivered"]))
            if item["captured"]:
                parts.append(
                    "captured silently: " + "; ".join(item["captured"]))
            if exec_items:
                parts.append("permitted actions: " + "; ".join(
                    f"{a['summary']} ({a['status']})" for a in exec_items))
            if dec_items:
                parts.append("decisions: " + "; ".join(
                    f"#{d['id']} {d['summary']} ({d['status']})"
                    for d in dec_items))
            if item["merged"]:
                parts.append("merged duplicates: " + "; ".join(
                    f"{m['dropped']!r} into {m['kept']!r} "
                    f"({' + '.join(m['sources'])})"
                    for m in item["merged"]))
            if item["reminded_ids"]:
                parts.append("reminded: " + ", ".join(
                    f"#{pid}" for pid in item["reminded_ids"]))
            if item["expired_ids"]:
                parts.append("expired unanswered: " + ", ".join(
                    f"#{pid}" for pid in item["expired_ids"]))
            if item["health_notices"]:
                parts.append("source health: " + "; ".join(
                    h.removeprefix("Source health: ")
                    for h in item["health_notices"]))
            if item["coverage_notes"]:
                parts.append("coverage note sent for: " + ", ".join(
                    item["coverage_notes"]))
            counts = []
            if item["dropped"]:
                counts.append(f"{item['dropped']} dropped")
            if item["held"]:
                counts.append(f"{item['held']} held")
            if item["blocked_topics"]:
                topics = ", ".join(sorted(set(item["blocked_topics"])))
                counts.append(
                    f"{len(item['blocked_topics'])} blocked ({topics})")
            if item["capped_by_level"]:
                counts.append(f"{item['capped_by_level']} capped by level")
            if counts:
                parts.append("filtered: " + ", ".join(counts))
            detail = " | ".join(parts) if parts else "nothing to surface"
            lines.append(f"- [{when}] {item['window']} look: {detail}")
        if not timeline:
            lines.append("- No looks recorded in this period.")
        changes = self.state.list_preference_changes(since_ts=since_ts)
        if changes:
            lines.append("Preference changes:")
            verbs = {"active": "applied", "undone": "undone",
                     "decayed": "lapsed after 60 days",
                     "declined": "declined"}
            for ch in changes:
                when = datetime.fromtimestamp(
                    ch["updated_ts"] or ch["ts"], tz=tz).strftime(
                    "%Y-%m-%d %H:%M")
                why = f" ({ch['signal']})" if ch["signal"] else ""
                lines.append(
                    f"- [{when}] #{ch['id']} {ch['operation']} "
                    f"{ch['value']!r}, {ch['origin']}, "
                    f"{verbs.get(ch['status'], ch['status'])}{why}")
        recent_delivered = [
            {
                "id": int(r["id"]),
                "when": datetime.fromtimestamp(
                    float(r["ts"]), tz=tz).strftime("%Y-%m-%d %H:%M"),
                "kind": r["kind"],
                "summary": r["summary"],
                "topic": str(r.get("topic") or ""),
                "source": str(r.get("source") or ""),
            }
            for r in reversed(self.state.delivered_since(since_ts)[-50:])
        ]
        return _json({
            "period": period,
            "looks": timeline,
            "recent_delivered": recent_delivered,
            "preference_changes": changes,
            "summary_text": "\n".join(lines),
        })

    def tool_feedback(self, params: dict) -> str:
        """Record user feedback on a delivered item (issue #41):
        handled, not_useful, or never (adds a never-list entry in one step)."""
        delivered_id = int(params["delivered_id"])
        feedback = str(params["feedback"]).strip().lower()
        if feedback not in ("handled", "not_useful", "never", "useful"):
            return _json({
                "error": "feedback must be 'handled', 'not_useful', "
                         "'useful', or 'never'"
            })
        row = self.state.get_delivered(delivered_id)
        if row is None:
            return _json({"error": f"no delivered item #{delivered_id}"})
        # Issue #54: feedback inherits the delivered item's topic and
        # source when none is given, so it groups into patterns.
        raw_topic = str(params.get("topic") or "").strip()
        topic = normalize_topic(raw_topic) if raw_topic \
            else str(row.get("topic") or "")
        if feedback == "never":
            never_value = raw_topic or topic or row["summary"]
            self.prefs_file.update("add_never", never_value)
            self.refresh_preferences()
            topic = topic or normalize_topic(never_value)
        if feedback == "not_useful" and topic:
            for ch in self.state.list_preference_changes("active"):
                if ch["operation"] == "add_less" \
                        and ch["value"].lower() == topic.lower():
                    self.state.reinforce_preference_change(ch["id"])
        fid = self.state.record_feedback(
            delivered_id=delivered_id,
            feedback=feedback,
            topic=topic,
            summary=row["summary"],
            kind=row["kind"],
            refs=row["refs"],
            source=str(row.get("source") or ""),
        )
        return _json({
            "ok": True,
            "feedback_id": fid,
            "delivered_id": delivered_id,
            "feedback": feedback,
            "topic": topic or None,
        })

    def _format_permits(self) -> str:
        """List active permits with their grant timestamps (issue #39)."""
        self.refresh_preferences()
        history = self.state.list_permit_history()
        entries = []
        for cat in sorted(self.preferences.permits):
            norm = normalize_category(cat)
            ts = history.get(norm)
            if ts is None:
                # Sync permits added by hand-editing PROACTIVITY.md.
                self.state.record_permit_granted(norm)
                ts = self.state.list_permit_history().get(norm)
            granted_iso = datetime.fromtimestamp(ts, tz=timezone.utc).strftime(
                "%Y-%m-%d %H:%M UTC") if ts else "unknown"
            entries.append({"category": norm, "granted_at": granted_iso})
        if not entries:
            return "No standing permits granted."
        lines = ["Standing permits:"] + [
            f"- {e['category']} (granted {e['granted_at']})" for e in entries
        ]
        return "\n".join(lines)

    def _slash_approve(self, pending_id: int) -> str:
        """Approve a pending action from a slash command (issue #38).

        A slash command does not run an LLM turn, so after approving we
        try `ctx.inject_message` to queue an agent turn that executes
        the action and resolves it done/failed. When injection is not
        available (or denied), return clear plain text so the user knows
        how to trigger execution instead of showing agent-facing tool JSON.
        """
        raw = json.loads(self.tool_resolve_pending(
            {"id": pending_id, "decision": "approve"}))
        if "error" in raw:
            return f"Could not approve #{pending_id}: {raw['error']}"
        entry = self.state.get_pending(pending_id)
        summary = entry["summary"] if entry else f"action #{pending_id}"
        if raw.get("status") == "done":
            # Applied in code (preference changes, issue #54).
            return (f"Applied #{pending_id}: {raw.get('applied')} "
                    f"{raw.get('value')!r}. /proactivity undo reverses it.")
        injected = False
        inject_fn = getattr(self.ctx, "inject_message", None) \
            if self.ctx is not None else None
        if callable(inject_fn):
            prompt = (
                f"Execute approved proactivity action #{pending_id} "
                f"({summary}): first call proactivity_resolve_pending("
                f"id={pending_id}, decision='claim') to claim it "
                f"atomically (stop if the claim fails because another "
                f"session already claimed it), run the returned action "
                f"payload with your tools, then call "
                f"proactivity_resolve_pending(id={pending_id}, "
                f"decision='done') (or 'failed' if execution fails)."
            )
            try:
                injected = bool(inject_fn(prompt))
            except Exception as exc:
                self.state.log("warning", "slash_approve_inject_failed",
                               f"#{pending_id}: {exc}")
                injected = False
        if injected:
            return (f"Approved #{pending_id} ({summary}). "
                    "Queued an agent turn to run it.")
        return (f"Approved #{pending_id} ({summary}). "
                f"Say 'run #{pending_id}' in chat to execute it.")

    def _interactive_decide(self) -> str:
        """Use Hermes `ctx.ask_choice` inside a sync slash-command
        handler to approve or decline a pending action in one step
        (issue #38)."""
        pending = self.state.list_pending()
        if not pending:
            return "No pending decisions."
        ask_choice = getattr(self.ctx, "ask_choice", None) \
            if self.ctx is not None else None
        if not callable(ask_choice):
            lines = ["Pending decisions (use /proactivity approve <id> "
                     "or /proactivity decline <id>):"]
            for p in pending:
                lines.append(f"- #{p['id']}: {p['summary']}")
            return "\n".join(lines)
        choices = [
            {"value": str(p["id"]),
             "label": f"#{p['id']} {p['summary']}"}
            for p in pending
        ]
        picked = ask_choice("Choose a pending decision:", choices)
        if not picked:
            return "Cancelled."
        action = ask_choice(
            f"Decision for #{picked}:",
            [
                {"value": "approve", "label": "Approve"},
                {"value": "decline", "label": "Decline"},
                {"value": "cancel", "label": "Cancel"},
            ],
        )
        if action == "approve":
            return self._slash_approve(int(picked))
        if action == "decline":
            return self.tool_resolve_pending(
                {"id": int(picked), "decision": "decline"})
        return "Cancelled."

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
            if cmd == "decide":
                return self._interactive_decide()
            if cmd == "approve":
                if not rest.strip().isdigit():
                    return "Usage: /proactivity approve <id>"
                return self._slash_approve(int(rest.strip()))
            if cmd == "decline":
                if not rest.strip().isdigit():
                    return _json({"error": "Usage: /proactivity decline <id>"})
                return self.tool_resolve_pending(
                    {"id": int(rest.strip()), "decision": "decline"})
            if cmd == "resolved":
                if not rest.strip().isdigit():
                    return _json({"error": "Usage: /proactivity resolved <id>"})
                return self.tool_resolve_pending(
                    {"id": int(rest.strip()), "decision": "resolved"})
            if cmd == "deadline":
                dl_parts = rest.strip().split(maxsplit=1)
                if len(dl_parts) != 2 or not dl_parts[0].isdigit():
                    return _json({
                        "error": "Usage: /proactivity deadline <id> "
                                 "<YYYY-MM-DD|YYYY-MM-DDTHH:MM|off>"})
                return self.tool_resolve_pending({
                    "id": int(dl_parts[0]),
                    "decision": "set_deadline",
                    "deadline": dl_parts[1],
                })
            if cmd == "log":
                period = rest.strip() or "week"
                out = json.loads(self.tool_activity_log({"period": period}))
                if "error" in out:
                    return _json(out)
                return out["summary_text"]
            if cmd == "undo":
                arg = rest.strip()
                if arg and not arg.isdigit():
                    return "Usage: /proactivity undo [change id]"
                return self.tool_undo_tune({"id": arg or None})
            if cmd == "autotune":
                return self.tool_update_preferences(
                    {"action": "set_auto_tune", "value": rest})
            if cmd == "permits":
                return self._format_permits()
            if cmd == "feedback":
                fb_parts = rest.strip().split(maxsplit=2)
                if len(fb_parts) < 2 or not fb_parts[0].isdigit():
                    return _json({
                        "error": "Usage: /proactivity feedback "
                                 "<delivered_id> "
                                 "<handled|not_useful|useful|never> "
                                 "[topic]"})
                payload = {
                    "delivered_id": int(fb_parts[0]),
                    "feedback": fb_parts[1],
                }
                if len(fb_parts) == 3:
                    payload["topic"] = fb_parts[2]
                return self.tool_feedback(payload)
            if cmd == "goal":
                return self.tool_update_preferences(
                    {"action": "add_goal", "value": rest})
            if cmd == "ungoal":
                return self.tool_update_preferences(
                    {"action": "remove_goal", "value": rest})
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
            if cmd == "more":
                return self.tool_update_preferences(
                    {"action": "more", "value": ""})
            if cmd == "less":
                return self.tool_update_preferences(
                    {"action": "less", "value": ""})
            if cmd == "off":
                return self.tool_update_preferences(
                    {"action": "set_level", "value": "off"})
            if cmd == "quiet":
                return self.tool_update_preferences(
                    {"action": "set_quiet_hours", "value": rest})
            if cmd == "pause":
                return self.tool_update_preferences(
                    {"action": "pause_until", "value": rest})
            if cmd == "resume":
                return self.tool_update_preferences(
                    {"action": "resume", "value": ""})
        except Exception as exc:
            return _json({"error": str(exc)})
        return ("Usage: /proactivity [status|pending|decide|approve <id>|"
                "decline <id>|deadline <id> <YYYY-MM-DD|off>|"
                "log [today|week]|permits|"
                "feedback <id> <handled|not_useful|useful|never> [topic]|"
                "undo [id]|autotune <soft|ask|off>|"
                "goal <text>|ungoal <text>|never <topic>|tell <topic>|"
                "permit <category>|unpermit <category>|"
                "more|less|off|quiet <HH:MM-HH:MM|off>|"
                "pause <YYYY-MM-DD>|resume]")

    # -- hooks ---------------------------------------------------------------------

    def hook_session_start(self, **kwargs) -> None:
        self.state.log("info", "session_start",
                       str(kwargs.get("session_id", "")))
        if not self._cron_needs_retry or self.ctx is None:
            return
        if self._is_cron_session(kwargs):
            return
        # If register(ctx) ran before Hermes built-in tools were
        # registered or in a session without the cron tool, keep retrying
        # on non-cron session starts until dispatch actually succeeds
        # (#82, #97).
        manifest_path = (
            self.cron_backend.path
            if isinstance(self.cron_backend, ManifestCronBackend)
            else self.config.data_dir / "cron-jobs.json"
        )
        backend, lines = register_triggers(
            self.ctx, self.config, self.state, initial_load=False)
        self.cron_backend = backend
        self.cron_lines = lines
        if isinstance(backend, DeferredCronBackend):
            self._cron_needs_retry = True
            self._cron_deferred_attempts += 1
        elif isinstance(backend, ManifestCronBackend):
            self._cron_needs_retry = True
            self._cron_retry_failures += 1
        else:
            self._cron_needs_retry = False
            self._cron_retry_failures = 0
            self._cron_deferred_attempts = 0
            for line in lines:
                self.state.log("info", "cron_registration_retry", line)
            try:
                manifest_path.unlink(missing_ok=True)
            except OSError:
                pass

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
        context: dict[str, Any] = {}
        for key in ("platform", "model", "task_id", "user_id",
                    "chat_id", "transcript_path", "session_key",
                    "scope_id", "chat_type", "thread_id"):
            if key in kwargs:
                context[key] = str(kwargs[key])
        if isinstance(kwargs.get("origin"), dict):
            context["origin"] = kwargs["origin"]
        self.state.record_session_end(session_id, time.time(), context)


def skill_path() -> Path:
    return Path(__file__).resolve().parent.parent / "skills" / "proactivity" / "SKILL.md"
