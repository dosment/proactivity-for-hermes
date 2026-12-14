"""Install configuration for the proactivity plugin.

Configuration is a JSON file named config.json inside the plugin data
directory. Every field has a default so the plugin runs with zero config;
an install overrides only what it needs. Secrets are never stored in the
config file: adapters name an environment variable that holds each secret.

Data directory resolution order (issue #24):
  1. PROACTIVITY_DATA_DIR environment variable
  2. ctx.state.data_dir, the profile-scoped directory Hermes exposes
     on the plugin context (<HERMES_HOME>/plugin-data/<namespace>)
  3. $HERMES_HOME/plugin-data/proactivity
  4. ~/.hermes/plugin-data/proactivity

A malformed config.json or an invalid value never stops the plugin
from loading (issue #25): the offending value falls back to its default
and the problem is recorded on Config.config_error, where the status
tool surfaces it.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from datetime import datetime, tzinfo
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

_TIME_RE = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")
_ROUTES = ("chat", "channel", "both")


def default_data_dir(ctx=None) -> Path:
    env = os.environ.get("PROACTIVITY_DATA_DIR")
    if env:
        return Path(env).expanduser()
    if ctx is not None:
        state = getattr(ctx, "state", None)
        data_dir = getattr(state, "data_dir", None)
        if data_dir:
            return Path(data_dir).expanduser()
    hermes_home = os.environ.get("HERMES_HOME")
    base = Path(hermes_home).expanduser() if hermes_home \
        else Path.home() / ".hermes"
    return base / "plugin-data" / "proactivity"


@dataclass
class Config:
    data_dir: Path = field(default_factory=default_data_dir)
    # Local "HH:MM" times for the three scheduled looks.
    look_times: dict = field(default_factory=lambda: {
        "morning": "07:00",
        "afternoon": "13:00",
        "evening": "19:00",
    })
    # Minutes after a session ends before its look-back becomes due.
    idle_delay_minutes: int = 30
    # Delivery route: "chat", "channel", or "both".
    delivery_route: str = "chat"
    # Gateway channel name used when the route includes "channel".
    delivery_channel: str = ""
    # Dry run: looks produce a full report but deliver nothing and
    # change no state.
    dry_run: bool = False
    # How many looks re-verify a held candidate before it expires.
    held_max_attempts: int = 3
    # Look-ahead hours per scheduled window (issue #34).
    lookahead_hours: dict = field(default_factory=lambda: {
        "morning": 36.0,
        "afternoon": 0.0,
        "evening": 30.0,
    })
    # Optional IANA timezone (e.g. "America/Chicago") for date-only and
    # floating look-ahead times. Empty falls back to the system local tz.
    timezone: str = ""
    # Urgent lane settings (issue #35): off by default.
    urgent: dict = field(default_factory=lambda: {
        "enabled": False,
        "interval_minutes": 15,
        "override_quiet_hours": False,
    })
    # Per-adapter settings, keyed by adapter name. See adapters/.
    adapters: dict = field(default_factory=dict)
    # Set when config.json had a problem that was defaulted over.
    config_error: Optional[str] = None

    @property
    def state_db_path(self) -> Path:
        return self.data_dir / "state.db"

    @property
    def preferences_path(self) -> Path:
        return self.data_dir / "PROACTIVITY.md"

    @property
    def tasks_path(self) -> Path:
        return self.data_dir / "tasks.json"

    def resolve_timezone(self) -> tzinfo:
        """Return the configured ZoneInfo or the host's current local tz."""
        if self.timezone:
            try:
                return ZoneInfo(self.timezone)
            except Exception:
                pass
        return datetime.now().astimezone().tzinfo

    @classmethod
    def load(cls, data_dir: Path | None = None,
             ctx=None) -> "Config":
        base = Path(data_dir) if data_dir is not None \
            else default_data_dir(ctx)
        cfg = cls(data_dir=base)
        errors: list[str] = []
        path = base / "config.json"
        if path.exists():
            raw: Any = None
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(raw, dict):
                    raise ValueError("config.json must hold a JSON object")
            except Exception as exc:
                errors.append(f"config.json ignored: {exc}")
                raw = None
            if raw is not None:
                cfg._apply(raw, errors)
        if errors:
            cfg.config_error = "; ".join(errors)
        cfg.data_dir.mkdir(parents=True, exist_ok=True)
        return cfg

    def _apply(self, raw: dict, errors: list[str]) -> None:
        if "look_times" in raw and isinstance(raw["look_times"], dict):
            for window, hhmm in raw["look_times"].items():
                if isinstance(hhmm, str) and _TIME_RE.match(hhmm):
                    self.look_times[window] = hhmm
                else:
                    errors.append(
                        f"look_times.{window} is not a valid HH:MM "
                        f"time: {hhmm!r}; keeping the default")
        if "idle_delay_minutes" in raw:
            try:
                self.idle_delay_minutes = int(raw["idle_delay_minutes"])
            except (TypeError, ValueError):
                errors.append("idle_delay_minutes is not a number; "
                              "keeping the default")
        if "delivery_route" in raw:
            route = str(raw["delivery_route"])
            if route in _ROUTES:
                self.delivery_route = route
            else:
                errors.append(
                    f"delivery_route must be one of {_ROUTES}, got "
                    f"{route!r}; keeping 'chat'")
        if "delivery_channel" in raw:
            self.delivery_channel = str(raw["delivery_channel"])
        if "dry_run" in raw:
            self.dry_run = bool(raw["dry_run"])
        if "held_max_attempts" in raw:
            try:
                self.held_max_attempts = max(
                    1, int(raw["held_max_attempts"]))
            except (TypeError, ValueError):
                errors.append("held_max_attempts is not a number; "
                              "keeping the default")
        if "lookahead_hours" in raw and isinstance(raw["lookahead_hours"], dict):
            for window, hours in raw["lookahead_hours"].items():
                try:
                    self.lookahead_hours[str(window)] = max(0.0, float(hours))
                except (TypeError, ValueError):
                    errors.append(
                        f"lookahead_hours.{window} is not a number; "
                        "keeping the default")
        if "timezone" in raw:
            tz_val = str(raw["timezone"] or "").strip()
            if not tz_val:
                self.timezone = ""
            else:
                try:
                    ZoneInfo(tz_val)
                    self.timezone = tz_val
                except Exception:
                    errors.append(
                        f"timezone is not a valid IANA zone: {tz_val!r}; "
                        "falling back to system timezone")
        if "urgent" in raw and isinstance(raw["urgent"], dict):
            u = raw["urgent"]
            if "enabled" in u:
                self.urgent["enabled"] = bool(u["enabled"])
            if "interval_minutes" in u:
                try:
                    self.urgent["interval_minutes"] = max(
                        1, min(59, int(u["interval_minutes"])))
                except (TypeError, ValueError):
                    errors.append(
                        "urgent.interval_minutes is not a number; "
                        "keeping the default")
            if "override_quiet_hours" in u:
                self.urgent["override_quiet_hours"] = bool(
                    u["override_quiet_hours"])
        if "adapters" in raw and isinstance(raw["adapters"], dict):
            self.adapters = dict(raw["adapters"])


def cron_expression(hhmm: str) -> str:
    """Convert a local "HH:MM" time into a daily cron expression."""
    if not isinstance(hhmm, str) or not _TIME_RE.match(hhmm):
        raise ValueError(f"invalid look time: {hhmm!r} (want HH:MM)")
    hour, minute = hhmm.split(":")
    return f"{int(minute)} {int(hour)} * * *"
