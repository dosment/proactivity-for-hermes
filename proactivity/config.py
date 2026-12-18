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
_ROUTES = ("home", "chat", "channel", "both", "active_chat")

# Home-channel platform resolution order, matching Hermes's
# cron.scheduler_delivery._HOME_TARGET_PRIORITY.
HOME_CHANNEL_PLATFORMS = (
    "matrix", "telegram", "discord", "slack", "signal", "mattermost",
    "sms", "email", "dingtalk", "feishu", "wecom", "weixin",
    "bluebubbles", "qqbot", "whatsapp", "whatsapp_cloud",
)
_LEGACY_HOME_ENV_VARS = {"QQBOT_HOME_CHANNEL": "QQ_HOME_CHANNEL"}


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


def resolve_hermes_home(ctx=None,
                        config: Optional["Config"] = None) -> Optional[Path]:
    """Locate the profile-scoped `<HERMES_HOME>` directory (issues #84, #87).

    Resolves from `ctx.state.data_dir` or `config.data_dir` only when it
    lives inside `<HERMES_HOME>/plugin-data/<ns>`. Returns None for
    standalone temp directories used by unit tests so tests never read
    a live user's `~/.hermes/state.db` or `~/.hermes/cron/`.
    """
    if ctx is not None:
        state = getattr(ctx, "state", None)
        data_dir = getattr(state, "data_dir", None)
        if data_dir:
            p = Path(data_dir).expanduser()
            if p.parent.name == "plugin-data":
                return p.parent.parent
    if config is not None:
        if config.data_dir.parent.name == "plugin-data":
            return config.data_dir.parent.parent
        return None
    hermes_home = os.environ.get("HERMES_HOME")
    if hermes_home:
        return Path(hermes_home).expanduser()
    return None


def _parse_yaml_home_channels_fallback(text: str) -> dict[str, str]:
    """Minimal stdlib parser for `platforms.<name>.home_channel.chat_id`
    when PyYAML is unavailable."""
    found: dict[str, str] = {}
    in_platforms = False
    plat_indent: Optional[int] = None
    cur_plat: Optional[str] = None
    in_home = False
    home_indent: Optional[int] = None
    for raw_line in text.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))
        if indent == 0:
            in_platforms = stripped == "platforms:"
            plat_indent = None
            cur_plat = None
            in_home = False
            home_indent = None
            continue
        if not in_platforms:
            continue
        if plat_indent is None or indent <= plat_indent:
            if ":" in stripped:
                key, _, val = stripped.partition(":")
                if not val.strip():
                    plat_indent = indent
                    cur_plat = key.strip().strip("'\"").lower()
                    in_home = False
                    home_indent = None
                    continue
        if cur_plat is None:
            continue
        if in_home and home_indent is not None and indent <= home_indent:
            in_home = False
            home_indent = None
        if not in_home:
            if stripped.startswith("home_channel:"):
                _, _, val = stripped.partition(":")
                val = val.strip().strip("'\"")
                if val and val.lower() not in ("null", "none", "~"):
                    found[cur_plat] = val
                else:
                    in_home = True
                    home_indent = indent
        else:
            if stripped.startswith("chat_id:"):
                _, _, val = stripped.partition(":")
                val = val.split("#", 1)[0].strip().strip("'\"")
                if val and val.lower() not in ("null", "none", "~"):
                    found[cur_plat] = val
    return found


def _read_hermes_config_home_channels(hermes_home: Optional[Path]
                                      ) -> dict[str, str]:
    """Read `platforms.<name>.home_channel.chat_id` from `<HERMES_HOME>/config.yaml`."""
    if hermes_home is None:
        return {}
    cfg_path = Path(hermes_home) / "config.yaml"
    if not cfg_path.is_file():
        return {}
    try:
        text = cfg_path.read_text(encoding="utf-8")
    except OSError:
        return {}
    try:
        import yaml  # type: ignore
        data = yaml.safe_load(text)
    except Exception:
        return _parse_yaml_home_channels_fallback(text)
    if not isinstance(data, dict):
        return {}
    platforms = data.get("platforms")
    if not isinstance(platforms, dict):
        return {}
    found: dict[str, str] = {}
    for plat_name, plat_cfg in platforms.items():
        if not isinstance(plat_cfg, dict):
            continue
        home = plat_cfg.get("home_channel")
        chat_id = ""
        if isinstance(home, dict):
            raw_cid = home.get("chat_id")
            if raw_cid is not None:
                chat_id = str(raw_cid).strip()
        elif isinstance(home, str):
            chat_id = home.strip()
        if chat_id:
            found[str(plat_name).strip().lower()] = chat_id
    return found


def _env_home_channel(platform: str,
                      env: Optional[dict[str, str]] = None) -> str:
    """Return `<PLATFORM>_HOME_CHANNEL` from `env`, Hermes secret scope, or
    `os.environ` (checking legacy aliases such as `QQ_HOME_CHANNEL`)."""
    primary = f"{platform.strip().upper()}_HOME_CHANNEL"
    keys = [primary]
    legacy = _LEGACY_HOME_ENV_VARS.get(primary)
    if legacy:
        keys.append(legacy)
    if env is not None:
        for key in keys:
            val = str(env.get(key) or "").strip()
            if val:
                return val
        return ""
    get_secret = None
    try:
        from agent.secret_scope import get_secret as _get_secret  # type: ignore
        get_secret = _get_secret
    except Exception:
        get_secret = None
    for key in keys:
        raw = (get_secret(key, "") if get_secret is not None
               else os.environ.get(key, ""))
        val = str(raw or "").strip()
        if val:
            return val
    return ""


def resolve_home_channel_chat_id(platform: str,
                                 config: Optional["Config"] = None,
                                 ctx=None,
                                 env: Optional[dict[str, str]] = None) -> str:
    """Resolve the configured home-channel chat ID for one Hermes platform."""
    plat = str(platform or "").strip().lower()
    if not plat:
        return ""
    from_env = _env_home_channel(plat, env=env)
    if from_env:
        return from_env
    hermes_home = resolve_hermes_home(ctx, config)
    return _read_hermes_config_home_channels(hermes_home).get(plat, "")


def resolve_home_channel_platform(config: Optional["Config"] = None,
                                  ctx=None,
                                  env: Optional[dict[str, str]] = None
                                  ) -> tuple[Optional[str], Optional[str]]:
    """Return `(platform, chat_id)` for the install's primary Hermes home
    channel, or `(None, None)` when no gateway home channel is configured.

    Follows Hermes's own platform priority (`HOME_CHANNEL_PLATFORMS`, then
    any additional platforms configured in `<HERMES_HOME>/config.yaml`).
    Only reads `config.yaml` when `resolve_hermes_home(ctx, config)` finds
    a real Hermes profile directory, so isolated unit tests never pick up
    the host's `~/.hermes/config.yaml`.
    """
    hermes_home = resolve_hermes_home(ctx, config)
    from_yaml = _read_hermes_config_home_channels(hermes_home)
    ordered = list(HOME_CHANNEL_PLATFORMS) + sorted(
        p for p in from_yaml if p not in HOME_CHANNEL_PLATFORMS
    )
    for plat in ordered:
        chat_id = _env_home_channel(plat, env=env) or from_yaml.get(plat, "")
        if chat_id:
            return plat, chat_id
    return None, None


@dataclass
class Config:
    data_dir: Path = field(default_factory=default_data_dir)
    # Local "HH:MM" times for the three scheduled looks.
    look_times: dict = field(default_factory=lambda: {
        "morning": "07:00",
        "afternoon": "13:00",
        "evening": "19:00",
    })
    # Optional day rules per window (issue #59): window -> sorted list
    # of day numbers, 0=Sunday .. 6=Saturday (cron numbering). A window
    # missing from this dict runs every day.
    look_days: dict = field(default_factory=dict)
    # Minutes after a session ends before its look-back becomes due.
    idle_delay_minutes: int = 30
    # Delivery route: "home" (default — auto-targets the install's
    # configured Hermes home channel), "active_chat" (injects into the
    # most recent live chat when gateway injection is enabled, falling
    # back to "home"), "chat", "channel", or "both".
    delivery_route: str = "home"
    # Gateway channel name used when the route is "channel" or "both"
    # (or optional platform override when the route is "home").
    delivery_channel: str = ""
    # Dry run: looks produce a full report but deliver nothing and
    # change no state.
    dry_run: bool = False
    # How many looks re-verify a held candidate before it expires.
    held_max_attempts: int = 3
    # Max nudges on an unanswered undated parked decision before it rests
    # quietly until TTL (issue #86).
    undated_max_nudges: int = 2
    # Hours of recent live chat context to inspect in collect_brief (#87).
    recent_chat_hours: float = 3.0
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
            for window, spec in raw["look_times"].items():
                # Issue #59: "HH:MM" (daily) or {"time": "HH:MM",
                # "days": ["mon", ...] | "weekdays" | "weekends"}.
                hhmm, days = spec, None
                if isinstance(spec, dict):
                    hhmm = spec.get("time")
                    if "days" in spec:
                        try:
                            days = parse_days(spec["days"])
                        except ValueError as exc:
                            errors.append(
                                f"look_times.{window}.days: {exc}; "
                                "running every day")
                if isinstance(hhmm, str) and _TIME_RE.match(hhmm):
                    self.look_times[window] = hhmm
                    if days is not None and len(days) < 7:
                        self.look_days[window] = days
                    else:
                        self.look_days.pop(window, None)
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
                    f"{route!r}; keeping 'home'")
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
        if "undated_max_nudges" in raw:
            try:
                self.undated_max_nudges = max(
                    1, int(raw["undated_max_nudges"]))
            except (TypeError, ValueError):
                errors.append("undated_max_nudges is not a number; "
                              "keeping the default")
        if "recent_chat_hours" in raw:
            try:
                self.recent_chat_hours = max(
                    0.0, float(raw["recent_chat_hours"]))
            except (TypeError, ValueError):
                errors.append("recent_chat_hours is not a number; "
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
            if "days" in u:
                try:
                    self.urgent["days"] = parse_days(u["days"])
                except ValueError as exc:
                    errors.append(f"urgent.days: {exc}; using the "
                                  "scheduled looks' days")
        if "adapters" in raw and isinstance(raw["adapters"], dict):
            self.adapters = dict(raw["adapters"])


    def urgent_days(self) -> Optional[list[int]]:
        """Days the urgent lane may run (issue #59): urgent.days when
        set, else the union of the scheduled looks' days. None means
        every day."""
        explicit = self.urgent.get("days")
        if explicit is not None:
            return list(explicit) if len(explicit) < 7 else None
        union: set[int] = set()
        for window in self.look_times:
            days = self.look_days.get(window)
            if days is None:
                return None
            union.update(days)
        return sorted(union) if union and len(union) < 7 else None

    def days_for(self, window: str) -> Optional[list[int]]:
        if window == "urgent":
            return self.urgent_days()
        if window == "lookback":
            return None
        return self.look_days.get(window)


DAY_NAMES = ("sun", "mon", "tue", "wed", "thu", "fri", "sat")
_DAY_LOOKUP = {name: i for i, names in enumerate((
    ("sun", "sunday"), ("mon", "monday"), ("tue", "tues", "tuesday"),
    ("wed", "weds", "wednesday"), ("thu", "thur", "thurs", "thursday"),
    ("fri", "friday"), ("sat", "saturday"))) for name in names}
_DAY_ALIASES = {
    "weekdays": [1, 2, 3, 4, 5],
    "weekends": [0, 6],
    "daily": list(range(7)),
    "everyday": list(range(7)),
}


def parse_days(raw) -> list[int]:
    """Day rules to sorted cron day numbers (0=Sunday). Accepts a list
    of names ("mon", "Tuesday"), numbers 0-6, or "weekdays" /
    "weekends" / "daily"."""
    if isinstance(raw, str):
        key = raw.strip().lower()
        if key in _DAY_ALIASES:
            return list(_DAY_ALIASES[key])
        raw = [p for p in re.split(r"[,\s]+", key) if p]
    if not isinstance(raw, (list, tuple)) or not raw:
        raise ValueError(f"days must be a non-empty list, got {raw!r}")
    out: set[int] = set()
    for entry in raw:
        if isinstance(entry, bool):
            raise ValueError(f"unknown day {entry!r}")
        if isinstance(entry, int) and 0 <= entry <= 6:
            out.add(entry)
            continue
        name = str(entry).strip().lower()
        if name not in _DAY_LOOKUP:
            raise ValueError(f"unknown day {entry!r}")
        out.add(_DAY_LOOKUP[name])
    return sorted(out)


def cron_days(days: Optional[list[int]]) -> str:
    """Canonical numeric cron day-of-week field: "*", "1-5", "0,6"."""
    if not days or len(set(days)) >= 7:
        return "*"
    days = sorted(set(days))
    parts: list[str] = []
    start = prev = days[0]
    for d in days[1:] + [None]:
        if d is not None and d == prev + 1:
            prev = d
            continue
        parts.append(str(start) if start == prev
                     else (f"{start}-{prev}" if prev - start >= 2
                           else f"{start},{prev}"))
        if d is not None:
            start = prev = d
    return ",".join(parts)


def cron_expression(hhmm: str, days: Optional[list[int]] = None) -> str:
    """Convert a local "HH:MM" time (and optional day rule) into a cron
    expression with Hermes's numeric day field (0=Sunday)."""
    if not isinstance(hhmm, str) or not _TIME_RE.match(hhmm):
        raise ValueError(f"invalid look time: {hhmm!r} (want HH:MM)")
    hour, minute = hhmm.split(":")
    return f"{int(minute)} {int(hour)} * * {cron_days(days)}"


def longest_gap(look_times: dict, look_days: dict
                ) -> Optional[dict[str, Any]]:
    """Longest stretch between scheduled looks across the week, with
    wrap-around (issue #59). Returns {"from", "to", "hours"} or None
    when nothing is scheduled."""
    slots: list[int] = []  # minutes from Sunday 00:00
    for window, hhmm in look_times.items():
        if not isinstance(hhmm, str) or not _TIME_RE.match(hhmm):
            continue
        h, m = (int(x) for x in hhmm.split(":"))
        for d in look_days.get(window) or range(7):
            slots.append(d * 1440 + h * 60 + m)
    slots = sorted(set(slots))
    if not slots:
        return None
    week = 7 * 1440
    best = (-1, 0, 0)
    for i, start in enumerate(slots):
        end = slots[(i + 1) % len(slots)]
        gap = (end - start) % week or week
        if gap > best[0]:
            best = (gap, start, end)

    def label(mins: int) -> str:
        d, rem = divmod(mins, 1440)
        return f"{DAY_NAMES[d].title()} {rem // 60:02d}:{rem % 60:02d}"
    gap, start, end = best
    return {"from": label(start), "to": label(end),
            "hours": round(gap / 60.0, 1)}
