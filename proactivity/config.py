"""Install configuration for the proactivity plugin.

Configuration is a JSON file named config.json inside the plugin data
directory. Every field has a default so the plugin runs with zero config;
an install overrides only what it needs. Secrets are never stored in the
config file: adapters name an environment variable that holds each secret.

Data directory resolution order:
  1. PROACTIVITY_DATA_DIR environment variable
  2. ~/.hermes/plugins-data/proactivity

Assumption (see DECISIONS.md): Hermes does not document a per-plugin data
directory API, so the plugin keeps its state under ~/.hermes by default
and lets the operator point it elsewhere with the environment variable.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


def default_data_dir() -> Path:
    env = os.environ.get("PROACTIVITY_DATA_DIR")
    if env:
        return Path(env).expanduser()
    return Path.home() / ".hermes" / "plugins-data" / "proactivity"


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
    # Dry run: looks produce a full report but deliver nothing.
    dry_run: bool = False
    # Per-adapter settings, keyed by adapter name. See adapters/.
    adapters: dict = field(default_factory=dict)

    @property
    def state_db_path(self) -> Path:
        return self.data_dir / "state.db"

    @property
    def preferences_path(self) -> Path:
        return self.data_dir / "PROACTIVITY.md"

    @property
    def tasks_path(self) -> Path:
        return self.data_dir / "tasks.json"

    @classmethod
    def load(cls, data_dir: Path | None = None) -> "Config":
        base = data_dir or default_data_dir()
        cfg = cls(data_dir=base)
        path = base / "config.json"
        if path.exists():
            raw: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
            if "look_times" in raw:
                cfg.look_times.update(raw["look_times"])
            if "idle_delay_minutes" in raw:
                cfg.idle_delay_minutes = int(raw["idle_delay_minutes"])
            if "delivery_route" in raw:
                cfg.delivery_route = str(raw["delivery_route"])
            if "delivery_channel" in raw:
                cfg.delivery_channel = str(raw["delivery_channel"])
            if "dry_run" in raw:
                cfg.dry_run = bool(raw["dry_run"])
            if "adapters" in raw:
                cfg.adapters = dict(raw["adapters"])
        cfg.data_dir.mkdir(parents=True, exist_ok=True)
        return cfg


def cron_expression(hhmm: str) -> str:
    """Convert a local "HH:MM" time into a daily cron expression."""
    hour, minute = hhmm.split(":")
    return f"{int(minute)} {int(hour)} * * *"
