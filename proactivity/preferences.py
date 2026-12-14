"""PROACTIVITY.md: the user's plain-language steering file.

Sections:
  ## Tell me about        topics the user wants surfaced
  ## Never tell me about  topics that must never be delivered
  ## Delivery windows     free-text notes on when messages may arrive
  ## Permits              action categories the agent may do unasked
  ## Paused until         optional ISO date; while in the future, no looks
                          deliver anything

The file is regenerated from the parsed model on every update, so chat
driven changes ("never surface X", "you may do Y without asking") land in
the same turn they are spoken. Every look reads the file fresh.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Optional

SECTION_TELL = "Tell me about"
SECTION_NEVER = "Never tell me about"
SECTION_WINDOWS = "Delivery windows"
SECTION_PERMITS = "Permits"
SECTION_PAUSED = "Paused until"

DEFAULT_TEXT = """# Proactivity preferences

## Tell me about

## Never tell me about

## Delivery windows

## Permits

## Paused until
"""


@dataclass
class Preferences:
    tell_about: list = field(default_factory=list)
    never_about: list = field(default_factory=list)
    windows: list = field(default_factory=list)
    permits: set = field(default_factory=set)
    paused_until: Optional[str] = None  # ISO date, e.g. "2026-12-21"

    # -- matching ---------------------------------------------------------

    def is_blocked(self, text: str) -> bool:
        """True when `text` matches a Never tell me about entry."""
        low = text.lower()
        return any(entry.lower() in low for entry in self.never_about if entry)

    def is_paused(self, today: Optional[date] = None) -> bool:
        if not self.paused_until:
            return False
        today = today or date.today()
        try:
            return date.fromisoformat(self.paused_until) >= today
        except ValueError:
            return False

    # -- rendering ----------------------------------------------------------

    def render(self) -> str:
        def bullets(items) -> str:
            return "".join(f"- {item}\n" for item in items)

        paused = f"{self.paused_until}\n" if self.paused_until else ""
        return (
            "# Proactivity preferences\n\n"
            f"## {SECTION_TELL}\n\n{bullets(self.tell_about)}\n"
            f"## {SECTION_NEVER}\n\n{bullets(self.never_about)}\n"
            f"## {SECTION_WINDOWS}\n\n{bullets(self.windows)}\n"
            f"## {SECTION_PERMITS}\n\n{bullets(sorted(self.permits))}\n"
            f"## {SECTION_PAUSED}\n\n{paused}"
        )


_HEADING = re.compile(r"^##\s+(.*?)\s*$")


def parse_preferences(text: str) -> Preferences:
    prefs = Preferences()
    section: Optional[str] = None
    for raw in text.splitlines():
        line = raw.strip()
        m = _HEADING.match(line)
        if m:
            section = m.group(1)
            continue
        if section == SECTION_PAUSED:
            if line and prefs.paused_until is None:
                prefs.paused_until = line.lstrip("- ").strip()
            continue
        if not line.startswith("- "):
            continue
        entry = line[2:].strip()
        if not entry:
            continue
        if section == SECTION_TELL:
            prefs.tell_about.append(entry)
        elif section == SECTION_NEVER:
            prefs.never_about.append(entry)
        elif section == SECTION_WINDOWS:
            prefs.windows.append(entry)
        elif section == SECTION_PERMITS:
            prefs.permits.add(entry)
    return prefs


class PreferencesFile:
    """Load, mutate, and save a PROACTIVITY.md file."""

    def __init__(self, path: Path):
        self.path = path

    def load(self) -> Preferences:
        if not self.path.exists():
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(DEFAULT_TEXT, encoding="utf-8")
        return parse_preferences(self.path.read_text(encoding="utf-8"))

    def save(self, prefs: Preferences) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(prefs.render(), encoding="utf-8")

    def update(self, action: str, value: str) -> Preferences:
        """Apply one conversational change and persist it.

        Actions: add_tell, add_never, add_permit, remove_permit,
        pause_until (ISO date), resume.
        """
        prefs = self.load()
        value = value.strip()
        if action == "add_tell" and value and value not in prefs.tell_about:
            prefs.tell_about.append(value)
        elif action == "add_never" and value and value not in prefs.never_about:
            prefs.never_about.append(value)
        elif action == "add_permit" and value:
            prefs.permits.add(value)
        elif action == "remove_permit":
            prefs.permits.discard(value)
        elif action == "pause_until":
            prefs.paused_until = value or None
        elif action == "resume":
            prefs.paused_until = None
        else:
            raise ValueError(f"unknown preferences action: {action}")
        self.save(prefs)
        return prefs
