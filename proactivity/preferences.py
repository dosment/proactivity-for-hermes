"""PROACTIVITY.md: the user's plain-language steering file.

Sections:
  ## Tell me about        topics the user wants surfaced
  ## Never tell me about  topics that must never be delivered
  ## Delivery windows     free-text notes on when messages may arrive
  ## Permits              action categories the agent may do unasked
  ## Paused until         optional ISO date; while in the future, no looks
                          deliver anything

Chat driven changes ("never surface X", "you may do Y without asking")
land in the same turn they are spoken, and every look reads the file
fresh. The parser is forgiving about hand edits: headings match
case-insensitively, `-` and `*` bullets both count, prose notes under
known sections and whole unknown sections are preserved verbatim and
written back on save, and saves are atomic (issue #22).
"""

from __future__ import annotations

import os
import re
import tempfile
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Optional

from .gates import normalize_category

SECTION_TELL = "Tell me about"
SECTION_NEVER = "Never tell me about"
SECTION_WINDOWS = "Delivery windows"
SECTION_PERMITS = "Permits"
SECTION_PAUSED = "Paused until"

_KNOWN = {
    SECTION_TELL.lower(): SECTION_TELL,
    SECTION_NEVER.lower(): SECTION_NEVER,
    SECTION_WINDOWS.lower(): SECTION_WINDOWS,
    SECTION_PERMITS.lower(): SECTION_PERMITS,
    SECTION_PAUSED.lower(): SECTION_PAUSED,
}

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
    # Hand-written content the parser does not manage: prose notes
    # under known sections, and (heading, lines) for unknown sections.
    # Both are written back verbatim by render().
    notes: dict = field(default_factory=dict)
    extras: list = field(default_factory=list)

    # -- matching ---------------------------------------------------------

    def is_blocked(self, text: str) -> bool:
        """True when `text` matches a Never tell me about entry.

        Matching is on word boundaries (issue #10): a never-entry of
        "art" blocks "the art show" but not "Party starts at 7". The
        boundary is a lookaround applied only where the needle's edge
        character is a word character: a plain \\b on both ends can
        never match needles that start or end with punctuation
        ("C++", "#crypto", "@spam.com"), because there is no word
        boundary between two non-word characters.
        """
        low = text.lower()
        for entry in self.never_about:
            needle = entry.strip().lower()
            if not needle:
                continue
            prefix = r"(?<!\w)" if (needle[0].isalnum()
                                    or needle[0] == "_") else ""
            suffix = r"(?!\w)" if (needle[-1].isalnum()
                                   or needle[-1] == "_") else ""
            if re.search(prefix + re.escape(needle) + suffix, low):
                return True
        return False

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

        def section(name: str, body: str) -> str:
            notes = self.notes.get(name) or []
            extra = "".join(f"{line}\n" for line in notes)
            return f"## {name}\n\n{body}{extra}\n"

        paused = f"{self.paused_until}\n" if self.paused_until else ""
        out = (
            "# Proactivity preferences\n\n"
            + section(SECTION_TELL, bullets(self.tell_about))
            + section(SECTION_NEVER, bullets(self.never_about))
            + section(SECTION_WINDOWS, bullets(self.windows))
            + section(SECTION_PERMITS, bullets(sorted(self.permits)))
            + section(SECTION_PAUSED, paused)
        )
        for heading, lines in self.extras:
            out += f"\n## {heading}\n\n"
            out += "".join(f"{line}\n" for line in lines)
        return out


_HEADING = re.compile(r"^##\s+(.*?)\s*$")
_BULLET = re.compile(r"^[-*]\s+(.*)$")


def parse_preferences(text: str) -> Preferences:
    prefs = Preferences()
    section: Optional[str] = None      # canonical known section name
    extra_lines: Optional[list] = None  # lines of an unknown section
    for raw in text.splitlines():
        line = raw.strip()
        m = _HEADING.match(line)
        if m:
            heading = m.group(1)
            section = _KNOWN.get(heading.lower())
            extra_lines = None
            if section is None:
                extra_lines = []
                prefs.extras.append((heading, extra_lines))
            continue
        if extra_lines is not None:
            if line:
                extra_lines.append(raw.rstrip())
            continue
        if section is None or not line:
            continue
        if section == SECTION_PAUSED:
            if prefs.paused_until is None:
                prefs.paused_until = line.lstrip("-* ").strip()
            continue
        bullet = _BULLET.match(line)
        if bullet:
            entry = bullet.group(1).strip()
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
        else:
            # Prose under a known section: keep it, do not manage it.
            prefs.notes.setdefault(section, []).append(raw.rstrip())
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
        """Write atomically: a crash mid-save never truncates the
        file the user steers the plugin with."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.path.parent), prefix=".proactivity-", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(prefs.render())
            os.replace(tmp_name, self.path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise

    def update(self, action: str, value: str) -> Preferences:
        """Apply one conversational change and persist it.

        Actions: add_tell, add_never, add_permit, remove_permit,
        add_window, remove_window, pause_until (ISO date), resume.

        The action is matched first (issue #22): a known action with a
        duplicate value is an idempotent no-op, and a known action
        with a missing value raises a clear error naming the problem,
        never "unknown preferences action".
        """
        prefs = self.load()
        value = (value or "").strip()

        def need_value() -> None:
            if not value:
                raise ValueError(f"{action} needs a value")

        if action == "add_tell":
            need_value()
            if value not in prefs.tell_about:
                prefs.tell_about.append(value)
        elif action == "add_never":
            need_value()
            if value not in prefs.never_about:
                prefs.never_about.append(value)
        elif action == "add_permit":
            need_value()
            # Permits are categories, and categories compare in
            # normalized form (issue #13): store the canonical form
            # and drop any raw spelling of the same category, so
            # add_permit("File-Write") and remove_permit("file_write")
            # address the same entry.
            category = normalize_category(value)
            prefs.permits = {
                p for p in prefs.permits
                if normalize_category(p) != category}
            prefs.permits.add(category)
        elif action == "remove_permit":
            need_value()
            category = normalize_category(value)
            prefs.permits = {
                p for p in prefs.permits
                if normalize_category(p) != category}
        elif action == "add_window":
            need_value()
            if value not in prefs.windows:
                prefs.windows.append(value)
        elif action == "remove_window":
            need_value()
            if value in prefs.windows:
                prefs.windows.remove(value)
        elif action == "pause_until":
            need_value()
            try:
                date.fromisoformat(value)
            except ValueError:
                raise ValueError(
                    "pause_until needs an ISO date (YYYY-MM-DD), got "
                    f"{value!r}; nothing was saved") from None
            prefs.paused_until = value
        elif action == "resume":
            prefs.paused_until = None
        else:
            raise ValueError(f"unknown preferences action: {action}")
        self.save(prefs)
        return prefs
