"""PROACTIVITY.md: the user's plain-language steering file.

Sections:
  ## Tell me about        topics the user wants surfaced
  ## Never tell me about  topics that must never be delivered
  ## People               free-text notes on who matters ("Jordan: my
                          boss, his asks jump the queue"); context for
                          ranking and phrasing, never evidence (#58)
  ## Less about           topics to deprioritise, not block (issue #54):
                          raised only with a deadline, a decision, or
                          an action. Auto-tune adds entries here from
                          feedback patterns; decay and undo metadata
                          live in state.db, never in this file.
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
from datetime import date, datetime
from pathlib import Path
from typing import Optional

from .gates import normalize_category

SECTION_TELL = "Tell me about"
SECTION_NEVER = "Never tell me about"
SECTION_LESS = "Less about"
SECTION_GOALS = "Goals"
SECTION_PEOPLE = "People"
SECTION_ARCHIVED_GOALS = "Archived goals"
SECTION_WINDOWS = "Delivery windows"
SECTION_SETTINGS = "Settings"
SECTION_PERMITS = "Permits"
SECTION_PAUSED = "Paused until"

VALID_LEVELS = ("off", "low", "normal", "high")
# Self-steering from feedback patterns (issue #54): soft auto-applies
# topic-scoped "Less about" changes with notice and undo; ask parks
# every change as a decision; off proposes nothing.
VALID_AUTO_TUNE = ("soft", "ask", "off")
_QUIET_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)\s*-\s*([01]\d|2[0-3]):([0-5]\d)$")
_GOAL_DATE_RE = re.compile(r"(?:,\s*|\s+)(\d{4}-\d{2}-\d{2})\s*$")

_KNOWN = {
    SECTION_TELL.lower(): SECTION_TELL,
    SECTION_NEVER.lower(): SECTION_NEVER,
    SECTION_LESS.lower(): SECTION_LESS,
    SECTION_GOALS.lower(): SECTION_GOALS,
    SECTION_PEOPLE.lower(): SECTION_PEOPLE,
    SECTION_ARCHIVED_GOALS.lower(): SECTION_ARCHIVED_GOALS,
    SECTION_WINDOWS.lower(): SECTION_WINDOWS,
    SECTION_SETTINGS.lower(): SECTION_SETTINGS,
    SECTION_PERMITS.lower(): SECTION_PERMITS,
    SECTION_PAUSED.lower(): SECTION_PAUSED,
}

DEFAULT_TEXT = """# Proactivity preferences

## Tell me about

## Never tell me about

## Less about

## Goals

## People

## Delivery windows

## Settings

- level: normal

## Permits

## Paused until
"""


def parse_goal_target_date(goal: str) -> Optional[date]:
    """Extract an optional trailing ISO target date (YYYY-MM-DD) from a
    goal string such as 'Spring 10K, 2027-05-15' (issue #37)."""
    m = _GOAL_DATE_RE.search(goal.strip())
    if not m:
        return None
    try:
        return date.fromisoformat(m.group(1))
    except ValueError:
        return None


def _normalize_quiet_hours(raw: str) -> Optional[str]:
    val = (raw or "").strip()
    if not val or val.lower() in ("off", "none", "clear"):
        return None
    m = _QUIET_RE.match(val)
    if not m:
        raise ValueError(
            f"quiet_hours must be HH:MM-HH:MM (24-hour), got {raw!r}")
    return f"{m.group(1)}:{m.group(2)}-{m.group(3)}:{m.group(4)}"


def _match_entry(entries, text: str) -> Optional[str]:
    """First entry found in `text` as a whole word or phrase."""
    low = (text or "").lower()
    for entry in entries:
        needle = entry.strip().lower()
        if not needle:
            continue
        prefix = r"(?<!\w)" if (needle[0].isalnum()
                                or needle[0] == "_") else ""
        suffix = r"(?!\w)" if (needle[-1].isalnum()
                               or needle[-1] == "_") else ""
        if re.search(prefix + re.escape(needle) + suffix, low):
            return entry
    return None


_HONORIFICS = frozenset(
    ("mr", "mrs", "ms", "mx", "dr", "prof", "sir", "rev"))


@dataclass
class Preferences:
    tell_about: list = field(default_factory=list)
    never_about: list = field(default_factory=list)
    less_about: list = field(default_factory=list)
    goals: list = field(default_factory=list)
    people: list = field(default_factory=list)
    archived_goals: list = field(default_factory=list)
    windows: list = field(default_factory=list)
    permits: set = field(default_factory=set)
    paused_until: Optional[str] = None  # ISO date, e.g. "2026-12-21"
    # Structured volume dial and quiet hours (issue #36).
    level: str = "normal"               # off | low | normal | high
    quiet_hours: Optional[str] = None   # e.g. "21:00-06:30" (local tz)
    auto_tune: str = "soft"             # soft | ask | off (issue #54)
    # Hand-written content the parser does not manage: prose notes
    # under known sections, and (heading, lines) for unknown sections.
    # Both are written back verbatim by render().
    notes: dict = field(default_factory=dict)
    extras: list = field(default_factory=list)

    # -- matching ---------------------------------------------------------

    def blocked_by(self, text: str) -> Optional[str]:
        """Return the matching Never tell me about entry, or None."""
        return _match_entry(self.never_about, text)

    def deprioritized_by(self, text: str) -> Optional[str]:
        """Return the matching Less about entry, or None (issue #54)."""
        return _match_entry(self.less_about, text)

    _LOW_PEOPLE = re.compile(
        r"low(?:er)? priority|deprioriti|ignore|not important|no rush",
        re.IGNORECASE)

    def priority_people(self) -> list[str]:
        """Names from People notes that should rank first (issue #58):
        the text before ':' on each line, unless the note itself says
        the person is low priority."""
        out = []
        for entry in self.people:
            name, sep, note = entry.partition(":")
            name = name.strip()
            if not sep or not name or self._LOW_PEOPLE.search(note):
                continue
            out.append(name)
        return out

    def person_in(self, text: str) -> Optional[str]:
        """The first priority person named in `text`, or None."""
        names = self.priority_people()
        hit = _match_entry(names, text)
        if hit is not None:
            return hit
        # First names alone also match ("Jordan Smith" note, "Jordan"
        # text), but not short tokens or honorifics ("Al", "Dr."), and
        # not a first name shared with someone else in People, since
        # then the text could mean either person.
        counts: dict[str, int] = {}
        for entry in self.people:
            name = entry.partition(":")[0].strip()
            if name:
                key = name.split()[0].lower()
                counts[key] = counts.get(key, 0) + 1
        firsts = {}
        for n in names:
            parts = n.split()
            if len(parts) < 2:
                continue
            first = parts[0]
            key = first.lower()
            if len(first.rstrip(".")) < 3 or key.rstrip(".") in _HONORIFICS \
                    or counts.get(key, 0) > 1:
                continue
            firsts[first] = n
        first = _match_entry(list(firsts), text)
        return firsts.get(first) if first else None

    def is_blocked(self, text: str) -> bool:
        """True when `text` matches a Never tell me about entry."""
        return self.blocked_by(text) is not None

    def is_paused(self, today: Optional[date] = None) -> bool:
        if self.level == "off":
            return True
        if not self.paused_until:
            return False
        today = today or date.today()
        try:
            return date.fromisoformat(self.paused_until) >= today
        except ValueError:
            return False

    def is_quiet(self, now: Optional[datetime] = None) -> bool:
        """True when local time falls inside configured quiet_hours
        (issue #36). Handles overnight spans like 21:00-06:30."""
        if not self.quiet_hours:
            return False
        m = _QUIET_RE.match(self.quiet_hours.strip())
        if not m:
            return False
        start_m = int(m.group(1)) * 60 + int(m.group(2))
        end_m = int(m.group(3)) * 60 + int(m.group(4))
        if start_m == end_m:
            return False
        now = now or datetime.now()
        cur_m = now.hour * 60 + now.minute
        if start_m < end_m:
            return start_m <= cur_m < end_m
        return cur_m >= start_m or cur_m < end_m

    def archive_expired_goals(self, today: Optional[date] = None) -> list[str]:
        """Move goals past their target date into archived_goals (issue #37)."""
        today = today or date.today()
        active: list[str] = []
        moved: list[str] = []
        for g in self.goals:
            target = parse_goal_target_date(g)
            if target is not None and target < today:
                moved.append(g)
                if g not in self.archived_goals:
                    self.archived_goals.append(g)
            else:
                active.append(g)
        self.goals = active
        return moved

    # -- rendering ----------------------------------------------------------

    def render(self) -> str:
        def bullets(items) -> str:
            return "".join(f"- {item}\n" for item in items)

        def section(name: str, body: str) -> str:
            notes = self.notes.get(name) or []
            extra = "".join(f"{line}\n" for line in notes)
            return f"## {name}\n\n{body}{extra}\n"

        settings_lines = [f"level: {self.level}"]
        if self.auto_tune != "soft":
            settings_lines.append(f"auto_tune: {self.auto_tune}")
        if self.quiet_hours:
            settings_lines.append(f"quiet_hours: {self.quiet_hours}")
        paused = f"{self.paused_until}\n" if self.paused_until else ""
        out = (
            "# Proactivity preferences\n\n"
            + section(SECTION_TELL, bullets(self.tell_about))
            + section(SECTION_NEVER, bullets(self.never_about))
            + section(SECTION_LESS, bullets(self.less_about))
            + section(SECTION_GOALS, bullets(self.goals))
            + section(SECTION_PEOPLE, bullets(self.people))
            + (section(SECTION_ARCHIVED_GOALS, bullets(self.archived_goals))
               if self.archived_goals else "")
            + section(SECTION_WINDOWS, bullets(self.windows))
            + section(SECTION_SETTINGS, bullets(settings_lines))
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
        kv_candidate = bullet.group(1).strip() if bullet else line
        if section in (SECTION_SETTINGS, SECTION_WINDOWS) \
                and ":" in kv_candidate:
            k, _, v = kv_candidate.partition(":")
            k_low = k.strip().lower()
            v_str = v.strip()
            if k_low == "level" and v_str.lower() in VALID_LEVELS:
                prefs.level = v_str.lower()
                continue
            if k_low == "auto_tune" and v_str.lower() in VALID_AUTO_TUNE:
                prefs.auto_tune = v_str.lower()
                continue
            if k_low == "quiet_hours":
                try:
                    prefs.quiet_hours = _normalize_quiet_hours(v_str)
                except ValueError:
                    pass
                continue
        if bullet:
            entry = bullet.group(1).strip()
            if not entry:
                continue
            if section == SECTION_TELL:
                prefs.tell_about.append(entry)
            elif section == SECTION_NEVER:
                prefs.never_about.append(entry)
            elif section == SECTION_LESS:
                prefs.less_about.append(entry)
            elif section == SECTION_GOALS:
                prefs.goals.append(entry)
            elif section == SECTION_PEOPLE:
                prefs.people.append(entry)
            elif section == SECTION_ARCHIVED_GOALS:
                prefs.archived_goals.append(entry)
            elif section == SECTION_WINDOWS:
                prefs.windows.append(entry)
            elif section == SECTION_PERMITS:
                prefs.permits.add(entry)
            elif section == SECTION_SETTINGS:
                prefs.notes.setdefault(section, []).append(raw.rstrip())
        else:
            # Prose under a known section: keep it, do not manage it.
            prefs.notes.setdefault(section, []).append(raw.rstrip())
    return prefs


class PreferencesFile:
    """Load, mutate, and save a PROACTIVITY.md file."""

    def __init__(self, path: Path):
        self.path = path

    def load(self, today: Optional[date] = None) -> Preferences:
        if not self.path.exists():
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(DEFAULT_TEXT, encoding="utf-8")
        prefs = parse_preferences(self.path.read_text(encoding="utf-8"))
        if prefs.archive_expired_goals(today=today):
            self.save(prefs)
        return prefs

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

        Actions: add_tell, add_never, remove_never, add_less,
        remove_less, set_auto_tune, add_permit, remove_permit,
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
        elif action == "remove_never":
            need_value()
            low = value.lower()
            prefs.never_about = [
                e for e in prefs.never_about if e.lower() != low]
        elif action == "add_less":
            need_value()
            if value.lower() not in (e.lower() for e in prefs.less_about):
                prefs.less_about.append(value)
        elif action == "remove_less":
            need_value()
            low = value.lower()
            prefs.less_about = [
                e for e in prefs.less_about if e.lower() != low]
        elif action == "set_auto_tune":
            need_value()
            mode = value.lower()
            if mode not in VALID_AUTO_TUNE:
                raise ValueError(
                    f"auto_tune must be one of {VALID_AUTO_TUNE}, "
                    f"got {value!r}")
            prefs.auto_tune = mode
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
        elif action == "add_goal":
            need_value()
            if value not in prefs.goals:
                prefs.goals.append(value)
        elif action == "add_person":
            need_value()
            name = value.partition(":")[0].strip().lower()
            # One line per person: a new note replaces the old one.
            prefs.people = [
                p for p in prefs.people
                if p.partition(":")[0].strip().lower() != name]
            prefs.people.append(value)
        elif action == "remove_person":
            need_value()
            name = value.partition(":")[0].strip().lower()
            prefs.people = [
                p for p in prefs.people
                if p.partition(":")[0].strip().lower() != name]
        elif action == "remove_goal":
            need_value()
            low = value.lower()
            prefs.goals = [
                g for g in prefs.goals
                if g.lower() != low
                and g.split(",", 1)[0].strip().lower() != low
            ]
        elif action == "set_level":
            need_value()
            lvl = value.lower()
            if lvl not in VALID_LEVELS:
                raise ValueError(
                    f"level must be one of {VALID_LEVELS}, got {value!r}")
            prefs.level = lvl
        elif action == "more":
            idx = VALID_LEVELS.index(prefs.level) \
                if prefs.level in VALID_LEVELS else 2
            prefs.level = VALID_LEVELS[min(len(VALID_LEVELS) - 1, idx + 1)]
        elif action == "less":
            idx = VALID_LEVELS.index(prefs.level) \
                if prefs.level in VALID_LEVELS else 2
            prefs.level = VALID_LEVELS[max(0, idx - 1)]
        elif action == "set_quiet_hours":
            prefs.quiet_hours = _normalize_quiet_hours(value)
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
            if prefs.level == "off":
                prefs.level = "normal"
        else:
            raise ValueError(f"unknown preferences action: {action}")
        self.save(prefs)
        return prefs
