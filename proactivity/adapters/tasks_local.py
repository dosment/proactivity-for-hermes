"""Local tasks adapter: a JSON file the plugin manages itself.

This is the zero-account backend that lets the plugin work end to end on
a fresh install. The file holds a list of tasks:

  {"tasks": [{"id": "t1", "title": "Renew the passport",
              "status": "open", "due": "2027-01-15",
              "updated_at": 1797000000.0, "notes": ""}]}

`updated_at` is epoch seconds and drives poll(since). A hand-written
entry without `updated_at` falls back to the file's modification time
(issue #16), so hand edits are still picked up. A malformed file raises
SourceUnavailable (issue #9) instead of crashing the look, and writes
are atomic (issue #25).
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from datetime import datetime, timedelta, tzinfo
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

from .base import Item, SourceAdapter, SourceUnavailable

_DONE_STATUSES = frozenset({"done", "completed", "cancelled", "canceled", "closed"})


def _resolve_tz(tz: Optional[tzinfo | str] = None) -> tzinfo:
    if isinstance(tz, str) and tz.strip():
        try:
            return ZoneInfo(tz.strip())
        except Exception:
            pass
    if isinstance(tz, tzinfo):
        return tz
    return datetime.now().astimezone().tzinfo


def parse_due_range(due, tz: Optional[tzinfo | str] = None
                    ) -> Optional[tuple[float, float]]:
    """Parse a task `due` string into a (start_ts, end_ts) epoch range
    in the user's local/configured timezone (issue #34).

    - Date-only (`YYYY-MM-DD`): spans the entire local day
      `[00:00:00 local, next_day 00:00:00 local)`, so a task due today
      still matches a morning look run at 07:00 local time.
    - Naive datetime (`YYYY-MM-DDTHH:MM`): interpreted in local/configured tz.
    - Offset/Z-aware datetime: interpreted in its explicit timezone.
    """
    if not due:
        return None
    raw = str(due).strip()
    if not raw:
        return None
    local_tz = _resolve_tz(tz)
    try:
        if "T" in raw or " " in raw:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=local_tz)
            ts = dt.timestamp()
            return ts, ts
        start_dt = datetime.fromisoformat(raw).replace(tzinfo=local_tz)
        end_dt = start_dt + timedelta(days=1)
        return start_dt.timestamp(), end_dt.timestamp()
    except ValueError:
        return None


def parse_due_timestamp(due, tz: Optional[tzinfo | str] = None) -> Optional[float]:
    """Return the start timestamp of a task `due` string in local/configured tz."""
    rng = parse_due_range(due, tz=tz)
    return None if rng is None else rng[0]


class TasksAdapter(SourceAdapter):
    name = "tasks"

    def __init__(self, path: Path, tz: Optional[tzinfo | str] = None):
        self.path = Path(path)
        self.tz = tz

    def coverage(self, live: bool = False):
        return {"sees": "the plugin's own task list (tasks.json)",
                "cannot_see": "tasks kept in other apps unless they are "
                              "configured as a source"}

    # -- store helpers ------------------------------------------------------

    def _read(self) -> tuple[list[dict], float]:
        """Returns (tasks, file_mtime)."""
        if not self.path.exists():
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(json.dumps({"tasks": []}), encoding="utf-8")
            return [], 0.0
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise SourceUnavailable(
                f"tasks file is not valid JSON: {exc}") from exc
        if not isinstance(data, dict) \
                or not isinstance(data.get("tasks", []), list):
            raise SourceUnavailable("tasks file has an unexpected shape")
        try:
            mtime = self.path.stat().st_mtime
        except OSError:
            mtime = 0.0
        return list(data.get("tasks", [])), mtime

    def _write(self, tasks: list[dict]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.path.parent), prefix=".tasks-", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(json.dumps({"tasks": tasks}, indent=2))
            os.replace(tmp_name, self.path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise

    def get_task(self, task_id: str) -> Optional[dict]:
        tasks, _mtime = self._read()
        for existing in tasks:
            if existing.get("id") == task_id:
                return dict(existing)
        return None

    def upsert_task(self, task: dict) -> dict:
        """Create or update a task, stamping updated_at. When an item
        with the same id already exists, omitted fields (title, due,
        notes, status) are preserved; passing None explicitly clears an
        optional field. Used by proactivity_upsert_task, installs, and
        tests."""
        tasks, _mtime = self._read()
        incoming = dict(task)
        now = time.time()
        for i, existing in enumerate(tasks):
            if existing.get("id") == incoming.get("id"):
                merged = dict(existing)
                for key, val in incoming.items():
                    if val is None:
                        merged.pop(key, None)
                    else:
                        merged[key] = val
                merged["updated_at"] = now
                tasks[i] = merged
                self._write(tasks)
                return merged
        created = {k: v for k, v in incoming.items() if v is not None}
        created.setdefault("status", "open")
        created["updated_at"] = now
        tasks.append(created)
        self._write(tasks)
        return created

    def list_tasks(self) -> list[dict]:
        tasks, _mtime = self._read()
        return tasks

    # -- adapter interface ----------------------------------------------------

    def _to_item(self, task: dict, file_mtime: float = 0.0) -> Item:
        updated = task.get("updated_at")
        ts = float(updated) if updated is not None else float(file_mtime)
        return Item(
            source=self.name,
            source_id=str(task["id"]),
            timestamp=ts,
            kind="task",
            payload={
                "title": task.get("title", ""),
                "status": task.get("status", "open"),
                "due": task.get("due"),
                "notes": task.get("notes", ""),
            },
        )

    def poll(self, since: float) -> list[Item]:
        tasks, mtime = self._read()
        return [self._to_item(t, mtime) for t in tasks
                if self._to_item(t, mtime).timestamp > since]

    def fetch(self, source_id: str) -> Optional[Item]:
        tasks, mtime = self._read()
        for task in tasks:
            if str(task.get("id")) == source_id:
                return self._to_item(task, mtime)
        return None

    def upcoming(self, window_start: float, window_end: float) -> list[Item]:
        """Open tasks whose `due` date/time overlaps [window_start, window_end]
        in the user's local/configured timezone (issue #34)."""
        tasks, mtime = self._read()
        out: list[Item] = []
        for task in tasks:
            status = str(task.get("status", "open")).strip().lower()
            if status in _DONE_STATUSES:
                continue
            due_rng = parse_due_range(task.get("due"), tz=self.tz)
            if due_rng is not None:
                due_start, due_end = due_rng
                if due_end >= window_start and due_start <= window_end:
                    out.append(self._to_item(task, mtime))
        return out
