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
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from .base import Item, SourceAdapter, SourceUnavailable

_DONE_STATUSES = frozenset({"done", "completed", "cancelled", "canceled", "closed"})


def parse_due_timestamp(due) -> Optional[float]:
    """Parse a task `due` string (ISO date YYYY-MM-DD or ISO datetime)
    into UTC epoch seconds, or None if missing/unparseable."""
    if not due:
        return None
    raw = str(due).strip()
    if not raw:
        return None
    try:
        if "T" in raw or " " in raw:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        dt = datetime.fromisoformat(raw).replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


class TasksAdapter(SourceAdapter):
    name = "tasks"

    def __init__(self, path: Path):
        self.path = Path(path)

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

    def upsert_task(self, task: dict) -> dict:
        """Create or update a task, stamping updated_at. Used by the
        proactivity_upsert_task tool, installs, and tests."""
        tasks, _mtime = self._read()
        task = dict(task)
        task["updated_at"] = time.time()
        for i, existing in enumerate(tasks):
            if existing.get("id") == task.get("id"):
                tasks[i] = task
                break
        else:
            tasks.append(task)
        self._write(tasks)
        return task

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
        """Open tasks whose `due` date/time falls in [window_start, window_end]
        (issue #34)."""
        tasks, mtime = self._read()
        out: list[Item] = []
        for task in tasks:
            status = str(task.get("status", "open")).strip().lower()
            if status in _DONE_STATUSES:
                continue
            due_ts = parse_due_timestamp(task.get("due"))
            if due_ts is not None and window_start <= due_ts <= window_end:
                out.append(self._to_item(task, mtime))
        return out
