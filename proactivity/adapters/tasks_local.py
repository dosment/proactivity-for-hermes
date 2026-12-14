"""Local tasks adapter: a JSON file the plugin manages itself.

This is the zero-account backend that lets the plugin work end to end on
a fresh install. The file holds a list of tasks:

  {"tasks": [{"id": "t1", "title": "Renew the passport",
              "status": "open", "due": "2027-01-15",
              "updated_at": 1797000000.0, "notes": ""}]}

`updated_at` is epoch seconds and drives poll(since).
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Optional

from .base import Item, SourceAdapter


class TasksAdapter(SourceAdapter):
    name = "tasks"

    def __init__(self, path: Path):
        self.path = Path(path)

    # -- store helpers ------------------------------------------------------

    def _read(self) -> list[dict]:
        if not self.path.exists():
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(json.dumps({"tasks": []}), encoding="utf-8")
            return []
        data = json.loads(self.path.read_text(encoding="utf-8"))
        return list(data.get("tasks", []))

    def _write(self, tasks: list[dict]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(
            json.dumps({"tasks": tasks}, indent=2), encoding="utf-8")

    def upsert_task(self, task: dict) -> dict:
        """Create or update a task, stamping updated_at. Used by installs
        and tests that manage the local store directly."""
        tasks = self._read()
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

    # -- adapter interface ----------------------------------------------------

    def _to_item(self, task: dict) -> Item:
        return Item(
            source=self.name,
            source_id=str(task["id"]),
            timestamp=float(task.get("updated_at", 0.0)),
            kind="task",
            payload={
                "title": task.get("title", ""),
                "status": task.get("status", "open"),
                "due": task.get("due"),
                "notes": task.get("notes", ""),
            },
        )

    def poll(self, since: float) -> list[Item]:
        return [self._to_item(t) for t in self._read()
                if float(t.get("updated_at", 0.0)) > since]

    def fetch(self, source_id: str) -> Optional[Item]:
        for task in self._read():
            if str(task.get("id")) == source_id:
                return self._to_item(task)
        return None
