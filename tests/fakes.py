"""Fake adapters and helpers shared by the test suite."""

from __future__ import annotations

import tempfile
import time
from pathlib import Path

from proactivity.adapters.base import Item, SourceAdapter, SourceUnavailable
from proactivity.delivery import DeliveryRouter, RecordingTransport
from proactivity.look import LookEngine
from proactivity.preferences import Preferences
from proactivity.state import StateStore


class FakeAdapter(SourceAdapter):
    def __init__(self, name: str = "fake", items=None):
        self.name = name
        self.items: dict[str, Item] = {}
        self.available = True
        for item in items or []:
            self.items[item.source_id] = item

    def poll(self, since: float):
        if not self.available:
            raise SourceUnavailable("fake source is down")
        return [i for i in self.items.values() if i.timestamp > since]

    def fetch(self, source_id: str):
        if not self.available:
            raise SourceUnavailable("fake source is down")
        return self.items.get(source_id)

    def set_item(self, item: Item) -> None:
        self.items[item.source_id] = item

    def remove(self, source_id: str) -> None:
        self.items.pop(source_id, None)


def make_item(source_id="a1", ts=2000.0, title="Thing", source="fake"):
    return Item(source=source, source_id=source_id, timestamp=ts,
                kind="task", payload={"title": title, "status": "open"})


class EngineFixture:
    """An engine wired to a temp state store and a recording transport."""

    def __init__(self, adapters=None, preferences=None, dry_run=False,
                 route="chat", idle_delay_seconds=1800.0):
        self.tmp = tempfile.TemporaryDirectory()
        base = Path(self.tmp.name)
        self.state = StateStore(base / "state.db")
        self.transport = RecordingTransport()
        self.router = DeliveryRouter(self.transport, route=route,
                                     dry_run=dry_run)
        self.preferences = preferences or Preferences()
        self.adapters = adapters or {"fake": FakeAdapter()}
        self.engine = LookEngine(
            self.state, self.adapters, self.preferences, self.router,
            idle_delay_seconds=idle_delay_seconds)

    def cleanup(self):
        self.state.close()
        self.tmp.cleanup()


def past_ts(seconds_ago: float) -> float:
    return time.time() - seconds_ago
