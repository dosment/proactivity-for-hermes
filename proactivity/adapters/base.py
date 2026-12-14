"""The source adapter interface and the Item type every adapter returns.

An adapter polls one source (calendar, email, tasks, anything an install
adds) and returns Items for everything created or changed since a
watermark. Items carry a stable source ID and a content hash so the state
store can dedupe them and the verification gate can tell whether the
underlying fact moved between the look and delivery.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Optional


class SourceUnavailable(Exception):
    """Raised when an adapter cannot reach its source right now.

    Callers treat this as "hold and retry next look", never as content.
    """


@dataclass
class Item:
    source: str          # adapter name, e.g. "tasks"
    source_id: str       # stable ID inside that source
    timestamp: float     # epoch seconds of the item's last change
    kind: str            # e.g. "task", "event", "message"
    payload: dict = field(default_factory=dict)

    # Display-only identity fields added for people context (issue
    # #58). They are left out of the hash so adding them never makes an
    # existing item look changed (which would re-brief it or expire a
    # parked decision resting on it).
    HASH_EXCLUDE = frozenset({"owner_id", "owner_name", "mentions"})

    def content_hash(self) -> str:
        hashed = {k: v for k, v in self.payload.items()
                  if k not in self.HASH_EXCLUDE}
        canonical = json.dumps(hashed, sort_keys=True, default=str)
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    @property
    def dedupe_key(self) -> str:
        return f"{self.source}:{self.source_id}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "source_id": self.source_id,
            "timestamp": self.timestamp,
            "kind": self.kind,
            "payload": self.payload,
            "content_hash": self.content_hash(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Item":
        return cls(
            source=data["source"],
            source_id=data["source_id"],
            timestamp=float(data["timestamp"]),
            kind=data["kind"],
            payload=data.get("payload", {}),
        )


class SourceAdapter:
    """Base class for source adapters. Subclasses set `name`."""

    name: str = "base"

    def poll(self, since: float) -> list[Item]:
        """Return items created or changed strictly after `since`."""
        raise NotImplementedError

    def fetch(self, source_id: str) -> Optional[Item]:
        """Return the current state of one item, or None if it is gone.

        Used by the verification gate. Adapters that cannot fetch a single
        item may return None only when the item truly no longer exists;
        when in doubt they should raise SourceUnavailable instead.
        """
        raise NotImplementedError

    def coverage(self, live: bool = False) -> Optional[dict]:
        """What this source can and cannot see, in plain language
        (issue #60): {"sees": str, "cannot_see": str}. `live` allows a
        cheap, best-effort API lookup (for example resolving channel
        names); it must never raise. None means no statement."""
        return None

    def upcoming(self, window_start: float, window_end: float) -> list[Item]:
        """Optional look-ahead: return items starting or due inside
        [window_start, window_end], even when unchanged since the
        watermark (issue #34). Defaults to empty for sources without a
        scheduled time (such as email)."""
        return []
