"""SQLite state store: the plugin's memory of what it has already seen.

Tables:
  seen_items     dedupe keys plus the content hash last seen per item
  watermarks     per-adapter high-water mark (epoch seconds)
  delivered      log of messages actually delivered to the user
  pending_actions  prepared work parked by the permissions gate
  lookbacks      finished sessions waiting for their quiet look-back
  run_log        failures and notable events; never shown to the user

The store is the reason the user never hears about the same item twice:
a look only advances a watermark after its items were processed, and an
item whose content hash is unchanged is never briefed again.
"""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any, Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS seen_items (
    dedupe_key TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    source_id TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    first_seen REAL NOT NULL,
    last_seen REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS watermarks (
    adapter TEXT PRIMARY KEY,
    since_ts REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS delivered (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    kind TEXT NOT NULL,
    summary TEXT NOT NULL,
    route TEXT NOT NULL,
    refs TEXT NOT NULL DEFAULT '[]'
);
CREATE TABLE IF NOT EXISTS pending_actions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_ts REAL NOT NULL,
    category TEXT NOT NULL,
    summary TEXT NOT NULL,
    action_json TEXT NOT NULL,
    evidence_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'pending',
    decided_ts REAL
);
CREATE TABLE IF NOT EXISTS lookbacks (
    session_id TEXT PRIMARY KEY,
    ended_ts REAL NOT NULL,
    context_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'waiting'
);
CREATE TABLE IF NOT EXISTS run_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    level TEXT NOT NULL,
    event TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT ''
);
"""


class StateStore:
    def __init__(self, db_path: Path):
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(db_path))
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(SCHEMA)
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    # -- seen items and dedupe -------------------------------------------

    def is_new_or_changed(self, dedupe_key: str, content_hash: str) -> bool:
        row = self._conn.execute(
            "SELECT content_hash FROM seen_items WHERE dedupe_key = ?",
            (dedupe_key,),
        ).fetchone()
        return row is None or row["content_hash"] != content_hash

    def mark_seen(self, item) -> None:
        now = time.time()
        self._conn.execute(
            """
            INSERT INTO seen_items (dedupe_key, source, source_id,
                                    content_hash, first_seen, last_seen)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(dedupe_key) DO UPDATE SET
                content_hash = excluded.content_hash,
                last_seen = excluded.last_seen
            """,
            (item.dedupe_key, item.source, item.source_id,
             item.content_hash(), now, now),
        )
        self._conn.commit()

    # -- watermarks -------------------------------------------------------

    def get_watermark(self, adapter: str) -> Optional[float]:
        row = self._conn.execute(
            "SELECT since_ts FROM watermarks WHERE adapter = ?", (adapter,)
        ).fetchone()
        return None if row is None else float(row["since_ts"])

    def set_watermark(self, adapter: str, ts: float) -> None:
        self._conn.execute(
            """
            INSERT INTO watermarks (adapter, since_ts) VALUES (?, ?)
            ON CONFLICT(adapter) DO UPDATE SET since_ts = excluded.since_ts
            """,
            (adapter, float(ts)),
        )
        self._conn.commit()

    # -- delivered log ----------------------------------------------------

    def record_delivered(self, kind: str, summary: str, route: str,
                         refs: Optional[list] = None) -> int:
        cur = self._conn.execute(
            "INSERT INTO delivered (ts, kind, summary, route, refs)"
            " VALUES (?, ?, ?, ?, ?)",
            (time.time(), kind, summary, route,
             json.dumps(refs or [])),
        )
        self._conn.commit()
        return int(cur.lastrowid)

    def delivered(self) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM delivered ORDER BY id").fetchall()
        return [dict(r) for r in rows]

    # -- pending actions --------------------------------------------------

    def add_pending(self, category: str, summary: str, action: dict,
                    evidence: Optional[list] = None) -> int:
        cur = self._conn.execute(
            "INSERT INTO pending_actions"
            " (created_ts, category, summary, action_json, evidence_json)"
            " VALUES (?, ?, ?, ?, ?)",
            (time.time(), category, summary,
             json.dumps(action), json.dumps(evidence or [])),
        )
        self._conn.commit()
        return int(cur.lastrowid)

    def list_pending(self, status: str = "pending") -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM pending_actions WHERE status = ? ORDER BY id",
            (status,),
        ).fetchall()
        return [self._pending_row(r) for r in rows]

    def get_pending(self, pending_id: int) -> Optional[dict[str, Any]]:
        row = self._conn.execute(
            "SELECT * FROM pending_actions WHERE id = ?", (pending_id,)
        ).fetchone()
        return None if row is None else self._pending_row(row)

    def set_pending_status(self, pending_id: int, status: str) -> None:
        decided = time.time() if status in ("approved", "declined") else None
        self._conn.execute(
            "UPDATE pending_actions SET status = ?, decided_ts ="
            " COALESCE(?, decided_ts) WHERE id = ?",
            (status, decided, pending_id),
        )
        self._conn.commit()

    @staticmethod
    def _pending_row(row: sqlite3.Row) -> dict[str, Any]:
        out = dict(row)
        out["action"] = json.loads(out.pop("action_json"))
        out["evidence"] = json.loads(out.pop("evidence_json"))
        return out

    # -- look-back queue ----------------------------------------------------

    def record_session_end(self, session_id: str, ended_ts: float,
                           context: Optional[dict] = None) -> None:
        self._conn.execute(
            """
            INSERT INTO lookbacks (session_id, ended_ts, context_json)
            VALUES (?, ?, ?)
            ON CONFLICT(session_id) DO UPDATE SET
                ended_ts = excluded.ended_ts,
                context_json = excluded.context_json,
                status = 'waiting' 
            """,
            (session_id, float(ended_ts), json.dumps(context or {})),
        )
        self._conn.commit()

    def due_lookbacks(self, now: float, delay_seconds: float) -> list[dict]:
        rows = self._conn.execute(
            "SELECT * FROM lookbacks WHERE status = 'waiting'"
            " AND ended_ts <= ? ORDER BY ended_ts",
            (now - delay_seconds,),
        ).fetchall()
        out = []
        for r in rows:
            entry = dict(r)
            entry["context"] = json.loads(entry.pop("context_json"))
            out.append(entry)
        return out

    def mark_lookback_done(self, session_id: str) -> None:
        self._conn.execute(
            "UPDATE lookbacks SET status = 'done' WHERE session_id = ?",
            (session_id,),
        )
        self._conn.commit()

    # -- run log ------------------------------------------------------------

    def log(self, level: str, event: str, detail: str = "") -> None:
        self._conn.execute(
            "INSERT INTO run_log (ts, level, event, detail)"
            " VALUES (?, ?, ?, ?)",
            (time.time(), level, event, detail),
        )
        self._conn.commit()

    def run_log(self) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM run_log ORDER BY id").fetchall()
        return [dict(r) for r in rows]
