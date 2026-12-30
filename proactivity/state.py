"""SQLite state store: the plugin's memory of what it has already seen.

Tables:
  seen_items     dedupe keys plus the content hash last seen per item
  watermarks     per-adapter high-water mark (epoch seconds)
  delivered      log of messages actually delivered to the user
  pending_actions  prepared work parked by the permissions gate
  lookbacks      finished sessions waiting for their quiet look-back
  held_candidates  candidates whose source was unreachable at verify
                   time; retried by later looks, then expired
  briefs         persisted collect-brief payloads, keyed by brief_id,
                   so a submit survives a process restart
  reports        persisted scheduled-look report structures, keyed by
                   report_id, so finalize_report can render truthful
                   final_response text after actions execute
  run_log        failures and notable events; never shown to the user
  source_health  per-source poll outcome from scheduled looks, so a
                 broken source can be told apart from a quiet one
                 (issue #55)

The store is the reason the user never hears about the same item twice:
a look only advances a watermark after its items were processed, and an
item whose content hash is unchanged is never briefed again.

Threading: Hermes runs agent turns on a worker thread and cron jobs on
a ThreadPoolExecutor, while the connection is opened at plugin load.
The connection is therefore opened with check_same_thread=False and
every operation is serialized through a re-entrant lock. WAL mode plus
a busy timeout cover the CLI and the gateway holding the same database
open in two processes (issue #1).
"""

from __future__ import annotations

import json
import sqlite3
import threading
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
CREATE TABLE IF NOT EXISTS held_candidates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_ts REAL NOT NULL,
    window TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS briefs (
    brief_id TEXT PRIMARY KEY,
    window TEXT NOT NULL,
    created_ts REAL NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS reports (
    report_id TEXT PRIMARY KEY,
    window TEXT NOT NULL,
    created_ts REAL NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS run_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    level TEXT NOT NULL,
    event TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS upcoming_seen (
    dedupe_key TEXT NOT NULL,
    occurrence_start REAL NOT NULL,
    seen_ts REAL NOT NULL,
    PRIMARY KEY (dedupe_key, occurrence_start)
);
CREATE TABLE IF NOT EXISTS permit_history (
    category TEXT PRIMARY KEY,
    granted_ts REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS look_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    report_id TEXT NOT NULL,
    window TEXT NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS delivered_feedback (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    delivered_id INTEGER NOT NULL,
    ts REAL NOT NULL,
    feedback TEXT NOT NULL,
    topic TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT '',
    refs_json TEXT NOT NULL DEFAULT '[]'
);
CREATE TABLE IF NOT EXISTS handled_items (
    dedupe_key TEXT PRIMARY KEY,
    handled_ts REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS urgent_seen (
    dedupe_key TEXT PRIMARY KEY,
    content_hash TEXT NOT NULL,
    seen_ts REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS source_fingerprints (
    source TEXT PRIMARY KEY,
    fingerprint TEXT NOT NULL,
    updated_ts REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS source_health (
    source TEXT PRIMARY KEY,
    last_ok_ts REAL,
    first_fail_ts REAL,
    last_fail_ts REAL,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    last_error_class TEXT NOT NULL DEFAULT '',
    last_error_code TEXT NOT NULL DEFAULT '',
    last_notified_ts REAL,
    notified_outage_start_ts REAL
);
CREATE TABLE IF NOT EXISTS preference_changes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    operation TEXT NOT NULL,
    value TEXT NOT NULL,
    origin TEXT NOT NULL,
    status TEXT NOT NULL,
    signal TEXT NOT NULL DEFAULT '',
    previous TEXT NOT NULL DEFAULT '',
    reinforced_ts REAL,
    cooldown_until REAL,
    updated_ts REAL
);
CREATE TABLE IF NOT EXISTS coverage_announced (
    source TEXT PRIMARY KEY,
    announced_ts REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS slack_active_threads (
    channel_id TEXT NOT NULL,
    thread_ts TEXT NOT NULL,
    last_activity_ts REAL NOT NULL,
    PRIMARY KEY (channel_id, thread_ts)
);
CREATE TABLE IF NOT EXISTS lookback_notes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_ts REAL NOT NULL,
    session_id TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'information',
    summary TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '',
    topic TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'queued',
    consumed_ts REAL
);
CREATE TABLE IF NOT EXISTS slack_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_ts REAL NOT NULL,
    report_id TEXT NOT NULL UNIQUE,
    pending_id INTEGER NOT NULL,
    channel_id TEXT NOT NULL,
    thread_ts TEXT NOT NULL DEFAULT '',
    message_text TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    attempts INTEGER NOT NULL DEFAULT 0,
    posted_channel TEXT NOT NULL DEFAULT '',
    posted_ts TEXT NOT NULL DEFAULT '',
    resolved_action TEXT NOT NULL DEFAULT '',
    resolved_by TEXT NOT NULL DEFAULT '',
    last_error TEXT NOT NULL DEFAULT '',
    updated_ts REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS transport_heartbeats (
    transport TEXT PRIMARY KEY,
    updated_ts REAL NOT NULL,
    meta_json TEXT NOT NULL DEFAULT '{}'
);
"""

# Retention for the pruning pass (issue #25): diagnostics and history
# are useful for weeks, not forever.
RUN_LOG_RETENTION = 30 * 86400.0
DELIVERED_RETENTION = 90 * 86400.0
SEEN_RETENTION = 90 * 86400.0
LOOKBACK_DONE_RETENTION = 30 * 86400.0
BRIEF_RETENTION = 86400.0
REPORT_RETENTION = 86400.0


class StateStore:
    def __init__(self, db_path: Path):
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(db_path), check_same_thread=False, timeout=30.0)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=30000")
            self._conn.executescript(SCHEMA)
            self._migrate()
            self._conn.commit()
            self.prune()

    # Columns added after a table first shipped. CREATE TABLE IF NOT
    # EXISTS never alters a live state.db, so each is added here when
    # missing. Idempotent.
    _ADDED_COLUMNS = {
        # Issue #54: tag delivered items so feedback can be grouped.
        "delivered": [
            ("source", "TEXT NOT NULL DEFAULT ''"),
            ("topic", "TEXT NOT NULL DEFAULT ''"),
        ],
        "delivered_feedback": [
            ("source", "TEXT NOT NULL DEFAULT ''"),
        ],
        "pending_actions": [
            ("last_reminded_ts", "REAL"),
            ("remind_count", "INTEGER NOT NULL DEFAULT 0"),
            ("deadline_ts", "REAL"),
            ("deadline_user_set", "INTEGER NOT NULL DEFAULT 0"),
            ("expired_reason", "TEXT NOT NULL DEFAULT ''"),
            ("awaiting_first_surface", "INTEGER NOT NULL DEFAULT 0"),
            ("surfaced_ts", "REAL"),
        ],
    }

    def _migrate(self) -> None:
        for table, columns in self._ADDED_COLUMNS.items():
            have = {r["name"] for r in self._conn.execute(
                f"PRAGMA table_info({table})").fetchall()}
            for name, decl in columns:
                if name not in have:
                    self._conn.execute(
                        f"ALTER TABLE {table} ADD COLUMN {name} {decl}")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # -- housekeeping -----------------------------------------------------

    def prune(self, now: Optional[float] = None) -> None:
        """Drop rows past their retention so tables stay bounded."""
        now = now or time.time()
        with self._lock:
            self._conn.execute(
                "DELETE FROM run_log WHERE ts < ?",
                (now - RUN_LOG_RETENTION,))
            self._conn.execute(
                "DELETE FROM delivered WHERE ts < ?",
                (now - DELIVERED_RETENTION,))
            self._conn.execute(
                "DELETE FROM seen_items WHERE last_seen < ?",
                (now - SEEN_RETENTION,))
            self._conn.execute(
                "DELETE FROM lookbacks WHERE status = 'done'"
                " AND ended_ts < ?",
                (now - LOOKBACK_DONE_RETENTION,))
            self._conn.execute(
                "DELETE FROM lookback_notes WHERE status = 'consumed'"
                " AND COALESCE(consumed_ts, created_ts) < ?",
                (now - LOOKBACK_DONE_RETENTION,))
            self._conn.execute(
                "DELETE FROM briefs WHERE created_ts < ?",
                (now - BRIEF_RETENTION,))
            self._conn.execute(
                "DELETE FROM reports WHERE created_ts < ?",
                (now - REPORT_RETENTION,))
            self._conn.execute(
                "DELETE FROM upcoming_seen WHERE seen_ts < ?",
                (now - SEEN_RETENTION,))
            self._conn.execute(
                "DELETE FROM look_history WHERE ts < ?",
                (now - DELIVERED_RETENTION,))
            self._conn.execute(
                "DELETE FROM delivered_feedback WHERE ts < ?",
                (now - DELIVERED_RETENTION,))
            self._conn.execute(
                "DELETE FROM urgent_seen WHERE seen_ts < ?",
                (now - SEEN_RETENTION,))
            self._conn.execute(
                "DELETE FROM slack_outbox WHERE created_ts < ?",
                (now - LOOKBACK_DONE_RETENTION,))
            self._conn.commit()

    # -- seen items and dedupe -------------------------------------------

    def is_new_or_changed(self, dedupe_key: str, content_hash: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT content_hash FROM seen_items WHERE dedupe_key = ?",
                (dedupe_key,),
            ).fetchone()
            return row is None or row["content_hash"] != content_hash

    def get_seen_hash(self, dedupe_key: str) -> Optional[str]:
        """The content hash recorded for an item, or None if unseen.

        Used when a parked action is approved: the live item is
        compared against the hash from when it was briefed (issue #20).
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT content_hash FROM seen_items WHERE dedupe_key = ?",
                (dedupe_key,),
            ).fetchone()
            return None if row is None else row["content_hash"]

    def mark_seen(self, item) -> None:
        now = time.time()
        with self._lock:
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

    def unmark_seen(self, dedupe_key: str) -> None:
        """Remove an item from seen_items so it can resurface on a later
        poll (used when a held candidate expires; issue #29)."""
        with self._lock:
            self._conn.execute(
                "DELETE FROM seen_items WHERE dedupe_key = ?",
                (dedupe_key,),
            )
            self._conn.commit()

    # -- watermarks -------------------------------------------------------

    def get_watermark(self, adapter: str) -> Optional[float]:
        with self._lock:
            row = self._conn.execute(
                "SELECT since_ts FROM watermarks WHERE adapter = ?",
                (adapter,)
            ).fetchone()
            return None if row is None else float(row["since_ts"])

    def set_watermark(self, adapter: str, ts: float) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO watermarks (adapter, since_ts) VALUES (?, ?)
                ON CONFLICT(adapter) DO UPDATE SET since_ts = excluded.since_ts
                """,
                (adapter, float(ts)),
            )
            self._conn.commit()

    def rewind_watermark(self, adapter: str, ts: float) -> None:
        """Move an existing watermark backward to `ts` if it has already
        advanced past `ts`. Never advances a watermark forward (issue #29)."""
        target = float(ts)
        with self._lock:
            row = self._conn.execute(
                "SELECT since_ts FROM watermarks WHERE adapter = ?",
                (adapter,),
            ).fetchone()
            if row is not None and float(row["since_ts"]) > target:
                self._conn.execute(
                    "UPDATE watermarks SET since_ts = ? WHERE adapter = ?",
                    (target, adapter),
                )
                self._conn.commit()

    # -- delivered log ----------------------------------------------------

    def record_delivered(self, kind: str, summary: str, route: str,
                         refs: Optional[list] = None, topic: str = "",
                         source: str = "") -> int:
        if not source:
            source = ",".join(sorted({
                str(r.get("source")) for r in refs or []
                if isinstance(r, dict) and r.get("source")}))
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO delivered (ts, kind, summary, route, refs,"
                " topic, source) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (time.time(), kind, summary, route,
                 json.dumps(refs or []), topic or "", source),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def delivered(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM delivered ORDER BY id").fetchall()
            return [dict(r) for r in rows]

    def delivered_since(self, since_ts: float) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM delivered WHERE ts >= ? ORDER BY id",
                (float(since_ts),)).fetchall()
            return [dict(r) for r in rows]

    def get_delivered(self, delivered_id: int) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM delivered WHERE id = ?", (delivered_id,)
            ).fetchone()
            if row is None:
                return None
            out = dict(row)
            out["refs"] = json.loads(out.get("refs") or "[]")
            return out

    # -- pending actions --------------------------------------------------

    def add_pending(self, category: str, summary: str, action: dict,
                    evidence: Optional[list] = None,
                    deadline_ts: Optional[float] = None,
                    awaiting_first_surface: bool = False) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO pending_actions"
                " (created_ts, category, summary, action_json, evidence_json,"
                "  deadline_ts, awaiting_first_surface)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (time.time(), category, summary,
                 json.dumps(action), json.dumps(evidence or []),
                 None if deadline_ts is None else float(deadline_ts),
                 1 if awaiting_first_surface else 0),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def find_pending(self, category: str, summary: str,
                     action: dict) -> Optional[dict[str, Any]]:
        """An existing undecided row for the same action, if any.

        Delivery retries must not stack duplicate decisions for the
        same prepared work (issue #18).
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM pending_actions WHERE status = 'pending'"
                " AND category = ? AND summary = ? ORDER BY id",
                (category, summary),
            ).fetchall()
            for row in rows:
                entry = self._pending_row(row)
                if entry["action"] == action:
                    return entry
            return None

    def list_pending(self, status: str = "pending") -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM pending_actions WHERE status = ? ORDER BY id",
                (status,),
            ).fetchall()
            return [self._pending_row(r) for r in rows]

    def get_pending(self, pending_id: int) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM pending_actions WHERE id = ?", (pending_id,)
            ).fetchone()
            return None if row is None else self._pending_row(row)

    def set_pending_status(self, pending_id: int, status: str) -> None:
        decided = time.time() \
            if status in ("approved", "declined", "resolved", "failed", "expired") \
            else None
        with self._lock:
            self._conn.execute(
                "UPDATE pending_actions SET status = ?, decided_ts ="
                " COALESCE(?, decided_ts) WHERE id = ?",
                (status, decided, pending_id),
            )
            self._conn.commit()

    def transition_pending_status(self, pending_id: int,
                                  expected_status: str,
                                  new_status: str) -> bool:
        """Atomically move a pending row from expected_status to
        new_status. Returns True iff this call won the transition
        (issue #31): closes both multi-thread and cross-process
        (gateway + CLI) check-then-set races."""
        decided = time.time() \
            if new_status in ("approved", "declined", "resolved", "failed", "expired") \
            else None
        with self._lock:
            cur = self._conn.execute(
                "UPDATE pending_actions SET status = ?, decided_ts ="
                " COALESCE(?, decided_ts) WHERE id = ? AND status = ?",
                (new_status, decided, pending_id, expected_status),
            )
            self._conn.commit()
            return cur.rowcount == 1

    def mark_pending_reminded(self, pending_id: int,
                              deadline_ts: Optional[float] = None,
                              ts: Optional[float] = None) -> None:
        """A parked decision was re-surfaced as a reminder (issue #56)."""
        now = float(ts if ts is not None else time.time())
        with self._lock:
            self._conn.execute(
                "UPDATE pending_actions SET last_reminded_ts = ?,"
                " remind_count = remind_count + 1,"
                " awaiting_first_surface = 0,"
                " deadline_ts = COALESCE(?, deadline_ts) WHERE id = ?",
                (now, deadline_ts, pending_id),
            )
            self._conn.commit()

    def mark_pending_surfaced(self, pending_id: int,
                              deadline_ts: Optional[float] = None,
                              ts: Optional[float] = None) -> None:
        """A silently parked look-back decision has now been presented to
        the user for the first time on a scheduled look (does not count as
        a reminder). Records surfaced_ts so the 24h reminder clock starts
        when the user actually saw it (issue #76)."""
        now = float(ts if ts is not None else time.time())
        with self._lock:
            self._conn.execute(
                "UPDATE pending_actions SET awaiting_first_surface = 0,"
                " surfaced_ts = COALESCE(surfaced_ts, ?),"
                " deadline_ts = COALESCE(?, deadline_ts) WHERE id = ?",
                (now, deadline_ts, pending_id),
            )
            self._conn.commit()

    def set_pending_deadline(self, pending_id: int,
                             deadline_ts: Optional[float]) -> bool:
        """Set or clear a user-requested deadline on an undecided row.

        Clears last_reminded_ts when a new deadline is set so an earlier
        reminder cooldown does not suppress the newly scheduled time.
        Returns False if the row does not exist or is no longer pending.
        """
        with self._lock:
            if deadline_ts is None:
                cur = self._conn.execute(
                    "UPDATE pending_actions SET deadline_ts = NULL,"
                    " deadline_user_set = 0"
                    " WHERE id = ? AND status = 'pending'",
                    (pending_id,),
                )
            else:
                cur = self._conn.execute(
                    "UPDATE pending_actions SET deadline_ts = ?,"
                    " deadline_user_set = 1, last_reminded_ts = NULL"
                    " WHERE id = ? AND status = 'pending'",
                    (float(deadline_ts), pending_id),
                )
            self._conn.commit()
            return cur.rowcount == 1

    def expire_pending(self, pending_id: int, reason: str) -> bool:
        """Atomically move an undecided row to 'expired' (issue #56).
        Returns False if the user decided it in the meantime."""
        with self._lock:
            cur = self._conn.execute(
                "UPDATE pending_actions SET status = 'expired',"
                " decided_ts = ?, expired_reason = ?"
                " WHERE id = ? AND status = 'pending'",
                (time.time(), str(reason), pending_id),
            )
            self._conn.commit()
            return cur.rowcount == 1

    def delete_pending(self, pending_id: int) -> None:
        """Remove a pending row (used to roll back newly created decision
        rows if delivery fails; issues #18 and #38)."""
        with self._lock:
            self._conn.execute(
                "DELETE FROM pending_actions WHERE id = ?", (pending_id,))
            self._conn.commit()

    def list_pending_since(self, since_ts: float) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM pending_actions WHERE created_ts >= ? ORDER BY id",
                (float(since_ts),),
            ).fetchall()
            return [self._pending_row(r) for r in rows]

    @staticmethod
    def _pending_row(row: sqlite3.Row) -> dict[str, Any]:
        out = dict(row)
        out["action"] = json.loads(out.pop("action_json"))
        out["evidence"] = json.loads(out.pop("evidence_json"))
        return out

    # -- held candidates ----------------------------------------------------

    def add_held(self, window: str, payload: dict) -> int:
        """Persist a candidate whose source was unreachable, so a later
        look can re-verify and deliver it (issue #7)."""
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO held_candidates"
                " (created_ts, window, payload_json) VALUES (?, ?, ?)",
                (time.time(), window, json.dumps(payload)),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def list_held(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM held_candidates ORDER BY id").fetchall()
            out = []
            for r in rows:
                entry = dict(r)
                entry["payload"] = json.loads(entry.pop("payload_json"))
                out.append(entry)
            return out

    def set_held_attempts(self, held_id: int, attempts: int) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE held_candidates SET attempts = ? WHERE id = ?",
                (int(attempts), held_id),
            )
            self._conn.commit()

    def delete_held(self, held_id: int) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM held_candidates WHERE id = ?", (held_id,))
            self._conn.commit()

    # -- persisted briefs -----------------------------------------------------

    def save_brief(self, brief_id: str, window: str, items: list,
                   watermarks: dict, lookback_ids: list,
                   upcoming: Optional[list] = None,
                   carry_forwards: Optional[list] = None) -> None:
        payload = {
            "items": items,
            "watermarks": watermarks,
            "lookback_ids": lookback_ids,
            "upcoming": upcoming or [],
            "carry_forwards": carry_forwards or [],
        }
        with self._lock:
            self._conn.execute(
                "INSERT INTO briefs (brief_id, window, created_ts,"
                " payload_json) VALUES (?, ?, ?, ?)"
                " ON CONFLICT(brief_id) DO UPDATE SET"
                " payload_json = excluded.payload_json",
                (brief_id, window, time.time(), json.dumps(payload)),
            )
            self._conn.commit()

    def get_brief(self, brief_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM briefs WHERE brief_id = ?", (brief_id,)
            ).fetchone()
            if row is None:
                return None
            out = dict(row)
            out.update(json.loads(out.pop("payload_json")))
            return out

    def delete_brief(self, brief_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM briefs WHERE brief_id = ?", (brief_id,))
            self._conn.commit()

    # -- persisted reports ----------------------------------------------------

    def save_report(self, report_id: str, window: str,
                    entries: list[dict[str, Any]]) -> None:
        """Persist the structured lines of a scheduled-look report so
        finalize_report can rebuild final_response from actual action
        statuses after execution (issue #27)."""
        payload = {"entries": entries}
        with self._lock:
            self._conn.execute(
                "INSERT INTO reports (report_id, window, created_ts,"
                " payload_json) VALUES (?, ?, ?, ?)"
                " ON CONFLICT(report_id) DO UPDATE SET"
                " payload_json = excluded.payload_json",
                (report_id, window, time.time(), json.dumps(payload)),
            )
            self._conn.commit()

    def get_report(self, report_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM reports WHERE report_id = ?", (report_id,)
            ).fetchone()
            if row is None:
                return None
            out = dict(row)
            out.update(json.loads(out.pop("payload_json")))
            return out

    # -- look-back queue ----------------------------------------------------

    def record_session_end(self, session_id: str, ended_ts: float,
                           context: Optional[dict] = None) -> None:
        with self._lock:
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
        with self._lock:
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
        with self._lock:
            self._conn.execute(
                "UPDATE lookbacks SET status = 'done' WHERE session_id = ?",
                (session_id,),
            )
            self._conn.commit()

    # -- silent look-back carry-forwards ------------------------------------

    def add_lookback_note(self, session_id: str, kind: str, summary: str,
                          detail: str = "", topic: str = "") -> int:
        """Store a carry-forward captured silently during a look-back so
        the next scheduled look can review and fold it in. Deduplicates
        against already-queued notes with the same summary."""
        norm = " ".join(str(summary or "").lower().split())
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, summary FROM lookback_notes"
                " WHERE status = 'queued' ORDER BY id",
            ).fetchall()
            for r in rows:
                if " ".join(str(r["summary"] or "").lower().split()) == norm:
                    return int(r["id"])
            cur = self._conn.execute(
                "INSERT INTO lookback_notes"
                " (created_ts, session_id, kind, summary, detail, topic,"
                "  status) VALUES (?, ?, ?, ?, ?, ?, 'queued')",
                (time.time(), str(session_id or ""), str(kind or "information"),
                 str(summary), str(detail or ""), str(topic or "")),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def list_lookback_notes(self, status: str = "queued") -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM lookback_notes WHERE status = ? ORDER BY id",
                (status,),
            ).fetchall()
            return [dict(r) for r in rows]

    def mark_lookback_notes_consumed(self, note_ids: list[int]) -> None:
        ids = [int(i) for i in note_ids if i is not None]
        if not ids:
            return
        now = time.time()
        placeholders = ",".join("?" for _ in ids)
        with self._lock:
            self._conn.execute(
                f"UPDATE lookback_notes SET status = 'consumed',"
                f" consumed_ts = ? WHERE id IN ({placeholders})"
                f" AND status = 'queued'",
                [now, *ids],
            )
            self._conn.commit()

    # -- run log ------------------------------------------------------------

    def log(self, level: str, event: str, detail: str = "") -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO run_log (ts, level, event, detail)"
                " VALUES (?, ?, ?, ?)",
                (time.time(), level, event, detail),
            )
            self._conn.commit()

    def run_log(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM run_log ORDER BY id").fetchall()
            return [dict(r) for r in rows]

    def count_run_log(self, event: str, level: Optional[str] = None,
                      since_ts: float = 0.0) -> int:
        with self._lock:
            if level is None:
                row = self._conn.execute(
                    "SELECT COUNT(*) AS n FROM run_log"
                    " WHERE event = ? AND ts >= ?",
                    (event, float(since_ts)),
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT COUNT(*) AS n FROM run_log"
                    " WHERE event = ? AND level = ? AND ts >= ?",
                    (event, level, float(since_ts)),
                ).fetchone()
            return int(row["n"]) if row is not None else 0

    # -- upcoming look-ahead dedupe (issue #34) -----------------------------

    def is_upcoming_seen(self, dedupe_key: str,
                         occurrence_start: float) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM upcoming_seen"
                " WHERE dedupe_key = ? AND occurrence_start = ?",
                (dedupe_key, float(occurrence_start)),
            ).fetchone()
            return row is not None

    def mark_upcoming_seen(self, dedupe_key: str,
                           occurrence_start: float) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO upcoming_seen (dedupe_key, occurrence_start,"
                " seen_ts) VALUES (?, ?, ?)"
                " ON CONFLICT(dedupe_key, occurrence_start) DO UPDATE SET"
                " seen_ts = excluded.seen_ts",
                (dedupe_key, float(occurrence_start), time.time()),
            )
            self._conn.commit()

    # -- permit history & look activity log (issue #39) ---------------------

    def record_permit_granted(self, category: str,
                              ts: Optional[float] = None) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO permit_history (category, granted_ts)"
                " VALUES (?, ?) ON CONFLICT(category) DO NOTHING",
                (category, float(ts if ts is not None else time.time())),
            )
            self._conn.commit()

    def remove_permit_history(self, category: str) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM permit_history WHERE category = ?", (category,))
            self._conn.commit()

    def list_permit_history(self) -> dict[str, float]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT category, granted_ts FROM permit_history"
                " ORDER BY category").fetchall()
            return {r["category"]: float(r["granted_ts"]) for r in rows}

    def record_look_history(self, report_id: str, window: str,
                            payload: dict[str, Any],
                            ts: Optional[float] = None) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO look_history (ts, report_id, window, payload_json)"
                " VALUES (?, ?, ?, ?)",
                (float(ts if ts is not None else time.time()),
                 report_id, window, json.dumps(payload)),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def list_look_history(self, since_ts: float = 0.0) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM look_history WHERE ts >= ? ORDER BY ts, id",
                (float(since_ts),),
            ).fetchall()
            out = []
            for r in rows:
                entry = dict(r)
                entry.update(json.loads(entry.pop("payload_json")))
                out.append(entry)
            return out

    # -- delivered-item feedback & handled suppression (issue #41) ----------

    def record_feedback(self, delivered_id: int, feedback: str,
                        topic: str = "", summary: str = "",
                        kind: str = "",
                        refs: Optional[list] = None,
                        source: str = "") -> int:
        now = time.time()
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO delivered_feedback"
                " (delivered_id, ts, feedback, topic, summary, kind, refs_json,"
                "  source)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (int(delivered_id), now, feedback, topic, summary, kind,
                 json.dumps(refs or []), source),
            )
            if feedback == "handled":
                for ref in refs or []:
                    if isinstance(ref, dict) and "source" in ref \
                            and "source_id" in ref:
                        key = f"{ref['source']}:{ref['source_id']}"
                        self._conn.execute(
                            "INSERT INTO handled_items (dedupe_key, handled_ts)"
                            " VALUES (?, ?)"
                            " ON CONFLICT(dedupe_key) DO UPDATE SET"
                            " handled_ts = excluded.handled_ts",
                            (key, now),
                        )
            self._conn.commit()
            return int(cur.lastrowid)

    def is_handled(self, dedupe_key: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM handled_items WHERE dedupe_key = ?",
                (dedupe_key,),
            ).fetchone()
            return row is not None

    def recent_feedback(self, days: float = 30.0,
                        limit: int = 15) -> list[dict[str, Any]]:
        cutoff = time.time() - days * 86400.0
        with self._lock:
            rows = self._conn.execute(
                "SELECT delivered_id, ts, feedback, topic, summary, kind"
                " FROM delivered_feedback WHERE ts >= ?"
                " ORDER BY ts DESC, id DESC LIMIT ?",
                (cutoff, int(limit)),
            ).fetchall()
            return [dict(r) for r in rows]

    # -- urgent lane seen tracking (issue #35) ------------------------------

    def is_urgent_new(self, dedupe_key: str, content_hash: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT content_hash FROM urgent_seen WHERE dedupe_key = ?",
                (dedupe_key,),
            ).fetchone()
            return row is None or row["content_hash"] != content_hash

    def mark_urgent_seen(self, item) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO urgent_seen (dedupe_key, content_hash, seen_ts)"
                " VALUES (?, ?, ?)"
                " ON CONFLICT(dedupe_key) DO UPDATE SET"
                " content_hash = excluded.content_hash,"
                " seen_ts = excluded.seen_ts",
                (item.dedupe_key, item.content_hash(), time.time()),
            )
            self._conn.commit()

    # -- plugin-side urgent source fingerprints (issue #44) -----------------

    def set_source_fingerprint(self, source: str, fingerprint: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO source_fingerprints"
                " (source, fingerprint, updated_ts) VALUES (?, ?, ?)"
                " ON CONFLICT(source) DO UPDATE SET"
                " fingerprint = excluded.fingerprint,"
                " updated_ts = excluded.updated_ts",
                (source, str(fingerprint), time.time()),
            )
            self._conn.commit()

    def list_source_fingerprints(self) -> dict[str, str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT source, fingerprint FROM source_fingerprints"
                " ORDER BY source"
            ).fetchall()
            return {r["source"]: r["fingerprint"] for r in rows}

    def list_source_fingerprint_meta(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT source, fingerprint, updated_ts"
                " FROM source_fingerprints ORDER BY source"
            ).fetchall()
            return {
                r["source"]: {
                    "fingerprint": r["fingerprint"],
                    "updated_ts": float(r["updated_ts"]),
                }
                for r in rows
            }

    # -- Slack active-thread tracking (issue #47) ---------------------------

    def record_slack_thread(self, channel_id: str, thread_ts: str,
                            last_activity_ts: float) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO slack_active_threads"
                " (channel_id, thread_ts, last_activity_ts) VALUES (?, ?, ?)"
                " ON CONFLICT(channel_id, thread_ts) DO UPDATE SET"
                " last_activity_ts = MAX(last_activity_ts, excluded.last_activity_ts)",
                (str(channel_id), str(thread_ts), float(last_activity_ts)),
            )
            self._conn.commit()

    def list_slack_threads(self, channel_id: str, min_activity_ts: float,
                           limit: int = 50) -> list[str]:
        with self._lock:
            self._conn.execute(
                "DELETE FROM slack_active_threads"
                " WHERE channel_id = ? AND last_activity_ts < ?",
                (str(channel_id), float(min_activity_ts)),
            )
            rows = self._conn.execute(
                "SELECT thread_ts FROM slack_active_threads"
                " WHERE channel_id = ? AND last_activity_ts >= ?"
                " ORDER BY last_activity_ts DESC LIMIT ?",
                (str(channel_id), float(min_activity_ts), int(limit)),
            ).fetchall()
            self._conn.commit()
            return [str(r["thread_ts"]) for r in rows]

    # -- per-source health (issue #55) ---------------------------------------

    def record_source_ok(self, source: str,
                         ts: Optional[float] = None) -> None:
        """A scheduled look polled `source` successfully. Clears the
        failure streak but keeps notified_outage_start_ts, so the next
        delivered look can carry one recovery note."""
        now = float(ts if ts is not None else time.time())
        with self._lock:
            self._conn.execute(
                "INSERT INTO source_health (source, last_ok_ts)"
                " VALUES (?, ?) ON CONFLICT(source) DO UPDATE SET"
                " last_ok_ts = excluded.last_ok_ts,"
                " first_fail_ts = NULL,"
                " consecutive_failures = 0,"
                " last_notified_ts = NULL",
                (source, now),
            )
            self._conn.commit()

    def record_source_failure(self, source: str, error_class: str,
                              error_code: str = "",
                              ts: Optional[float] = None) -> None:
        """A scheduled look could not poll `source`. Only the sanitized
        class and code are stored, never the exception text."""
        now = float(ts if ts is not None else time.time())
        with self._lock:
            self._conn.execute(
                "INSERT INTO source_health (source, first_fail_ts,"
                " last_fail_ts, consecutive_failures, last_error_class,"
                " last_error_code) VALUES (?, ?, ?, 1, ?, ?)"
                " ON CONFLICT(source) DO UPDATE SET"
                " first_fail_ts = COALESCE(first_fail_ts,"
                "                          excluded.first_fail_ts),"
                " last_fail_ts = excluded.last_fail_ts,"
                " consecutive_failures = consecutive_failures + 1,"
                " last_error_class = excluded.last_error_class,"
                " last_error_code = excluded.last_error_code",
                (source, now, now, str(error_class), str(error_code)),
            )
            self._conn.commit()

    def get_source_health(self, source: str) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM source_health WHERE source = ?", (source,)
            ).fetchone()
            return None if row is None else dict(row)

    def list_source_health(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM source_health ORDER BY source").fetchall()
            return {r["source"]: dict(r) for r in rows}

    def mark_health_notified(self, source: str,
                             ts: Optional[float] = None) -> None:
        """The user was told about this source's outage. Remembers the
        outage start so recovery can be announced once."""
        now = float(ts if ts is not None else time.time())
        with self._lock:
            self._conn.execute(
                "UPDATE source_health SET last_notified_ts = ?,"
                " notified_outage_start_ts = COALESCE("
                "     notified_outage_start_ts, first_fail_ts)"
                " WHERE source = ?",
                (now, source),
            )
            self._conn.commit()

    def clear_health_outage(self, source: str) -> None:
        """The recovery note was delivered: forget the outage."""
        with self._lock:
            self._conn.execute(
                "UPDATE source_health SET notified_outage_start_ts = NULL,"
                " last_notified_ts = NULL WHERE source = ?",
                (source,),
            )
            self._conn.commit()

    # -- one-time coverage notes (issue #60) ---------------------------------

    def announced_coverage(self) -> set[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT source FROM coverage_announced").fetchall()
            return {r["source"] for r in rows}

    def mark_coverage_announced(self, source: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO coverage_announced (source, announced_ts)"
                " VALUES (?, ?) ON CONFLICT(source) DO NOTHING",
                (source, time.time()),
            )
            self._conn.commit()

    # -- feedback patterns and preference changes (issue #54) ---------------

    def feedback_patterns(self, days: float = 30.0,
                          since_ts: Optional[float] = None
                          ) -> list[dict[str, Any]]:
        """Feedback counts per topic over the window, computed in code
        so a pattern is judged from data. Only real signals are counted
        (not_useful, handled, useful, never); Hermes has no read
        receipts, so there is no "ignored" signal."""
        cutoff = since_ts if since_ts is not None \
            else time.time() - days * 86400.0
        with self._lock:
            rows = self._conn.execute(
                "SELECT topic, source, feedback, delivered_id"
                " FROM delivered_feedback WHERE ts >= ? AND topic != ''"
                " ORDER BY ts",
                (float(cutoff),),
            ).fetchall()
        from .gates import normalize_topic
        out: dict[str, dict[str, Any]] = {}
        for r in rows:
            # Normalized on read too, so rows stored before topics were
            # normalized group with new ones.
            topic = normalize_topic(r["topic"])
            if not topic:
                continue
            entry = out.setdefault(topic, {
                "topic": topic, "sources": [], "not_useful": 0,
                "handled": 0, "useful": 0, "never": 0,
                "delivered_ids": []})
            fb = r["feedback"]
            if fb in ("not_useful", "handled", "useful", "never"):
                entry[fb] += 1
            for src in str(r["source"] or "").split(","):
                if src and src not in entry["sources"]:
                    entry["sources"].append(src)
            if r["delivered_id"] not in entry["delivered_ids"]:
                entry["delivered_ids"].append(r["delivered_id"])
        return sorted(out.values(),
                      key=lambda e: (-e["not_useful"], e["topic"]))

    def add_preference_change(self, operation: str, value: str,
                              origin: str, status: str,
                              signal: str = "", previous: str = "",
                              cooldown_until: Optional[float] = None
                              ) -> int:
        now = time.time()
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO preference_changes (ts, operation, value,"
                " origin, status, signal, previous, reinforced_ts,"
                " cooldown_until, updated_ts)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (now, operation, value, origin, status, signal, previous,
                 now, cooldown_until, now),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def list_preference_changes(self, status: Optional[str] = None,
                                since_ts: float = 0.0
                                ) -> list[dict[str, Any]]:
        with self._lock:
            if status is None:
                rows = self._conn.execute(
                    "SELECT * FROM preference_changes WHERE updated_ts >= ?"
                    " ORDER BY id", (float(since_ts),)).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM preference_changes WHERE status = ?"
                    " AND updated_ts >= ? ORDER BY id",
                    (status, float(since_ts))).fetchall()
            return [dict(r) for r in rows]

    def get_preference_change(self, change_id: int
                              ) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM preference_changes WHERE id = ?",
                (int(change_id),)).fetchone()
            return None if row is None else dict(row)

    def set_preference_change_status(self, change_id: int, status: str,
                                     cooldown_until: Optional[float] = None
                                     ) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE preference_changes SET status = ?,"
                " cooldown_until = COALESCE(?, cooldown_until),"
                " updated_ts = ? WHERE id = ?",
                (status, cooldown_until, time.time(), int(change_id)))
            self._conn.commit()

    def reinforce_preference_change(self, change_id: int) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE preference_changes SET reinforced_ts = ?"
                " WHERE id = ?", (time.time(), int(change_id)))
            self._conn.commit()

    def preference_change_blocked(self, operation: str, value: str,
                                  now: Optional[float] = None) -> bool:
        """True when this exact change is active, or was undone or
        declined and is still inside its cooldown."""
        now = now if now is not None else time.time()
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM preference_changes WHERE operation = ?"
                " AND lower(value) = lower(?) AND (status = 'active'"
                "  OR (cooldown_until IS NOT NULL AND cooldown_until > ?))",
                (operation, value, now)).fetchone()
            return row is not None

    # -- gateway transport heartbeats & Slack button outbox (issue #91) ------

    def set_transport_heartbeat(self, transport: str,
                                meta: Optional[dict[str, Any]] = None,
                                now: Optional[float] = None) -> None:
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._conn.execute(
                "INSERT INTO transport_heartbeats"
                " (transport, updated_ts, meta_json) VALUES (?, ?, ?)"
                " ON CONFLICT(transport) DO UPDATE SET"
                " updated_ts = excluded.updated_ts,"
                " meta_json = excluded.meta_json",
                (str(transport), ts, json.dumps(meta or {})),
            )
            self._conn.commit()

    def get_transport_heartbeat(self, transport: str
                                ) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT transport, updated_ts, meta_json"
                " FROM transport_heartbeats WHERE transport = ?",
                (str(transport),),
            ).fetchone()
            if row is None:
                return None
            return {
                "transport": row["transport"],
                "updated_ts": float(row["updated_ts"]),
                "meta": json.loads(row["meta_json"] or "{}"),
            }

    def clear_transport_heartbeat(self, transport: str) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM transport_heartbeats WHERE transport = ?",
                (str(transport),),
            )
            self._conn.commit()

    def enqueue_slack_outbox(self, report_id: str, pending_id: int,
                             channel_id: str, message_text: str,
                             thread_ts: str = "") -> tuple[int, bool]:
        """Insert a Slack Block Kit message into the outbox. Idempotent on
        report_id: returns (outbox_id, created)."""
        now = time.time()
        with self._lock:
            existing = self._conn.execute(
                "SELECT id FROM slack_outbox WHERE report_id = ?",
                (str(report_id),),
            ).fetchone()
            if existing is not None:
                return int(existing["id"]), False
            cur = self._conn.execute(
                "INSERT INTO slack_outbox"
                " (created_ts, report_id, pending_id, channel_id, thread_ts,"
                "  message_text, status, attempts, updated_ts)"
                " VALUES (?, ?, ?, ?, ?, ?, 'queued', 0, ?)",
                (now, str(report_id), int(pending_id), str(channel_id),
                 str(thread_ts or ""), str(message_text), now),
            )
            self._conn.commit()
            return int(cur.lastrowid), True

    def claim_next_slack_outbox(self, max_attempts: int = 3
                                ) -> Optional[dict[str, Any]]:
        """Atomically claim one queued Slack outbox row for sending."""
        now = time.time()
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM slack_outbox"
                " WHERE status = 'queued' AND attempts < ?"
                " ORDER BY id LIMIT 1",
                (int(max_attempts),),
            ).fetchone()
            if row is None:
                return None
            oid = int(row["id"])
            cur = self._conn.execute(
                "UPDATE slack_outbox"
                " SET status = 'sending', attempts = attempts + 1,"
                "     updated_ts = ?"
                " WHERE id = ? AND status = 'queued'",
                (now, oid),
            )
            self._conn.commit()
            if cur.rowcount != 1:
                return None
            claimed = self._conn.execute(
                "SELECT * FROM slack_outbox WHERE id = ?", (oid,),
            ).fetchone()
            return dict(claimed) if claimed is not None else None

    def mark_slack_outbox_sent(self, outbox_id: int, posted_channel: str,
                               posted_ts: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE slack_outbox"
                " SET status = 'sent', posted_channel = ?, posted_ts = ?,"
                "     last_error = '', updated_ts = ?"
                " WHERE id = ?",
                (str(posted_channel), str(posted_ts), time.time(),
                 int(outbox_id)),
            )
            self._conn.commit()

    def mark_slack_outbox_failed(self, outbox_id: int, error: str,
                                 max_attempts: int = 3) -> None:
        now = time.time()
        with self._lock:
            row = self._conn.execute(
                "SELECT attempts FROM slack_outbox WHERE id = ?",
                (int(outbox_id),),
            ).fetchone()
            if row is None:
                return
            next_status = "queued" if int(row["attempts"]) < int(max_attempts) \
                else "failed"
            self._conn.execute(
                "UPDATE slack_outbox"
                " SET status = ?, last_error = ?, updated_ts = ?"
                " WHERE id = ?",
                (next_status, str(error)[:500], now, int(outbox_id)),
            )
            self._conn.commit()

    def find_slack_outbox_by_message(
        self, channel_id: str, message_ts: str,
        pending_id: Optional[int] = None,
    ) -> Optional[dict[str, Any]]:
        with self._lock:
            if pending_id is not None:
                row = self._conn.execute(
                    "SELECT * FROM slack_outbox"
                    " WHERE posted_channel = ? AND posted_ts = ?"
                    "   AND pending_id = ?"
                    " ORDER BY id DESC LIMIT 1",
                    (str(channel_id), str(message_ts), int(pending_id)),
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT * FROM slack_outbox"
                    " WHERE posted_channel = ? AND posted_ts = ?"
                    " ORDER BY id DESC LIMIT 1",
                    (str(channel_id), str(message_ts)),
                ).fetchone()
            return dict(row) if row is not None else None

    def mark_slack_outbox_resolved(self, outbox_id: int, action: str,
                                   resolved_by: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE slack_outbox"
                " SET status = 'resolved', resolved_action = ?,"
                "     resolved_by = ?, updated_ts = ?"
                " WHERE id = ?",
                (str(action), str(resolved_by), time.time(), int(outbox_id)),
            )
            self._conn.commit()

    def list_slack_outbox(self, status: Optional[str] = None
                          ) -> list[dict[str, Any]]:
        with self._lock:
            if status is None:
                rows = self._conn.execute(
                    "SELECT * FROM slack_outbox ORDER BY id").fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM slack_outbox WHERE status = ? ORDER BY id",
                    (str(status),)).fetchall()
            return [dict(r) for r in rows]
