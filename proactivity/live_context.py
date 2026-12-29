"""Read-only recent live-chat context for scheduled looks (issue #87).

Scheduled looks run in isolated cron sessions. If the user just discussed,
resolved, or deferred an email, Slack thread, or CRM item in a live chat
minutes earlier—before the post-session look-back runs—the look would
otherwise send a stale ping.

This module reads a small, bounded window of recent non-cron turns from
Hermes's `<HERMES_HOME>/state.db` in strictly read-only mode (`?mode=ro`).
Failures fail open (return `[]`) so a missing, locked, or differently
structured database never blocks a look. Entries are context only and may
never be cited as verified source evidence.
"""

from __future__ import annotations

import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

DEFAULT_RECENT_CHAT_HOURS = 3.0
MAX_RECENT_SESSIONS = 4
MAX_MESSAGES_PER_SESSION = 6
MAX_CHARS_PER_MESSAGE = 240
MAX_TOTAL_CHARS = 2400

RECENT_LIVE_CONTEXT_NOTE = (
    "Recent live conversations (context only, never cite as evidence). "
    "Skip or treat as already resolved anything the user just discussed, "
    "handled, or deferred here."
)


def _parse_ts(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def _clip(text: str, limit: int) -> str:
    cleaned = " ".join(str(text or "").split())
    if len(cleaned) <= limit:
        return cleaned
    return cleaned[: max(1, limit - 1)].rstrip() + "…"


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    try:
        rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    except sqlite3.Error:
        return set()
    return {str(r[1]) for r in rows}


def read_recent_live_context(
    state_db_path: Optional[Path],
    *,
    window_hours: float = DEFAULT_RECENT_CHAT_HOURS,
    now: Optional[float] = None,
    max_sessions: int = MAX_RECENT_SESSIONS,
    max_messages_per_session: int = MAX_MESSAGES_PER_SESSION,
    max_chars_per_message: int = MAX_CHARS_PER_MESSAGE,
    max_total_chars: int = MAX_TOTAL_CHARS,
) -> list[dict[str, Any]]:
    """Return compact recent non-cron conversation turns from Hermes's
    state.db (`?mode=ro`), bounded by time window and total char budget."""
    if state_db_path is None or window_hours <= 0:
        return []
    path = Path(state_db_path)
    if not path.is_file():
        return []
    now_ts = time.time() if now is None else float(now)
    cutoff = now_ts - float(window_hours) * 3600.0

    conn: Optional[sqlite3.Connection] = None
    try:
        conn = sqlite3.connect(
            f"file:{path}?mode=ro", uri=True, timeout=2.0)
        conn.row_factory = sqlite3.Row
        s_cols = _table_columns(conn, "sessions")
        m_cols = _table_columns(conn, "messages")
        if not {"id", "source"}.issubset(s_cols) \
                or not {"session_id", "role", "content"}.issubset(m_cols):
            return []

        ts_candidates = [
            c for c in ("last_activity_at", "ended_at", "started_at")
            if c in s_cols
        ]
        if not ts_candidates:
            return []
        ts_expr = (
            f"COALESCE({', '.join(ts_candidates)})"
            if len(ts_candidates) > 1 else ts_candidates[0]
        )
        title_col = "title" if "title" in s_cols else "'' AS title"
        hidden_clause = " AND COALESCE(hidden, 0) = 0" \
            if "hidden" in s_cols else ""
        sess_rows = conn.execute(
            f"SELECT id, source, {title_col}, {ts_expr} AS activity_ts"
            " FROM sessions"
            " WHERE lower(COALESCE(source, '')) != 'cron'"
            "   AND id NOT LIKE 'cron_%'"
            f"{hidden_clause}"
            " ORDER BY activity_ts DESC"
            " LIMIT ?",
            (max(1, int(max_sessions)) * 4,),
        ).fetchall()

        msg_filters = ["session_id = ?", "role IN ('user', 'assistant')",
                       "content IS NOT NULL", "trim(content) != ''"]
        if "compacted" in m_cols:
            msg_filters.append("COALESCE(compacted, 0) = 0")
        if "active" in m_cols:
            msg_filters.append("COALESCE(active, 1) = 1")
        order_col = "timestamp DESC, id DESC" if "timestamp" in m_cols \
            else "id DESC"

        out: list[dict[str, Any]] = []
        total_chars = 0
        for row in sess_rows:
            if len(out) >= max_sessions or total_chars >= max_total_chars:
                break
            act_ts = _parse_ts(row["activity_ts"])
            if act_ts is None or act_ts < cutoff or act_ts > now_ts + 300.0:
                continue
            sid = str(row["id"])
            msg_rows = conn.execute(
                "SELECT role, content"
                " FROM messages"
                f" WHERE {' AND '.join(msg_filters)}"
                f" ORDER BY {order_col}"
                " LIMIT ?",
                (sid, max(1, int(max_messages_per_session))),
            ).fetchall()
            turns: list[dict[str, str]] = []
            for m in reversed(msg_rows):
                snippet = _clip(str(m["content"]), max_chars_per_message)
                if not snippet or snippet == "[SILENT]":
                    continue
                if total_chars + len(snippet) > max_total_chars and turns:
                    break
                turns.append({"role": str(m["role"]), "text": snippet})
                total_chars += len(snippet)
            if not turns:
                continue
            entry: dict[str, Any] = {
                "session_id": sid,
                "source": str(row["source"] or ""),
                "last_activity_ts": act_ts,
                "turns": turns,
            }
            title = str(row["title"] or "").strip()
            if title:
                entry["title"] = _clip(title, 100)
            out.append(entry)
        return out
    except sqlite3.Error:
        return []
    finally:
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass


def _parse_routable_origin(raw: Any) -> Optional[dict[str, Any]]:
    """Return a routable gateway origin dict, or None if invalid/non-routable."""
    if isinstance(raw, dict):
        data = raw
    elif isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        try:
            data = json.loads(text)
        except (TypeError, ValueError):
            return None
    else:
        return None
    if not isinstance(data, dict):
        return None
    platform = str(data.get("platform") or "").strip().lower()
    chat_id = str(data.get("chat_id") or "").strip()
    if not platform or platform in ("cron", "cli") or not chat_id:
        return None
    return data


def find_most_recent_live_session(
    state_db_path: Optional[Path],
    *,
    window_hours: float = DEFAULT_RECENT_CHAT_HOURS,
    now: Optional[float] = None,
    require_routable: bool = True,
) -> Optional[dict[str, Any]]:
    """Return metadata for the single most recent non-cron, non-hidden
    conversation in Hermes's state.db (`?mode=ro`) within *window_hours*.

    When *require_routable* is True (default), skips sessions that lack both
    a gateway ``session_key`` and a routable ``origin_json`` so callers never
    pass a raw ``sessions.id`` where Hermes expects a routing key.

    Returns None when unavailable, empty, or outside the time window.
    """
    if state_db_path is None or window_hours <= 0:
        return None
    path = Path(state_db_path)
    if not path.is_file():
        return None
    now_ts = time.time() if now is None else float(now)
    cutoff = now_ts - float(window_hours) * 3600.0

    conn: Optional[sqlite3.Connection] = None
    try:
        conn = sqlite3.connect(
            f"file:{path}?mode=ro", uri=True, timeout=2.0)
        conn.row_factory = sqlite3.Row
        s_cols = _table_columns(conn, "sessions")
        if not {"id", "source"}.issubset(s_cols):
            return None
        ts_candidates = [
            c for c in ("last_activity_at", "ended_at", "started_at")
            if c in s_cols
        ]
        if not ts_candidates:
            return None
        ts_expr = (
            f"COALESCE({', '.join(ts_candidates)})"
            if len(ts_candidates) > 1 else ts_candidates[0]
        )
        hidden_clause = " AND COALESCE(hidden, 0) = 0" \
            if "hidden" in s_cols else ""
        chat_col = "chat_id" if "chat_id" in s_cols else "'' AS chat_id"
        key_col = "session_key" if "session_key" in s_cols \
            else "'' AS session_key"
        origin_col = "origin_json" if "origin_json" in s_cols \
            else "'' AS origin_json"
        row = conn.execute(
            f"SELECT id, source, {chat_col}, {key_col}, {origin_col},"
            f" {ts_expr} AS activity_ts"
            " FROM sessions"
            " WHERE lower(COALESCE(source, '')) != 'cron'"
            "   AND id NOT LIKE 'cron_%'"
            f"{hidden_clause}"
            " ORDER BY activity_ts DESC"
            " LIMIT 25",
        ).fetchall()
        for r in row:
            act_ts = _parse_ts(r["activity_ts"])
            if act_ts is None or act_ts < cutoff or act_ts > now_ts + 300.0:
                continue
            session_key = str(r["session_key"] or "").strip()
            if session_key.startswith("cron_"):
                session_key = ""
            origin = _parse_routable_origin(r["origin_json"])
            if require_routable and not session_key and origin is None:
                continue
            out: dict[str, Any] = {
                "session_id": str(r["id"]),
                "source": str(r["source"] or ""),
                "last_activity_ts": act_ts,
            }
            if session_key:
                out["session_key"] = session_key
            if origin is not None:
                out["origin"] = origin
            chat_id = str(r["chat_id"] or "").strip()
            if chat_id:
                out["chat_id"] = chat_id
            return out
        return None
    except sqlite3.Error:
        return None
    finally:
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass
