"""Read-only host cron jobs adapter (issue #84).

Reads Hermes's own cron inventory (`<HERMES_HOME>/cron/jobs.json`),
execution ledger (`<HERMES_HOME>/cron/executions.db`, opened `?mode=ro`),
and bounded excerpts of local-delivery outputs
(`<HERMES_HOME>/cron/output/<job_id>/*.md`) so proactivity looks can
notice broken, stale, or silently repeating host automations.

Strictly read-only: no code path writes to, creates, updates, or deletes
any file or database under the host's cron directory. Healthy runs stay
silent (zero items emitted). Excludes `proactivity-*` jobs so the plugin
never audits itself.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from .base import Item, SourceAdapter, SourceUnavailable

SUCCESS_STATUSES = frozenset(
    {"completed", "ok", "succeeded", "success", "no_change"})
FAILURE_STATUSES = frozenset(
    {"failed", "error", "timeout", "missed", "unknown"})

DEFAULT_MIN_CONSECUTIVE_FAILURES = 2
DEFAULT_MIN_REPEATED_FINDINGS = 2
DEFAULT_STALE_DAYS = 7.0
DEFAULT_OUTPUT_HISTORY = 5
MAX_OUTPUT_READ_BYTES = 8192
MAX_ARCHIVE_SCAN_BYTES = 262_144
MAX_ARCHIVE_TAIL_BYTES = 16_384
MAX_EXCERPT_CHARS = 500
MAX_ERROR_CHARS = 200

# Volatile tokens stripped before hashing local outputs so repeated
# identical findings with fresh timestamps or run IDs collapse into one
# stable pattern instead of N separate items.
_VOLATILE_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}(?:[T _]\d{2}:\d{2}(?::\d{2})?(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?\b"
    r"|\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b"
    r"|\b(?:run|exec|execution|job)[_-]?id[:=\s]+[A-Za-z0-9_-]+\b",
    re.IGNORECASE,
)

_QUIET_OUTPUT_RE = re.compile(
    r"^(?:\[silent\]|silent|no[_\s]reply|no\s+changes?|all\s+clear|nothing\s+new|ok|healthy)\.?$",
    re.IGNORECASE,
)

# Hermes cron archive patterns (matching cron/scheduler.py and
# cron/scheduler_prompt.py).
_SILENT_HEADER_RE = re.compile(
    r"^(?:status\s*:\s*(?:silent|no_change)\b|script\s+gate\s+returned\s+`?wakeagent=false`?)",
    re.IGNORECASE,
)
_PROMPT_SECTION_SPLIT_RE = re.compile(r"\n(?:\*\*Prompt Characters:\*\*|## Prompt\b)")
_PROMPT_FRAME_RE = re.compile(r"(?m)^\*\*Prompt Characters:\*\* (\d+)\n## Prompt\n\n")
_RESPONSE_FRAME_RE = re.compile(r"\*\*Response Characters:\*\* (\d+)\n## Response\n\n")
_RESPONSE_HEADING_RE = re.compile(r"(?m)^## Response[ \t]*$")
_OWN_LINE_SILENCE_RE = re.compile(
    r"^`*(?:\[silent\]|silent|no[_\s]reply)`*\.?$",
    re.IGNORECASE,
)
_LEADING_SILENT_TOKEN_RE = re.compile(r"^`?\[silent\]`?(?:\s|$)", re.IGNORECASE)


def _is_quiet_body(text: str) -> bool:
    """Return True if an output body represents a quiet/silent run."""
    stripped = str(text or "").strip()
    if not stripped:
        return True
    if _QUIET_OUTPUT_RE.match(_normalize_text(stripped)):
        return True
    if _LEADING_SILENT_TOKEN_RE.match(stripped):
        return True
    lines = [ln for ln in stripped.splitlines() if ln.strip()]
    if _OWN_LINE_SILENCE_RE.match(lines[0].strip()) or _OWN_LINE_SILENCE_RE.match(
        lines[-1].strip()
    ):
        return True
    return False


def _extract_agent_response(archive: str, *, full_archive: bool) -> tuple[bool, str]:
    """Extract the agent's final response from a Hermes cron archive."""
    if full_archive:
        pm = _PROMPT_FRAME_RE.search(archive)
        if pm is not None:
            response_start = pm.end() + int(pm.group(1)) + 2
            rm = _RESPONSE_FRAME_RE.match(archive, response_start)
            if rm is not None:
                resp = archive[rm.end() : rm.end() + int(rm.group(1))].strip()
                return (False, resp[:MAX_OUTPUT_READ_BYTES])
    matches = list(_RESPONSE_HEADING_RE.finditer(archive))
    if matches:
        last = matches[-1]
        return (False, archive[last.end() :].strip()[:MAX_OUTPUT_READ_BYTES])
    if full_archive:
        return (True, "")
    return (False, archive.strip()[:MAX_OUTPUT_READ_BYTES])


def _read_archive_output(path: Path, file_size: int) -> tuple[bool, str]:
    """Read a cron output file, stripping Hermes archive wrappers.

    Returns ``(is_silent_header, body_text)``.
    """
    with path.open("rb") as fh:
        head_raw = fh.read(MAX_OUTPUT_READ_BYTES)
    head_text = head_raw.decode("utf-8", errors="replace").lstrip("\ufeff").replace("\r\n", "\n")

    lines = head_text.splitlines()
    first_nonempty_idx = next(
        (i for i, ln in enumerate(lines) if ln.strip()), None
    )
    if first_nonempty_idx is None:
        return (True, "")
    if not lines[first_nonempty_idx].strip().lower().startswith("# cron job:"):
        return (False, head_text.strip())

    sep_pos = head_text.find("\n---\n")
    prompt_match = _PROMPT_SECTION_SPLIT_RE.search(head_text)
    prompt_pos = prompt_match.start() if prompt_match is not None else None

    header_end = len(head_text)
    if sep_pos != -1:
        header_end = min(header_end, sep_pos)
    if prompt_pos is not None:
        header_end = min(header_end, prompt_pos)
    header_lines = head_text[:header_end].splitlines()
    hdr_first_idx = next(
        (i for i, ln in enumerate(header_lines) if ln.strip()), 0
    )
    for line in header_lines[hdr_first_idx + 1 :]:
        plain = re.sub(r"\*+", "", line).strip()
        if _SILENT_HEADER_RE.match(plain):
            return (True, "")

    if sep_pos != -1 and (prompt_pos is None or sep_pos < prompt_pos):
        return (False, head_text[sep_pos + 5 :].strip())

    if prompt_pos is not None or _RESPONSE_HEADING_RE.search(head_text):
        if file_size <= MAX_OUTPUT_READ_BYTES:
            return _extract_agent_response(head_text, full_archive=True)
        if file_size <= MAX_ARCHIVE_SCAN_BYTES:
            full_text = (
                path.read_bytes()
                .decode("utf-8", errors="replace")
                .lstrip("\ufeff")
                .replace("\r\n", "\n")
            )
            return _extract_agent_response(full_text, full_archive=True)
        with path.open("rb") as fh:
            fh.seek(max(0, file_size - MAX_ARCHIVE_TAIL_BYTES))
            tail_raw = fh.read(MAX_ARCHIVE_TAIL_BYTES)
        tail_text = tail_raw.decode("utf-8", errors="replace").replace("\r\n", "\n")
        return _extract_agent_response(tail_text, full_archive=False)

    return (False, head_text.strip())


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


def _iso_utc(ts: float) -> str:
    return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M UTC")


def _normalize_text(text: str) -> str:
    stripped = _VOLATILE_RE.sub(" ", str(text or ""))
    return " ".join(stripped.lower().split())


def _format_schedule(raw: Any) -> str:
    if isinstance(raw, dict):
        for key in ("expr", "cron", "display", "raw", "every"):
            if raw.get(key):
                return str(raw[key])
        return json.dumps(raw, sort_keys=True)
    return str(raw or "")


class HostJobsAdapter(SourceAdapter):
    """Read-only source covering the host's non-proactivity cron jobs."""

    name = "host_jobs"

    def __init__(self, settings: Optional[dict[str, Any]] = None,
                 cron_dir: Optional[Path] = None):
        cfg = dict(settings or {})
        raw_dir = cfg.get("cron_dir") or cron_dir
        self.cron_dir = Path(raw_dir).expanduser() if raw_dir else None
        self.min_consecutive_failures = max(
            1, int(cfg.get("min_consecutive_failures",
                           DEFAULT_MIN_CONSECUTIVE_FAILURES)))
        self.min_repeated_findings = max(
            2, int(cfg.get("min_repeated_findings",
                           DEFAULT_MIN_REPEATED_FINDINGS)))
        self.stale_days = max(
            1.0, float(cfg.get("stale_days", DEFAULT_STALE_DAYS)))
        self.output_history = max(
            2, int(cfg.get("output_history", DEFAULT_OUTPUT_HISTORY)))
        self.exclude_prefixes = tuple(
            str(p) for p in cfg.get("exclude_prefixes", ("proactivity-",))
            if str(p)
        )
        self._now_fn = cfg.get("_now_fn") or time.time

    # -- read-only host data loaders -----------------------------------------

    def _load_jobs(self) -> list[dict[str, Any]]:
        if self.cron_dir is None:
            return []
        jobs_path = self.cron_dir / "jobs.json"
        if not jobs_path.is_file():
            return []
        try:
            raw = json.loads(jobs_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise SourceUnavailable(f"cannot read jobs.json: {exc}") from exc
        if isinstance(raw, dict):
            jobs = raw.get("jobs", [])
        elif isinstance(raw, list):
            jobs = raw
        else:
            return []
        out: list[dict[str, Any]] = []
        for entry in jobs:
            if not isinstance(entry, dict):
                continue
            job_id = str(entry.get("id") or entry.get("job_id") or "").strip()
            name = str(entry.get("name") or job_id).strip()
            if not job_id:
                continue
            if any(name.startswith(pref) for pref in self.exclude_prefixes):
                continue
            if entry.get("enabled") is False:
                continue
            out.append({
                "id": job_id,
                "name": name,
                "schedule": _format_schedule(entry.get("schedule")),
                "enabled": True,
                "deliver": str(entry.get("deliver") or "local"),
                "last_status": str(entry.get("last_status") or "").lower(),
                "last_error": str(entry.get("last_error") or "").strip(),
                "last_run_silent": bool(entry.get("last_run_silent")),
                "last_run_ts": _parse_ts(
                    entry.get("last_run_at") or entry.get("last_run_ts")),
                "created_ts": _parse_ts(
                    entry.get("created_at") or entry.get("created_ts")),
            })
        return out

    def _load_executions(self) -> dict[str, list[dict[str, Any]]]:
        """Return job_id -> list of execution rows ordered newest-first."""
        if self.cron_dir is None:
            return {}
        db_path = self.cron_dir / "executions.db"
        if not db_path.is_file():
            return {}
        conn: Optional[sqlite3.Connection] = None
        try:
            conn = sqlite3.connect(
                f"file:{db_path}?mode=ro", uri=True, timeout=2.0)
            conn.row_factory = sqlite3.Row
            cols = {
                str(r[1]) for r in conn.execute(
                    "PRAGMA table_info(executions)").fetchall()
            }
            if not {"job_id", "status"}.issubset(cols):
                return {}
            sel = ["job_id", "status"]
            for opt in ("started_at", "finished_at", "error",
                        "delivery_outcome", "scheduled_instant"):
                if opt in cols:
                    sel.append(opt)
            order_col = (
                "COALESCE(finished_at, started_at, scheduled_instant) DESC"
                if {"finished_at", "started_at", "scheduled_instant"}.issubset(cols)
                else ("started_at DESC" if "started_at" in cols else "rowid DESC")
            )
            rows = conn.execute(
                f"SELECT {', '.join(sel)} FROM executions ORDER BY {order_col}"
            ).fetchall()
            grouped: dict[str, list[dict[str, Any]]] = {}
            for r in rows:
                jid = str(r["job_id"])
                bucket = grouped.setdefault(jid, [])
                if len(bucket) >= 25:
                    continue
                started = _parse_ts(r["started_at"]) if "started_at" in cols else None
                finished = _parse_ts(r["finished_at"]) if "finished_at" in cols else None
                ts = finished or started or (
                    _parse_ts(r["scheduled_instant"])
                    if "scheduled_instant" in cols else None
                )
                duration = (
                    round(max(0.0, finished - started), 2)
                    if started is not None and finished is not None
                    else None
                )
                bucket.append({
                    "status": str(r["status"] or "").lower(),
                    "ts": ts,
                    "duration_s": duration,
                    "error": str(r["error"] or "").strip()
                    if "error" in cols else "",
                    "delivery_outcome": str(r["delivery_outcome"] or "").strip()
                    if "delivery_outcome" in cols else "",
                })
            return grouped
        except sqlite3.Error as exc:
            raise SourceUnavailable(
                f"cannot read executions.db: {exc}") from exc
        finally:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

    def _read_recent_outputs(self, job_id: str) -> list[dict[str, Any]]:
        """Read bounded excerpts of recent local output files (newest first)."""
        if self.cron_dir is None:
            return []
        out_dir = self.cron_dir / "output" / job_id
        if not out_dir.is_dir():
            return []
        files = []
        try:
            for child in out_dir.iterdir():
                if not child.is_file():
                    continue
                if child.name == "monitor_last_output.txt" \
                        or child.name.startswith("."):
                    continue
                if child.suffix.lower() not in (".md", ".txt", ".log"):
                    continue
                try:
                    st = child.stat()
                except OSError:
                    continue
                files.append((st.st_mtime, child.name, child, st.st_size))
        except OSError:
            return []
        files.sort(key=lambda t: (t[0], t[1]), reverse=True)
        results: list[dict[str, Any]] = []
        for mtime, fname, path, file_size in files[: self.output_history]:
            try:
                is_silent_header, body = _read_archive_output(path, file_size)
            except OSError:
                continue
            quiet = is_silent_header or _is_quiet_body(body)
            norm = "" if quiet else _normalize_text(body)
            results.append({
                "file": fname,
                "ts": float(mtime),
                "excerpt": body[:MAX_EXCERPT_CHARS],
                "norm": norm,
                "quiet": quiet,
                "hash": hashlib.sha256(norm.encode("utf-8")).hexdigest()
                if (not quiet and norm) else "",
            })
        return results

    # -- issue evaluation ----------------------------------------------------

    def _evaluate_job(self, job: dict[str, Any],
                      runs: list[dict[str, Any]],
                      now: float) -> list[Item]:
        items: list[Item] = []
        jid = job["id"]
        terminal = [
            r for r in runs
            if r["status"] in SUCCESS_STATUSES | FAILURE_STATUSES
        ]

        # 1. Repeated consecutive failures (surfaces once per unbroken streak).
        fail_streak: list[dict[str, Any]] = []
        for r in terminal:
            if r["status"] in FAILURE_STATUSES:
                fail_streak.append(r)
            else:
                break
        emitted_failure = False
        if len(fail_streak) >= self.min_consecutive_failures:
            latest = fail_streak[0]
            earliest = fail_streak[-1]
            latest_ts = latest["ts"] or job["last_run_ts"] or now
            first_ts = earliest["ts"] or latest_ts
            latest_err = latest["error"] or job["last_error"] or "run failed"
            earliest_err = earliest["error"] or latest_err
            norm_err = _normalize_text(latest_err)[:MAX_ERROR_CHARS]
            # Keep display error stable across consecutive failures with
            # the same normalized error so content_hash stays identical
            # and the outage surfaces once rather than on every retry.
            display_err = (
                earliest_err
                if _normalize_text(earliest_err)[:MAX_ERROR_CHARS] == norm_err
                else latest_err
            )
            items.append(Item(
                source=self.name,
                source_id=f"job:{jid}:failure",
                timestamp=latest_ts,
                kind="host_job_failure",
                payload={
                    "job_id": jid,
                    "job_name": job["name"],
                    "schedule": job["schedule"],
                    "enabled": True,
                    "deliver": job["deliver"],
                    "issue": "repeated_failure",
                    "last_status": latest["status"],
                    "error": display_err[:MAX_ERROR_CHARS],
                    "error_signature": norm_err,
                    "failing_since": _iso_utc(first_ts),
                    "summary": (
                        f"Host cron job '{job['name']}' has failed "
                        f"repeatedly since {_iso_utc(first_ts)} "
                        f"({display_err[:120]})."
                    ),
                },
            ))
            emitted_failure = True

        # 2. Stale job (no successful run in stale_days, not already failing).
        if not emitted_failure and terminal:
            last_ok = next(
                (r for r in terminal if r["status"] in SUCCESS_STATUSES),
                None,
            )
            stale_cutoff = now - self.stale_days * 86400.0
            if last_ok is not None and last_ok["ts"] is not None \
                    and last_ok["ts"] < stale_cutoff:
                items.append(Item(
                    source=self.name,
                    source_id=f"job:{jid}:stale",
                    timestamp=now,
                    kind="host_job_stale",
                    payload={
                        "job_id": jid,
                        "job_name": job["name"],
                        "schedule": job["schedule"],
                        "enabled": True,
                        "deliver": job["deliver"],
                        "issue": "stale_job",
                        "last_status": terminal[0]["status"],
                        "last_ok_at": _iso_utc(last_ok["ts"]),
                        "summary": (
                            f"Host cron job '{job['name']}' has not "
                            f"succeeded since {_iso_utc(last_ok['ts'])}."
                        ),
                    },
                ))

        # 3. Local-delivery job repeatedly emitting the same finding.
        if (job["deliver"] == "local" or not job["deliver"]) and not job.get(
            "last_run_silent"
        ):
            outputs = self._read_recent_outputs(jid)
            if len(outputs) >= self.min_repeated_findings:
                head = outputs[0]
                if not head["quiet"] and head["hash"]:
                    matching = [head]
                    for older in outputs[1:]:
                        if not older["quiet"] and older["hash"] == head["hash"]:
                            matching.append(older)
                        else:
                            break
                    if len(matching) >= self.min_repeated_findings:
                        earliest_out = matching[-1]
                        items.append(Item(
                            source=self.name,
                            source_id=f"job:{jid}:repeated_finding",
                            timestamp=head["ts"],
                            kind="host_job_pattern",
                            payload={
                                "job_id": jid,
                                "job_name": job["name"],
                                "schedule": job["schedule"],
                                "enabled": True,
                                "deliver": job["deliver"],
                                "issue": "repeated_local_finding",
                                "finding_hash": head["hash"][:16],
                                "first_seen_at": _iso_utc(earliest_out["ts"]),
                                "output_excerpt": earliest_out["excerpt"],
                                "summary": (
                                    f"Local host cron job '{job['name']}' "
                                    "keeps flagging the same finding across "
                                    f"runs since {_iso_utc(earliest_out['ts'])}."
                                ),
                            },
                        ))
        return items

    def _collect_all(self) -> list[Item]:
        jobs = self._load_jobs()
        if not jobs:
            return []
        executions = self._load_executions()
        now = float(self._now_fn())
        out: list[Item] = []
        for job in jobs:
            out.extend(self._evaluate_job(
                job, executions.get(job["id"], []), now))
        return out

    # -- SourceAdapter interface ---------------------------------------------

    def poll(self, since: float) -> list[Item]:
        # Emit active host-job issues whose latest event is after `since`
        # (StateStore dedupes identical ongoing streaks/patterns by
        # content_hash so repeated failures surface once, not N times).
        return [
            item for item in self._collect_all()
            if item.timestamp > since
        ]

    def fetch(self, source_id: str) -> Optional[Item]:
        for item in self._collect_all():
            if item.source_id == source_id:
                return item
        return None

    def coverage(self, live: bool = False) -> Optional[dict]:
        if self.cron_dir is None or not self.cron_dir.is_dir():
            return {
                "sees": "none (host cron directory not found)",
                "cannot_see": "host cron jobs and their execution outputs",
            }
        try:
            count = len(self._load_jobs())
        except SourceUnavailable:
            count = None
        noun = "job" if count == 1 else "jobs"
        seen = (
            f"{count} enabled host cron {noun} (excluding proactivity-*), "
            "execution history, and bounded local-delivery outputs (read-only)"
            if count is not None
            else "enabled host cron jobs (excluding proactivity-*), "
            "execution history, and bounded local-delivery outputs (read-only)"
        )
        return {
            "sees": seen,
            "cannot_see": (
                "disabled jobs, full raw logs past excerpts, or jobs on "
                "other hosts; read-only (never edits, disables, or creates jobs)"
            ),
        }
