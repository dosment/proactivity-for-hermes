"""Triggers: scheduled looks via Hermes cron, look-backs via hooks.

Cron registration is the one place where the documented Hermes surface
leaves the exact plugin mechanism open (see DECISIONS.md). The design
therefore puts registration behind the CronBackend interface:

  DispatchCronBackend   preferred. Uses ctx.dispatch_tool to call the
                        model-facing `cronjob_manage` tool (the name in
                        the current Hermes docs, checked 2026-12-14;
                        older installs may call it `cronjob`, so that
                        name is tried as a fallback). Jobs are
                        reconciled, not just created (issue #8): a job
                        whose schedule, prompt, or deliver target no
                        longer matches the config is updated, stale
                        proactivity-* jobs are removed, and if the job
                        list cannot be read at all, nothing is created,
                        because creating blind is how duplicates happen.
  ManifestCronBackend   fallback. Writes cron-jobs.json into the plugin
                        data directory describing the same jobs, and
                        logs that an operator (or the agent in a normal
                        session) still needs to create them. Nothing is
                        silently half-registered: the status tool
                        reports which backend is active.

Delivery targets: Hermes cron accepts comma-combined deliver targets
(for example "origin,telegram"), so the `both` route maps to
"origin,<channel>" on the job itself. Jobs preload the qualified
proactivity skill (issue #21) and set attach_to_session, so a reply
to a "Decision needed" message lands in a session that has the
context. (An earlier build passed `continuable`, which Hermes flags
as an unknown argument and ignores; issue #8.)

The look-back sweep attaches a lightweight Python `monitor` script
placed in `<HERMES_HOME>/scripts/` (where Hermes's cron script validator
requires relative script paths to live; issue #30). Each tick Hermes
runs the script with no LLM and hashes its stdout: empty output on idle
ticks matches the previous hash and skips the agent run entirely, while
newly due sessions change the output and wake the agent. The sweep
prompt keeps `proactivity_lookback_due` as a backstop (and as the sole
check whenever no scripts directory is available or the host disables
cron scripts).

The look prompts are deliberately thin. All deterministic work happens
inside the plugin tools; the cron session contributes only judgment.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Optional

from .config import Config, cron_expression

SKILL_NAME = "proactivity:proactivity"
LOOKBACK_MONITOR_SCRIPT = "proactivity-lookback-monitor.py"
URGENT_MONITOR_SCRIPT = "proactivity-urgent-monitor.py"

_MONITOR_SCRIPT_TEMPLATE = '''"""Hermes cron monitor for proactivity-for-hermes look-back sweep.

Prints sorted session IDs due for look-back (empty stdout when none).
Hermes hashes exact stdout bytes and skips the LLM session whenever the
output matches the previous tick (issue #30). If an agent run fails
after Hermes has already persisted the hash, a coarse hourly retry
bucket advances the output so overdue sessions still get another try.
"""

import sqlite3
import sys
import time
from pathlib import Path

DB_PATH = Path({db_path!r})
IDLE_DELAY_SECONDS = {idle_delay_seconds!r}
RETRY_BUCKET_SECONDS = 3600.0


def main() -> int:
    if not DB_PATH.is_file():
        return 0
    now = time.time()
    cutoff = now - IDLE_DELAY_SECONDS
    try:
        conn = sqlite3.connect(
            f"file:{{DB_PATH}}?mode=ro", uri=True, timeout=5.0)
        try:
            rows = conn.execute(
                "SELECT session_id, ended_ts FROM lookbacks "
                "WHERE status = 'waiting' AND ended_ts <= ? "
                "ORDER BY session_id",
                (cutoff,),
            ).fetchall()
        finally:
            conn.close()
    except sqlite3.OperationalError:
        return 0
    lines = []
    for session_id, ended_ts in rows:
        overdue = now - (float(ended_ts) + IDLE_DELAY_SECONDS)
        if overdue >= RETRY_BUCKET_SECONDS:
            bucket = int(overdue // RETRY_BUCKET_SECONDS)
            lines.append(f"{{session_id}} retry:{{bucket}}")
        else:
            lines.append(str(session_id))
    if lines:
        sys.stdout.write("\\n".join(lines) + "\\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
'''

_URGENT_MONITOR_TEMPLATE = '''"""Hermes cron monitor for proactivity-for-hermes urgent sweep (issue #35).

Polls cheap local/remote fingerprints without waking an LLM. Prints a
deterministic sorted list of unseen new items (empty stdout when none),
so unchanged ticks cost zero tokens.
"""

import hashlib
import json
import sqlite3
import sys
from pathlib import Path

DB_PATH = Path({db_path!r})
TASKS_PATH = Path({tasks_path!r})


def _load_known(conn):
    wm = {{}}
    seen = {{}}
    urgent_seen = {{}}
    handled = set()
    try:
        for adapter, ts in conn.execute("SELECT adapter, since_ts FROM watermarks"):
            wm[adapter] = float(ts)
        for k, h in conn.execute("SELECT dedupe_key, content_hash FROM seen_items"):
            seen[k] = h
        for k, h in conn.execute("SELECT dedupe_key, content_hash FROM urgent_seen"):
            urgent_seen[k] = h
        for (k,) in conn.execute("SELECT dedupe_key FROM handled_items"):
            handled.add(k)
    except sqlite3.OperationalError:
        pass
    return wm, seen, urgent_seen, handled


def main() -> int:
    if not DB_PATH.is_file():
        return 0
    try:
        conn = sqlite3.connect(
            f"file:{{DB_PATH}}?mode=ro", uri=True, timeout=5.0)
        try:
            wm, seen, urgent_seen, handled = _load_known(conn)
        finally:
            conn.close()
    except sqlite3.OperationalError:
        return 0

    lines = []
    if TASKS_PATH.is_file():
        try:
            data = json.loads(TASKS_PATH.read_text(encoding="utf-8"))
            mtime = TASKS_PATH.stat().st_mtime
            since = wm.get("tasks")
            if since is not None and isinstance(data, dict):
                for task in data.get("tasks", []):
                    if not isinstance(task, dict) or "id" not in task:
                        continue
                    ts = float(task.get("updated_at") or mtime)
                    if ts <= since:
                        continue
                    payload = {{
                        "title": task.get("title", ""),
                        "status": task.get("status", "open"),
                        "due": task.get("due"),
                        "notes": task.get("notes", ""),
                    }}
                    ch = hashlib.sha256(
                        json.dumps(payload, sort_keys=True, default=str).encode()
                    ).hexdigest()
                    key = f"tasks:{{task['id']}}"
                    if key in handled:
                        continue
                    if seen.get(key) == ch or urgent_seen.get(key) == ch:
                        continue
                    lines.append(f"{{key}}:{{ch[:12]}}")
        except Exception:
            pass

    lines.sort()
    if lines:
        sys.stdout.write("\\n".join(lines) + "\\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
'''

URGENT_PROMPT = (
    "Run the proactivity urgent look now, following the "
    "proactivity:proactivity skill: call proactivity_collect_brief "
    "with window \"urgent\". Judge the briefed items against a strict "
    "urgency bar: surface ONLY items that require action or a decision "
    "before the next scheduled look. Leave non-urgent items out (they "
    "stay unseen for the next scheduled look). Call "
    "proactivity_submit_candidates with window \"urgent\", the brief_id, "
    "your urgent candidates as JSON (empty list if nothing is urgent), "
    "and delivery_mode \"final_response\". If the report lists "
    "execute_actions, run each one, call proactivity_resolve_pending "
    "with \"done\" (or \"failed\") for its id, and call "
    "proactivity_finalize_report with report_id. Make your final "
    "response exactly that final_response field, verbatim."
)

LOOK_PROMPT = (
    "Run the proactivity {window} look now, following the "
    "proactivity:proactivity skill: call proactivity_collect_brief "
    "with window \"{window}\", judge the briefed items against the "
    "preferences in the brief, and call proactivity_submit_candidates "
    "with the brief_id from the brief, your candidates as JSON, and "
    "delivery_mode \"final_response\". If the report lists changed "
    "candidates, resubmit each once with its fresh_items as the "
    "evidence, passing the report's follow_up_brief_id as brief_id. "
    "If the report lists execute_actions, run each one with your tools, "
    "call proactivity_resolve_pending with decision \"done\" (or "
    "\"failed\" if it fails) for its id, and then call "
    "proactivity_finalize_report with the report's report_id and use "
    "its final_response. Otherwise use the submit report's "
    "final_response. Make your final response exactly that "
    "final_response field, verbatim, with nothing added: it is either "
    "the gated message for the user or [SILENT], which Hermes treats "
    "as send nothing."
)

LOOKBACK_PROMPT = (
    "Run the proactivity look-back now. First call "
    "proactivity_lookback_due: if it reports zero due sessions, "
    "respond [SILENT] and stop. Otherwise, following the "
    "proactivity:proactivity skill, call proactivity_collect_brief "
    "with window \"lookback\", read each finished conversation with "
    "session_search, review it for carry-forwards (open loops, "
    "promises, things worth watching), and call "
    "proactivity_submit_candidates with window \"lookback\", the "
    "brief_id, your candidates as JSON (cite each candidate's "
    "session_id), and delivery_mode \"final_response\". If the report "
    "lists execute_actions, run each one, mark each \"done\" (or "
    "\"failed\") via proactivity_resolve_pending, and then call "
    "proactivity_finalize_report with the report's report_id and use "
    "its final_response. Otherwise use the submit report's "
    "final_response. Make your final response exactly that "
    "final_response field, verbatim, with nothing added."
)


def resolve_scripts_dir(ctx=None, config: Optional[Config] = None) -> Optional[Path]:
    """Locate the profile's `<HERMES_HOME>/scripts` directory where
    Hermes requires cron monitor scripts to live (issue #30).

    Resolves from ctx.state.data_dir (profile-scoped under
    <HERMES_HOME>/plugin-data/<ns>), HERMES_HOME, or a config.data_dir
    living under plugin-data. Returns None for standalone arbitrary data
    dirs (such as unit tests using a temp directory) so they never touch
    the user's ~/.hermes/scripts/.
    """
    if ctx is not None:
        state = getattr(ctx, "state", None)
        data_dir = getattr(state, "data_dir", None)
        if data_dir:
            p = Path(data_dir).expanduser()
            if p.parent.name == "plugin-data":
                return p.parent.parent / "scripts"
    hermes_home = os.environ.get("HERMES_HOME")
    if hermes_home:
        return Path(hermes_home).expanduser() / "scripts"
    if config is not None and config.data_dir.parent.name == "plugin-data":
        return config.data_dir.parent.parent / "scripts"
    return None


def ensure_lookback_monitor_script(
    config: Config, scripts_dir: Optional[Path],
) -> Optional[str]:
    """Write the look-back monitor script into `<HERMES_HOME>/scripts/`
    and return its relative filename for `cronjob_manage(monitor=...)`.

    Returns None if no scripts directory is available.
    """
    if scripts_dir is None:
        return None
    scripts_dir = Path(scripts_dir)
    scripts_dir.mkdir(parents=True, exist_ok=True)
    target = scripts_dir / LOOKBACK_MONITOR_SCRIPT
    content = _MONITOR_SCRIPT_TEMPLATE.format(
        db_path=str(config.state_db_path.resolve()),
        idle_delay_seconds=float(config.idle_delay_minutes * 60),
    )
    if not target.exists() or target.read_text(encoding="utf-8") != content:
        target.write_text(content, encoding="utf-8")
    return LOOKBACK_MONITOR_SCRIPT


def ensure_urgent_monitor_script(
    config: Config, scripts_dir: Optional[Path],
) -> Optional[str]:
    """Write the urgent-lane monitor script into `<HERMES_HOME>/scripts/`
    when `config.urgent["enabled"]` is True (issue #35)."""
    if scripts_dir is None or not config.urgent.get("enabled"):
        return None
    scripts_dir = Path(scripts_dir)
    scripts_dir.mkdir(parents=True, exist_ok=True)
    target = scripts_dir / URGENT_MONITOR_SCRIPT
    content = _URGENT_MONITOR_TEMPLATE.format(
        db_path=str(config.state_db_path.resolve()),
        tasks_path=str(config.tasks_path.resolve()),
    )
    if not target.exists() or target.read_text(encoding="utf-8") != content:
        target.write_text(content, encoding="utf-8")
    return URGENT_MONITOR_SCRIPT


def desired_jobs(config: Config,
                 monitor_script: Optional[str] = None,
                 urgent_monitor_script: Optional[str] = None) -> list[dict]:
    """The cron jobs this plugin wants to exist, as plain dicts."""
    # Hermes delivers a cron job's final response to its deliver
    # target, and targets combine with commas (issue #8): the channel
    # route names the channel, both is origin plus the channel, and
    # chat leaves the job default (Hermes' home-channel fallback when
    # no origin conversation exists).
    deliver = None
    if config.delivery_route == "channel" and config.delivery_channel:
        deliver = config.delivery_channel
    elif config.delivery_route == "both" and config.delivery_channel:
        deliver = f"origin,{config.delivery_channel}"
    jobs = []
    for window, hhmm in config.look_times.items():
        jobs.append({
            "name": f"proactivity-look-{window}",
            "schedule": cron_expression(hhmm),
            "prompt": LOOK_PROMPT.format(window=window),
            "window": window,
            "deliver": deliver,
            "skills": [SKILL_NAME],
            "attach_to_session": True,
            "wrap_response": "off",
        })
    lookback_job = {
        "name": "proactivity-lookback-sweep",
        # Every 15 minutes; when a monitor script is installed in
        # <HERMES_HOME>/scripts/, unchanged ticks skip the agent run
        # at zero LLM cost (issue #30), and the prompt's due check
        # remains as a backstop.
        "schedule": "*/15 * * * *",
        "prompt": LOOKBACK_PROMPT,
        "window": "lookback",
        "deliver": deliver,
        "skills": [SKILL_NAME],
        "attach_to_session": True,
        "wrap_response": "off",
    }
    if monitor_script:
        lookback_job["monitor"] = monitor_script
    jobs.append(lookback_job)
    if config.urgent.get("enabled"):
        interval = max(1, min(59, int(config.urgent.get("interval_minutes", 15))))
        urgent_job = {
            "name": "proactivity-urgent-sweep",
            "schedule": f"*/{interval} * * * *",
            "prompt": URGENT_PROMPT,
            "window": "urgent",
            "deliver": deliver,
            "skills": [SKILL_NAME],
            "attach_to_session": True,
            "wrap_response": "off",
        }
        if urgent_monitor_script:
            urgent_job["monitor"] = urgent_monitor_script
        jobs.append(urgent_job)
    return jobs


class CronBackend:
    def register(self, jobs: list[dict]) -> list[str]:
        """Register jobs; return human-readable status lines."""
        raise NotImplementedError


def _parse_job_list(result) -> Optional[dict]:
    """Parse a cronjob list result into {name: job}. None when the
    result is not structured enough to reconcile against."""
    text = result if isinstance(result, str) else json.dumps(result)
    try:
        data = json.loads(text)
    except (ValueError, TypeError):
        return None
    jobs = None
    if isinstance(data, dict):
        if isinstance(data.get("jobs"), list):
            jobs = data["jobs"]
        elif isinstance(data.get("result"), dict) \
                and isinstance(data["result"].get("jobs"), list):
            jobs = data["result"]["jobs"]
    elif isinstance(data, list):
        jobs = data
    if jobs is None:
        return None
    out = {}
    for job in jobs:
        if isinstance(job, dict) and job.get("name"):
            out[job["name"]] = job
    return out


class DispatchCronBackend(CronBackend):
    # Current Hermes docs name the tool cronjob_manage; older installs
    # exposed it as cronjob. Try the documented name first.
    TOOL_NAMES = ("cronjob_manage", "cronjob")
    # Fields a Hermes version might not accept on create/update; a
    # rejection mentioning arguments drops them and retries once.
    OPTIONAL_FIELDS = ("skills", "attach_to_session", "wrap_response",
                       "monitor")

    def __init__(self, ctx):
        self.ctx = ctx
        self.tool_name = self.TOOL_NAMES[0]

    @staticmethod
    def _raise_for_error_payload(result) -> None:
        """Hermes' registry.dispatch catches handler exceptions and
        returns them as JSON strings ({"error": ...} or
        {"success": false, "error": ...}) instead of raising (issue
        #8). Treat those payloads as the failures they are, so the
        caller's retry and fallback logic actually fires and a failed
        create or update is never reported as success."""
        text = result if isinstance(result, str) else None
        data = result if isinstance(result, dict) else None
        if text is not None:
            try:
                parsed = json.loads(text)
            except (ValueError, TypeError):
                parsed = None
            if isinstance(parsed, dict):
                data = parsed
        if isinstance(data, dict) and (
                data.get("success") is False or bool(data.get("error"))):
            raise RuntimeError(
                f"cron tool reported an error: {data.get('error')}")

    def _dispatch(self, args: dict):
        last_exc = None
        for name in self.TOOL_NAMES:
            try:
                result = self.ctx.dispatch_tool(name, args)
            except Exception as exc:
                last_exc = exc
                continue
            text = result if isinstance(result, str) else json.dumps(result)
            if "unknown tool" in text.lower():
                continue
            self._raise_for_error_payload(result)
            self.tool_name = name
            return result
        if last_exc is not None:
            raise last_exc
        raise RuntimeError("no cron management tool answered")

    def _call(self, args: dict):
        """Dispatch one create/update/remove, retrying once without
        the optional fields if the tool rejects the arguments."""
        try:
            return self._dispatch(args)
        except Exception:
            trimmed = {k: v for k, v in args.items()
                       if k not in self.OPTIONAL_FIELDS}
            if len(trimmed) == len(args):
                raise
            return self._dispatch(trimmed)

    @staticmethod
    def _job_args(action: str, job: dict, existing: Optional[dict]) -> dict:
        args = {
            "action": action,
            "name": job["name"],
            "schedule": job["schedule"],
            "prompt": job["prompt"],
        }
        if job.get("deliver"):
            args["deliver"] = job["deliver"]
        elif action == "update" and existing \
                and existing.get("deliver") not in (None, "", "local", "origin"):
            # Switching back from an explicit channel/both route to the
            # default chat route must clear the stored channel target.
            args["deliver"] = "origin"
        for key in DispatchCronBackend.OPTIONAL_FIELDS:
            if key in job:
                args[key] = job[key]
        if existing:
            for key in ("job_id", "id"):
                if existing.get(key):
                    args[key] = existing[key]
                    break
        return args

    @staticmethod
    def _differs(existing: dict, job: dict) -> bool:
        if str(existing.get("schedule", "")) != job["schedule"]:
            return True
        if "prompt" in existing:
            if str(existing.get("prompt", "")) != job["prompt"]:
                return True
        elif "prompt_preview" in existing:
            # Hermes cronjob_manage(action="list") returns a 100-char
            # prompt_preview rather than the full prompt; comparing
            # against it avoids spurious updates on every restart.
            preview = str(existing.get("prompt_preview") or "")
            expected = (
                job["prompt"][:100] + "..."
                if len(job["prompt"]) > 100 else job["prompt"]
            )
            if preview != expected:
                return True
        current = existing.get("deliver") or None
        wanted = job.get("deliver") or None
        if wanted is None:
            # When created with no explicit deliver target, Hermes
            # defaults to "local" (CLI) or "origin" (gateway).
            if current not in (None, "local", "origin"):
                return True
        elif current != wanted:
            return True
        current_monitor = (
            existing.get("monitor_script")
            or existing.get("monitor")
            or None
        )
        return current_monitor != (job.get("monitor") or None)

    def register(self, jobs: list[dict]) -> list[str]:
        # If the list cannot be read, creating blind would duplicate
        # every job on every restart (issue #8). Raise instead; the
        # caller falls back to the manifest backend.
        listed = self._dispatch({"action": "list"})
        existing = _parse_job_list(listed)
        if existing is None:
            # Unstructured answer: spot names in the raw text. Presence
            # can be confirmed this way, differences cannot.
            text = listed if isinstance(listed, str) else json.dumps(listed)
            existing = {job["name"]: None for job in jobs
                        if job["name"] in text}
        lines: list[str] = []
        failures = 0
        handled = 0
        desired_names = {job["name"] for job in jobs}
        for job in jobs:
            current = existing.get(job["name"], False)
            if current is None:  # spotted in text output only
                lines.append(f"cron job present: {job['name']}")
                handled += 1
                continue
            if current is False:
                try:
                    self._call(self._job_args("create", job, None))
                    lines.append(f"cron job created: {job['name']}")
                except Exception as exc:
                    failures += 1
                    lines.append(
                        f"cron job FAILED: {job['name']}: {exc}")
                handled += 1
                continue
            if self._differs(current, job):
                try:
                    self._call(self._job_args("update", job, current))
                    lines.append(f"cron job updated: {job['name']}")
                except Exception as exc:
                    failures += 1
                    lines.append(
                        f"cron job update FAILED: {job['name']}: {exc}")
            else:
                lines.append(f"cron job present: {job['name']}")
            handled += 1
        for name, current in existing.items():
            if name.startswith("proactivity-") \
                    and name not in desired_names \
                    and isinstance(current, dict):
                try:
                    args = {"action": "remove", "name": name}
                    for key in ("job_id", "id"):
                        if current.get(key):
                            args[key] = current[key]
                            break
                    self._call(args)
                    lines.append(f"cron job removed (stale): {name}")
                except Exception as exc:
                    lines.append(
                        f"cron job remove FAILED: {name}: {exc}")
        if failures and handled == failures:
            raise RuntimeError(
                f"every cron job operation failed ({failures})")
        return lines


class ManifestCronBackend(CronBackend):
    def __init__(self, data_dir: Path):
        self.path = Path(data_dir) / "cron-jobs.json"

    def register(self, jobs: list[dict]) -> list[str]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(jobs, indent=2), encoding="utf-8")
        return [
            "cron registration fell back to a manifest at "
            f"{self.path}; create these jobs with the cronjob_manage tool or "
            "`hermes cron` to activate scheduled looks."
        ]


def register_triggers(ctx, config: Config, state) -> tuple[CronBackend, list]:
    """Try the dispatch backend; fall back to the manifest backend."""
    monitor_script = None
    urgent_monitor_script = None
    scripts_dir = resolve_scripts_dir(ctx, config)
    if scripts_dir is not None:
        try:
            monitor_script = ensure_lookback_monitor_script(
                config, scripts_dir)
        except Exception as exc:
            state.log("warning", "monitor_script_failed", str(exc))
        try:
            urgent_monitor_script = ensure_urgent_monitor_script(
                config, scripts_dir)
        except Exception as exc:
            state.log("warning", "urgent_monitor_script_failed", str(exc))
    jobs = desired_jobs(
        config,
        monitor_script=monitor_script,
        urgent_monitor_script=urgent_monitor_script,
    )
    backend: CronBackend = DispatchCronBackend(ctx)
    try:
        lines = backend.register(jobs)
        return backend, lines
    except Exception as exc:
        state.log("error", "cron_dispatch_failed", str(exc))
        backend = ManifestCronBackend(config.data_dir)
        return backend, backend.register(jobs)
