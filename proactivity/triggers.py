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

The look-back sweep has no cron `monitor` pre-check: Hermes requires
monitor to be a string (a script path or an http(s) URL), and the
dict form an earlier build passed crashed cronjob_manage outright
(issue #3). Instead the sweep prompt checks the
proactivity_lookback_due tool first and goes silent when nothing is
due, so an empty tick is a cheap, harmless no-op.

The look prompts are deliberately thin. All deterministic work happens
inside the plugin tools; the cron session contributes only judgment.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

from .config import Config, cron_expression

SKILL_NAME = "proactivity:proactivity"

LOOK_PROMPT = (
    "Run the proactivity {window} look now, following the "
    "proactivity:proactivity skill: call proactivity_collect_brief "
    "with window \"{window}\", judge the briefed items against the "
    "preferences in the brief, and call proactivity_submit_candidates "
    "with the brief_id from the brief, your candidates as JSON, and "
    "delivery_mode \"final_response\". If the report lists "
    "execute_actions, run each one with your tools and then call "
    "proactivity_resolve_pending with decision \"done\" for its id. "
    "If the report lists changed candidates, resubmit each once with "
    "its fresh_items as the evidence, passing the report's "
    "follow_up_brief_id as brief_id. Then make your final response "
    "exactly the report's final_response field, verbatim, with "
    "nothing added: it is either the gated message for the user or "
    "[SILENT], which Hermes treats as send nothing."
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
    "lists execute_actions, run each one and mark it done via "
    "proactivity_resolve_pending. Then make your final response "
    "exactly the report's final_response field, verbatim, with "
    "nothing added."
)


def desired_jobs(config: Config) -> list[dict]:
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
    jobs.append({
        "name": "proactivity-lookback-sweep",
        # Every 15 minutes; the due-check prompt keeps empty ticks
        # from burning a real look. There is deliberately no cron
        # `monitor` field: Hermes requires a string there (script
        # path or URL), and a structured pre-check is not expressible
        # in that form (issue #3, see DECISIONS.md).
        "schedule": "*/15 * * * *",
        "prompt": LOOKBACK_PROMPT,
        "window": "lookback",
        "deliver": deliver,
        "skills": [SKILL_NAME],
        "attach_to_session": True,
        "wrap_response": "off",
    })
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
    OPTIONAL_FIELDS = ("skills", "attach_to_session", "wrap_response")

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
                data.get("success") is False or "error" in data):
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
        if str(existing.get("prompt", "")) != job["prompt"]:
            return True
        current = existing.get("deliver") or None
        return current != (job.get("deliver") or None)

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
    jobs = desired_jobs(config)
    backend: CronBackend = DispatchCronBackend(ctx)
    try:
        lines = backend.register(jobs)
        return backend, lines
    except Exception as exc:
        state.log("error", "cron_dispatch_failed", str(exc))
        backend = ManifestCronBackend(config.data_dir)
        return backend, backend.register(jobs)
