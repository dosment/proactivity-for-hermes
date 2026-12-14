"""Triggers: scheduled looks via Hermes cron, look-backs via hooks.

Cron registration is the one place where the documented Hermes surface
leaves the exact plugin mechanism open (see DECISIONS.md). The design
therefore puts registration behind the CronBackend interface:

  DispatchCronBackend   preferred. Uses ctx.dispatch_tool to call the
                        model-facing `cronjob_manage` tool (the name in
                        the current Hermes docs, checked 2026-12-14;
                        older installs may call it `cronjob`, so that
                        name is tried as a fallback). Each look becomes
                        a cron job whose prompt tells the fresh session
                        to run the collect, judge, submit flow with this
                        plugin's tools and bundled skill, then return
                        the report's final_response verbatim: a cron run
                        has no conversation for ctx.post_message to post
                        into, so Hermes delivers the job's final
                        response to its deliver target instead.
  ManifestCronBackend   fallback. Writes cron-jobs.json into the plugin
                        data directory describing the same jobs, and
                        logs that an operator (or the agent in a normal
                        session) still needs to create them. Nothing is
                        silently half-registered: the status tool
                        reports which backend is active.

The look prompts are deliberately thin. All deterministic work happens
inside the plugin tools; the cron session contributes only judgment.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

from .config import Config, cron_expression

LOOK_PROMPT = (
    "Run the proactivity {window} look now. Follow the proactivity "
    "skill: call proactivity_collect_brief with window \"{window}\", "
    "judge the briefed items against the preferences in the brief, and "
    "call proactivity_submit_candidates with your candidates as JSON "
    "and delivery_mode \"final_response\". Then make your final "
    "response exactly the report's final_response field, verbatim, "
    "with nothing added: it is either the gated message for the user "
    "or [SILENT], which Hermes treats as send nothing."
)

LOOKBACK_PROMPT = (
    "Run the proactivity look-back now. Follow the proactivity skill: "
    "call proactivity_collect_brief with window \"lookback\", review "
    "the finished conversations in the brief for carry-forwards (open "
    "loops, promises, things worth watching), and call "
    "proactivity_submit_candidates with window \"lookback\", your "
    "candidates as JSON, and delivery_mode \"final_response\". Then "
    "make your final response exactly the report's final_response "
    "field, verbatim, with nothing added."
)


def desired_jobs(config: Config) -> list[dict]:
    """The cron jobs this plugin wants to exist, as plain dicts."""
    # Hermes delivers a cron job's final response to its deliver
    # target. A channel route names that target directly (for example
    # "telegram" or "discord:#channel"); chat and both leave the
    # default (origin chat on messaging, local files on CLI), since
    # one job carries one target.
    deliver = config.delivery_channel \
        if config.delivery_route == "channel" and config.delivery_channel \
        else None
    jobs = []
    for window, hhmm in config.look_times.items():
        jobs.append({
            "name": f"proactivity-look-{window}",
            "schedule": cron_expression(hhmm),
            "prompt": LOOK_PROMPT.format(window=window),
            "window": window,
            "deliver": deliver,
        })
    jobs.append({
        "name": "proactivity-lookback-sweep",
        # Every 15 minutes; the sweep itself is cheap and usually finds
        # nothing due.
        "schedule": "*/15 * * * *",
        "prompt": LOOKBACK_PROMPT,
        "window": "lookback",
        "deliver": deliver,
    })
    return jobs


class CronBackend:
    def register(self, jobs: list[dict]) -> list[str]:
        """Register jobs; return human-readable status lines."""
        raise NotImplementedError


class DispatchCronBackend(CronBackend):
    # Current Hermes docs name the tool cronjob_manage; older installs
    # exposed it as cronjob. Try the documented name first.
    TOOL_NAMES = ("cronjob_manage", "cronjob")

    def __init__(self, ctx):
        self.ctx = ctx
        self.tool_name = self.TOOL_NAMES[0]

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
            self.tool_name = name
            return result
        if last_exc is not None:
            raise last_exc
        raise RuntimeError("no cron management tool answered")

    def register(self, jobs: list[dict]) -> list[str]:
        lines = []
        existing = set()
        try:
            listed = self._dispatch({"action": "list"})
            text = listed if isinstance(listed, str) else json.dumps(listed)
            for job in jobs:
                if job["name"] in text:
                    existing.add(job["name"])
        except Exception:
            existing = set()
        for job in jobs:
            if job["name"] in existing:
                lines.append(f"cron job present: {job['name']}")
                continue
            args = {
                "action": "create",
                "name": job["name"],
                "schedule": job["schedule"],
                "prompt": job["prompt"],
            }
            if job.get("deliver"):
                args["deliver"] = job["deliver"]
            self._dispatch(args)
            lines.append(f"cron job created: {job['name']}")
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
