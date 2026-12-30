"""Regression and feature tests for the Muse-parity wave (issues #82–#87).

Covers:
  - #82: cron dispatch startup-race info logging, persistent session-start
         retry until success, countable error state, and cron_health status.
  - #83: code-side rejection of adapter-health / all-clear filler candidates
         even with fresh irrelevant evidence and neutral topics, without
         blocking genuine health/coverage notes or host_jobs alerts.
  - #84: read-only HostJobsAdapter (healthy silence, single surface for
         repeated failures, repeated local-delivery finding pattern,
         proactivity-* exclusion, coverage reporting, never-list support).
  - #85: live-chat system prompt section registration, cron/off/paused
         suppression, and graceful fallback on older Hermes contexts.
  - #86: SKILL.md judgment rules and bounded nudge cap on undated parked
         decisions while preserving user-set deadlines.
  - #87: Option 1 read-only recent live-chat context in collect_brief from
         Hermes state.db (?mode=ro), cron exclusion, bounds, and fail-open.
"""

import json
import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from proactivity.adapters.base import Item
from proactivity.adapters.host_jobs import HostJobsAdapter
from proactivity.config import Config
from proactivity.gates import Candidate, match_status_filler
from proactivity.live_context import read_recent_live_context
from proactivity.look import (
    PENDING_DEADLINE_GRACE,
    PENDING_REMIND_AFTER,
    PENDING_TTL,
    PENDING_UNDATED_REMIND_COOLDOWN,
)
from proactivity.runtime import PluginRuntime, skill_path
from proactivity.state import StateStore
from proactivity.triggers import (DeferredCronBackend, DispatchCronBackend,
                                  ManifestCronBackend, register_triggers)
from tests.fakes import EngineFixture, FakeAdapter, make_item


class _FakeCtx:
    def __init__(self, data_dir: Path, *, cron_ready: bool = False,
                 cron_error: str | None = None,
                 with_prompt_api: bool = True, in_cron: bool = False):
        self.state = type("S", (), {"data_dir": str(data_dir)})()
        self.cron_ready = cron_ready
        self.cron_error = cron_error
        self.in_cron = in_cron
        self.dispatch_calls = []
        self.tools = {}
        self.hooks = {}
        self.commands = {}
        self.skills = {}
        self.prompt_sections = {}
        self.created_jobs = []
        self._unload = []
        if with_prompt_api:
            self.register_system_prompt_section = self._reg_prompt

    def _reg_prompt(self, section_id, content, *, position="after_memory",
                    max_chars=4000):
        self.prompt_sections[section_id] = {
            "content": content,
            "position": position,
            "max_chars": max_chars,
        }

    def register_tool(self, **spec):
        self.tools[spec["name"]] = spec

    def register_hook(self, name, cb):
        self.hooks[name] = cb

    def register_command(self, name, handler, desc, args_hint=""):
        self.commands[name] = handler

    def register_skill(self, name, path, description=""):
        self.skills[name] = path

    def on_unload(self, cb):
        self._unload.append(cb)

    def current_cron_execution(self):
        return {"job_id": "j1"} if self.in_cron else None

    def dispatch_tool(self, name, args):
        self.dispatch_calls.append((name, dict(args)))
        if not self.cron_ready:
            return json.dumps({"error": f"Unknown tool: {name}"})
        if self.cron_error is not None:
            return json.dumps({"success": False, "error": self.cron_error})
        action = args.get("action")
        if action == "list":
            return json.dumps({"jobs": list(self.created_jobs)})
        if action == "create":
            self.created_jobs.append({
                "id": f"job-{len(self.created_jobs) + 1}",
                "name": args["name"],
                "schedule": args["schedule"],
                "prompt": args["prompt"],
                "deliver": args.get("deliver"),
            })
            return json.dumps({"ok": True})
        return json.dumps({"ok": True})


class Issue82CronRetryTests(unittest.TestCase):
    def test_first_load_deferred_then_successful_retry_logs_no_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            ctx = _FakeCtx(Path(tmp), cron_ready=False)
            rt = PluginRuntime(ctx=ctx, config=Config(data_dir=Path(tmp)))
            try:
                rt.start()
                self.assertIsInstance(rt.cron_backend, DeferredCronBackend)
                self.assertFalse((Path(tmp) / "cron-jobs.json").exists())
                self.assertTrue(rt._cron_needs_retry)
                errors = [r for r in rt.state.run_log()
                          if r["level"] == "error"]
                self.assertEqual(errors, [])
                deferred = [r for r in rt.state.run_log()
                            if r["event"] == "cron_dispatch_deferred"]
                self.assertEqual(len(deferred), 1)
                status = json.loads(rt.tool_status({}))
                self.assertEqual(status["cron_health"]["state"], "deferred")
                self.assertEqual(status["cron_health"]["deferred_attempts"], 1)

                # Built-in tools become available before first session starts.
                ctx.cron_ready = True
                rt.hook_session_start(session_id="sess-1")
                self.assertIsInstance(rt.cron_backend, DispatchCronBackend)
                self.assertFalse(rt._cron_needs_retry)
                self.assertEqual(
                    rt.state.count_run_log("cron_dispatch_failed",
                                           level="error"), 0)
                status = json.loads(rt.tool_status({}))
                self.assertEqual(status["cron_health"]["state"], "ok")
                self.assertEqual(status["cron_health"]["deferred_attempts"], 0)
            finally:
                rt.close()

    def test_session_retry_without_cron_tool_stays_deferred_without_error_or_manifest(self):
        """Issue #97: a retry launched from a session whose dispatch_tool
        returns 'unknown tool' for both cron tool names must defer at info
        level without logging cron_dispatch_failed or writing cron-jobs.json."""
        with tempfile.TemporaryDirectory() as tmp:
            ctx = _FakeCtx(Path(tmp), cron_ready=False)
            rt = PluginRuntime(ctx=ctx, config=Config(data_dir=Path(tmp)))
            try:
                rt.start()
                rt.hook_session_start(session_id="subagent-1")
                rt.hook_session_start(session_id="subagent-2")

                self.assertIsInstance(rt.cron_backend, DeferredCronBackend)
                self.assertTrue(rt._cron_needs_retry)
                self.assertEqual(rt._cron_retry_failures, 0)
                self.assertEqual(rt._cron_deferred_attempts, 3)
                self.assertFalse((Path(tmp) / "cron-jobs.json").exists())
                self.assertEqual(
                    rt.state.count_run_log("cron_dispatch_failed",
                                           level="error"), 0)
                deferred = [r for r in rt.state.run_log()
                            if r["event"] == "cron_dispatch_deferred"]
                self.assertEqual(len(deferred), 3)
                self.assertTrue(all(r["level"] == "info" for r in deferred))
                probed_names = {name for name, _ in ctx.dispatch_calls}
                self.assertEqual(probed_names, {"cronjob_manage", "cronjob"})
                status = json.loads(rt.tool_status({}))
                self.assertEqual(status["cron_health"]["state"], "deferred")
                self.assertEqual(status["cron_health"]["retry_failures"], 0)
                self.assertEqual(status["cron_health"]["deferred_attempts"], 3)
                self.assertEqual(status["cron_health"]["dispatch_failures"], 0)

                # Once a full session exposes the cron tool, registration succeeds.
                ctx.cron_ready = True
                rt.hook_session_start(session_id="interactive-1")
                self.assertIsInstance(rt.cron_backend, DispatchCronBackend)
                self.assertFalse(rt._cron_needs_retry)
                self.assertEqual(rt._cron_deferred_attempts, 0)
                self.assertGreater(len(ctx.created_jobs), 0)
                status = json.loads(rt.tool_status({}))
                self.assertEqual(status["cron_health"]["state"], "ok")
            finally:
                rt.close()

    def test_cron_session_start_skips_registration_retry(self):
        """Issue #97: cron sessions should not retry cron registration."""
        with tempfile.TemporaryDirectory() as tmp:
            ctx = _FakeCtx(Path(tmp), cron_ready=False)
            rt = PluginRuntime(ctx=ctx, config=Config(data_dir=Path(tmp)))
            try:
                rt.start()
                calls_after_start = len(ctx.dispatch_calls)
                rt.hook_session_start(session_id="cron_123", platform="cron")
                rt.hook_session_start(session_id="cron_456")
                ctx.in_cron = True
                rt.hook_session_start(session_id="sess-inside-cron")
                ctx.in_cron = False

                self.assertEqual(len(ctx.dispatch_calls), calls_after_start)
                self.assertTrue(rt._cron_needs_retry)
                self.assertEqual(rt._cron_deferred_attempts, 1)
                self.assertEqual(
                    rt.state.count_run_log("cron_dispatch_failed",
                                           level="error"), 0)
            finally:
                rt.close()

    def test_register_triggers_retry_path_defers_when_both_cron_names_unknown(self):
        """Issue #97: direct regression test for register_triggers(..., initial_load=False)
        when dispatch_tool returns 'unknown tool' for both cronjob_manage and cronjob."""
        with tempfile.TemporaryDirectory() as tmp:
            ctx = _FakeCtx(Path(tmp), cron_ready=False)
            cfg = Config(data_dir=Path(tmp))
            state = StateStore(cfg.state_db_path)
            try:
                backend, lines = register_triggers(
                    ctx, cfg, state, initial_load=False)
                self.assertIsInstance(backend, DeferredCronBackend)
                self.assertFalse((Path(tmp) / "cron-jobs.json").exists())
                self.assertTrue(any("deferred" in line for line in lines))
                self.assertEqual(
                    state.count_run_log("cron_dispatch_failed",
                                        level="error"), 0)
                deferred = [r for r in state.run_log()
                            if r["event"] == "cron_dispatch_deferred"]
                self.assertEqual(len(deferred), 1)
                self.assertEqual(deferred[0]["level"], "info")
                self.assertEqual(
                    [name for name, _ in ctx.dispatch_calls],
                    ["cronjob_manage", "cronjob"],
                )
            finally:
                state.close()

    def test_real_cron_tool_error_on_retry_logs_error_and_recovers(self):
        with tempfile.TemporaryDirectory() as tmp:
            ctx = _FakeCtx(Path(tmp), cron_ready=False)
            rt = PluginRuntime(ctx=ctx, config=Config(data_dir=Path(tmp)))
            try:
                rt.start()
                # Cron tool is present during session start, but fails with a real error.
                ctx.cron_ready = True
                ctx.cron_error = "cron store locked"
                rt.hook_session_start(session_id="sess-1")
                self.assertIsInstance(rt.cron_backend, ManifestCronBackend)
                self.assertTrue((Path(tmp) / "cron-jobs.json").exists())
                self.assertTrue(rt._cron_needs_retry)
                self.assertEqual(rt._cron_retry_failures, 1)
                self.assertEqual(
                    rt.state.count_run_log("cron_dispatch_failed",
                                           level="error"), 1)
                status = json.loads(rt.tool_status({}))
                self.assertEqual(status["cron_health"]["state"], "failing")
                self.assertEqual(status["cron_health"]["dispatch_failures"], 1)

                # Second retry recovers once the present cron tool stops erroring.
                ctx.cron_error = None
                rt.hook_session_start(session_id="sess-2")
                self.assertFalse(rt._cron_needs_retry)
                self.assertEqual(rt._cron_retry_failures, 0)
                self.assertIsInstance(rt.cron_backend, DispatchCronBackend)
                self.assertFalse((Path(tmp) / "cron-jobs.json").exists())
                status = json.loads(rt.tool_status({}))
                self.assertEqual(status["cron_health"]["state"], "ok")
            finally:
                rt.close()

    def test_cron_health_dispatch_failures_uses_recent_window(self):
        with tempfile.TemporaryDirectory() as tmp:
            rt = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                old_ts = time.time() - 48 * 3600.0
                rt.state._conn.execute(
                    "INSERT INTO run_log (ts, level, event, detail) "
                    "VALUES (?, 'error', 'cron_dispatch_failed', 'old error')",
                    (old_ts,),
                )
                rt.state._conn.commit()
                ch = json.loads(rt.tool_status({}))["cron_health"]
                self.assertEqual(ch["dispatch_failures"], 0)
                self.assertEqual(ch["dispatch_failures_window_hours"], 24)
                self.assertEqual(ch["dispatch_failures_total"], 1)

                rt.state.log("error", "cron_dispatch_failed", "recent error")
                ch2 = json.loads(rt.tool_status({}))["cron_health"]
                self.assertEqual(ch2["dispatch_failures"], 1)
                self.assertEqual(ch2["dispatch_failures_total"], 2)
            finally:
                rt.close()


class Issue83StatusFillerGuardTests(unittest.TestCase):
    def setUp(self):
        self.slack = FakeAdapter("slack")
        self.fx = EngineFixture(adapters={"slack": self.slack})
        self.fx.state.set_watermark("slack", 0.0)

    def tearDown(self):
        self.fx.cleanup()

    def test_health_candidate_with_fresh_evidence_and_neutral_topic_rejected(self):
        item = Item(source="slack", source_id="m1", timestamp=100.0,
                    kind="message", payload={"text": "Team standup notes"})
        self.slack.items["m1"] = item
        report = self.fx.engine.run_look(
            "morning",
            judge=lambda brief: [
                Candidate(
                    kind="information",
                    summary="Health check after the 9am run: all three "
                            "adapters are ok, nothing held, no failures.",
                    evidence=[item],
                    topic="morning update",  # neutral topic cannot bypass
                ),
                Candidate(
                    kind="information",
                    summary="Slack, calendar and email are all running fine.",
                    evidence=[item],
                    topic="daily digest",
                ),
            ],
        )
        self.assertEqual(report.delivered, [])
        self.assertEqual(report.rejected_status_filler, 2)
        self.assertEqual(report.rejected, 2)
        self.assertFalse(report.should_deliver)
        self.assertEqual(self.fx.transport.sent, [])
        logs = [r for r in self.fx.state.run_log()
                if r["event"] == "candidate_rejected_status_filler"]
        self.assertEqual(len(logs), 2)
        self.assertIn("rule=", logs[0]["detail"])
        self.assertIn("rule=", logs[1]["detail"])

    def test_status_filler_does_not_block_substantive_sibling(self):
        item = Item(source="slack", source_id="m2", timestamp=100.0,
                    kind="message",
                    payload={"text": "Contract signature due at 3pm"})
        self.slack.items["m2"] = item
        report = self.fx.engine.run_look(
            "morning",
            judge=lambda brief: [
                Candidate(
                    kind="information",
                    summary="All clear across adapters, no failures.",
                    evidence=[item],
                    topic="status",
                ),
                Candidate(
                    kind="information",
                    summary="Slack message from Alex: production API is down.",
                    evidence=[item],
                    topic="incident",
                ),
            ],
        )
        self.assertEqual(report.rejected_status_filler, 1)
        self.assertEqual(len(report.delivered), 1)
        self.assertIn("production API is down", report.delivered[0])

    def test_host_jobs_candidate_not_blocked_by_adapter_status_guard(self):
        hj_item = Item(source="host_jobs", source_id="job:crm:failure",
                       timestamp=100.0, kind="host_job_failure",
                       payload={"job_name": "crm-audit", "status": "failed"})
        cand = Candidate(
            kind="information",
            summary="The CRM audit cron job is failing repeatedly.",
            evidence=[hj_item],
            topic="host jobs",
        )
        self.assertIsNone(match_status_filler(
            cand, known_sources=["slack", "hubspot", "host_jobs"]))

    def test_coverage_only_and_broken_health_notices_still_deliver(self):
        # Coverage-only look delivers only the approved coverage note.
        class _CovAdapter(FakeAdapter):
            def coverage(self, live=False):
                return {"sees": "1 watched channel (#ops)",
                        "cannot_see": "DMs"}

        fx = EngineFixture(adapters={"slack": _CovAdapter("slack")})
        try:
            fx.state.set_watermark("slack", 1e12)
            brief = fx.engine.collect_brief("morning")
            report = fx.engine.submit_candidates(
                "morning", [], brief_id=brief["brief_id"],
                delivery_mode="final_response")
            self.assertTrue(report.should_deliver)
            self.assertEqual(report.coverage_notes, ["slack"])
            self.assertEqual(len(report.outreach_items), 1)
            self.assertEqual(report.outreach_items[0]["type"], "coverage")
            self.assertIn("#ops", report.final_response)
            self.assertNotIn("adapters are ok", report.final_response.lower())
        finally:
            fx.cleanup()


class Issue84HostJobsAdapterTests(unittest.TestCase):
    def _setup_cron_dir(self, tmp: Path, jobs: list[dict],
                        executions: list[tuple] = (),
                        outputs: dict[str, list[tuple[str, str, float]]] = None
                        ) -> Path:
        cron_dir = tmp / "cron"
        cron_dir.mkdir(parents=True, exist_ok=True)
        (cron_dir / "jobs.json").write_text(
            json.dumps({"jobs": jobs}), encoding="utf-8")
        db_path = cron_dir / "executions.db"
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "CREATE TABLE executions ("
            " id TEXT PRIMARY KEY, job_id TEXT, status TEXT,"
            " started_at REAL, finished_at REAL, error TEXT,"
            " delivery_outcome TEXT)"
        )
        for row in executions:
            conn.execute(
                "INSERT INTO executions VALUES (?, ?, ?, ?, ?, ?, ?)", row)
        conn.commit()
        conn.close()
        for jid, files in (outputs or {}).items():
            odir = cron_dir / "output" / jid
            odir.mkdir(parents=True, exist_ok=True)
            for fname, body, mtime in files:
                p = odir / fname
                p.write_text(body, encoding="utf-8")
                os.utime(p, (mtime, mtime))
        return cron_dir

    def test_healthy_fleet_and_proactivity_jobs_produce_no_items(self):
        now = 1_800_000_000.0
        with tempfile.TemporaryDirectory() as tmp:
            cron_dir = self._setup_cron_dir(
                Path(tmp),
                jobs=[
                    {"id": "j-ok", "name": "daily-digest", "enabled": True,
                     "schedule": "0 8 * * *", "deliver": "slack:C1"},
                    {"id": "j-pro", "name": "proactivity-morning",
                     "enabled": True, "schedule": "0 7 * * *",
                     "deliver": "local"},
                    {"id": "j-off", "name": "paused-job", "enabled": False,
                     "schedule": "0 9 * * *", "deliver": "local"},
                ],
                executions=[
                    ("e1", "j-ok", "completed", now - 200, now - 190, "", "ok"),
                    ("e2", "j-pro", "failed", now - 200, now - 190, "boom", ""),
                    ("e3", "j-pro", "failed", now - 100, now - 90, "boom", ""),
                    ("e4", "j-off", "failed", now - 200, now - 190, "boom", ""),
                    ("e5", "j-off", "failed", now - 100, now - 90, "boom", ""),
                ],
            )
            adapter = HostJobsAdapter({"_now_fn": lambda: now},
                                      cron_dir=cron_dir)
            self.assertEqual(adapter.poll(0.0), [])
            cov = adapter.coverage()
            self.assertIn("1 enabled host cron job", cov["sees"])
            self.assertIn("read-only", cov["cannot_see"])

    def test_repeated_failures_surface_once_not_once_per_failure(self):
        now = 1_800_000_000.0
        with tempfile.TemporaryDirectory() as tmp:
            cron_dir = self._setup_cron_dir(
                Path(tmp),
                jobs=[{"id": "j-crm", "name": "crm-audit", "enabled": True,
                       "schedule": "0 * * * *", "deliver": "local"}],
                executions=[
                    ("e1", "j-crm", "failed", now - 7200, now - 7190,
                     "HTTP 503 at 2026-12-16T07:00:00Z", ""),
                    ("e2", "j-crm", "failed", now - 3600, now - 3590,
                     "HTTP 503 at 2026-12-16T08:00:00Z", ""),
                ],
            )
            adapter = HostJobsAdapter({"_now_fn": lambda: now},
                                      cron_dir=cron_dir)
            fx = EngineFixture(adapters={"host_jobs": adapter})
            try:
                fx.state.set_watermark("host_jobs", 0.0)
                r1 = fx.engine.run_look(
                    "morning",
                    judge=lambda b: [
                        Candidate(
                            kind="information",
                            summary=i["payload"]["summary"],
                            evidence=[Item.from_dict(i)],
                            topic="host jobs",
                        ) for i in b["items"]
                    ],
                )
                self.assertEqual(len(r1.delivered), 1)

                # A 3rd failure on the same streak with a fresh timestamp
                # must NOT re-surface as a new item.
                conn = sqlite3.connect(str(cron_dir / "executions.db"))
                conn.execute(
                    "INSERT INTO executions VALUES (?, ?, ?, ?, ?, ?, ?)",
                    ("e3", "j-crm", "failed", now - 100, now - 90,
                     "HTTP 503 at 2026-12-16T09:00:00Z", ""),
                )
                conn.commit()
                conn.close()
                r2 = fx.engine.run_look("afternoon")
                self.assertEqual(r2.items_briefed, 0)
                self.assertEqual(r2.delivered, [])
            finally:
                fx.cleanup()

    def test_local_job_repeated_identical_finding_is_one_pattern_and_read_only(self):
        now = 1_800_000_000.0
        with tempfile.TemporaryDirectory() as tmp:
            cron_dir = self._setup_cron_dir(
                Path(tmp),
                jobs=[{"id": "j-loc", "name": "inventory-audit",
                       "enabled": True, "schedule": "0 6 * * *",
                       "deliver": "local"}],
                executions=[
                    ("e1", "j-loc", "completed", now - 86400, now - 86390,
                     "", "local"),
                    ("e2", "j-loc", "completed", now - 600, now - 590,
                     "", "local"),
                ],
                outputs={
                    "j-loc": [
                        ("2026-12-15_06-00-00.md",
                         "Run 2026-12-15T06:00:00Z (run_id=aaa111): "
                         "3 accounts still missing billing owner.",
                         now - 86390),
                        ("2026-12-16_06-00-00.md",
                         "Run 2026-12-16T06:00:00Z (run_id=bbb222): "
                         "3 accounts still missing billing owner.",
                         now - 590),
                        ("monitor_last_output.txt", "ignored", now - 10),
                    ]
                },
            )
            before_files = sorted(
                (str(p.relative_to(cron_dir)), p.stat().st_mtime_ns)
                for p in cron_dir.rglob("*") if p.is_file()
            )
            adapter = HostJobsAdapter({"_now_fn": lambda: now},
                                      cron_dir=cron_dir)
            items = adapter.poll(0.0)
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0].source_id, "job:j-loc:repeated_finding")
            self.assertEqual(items[0].kind, "host_job_pattern")
            self.assertIn("missing billing owner",
                          items[0].payload["output_excerpt"])
            # fetch() verifies the pattern cleanly.
            fetched = adapter.fetch("job:j-loc:repeated_finding")
            self.assertIsNotNone(fetched)
            self.assertEqual(fetched.content_hash(), items[0].content_hash())
            # Strictly read-only: no files created, modified, or removed.
            after_files = sorted(
                (str(p.relative_to(cron_dir)), p.stat().st_mtime_ns)
                for p in cron_dir.rglob("*") if p.is_file()
            )
            self.assertEqual(before_files, after_files)

    def test_status_coverage_reports_host_jobs_in_and_out_of_scope(self):
        with tempfile.TemporaryDirectory() as tmp:
            # Out of scope (standalone data_dir with no cron dir).
            rt_out = PluginRuntime(ctx=None, config=Config(data_dir=Path(tmp)))
            try:
                cov = json.loads(rt_out.tool_status({}))["coverage"]
                self.assertIn("host_jobs", cov)
                self.assertIn("not in scope", cov["host_jobs"]["sees"])
            finally:
                rt_out.close()

            # In scope via profile <HERMES_HOME>/plugin-data/proactivity.
            home = Path(tmp) / "hermes-home"
            self._setup_cron_dir(home, jobs=[
                {"id": "j1", "name": "nightly-sync", "enabled": True,
                 "schedule": "0 2 * * *", "deliver": "local"}
            ])
            data_dir = home / "plugin-data" / "proactivity"
            rt_in = PluginRuntime(ctx=None, config=Config(data_dir=data_dir))
            try:
                cov = json.loads(rt_in.tool_status({}))["coverage"]
                self.assertIn("1 enabled host cron job",
                              cov["host_jobs"]["sees"])
            finally:
                rt_in.close()

    def _framed_agent_archive(self, name: str, jid: str, run_time: str,
                              prompt: str, response: str) -> str:
        return (
            f"# Cron Job: {name}\n\n"
            f"**Job ID:** {jid}\n"
            f"**Run Time:** {run_time}\n"
            f"**Schedule:** 0 * * * *\n\n"
            f"**Prompt Characters:** {len(prompt)}\n"
            f"## Prompt\n\n"
            f"{prompt}\n\n"
            f"**Response Characters:** {len(response)}\n"
            f"## Response\n\n"
            f"{response}\n"
        )

    def test_silent_and_no_change_archives_emit_no_items(self):
        now = 1_800_000_000.0
        with tempfile.TemporaryDirectory() as tmp:
            cron_dir = self._setup_cron_dir(
                Path(tmp),
                jobs=[
                    {"id": "j-empty", "name": "cleanup-sweep", "enabled": True,
                     "schedule": "0 * * * *", "deliver": "local"},
                    {"id": "j-gate", "name": "gate-check", "enabled": True,
                     "schedule": "0 * * * *", "deliver": "local"},
                    {"id": "j-mon", "name": "page-monitor", "enabled": True,
                     "schedule": "0 * * * *", "deliver": "local"},
                ],
                outputs={
                    "j-empty": [
                        ("2026-12-16_01-00-00.md",
                         "# Cron Job: cleanup-sweep\n\n**Job ID:** j-empty\n"
                         "**Run Time:** 2026-12-16 01:00:00\n"
                         "**Mode:** no_agent (script)\n"
                         "**Status:** silent (empty output)\n",
                         now - 7200),
                        ("2026-12-16_02-00-00.md",
                         "# Cron Job: cleanup-sweep\n\n**Job ID:** j-empty\n"
                         "**Run Time:** 2026-12-16 02:00:00\n"
                         "**Mode:** no_agent (script)\n"
                         "**Status:** silent (empty output)\n",
                         now - 3600),
                    ],
                    "j-gate": [
                        ("2026-12-16_01-00-00.md",
                         "# Cron Job: gate-check\n\n**Job ID:** j-gate\n"
                         "**Run Time:** 2026-12-16 01:00:00\n"
                         "**Mode:** no_agent (script)\n"
                         "**Status:** silent (wakeAgent=false)\n",
                         now - 7200),
                        ("2026-12-16_02-00-00.md",
                         "# Cron Job: gate-check\n\n**Job ID:** j-gate\n"
                         "**Run Time:** 2026-12-16 02:00:00\n"
                         "**Mode:** no_agent (script)\n"
                         "**Status:** silent (wakeAgent=false)\n",
                         now - 3600),
                    ],
                    "j-mon": [
                        ("2026-12-16_01-00-00.md",
                         "# Cron Job: page-monitor\n\n**Job ID:** j-mon\n"
                         "**Run Time:** 2026-12-16 01:00:00\n"
                         "**Mode:** monitor\n"
                         "**Status:** no_change (agent run suppressed)\n",
                         now - 7200),
                        ("2026-12-16_02-00-00.md",
                         "# Cron Job: page-monitor\n\n**Job ID:** j-mon\n"
                         "**Run Time:** 2026-12-16 02:00:00\n"
                         "**Mode:** monitor\n"
                         "**Status:** no_change (agent run suppressed)\n",
                         now - 3600),
                    ],
                },
            )
            adapter = HostJobsAdapter({"_now_fn": lambda: now},
                                      cron_dir=cron_dir)
            self.assertEqual(adapter.poll(0.0), [])

    def test_framed_agent_archive_with_long_prompt_extracts_response(self):
        now = 1_800_000_000.0
        long_prompt = (
            "Instructions mentioning ## Response and Status: silent in prose.\n"
            + ("filler guidance line for testing prompt length.\n" * 260)
        )
        self.assertGreater(len(long_prompt), 10_000)

        with tempfile.TemporaryDirectory() as tmp:
            cron_dir = self._setup_cron_dir(
                Path(tmp),
                jobs=[
                    {"id": "j-sil", "name": "quiet-agent", "enabled": True,
                     "schedule": "0 * * * *", "deliver": "local"},
                    {"id": "j-var", "name": "varying-agent", "enabled": True,
                     "schedule": "0 * * * *", "deliver": "local"},
                    {"id": "j-rep", "name": "repeating-agent", "enabled": True,
                     "schedule": "0 * * * *", "deliver": "local"},
                ],
                outputs={
                    "j-sil": [
                        ("2026-12-16_01-00-00.md",
                         self._framed_agent_archive(
                             "quiet-agent", "j-sil", "2026-12-16 01:00:00",
                             long_prompt, "[SILENT]"),
                         now - 7200),
                        ("2026-12-16_02-00-00.md",
                         self._framed_agent_archive(
                             "quiet-agent", "j-sil", "2026-12-16 02:00:00",
                             long_prompt, "[SILENT] nothing new"),
                         now - 3600),
                    ],
                    "j-var": [
                        ("2026-12-16_01-00-00.md",
                         self._framed_agent_archive(
                             "varying-agent", "j-var", "2026-12-16 01:00:00",
                             long_prompt, "Finding alpha detected."),
                         now - 7200),
                        ("2026-12-16_02-00-00.md",
                         self._framed_agent_archive(
                             "varying-agent", "j-var", "2026-12-16 02:00:00",
                             long_prompt, "Finding beta detected."),
                         now - 3600),
                    ],
                    "j-rep": [
                        ("2026-12-16_01-00-00.md",
                         self._framed_agent_archive(
                             "repeating-agent", "j-rep", "2026-12-16 01:00:00",
                             long_prompt,
                             "2 records still missing owner assignment."),
                         now - 7200),
                        ("2026-12-16_02-00-00.md",
                         self._framed_agent_archive(
                             "repeating-agent", "j-rep", "2026-12-16 02:00:00",
                             long_prompt,
                             "2 records still missing owner assignment."),
                         now - 3600),
                    ],
                },
            )
            adapter = HostJobsAdapter({"_now_fn": lambda: now},
                                      cron_dir=cron_dir)
            items = adapter.poll(0.0)
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0].source_id, "job:j-rep:repeated_finding")
            self.assertEqual(
                items[0].payload["output_excerpt"],
                "2 records still missing owner assignment.",
            )

    def test_silent_archive_breaks_repeated_finding_streak(self):
        now = 1_800_000_000.0
        silent_doc = (
            "# Cron Job: check\n\n**Job ID:** j-brk\n"
            "**Run Time:** 2026-12-16 03:00:00\n"
            "**Mode:** no_agent (script)\n"
            "**Status:** silent (empty output)\n"
        )
        finding_doc = (
            "# Cron Job: check\n\n**Job ID:** j-brk\n"
            "**Run Time:** 2026-12-16 01:00:00\n"
            "**Mode:** no_agent (script)\n\n---\n\n"
            "Disk threshold exceeded on worker-1.\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            # Case 1: two findings followed by a newer silent run.
            cron_dir = self._setup_cron_dir(
                Path(tmp),
                jobs=[{"id": "j-brk", "name": "check", "enabled": True,
                       "schedule": "0 * * * *", "deliver": "local"}],
                outputs={
                    "j-brk": [
                        ("2026-12-16_01-00-00.md", finding_doc, now - 7200),
                        ("2026-12-16_02-00-00.md", finding_doc, now - 3600),
                        ("2026-12-16_03-00-00.md", silent_doc, now - 600),
                    ],
                },
            )
            adapter = HostJobsAdapter({"_now_fn": lambda: now},
                                      cron_dir=cron_dir)
            self.assertEqual(adapter.poll(0.0), [])

        with tempfile.TemporaryDirectory() as tmp:
            # Case 2: finding -> silent -> finding does not form a streak.
            cron_dir = self._setup_cron_dir(
                Path(tmp),
                jobs=[{"id": "j-brk", "name": "check", "enabled": True,
                       "schedule": "0 * * * *", "deliver": "local"}],
                outputs={
                    "j-brk": [
                        ("2026-12-16_01-00-00.md", finding_doc, now - 7200),
                        ("2026-12-16_02-00-00.md", silent_doc, now - 3600),
                        ("2026-12-16_03-00-00.md", finding_doc, now - 600),
                    ],
                },
            )
            adapter = HostJobsAdapter({"_now_fn": lambda: now},
                                      cron_dir=cron_dir)
            self.assertEqual(adapter.poll(0.0), [])

    def test_non_silent_script_archive_body_mentioning_status_silent_still_emits(self):
        now = 1_800_000_000.0
        body = "Parser note: saw Status: silent in payload, 1 job still stuck."
        doc = (
            "# Cron Job: queue-audit\n\n**Job ID:** j-scr\n"
            "**Run Time:** 2026-12-16 01:00:00\n"
            "**Mode:** no_agent (script)\n\n---\n\n"
            f"{body}\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            cron_dir = self._setup_cron_dir(
                Path(tmp),
                jobs=[{"id": "j-scr", "name": "queue-audit", "enabled": True,
                       "schedule": "0 * * * *", "deliver": "local"}],
                outputs={
                    "j-scr": [
                        ("2026-12-16_01-00-00.md", doc, now - 7200),
                        ("2026-12-16_02-00-00.md", doc, now - 3600),
                    ],
                },
            )
            adapter = HostJobsAdapter({"_now_fn": lambda: now},
                                      cron_dir=cron_dir)
            items = adapter.poll(0.0)
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0].source_id, "job:j-scr:repeated_finding")
            self.assertEqual(items[0].payload["output_excerpt"], body)

    def test_last_run_silent_flag_suppresses_repeated_finding(self):
        now = 1_800_000_000.0
        finding = "2 records still missing owner assignment."
        with tempfile.TemporaryDirectory() as tmp:
            cron_dir = self._setup_cron_dir(
                Path(tmp),
                jobs=[{"id": "j-flag", "name": "owner-audit", "enabled": True,
                       "schedule": "0 * * * *", "deliver": "local",
                       "last_run_silent": True}],
                outputs={
                    "j-flag": [
                        ("2026-12-16_01-00-00.md", finding, now - 7200),
                        ("2026-12-16_02-00-00.md", finding, now - 3600),
                    ],
                },
            )
            adapter = HostJobsAdapter({"_now_fn": lambda: now},
                                      cron_dir=cron_dir)
            self.assertEqual(adapter.poll(0.0), [])


class Issue85SystemPromptSectionTests(unittest.TestCase):
    def test_registers_prompt_section_and_skips_cron_off_and_paused(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "proactivity_plugin_entry_test",
            str(Path(__file__).resolve().parent.parent / "__init__.py"),
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        with tempfile.TemporaryDirectory() as tmp:
            ctx = _FakeCtx(Path(tmp), cron_ready=True, with_prompt_api=True)
            mod.register(ctx)
            try:
                self.assertIn("proactivity_live", ctx.prompt_sections)
                fn = ctx.prompt_sections["proactivity_live"]["content"]
                # Live session gets concise actionable guidance.
                text = fn({"platform": "slack", "session_id": "s-live-1"})
                self.assertIn("proactivity_update_preferences", text)
                self.assertIn("proactivity_list_pending", text)
                self.assertIn("proactivity_upsert_task", text)
                self.assertLess(len(text), 1500)
                # Cron sessions receive empty string (skill is preloaded).
                self.assertEqual(
                    fn({"platform": "cron", "session_id": "cron_abc"}), "")
                ctx.in_cron = True
                self.assertEqual(
                    fn({"platform": "desktop", "session_id": "s-1"}), "")
                ctx.in_cron = False
                # Level off suppresses the section.
                ctx.tools["proactivity_update_preferences"]["handler"](
                    {"action": "set_level", "value": "off"})
                self.assertEqual(
                    fn({"platform": "slack", "session_id": "s-live-2"}), "")
            finally:
                for cb in ctx._unload:
                    cb()

    def test_graceful_fallback_without_prompt_section_api(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "proactivity_plugin_entry_test2",
            str(Path(__file__).resolve().parent.parent / "__init__.py"),
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        with tempfile.TemporaryDirectory() as tmp:
            ctx = _FakeCtx(Path(tmp), cron_ready=True, with_prompt_api=False)
            mod.register(ctx)
            try:
                self.assertIn("proactivity_status", ctx.tools)
                self.assertEqual(ctx.prompt_sections, {})
            finally:
                for cb in ctx._unload:
                    cb()


class Issue86JudgmentAndUndatedNudgeCapTests(unittest.TestCase):
    def test_skill_includes_pre_submit_research_and_epistemic_humility(self):
        text = skill_path().read_text(encoding="utf-8")
        self.assertIn("Pre-submit research", text)
        self.assertIn("Epistemic humility", text)
        self.assertIn("One thing most worth attention, or nothing", text)

    def test_undated_unanswered_offer_caps_out_after_two_nudges(self):
        fx = EngineFixture()
        try:
            pid = fx.state.add_pending(
                category="send_message",
                summary="Send follow-up note to vendor?",
                action={"category": "send_message",
                        "description": "Send follow-up"},
                evidence=[],
            )
            now = time.time()
            # Nudge 1: 2 days old, 0 prior nudges -> reminds.
            fx.state._conn.execute(
                "UPDATE pending_actions SET created_ts = ?, surfaced_ts = ?"
                " WHERE id = ?",
                (now - PENDING_REMIND_AFTER - 3600,
                 now - PENDING_REMIND_AFTER - 3600, pid),
            )
            fx.state._conn.commit()
            r1 = fx.engine.run_look("morning")
            self.assertEqual(r1.reminded, [pid])
            self.assertEqual(fx.state.get_pending(pid)["remind_count"], 1)

            # Nudge 2: 8 days after nudge 1 -> reminds a second time.
            fx.state._conn.execute(
                "UPDATE pending_actions SET last_reminded_ts = ? WHERE id = ?",
                (now - PENDING_UNDATED_REMIND_COOLDOWN - 3600, pid),
            )
            fx.state._conn.commit()
            r2 = fx.engine.run_look("afternoon")
            self.assertEqual(r2.reminded, [pid])
            self.assertEqual(fx.state.get_pending(pid)["remind_count"], 2)

            # Nudge 3: another 8 days later -> capped out, rests quietly!
            fx.state._conn.execute(
                "UPDATE pending_actions SET last_reminded_ts = ? WHERE id = ?",
                (now - PENDING_UNDATED_REMIND_COOLDOWN - 3600, pid),
            )
            fx.state._conn.commit()
            r3 = fx.engine.run_look("evening")
            self.assertEqual(r3.reminded, [])
            self.assertEqual(r3.expired, [])
            self.assertEqual(fx.state.get_pending(pid)["remind_count"], 2)

            # Past TTL + grace -> expires cleanly.
            fx.state._conn.execute(
                "UPDATE pending_actions SET created_ts = ?, surfaced_ts = ?,"
                " last_reminded_ts = ? WHERE id = ?",
                (now - PENDING_TTL - 3600, now - PENDING_TTL - 3600,
                 now - PENDING_DEADLINE_GRACE - 3600, pid),
            )
            fx.state._conn.commit()
            r4 = fx.engine.run_look("morning")
            self.assertEqual(r4.expired, [pid])
        finally:
            fx.cleanup()

    def test_undated_zero_max_nudges_expires_silently_at_ttl(self):
        fx = EngineFixture()
        try:
            fx.engine.undated_max_nudges = 0
            pid = fx.state.add_pending(
                category="send_message",
                summary="Check in with vendor?",
                action={"category": "send_message",
                        "description": "Check in"},
                evidence=[],
            )
            now = time.time()
            fx.state._conn.execute(
                "UPDATE pending_actions SET created_ts = ?, surfaced_ts = ?"
                " WHERE id = ?",
                (now - PENDING_REMIND_AFTER - 3600,
                 now - PENDING_REMIND_AFTER - 3600, pid),
            )
            fx.state._conn.commit()
            r1 = fx.engine.run_look("morning")
            self.assertEqual(r1.reminded, [])
            self.assertEqual(r1.expired, [])

            fx.state._conn.execute(
                "UPDATE pending_actions SET created_ts = ?, surfaced_ts = ?"
                " WHERE id = ?",
                (now - PENDING_TTL - 3600,
                 now - PENDING_TTL - 3600, pid),
            )
            fx.state._conn.commit()
            r2 = fx.engine.run_look("afternoon")
            self.assertEqual(r2.expired, [pid])
            self.assertFalse(r2.should_deliver)
        finally:
            fx.cleanup()

    def test_cron_prompts_include_early_exit_and_slack_buttons(self):
        from proactivity.triggers import LOOK_PROMPT, URGENT_PROMPT
        for prompt in (LOOK_PROMPT, URGENT_PROMPT):
            self.assertIn("paused: true", prompt)
            self.assertIn("quiet_hours: true", prompt)
            self.assertIn("slack_buttons_ready", prompt)
            self.assertIn("proactivity_deliver_slack_buttons", prompt)


class Issue87RecentLiveContextTests(unittest.TestCase):
    def _make_hermes_state_db(self, path: Path, now: float) -> Path:
        conn = sqlite3.connect(str(path))
        conn.execute(
            "CREATE TABLE sessions ("
            " id TEXT PRIMARY KEY, source TEXT, title TEXT,"
            " started_at REAL, ended_at REAL, last_activity_at REAL,"
            " hidden INTEGER DEFAULT 0)"
        )
        conn.execute(
            "CREATE TABLE messages ("
            " id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT,"
            " role TEXT, content TEXT, timestamp REAL,"
            " compacted INTEGER DEFAULT 0, active INTEGER DEFAULT 1)"
        )
        # Recent live Slack chat (10 min ago).
        conn.execute(
            "INSERT INTO sessions VALUES (?, ?, ?, ?, ?, ?, 0)",
            ("s-live", "slack", "Vendor renewal", now - 900, None, now - 600),
        )
        conn.execute(
            "INSERT INTO messages (session_id, role, content, timestamp)"
            " VALUES (?, ?, ?, ?)",
            ("s-live", "user",
             "Already replied to Alex about the Q3 renewal email.", now - 650),
        )
        conn.execute(
            "INSERT INTO messages (session_id, role, content, timestamp)"
            " VALUES (?, ?, ?, ?)",
            ("s-live", "assistant",
             "Got it, marking that off your plate.", now - 600),
        )
        # Recent cron session (must be excluded).
        conn.execute(
            "INSERT INTO sessions VALUES (?, ?, ?, ?, ?, ?, 0)",
            ("cron_123", "cron", "Morning look", now - 300, now - 250,
             now - 250),
        )
        conn.execute(
            "INSERT INTO messages (session_id, role, content, timestamp)"
            " VALUES (?, ?, ?, ?)",
            ("cron_123", "assistant", "[SILENT]", now - 250),
        )
        # Old live session (6 hours ago, outside 3h window).
        conn.execute(
            "INSERT INTO sessions VALUES (?, ?, ?, ?, ?, ?, 0)",
            ("s-old", "cli", "Old chat", now - 22000, now - 21600,
             now - 21600),
        )
        conn.execute(
            "INSERT INTO messages (session_id, role, content, timestamp)"
            " VALUES (?, ?, ?, ?)",
            ("s-old", "user", "Ancient turn", now - 21600),
        )
        conn.commit()
        conn.close()
        return path

    def test_collect_brief_includes_bounded_recent_live_chat_and_excludes_cron(self):
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            db = self._make_hermes_state_db(Path(tmp) / "state.db", now)
            entries = read_recent_live_context(db, window_hours=3.0, now=now)
            self.assertEqual(len(entries), 1)
            self.assertEqual(entries[0]["session_id"], "s-live")
            self.assertEqual(entries[0]["source"], "slack")
            self.assertIn("Q3 renewal email", entries[0]["turns"][0]["text"])

            fx = EngineFixture()
            try:
                fx.engine.hermes_state_db = db
                fx.engine.recent_chat_hours = 3.0
                brief = fx.engine.collect_brief("morning")
                self.assertIn("recent_live_context", brief)
                self.assertEqual(len(brief["recent_live_context"]), 1)
                self.assertIn("context only",
                              brief["recent_live_context_note"])
                # Look-back briefs do not attach recent_live_context.
                lb_brief = fx.engine.collect_brief("lookback")
                self.assertNotIn("recent_live_context", lb_brief)
            finally:
                fx.cleanup()

    def test_missing_state_db_fails_open(self):
        self.assertEqual(
            read_recent_live_context(Path("/nonexistent/state.db")), [])


if __name__ == "__main__":
    unittest.main()
