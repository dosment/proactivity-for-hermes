# Decisions and deviations

Recorded during the build, per the design's instruction: where a
design detail could not be confirmed against the documented Hermes
API, the closest faithful alternative was implemented and written
down here.

## 1. Cron registration mechanism

The design names this as a build-time open question. Checked against
the Hermes docs on 2026-12-14 and **confirmed in a live pass against
Hermes `v1.0.4` (`3158e0779a`)**: built-in `cronjob_manage` is already
registered before `PluginManager.discover_and_load()` runs, so
`ctx.dispatch_tool("cronjob_manage", ...)` succeeds directly from
`register(ctx)` at load time with no parent session and writes all four
jobs into `<HERMES_HOME>/cron/jobs.json`.

Implementation: registration sits behind a `CronBackend` interface in
`proactivity/triggers.py`. `DispatchCronBackend` (preferred) calls
`ctx.dispatch_tool("cronjob_manage", ...)` (falling back to the older
`cronjob` name) to list existing jobs and reconcile them: create the
missing ones (the three looks plus a 15 minute look-back sweep),
update ones whose schedule, prompt, deliver target, or monitor script
drifted from config, and remove stale proactivity jobs. If the list
cannot be read, it creates nothing, because creating blind is how
duplicate jobs happen (issue #8).
If dispatch raises, `ManifestCronBackend` writes the same job
definitions to `cron-jobs.json` in the data directory and the status
tool reports the fallback, so scheduled looks are never silently
half-registered. The cron job prompts are thin by design: they tell
the fresh session to run the collect, judge, submit flow with the
plugin's tools and bundled skill, which is where Hermes cron semantics
(fresh session per job) fit the design's look runner.

## 2. Delivery from a scheduled look

Checked against the Hermes docs on 2026-12-14, and the original
assumption here was wrong in a way that lost messages silently:
`ctx.post_message(text)` takes no channel argument, posts only into
the conversation bound to the calling code, and never raises. A cron
run has no such conversation, so the post is refused with
`ok=False` / `no_conversation` on the returned handle. The first
build ignored the handle, so a scheduled look would have recorded
its message as delivered while nothing reached the user.

Fix: scheduled looks submit with `delivery_mode="final_response"`.
The gated items come back in the report (`should_deliver`, `outreach_items`,
and clean prose fallback `final_response`), and Hermes delivers the cron
job's final response to its deliver target (`[SILENT]` sends nothing).
Initially the cron prompt required pasting `final_response` verbatim; see
section 16 for the deliberate shift to natural agent composition over the
gated `outreach_items`. A channel route sets that target at job creation.
`ctx.post_message` remains the transport for looks run inside a live
conversation, and the transport now raises on a refused handle
instead of pretending success.

Correction (2026-12-14 review, issue #8): the claim that one cron job
carries one deliver target was wrong. Hermes accepts comma-combined
targets (for example `origin,all`), so the `both` route now sets the
job's deliver target to `origin,<channel>` and fans out properly.
Live-chat delivery is the constrained path instead: post_message
cannot target a channel at all, so in a live conversation a channel
or both route coerces to chat with a run-log note, rather than
delivering to chat and then reporting failure.

## 3. Look runner shape

The design describes the look runner as a fresh agent session holding
a structured brief. On a live install that session is the Hermes cron
session, and the brief/submit split is exposed as two tools
(`proactivity_collect_brief`, `proactivity_submit_candidates`) so the
model's judgment happens inside that session while all deterministic
steps stay in code. The same pipeline is also available as a single
code-driven call (`LookEngine.run_look` with an injectable judge),
which is what the tests exercise and what non-agent schedulers can
use.

## 4. Skill registration signature

`ctx.register_skill("proactivity", str(skill_path()), description=...)`
is called with the path to the bundled `skills/proactivity/SKILL.md`.
Confirmed in the live pass against Hermes `v1.0.4`: Hermes exposes the
skill as `proactivity:proactivity` in `skills_list()` with the declared
description, and `skill_view("proactivity:proactivity")` returns the
full playbook. A `TypeError` fallback without `description` is kept for
older Hermes builds.

## 5. Plugin data directory

Correction (2026-12-14 review, issue #24): Hermes does expose a
per-plugin data directory. `PluginContext` carries
`ctx.state.data_dir`, profile-scoped under
`<HERMES_HOME>/plugin-data/<namespace>` (singular `plugin-data`; the
original build also had the plural wrong). Resolution order is now:
`$PROACTIVITY_DATA_DIR`, then `ctx.state.data_dir`, then
`$HERMES_HOME/plugin-data/proactivity`, then
`~/.hermes/plugin-data/proactivity`. Noted in
`proactivity/config.py`.

## 6. Minimum Hermes version

Not pinned in `plugin.yaml`: the plugin uses only the documented
surface (plugin.yaml plus register(ctx), register_tool, register_hook
with on_session_start and on_session_end, register_command,
register_skill, post_message, dispatch_tool). Any Hermes version
exposing that surface should work; the registration smoke test in
`tests/test_registration.py` encodes the exact expectations.

## 7. CalDAV without a client library

Standard library only, per the build rules. The adapter issues one
REPORT calendar-query and parses VEVENTs with a small built-in
parser. Recurrence expansion, discovery, and sync-token flows are out
of scope for the reference backend and are documented as such in the
README; the adapter interface leaves room for a fuller backend.

## 8. Session-end hook cadence

Checked 2026-12-14: `on_session_end` is turn-scoped in Hermes, it
fires when a `run_conversation` call ends, not once per session
identity (`on_session_finalize` is the lifetime boundary). That
actually suits the quiet look-back: each turn refreshes the
session's idle timestamp, and the sweep only reviews it after the
configured idle delay with no new turns. Two guards came with this:
a session that already had its look-back requeues when new turns
arrive, and cron sessions are not queued for look-back at all.

## 9. Review fixes, 2026-12-14 (issues #1 to #25)

An external review against Hermes main produced 25 issues; all were
fixed on the `fix/review-issues` branch. The calls worth recording:

- **Look-back evidence.** Conversations are not adapter items, so
  look-back candidates cite their `session_id` and pass the
  verification gate flagged unverified, instead of the previous
  behavior where an empty evidence list silently counted as verified
  for every candidate (issue #5). The README and skill say plainly
  that look-back notes are not source-verified.
- **Deferred persistence.** Pending actions and permitted-action
  hand-backs are written only after delivery is assured, and a failed
  delivery consumes nothing at all (issue #18). One exception: in the
  code-driven path an injected executor still runs before delivery
  (in the look's finish step, once the gate has rendered its
  verdict), because its output may be the content; installs wiring
  their own executor own that ordering. It never runs in a dry run
  (issue #11, round 2).
- **Cron monitor field.** The look-back sweep job originally
  carried a `monitor` pre-check naming the
  `proactivity_lookback_due` tool (issue #3), in the dict form
  `{"tool": ..., "condition": ...}`. The re-review (round 2 below)
  verified against Hermes source that this was wrong in a way that
  broke registration; see entry 10 for the correction. The sweep now
  relies on its prompt's due check alone.
- **Floating iCalendar times.** TZID times now parse in their zone;
  floating times and plain dates parse as UTC so results never
  depend on the host's local zone (issue #14). A fuller CalDAV
  backend could do better; the reference parser stays deterministic.
- **Category backstop.** Beyond the fixed vocabulary (issue #13), a
  permitted benign category whose description uses consequential
  verbs (send, delete, purchase, pay, and similar) parks anyway. The
  verb list deliberately excludes nouns, so "draft an email" still
  executes as a draft.
- **Host isolation.** Live-chat delivery uses `ctx.post_message`, so
  Hermes reports the plugin as in-process only; it cannot run under
  `plugins.isolation: host` (issue #24). Scheduled looks do not use
  post_message, but the plugin as a whole stays in-process until
  Hermes offers another live-chat channel.

## 10. Re-review fixes, 2026-12-14 round 2 (issues #1, #3, #4, #6, #8, #10, #11, #13, #14, #15)

The reviewers re-checked the fix branch and found leftovers; all are
fixed on the same branch, each with a regression test.

- **Cron monitor: removed, not converted (issue #3).** Verified
  against Hermes source, `monitor` must be a string: a script path
  or an http(s) URL. The dict form crashed `cronjob_manage` with
  AttributeError, and because dispatch error payloads were not being
  parsed (issue #8), the sweep job silently failed to be created.
  The two candidate fixes were a plugin-written check script in the
  data dir, or no monitor at all. Removal won: the script's contract
  (how Hermes runs it, what its exit code or output must look like)
  is not documented well enough to trust, and a misread contract
  could do worse than a wasted tick, while the sweep prompt already
  calls `proactivity_lookback_due` first and answers [SILENT] when
  nothing is due. Worst case is a harmless empty tick, which is the
  outcome the design requires.
- **Dispatch errors are failures (issue #8).** Hermes'
  registry.dispatch catches handler exceptions and returns JSON
  error strings (`{"error": ...}`, `{"success": false, ...}`)
  instead of raising. `_dispatch` now parses those payloads and
  raises, so the trimmed-retry and manifest fallback fire, and a
  failed create or update is never logged as success. The same round
  replaced the unknown `continuable` job argument with the real
  `attach_to_session`.
- **Resubmission briefs (issue #6).** A submit that reports changed
  candidates now also persists a one-shot follow-up brief holding
  their fresh items (`follow_up_brief_id` in the report); the
  session resubmits once against it. The consumed original brief
  still errors, as it should. The never-list is also re-checked at
  delivery time, over summary, detail, and action text, so rebuilt
  candidates and candidates held across a preferences change cannot
  slip a blocked topic through; and a rebuild must carry evidence,
  like any other candidate.
- **Dry run means no side effects (issue #11).**
  `PermissionsGate.apply(persist=False)` no longer runs the executor
  on the execute branch; it only renders verdicts, as its docstring
  always said. The look's finish step runs an injected executor
  itself, and only when the run is not a dry run.
- **Final-response wording (issue #4).** In final_response mode the
  delivered text is sent after the session has run its permitted
  actions and resolved them done, so those lines now read as
  completed ("Done: ... (run by the session under your standing
  permit)") instead of describing a run still to come. The router
  mode text, delivered before the session acts, keeps its
  forward-looking wording.
- **Adapter details.** CalDAV: quoted TZID parameter values are
  unquoted (issue #14); changed_ts prefers LAST-MODIFIED and uses
  DTSTAMP only as a fallback, so servers that regenerate DTSTAMP do
  not flap every event; poll() invalidates the fetch cache. IMAP:
  the header fetch spec requests UID explicitly, and fetch() of a
  `uid:` id refuses when the mailbox's UIDVALIDITY no longer matches
  the one minted into the id (issue #15). Preferences: permit
  add/remove normalize category names (issue #13), and never-list
  matching uses edge-aware lookarounds so entries like `C++` and
  `#crypto` can match at all (issue #10). The tool-error wrapper in
  `__init__.py` guards its own failure logging (issue #1).

## 11. Round 3 review fixes, 2026-12-14 (issues #27 to #31)

A follow-up review of `main` after PR #26 identified five remaining
edges; all five are addressed here:

- **Truthful scheduled-look completion (#27).** `proactivity_submit_candidates`
  no longer writes `"Done: ..."` into `final_response` before permitted
  actions have executed. Instead it persists the report structure and
  words unresolved permitted actions neutrally (`Approved, not yet run`).
  After executing `execute_actions` and resolving each via
  `proactivity_resolve_pending` (`done` or `failed`), the session calls
  `proactivity_finalize_report(report_id)` to render the truthful
  `final_response` from actual database statuses.
- **Unverified label on look-back delivery (#28).** `ActionVerdict` now
  preserves `VerifiedCandidate.verified`, and `_finish` /
  `finalize_report` prefix unverified look-back items with
  `From our conversation (unverified):` so delivered text matches
  `LOOKBACK_NOTE` and never looks like a source-verified fact.
- **Expired held candidates resurface cleanly (#29).** Held evidence
  items are marked seen while held (preventing duplicate re-briefing
  during retry looks); if a held row expires after `held_max_attempts`,
  `_apply_held_plan` unmarks its evidence (when not shared with another
  active hold) and rewinds the source watermark just behind the item's
  timestamp so the item resurfaces once the source recovers while
  already-processed sibling items remain deduped.
- **Look-back cron monitor script (#30).** Verified directly against
  Hermes `cron/monitor.py` and `cron/job_args.py`: `monitor` accepts a
  relative script filename inside `<HERMES_HOME>/scripts/`, hashes exact
  stdout bytes, and skips the LLM session on unchanged output. At
  trigger registration, the plugin writes `proactivity-lookback-monitor.py`
  into `<HERMES_HOME>/scripts/` (when a Hermes scripts directory is
  resolved) and attaches `monitor: "proactivity-lookback-monitor.py"`
  to `proactivity-lookback-sweep` (kept in `OPTIONAL_FIELDS` for clean
  fallback on hosts where cron scripts are disabled). The script prints
  sorted due session IDs read-only from `state.db`, with a coarse
  hourly retry bucket for overdue sessions so a failed agent run does
  not stay suppressed forever after Hermes persists the hash. The
  prompt keeps `proactivity_lookback_due` as a backstop.
- **Atomic pending status transitions (#31).** `StateStore.transition_pending_status`
  performs a conditional SQLite `UPDATE ... WHERE id = ? AND status = ?`
  and checks `rowcount == 1`, closing both multi-thread and
  cross-process (gateway + CLI) approval races.

## 12. Live pass on scratch Hermes install, 2026-12-14 (`v1.0.4` / `3158e0779a`)

Loaded the plugin through Hermes's real `PluginManager.discover_and_load()`
against an isolated scratch `HERMES_HOME` and exercised all seven stages
end to end (plugin load & `cronjob_manage` dispatch from `register()`,
`skills_list`/`skill_view("proactivity:proactivity")`, `/proactivity`
command with `args_hint`, full scheduled look + `proactivity_finalize_report`
+ atomic pending resolution, `on_session_start`/`on_session_end` hooks +
`cron.monitor.check_monitor` suppression/wakeup + unverified look-back
delivery, restart cron reconciliation, and `PluginManager.unload()`).

The live pass caught and fixed two real host-only bugs that mocks did
not reveal:

- **Spurious cron updates on every restart (`proactivity/triggers.py`).**
  Live `cronjob_manage(action="list")` returns a 100-char
  `prompt_preview` instead of the full `prompt`, and defaults `deliver`
  to `"local"` (or `"origin"`) when created without one.
  `DispatchCronBackend._differs` now compares `prompt_preview` when
  `prompt` is absent and treats `"local"` / `"origin"` / `None` as
  equivalent for the default `chat` route (while clearing explicit
  channel targets with `deliver="origin"` when switching back to `chat`).
  Restart reconciliation now reports all four jobs `present` with zero
  spurious updates.
- **Lazy baseline swallowing tasks added before the first look (`proactivity/runtime.py`).**
  `PluginRuntime.start()` previously left source watermarks unset until
  the first `_poll_new()`, which swallowed items added after install
  (such as tasks created via `proactivity_upsert_task` before the first
  scheduled look). `start()` now baselines every adapter with no
  watermark at `time.time()` on first start, matching the README.

## 13. Muse-parity v2 roadmap (issues #34 to #41)

Implemented all three roadmap waves on top of the verified v1 skeleton:

- **Look-ahead (#34).** Added optional `SourceAdapter.upcoming(window_start, window_end)`,
  implemented for `TasksAdapter`, `CalendarAdapter` (including bounded
  stdlib `RRULE`/`EXDATE` expansion and `RECURRENCE-ID` overrides, with
  matching `fetch()` verification), and `McpAdapter`/`ToolAdapter`.
  Date-only (`YYYY-MM-DD`, `VALUE=DATE`) and floating times use the
  configured `timezone` (falling back to the host's local timezone),
  with date-only items spanning the full local day so items due today
  match morning looks. Upcoming reminders dedupe separately in
  `upcoming_seen` by `(dedupe_key, occurrence_start)`.
- **Urgent lane (#35).** Added opt-in `proactivity-urgent-sweep` gated
  by `proactivity-urgent-monitor.py` in `<HERMES_HOME>/scripts/`.
  The monitor fingerprints `tasks.json`, IMAP (`STATUS UIDVALIDITY
  UIDNEXT`), and CalDAV (`PROPFIND getctag/getetag`) without storing
  secrets in the script (operators pass `password_env` names through
  Hermes's `terminal.env_passthrough` for remote monitoring; MCP/tool
  adapters are polled by scheduled looks). Urgent looks mark only
  delivered/decision/executed evidence in `seen_items`, leave
  non-urgent items unseen and watermarks untouched, and track checked
  items in `urgent_seen` so idle ticks stay silent.
- **Volume dial & quiet hours (#36).** Added structured `level`
  (`off|low|normal|high`) and `quiet_hours` (`HH:MM-HH:MM`) to
  `PROACTIVITY.md`, enforced in `LookEngine` (`low` drops non-deadline
  pure info, ranks decisions ahead of deadlines ahead of other items,
  caps at 2, and leaves capped candidates' evidence unseen so they
  resurface on the next look; quiet hours defer cleanly without
  consuming items or moving watermarks).
- **Goals (#37).** Added `## Goals` / `## Archived goals` in
  `PROACTIVITY.md`, auto-archiving past target dates on load, and added
  `add_goal` to `CONSEQUENTIAL_CATEGORIES` so look-back goal proposals
  always park for approval.
- **One-tap & structured approvals (#38).** Decision lines now include
  `#<id>` handles (with rollback of newly created rows if delivery
  fails), `/proactivity approve <id>` and `/proactivity decide` queue
  an execution turn via `ctx.inject_message` (requires
  `plugins.entries.proactivity.allow_gateway_injection: true` on
  gateway chats) and fall back to plain-text guidance plus
  `approved_pending_execution` in subsequent briefs when injection is
  unavailable. Note: Hermes's `ctx.register_approval_transport` is for
  Hermes's own dangerous-tool approval channel (gated by
  `security.approval.transport`), not plugin-pushed chat buttons, so it
  is intentionally not used here.
- **Activity log & permit history (#39).** Added `look_history` and
  `permit_history` tables, `/proactivity log [today|week]`,
  `proactivity_activity_log`, and `/proactivity permits`.
- **MCP & native Hermes tool connectors (#40).** Added `McpAdapter`
  (`ctx.call_mcp`, documented with `plugins.entries.proactivity.mcp_allowlist`)
  and `ToolAdapter` (`ctx.dispatch_tool`) in `proactivity/adapters/mcp_adapter.py`.
- **Delivered-item feedback (#41).** Added `delivered_feedback` and
  `handled_items` tables, `proactivity_feedback`, `/proactivity feedback`,
  and `brief["recent_feedback"]`. Marking an item `handled` suppresses
  subsequent resurfacing of its evidence items; `never` adds to the
  never-list in one step.

## 14. Connector hardening, Slack, HubSpot & MCP urgent monitoring (issues #43 to #48)

- **MCP/tool local-timezone & date-only overlap (#43).** `_MappedConnectorAdapter`
  now accepts `tz` (from `Config.timezone` or host local tz) and treats
  date-only `starts_at`/`due` values as spanning the full local day,
  fixing missed same-day look-ahead items under non-UTC zones.
- **MCP/tool nested status filtering (#45).** Added `fields.status`
  (dotted path or fallback list, exposed as `payload["status"]`) and
  configurable `done_values` applied in `upcoming()`.
- **MCP/tool cost & scope controls (#46).** Added 60s batched list
  caching during `fetch()` when `get_tool` is omitted, `max_items` cap
  with `brief["truncated_sources"]`, per-source `source_costs` in
  `/proactivity status`, and Linear/HubSpot/Slack presets in
  `docs/connectors.md`.
- **Native `SlackAdapter` (#47).** Added stdlib `proactivity/adapters/slack_web.py`
  reusing `SLACK_BOT_TOKEN` (`xoxb-...`), polling watched channels with
  bounded `next_cursor` pagination (`max_pages`), tracking active
  threads in `slack_active_threads` (default 7-day lookback) so replies
  in pre-existing threads are captured across looks, verifying top-level
  and reply messages via `fetch()`, and fingerprinting channel heads in
  `proactivity-urgent-monitor.py`.
- **Native `HubSpotAdapter` (#48).** Added stdlib `proactivity/adapters/hubspot_crm.py`
  using Private App Bearer token `HUBSPOT_ACCESS_TOKEN`, polling and
  verifying CRM v3 deals/tasks/tickets, surfacing approaching deal close
  dates (filtering closed deals via `hs_is_closed`/`hs_is_closed_won`
  across custom pipelines as well as `closed_deal_stages`) and open
  tasks in `upcoming()`, and fingerprinting latest modified records in
  `proactivity-urgent-monitor.py`.
- **Urgent lane coverage for MCP/tool sources (#44).** Added
  `source_fingerprints` table in `state.db`, `proactivity_urgent_fingerprint`
  tool, a daemon `threading.Thread` refresh loop (stopped cleanly on
  `ctx.on_unload`, so it starts reliably from Hermes's synchronous
  plugin-loader thread and never blocks the gateway asyncio loop),
  monitor-script reading of `source_fingerprints`, and truthful
  per-source `urgent_coverage` reporting in `/proactivity status`
  (showing `last_refreshed` only after a successful refresh).

## 15. Post-v2 live pass & Muse review gaps, 2026-12-14 (issue #50)

A fresh-pass review against Muse identified four post-v2 gaps: v2
live-pass lag against real Hermes `v1.0.4`, look-back memory carry-over,
in-turn proactivity, and prepared-work artifact materialization.

- **4-surface v2 live pass on scratch `HERMES_HOME` (`v1.0.4` / `3158e0779a`).**
  Exercised all four v2 host surfaces end to end through Hermes's real
  `PluginManager`, `cron.monitor.check_monitor`, `PluginContext.inject_message`,
  and `PluginContext.call_mcp`:
  1. *Urgent monitor & env policy (`build_subprocess_env` / `terminal.env_passthrough`):*
     - **Real host-only bug caught and fixed:** Hermes's
       `terminal_backends/local_env_policy.py` places `SLACK_BOT_TOKEN`
       (along with `EMAIL_PASSWORD` and other Tier-1 platform/bot tokens)
       in `_ALWAYS_STRIP_FOLDED` and `_HERMES_PROVIDER_ENV_BLOCKLIST`,
       so Hermes strips `SLACK_BOT_TOKEN` from cron monitor subprocesses
       **even when listed in `terminal.env_passthrough`** (refusing the
       passthrough entry under GHSA-rhgp-j443-p4rf). Our previous advice
       to add `SLACK_BOT_TOKEN` to `terminal.env_passthrough` could never
       work on live Hermes. Fix: `SlackAdapter` now implements
       `fingerprint()` with `urgent_monitor=True` by default whenever
       `channels` is non-empty, so the in-process gateway daemon thread
       refreshes Slack's channel-head fingerprint into `state.db`
       (`source_fingerprints`), and `proactivity-urgent-monitor.py` reads
       `connector:slack:<hash>` without needing `SLACK_BOT_TOKEN` in the
       subprocess. `tool_status()` now reports `urgent_coverage["slack"]`
       as `gateway_fingerprint` (not `env_passthrough`) when using
       `SLACK_BOT_TOKEN`.
     - Verified non-Tier-1 vars (`PROACTIVITY_CALDAV_PASSWORD`,
       `PROACTIVITY_IMAP_PASSWORD`, `HUBSPOT_ACCESS_TOKEN`) pass through
       on single-profile installs and resolve via `terminal.env_passthrough`
       under multi-profile `agent.secret_scope` (withheld without
       passthrough, forwarded with passthrough).
     - Also confirmed Hermes `v1.0.4` assigns a hashed plugin-data path
       (`ctx.state.data_dir = <HERMES_HOME>/plugin-data/agent-plugin-proactivity-<8hex>`),
       so `/proactivity status` (or `$PROACTIVITY_DATA_DIR`) is the
       authoritative way to locate `config.json`.
  2. *`/proactivity approve <id>` via real `ctx.inject_message`:*
     - With `plugins.entries.proactivity.allow_gateway_injection: false`
       (default), Hermes denies injection (`inject_message` returns `False`),
       the pending action transitions cleanly to `approved`, and the
       command returns the honest plain-text fallback (`Approved #<id> ...
       Say 'run #<id>' in chat to execute it.`).
     - With `allow_gateway_injection: true` and a live gateway injector,
       Hermes queues a keyless gateway turn targeting `plugin_id="proactivity"`
       carrying the atomic `claim` instructions (`Approved #<id> ... Queued
       an agent turn to run it.`).
  3. *Real `ctx.call_mcp` enforcing `plugins.entries.proactivity.mcp_allowlist`:*
     - Unlisted server raises Hermes's real `PermissionError`, which
       `McpAdapter.poll()` converts cleanly into `SourceUnavailable`
       (fail-closed, never crashes a look).
     - Allowlisted server passes Hermes's real `mcp_allowlist` check,
       invokes `tools.mcp.handlers._make_tool_handler`, and normalizes
       the `{"ok": True, "result": ...}` envelope into `Item`s.
  4. *Dual monitor-script coexistence & 5-job idempotent restart:*
     - Both `proactivity-lookback-monitor.py` and
       `proactivity-urgent-monitor.py` coexist in `<HERMES_HOME>/scripts/`,
       all five `proactivity-*` cron jobs register cleanly, a simulated
       restart via a fresh `PluginManager` causes zero cron mutations,
       and `proactivity-lookback-monitor.py` stays idle-silent across
       repeated `check_monitor` ticks.
- **Look-back memory carry-over (`save_memory`).** Added `"save_memory"`
  to `KNOWN_CATEGORIES` in `proactivity/gates.py` (not in
  `CONSEQUENTIAL_CATEGORIES`, so it parks for approval by default and
  runs automatically only if the user opts in via
  `/proactivity permit save_memory`). `skills/proactivity/SKILL.md`
  instructs look-back sessions to surface durable facts/preferences/commitments
  as `save_memory` actions (using Hermes's `memory` tool once approved or
  permitted), keeping the plugin cleanly decoupled from Hermes's internal
  memory storage format.
- **In-turn proactivity (`skills/proactivity/SKILL.md`).** Added an
  explicit `In-turn proactivity` section to the bundled skill covering
  the same quiet, helpful follow-through during normal conversation
  (surfacing related context, preparing the natural next step, flagging
  a missed conflict/constraint once without nagging, and keeping the
  same permission bar for external actions).
- **Prepared-work artifacts (`proactivity/look.py`).** When a surviving
  `prepared` candidate (or an executed/pending action) carries substantive
  prepared work in `Candidate.detail` or `action["content"]`, `LookEngine`
  atomically materializes a markdown file under
  `<data_dir>/artifacts/<report_id>-<idx>-<slug>.md`, records it in
  `LookReport.artifacts`, and appends `[artifact: <path>]` to the
  delivered line (preserved across `proactivity_finalize_report`). Dry
  runs write nothing, and a failed delivery unlinks newly created
  artifacts alongside its state rollback. *Host boundary:* Hermes cron
  delivery and `ctx.post_message` are text/file-path surfaces (not rich
  hosted cards/spaces), so materializing real markdown files on disk and
  linking their paths is the honest native equivalent.

## 16. Silent background look-backs & natural conversational outreach

Live usage showed two UX problems with the v1/v2 delivery model:
1. Delivering look-backs immediately into chat/channels made every idle
   conversation trigger a separate mid-day ping (and on Desktop `origin`
   routing, hijacked whichever tab had registered the cron jobs, creating
   a self-feeding look-back loop).
2. Forcing scheduled looks to paste Python-formatted bullet logs verbatim
   (`Proactivity morning look:\n- From our conversation (unverified):
   Decision needed (#1): ... (reply, or /proactivity approve 1 / decline
   1)`) read like automated system logs rather than a personal assistant
   reaching out.

Changes:
- **Silent background look-backs.** `proactivity-lookback-sweep` is now
  always `deliver: "local"` with `attach_to_session: False` regardless of
  `delivery_route`, and `LookEngine._finish_silent_lookback` always
  returns `[SILENT]` without calling the delivery router. Permitted
  actions still execute quietly via `execute_actions`; parked decisions
  are saved in `pending_actions` with `awaiting_first_surface = 1` so the
  next scheduled look introduces them immediately (without waiting 24h or
  counting as a reminder); non-action carry-forwards are queued in
  `lookback_notes` and supplied in `brief["carry_forwards"]` for the next
  scheduled look to weigh against live sources. Look-back briefs also
  include `pending_decisions` so the judge does not duplicate already
  parked items.
- **Natural agent outreach (intentional trade-off, issue #71).** All
  deterministic gates stay in code (live verification, dedupe, never-list
  filtering, volume caps, permissions, and truthful post-execution status
  via `finalize_report`), and `submit_candidates` / `finalize_report`
  return `should_deliver` plus structured `outreach_items` (and a clean
  prose fallback in `final_response` with no headers, bullet logs, ID
  tags, `(unverified)` labels, or slash-command footers). Scheduled and
  urgent cron prompts and `SKILL.md` require `[SILENT]` when
  `should_deliver` is false, and otherwise let the agent compose a short,
  natural direct message in its own voice covering only the approved
  `outreach_items`. This deliberately trades away code-locked verbatim
  phrasing in favor of human-sounding assistant outreach: code enforces
  what is cleared to surface, what is allowed to execute, and when the
  run stays silent, while the model owns the final wording. To prevent
  ambiguous replies without numeric `#<id>` handles (issue #70),
  `SKILL.md` instructs the agent to match via `proactivity_list_pending`
  and ask to disambiguate whenever two or more pending rows could match.
  Delivery routing (`delivery_route` / `delivery_channel`) remains
  completely platform-agnostic (`slack:...`, `telegram`, `discord:...`,
  `inbox`, etc.).
- **Silent look-back actions & unseen expiries (issue #73).** When a
  silent look-back executes a permitted action (either via an injected
  executor or when `proactivity_resolve_pending` marks a look-back action
  `done`/`failed`), a one-time `executed` / `execution_failed` note is
  queued in `lookback_notes` so the next scheduled check-in casually
  mentions what was handled. Unseen look-back decisions whose deadline
  grace window already elapsed before first presentation expire silently
  instead of announcing the drop of an item the user never saw.

## 17. Muse-parity wave & Hermes core verification (issues #82–#87)

Audited the open roadmap against Hermes core (`hermes_cli/plugins_context.py`,
`agent/system_prompt.py`, `cron/scheduler.py`, `hermes_cli/plugins_injection.py`)
to reach Muse parity without overbuilding:

- **Cron startup-race retry & health (#82, #97).** `DispatchCronBackend._dispatch`
  raises `CronToolUnavailableError` when neither `cronjob_manage` nor `cronjob`
  is exposed in the current process/session ("unknown tool"). Both initial load
  and `hook_session_start` retries classify that identically as deferred at
  `info` (`cron_dispatch_deferred`, returning `DeferredCronBackend` without
  writing `cron-jobs.json`), while skipping retries inside cron sessions
  altogether. Real errors from a present cron tool still log at `error`
  (`cron_dispatch_failed`), fall back to `ManifestCronBackend`, and flip
  `/proactivity status` `cron_health.state` to `"failing"` until a retry
  succeeds.
- **Code-side status-filler guard (#83).** `match_status_filler` in
  `proactivity/gates.py` rejects model-submitted adapter-health or all-clear
  filler candidates on summary/detail text regardless of cited evidence or
  topic (logging `candidate_rejected_status_filler` with the matched rule),
  while leaving code-owned `_health_lines`, coverage notes, substantive items,
  and `host_jobs` alerts untouched. We deliberately avoided Hermes's
  `transform_llm_output(hold_stream=True)` hook because holding streams
  disables response streaming globally for the profile.
- **Host cron jobs awareness (#84).** Added read-only `HostJobsAdapter`
  (`proactivity/adapters/host_jobs.py`) reading `<HERMES_HOME>/cron/jobs.json`,
  `executions.db` (`?mode=ro`), and bounded excerpts of `cron/output/<job_id>/`.
  Hermes disables the `cronjob` toolset inside cron sessions by default
  (`_resolve_cron_disabled_toolsets`), so direct read-only file/DB access is
  the reliable path. Excludes `proactivity-*` and disabled jobs, stays silent
  on healthy fleets, surfaces repeated failure streaks and repeated local
  findings once (deduped via normalized signatures), and reports scope in
  `/proactivity status` `coverage`.
- **Live-chat system prompt section (#85).** Wired
  `ctx.register_system_prompt_section("proactivity_live", ...)` (with graceful
  fallback on older Hermes builds) so normal live conversations know in-turn
  follow-through, steering/feedback tools, parked-decision resolution, and
  standing permits/goals without manually loading the skill. Returns `""` for
  cron sessions (`platform == "cron"` or `ctx.current_cron_execution()`) and
  when paused or `level == "off"`.
- **Judgment playbook & undated nudge cap (#86).** Updated
  `skills/proactivity/SKILL.md` to permit 1–2 quick read-only lookups between
  `collect_brief` and `submit_candidates` (verified available in Hermes cron
  sessions), added epistemic humility and "one thing most worth attention, or
  nothing" guidance, and capped unanswered undated parked-decision nudges at
  `undated_max_nudges` (default 2) in `_review_undated` while preserving
  explicit user-set deadlines.
- **Read-only live-context handoff (#87, Option 1).** Added
  `proactivity/live_context.py` to attach a bounded `recent_live_context`
  summary (default last 3 hours, excluding cron sessions) from
  `<HERMES_HOME>/state.db` (`?mode=ro`) to scheduled/urgent briefs as
  non-evidence context so looks skip items just resolved in live chat.
  Dropped Option 2 (`ctx.inject_message` live-session handoff) after verifying
  in `plugins_injection.py` / `plugin_keyless_inject.py` that keyless cron
  injection refuses messaging chats and keyed injection requires
  `allow_gateway_injection` + an in-process gateway.
- **Deferred out-of-scope items (#88–#90 → #91).** Closed watches (#88),
  multi-day arcs (#89), and the deprecated legacy web dashboard (#90) to stay
  calibrated to Muse parity; split clickable Slack Block Kit approval buttons
  into #91 using Hermes's verified `register_platform_handler("slack", ...)`
  + `register_slack_action_handler` lifecycle.

## 18. Clickable Slack Block Kit approval buttons (issue #91)

Cron runs delivering via `delivery_mode="final_response"` send plain text
and may execute outside the gateway's live Slack event loop. To attach
clickable Approve / Decline / Later buttons to single-action parked
decisions targeting Slack without breaking plain-text delivery elsewhere:

- **Wire on gateway connect, not in `register(ctx)`.** Verified against
  Hermes core (`hermes_cli/plugins_context.py` and
  `plugins/platforms/slack/adapter.py`): `ctx.spawn_task(...)` requires a
  running asyncio event loop and raises on Hermes's synchronous
  plugin-loader thread. `proactivity/slack_buttons.py` therefore registers
  `on_platform_connect` via `ctx.register_platform_handler("slack", ...)`
  and spawns the SQLite outbox consumer inside that callback (which runs
  on the gateway event loop during `connect()` / `rewire_plugin_handlers()`),
  and wires `handle_action` via `ctx.register_slack_action_handler` scoped
  to `^proact:(approve|decline|later):\d+$`.
- **SQLite outbox + live heartbeat.** The gateway consumer refreshes a
  `slack_buttons` heartbeat in `state.db` (`transport_heartbeats`) and
  clears it on unload. When a scheduled look has a single parked decision
  targeting a Slack channel (`delivery_route="channel"`,
  `delivery_channel="slack:..."` or bare `"slack"` with
  `SLACK_HOME_CHANNEL`) and the heartbeat is fresh,
  `proactivity_submit_candidates` / `proactivity_finalize_report` sets
  `slack_buttons_ready: true` and the session queues its composed message
  via `proactivity_deliver_slack_buttons` and returns `[SILENT]`. Any
  non-Slack route (`chat`, `both`, `telegram`, `inbox`), multi-decision
  look, or offline gateway falls back cleanly to plain-text
  `final_response`.
- **Authorized, atomic button clicks.** `handle_action` calls `await ack()`
  immediately, verifies `(channel, ts, pending_id)` against `slack_outbox`,
  enforces configured user allowlists (rejecting unauthorized or bot
  clicks), executes the existing atomic `tool_resolve_pending` path
  (including evidence re-verification and double-click protection), updates
  the original Slack message via `chat_update` to remove the buttons, and
  wakes the Slack chat via `ctx.inject_message(..., origin=...)` when
  `allow_gateway_injection` is enabled.
