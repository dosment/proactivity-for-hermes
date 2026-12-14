# Decisions and deviations

Recorded during the build, per the design's instruction: where a
design detail could not be confirmed against the documented Hermes
API, the closest faithful alternative was implemented and written
down here.

## 1. Cron registration mechanism

The design names this as a build-time open question. Checked against
the Hermes docs on 2026-12-14: the model-facing tool is named
`cronjob_manage` (create, list, update, pause, resume, run, remove),
and `ctx.dispatch_tool(name, args)` is documented for dispatching
tools from commands. Whether dispatch works from `register()` at load
time, with no parent session, is still not documented.

Implementation: registration sits behind a `CronBackend` interface in
`proactivity/triggers.py`. `DispatchCronBackend` (preferred) calls
`ctx.dispatch_tool("cronjob_manage", ...)` (falling back to the older
`cronjob` name) to list existing jobs and reconcile them: create the
missing ones (the three looks plus a 15 minute look-back sweep),
update ones whose schedule, prompt, or deliver target drifted from
config, and remove stale proactivity jobs. If the list cannot be
read, it creates nothing, because creating blind is how duplicate
jobs happen (issue #8).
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
The gated text comes back in the report's `final_response` field,
the cron prompt tells the session to return it verbatim, and Hermes
delivers the job's final response to its deliver target (`[SILENT]`
sends nothing). A channel route sets that target at job creation.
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

`ctx.register_skill(name, path)` is called with the path to the
bundled `skills/proactivity/SKILL.md`. Registration is wrapped so a
signature mismatch on another Hermes version logs to the run log
instead of breaking the plugin; the tools and hooks still load.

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
  code-driven path an injected executor still runs during the gate,
  before delivery, because its output may be the content; installs
  wiring their own executor own that ordering.
- **Cron monitor field.** The look-back sweep job carries a
  `monitor` pre-check naming the `proactivity_lookback_due` tool
  (issue #3). The exact monitor schema is the one Hermes surface the
  review named without specifying; the dispatch backend drops
  optional fields and retries once if a Hermes version rejects them,
  and the sweep prompt independently checks the due tool first and
  goes silent, so an unverified schema cannot break registration or
  cause noisy ticks.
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
