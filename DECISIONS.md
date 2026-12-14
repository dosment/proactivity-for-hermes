# Decisions and deviations

Recorded during the build, per the design's instruction: where a
design detail could not be confirmed against the documented Hermes
API, the closest faithful alternative was implemented and written
down here.

## 1. Cron registration mechanism

The design names this as a build-time open question. Hermes documents
a model-facing `cronjob` tool (create, list, update, pause, resume,
run, remove) and a plugin context with `dispatch_tool`, but does not
explicitly document plugins registering cron jobs at load time.

Implementation: registration sits behind a `CronBackend` interface in
`proactivity/triggers.py`. `DispatchCronBackend` (preferred) calls
`ctx.dispatch_tool("cronjob", ...)` to list existing jobs and create
the missing ones: the three looks plus a 15 minute look-back sweep.
If dispatch raises, `ManifestCronBackend` writes the same job
definitions to `cron-jobs.json` in the data directory and the status
tool reports the fallback, so scheduled looks are never silently
half-registered. The cron job prompts are thin by design: they tell
the fresh session to run the collect, judge, submit flow with the
plugin's tools and bundled skill, which is where Hermes cron semantics
(fresh session per job) fit the design's look runner.

## 2. Gateway channel delivery

The documented surface guarantees `ctx.post_message(text)` for
posting into the user's chat. A channel-targeting parameter is not
documented. `proactivity/delivery.py` therefore tries
`ctx.post_message(text, channel=<name>)` when the route includes a
channel and falls back to a plain post on `TypeError`. Chat delivery,
the design's stated fallback, is exact.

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

Hermes does not document a per-plugin data directory API. The plugin
defaults to `~/.hermes/plugins-data/proactivity` and honors
`$PROACTIVITY_DATA_DIR`. Noted in `proactivity/config.py`.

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
