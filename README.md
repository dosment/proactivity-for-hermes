# proactivity-for-hermes

A plugin for [Hermes Agent](https://github.com/NousResearch/hermes-agent)
that mirrors Muse's proactivity: scheduled looks over what changed in
your world, a quiet look-back after conversations end, verification
before anything reaches you, and a plain-language preferences and
permissions file that steers all of it.

The split is deliberate: code owns the deterministic skeleton (triggers,
state, dedupe, gates, delivery) and the model owns the judgment inside
each look (what matters, what to prepare, what to leave alone).

## What it does

- **Scheduled looks.** Morning, afternoon, and evening passes over your
  calendar, email, and tasks (times configurable). A look that finds
  nothing sends nothing.
- **Quiet look-back.** When a session ends, a delayed pass (default 30
  minutes later) reviews the conversation for carry-forwards: open
  loops, promises, things worth watching. Look-back candidates cite
  the conversation they came from; they are notes about what was
  said, and are the one kind of candidate that is not source-verified
  (a conversation is not a source that can be re-polled), and are
  explicitly labelled `From our conversation (unverified):` in delivered
  messages. A lightweight cron monitor script in
  `<HERMES_HOME>/scripts/` skips idle 15-minute sweep ticks without
  waking an LLM session.
- **Check against now.** Every source-backed candidate is re-verified
  against its source at delivery time. Changed facts are rebuilt once
  (in a scheduled look, the session resubmits them once from the fresh
  data in the report) or dropped. Unreachable sources hold the
  candidate: it is stored and re-verified by later looks, expiring
  after `held_max_attempts` tries (default 3). A candidate whose
  citations do not resolve to briefed items is rejected outright.
  Nothing source-backed is delivered unverified.
- **Preferences and permissions.** `PROACTIVITY.md` records what to
  surface, what to never surface, delivery windows, and which action
  categories the agent may perform unasked. Consequential categories
  (contacting people, spending money, deleting, signing up, anything
  irreversible) are never executed by a look: they are delivered as
  decisions, and your reply resumes them. Approving a decision
  re-verifies its evidence first, so a fact that changed while the
  action waited blocks the approval instead of executing on stale
  information. Permitted actions are handed back to the agent session
  to run and confirm; the plugin never reports work done that it did
  not see confirmed.

## Install

```bash
git clone <this repo> ~/.hermes/plugins/proactivity
hermes plugins enable proactivity
```

Restart Hermes (or start a new session) after enabling. On first start
the plugin creates its data directory, registers its cron jobs, and
baselines every source at "now", so a fresh install is not flooded
with history. Note: live-chat delivery uses `ctx.post_message`, so
Hermes runs this plugin in-process; it is not compatible with
`plugins.isolation: host`.

Data directory: the profile-scoped directory Hermes exposes to
plugins (`<HERMES_HOME>/plugin-data/proactivity`) by default, or
`$PROACTIVITY_DATA_DIR` when set. It holds `config.json`,
`PROACTIVITY.md`, `state.db`, and `tasks.json`.

The plugin also writes a small look-back monitor script to
`<HERMES_HOME>/scripts/proactivity-lookback-monitor.py`. If you
disable or uninstall the plugin, remove that file (and any remaining
`proactivity-*` cron jobs) to clean up completely.

A malformed `config.json` never stops the plugin loading: the bad
value falls back to its default and the problem shows up as
`config_error` in the status tool.

## Configuration

All configuration is optional. Create `config.json` in the data
directory to override defaults:

```json
{
  "look_times": {"morning": "07:00", "afternoon": "13:00", "evening": "19:00"},
  "idle_delay_minutes": 30,
  "delivery_route": "chat",
  "delivery_channel": "",
  "dry_run": false,
  "adapters": {
    "calendar": {
      "url": "https://cloud.example.com/remote.php/dav/calendars/me/personal/",
      "username": "me",
      "password_env": "PROACTIVITY_CALDAV_PASSWORD"
    },
    "email": {
      "host": "imap.example.com",
      "port": 993,
      "username": "me@example.com",
      "folder": "INBOX",
      "password_env": "PROACTIVITY_IMAP_PASSWORD"
    }
  }
}
```

- `delivery_route`: `chat` (the cron job's default target: Hermes'
  home-channel fallback when the job has no origin chat, local output
  files on CLI), `channel` (the named gateway channel in
  `delivery_channel`, set as the cron job's deliver target, for
  example `telegram` or `discord:#channel`), or `both` (the job's
  deliver target is `origin,<channel>`; Hermes accepts comma-combined
  targets). In a live conversation the plugin delivers to the chat
  itself, since `ctx.post_message` cannot target a channel; channel
  routing applies to scheduled looks.
- `dry_run`: when true, looks produce their full report but deliver
  nothing and change no state at all: no items are consumed, no
  watermarks move, no decisions are recorded. Use it to inspect
  behavior safely on a live install.
- `held_max_attempts`: how many looks re-verify a held candidate
  before it expires (default 3).
- Secrets are never written to the config file. Adapters read them
  from the environment variable named by `password_env`.
- The local tasks adapter is always on and needs no config. Tasks
  live in `tasks.json` in the data directory, and the agent can add
  to it with the `proactivity_upsert_task` tool.
- The CalDAV backend uses only the standard library (one REPORT
  request plus a small iCalendar parser). It covers mainstream servers
  such as Nextcloud, Radicale, iCloud, and Fastmail. Servers that
  require discovery or sync-token flows need a custom adapter; the
  interface is `poll(since)` and `fetch(source_id)` in
  `proactivity/adapters/base.py`.

## Steering it in conversation

- `/proactivity status` and `/proactivity pending`
- `/proactivity never <topic>`, `/proactivity tell <topic>`
- `/proactivity permit <category>`, `/proactivity unpermit <category>`
- `/proactivity pause <YYYY-MM-DD>`, `/proactivity resume`

The same changes are available to the agent as tools, so saying "stop
telling me about X" or "you can book holds without asking" in normal
chat updates `PROACTIVITY.md` in the same turn.

## Development

Standard library only. Run the tests from the repo root:

```bash
python3 -m unittest discover -s tests -t .
```

144 tests, all passing. The suite covers dedupe and watermark
advance, both gates, pending action resume, all three adapters (with
fakes for IMAP and CalDAV), delivery routing and retry, a
registration smoke test against a fake Hermes context, and a
regression file (`tests/test_review_fixes.py`) with one or more tests
per issue from the 2026-12-14 external review, including threaded
state access and an import test that loads the plugin the way Hermes'
loader does.

Design notes and the assumptions made where the Hermes plugin surface
is underdocumented live in `DECISIONS.md`.
