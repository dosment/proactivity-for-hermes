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
  loops, promises, things worth watching.
- **Check against now.** Every candidate is re-verified against its
  source at delivery time. Changed facts are rebuilt once or dropped;
  unreachable sources hold the candidate for the next look. Nothing is
  delivered unverified.
- **Preferences and permissions.** `PROACTIVITY.md` records what to
  surface, what to never surface, delivery windows, and which action
  categories the agent may perform unasked. Consequential categories
  (contacting people, spending money, deleting, signing up, anything
  irreversible) are never executed by a look: they are delivered as
  decisions, and your reply resumes them.

## Install

```bash
git clone <this repo> ~/.hermes/plugins/proactivity
hermes plugins enable proactivity
```

Restart Hermes (or start a new session) after enabling. On first start
the plugin creates its data directory, registers its cron jobs, and
baselines every source at "now", so a fresh install is not flooded
with history.

Data directory: `~/.hermes/plugins-data/proactivity` by default, or
`$PROACTIVITY_DATA_DIR`. It holds `config.json`, `PROACTIVITY.md`,
`state.db`, and `tasks.json`.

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

- `delivery_route`: `chat` (the cron job's default target: the origin
  chat on messaging platforms, local output files on CLI), `channel`
  (the named gateway channel in `delivery_channel`, set as the cron
  job's deliver target, for example `telegram` or
  `discord:#channel`), or `both` (scheduled looks use the job
  default; one cron job carries one target).
- `dry_run`: when true, looks produce their full report but deliver
  nothing. Use it to inspect behavior safely on a live install.
- Secrets are never written to the config file. Adapters read them
  from the environment variable named by `password_env`.
- The local tasks adapter is always on and needs no config. Tasks
  live in `tasks.json` in the data directory.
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

The suite covers dedupe and watermark advance, both gates, pending
action resume, all three adapters (with fakes for IMAP and CalDAV),
delivery routing and retry, and a registration smoke test against a
fake Hermes context.

Design notes and the assumptions made where the Hermes plugin surface
is underdocumented live in `DECISIONS.md`.
