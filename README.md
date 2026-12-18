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

- **Scheduled looks & look-ahead.** Morning, afternoon, and evening
  passes over your calendar, email, tasks, native Slack and HubSpot
  adapters, and optional MCP/plugin connectors (times and look-ahead
  horizons configurable). Each look briefs both `changed` items since
  the last watermark and `upcoming` events or due tasks inside the
  look-ahead window, deduped per occurrence. Prepared briefs and drafts
  are materialized to `<data_dir>/artifacts/` with an inline preview
  (~500 chars) plus path in the delivered message. A look that finds
  nothing sends nothing.
- **Optional urgent lane.** When `urgent.enabled` is turned on in
  `config.json`, a monitor-gated `proactivity-urgent-sweep` checks for
  time-critical items between scheduled looks without consuming
  non-urgent items or moving watermarks.
- **Volume dial, quiet hours, goals & feedback.** `PROACTIVITY.md`
  supports `level` (`off|low|normal|high`), enforced `quiet_hours`
  (`HH:MM-HH:MM`), `## Goals` (auto-archiving past target dates),
  per-item feedback (`handled`, `not_useful`, `never`), `#<id>`
  decision handles, and a plain-language activity log
  (`/proactivity log [today|week]`, `/proactivity permits`).
- **Quiet background look-back & memory carry-over.** When a session
  ends, a delayed background pass (default 30 minutes later) silently
  reviews the conversation for carry-forwards: open loops, promises,
  things worth watching, and explicitly stated facts/preferences worth
  saving (`save_memory`, which parks for approval by default and can be
  opted into via `/proactivity permit save_memory`). Look-backs never
  message you directly or hijack chat threads (`deliver: "local"`,
  always `[SILENT]`): permitted actions run quietly in the background,
  parked decisions wait for your next scheduled look, and open-loop
  notes are queued into the next scheduled look's brief so they can be
  weighed against fresh source activity. A lightweight cron monitor
  script in `<HERMES_HOME>/scripts/` skips idle 15-minute sweep ticks
  without waking an LLM session. The bundled skill also guides quiet
  **in-turn proactivity** during normal chat under the same permissions
  rules.
- **Natural conversational outreach.** Scheduled looks keep all gates
  deterministic in code (verification, dedupe, never-list, volume caps,
  permissions, truthful post-execution status) and then compose a short,
  natural message in the agent's own voice covering only the approved
  items — no log headers, bullet dumps, ID tags, or slash-command
  footers. A look that finds nothing stays `[SILENT]`.
- **Check against now.** Every source-backed candidate is re-verified
  against its source at delivery time. Changed facts are rebuilt once
  (in a scheduled look, the session resubmits them once from the fresh
  data in the report) or dropped. Unreachable sources hold the
  candidate: it is stored and re-verified by later looks, expiring
  after `held_max_attempts` tries (default 3). A candidate whose
  citations do not resolve to briefed items is rejected outright.
  Nothing source-backed is delivered unverified.
- **People context.** An optional `## People` section in
  `PROACTIVITY.md` holds your own one-line notes on who matters
  ("Jordan: my boss, his asks jump the queue"; say it in chat or use
  `add_person`). Every brief carries it, and adapters supply the
  identities to match: Slack author names plus resolved `@mentions`,
  HubSpot record owners (`owner_name`, needs `crm.objects.owners.read`,
  falls back to the owner id). The judge uses the notes to rank and
  phrase, never as evidence. At the `low` cap, an item from or about a
  listed person outranks an otherwise equal item, but never a decision
  or deadline from a higher tier; notes that say "low priority" give
  no boost.
- **Self-steering preferences.** Delivered items carry a short topic,
  and feedback (`handled`, `not_useful`, `useful`, `never`) is counted
  per topic in code. When one topic collects 3+ `not_useful` marks in
  30 days (and more than `useful` marks), the next scheduled look that
  is sending something anyway adds it to `## Less about` and lets you
  know ("I'll bring up less about hubspot ticket updates going forward
  (4 marked not useful in 30 days) — just say undo if you'd rather keep
  seeing it."). Less-about topics are
  deprioritised, not blocked: below `high`, pure information on them
  is dropped, and anything with a deadline, decision, action or goal
  link is ranked last. Auto-tuned entries lapse after 60 days without
  reinforcement (hand-written ones never do), every change shows in
  `/proactivity log`, and "undo" or `/proactivity undo [id]` reverses
  it with a 30-day cooldown. A topic that keeps drawing `not_useful`
  after that is proposed for the never list as a parked
  `update_preference` decision, applied in code on approval; global or
  blocking changes are never applied unasked, and nothing ever removes
  or loosens a preference you set. Topics on your tell list or goals
  are never tuned. `auto_tune: soft` (default) | `ask` (park every
  change) | `off` lives under `## Settings` (`/proactivity autotune`).
- **Cross-source duplicates.** The same event seen in two sources (a
  HubSpot task and the Slack thread discussing it) is delivered once.
  The brief marks likely pairs with `possible_duplicate_of` (same
  specific title, or one item's title inside the other's text, within
  48 hours) and items that echo something delivered in the last 48
  hours with `possibly_already_delivered_as`; the skill merges them
  into one candidate citing both sources. As a backstop, surviving
  candidates from different sources with near-identical summaries are
  merged in code (the actionable or better-evidenced one wins and
  takes the other's evidence), logged, and shown in `/proactivity log`.
- **Coverage you can see.** `/proactivity status` has a `coverage`
  entry per source saying what it sees and cannot see (Slack: the
  watched channels by name, and that DMs, uninvited channels and
  outside @mentions are invisible; HubSpot: objects and owner filter;
  MCP/tool sources: the server and list tool). The first scheduled
  look after a source is added carries a one-time coverage note
  for it (sent on its own if the look is otherwise silent).
- **Source health.** A broken source is not mistaken for a quiet one.
  Each scheduled look records whether every source polled, with a
  sanitized error class (`auth`, `rate_limit`, `network`, `other`; raw
  error text is never stored). Once a source has failed 3 scheduled
  looks in a row or for 24 hours, the next look carries one plain
  line such as "HubSpot has been unreachable since Tue Dec 15, 09:00
  (sign-in or permission error). Proactivity is running without it.",
  repeated at most once a week while the outage lasts. If you were
  told about an outage, one short recovery note follows when the
  source is back; shorter blips recover silently. While a source is
  down its held candidates do not burn retry attempts (a 14-day age
  cap still applies). The urgent lane does not count toward the
  threshold. `/proactivity status` shows `source_health` per source:
  `ok`, `failing` (since when, error class, held items) or `unknown`.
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
- **Decisions do not rot.** Each scheduled look reviews undecided
  decisions after re-checking their evidence. One whose deadline is
  inside the look-ahead horizon (at least 24 hours), parked for over
  24 hours (or right away when the user set a custom reminder time),
  is re-surfaced as a gentle check-in, at most once per 48 hours
  (reminders count toward the `low` volume cap). An undated parked
  decision (with or without evidence) resurfaces after 24 hours and
  then at most weekly up to `undated_max_nudges` (default 2) nudges,
  after which it rests quietly until expiry (at 21 days it expires only
  after a reminder plus a 48-hour grace period; topics later added to
  the never list expire silently at 21 days). You can
  also set or clear a reminder deadline on any pending decision
  conversationally or via `/proactivity deadline <id> <YYYY-MM-DD|off>`.
  A decision also expires when its item is gone, completed, or changed
  (the changed item is re-briefed through the normal poll, so nothing
  is re-raised in its old form), or 48 hours after its deadline.
  Expiries are announced in one aggregated line per look and logged;
  an unreachable source never expires anything. `/proactivity pending`
  shows each decision's age and deadline.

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
plugins (run `/proactivity status` to see the exact `data_dir` path
Hermes assigns — e.g. `<HERMES_HOME>/plugin-data/agent-plugin-proactivity-<hash>`),
or `$PROACTIVITY_DATA_DIR` when set. It holds `config.json`,
`PROACTIVITY.md`, `state.db`, `tasks.json`, and `artifacts/` (prepared
markdown briefs and drafts materialized during looks).

The plugin also writes lightweight monitor scripts into
`<HERMES_HOME>/scripts/` (`proactivity-lookback-monitor.py`, plus
`proactivity-urgent-monitor.py` when the urgent lane is enabled). If
you disable or uninstall the plugin, remove those files (and any
remaining `proactivity-*` cron jobs) to clean up completely.

A malformed `config.json` never stops the plugin loading: the bad
value falls back to its default and the problem shows up as
`config_error` in the status tool.

## Configuration

All configuration is optional. Create `config.json` in the data
directory to override defaults:

```json
{
  "look_times": {"morning": "07:00", "afternoon": "13:00", "evening": "19:00"},
  "lookahead_hours": {"morning": 36, "afternoon": 0, "evening": 30},
  "timezone": "",
  "urgent": {"enabled": false, "interval_minutes": 15, "override_quiet_hours": false},
  "idle_delay_minutes": 30,
  "delivery_route": "home",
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
    },
    "slack": {
      "token_env": "SLACK_BOT_TOKEN",
      "channels": ["C0123456789"],
      "all_channels": false,
      "exclude_channels": [],
      "include_threads": true,
      "ignore_bots": true
    },
    "hubspot": {
      "token_env": "HUBSPOT_ACCESS_TOKEN",
      "objects": ["deals", "tasks"],
      "owner_id": "12345678"
    }
  }
}
```

- `delivery_route`: `home` (default — auto-detects the install's
  configured Hermes home channel from `<HERMES_HOME>/config.yaml` or
  `<PLATFORM>_HOME_CHANNEL` env vars and targets that platform's home
  channel, e.g. `slack` or `telegram`, so reminders land in your home
  channel with reply continuity instead of pinning to whichever chat
  happened to start first; falls back to Hermes's default on
  CLI/Desktop-only installs; set `delivery_channel` to a bare platform
  name if you have multiple home channels and want to pick one),
  `channel` (any explicit Hermes deliver target in `delivery_channel`,
  for example `slack:<dm_or_channel_id>`, `telegram`, `discord:#channel`,
  or `inbox` for Hermes Desktop's Inbox), `active_chat` (injects into
  the most recent active live chat when
  `plugins.entries.proactivity.allow_gateway_injection: true` is set,
  falling back cleanly to `home` when no recent chat is active or
  injection is unavailable), `chat` (Hermes' `origin`
  target — replies back to the originating chat), or `both` (the job's
  deliver target is `origin,<channel>`; Hermes accepts comma-combined
  targets). Delivery routing applies to scheduled looks and the urgent
  lane; the background look-back sweep always runs silently
  (`deliver: "local"`). In a live conversation the plugin delivers to
  the chat itself, since `ctx.post_message` cannot target a channel.
- **Clickable Slack approval buttons:** When `delivery_route` is
  `"home"` (with Slack as the home channel) or `"channel"` targeting
  Slack (`slack:<channel_id>` or bare `slack` with `SLACK_HOME_CHANNEL`
  or a Slack home channel in `<HERMES_HOME>/config.yaml`) and the Hermes
  Slack gateway is connected,
  single-action parked decisions automatically attach **Approve**,
  **Decline**, and **Later** Block Kit buttons (other platforms and
  offline gateways fall back to plain text). Button clicks honor
  `SLACK_ALLOWED_USERS` (or `adapters.slack.owner_user_id` /
  `allowed_users`). To run approved actions immediately on click, enable
  `plugins.entries.proactivity.allow_gateway_injection: true` in
  `~/.hermes/config.yaml`; otherwise clicking **Approve** records the
  approval and prompts you to say `run #<id>` in chat. Set
  `adapters.slack.buttons_enabled: false` to opt out.
- **Weekday-only looks (`look_times` day rules):** a look time can be
  `"HH:MM"` (every day) or `{"time": "HH:MM", "days": ...}` where
  `days` is `"weekdays"`, `"weekends"`, or a list such as
  `["mon", "wed", "fri"]`. Work-source installs usually want:

  ```json
  "look_times": {
    "morning": {"time": "09:00", "days": "weekdays"},
    "afternoon": {"time": "12:00", "days": "weekdays"},
    "evening": {"time": "16:00", "days": "weekdays"}
  }
  ```

  An excluded day does not run the look at all (the cron schedule
  carries the day field, and the look checks the day again in code in
  `timezone`), moves no watermark and consumes nothing; Monday's look
  briefs what arrived over the weekend, once. The urgent lane follows
  the union of the looks' days unless `urgent.days` says otherwise.
  `/proactivity status` shows each look's days and the longest gap
  between looks, for example `Fri 16:00 to Mon 09:00 (65h)`.
- `dry_run`: when true, looks produce their full report but deliver
  nothing and change no state at all: no items are consumed, no
  watermarks move, no decisions are recorded. Use it to inspect
  behavior safely on a live install.
- `held_max_attempts`: how many looks re-verify a held candidate
  before it expires (default 3). Looks where the candidate's source
  is known to be down do not count, up to a 14-day age cap.
- `undated_max_nudges`: how many times an unanswered undated parked
  decision is re-surfaced before resting quietly until the 21-day TTL
  (default 2).
- `recent_chat_hours`: hours of recent live-chat history checked by
  scheduled and urgent looks so they skip items you just handled in a
  live session (default `3.0`; set to `0` to disable).
- Secrets are never written to the config file. Adapters read them
  from the environment variable named by `password_env` or `token_env`.
- The local tasks adapter is always on and needs no config. Tasks
  live in `tasks.json` in the data directory, and the agent can add
  to it with the `proactivity_upsert_task` tool.
- The CalDAV backend uses only the standard library (one REPORT
  request plus a small iCalendar parser). It covers mainstream servers
  such as Nextcloud, Radicale, iCloud, and Fastmail. Servers that
  require discovery or sync-token flows need a custom adapter; the
  interface is `poll(since)` and `fetch(source_id)` in
  `proactivity/adapters/base.py`.

- **MCP and native Hermes plugin connectors:** Instead of configuring
  raw CalDAV/IMAP credentials twice, any source under `adapters.<name>`
  can use `type: "mcp"` (calling `ctx.call_mcp(server, tool, args)`) or
  `type: "tool"` (calling `ctx.dispatch_tool(tool, args)`, for example
  Hermes's bundled `google` plugin). For MCP adapters, grant Hermes
  access in `~/.hermes/config.yaml`:

  ```yaml
  plugins:
    entries:
      proactivity:
        allow_gateway_injection: true   # lets /proactivity approve queue execution turns on gateway chats
        mcp_allowlist:
          - google-calendar
          - gmail
  ```

  Example `config.json` snippets for Google Calendar and Gmail via MCP:

  ```json
  "adapters": {
    "google_calendar": {
      "type": "mcp",
      "server": "google-calendar",
      "kind": "event",
      "list_tool": "list_events",
      "list_args": {"calendarId": "primary"},
      "get_tool": "get_event",
      "get_id_arg": "eventId",
      "get_args": {"calendarId": "primary"},
      "since_arg": "updatedMin",
      "upcoming_start_arg": "timeMin",
      "upcoming_end_arg": "timeMax",
      "items_path": "items",
      "fields": {
        "id": "id",
        "timestamp": "updated",
        "starts_at": ["start.dateTime", "start.date"],
        "ends_at": ["end.dateTime", "end.date"],
        "summary": "summary",
        "description": "description"
      }
    },
    "gmail": {
      "type": "mcp",
      "server": "gmail",
      "kind": "message",
      "list_tool": "list_messages",
      "list_args": {"maxResults": 20},
      "get_tool": "get_message",
      "get_id_arg": "id",
      "items_path": "messages",
      "fields": {
        "id": "id",
        "timestamp": "internalDate",
        "subject": "subject",
        "from": "from",
        "snippet": "snippet"
      }
    }
  }
  ```

- **Native Slack (`adapters.slack`, bot or user token):** Reuses Hermes's
  `SLACK_BOT_TOKEN` (`xoxb-...`) by default, or set
  `"token_env": "SLACK_USER_TOKEN"` (`xoxp-...`) to read every channel
  you're in. Watch an explicit `channels` list (`["C0123456789"]`), or
  set `"all_channels": true` to auto-discover all non-archived public
  and private channels the token is a member of (with optional
  `"exclude_channels": ["social", "C0999999999"]` by name or ID).
  Walks active thread replies (`include_threads: true`), optionally
  discovers 1:1 DMs (`include_dms: false`, legacy alias
  `include_bot_dms`), and filters bot/join noise (`ignore_bots: true`)
  and your own messages (`ignore_self`, defaults to `ignore_bots`).
  Required scopes: `channels:history`, `groups:history` (private
  channels), `channels:read` / `groups:read` (for `all_channels` and
  channel names), and optional `im:read` / `im:history` and
  `users:read`.

  **Visibility boundary:** With a bot token, Slack sees only channels
  the bot has been invited to (and optional bot DMs) — not coworker DMs
  or uninvited channels. With a user token + `all_channels: true`, it
  sees every channel you're a member of (minus `exclude_channels`, plus
  optional `include_dms`). Status prints this boundary per source, and
  the first scheduled look after a source is added carries a one-time
  coverage note saying the same.
- **Native HubSpot (`adapters.hubspot`, service key):** Uses a HubSpot
  Private App access token from `HUBSPOT_ACCESS_TOKEN` (`token_env`).
  Watches `objects` (`["deals", "tasks"]`, optional `"tickets"`),
  filters by optional `owner_id`, feeds approaching deal close dates
  and open HubSpot tasks into look-ahead (`upcoming()`), and excludes
  `closed_deal_stages` (`["closedwon", "closedlost"]`).
- **Urgent lane (`urgent.enabled: true`):** `proactivity-urgent-monitor.py`
  fingerprints `tasks.json`, IMAP (`STATUS UIDVALIDITY UIDNEXT`),
  CalDAV (`PROPFIND getctag/getetag`), HubSpot (`limit=1` descending
  `hs_lastmodifieddate`), and gateway-refreshed `source_fingerprints` in
  `state.db` (covering Slack and MCP/tool connectors). Because Hermes
  always strips Tier-1 secrets like `SLACK_BOT_TOKEN`, `SLACK_USER_TOKEN`,
  and `EMAIL_PASSWORD`
  from child subprocesses even if listed in `terminal.env_passthrough`,
  `SlackAdapter` automatically refreshes its channel-head fingerprint
  in-process on the gateway daemon thread — no `env_passthrough` entry is
  needed for `SLACK_BOT_TOKEN` or `SLACK_USER_TOKEN`. For non-Tier-1 remote secrets
  (`PROACTIVITY_CALDAV_PASSWORD`, `PROACTIVITY_IMAP_PASSWORD`,
  `HUBSPOT_ACCESS_TOKEN`), add them to `terminal.env_passthrough` in
  `~/.hermes/config.yaml` on multi-profile setups (run
  `/proactivity status` to see exact variable names, per-source urgent
  coverage, and estimated calls per look).
- **Timezone (`timezone`):** Optional IANA zone name (e.g.
  `"America/Chicago"`). Defaults to the host's local timezone for
  interpreting date-only due dates (`YYYY-MM-DD`), all-day `VALUE=DATE`
  calendar events, and floating times in look-ahead windows, and pins
  the plugin's Hermes cron jobs to that timezone when set.

## Steering it in conversation

- `/proactivity status`, `/proactivity pending`, `/proactivity decide`
- `/proactivity approve <id>`, `/proactivity decline <id>`, `/proactivity deadline <id> <YYYY-MM-DD|off>`
- `/proactivity log [today|week]`, `/proactivity permits`
- `/proactivity feedback <delivered_id> <handled|not_useful|useful|never> [topic]`
- `/proactivity undo [id]`, `/proactivity autotune <soft|ask|off>`
- `/proactivity goal <text>`, `/proactivity ungoal <text>`
- `/proactivity never <topic>`, `/proactivity tell <topic>`
- `/proactivity permit <category>`, `/proactivity unpermit <category>`
- `/proactivity more`, `/proactivity less`, `/proactivity off`, `/proactivity quiet <HH:MM-HH:MM|off>`
- `/proactivity pause <YYYY-MM-DD>`, `/proactivity resume`

The same changes are available to the agent as tools, so saying "stop
telling me about X" or "you can book holds without asking" in normal
chat updates `PROACTIVITY.md` in the same turn.

## Development

Standard library only. Run the tests from the repo root:

```bash
python3 -m unittest discover -s tests -t .
```

371 tests, all passing. The suite covers dedupe and watermark
advance, both gates, pending action resume and atomic claims, all five
native adapters (tasks, CalDAV, IMAP, Slack, HubSpot) plus MCP/tool
connectors, look-ahead, urgent monitoring, volume dial and quiet hours,
prepared-work artifacts and previews, `save_memory`, delivery routing
and retry, a registration smoke test against a fake Hermes context, and
regression suites (`tests/test_review_fixes.py`, `tests/test_v2_features.py`,
`tests/test_connectors.py`, `tests/test_issue_50.py`,
`tests/test_muse_parity_wave.py`, `tests/test_slack_buttons.py`,
`tests/test_slack_all_channels.py`) including threaded
state access, `HERMES_HOME` isolation, and Hermes-style package import
loading.

Design notes and the assumptions made where the Hermes plugin surface
is underdocumented live in `DECISIONS.md`. For adding new sources (via
MCP, native Hermes plugin tools, or a custom Python `SourceAdapter`),
see `docs/connectors.md`.
