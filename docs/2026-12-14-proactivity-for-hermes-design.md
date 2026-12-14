# proactivity-for-hermes: Design

Date: 2026-12-14
Status: Draft for Dan's sign-off
Repo: `proactivity-for-hermes` (GitHub, private, created after this design is approved)

## Goal

A plugin for Hermes Agent (Nous Research) that mirrors Muse's proactivity as closely as the Hermes plugin system allows, built to install on any Hermes instance, not just one person's setup.

The four behaviors being mirrored:

1. **Scheduled looks.** Morning, afternoon, and evening passes over what changed in the user's world.
2. **Quiet look-back.** After a conversation goes quiet, a delayed pass reviews it for carry-forwards: open loops, promises, things worth watching.
3. **Check against now.** Nothing reaches the user until it has been re-verified against its source at delivery time. Stale items are rebuilt or dropped silently.
4. **Preferences and permissions.** A plain-language record of what the user wants surfaced, what they never want surfaced, delivery windows, and what the agent may do without asking.

## Decisions locked during design

- **Scope:** full mirror, all four behaviors above.
- **Audience:** host-agnostic. The plugin defines its own interfaces and ships reference backends; each install wires up its own accounts and channels.
- **Delivery:** both routes, configurable per install: the chat the user talks to Hermes in, and Hermes gateway channels (Telegram, Discord, Slack, WhatsApp, Signal, email).
- **Autonomy:** mirror Muse. The agent prepares work up to the point of a decision, asks before anything consequential (contacting people, spending money, deleting, signing up), and acts without asking only in categories the user has explicitly permitted.
- **Sources:** adapters bundled for calendar, email, and tasks, behind one common interface.
- **Approach:** hybrid. Code owns the deterministic skeleton (triggers, state, dedupe, gates, delivery). The model owns judgment inside each look (what matters, what to prepare, what to leave alone).

## Architecture

Standard Hermes plugin layout: `plugin.yaml` plus `__init__.py` with `register(ctx)` at the repo root, a `proactivity/` Python package, a bundled skill, and tests.

### Components

**Triggers (code).** Three cron jobs registered with Hermes' gateway scheduler (morning, afternoon, evening; times configurable). Session hooks (`on_session_end`, plus an idle timer) schedule the quiet look-back, default 30 minutes after last activity.

**Source adapters (code).** One interface: `poll(since) -> list[Item]`, where an Item carries a stable source ID, a timestamp, a kind, and a payload reference. Bundled reference backends:

- Calendar: CalDAV
- Email: IMAP
- Tasks: a local tasks store the plugin manages (JSON file), so the plugin works end to end with zero external accounts

Installs can add adapters by implementing the same interface.

**State store (code).** SQLite in the plugin data directory. Tables: seen items (dedupe keys), watermarks per adapter, delivered messages, pending actions (prepared work awaiting a user decision), and a run log. This store is what prevents repeat messages about the same item.

**Look runner (model).** Each trigger starts a fresh Hermes agent session (matching how Hermes cron already runs) with a structured brief: new items since the watermark, the preferences file, and the bundled proactivity skill. The model returns candidates in a fixed schema: kind (information, prepared work, decision), summary, evidence (source IDs), and any proposed action with its category.

**Verification gate (code).** Before delivery, each candidate's source items are re-polled. If the underlying fact changed, the candidate is dropped and the look runner is told to rebuild it once from fresh data, or it dies quietly. If the source cannot be reached, the candidate is held for the next look, not delivered unverified.

**Permissions gate (code).** Proposed actions are classified by category. Categories on the user's permit list execute and are reported as done. Consequential categories (contacting people, spending, deleting, signing up, anything irreversible) are never executed by a look; they are stored as pending actions and delivered as decisions. When the user replies, the reply is matched to the pending action and execution resumes in a normal agent session.

**Delivery router (code).** Sends the surviving output through the configured route: current chat, a named gateway channel, or both. One delivery retry on failure, then the item waits for the next look. A look with no surviving candidates delivers nothing.

**Preferences (code plus model).** `PROACTIVITY.md` in the plugin data directory, plain language sections: tell me about, never tell me about, delivery windows, permits. The plugin registers a `/proactivity` slash command and agent tools so the user can change settings conversationally ("pause until Monday", "never surface X", "you may do Y without asking") and have the file updated in the same turn. Every look reads the file fresh.

### The look cycle

1. Trigger fires (cron or look-back timer).
2. Adapters poll since their watermarks.
3. State store dedupes against seen and delivered items.
4. Look runner session judges the survivors and returns candidates.
5. Verification gate re-polls each candidate's sources.
6. Permissions gate executes permitted actions, parks consequential ones as pending.
7. Delivery router sends what survives, records it, advances watermarks.

### Failure behavior

Adapter failures, verification failures, and delivery failures are written to the run log only. They are never presented to the user as content. The next look retries from the unchanged watermark, so nothing is lost and nothing is duplicated.

## Build order

1. Skeleton: manifest, `register(ctx)`, config, SQLite state store, `/proactivity` command, preferences file handling.
2. Triggers and look runner end to end with the local tasks adapter, delivering to chat.
3. Verification and permissions gates, including pending-action resume from user replies.
4. CalDAV calendar adapter and IMAP email adapter.
5. Quiet look-back on session hooks.
6. Gateway channel delivery, README, install polish.

## Testing

- Unit tests with fake adapters covering dedupe, watermark advance, both gates, and pending-action resume.
- A dry-run mode: a look produces its full report but delivers nothing, for safe inspection on a live install.
- A live pass on a scratch Hermes install before the repo is called done.

## Open questions to resolve at build time

- Exact mechanism for a plugin to register cron jobs in the current Hermes version (the model-facing `cronjob` tool exists; whether plugins may call it directly or should write job definitions another way must be confirmed against a real install in milestone 1).
- Exact gateway delivery call for plugin-originated messages to a named channel (to confirm in milestone 6; chat delivery via the agent session is the fallback and is sufficient for milestones 1 to 5).
- Minimum Hermes version to target; set it in milestone 1 based on the hook and cron APIs actually used.

## Out of scope

- Modifying Hermes core. Plugin APIs only.
- A hosted or multi-user mode. One user per install, matching how Hermes runs.
- Replacing Hermes' own memory system. The plugin reads preferences from its own file and leaves agent memory to Hermes.
