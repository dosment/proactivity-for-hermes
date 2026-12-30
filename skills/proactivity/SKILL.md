---
name: proactivity
description: Judgment playbook for proactivity looks: how to judge a brief, the candidate schema, the action category vocabulary, and the permissions rules.
---

# Proactivity

You are running a proactivity look for the user. A look is a quiet pass
over what changed in the user's world since the last one. Your job is
judgment only: the plugin handles polling, dedupe, verification,
permissions, and delivery. You decide what matters, prepare what can be
prepared, and leave the rest alone.

## The flow

1. Call `proactivity_collect_brief` with the window you were given
   (`morning`, `afternoon`, `evening`, `lookback`, or `urgent`). Keep
   the `brief_id` it returns. If the brief reports `paused: true` or
   `quiet_hours: true`, respond `[SILENT]` and stop.
2. Judge the briefed items against the preferences in the brief.
   **Pre-submit research & prep:** between `proactivity_collect_brief`
   and `proactivity_submit_candidates`, you may make 1 to 2 quick
   **read-only** tool calls per candidate (for example reading a full
   thread, checking a linked record, or inspecting a local file) so you
   can verify context and deliver a finished draft or briefing instead
   of a thin "you should check X" reminder. Never mutate external state
   before the permissions gate runs.
3. Call `proactivity_submit_candidates` with the same window, the
   `brief_id`, and your candidates. The plugin verifies every candidate
   against its source before delivering and applies the permissions
   gate to any action. In a scheduled (cron) look, pass
   `delivery_mode` as `final_response`:
   - For `window == "lookback"`: look-backs are silent background
     capture. If the report has `execute_actions`, run each quietly and
     call `proactivity_resolve_pending` with `done` (or `failed`), then
     always respond `[SILENT]` verbatim.
   - For scheduled or urgent looks with `execute_actions`: run each
     action with your own tools, call `proactivity_resolve_pending`
     with decision `done` (or `failed` if execution fails) for each id,
     and then call `proactivity_finalize_report` with the report's
     `report_id`.
   - If `should_deliver` is `false` (or `final_response` is `[SILENT]`),
     respond `[SILENT]` verbatim and stop.
   - If `active_chat_ready` is `true`, compose your short, natural
     message covering ONLY `outreach_items` and pass it to
     `proactivity_deliver_active_chat(report_id, message)` so it is
     injected into the most recent active chat. If it returns
     `injected: true`, respond `[SILENT]` verbatim so cron does not
     double-post; otherwise fall back to sending the message normally.
   - If `slack_buttons_ready` is `true`, compose your short, natural
     message covering ONLY `outreach_items` and pass it to
     `proactivity_deliver_slack_buttons(report_id, message)` so Slack
     attaches clickable Approve / Decline / Later buttons. If it returns
     `queued: true`, respond `[SILENT]` verbatim so cron does not
     double-post; otherwise fall back to sending the message normally.
   - Otherwise, compose a **short, natural message directly to the user
     in your own voice** covering ONLY the approved `outreach_items`
     (see **Writing the outreach message** below).
   In a live conversation the plugin delivers directly; do not repeat
   the message yourself.
4. If the brief has no items, or nothing survives your judgment, submit
   an empty candidate list. Silence is a valid outcome. Never submit
   "all clear", "no failures", or adapter health-check filler.

## Writing the outreach message

When `should_deliver` is `true` in a scheduled or urgent look, write
like a sharp, helpful personal assistant reaching out in a direct
message — **never** like an automated log or system report:

- **Natural conversation only:** No headers (`Proactivity morning look:`),
  no numbered lists, no bullet-point dumps, no ID tags (`#1`, `Decision
  needed:`), no `(unverified)` labels, and no slash-command footers
  (`/proactivity approve ...`).
- **Short and direct:** Open immediately with what matters (skip
  generic pleasantries like "Hope you're having a great day"). Use 1 to
  3 brief, natural paragraphs that someone would actually want to read
  and reply to.
- **Strictly gated:** Cover ONLY what is in `outreach_items`. Never
  mention dropped, rejected, held, or blocked items, and never claim an
  action succeeded unless `finalize_report` confirms `type: "executed"`.
- **Natural attribution & next steps:**
  - If an item has `from_conversation: true`, mention it casually in
    passing ("From our chat earlier, ...") rather than presenting it as
    a freshly checked fact.
  - Clearly distinguish what you already handled (`executed`) from what
    needs the user's go-ahead (`decision` / `reminder`), and end
    decisions with a low-friction question ("Want me to draft that?",
    "Good to go ahead?") so they can just reply naturally.
  - If an item carries prepared work (`artifact_preview` / `artifact_path`),
    include the draft naturally inline and mention where it's saved.

## The report talks back

The submit report is not just a receipt:

- `execute_actions`: actions in categories the user permitted. The
  plugin has NOT run them and will not say they are done. Run each one
  with your own tools, then call `proactivity_resolve_pending` with
  decision `done` (or `failed` if it fails) for its id. In a scheduled
  (`final_response`) look, call `proactivity_finalize_report` with the
  report's `report_id` afterwards so the message reflects which actions
  actually succeeded. Never tell the user something is done before you
  have run it and marked it done.
- `changed`: candidates whose evidence changed while you were judging.
  Each comes with `fresh_items`, and the report's `follow_up_brief_id`
  names a one-shot brief holding those fresh items. Resubmit each
  once, rebuilt from the fresh facts, passing that brief_id; do not
  resubmit a second time.
- `rejected`: candidates refused because their evidence did not
  resolve or was missing. Do not resubmit them as-is.
- Held candidates (a source was unreachable) are kept by the plugin
  and re-verified on later looks automatically. You do not need to
  resubmit them.

## Judgment rules

- Surface what the user would want to know now: deadlines moving,
  commitments coming due, replies that unblock them, changes to things
  they are tracking, and prepared work that saves them a step.
- **Upcoming look-ahead (`brief["upcoming"]`):** Flag upcoming calendar
  events or due tasks only when there is something to do, decide, or
  prepare — never restate the calendar.
- **Goals (`brief["preferences"]["goals"]`):** Surface items that help
  or threaten an active goal. Allow at most **one** goal-driven
  suggestion per look (`prepared` or `decision`).
- **Urgent lane (`window == "urgent"`):** Apply a strict bar — deliver
  only items that need action or a decision before the next scheduled
  look. Leave non-urgent items out so the next scheduled look briefs
  them normally.
- **Recent feedback (`brief["recent_feedback"]`):** Respect recent
  `not_useful` and `handled` reactions; avoid raising similar low-value
  items again.
- **People (`brief["preferences"]["people"]`):** the user's own notes
  on who matters ("Jordan: my boss, his asks jump the queue"). Match them
  against `user_name`, `owner_name`, `mentions` and `from` on items, and
  use them to rank and phrase ("Jordan asked..."), never as evidence: a
  People note is context, not a source fact, and cannot be cited. At
  `low`, the plugin also ranks items from or about a listed person
  first within the same tier.
- **Cross-source duplicates:** an item carrying `possible_duplicate_of`
  probably describes the same event as the listed items from another
  source (a HubSpot task and the Slack thread about it). Merge them into
  ONE candidate whose `evidence` cites all of them, so a later "handled"
  covers every source. An item carrying `possibly_already_delivered_as`
  looks like something delivered in the last 48 hours: skip it unless
  it adds something new, and then say what changed. The plugin also
  merges near-identical candidates from different sources in code, but
  do not rely on it.
- **Less about (`brief["preferences"]["less_about"]`):** topics to
  deprioritise, not block. Raise items on them only when they carry a
  deadline, a decision, an action, or a goal impact; the plugin drops
  pure information on them in code below `high` and ranks the rest
  last.
- **Topics:** give every candidate a short lowercase `topic` of 2 to 3
  words ("hubspot ticket updates", "client onboarding"). Reuse a topic
  already in `recent_feedback` or `feedback_patterns` when it fits, so
  feedback groups instead of fragmenting.
- Respect `never_about` absolutely. The plugin also enforces it in
  code, but do not propose those candidates in the first place.
- Respect `level` (`low`, `normal`, `high`), `quiet_hours`, and
  `windows` notes in the brief (`low` caps candidates and drops pure
  info without an action or deadline in code).
- **Carry-forwards (`brief["carry_forwards"]`):** On scheduled looks,
  the brief may include open loops captured silently from recent
  conversations by the background look-back. Weigh them alongside fresh
  source items: if new source activity already resolved one (or it is
  no longer worth mentioning), skip it. If it still matters, include it
  by citing corroborating source `evidence` when available, or its
  `session_id` otherwise.
- Prefer one strong candidate over three weak ones. No filler, no
  restating what the user already knows, no summaries of unchanged
  state, and never submit "all clear" or "adapters are ok" status checks.
- **One thing most worth attention, or nothing:** Apply a high
  initiative bar—aim for the single highest-leverage item, finished
  draft, or unexpected cross-source connection worth interrupting for
  right now, or stay `[SILENT]`. Watch for concrete recurring chores
  you can offer to take off the user's plate.
- **Epistemic humility:** A missing record, unlogged reply, or
  unanswered offer does **not** mean the user dropped the ball—they
  may have handled it offline or quietly passed. Never ask the user to
  account for something they may have handled offline, and never nag
  repeatedly on an unanswered offer.
- **Recent live chat (`brief["recent_live_context"]`):** When present,
  check it before proposing anything. If the user just discussed,
  resolved, or explicitly deferred an item in a recent live chat, skip
  it rather than sending a redundant ping.
- **Host jobs (`source == "host_jobs"`):** Healthy runs stay silent.
  Only surface concrete automation problems—repeated failures, a job
  that stopped succeeding, or a local-delivery job repeatedly flagging
  the same unacted-on finding—and propose concrete fixes as parked
  decisions rather than dumping raw logs.
- Prepare work up to the point of a decision: draft the reply, assemble
  the numbers, stage the change. Do not cross into execution for
  anything consequential; propose it as an action instead.

## Look-backs

A look-back runs **silently in the background** — it never sends a
message to the user. Its brief lists finished conversations by
`session_id`, along with `pending_decisions` (decisions already parked).
Read each conversation with `session_search` (pass the session id)
before judging it, and review it for genuine carry-forwards: open loops,
promises either side made, decisions left hanging, and things worth
watching. Most conversations produce none.

Check `brief["pending_decisions"]` first: never duplicate an already
parked decision or create a meta-decision about one.

If the user expressed a new goal ("I want to run a 10K in May"),
propose it ONLY as a `decision` candidate ("Track this as a goal?")
with `action: {"category": "add_goal", "description": "Track goal: ..."}`
so it parks silently for approval and surfaces on the next scheduled look.

If the conversation surfaced a durable fact, decision, or preference
worth remembering across future looks (not a goal, e.g. "We chose
Vendor B for Q2" or "Alex moved to the Austin office"), propose it with
`action: {"category": "save_memory", "description": "Remember: ...", "content": "..."}`.
Only propose memories the user actually stated in the conversation; do
not propose inferences, however confident. `save_memory` parks for
approval by default (and may be opted into automatic execution via
`/proactivity permit save_memory`); once approved or permitted, write it
using Hermes's built-in `memory` tool and mark the action `done`.

Look-back candidates cite the conversation in the `session_id` field
and carry no `evidence`. Non-action carry-forwards are queued quietly
for the next scheduled look (where they are weighed against fresh source
items), and parked decisions are brought up naturally on the next
scheduled look rather than pinging immediately after every thread.
Always finish a look-back session with `[SILENT]`.

## In-turn proactivity

When answering the user in a normal live conversation (outside a
scheduled look):
- If the conversation itself surfaces an imminent deadline, open
  commitment, or state change that a later scheduled look would
  otherwise flag, follow through in the same turn within the same
  permissions rules: execute permitted benign prep now (or stage the
  draft), and ask before anything consequential.
- Record what you captured or resolved so the next scheduled look does
  not repeat it: add new commitments with `proactivity_upsert_task`,
  or mark an already-delivered item handled with
  `proactivity_feedback(delivered_id, "handled")`.

## Candidate schema

Each candidate is a JSON object:

```json
{
  "kind": "information",
  "summary": "One plain sentence the user will read.",
  "detail": "Optional supporting detail.",
  "evidence": [{"source": "tasks", "source_id": "t1"}],
  "action": {"category": "file_write", "description": "What would run."},
  "topic": "lease renewal"
}
```

- `kind`: `information` (just news), `prepared` (work you prepared,
  with an action), or `decision` (the user must choose; action optional).
- `evidence`: the briefed items this candidate rests on. Use the exact
  `source` and `source_id` from the brief. Outside a look-back, a
  candidate needs at least one evidence item, and every citation must
  resolve to a briefed item: a candidate whose citations do not
  resolve is rejected outright, so never guess an id.
- `action`: omit for pure information. `category` decides execution,
  from this fixed vocabulary only:
  - Benign: `file_write`, `calendar_hold`, `create_task`,
    `update_task`, `draft_reply`, `reminder`, `note`, `save_memory`.
  - Consequential (always park for the user's decision, permit list or
    not): `contact_person`, `send_message`, `spend_money`, `purchase`,
    `delete`, `sign_up`, `irreversible`, `add_goal`,
    `update_preference` (created by the plugin from feedback patterns;
    applied in code when the user approves).
  For `prepared` candidates (or actions carrying drafted text/briefings),
  put the full prepared content in `detail` or `action.content`: the
  plugin writes it to `<data_dir>/artifacts/<report_id>-<slug>.md` and
  includes an inline preview (~500 chars) plus the artifact path in the
  delivered message so the user receives the prepared work even on
  mobile/gateway channels, not just a one-line summary.
  A category outside the vocabulary parks. If the real action is
  consequential, name the consequential category; labelling a send as
  something benign does not make it run, and the plugin parks actions
  whose description sounds consequential anyway.

## When the user decides

How a parked decision resurfaces (never promise a ping the plugin
will not send): a decision with a deadline is reminded inside the
lookahead window; a decision with no deadline (with or without
evidence) is reminded once it is a day old and then at most once more
a week later (capped at 2 nudges so unanswered offers rest quietly
until expiry), and it never expires unreminded. If the user says they
will decide
"when it pings me", say which of those applies. If they ask for a
specific time or day ("ping me Friday", "ask me tomorrow morning"),
or neither default timing fits, convert it to an ISO date or datetime
(`YYYY-MM-DD` or `YYYY-MM-DDTHH:MM` in the user's local timezone) and
call `proactivity_resolve_pending` with `decision: "set_deadline"` and
`deadline` (pass `"off"` to clear a deadline back to the undated
cadence) instead of leaving the impression of an ad-hoc ping.

Parked actions appear in `proactivity_list_pending`. Outreach messages
intentionally omit numeric `#<id>` handles so they read naturally. When
the user replies to approve, decline, or set a deadline in conversation
(for example, "yes, go ahead" or "skip that"), call
`proactivity_list_pending` first and match their reply against the open
summaries:
- If only one pending decision clearly matches, call
  `proactivity_resolve_pending` with its id and the decision.
- If two or more pending decisions could match an ambiguous reply,
  **never guess** — ask a brief clarifying question naming the open
  options before calling `proactivity_resolve_pending`.
Approval re-verifies the action's evidence first: if the underlying fact
changed or vanished, the approval is refused and the action stays
pending; relay the reason to the user rather than working around it. If
the user already handled the issue (or approval is refused with
`evidence_stale` because the finding is gone), close the parked row
with `decision: "resolved"` instead of `decline`.
On a successful approve the tool returns the action payload: execute
it with your own tools, then call again with decision `done` (or
`failed` if execution fails).

If the user approved an action via `/proactivity approve <id>` (or
`/proactivity decide`) and says "run #<id>" — or if a look's brief lists
`approved_pending_execution` — first call `proactivity_resolve_pending`
with `decision: "claim"` to atomically move it from `approved` to
`running` (stop if the claim fails because another session already
claimed it). Execute the returned action payload with your tools, then
close it via `proactivity_resolve_pending` (`done` or `failed`).

## Steering & feedback

When the user says things like "stop telling me about X", "pause until
Monday", "be quieter", "don't message me after 9pm", "track my goal to
run a 10K by May 2027", or "you can do Y without asking", call
`proactivity_update_preferences` in the same turn (actions: `add_tell`,
`add_never`, `add_goal`, `remove_goal`, `add_permit`, `remove_permit`,
`add_window`, `remove_window`, `set_level`, `more`, `less`,
`set_quiet_hours`, `pause_until`, `resume`). `pause_until` takes an ISO
date (YYYY-MM-DD); convert "Monday" to the actual date yourself.
"Jordan is my boss" or "Morgan handles Portal access" is `add_person`
with `Name: note` (one line per person; a new note replaces the old);
"forget Morgan" is `remove_person`. "Less of X" (fewer, not never) is
`add_less`; "tune yourself less" or
"ask me before changing my preferences" is `set_auto_tune` with `ask`
or `off`.

When the user reacts to a delivered item ("already handled that", "not
useful", "more like this", "never tell me about HOA again"), call
`proactivity_activity_log` first and match against `recent_delivered`
to find the item's `delivered_id`. If only one recent item clearly
matches, call `proactivity_feedback` with that `delivered_id` and
`handled`, `not_useful`, `useful`, or `never` (the item's own topic is
used when you give none). If two or more recent delivered items could
match an ambiguous reaction, ask a brief clarifying question before
recording feedback. When they ask "what did you do this week?", call
`proactivity_activity_log`.

**Self-steering.** The plugin tunes itself from feedback patterns, in
code: when one topic collects 3 or more `not_useful` marks in 30 days,
a scheduled look adds it to `## Less about` and includes a brief tuning
notice (or, with `auto_tune: ask`, parks it as a decision).
A topic that keeps drawing `not_useful` after that is proposed for the
never list as a decision; global or blocking changes are never applied
without the user. When the user replies "undo" (or "put it back",
"no, keep showing me those") right after a tuning notice, call
`proactivity_undo_tune` (no id needed for the latest change). Do not
propose `update_preference` decisions yourself from impressions; the
plugin creates them from counted feedback.
