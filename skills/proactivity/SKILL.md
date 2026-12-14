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
   (`morning`, `afternoon`, `evening`, or `lookback`). Keep the
   `brief_id` it returns.
2. Judge the briefed items against the preferences in the brief.
3. Call `proactivity_submit_candidates` with the same window, the
   `brief_id`, and your candidates. The plugin verifies every candidate
   against its source before delivering and applies the permissions
   gate to any action. In a scheduled (cron) look, pass
   `delivery_mode` as `final_response`:
   - If the report has `execute_actions`, run each one with your own
     tools, call `proactivity_resolve_pending` with decision `done` (or
     `failed` if execution fails) for each id, and then call
     `proactivity_finalize_report` with the report's `report_id`. Make
     your final response exactly the finalized report's `final_response`
     field, verbatim.
   - Otherwise, make your final response exactly the submit report's
     `final_response` field, verbatim (`[SILENT]` means send nothing).
   In a live conversation the plugin delivers directly; do not repeat
   the message yourself.
4. If the brief has no items, or nothing survives your judgment, submit
   an empty candidate list. Silence is a valid outcome.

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
- Respect `never_about` absolutely. The plugin also enforces it in
  code, but do not propose those candidates in the first place.
- Respect the `windows` notes in the brief: they record when the user
  wants messages to arrive.
- Prefer one strong candidate over three weak ones. No filler, no
  restating what the user already knows, no summaries of unchanged
  state.
- Prepare work up to the point of a decision: draft the reply, assemble
  the numbers, stage the change. Do not cross into execution for
  anything consequential; propose it as an action instead.

## Look-backs

A look-back brief lists finished conversations by `session_id`. They
are not source items: read each conversation with `session_search`
(pass the session id) before judging it, and review it for
carry-forwards: open loops, promises either side made, decisions left
hanging, and things worth watching. Most conversations produce none.

Look-back candidates cite the conversation in the `session_id` field
and carry no `evidence`. They are delivered as conversation notes.
They are not source-verified, so phrase them as what the conversation
said, never as freshly checked facts.

## Candidate schema

Each candidate is a JSON object:

```json
{
  "kind": "information",
  "summary": "One plain sentence the user will read.",
  "detail": "Optional supporting detail.",
  "evidence": [{"source": "tasks", "source_id": "t1"}],
  "action": {"category": "file_write", "description": "What would run."}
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
    `update_task`, `draft_reply`, `reminder`, `note`.
  - Consequential (always park for the user's decision, permit list or
    not): `contact_person`, `send_message`, `spend_money`, `purchase`,
    `delete`, `sign_up`, `irreversible`.
  A category outside the vocabulary parks. If the real action is
  consequential, name the consequential category; labelling a send as
  something benign does not make it run, and the plugin parks actions
  whose description sounds consequential anyway.

## When the user decides

Parked actions appear in `proactivity_list_pending`. When the user
approves or declines one in conversation, call
`proactivity_resolve_pending` with its id and the decision. Approval
re-verifies the action's evidence first: if the underlying fact
changed or vanished, the approval is refused and the action stays
pending; relay the reason to the user rather than working around it.
On a successful approve the tool returns the action payload: execute
it with your own tools, then call again with decision `done` (or
`failed` if execution fails).

## Steering

When the user says things like "stop telling me about X", "pause until
Monday", or "you can do Y without asking", call
`proactivity_update_preferences` in the same turn (actions: `add_never`,
`add_tell`, `add_permit`, `remove_permit`, `add_window`,
`remove_window`, `pause_until`, `resume`). `pause_until` takes an ISO
date (YYYY-MM-DD); convert "Monday" to the actual date yourself.
