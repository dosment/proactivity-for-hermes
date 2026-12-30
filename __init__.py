"""proactivity-for-hermes: a Hermes Agent plugin.

Wires the proactivity package into Hermes through register(ctx):
tools for the look cycle, session hooks for the quiet look-back, the
/proactivity slash command, and the bundled proactivity skill.

Hermes loads directory plugins as the package hermes_plugins.<slug>
with the plugin directory as the package location, and does not add
the plugin directory to sys.path (issue #17). Imports here are
therefore relative; the absolute fallback only serves tooling that
executes this file with the repo root already on sys.path.
"""

try:
    from .proactivity.runtime import PluginRuntime, skill_path
    from .proactivity.slack_buttons import ACTION_ID_RE
except ImportError:  # executed as a top-level module (tests, tooling)
    from proactivity.runtime import PluginRuntime, skill_path
    from proactivity.slack_buttons import ACTION_ID_RE

SKILL_DESCRIPTION = (
    "Judgment playbook for proactivity looks: how to judge a brief, "
    "the candidate schema, the action category vocabulary, and the "
    "permissions rules."
)

COMMAND_ARGS_HINT = (
    "[status|pending|decide|approve <id>|decline <id>|"
    "deadline <id> <YYYY-MM-DD|off>|log [today|week]|"
    "permits|feedback <id> <handled|not_useful|useful|never> [topic]|"
    "undo [id]|autotune <soft|ask|off>|"
    "goal <text>|ungoal <text>|never <topic>|tell <topic>|"
    "permit <category>|unpermit <category>|more|less|off|"
    "quiet <HH:MM-HH:MM|off>|pause <YYYY-MM-DD>|resume]"
)


def _tool(name, description, properties, required, handler):
    return {
        "name": name,
        "toolset": "proactivity",
        "schema": {
            "name": name,
            "description": description,
            "parameters": {
                "type": "object",
                "properties": properties,
                "required": required,
            },
        },
        "handler": handler,
    }


def register(ctx):
    runtime = PluginRuntime(ctx)

    def wrap(fn):
        def handler(params, **kwargs):
            try:
                return fn(params or {})
            except Exception as exc:  # never raise into the host
                try:
                    runtime.state.log("error", "tool_failed", str(exc))
                except Exception:
                    # The failure being reported may itself be a
                    # state-store failure; logging it must not become
                    # a second failure that escapes into Hermes
                    # (issue #1).
                    pass
                return f"proactivity tool error: {exc}"
        return handler

    tools = [
        _tool(
            "proactivity_status",
            "Report proactivity plugin status: config, adapters, "
            "permits, pause state, and pending action count.",
            {}, [], wrap(runtime.tool_status)),
        _tool(
            "proactivity_collect_brief",
            "Collect the brief for a proactivity look: changed items, "
            "upcoming events/tasks within the look-ahead window, "
            "preferences, goals, and recent feedback. Windows: morning, "
            "afternoon, evening, lookback, urgent. Returns a brief_id "
            "to pass back on submit.",
            {"window": {"type": "string"}},
            ["window"], wrap(runtime.tool_collect_brief)),
        _tool(
            "proactivity_submit_candidates",
            "Submit judged candidates for the current look. The "
            "plugin verifies each candidate against its sources, "
            "applies the permissions gate, delivers what survives, "
            "and returns a report. Candidates follow the schema in "
            "the proactivity skill.",
            {"window": {"type": "string"},
             "candidates": {"type": "array", "items": {"type": "object"}},
             "brief_id": {"type": "string"},
             "delivery_mode": {"type": "string",
                               "enum": ["router", "final_response"]}},
            ["window", "candidates"], wrap(runtime.tool_submit_candidates)),
        _tool(
            "proactivity_finalize_report",
            "Rebuild the truthful outreach_items and plain-prose "
            "final_response for a scheduled look after running its "
            "execute_actions and calling proactivity_resolve_pending "
            "(done or failed) for each id.",
            {"report_id": {"type": "string"}},
            ["report_id"], wrap(runtime.tool_finalize_report)),
        _tool(
            "proactivity_deliver_active_chat",
            "Inject a composed outreach message into the most recent active "
            "live chat when delivery_route is 'active_chat' and "
            "active_chat_ready is true. Respond [SILENT] when injected=true; "
            "fall back to plain-text final_response (home channel) otherwise.",
            {"report_id": {"type": "string"},
             "message": {"type": "string"}},
            ["report_id", "message"],
            wrap(runtime.tool_deliver_active_chat)),
        _tool(
            "proactivity_deliver_slack_buttons",
            "Queue a composed single-decision outreach message for Slack "
            "delivery with clickable Approve / Decline / Later Block Kit "
            "buttons when slack_buttons_ready is true. Respond [SILENT] "
            "when queued=true; fall back to plain-text final_response "
            "otherwise.",
            {"report_id": {"type": "string"},
             "message": {"type": "string"}},
            ["report_id", "message"],
            wrap(runtime.tool_deliver_slack_buttons)),
        _tool(
            "proactivity_list_pending",
            "List actions parked by the permissions gate. Defaults to "
            "status='pending'; pass status='approved' to inspect "
            "slash-approved actions awaiting execution.",
            {"status": {"type": "string",
                        "enum": ["pending", "approved", "running",
                                 "declined", "resolved", "done", "failed",
                                 "expired"]}},
            [], wrap(runtime.tool_list_pending)),
        _tool(
            "proactivity_resolve_pending",
            "Record the user's decision, deadline, or execution transition "
            "on a pending action: approve (re-verifies evidence, returns the "
            "action payload), claim (atomically moves approved -> running so "
            "concurrent sessions cannot execute twice), decline, resolved "
            "(closes a pending action whose underlying issue was already "
            "handled externally without executing it or recording a decline), "
            "set_deadline (stores or clears a user-requested reminder "
            "deadline on a pending row via `deadline`: ISO date/time or "
            "'off'), done, or failed. Transitions are strict and atomic: "
            "approve/decline/resolved/set_deadline from pending, claim from "
            "approved, done/failed from running or approved.",
            {"id": {"type": "integer"},
             "decision": {"type": "string",
                          "enum": ["approve", "claim", "decline", "resolved",
                                   "set_deadline", "done", "failed"]},
             "deadline": {"type": "string"}},
            ["id", "decision"], wrap(runtime.tool_resolve_pending)),
        _tool(
            "proactivity_update_preferences",
            "Update PROACTIVITY.md from conversation. Actions: "
            "add_tell, add_never, remove_never, add_less, remove_less "
            "(deprioritise a topic without blocking it), add_person / "
            "remove_person ('Name: note' on who matters), add_goal, "
            "remove_goal, add_permit, remove_permit, add_window, "
            "remove_window, set_level (off|low|normal|high), more, less, "
            "set_quiet_hours (HH:MM-HH:MM or off), set_auto_tune "
            "(soft|ask|off), pause_until (ISO date), resume.",
            {"action": {"type": "string"},
             "value": {"type": "string"}},
            ["action"], wrap(runtime.tool_update_preferences)),
        _tool(
            "proactivity_activity_log",
            "Return a plain-language timeline of what proactivity did "
            "and why (delivered items, permitted actions, decisions, "
            "dropped/held/blocked counts) plus recent_delivered rows "
            "with their delivered_id values (for proactivity_feedback) "
            "for 'today' or 'week'.",
            {"period": {"type": "string", "enum": ["today", "week"]}},
            [], wrap(runtime.tool_activity_log)),
        _tool(
            "proactivity_feedback",
            "Record user feedback on a delivered item: 'handled' "
            "(suppresses follow-ups on its evidence), 'not_useful' "
            "(counted into feedback patterns that can tune preferences), "
            "'useful' (more like this; offsets not_useful), or 'never' "
            "(adds topic to Never tell me about in one step). Topic "
            "defaults to the delivered item's own topic.",
            {"delivered_id": {"type": "integer"},
             "feedback": {"type": "string",
                          "enum": ["handled", "not_useful", "useful",
                                   "never"]},
             "topic": {"type": "string"}},
            ["delivered_id", "feedback"], wrap(runtime.tool_feedback)),
        _tool(
            "proactivity_undo_tune",
            "Reverse a preference change proactivity made from feedback "
            "patterns (or one the user approved). Call it when the user "
            "says 'undo' right after a tuning notice. Without an id, "
            "undoes the most recent active change; it is not proposed "
            "again for 30 days.",
            {"id": {"type": "integer"}},
            [], wrap(runtime.tool_undo_tune)),
        _tool(
            "proactivity_lookback_due",
            "Report how many finished sessions are due for their "
            "quiet look-back. Cheap; the look-back sweep checks this "
            "before doing any real work.",
            {}, [], wrap(runtime.tool_lookback_due)),
        _tool(
            "proactivity_urgent_fingerprint",
            "Refresh plugin-side urgent fingerprints for configured "
            "MCP/tool sources into state.db so the urgent monitor "
            "script can wake on changes.",
            {}, [], wrap(runtime.tool_urgent_fingerprint)),
        _tool(
            "proactivity_upsert_task",
            "Create or update a task in the plugin's local tasks "
            "store, the always-on source the looks poll. Pass title "
            "when creating; when updating an existing id, omitted "
            "fields (title, status, due, notes) are preserved.",
            {"title": {"type": "string"},
             "id": {"type": "string"},
             "status": {"type": "string"},
             "due": {"type": "string"},
             "notes": {"type": "string"}},
            [], wrap(runtime.tool_upsert_task)),
    ]
    for tool in tools:
        ctx.register_tool(**tool)

    ctx.register_hook("on_session_start", runtime.hook_session_start)
    ctx.register_hook("on_session_end", runtime.hook_session_end)

    try:
        ctx.register_command(
            "proactivity",
            runtime.command_proactivity,
            "Manage proactivity: status, pending, preferences, pauses.",
            args_hint=COMMAND_ARGS_HINT,
        )
    except TypeError:  # older Hermes without args_hint support
        ctx.register_command(
            "proactivity",
            runtime.command_proactivity,
            "Manage proactivity: status, pending, preferences, pauses.",
        )

    try:
        ctx.register_skill("proactivity", str(skill_path()),
                           description=SKILL_DESCRIPTION)
    except TypeError:  # older Hermes without the description argument
        try:
            ctx.register_skill("proactivity", str(skill_path()))
        except Exception as exc:
            runtime.state.log("error", "skill_registration_failed", str(exc))
    except Exception as exc:
        runtime.state.log("error", "skill_registration_failed", str(exc))

    # Inject a compact system-prompt section in ordinary live chats so
    # in-turn proactivity, steering, feedback, and pending-decision
    # replies work without manually loading the skill (issue #85).
    register_prompt_section = getattr(
        ctx, "register_system_prompt_section", None)
    if callable(register_prompt_section):
        try:
            register_prompt_section(
                "proactivity_live",
                runtime.render_system_prompt_section,
                position="after_memory",
                max_chars=1500,
            )
        except TypeError:
            try:
                register_prompt_section(
                    "proactivity_live",
                    runtime.render_system_prompt_section,
                )
            except Exception as exc:
                runtime.state.log(
                    "error", "prompt_section_registration_failed", str(exc))
        except Exception as exc:
            runtime.state.log(
                "error", "prompt_section_registration_failed", str(exc))

    # Release the SQLite connection when Hermes unloads the plugin
    # (reload, disable, profile teardown); issue #24.
    try:
        ctx.on_unload(runtime.close)
    except Exception:
        pass

    # Wire Slack Block Kit approval buttons on gateway connect (#91).
    # The async outbox consumer is spawned inside on_platform_connect (on
    # the gateway event loop), never here on the sync plugin-loader thread.
    register_platform = getattr(ctx, "register_platform_handler", None)
    if callable(register_platform):
        try:
            register_platform("slack", runtime.slack_buttons.on_platform_connect)
        except Exception as exc:
            runtime.state.log(
                "warning", "slack_platform_handler_failed", str(exc))
    register_slack_action = getattr(ctx, "register_slack_action_handler", None)
    if callable(register_slack_action):
        try:
            register_slack_action(
                ACTION_ID_RE, runtime.slack_buttons.handle_action)
        except Exception as exc:
            runtime.state.log(
                "warning", "slack_action_handler_failed", str(exc))

    runtime.start()
