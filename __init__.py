"""proactivity-for-hermes: a Hermes Agent plugin.

Wires the proactivity package into Hermes through register(ctx):
tools for the look cycle, session hooks for the quiet look-back, the
/proactivity slash command, and the bundled proactivity skill.
"""

from proactivity.runtime import PluginRuntime, skill_path

_runtime = None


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
    global _runtime
    runtime = PluginRuntime(ctx)
    _runtime = runtime

    def wrap(fn):
        def handler(params, **kwargs):
            try:
                return fn(params or {})
            except Exception as exc:  # never raise into the host
                runtime.state.log("error", "tool_failed", str(exc))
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
            "Collect the brief for a proactivity look: new or changed "
            "items from all sources since the last look, plus the "
            "user's preferences. Windows: morning, afternoon, evening, "
            "lookback.",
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
             "delivery_mode": {"type": "string",
                               "enum": ["router", "final_response"]}},
            ["window", "candidates"], wrap(runtime.tool_submit_candidates)),
        _tool(
            "proactivity_list_pending",
            "List actions parked by the permissions gate that are "
            "waiting for the user's decision.",
            {}, [], wrap(runtime.tool_list_pending)),
        _tool(
            "proactivity_resolve_pending",
            "Record the user's decision on a pending action: approve "
            "(returns the action payload for you to execute, then call "
            "again with done), decline, or done.",
            {"id": {"type": "integer"},
             "decision": {"type": "string",
                          "enum": ["approve", "decline", "done"]}},
            ["id", "decision"], wrap(runtime.tool_resolve_pending)),
        _tool(
            "proactivity_update_preferences",
            "Update PROACTIVITY.md from conversation. Actions: "
            "add_tell, add_never, add_permit, remove_permit, "
            "pause_until (value is an ISO date), resume.",
            {"action": {"type": "string"},
             "value": {"type": "string"}},
            ["action"], wrap(runtime.tool_update_preferences)),
    ]
    for tool in tools:
        ctx.register_tool(**tool)

    ctx.register_hook("on_session_start", runtime.hook_session_start)
    ctx.register_hook("on_session_end", runtime.hook_session_end)

    ctx.register_command(
        "proactivity",
        runtime.command_proactivity,
        "Manage proactivity: status, pending, preferences, pauses.",
    )

    try:
        ctx.register_skill("proactivity", str(skill_path()))
    except Exception as exc:
        runtime.state.log("error", "skill_registration_failed", str(exc))

    runtime.start()
