"""Adapter registry: build the enabled adapters from install config."""

from __future__ import annotations

from pathlib import Path

from ..config import Config, resolve_hermes_home
from .base import Item, SourceAdapter, SourceUnavailable
from .calendar_caldav import CalendarAdapter
from .email_imap import EmailAdapter
from .host_jobs import HostJobsAdapter
from .hubspot_crm import HubSpotAdapter
from .mcp_adapter import McpAdapter, ToolAdapter
from .slack_web import SlackAdapter
from .tasks_local import TasksAdapter

__all__ = [
    "Item",
    "SourceAdapter",
    "SourceUnavailable",
    "TasksAdapter",
    "EmailAdapter",
    "CalendarAdapter",
    "HostJobsAdapter",
    "SlackAdapter",
    "HubSpotAdapter",
    "McpAdapter",
    "ToolAdapter",
    "build_adapters",
]


def build_adapters(config: Config, ctx=None, state=None) -> dict[str, SourceAdapter]:
    """The local tasks adapter is always on. Calendar (CalDAV), email
    (IMAP), Slack (bot token), HubSpot (service key), MCP sources
    (type='mcp' or 'server' set), Hermes plugin tool sources
    (type='tool'), and read-only host cron jobs (host_jobs, #84) join
    when configured or when a profile `<HERMES_HOME>/cron` directory is
    present."""
    tz = config.timezone or None
    adapters: dict[str, SourceAdapter] = {
        "tasks": TasksAdapter(config.tasks_path, tz=tz),
    }
    raw_adapters = config.adapters or {}
    host_jobs_configured = "host_jobs" in raw_adapters
    host_jobs_disabled = (
        raw_adapters.get("host_jobs") is False
        or (isinstance(raw_adapters.get("host_jobs"), dict)
            and raw_adapters["host_jobs"].get("enabled") is False)
    )
    for name, settings in raw_adapters.items():
        if not settings or not isinstance(settings, dict):
            continue
        adapter_type = str(settings.get("type", "")).strip().lower()
        if name == "host_jobs" or adapter_type == "host_jobs":
            if settings.get("enabled") is False:
                continue
            default_cron = None
            if not settings.get("cron_dir"):
                home = resolve_hermes_home(ctx, config)
                if home is not None:
                    default_cron = home / "cron"
            adapters[name] = HostJobsAdapter(settings, cron_dir=default_cron)
        elif adapter_type == "mcp" or (not adapter_type and "server" in settings):
            adapters[name] = McpAdapter(name, settings, ctx=ctx, tz=tz)
        elif adapter_type == "tool" or (
                not adapter_type and "list_tool" in settings):
            adapters[name] = ToolAdapter(name, settings, ctx=ctx, tz=tz)
        elif adapter_type == "slack" or (
                not adapter_type and name == "slack"):
            adapters[name] = SlackAdapter(settings, state=state)
        elif adapter_type == "hubspot" or (
                not adapter_type and name == "hubspot"):
            hs_cfg = dict(settings)
            if tz and "timezone" not in hs_cfg:
                hs_cfg["timezone"] = tz
            adapters[name] = HubSpotAdapter(hs_cfg)
        elif name == "calendar" or adapter_type == "caldav":
            cal_cfg = dict(settings)
            if tz and "timezone" not in cal_cfg:
                cal_cfg["timezone"] = tz
            adapters[name] = CalendarAdapter(cal_cfg)
        elif name == "email" or adapter_type == "imap":
            adapters[name] = EmailAdapter(settings)
    if not host_jobs_configured and not host_jobs_disabled:
        home = resolve_hermes_home(ctx, config)
        if home is not None and (home / "cron").is_dir():
            adapters["host_jobs"] = HostJobsAdapter(cron_dir=home / "cron")
    return adapters
