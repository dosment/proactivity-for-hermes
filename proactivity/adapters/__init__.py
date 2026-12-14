"""Adapter registry: build the enabled adapters from install config."""

from __future__ import annotations

from pathlib import Path

from ..config import Config
from .base import Item, SourceAdapter, SourceUnavailable
from .calendar_caldav import CalendarAdapter
from .email_imap import EmailAdapter
from .mcp_adapter import McpAdapter, ToolAdapter
from .tasks_local import TasksAdapter

__all__ = [
    "Item",
    "SourceAdapter",
    "SourceUnavailable",
    "TasksAdapter",
    "EmailAdapter",
    "CalendarAdapter",
    "McpAdapter",
    "ToolAdapter",
    "build_adapters",
]


def build_adapters(config: Config, ctx=None) -> dict[str, SourceAdapter]:
    """The local tasks adapter is always on. Calendar (CalDAV), email
    (IMAP), MCP sources (type='mcp' or 'server' set), and Hermes plugin
    tool sources (type='tool') join it when configured under
    adapters.<name> in config.json (issue #40)."""
    tz = config.timezone or None
    adapters: dict[str, SourceAdapter] = {
        "tasks": TasksAdapter(config.tasks_path, tz=tz),
    }
    for name, settings in (config.adapters or {}).items():
        if not settings or not isinstance(settings, dict):
            continue
        adapter_type = str(settings.get("type", "")).strip().lower()
        if adapter_type == "mcp" or (not adapter_type and "server" in settings):
            adapters[name] = McpAdapter(name, settings, ctx=ctx)
        elif adapter_type == "tool" or (
                not adapter_type and "list_tool" in settings):
            adapters[name] = ToolAdapter(name, settings, ctx=ctx)
        elif name == "calendar" or adapter_type == "caldav":
            cal_cfg = dict(settings)
            if tz and "timezone" not in cal_cfg:
                cal_cfg["timezone"] = tz
            adapters[name] = CalendarAdapter(cal_cfg)
        elif name == "email" or adapter_type == "imap":
            adapters[name] = EmailAdapter(settings)
    return adapters
