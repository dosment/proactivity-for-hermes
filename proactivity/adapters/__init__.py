"""Adapter registry: build the enabled adapters from install config."""

from __future__ import annotations

from pathlib import Path

from ..config import Config
from .base import Item, SourceAdapter, SourceUnavailable
from .calendar_caldav import CalendarAdapter
from .email_imap import EmailAdapter
from .tasks_local import TasksAdapter

__all__ = [
    "Item",
    "SourceAdapter",
    "SourceUnavailable",
    "TasksAdapter",
    "EmailAdapter",
    "CalendarAdapter",
    "build_adapters",
]


def build_adapters(config: Config) -> dict[str, SourceAdapter]:
    """The local tasks adapter is always on. Calendar and email join it
    when their settings exist under adapters.<name> in config.json."""
    adapters: dict[str, SourceAdapter] = {
        "tasks": TasksAdapter(config.tasks_path),
    }
    calendar_settings = config.adapters.get("calendar")
    if calendar_settings:
        adapters["calendar"] = CalendarAdapter(calendar_settings)
    email_settings = config.adapters.get("email")
    if email_settings:
        adapters["email"] = EmailAdapter(email_settings)
    return adapters
