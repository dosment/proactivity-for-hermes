"""Delivery router: chat, gateway channel, or both.

A transport is any callable taking (text, channel) and raising on
failure. The Hermes-backed transport uses ctx.post_message captured at
plugin registration. Per the Hermes plugin docs (checked 2026-12-14),
post_message(text) takes no channel argument, posts only into the
conversation bound to the calling code, and never raises: a refused
post returns a handle with ok=False (for example no_conversation in a
cron run). The transport therefore checks the handle and raises on
refusal, so a lost message is never recorded as delivered. Scheduled
looks do not use this path at all; they return their text as the cron
job's final response (see triggers.py and look.py). Channel delivery
for scheduled looks is the cron job's deliver target.

Delivery gets exactly one retry. After that the message is not recorded
as delivered and waits for the next look, per the design's failure
behavior.

Note: because live-chat delivery goes through ctx.post_message, Hermes
reports this plugin as in-process only; it cannot run under
plugins.isolation: host (issue #24). Scheduled looks are unaffected:
they deliver through the cron job's final response and target.
"""

from __future__ import annotations

import time
from typing import Callable, Optional

Transport = Callable[[str, Optional[str]], None]


class RecordingTransport:
    """Transport that records instead of sending. Used by dry-run mode
    and by tests."""

    def __init__(self):
        self.sent: list[tuple[str, Optional[str]]] = []

    def __call__(self, text: str, channel: Optional[str] = None) -> None:
        self.sent.append((text, channel))


def hermes_transport(ctx) -> Transport:
    """Build a transport on top of the Hermes plugin context."""
    def send(text: str, channel: Optional[str] = None) -> None:
        if channel:
            raise RuntimeError(
                "ctx.post_message cannot target a channel; scheduled "
                "looks deliver to a channel through the cron job's "
                "deliver target instead")
        handle = ctx.post_message(text)
        if handle is not None and getattr(handle, "ok", True) is False:
            raise RuntimeError(
                f"post_message refused: {getattr(handle, 'error', 'unknown')}")
    return send


class DeliveryRouter:
    def __init__(self, transport: Transport, route: str = "chat",
                 channel: str = "", dry_run: bool = False,
                 on_error: Optional[Callable[[str], None]] = None):
        self.transport = transport
        self.route = route
        self.channel = channel or None
        self.dry_run = dry_run
        # Optional sink for transport failures (the runtime wires this
        # to the run log; issue #25: failures were swallowed silently).
        self.on_error = on_error
        # In dry-run mode everything is recorded here and nothing is sent.
        self.dry_run_log: list[tuple[str, Optional[str]]] = []

    def _targets(self) -> list[Optional[str]]:
        if self.route == "channel":
            return [self.channel]
        if self.route == "both":
            return [None, self.channel]
        return [None]  # chat

    def deliver(self, text: str) -> bool:
        """Deliver to every configured target. Returns True only when
        every target accepted the message (after one retry each)."""
        ok = True
        for target in self._targets():
            if self.dry_run:
                self.dry_run_log.append((text, target))
                continue
            if not self._send_with_retry(text, target):
                ok = False
        return ok

    def _send_with_retry(self, text: str,
                         target: Optional[str]) -> bool:
        for attempt in range(2):
            try:
                self.transport(text, target)
                return True
            except Exception as exc:
                if self.on_error is not None:
                    self.on_error(
                        f"delivery to {target or 'chat'} failed "
                        f"(attempt {attempt + 1}): {exc}")
                if attempt == 0:
                    time.sleep(0.05)  # brief backoff before the one retry
        return False
