"""Delivery router: chat, gateway channel, or both.

A transport is any callable taking (text, channel) and raising on
failure. The Hermes-backed transport uses ctx.post_message captured at
plugin registration. Channel delivery passes the configured channel
name as a keyword when the runtime accepts it and falls back to a plain
post otherwise; see DECISIONS.md for the assumption behind that.

Delivery gets exactly one retry. After that the message is not recorded
as delivered and waits for the next look, per the design's failure
behavior.
"""

from __future__ import annotations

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
            try:
                ctx.post_message(text, channel=channel)
                return
            except TypeError:
                pass  # runtime does not accept a channel kwarg; post plainly
        ctx.post_message(text)
    return send


class DeliveryRouter:
    def __init__(self, transport: Transport, route: str = "chat",
                 channel: str = "", dry_run: bool = False):
        self.transport = transport
        self.route = route
        self.channel = channel or None
        self.dry_run = dry_run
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
        for _attempt in range(2):
            try:
                self.transport(text, target)
                return True
            except Exception:
                continue
        return False
