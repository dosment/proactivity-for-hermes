"""Clickable Slack Block Kit approval buttons for parked decisions (#91).

Architecture verified against Hermes core (`plugins/platforms/slack/adapter.py`
and `hermes_cli/plugins_context.py`):

1. **Wire on gateway connect (never in synchronous `register(ctx)`):**
   - `ctx.register_platform_handler("slack", bridge.on_platform_connect)`
     receives `(native=AsyncApp, adapter=SlackAdapter)` on the gateway event
     loop during `connect()` / `rewire_plugin_handlers()`.
   - Inside `on_platform_connect`, capture `native.client` (AsyncWebClient),
     record a live heartbeat in `state.db`, and spawn the outbox consumer
     task via `ctx.spawn_task(...)` (which requires a running event loop).
   - `ctx.register_slack_action_handler(ACTION_ID_RE, bridge.handle_action)`
     wires scoped `proact:(approve|decline|later):<id>` Block Kit button
     callbacks onto `AsyncApp.action(...)`.

2. **SQLite outbox bridge for cron looks:**
   - Cron sessions delivering via `delivery_mode="final_response"` send
     plain text and may run outside the gateway's event loop.
   - When a scheduled look has a single-action parked decision targeting a
     Slack channel *and* the gateway Slack heartbeat in `state.db` is fresh,
     the session queues the composed message via
     `proactivity_deliver_slack_buttons` and responds `[SILENT]` so cron
     does not double-post.
   - The gateway consumer posts the message with Approve / Decline / Later
     buttons and stores `(posted_channel, posted_ts)` in `slack_outbox`.
   - Non-Slack routes, multi-decision looks, or offline gateways fall back
     cleanly to plain-text `final_response`.

3. **Authorized, atomic button clicks:**
   - `handle_action` always calls `await ack()` first (within Slack's 3s
     window), validates the posted `(channel, ts)` against `slack_outbox`,
     enforces user authorization, runs `runtime.tool_resolve_pending`
     (evidence re-verification + atomic SQLite transition), updates the
     original message via `chat_update` to remove the buttons, and wakes
     the chat via `ctx.inject_message(..., origin=...)` when approved and
     `allow_gateway_injection` is enabled.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from datetime import datetime, timedelta
from typing import Any, Optional

ACTION_ID_RE = re.compile(r"^proact:(approve|decline|later):(\d+)$")
HEARTBEAT_NAME = "slack_buttons"
HEARTBEAT_TTL_SECONDS = 120.0
HEARTBEAT_REFRESH_SECONDS = 30.0
POLL_INTERVAL_SECONDS = 1.5
MAX_OUTBOX_ATTEMPTS = 3
SNOOZE_HOURS = 24
SLACK_SECTION_LIMIT = 2900


def parse_slack_target(delivery_route: str, delivery_channel: str,
                       slack_cfg: Optional[dict[str, Any]] = None,
                       *, home_channel: Optional[str] = None,
                       home_platform: Optional[str] = None
                       ) -> Optional[tuple[str, str]]:
    """Return `(channel_id, thread_ts)` when delivery targets a single
    Slack channel suitable for Block Kit button delivery, else None.

    Accepts `delivery_route="channel"` with `slack:<channel_id>`,
    `slack:<channel_id>:<thread_ts>`, or bare `slack` (resolved against
    `SLACK_HOME_CHANNEL` / `home_channel`, matching Hermes's Slack
    home-channel cron target), as well as `delivery_route="home"` when
    the install's resolved home platform is Slack.

    Returns None for non-Slack routes (`chat`, `telegram`, `discord`,
    `inbox`, etc.), `both` routes (where returning `[SILENT]` would drop
    the `origin` copy), or when `adapters.slack.buttons_enabled` is False.
    """
    cfg = slack_cfg if isinstance(slack_cfg, dict) else {}
    if cfg.get("buttons_enabled") is False:
        return None
    if delivery_route not in ("channel", "home"):
        return None
    raw = str(delivery_channel or "").strip()
    if delivery_route == "home" and not raw:
        if home_platform is not None:
            if str(home_platform).strip().lower() != "slack":
                return None
            raw = "slack"
        elif home_channel or os.environ.get("SLACK_HOME_CHANNEL"):
            raw = "slack"
        else:
            return None
    elif not raw:
        raw = str(cfg.get("button_channel") or "").strip()
        if raw and not raw.lower().startswith("slack:"):
            raw = f"slack:{raw}"
    if raw.lower() == "slack":
        resolved_home = str(
            home_channel
            or cfg.get("home_channel")
            or cfg.get("button_channel")
            or os.environ.get("SLACK_HOME_CHANNEL")
            or ""
        ).strip()
        if not resolved_home:
            return None
        if resolved_home.lower().startswith("slack:"):
            raw = resolved_home
        else:
            raw = f"slack:{resolved_home}"
    if not raw.lower().startswith("slack:"):
        return None
    rest = raw[len("slack:"):].strip()
    if not rest:
        return None
    parts = [p.strip() for p in rest.split(":") if p.strip()]
    channel_id = parts[0]
    thread_ts = parts[1] if len(parts) >= 2 else ""
    return (channel_id, thread_ts) if channel_id else None


def _split_mrkdwn_sections(text: str,
                           limit: int = SLACK_SECTION_LIMIT) -> list[dict]:
    cleaned = str(text or "").strip()
    if not cleaned:
        return []
    blocks: list[dict] = []
    remaining = cleaned
    while remaining:
        if len(remaining) <= limit:
            chunk = remaining
            remaining = ""
        else:
            cut = remaining.rfind("\n", 0, limit)
            if cut < limit // 2:
                cut = remaining.rfind(" ", 0, limit)
            if cut < limit // 2:
                cut = limit
            chunk = remaining[:cut].rstrip()
            remaining = remaining[cut:].lstrip()
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": chunk},
        })
    return blocks


def build_decision_blocks(message_text: str, pending_id: int) -> list[dict]:
    """Build Slack Block Kit blocks: natural outreach text + one-click
    Approve / Decline / Later button row."""
    blocks = _split_mrkdwn_sections(message_text)
    blocks.append({
        "type": "actions",
        "block_id": f"proact_actions_{int(pending_id)}",
        "elements": [
            {
                "type": "button",
                "text": {"type": "plain_text", "text": "Approve"},
                "style": "primary",
                "action_id": f"proact:approve:{int(pending_id)}",
                "value": str(int(pending_id)),
            },
            {
                "type": "button",
                "text": {"type": "plain_text", "text": "Decline"},
                "style": "danger",
                "action_id": f"proact:decline:{int(pending_id)}",
                "value": str(int(pending_id)),
            },
            {
                "type": "button",
                "text": {"type": "plain_text", "text": "Later"},
                "action_id": f"proact:later:{int(pending_id)}",
                "value": str(int(pending_id)),
            },
        ],
    })
    return blocks


def build_resolved_blocks(message_text: str, status_line: str) -> list[dict]:
    """Rebuild the Slack message after resolution: keep the original text,
    remove the interactive buttons, and show the outcome in a context line."""
    blocks = _split_mrkdwn_sections(message_text)
    blocks.append({
        "type": "context",
        "elements": [{"type": "mrkdwn", "text": status_line}],
    })
    return blocks


def single_decision_pending_id(outreach_items: list[dict]) -> Optional[int]:
    """Return the single pending_id when outreach_items has exactly one
    actionable parked decision/reminder, else None."""
    decision_items = [
        item for item in (outreach_items or [])
        if isinstance(item, dict)
        and item.get("type") in ("decision", "reminder")
    ]
    if len(decision_items) != 1:
        return None
    pid = decision_items[0].get("pending_id")
    if pid is None:
        return None
    try:
        return int(pid)
    except (TypeError, ValueError):
        return None


def report_decision_pending_id(stored_report: Optional[dict]) -> Optional[int]:
    """Extract the single decision pending_id from a persisted report row."""
    if not stored_report:
        return None
    items = []
    for entry in stored_report.get("entries", []):
        if isinstance(entry, dict) and isinstance(entry.get("item"), dict):
            items.append(entry["item"])
    return single_decision_pending_id(items)


def _normalize_user_set(raw: Any) -> set[str]:
    if raw is None:
        return set()
    if isinstance(raw, str):
        return {p.strip() for p in raw.split(",") if p.strip()}
    if isinstance(raw, (list, tuple, set, frozenset)):
        return {str(p).strip() for p in raw if str(p).strip()}
    return set()


class SlackButtonBridge:
    """Connects Hermes's live Slack gateway adapter to proactivity's
    SQLite outbox and atomic pending-action resolution."""

    def __init__(self, runtime, *,
                 poll_interval: float = POLL_INTERVAL_SECONDS,
                 heartbeat_ttl: float = HEARTBEAT_TTL_SECONDS):
        self.runtime = runtime
        self.poll_interval = float(poll_interval)
        self.heartbeat_ttl = float(heartbeat_ttl)
        self._client: Any = None
        self._adapter_ref: Any = None
        self._consumer_task: Any = None
        self._closed = False

    # -- availability & target helpers ---------------------------------------

    def resolve_target(self) -> Optional[tuple[str, str]]:
        from .config import (resolve_home_channel_chat_id,
                             resolve_home_channel_platform)
        slack_cfg = (self.runtime.config.adapters or {}).get("slack")
        route = self.runtime.config.delivery_route
        channel = self.runtime.config.delivery_channel
        home_platform: Optional[str] = None
        home_channel: Optional[str] = None
        if route == "home" and not str(channel or "").strip():
            home_platform, resolved_cid = resolve_home_channel_platform(
                self.runtime.config, ctx=self.runtime.ctx)
            if home_platform == "slack":
                home_channel = resolved_cid
        elif str(channel or "").strip().lower() == "slack":
            home_channel = resolve_home_channel_chat_id(
                "slack", self.runtime.config, ctx=self.runtime.ctx) or None
        return parse_slack_target(
            route,
            channel,
            slack_cfg=slack_cfg,
            home_channel=home_channel,
            home_platform=home_platform,
        )

    def is_transport_fresh(self, now: Optional[float] = None) -> bool:
        hb = self.runtime.state.get_transport_heartbeat(HEARTBEAT_NAME)
        if hb is None:
            return False
        now_ts = time.time() if now is None else float(now)
        return (now_ts - float(hb["updated_ts"])) <= self.heartbeat_ttl

    def eligible_pending_id(self, report_payload: dict) -> Optional[int]:
        if not report_payload.get("should_deliver"):
            return None
        if report_payload.get("execute_actions"):
            return None
        if self.resolve_target() is None:
            return None
        if not self.is_transport_fresh():
            return None
        return single_decision_pending_id(
            report_payload.get("outreach_items") or [])

    def status_summary(self) -> dict[str, Any]:
        target = self.resolve_target()
        return {
            "connected": self.is_transport_fresh(),
            "target": (f"{target[0]}:{target[1]}" if target and target[1]
                       else (target[0] if target else None)),
            "queued": len(self.runtime.state.list_slack_outbox("queued")),
        }

    # -- gateway connect & async outbox consumer -----------------------------

    def on_platform_connect(self, native: Any, adapter: Any = None) -> None:
        """Registered via `ctx.register_platform_handler("slack", ...)`.

        Runs on the gateway event loop during `SlackAdapter.connect()` or
        `rewire_plugin_handlers()`. Captures the live `AsyncWebClient`,
        records a fresh heartbeat, and spawns the outbox consumer task.
        """
        self._closed = False
        self._client = getattr(native, "client", None)
        self._adapter_ref = adapter
        if self._client is None:
            self.runtime.state.log(
                "warning", "slack_buttons_no_client",
                "Slack platform handler connected without native.client")
            return
        self.runtime.state.set_transport_heartbeat(
            HEARTBEAT_NAME, {"connected": True})
        if self._consumer_task is not None and not self._consumer_task.done():
            return
        ctx = self.runtime.ctx
        spawn_fn = getattr(ctx, "spawn_task", None) if ctx is not None else None
        if callable(spawn_fn):
            try:
                self._consumer_task = spawn_fn(
                    self.consume_loop(), name="proactivity:slack-outbox")
                return
            except RuntimeError as exc:
                # Guard against a host calling connect/rewire off-loop.
                self.runtime.state.log(
                    "warning", "slack_buttons_spawn_deferred", str(exc))
            except Exception as exc:
                self.runtime.state.log(
                    "warning", "slack_buttons_spawn_failed", str(exc))
                return
        try:
            loop = asyncio.get_running_loop()
            self._consumer_task = loop.create_task(
                self.consume_loop(), name="proactivity:slack-outbox")
        except RuntimeError:
            pass

    async def flush_once(self) -> int:
        """Send all currently queued Slack outbox rows. Returns sent count."""
        if self._client is None:
            return 0
        sent = 0
        while not self._closed:
            row = self.runtime.state.claim_next_slack_outbox(
                max_attempts=MAX_OUTBOX_ATTEMPTS)
            if row is None:
                break
            kwargs: dict[str, Any] = {
                "channel": row["channel_id"],
                "text": row["message_text"],
                "blocks": build_decision_blocks(
                    row["message_text"], int(row["pending_id"])),
            }
            if row.get("thread_ts"):
                kwargs["thread_ts"] = row["thread_ts"]
            try:
                resp = await self._client.chat_postMessage(**kwargs)
                posted_ts = str((resp or {}).get("ts") or "")
                posted_ch = str((resp or {}).get("channel")
                                or row["channel_id"])
                if not posted_ts:
                    raise RuntimeError("Slack chat_postMessage returned no ts")
                self.runtime.state.mark_slack_outbox_sent(
                    int(row["id"]), posted_ch, posted_ts)
                sent += 1
            except Exception as exc:
                self.runtime.state.mark_slack_outbox_failed(
                    int(row["id"]), str(exc),
                    max_attempts=MAX_OUTBOX_ATTEMPTS)
                self.runtime.state.log(
                    "warning", "slack_outbox_send_failed",
                    f"outbox #{row['id']}: {exc}")
                break
        return sent

    async def consume_loop(self) -> None:
        last_hb = 0.0
        try:
            while not self._closed:
                now = time.time()
                if now - last_hb >= HEARTBEAT_REFRESH_SECONDS:
                    self.runtime.state.set_transport_heartbeat(
                        HEARTBEAT_NAME, {"connected": True}, now=now)
                    last_hb = now
                try:
                    await self.flush_once()
                except Exception as exc:
                    self.runtime.state.log(
                        "warning", "slack_outbox_loop_error", str(exc))
                await asyncio.sleep(self.poll_interval)
        except asyncio.CancelledError:
            raise
        finally:
            try:
                self.runtime.state.clear_transport_heartbeat(HEARTBEAT_NAME)
            except Exception:
                pass

    def close(self) -> None:
        self._closed = True
        task = self._consumer_task
        self._consumer_task = None
        if task is not None and not task.done():
            try:
                task.cancel()
            except Exception:
                pass
        try:
            self.runtime.state.clear_transport_heartbeat(HEARTBEAT_NAME)
        except Exception:
            pass

    # -- authorization & button click handling -------------------------------

    def _allowed_users(self) -> set[str]:
        slack_cfg = (self.runtime.config.adapters or {}).get("slack") or {}
        allowed = set()
        if isinstance(slack_cfg, dict):
            allowed |= _normalize_user_set(slack_cfg.get("owner_user_id"))
            allowed |= _normalize_user_set(slack_cfg.get("allowed_users"))
        allowed |= _normalize_user_set(os.environ.get("SLACK_ALLOWED_USERS"))
        if self._adapter_ref is not None:
            allowed |= _normalize_user_set(
                getattr(self._adapter_ref, "allowed_users", None))
        return allowed

    def is_user_authorized(self, user_id: str,
                           body: Optional[dict] = None) -> bool:
        uid = str(user_id or "").strip()
        if not uid:
            return False
        user_obj = (body or {}).get("user") or {}
        if isinstance(user_obj, dict) and user_obj.get("is_bot"):
            return False
        allowed = self._allowed_users()
        if allowed and uid not in allowed:
            return False
        return True

    def _extract_scope_id(self, body: Optional[dict], channel_id: str) -> str:
        if isinstance(body, dict):
            team_obj = body.get("team")
            if isinstance(team_obj, dict) and team_obj.get("id"):
                return str(team_obj["id"]).strip()
            if body.get("team_id"):
                return str(body["team_id"]).strip()
            user_obj = body.get("user")
            if isinstance(user_obj, dict) and user_obj.get("team_id"):
                return str(user_obj["team_id"]).strip()
        if self._adapter_ref is not None and channel_id:
            resolver = getattr(self._adapter_ref, "scope_id_for_chat", None)
            if callable(resolver):
                try:
                    resolved = resolver(channel_id)
                except Exception:
                    resolved = None
                if resolved:
                    return str(resolved).strip()
        return ""

    def _is_dm_channel(self, channel_id: str,
                       body: Optional[dict] = None) -> bool:
        if channel_id.startswith("D"):
            return True
        if isinstance(body, dict):
            ch = body.get("channel")
            if isinstance(ch, dict):
                if ch.get("is_im") or ch.get("is_mpim"):
                    return True
                if str(ch.get("type") or "").lower() in ("im", "mpim"):
                    return True
        return False

    def _build_origin(self, channel_id: str, user_id: str,
                      thread_ts: str = "",
                      scope_id: str = "",
                      is_dm: Optional[bool] = None) -> dict[str, Any]:
        dm = channel_id.startswith("D") if is_dm is None else bool(is_dm)
        origin: dict[str, Any] = {
            "platform": "slack",
            "chat_id": channel_id,
            "chat_type": "dm" if dm else "group",
            "user_id": user_id,
        }
        if scope_id:
            origin["scope_id"] = scope_id
        if thread_ts:
            origin["thread_id"] = thread_ts
        return origin

    def _try_inject_execution(self, pending_id: int, summary: str,
                              origin: dict[str, Any]) -> bool:
        ctx = self.runtime.ctx
        inject_fn = getattr(ctx, "inject_message", None) \
            if ctx is not None else None
        if not callable(inject_fn):
            return False
        prompt = (
            f"Execute approved proactivity action #{pending_id} "
            f"({summary}): first call proactivity_resolve_pending("
            f"id={pending_id}, decision='claim') to claim it atomically "
            f"(stop if the claim fails because another session already "
            f"claimed it), run the returned action payload with your tools, "
            f"then call proactivity_resolve_pending(id={pending_id}, "
            f"decision='done') (or 'failed' if execution fails)."
        )
        try:
            return bool(inject_fn(prompt, origin=origin))
        except TypeError:
            try:
                return bool(inject_fn(prompt))
            except Exception as exc:
                self.runtime.state.log(
                    "warning", "slack_button_inject_failed",
                    f"#{pending_id}: {exc}")
                return False
        except Exception as exc:
            self.runtime.state.log(
                "warning", "slack_button_inject_failed",
                f"#{pending_id}: {exc}")
            return False

    async def _update_message(self, channel_id: str, message_ts: str,
                              original_text: str, status_line: str) -> bool:
        if self._client is None:
            return False
        try:
            await self._client.chat_update(
                channel=channel_id,
                ts=message_ts,
                text=f"{original_text}\n\n{status_line}",
                blocks=build_resolved_blocks(original_text, status_line),
            )
            return True
        except Exception as exc:
            self.runtime.state.log(
                "warning", "slack_button_update_failed",
                f"{channel_id}/{message_ts}: {exc}")
            return False

    async def handle_action(self, ack, body: dict, action: dict) -> dict:
        """Slack Block Kit button callback registered via
        `ctx.register_slack_action_handler(ACTION_ID_RE, bridge.handle_action)`."""
        # Always ack immediately so Slack never times out or retries.
        try:
            await ack()
        except Exception:
            pass

        action_id = str((action or {}).get("action_id") or "")
        match = ACTION_ID_RE.match(action_id)
        if not match:
            return {"ok": False, "error": "unrecognized_action"}
        verb = match.group(1)
        pending_id = int(match.group(2))

        user_obj = (body or {}).get("user") or {}
        user_id = str(user_obj.get("id") or "")
        channel_obj = (body or {}).get("channel") or {}
        container = (body or {}).get("container") or {}
        message_obj = (body or {}).get("message") or {}
        channel_id = str(
            channel_obj.get("id") or container.get("channel_id") or "")
        message_ts = str(
            message_obj.get("ts") or container.get("message_ts") or "")
        thread_ts = str(
            message_obj.get("thread_ts") or container.get("thread_ts") or "")

        outbox = self.runtime.state.find_slack_outbox_by_message(
            channel_id, message_ts, pending_id=pending_id)
        if outbox is None:
            self.runtime.state.log(
                "warning", "slack_button_unknown_message",
                f"verb={verb} pending=#{pending_id} ch={channel_id} ts={message_ts}")
            return {"ok": False, "error": "unknown_message"}

        if not self.is_user_authorized(user_id, body):
            self.runtime.state.log(
                "warning", "slack_button_unauthorized",
                f"user={user_id!r} verb={verb} pending=#{pending_id}")
            return {"ok": False, "error": "unauthorized"}

        original_text = outbox["message_text"]
        actor = f"<@{user_id}>"
        outbox_id = int(outbox["id"])

        if verb == "approve":
            res = json.loads(self.runtime.tool_resolve_pending(
                {"id": pending_id, "decision": "approve"}))
            if "error" in res:
                if res.get("evidence_stale"):
                    note = (
                        f"_Could not approve ({actor}): {res['error']}_"
                    )
                    await self._update_message(
                        channel_id, message_ts, original_text, note)
                    return {"ok": False, "error": res["error"],
                            "evidence_stale": True}
                # Already resolved (e.g., double-click or resolved in chat).
                cur = str(res.get("status") or "resolved")
                await self._update_message(
                    channel_id, message_ts, original_text,
                    f"_Already {cur}._")
                return {"ok": False, "already_resolved": True, "status": cur}

            entry = self.runtime.state.get_pending(pending_id)
            summary = entry["summary"] if entry else f"action #{pending_id}"
            self.runtime.state.mark_slack_outbox_resolved(
                outbox_id, "approve", user_id)
            if res.get("status") == "done":
                status_line = (
                    f"*Approved & applied* by {actor} "
                    f"({res.get('applied')}: {res.get('value')!r})."
                )
                await self._update_message(
                    channel_id, message_ts, original_text, status_line)
                return {"ok": True, "action": "approve", "status": "done"}

            scope_id = self._extract_scope_id(body, channel_id)
            is_dm = self._is_dm_channel(channel_id, body)
            origin = self._build_origin(
                channel_id, user_id, thread_ts,
                scope_id=scope_id, is_dm=is_dm)
            injected = self._try_inject_execution(pending_id, summary, origin)
            if injected:
                status_line = f"*Approved* by {actor} — queued to run."
            else:
                status_line = (
                    f"*Approved* by {actor} — say `run #{pending_id}` in "
                    "chat to execute it (or it will surface in the next look)."
                )
            await self._update_message(
                channel_id, message_ts, original_text, status_line)
            return {"ok": True, "action": "approve", "status": "approved",
                    "injected": injected}

        if verb == "decline":
            res = json.loads(self.runtime.tool_resolve_pending(
                {"id": pending_id, "decision": "decline"}))
            if "error" in res:
                cur = str(res.get("status") or "resolved")
                await self._update_message(
                    channel_id, message_ts, original_text,
                    f"_Already {cur}._")
                return {"ok": False, "already_resolved": True, "status": cur}
            self.runtime.state.mark_slack_outbox_resolved(
                outbox_id, "decline", user_id)
            await self._update_message(
                channel_id, message_ts, original_text,
                f"*Declined* by {actor}.")
            return {"ok": True, "action": "decline", "status": "declined"}

        # verb == "later": snooze 24h via explicit pending deadline.
        tz = self.runtime.config.resolve_timezone()
        snooze_dt = datetime.now(tz) + timedelta(hours=SNOOZE_HOURS)
        deadline_iso = snooze_dt.strftime("%Y-%m-%dT%H:%M")
        res = json.loads(self.runtime.tool_resolve_pending({
            "id": pending_id,
            "decision": "set_deadline",
            "deadline": deadline_iso,
        }))
        if "error" in res:
            cur = str(res.get("status") or "resolved")
            await self._update_message(
                channel_id, message_ts, original_text, f"_Already {cur}._")
            return {"ok": False, "already_resolved": True, "status": cur}
        self.runtime.state.mark_slack_outbox_resolved(
            outbox_id, "later", user_id)
        await self._update_message(
            channel_id, message_ts, original_text,
            f"*Snoozed* by {actor} — I'll check back around "
            f"{snooze_dt.strftime('%a %H:%M')}.")
        return {"ok": True, "action": "later", "status": "pending",
                "deadline": deadline_iso}
