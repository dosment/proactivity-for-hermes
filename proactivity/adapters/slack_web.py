"""Slack source adapter over the Slack Web API, standard library only (#47).

Designed around a Slack bot token (`xoxb-...`, reusing Hermes's existing
`SLACK_BOT_TOKEN` by default). Sees channels the bot has been invited to
(and optionally DMs with the bot) — not personal coworker DMs or
uninvited channels.

Config (under `adapters.slack` in config.json):
  token_env:       env var holding the bot token (default "SLACK_BOT_TOKEN")
  channels:        list of channel IDs to watch (e.g. ["C0123456789"])
  include_threads: poll replies on active threads (default true)
  include_bot_dms: discover bot DMs via conversations.list(types=im) (default false)
  ignore_bots:     skip bot-authored messages (default true)
  ignore_user_ids: optional list of user IDs to ignore
  base_url:        API root (default "https://slack.com/api")
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Optional

from .base import Item, SourceAdapter, SourceUnavailable

_IGNORED_SUBTYPES = frozenset({
    "channel_join",
    "channel_leave",
    "channel_topic",
    "channel_purpose",
    "channel_name",
    "channel_archive",
    "channel_unarchive",
    "group_join",
    "group_leave",
    "bot_add",
    "bot_remove",
    "message_deleted",
    "tombstone",
})

_NOT_FOUND_ERRORS = frozenset({
    "message_not_found",
    "thread_not_found",
    "channel_not_found",
})


def _slack_ts_to_float(ts: Any) -> float:
    try:
        return float(str(ts).strip())
    except (ValueError, TypeError):
        return 0.0


class SlackAdapter(SourceAdapter):
    name = "slack"

    def __init__(self, settings: dict, state=None):
        self.token_env = str(settings.get("token_env", "SLACK_BOT_TOKEN"))
        self.channels = [str(c).strip() for c in (settings.get("channels") or [])
                         if str(c).strip()]
        self.include_threads = bool(settings.get("include_threads", True))
        self.include_bot_dms = bool(settings.get("include_bot_dms", False))
        self.ignore_bots = bool(settings.get("ignore_bots", True))
        self.ignore_user_ids = {
            str(u).strip() for u in (settings.get("ignore_user_ids") or [])
            if str(u).strip()
        }
        self.base_url = str(
            settings.get("base_url", "https://slack.com/api")).rstrip("/")
        self.max_pages = max(1, int(settings.get("max_pages", 10)))
        self.thread_lookback_days = float(
            settings.get("thread_lookback_days", 7.0))
        self.max_active_threads = max(
            1, int(settings.get("max_active_threads", 50)))
        self._state = state
        # In-memory active-thread fallback when instantiated without StateStore.
        self._mem_threads: dict[str, dict[str, float]] = {}
        self.last_overflow: int = 0
        # Hermes Tier-1 strips SLACK_BOT_TOKEN from child subprocesses even
        # with env_passthrough, so SlackAdapter supports in-process gateway
        # fingerprinting into state.db (#47, #50 live pass).
        self.urgent_monitor = bool(settings.get("urgent_monitor", bool(self.channels)))
        # Test seam: callable(api_method, params_dict) -> parsed JSON dict.
        self._request = settings.get("_request")
        self._user_cache: dict[str, str] = {}
        self._channel_names: dict[str, str] = {}
        self._names_failed = False
        self._names_retry_at = 0.0
        self._bot_user_id: Optional[str] = None
        self._auth_checked = False

    def _channel_label(self, channel_id: str) -> str:
        return f"#{self._channel_names[channel_id]}" \
            if self._channel_names.get(channel_id) else channel_id

    _NAME_RETRY_SECONDS = 600.0

    def _resolve_channel_names(self) -> None:
        """Best-effort conversations.info lookups (needs channels:read /
        groups:read). Cached; the first failure stops further lookups
        so status never stalls on an unreachable Slack (issue #60).
        A missing scope or bad token stops lookups for the life of the
        process; a transient error is retried after 10 minutes."""
        if self._names_failed:
            return
        if time.time() < self._names_retry_at:
            return
        for cid in self.channels:
            if cid in self._channel_names:
                continue
            try:
                data = self._api("conversations.info", {"channel": cid})
            except Exception as exc:
                from ..health import classify_error
                text = str(exc).lower()
                if classify_error(exc)[0] == "auth" \
                        or "missing_scope" in text:
                    self._names_failed = True
                else:
                    self._names_retry_at = \
                        time.time() + self._NAME_RETRY_SECONDS
                return
            name = (data.get("channel") or {}).get("name")
            self._channel_names[cid] = str(name) if name else ""

    def coverage(self, live: bool = False) -> Optional[dict]:
        if live:
            self._resolve_channel_names()
        labels = [self._channel_label(c) for c in self.channels]
        n = len(labels)
        if n:
            sees = (f"{n} channel{'s' if n != 1 else ''} the bot is in: "
                    + ", ".join(labels))
        else:
            sees = "no channels (none configured)"
        if self.include_bot_dms:
            sees += ", plus DMs with the bot"
        dms = "coworker DMs" if self.include_bot_dms else "DMs"
        return {
            "sees": sees,
            "cannot_see": (f"{dms}, channels the bot has not been invited "
                           "to (including private ones), and @mentions of "
                           "you outside the watched channels"),
        }

    def estimated_calls_per_look(self) -> str:
        n = max(1, len(self.channels))
        return f"~{n} history + replies + 1 fetch/verified item"

    def _api(self, method: str, params: Optional[dict[str, Any]] = None) -> dict:
        params = {k: v for k, v in (params or {}).items() if v is not None}
        if self._request is not None:
            try:
                data = self._request(method, params)
            except SourceUnavailable:
                raise
            except Exception as exc:
                raise SourceUnavailable(f"Slack {method} failed: {exc}") from exc
        else:
            token = os.environ.get(self.token_env)
            if not token:
                raise SourceUnavailable(
                    f"environment variable {self.token_env} is not set")
            query = urllib.parse.urlencode(params)
            url = f"{self.base_url}/{method}"
            if query:
                url = f"{url}?{query}"
            req = urllib.request.Request(url, method="GET")
            req.add_unredirected_header("Authorization", f"Bearer {token}")
            try:
                with urllib.request.urlopen(req, timeout=20) as resp:
                    raw = resp.read().decode("utf-8", errors="replace")
                data = json.loads(raw)
            except urllib.error.HTTPError as exc:
                if exc.code == 429:
                    retry = exc.headers.get("Retry-After", "?") \
                        if exc.headers else "?"
                    raise SourceUnavailable(
                        f"Slack rate limited (429, Retry-After={retry})"
                    ) from exc
                raise SourceUnavailable(
                    f"Slack HTTP {exc.code} on {method}") from exc
            except Exception as exc:
                raise SourceUnavailable(
                    f"Slack {method} request failed: {exc}") from exc

        if not isinstance(data, dict):
            raise SourceUnavailable(f"Slack {method} returned non-object")
        if not data.get("ok"):
            err = str(data.get("error") or "unknown_error")
            raise SourceUnavailable(f"Slack {method} error: {err}")
        return data

    def _ensure_bot_user_id(self) -> Optional[str]:
        if self._auth_checked:
            return self._bot_user_id
        self._auth_checked = True
        if not self.ignore_bots:
            return None
        try:
            data = self._api("auth.test")
            uid = data.get("user_id")
            if uid:
                self._bot_user_id = str(uid)
        except SourceUnavailable:
            # Non-fatal if auth.test isn't available; bot_id filtering still works.
            pass
        return self._bot_user_id

    def _resolve_user_name(self, user_id: str) -> str:
        if not user_id:
            return ""
        if user_id in self._user_cache:
            return self._user_cache[user_id]
        try:
            data = self._api("users.info", {"user": user_id})
            user_obj = data.get("user") or {}
            profile = user_obj.get("profile") or {}
            name = (
                profile.get("display_name")
                or profile.get("real_name")
                or user_obj.get("real_name")
                or user_obj.get("name")
                or user_id
            )
            self._user_cache[user_id] = str(name)
        except SourceUnavailable:
            # Degrade cleanly when users:read scope is missing.
            self._user_cache[user_id] = user_id
        return self._user_cache[user_id]

    def _should_skip(self, msg: dict) -> bool:
        if not isinstance(msg, dict) or not msg.get("ts"):
            return True
        subtype = str(msg.get("subtype") or "").strip().lower()
        if subtype in _IGNORED_SUBTYPES:
            return True
        if self.ignore_bots and (msg.get("bot_id") or subtype == "bot_message"):
            return True
        user_id = str(msg.get("user") or "")
        if user_id and user_id in self.ignore_user_ids:
            return True
        bot_uid = self._ensure_bot_user_id()
        if self.ignore_bots and bot_uid and user_id == bot_uid:
            return True
        if not str(msg.get("text") or "").strip():
            return True
        return False

    def _to_item(self, channel_id: str, msg: dict,
                 thread_ts: Optional[str] = None) -> Item:
        ts_str = str(msg["ts"])
        effective_thread = str(thread_ts) if thread_ts and str(thread_ts) != ts_str \
            else None
        source_id = (
            f"{channel_id}:{effective_thread}:{ts_str}"
            if effective_thread else f"{channel_id}:{ts_str}"
        )
        user_id = str(msg.get("user") or "")
        user_name = self._resolve_user_name(user_id) if user_id else ""
        # Use edit timestamp if message was edited so edits move past
        # watermark and change content_hash cleanly.
        edited = msg.get("edited")
        edit_ts = _slack_ts_to_float(edited.get("ts")) \
            if isinstance(edited, dict) and edited.get("ts") else 0.0
        item_ts = max(_slack_ts_to_float(ts_str), edit_ts)
        payload: dict[str, Any] = {
            "channel": channel_id,
            "ts": ts_str,
            "user": user_id,
            "user_name": user_name,
            "text": str(msg.get("text") or ""),
        }
        if effective_thread:
            payload["thread_ts"] = effective_thread
        # Issue #58: resolve <@U...> mentions so the judge can match
        # them against People notes. Stored beside the text (not in
        # it), so the content hash is unchanged.
        mention_ids = re.findall(r"<@([UW][A-Z0-9]+)(?:\|[^>]*)?>",
                                 payload["text"])
        if mention_ids:
            payload["mentions"] = [self._resolve_user_name(uid)
                                   for uid in dict.fromkeys(mention_ids)]
        return Item(
            source=self.name,
            source_id=source_id,
            timestamp=item_ts,
            kind="message",
            payload=payload,
        )

    def _target_channels(self) -> list[str]:
        chans = list(self.channels)
        if self.include_bot_dms:
            data = self._api(
                "conversations.list",
                {"types": "im", "exclude_archived": "true", "limit": 100},
            )
            for ch in data.get("channels") or []:
                cid = str(ch.get("id") or "").strip()
                if cid and cid not in chans:
                    chans.append(cid)
        return chans

    def _record_thread(self, channel_id: str, thread_ts: str,
                       activity_ts: float) -> None:
        if self._state is not None:
            self._state.record_slack_thread(
                channel_id, thread_ts, activity_ts)
        else:
            chan_map = self._mem_threads.setdefault(channel_id, {})
            prev = chan_map.get(thread_ts, 0.0)
            if activity_ts > prev:
                chan_map[thread_ts] = activity_ts

    def _list_active_threads(self, channel_id: str,
                             min_activity_ts: float) -> list[str]:
        if self._state is not None:
            return self._state.list_slack_threads(
                channel_id, min_activity_ts, limit=self.max_active_threads)
        chan_map = self._mem_threads.get(channel_id, {})
        pruned = {
            ts: act for ts, act in chan_map.items() if act >= min_activity_ts
        }
        self._mem_threads[channel_id] = pruned
        ordered = sorted(pruned.items(), key=lambda kv: kv[1], reverse=True)
        return [ts for ts, _act in ordered[:self.max_active_threads]]

    def _paginated_messages(self, method: str, base_params: dict
                            ) -> list[dict]:
        """Follow Slack's `response_metadata.next_cursor` up to
        `self.max_pages` so busy channels do not silently drop older
        messages between looks (PR #49)."""
        all_msgs: list[dict] = []
        cursor: Optional[str] = None
        for page in range(self.max_pages):
            params = dict(base_params)
            if cursor:
                params["cursor"] = cursor
            data = self._api(method, params)
            all_msgs.extend(data.get("messages") or [])
            meta = data.get("response_metadata") or {}
            next_cursor = str(meta.get("next_cursor") or "").strip()
            if not next_cursor:
                return all_msgs
            cursor = next_cursor
            if page + 1 == self.max_pages:
                self.last_overflow += 1
        return all_msgs

    def poll(self, since: float) -> list[Item]:
        self.last_overflow = 0
        items: list[Item] = []
        seen_ids: set[str] = set()
        min_thread_ts = (
            float(since) - self.thread_lookback_days * 86400.0
            if float(since) > 0.0 else 0.0
        )
        for cid in self._target_channels():
            messages = self._paginated_messages(
                "conversations.history",
                {
                    "channel": cid,
                    "oldest": f"{float(since):.6f}",
                    "inclusive": "false",
                    "limit": 100,
                },
            )
            fresh_parent_latest: dict[str, float] = {}
            for msg in messages:
                parent_ts = str(msg.get("ts") or "")
                if parent_ts:
                    latest_reply = _slack_ts_to_float(msg.get("latest_reply"))
                    activity = max(_slack_ts_to_float(parent_ts), latest_reply)
                    fresh_parent_latest[parent_ts] = latest_reply
                    if self.include_threads:
                        self._record_thread(cid, parent_ts, activity)
                if not self._should_skip(msg):
                    item = self._to_item(cid, msg)
                    if item.timestamp > since and item.source_id not in seen_ids:
                        seen_ids.add(item.source_id)
                        items.append(item)

            if not self.include_threads:
                continue

            # Walk replies for BOTH newly seen parents AND pre-existing
            # active threads tracked within `thread_lookback_days`, so
            # replies to older threads are never missed (PR #49).
            tracked_threads = self._list_active_threads(cid, min_thread_ts)
            for parent_ts in tracked_threads:
                if parent_ts in fresh_parent_latest:
                    latest_reply = fresh_parent_latest[parent_ts]
                    if latest_reply == 0.0 or latest_reply <= since:
                        continue
                replies = self._paginated_messages(
                    "conversations.replies",
                    {
                        "channel": cid,
                        "ts": parent_ts,
                        "oldest": f"{float(since):.6f}",
                        "inclusive": "false",
                        "limit": 100,
                    },
                )
                max_reply_ts = 0.0
                for reply in replies:
                    r_ts_str = str(reply.get("ts") or "")
                    if r_ts_str == parent_ts:
                        continue
                    r_ts = _slack_ts_to_float(r_ts_str)
                    if r_ts > max_reply_ts:
                        max_reply_ts = r_ts
                    if self._should_skip(reply):
                        continue
                    r_item = self._to_item(cid, reply, thread_ts=parent_ts)
                    if r_item.timestamp > since \
                            and r_item.source_id not in seen_ids:
                        seen_ids.add(r_item.source_id)
                        items.append(r_item)
                if max_reply_ts > 0.0:
                    self._record_thread(cid, parent_ts, max_reply_ts)
        return items

    def fetch(self, source_id: str) -> Optional[Item]:
        parts = source_id.split(":")
        if len(parts) == 2:
            cid, ts = parts
            thread_ts = None
        elif len(parts) == 3:
            cid, thread_ts, ts = parts
        else:
            return None
        try:
            if thread_ts:
                data = self._api(
                    "conversations.replies",
                    {
                        "channel": cid,
                        "ts": thread_ts,
                        "latest": ts,
                        "oldest": ts,
                        "inclusive": "true",
                        "limit": 20,
                    },
                )
            else:
                data = self._api(
                    "conversations.history",
                    {
                        "channel": cid,
                        "latest": ts,
                        "oldest": ts,
                        "inclusive": "true",
                        "limit": 5,
                    },
                )
        except SourceUnavailable as exc:
            msg = str(exc).lower()
            if any(err in msg for err in _NOT_FOUND_ERRORS):
                return None
            raise

        for msg in data.get("messages") or []:
            if str(msg.get("ts")) == ts:
                subtype = str(msg.get("subtype") or "").lower()
                if subtype in ("message_deleted", "tombstone"):
                    return None
                return self._to_item(cid, msg, thread_ts=thread_ts)
        return None

    def fingerprint(self) -> Optional[str]:
        """Cheap in-process channel-head fingerprint for the urgent lane.

        Runs inside the gateway daemon thread so `SLACK_BOT_TOKEN` works
        without needing child-subprocess env passthrough (Hermes Tier-1
        strips `SLACK_BOT_TOKEN` from subprocesses even when listed in
        `terminal.env_passthrough`; verified in the v2 live pass, #50).
        """
        tokens: list[str] = []
        for cid in self._target_channels():
            data = self._api(
                "conversations.history", {"channel": cid, "limit": 1})
            msgs = data.get("messages") or []
            if msgs and msgs[0].get("ts"):
                tokens.append(f"{cid}:{msgs[0]['ts']}")
        if not tokens:
            return ""
        tokens.sort()
        return hashlib.sha256("\n".join(tokens).encode()).hexdigest()[:16]
