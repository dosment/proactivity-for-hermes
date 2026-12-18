"""Per-source health: telling a broken source apart from a quiet one
(issue #55).

Adapters already contain their failures (one broken source never takes
down a look), but until now the failure went to the run log only, so a
dead token looked exactly like a quiet day. This module holds the small
pure pieces of the fix:

  * classify_error turns an adapter exception into a sanitized class
    and short code. Raw exception text can echo URLs, response bodies
    or credentials, so only the class and code are ever stored.
  * notice_due / recovery_due decide, from a source_health row, whether
    the next scheduled look should carry a health line.
  * notice_line / recovery_line word those lines in plain language.

Thresholds: a source is reported once it has failed NOTICE_AFTER_LOOKS
consecutive scheduled looks, or has been failing for NOTICE_AFTER_SECONDS,
whichever comes first, and the notice is not repeated for the same
outage more often than once per RENOTIFY_SECONDS. Recovery is silent
unless the user was actually told about the outage.
"""

from __future__ import annotations

import re
import socket
from datetime import datetime
from typing import Any, Optional

NOTICE_AFTER_LOOKS = 3
NOTICE_AFTER_SECONDS = 24 * 3600.0
RENOTIFY_SECONDS = 7 * 86400.0
# A held candidate normally expires after held_max_attempts looks. While
# its source is known to be down the attempt counter is frozen, but a
# hard age cap still applies so a permanently removed source cannot
# accumulate held rows forever.
HELD_MAX_AGE_SECONDS = 14 * 86400.0

ERROR_CLASSES = ("auth", "rate_limit", "network", "other")

_CLASS_LABELS = {
    "auth": "sign-in or permission error",
    "rate_limit": "rate limited",
    "network": "network error",
    "other": "error",
}

_DISPLAY_NAMES = {
    "hubspot": "HubSpot",
    "slack": "Slack",
    "email": "Email",
    "calendar": "Calendar",
    "tasks": "Tasks",
    "linear": "Linear",
    "host_jobs": "Host jobs",
}

_AUTH_PATTERNS = [
    (r"\b401\b", "http_401"),
    (r"\b403\b", "http_403"),
    (r"invalid_auth", "invalid_auth"),
    (r"token_revoked", "token_revoked"),
    (r"token_expired", "token_expired"),
    (r"not_authed", "not_authed"),
    (r"account_inactive", "account_inactive"),
    (r"missing_scope", "missing_scope"),
    (r"not_allowed_token_type", "not_allowed_token_type"),
    (r"ekm_access_denied", "ekm_access_denied"),
    (r"environment variable \S+ is not set", "credential_missing"),
    (r"\bis not set\b", "credential_missing"),
    (r"authenticationfailed|authentication failed|login failed"
     r"|auth(?:entication)? error|unauthori[sz]ed|forbidden", "auth_failed"),
]
_RATE_PATTERNS = [
    (r"\b429\b", "http_429"),
    (r"rate[ _-]?limit", "rate_limited"),
    (r"ratelimited", "rate_limited"),
]
_NETWORK_PATTERNS = [
    (r"timed? ?out|timeout", "timeout"),
    (r"name or service not known|nodename nor servname|getaddrinfo"
     r"|temporary failure in name resolution", "dns"),
    (r"connection (?:refused|reset|aborted)", "connection"),
    (r"urlopen error|network is unreachable|no route to host", "network"),
    (r"\b50[0234]\b", "http_5xx"),
]
_OTHER_PATTERNS = [
    (r"\bchannel_not_found\b", "channel_not_found"),
    (r"\bnot_in_channel\b", "not_in_channel"),
    (r"\bis_archived\b", "is_archived"),
    (r"\bthread_not_found\b", "thread_not_found"),
    (r"\bmessage_not_found\b", "message_not_found"),
    (r"\bmethod_not_supported_for_channel_type\b",
     "method_not_supported_for_channel_type"),
    (r"\brestricted_action\b", "restricted_action"),
    (r"\buser_not_found\b", "user_not_found"),
    (r"\binvalid_arguments\b|\bmissing_argument\b", "invalid_arguments"),
    (r"\bservice_unavailable\b|\bfatal_error\b|\binternal_error\b",
     "service_error"),
]


def classify_error(exc: BaseException) -> tuple[str, str]:
    """Return (error_class, short_code) for an adapter exception.

    Classification reads the exception text, but only the class and a
    fixed short code come back; nothing from the text is echoed.
    """
    text = f"{type(exc).__name__}: {exc}".lower()
    for patterns, cls in ((_AUTH_PATTERNS, "auth"),
                          (_RATE_PATTERNS, "rate_limit"),
                          (_NETWORK_PATTERNS, "network")):
        for pattern, code in patterns:
            if re.search(pattern, text):
                return cls, code
    # Adapters wrap the original error (`raise SourceUnavailable(...)
    # from exc`), so look at the cause too. PermissionError is an
    # OSError but never a network problem (Hermes's MCP allowlist
    # raises it); only connection and resolver errors count as network.
    for err in (exc, exc.__cause__):
        if isinstance(err, PermissionError):
            return "auth", "permission_denied"
    for err in (exc, exc.__cause__):
        if isinstance(err, TimeoutError):
            return "network", "timeout"
        if isinstance(err, (ConnectionError, socket.gaierror)):
            return "network", "connection"
    for pattern, code in _OTHER_PATTERNS:
        if re.search(pattern, text):
            return "other", code
    return "other", "unclassified"


def display_name(source: str) -> str:
    return _DISPLAY_NAMES.get(source, source)


def _when(ts: float, tz=None) -> str:
    dt = datetime.fromtimestamp(ts, tz=tz) if tz is not None \
        else datetime.fromtimestamp(ts)
    return f"{dt.strftime('%a %b')} {dt.day}, {dt.strftime('%H:%M')}"


def is_failing(row: Optional[dict[str, Any]]) -> bool:
    return bool(row) and int(row.get("consecutive_failures") or 0) > 0


def notice_due(row: Optional[dict[str, Any]], now: float) -> bool:
    """True when a failing source has crossed the notice threshold and
    the user has not been told about this outage recently."""
    if not is_failing(row):
        return False
    failures = int(row.get("consecutive_failures") or 0)
    first_fail = row.get("first_fail_ts")
    long_enough = first_fail is not None and \
        now - float(first_fail) >= NOTICE_AFTER_SECONDS
    if failures < NOTICE_AFTER_LOOKS and not long_enough:
        return False
    last = row.get("last_notified_ts")
    if last is None:
        return True
    return now - float(last) >= RENOTIFY_SECONDS


def recovery_due(row: Optional[dict[str, Any]]) -> bool:
    """True when a source the user was warned about is healthy again."""
    return bool(row) and not is_failing(row) \
        and row.get("notified_outage_start_ts") is not None


def notice_line(source: str, row: dict[str, Any], held_count: int = 0,
                tz=None) -> str:
    since = row.get("first_fail_ts")
    label = _CLASS_LABELS.get(str(row.get("last_error_class") or "other"),
                              "error")
    line = (f"{display_name(source)} has been unreachable "
            f"since {_when(float(since), tz)} ({label}), so I'm "
            "running without it for now.")
    if held_count:
        noun = "item is" if held_count == 1 else "items are"
        line += (f" {held_count} held {noun} waiting for it and will be "
                 "checked again once it is back.")
    return line


def recovery_line(source: str, row: dict[str, Any], tz=None) -> str:
    since = row.get("notified_outage_start_ts")
    if since is None:
        return f"{display_name(source)} is reachable again."
    return (f"{display_name(source)} is reachable again "
            f"(it was down since {_when(float(since), tz)}).")
