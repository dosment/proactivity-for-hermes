"""Email adapter over IMAP, standard library only.

Config (under adapters.email in config.json):
  host, port (default 993), username, folder (default INBOX),
  password_env: name of the environment variable holding the password.

poll(since) returns one Item per message received after the watermark.
The item timestamp is the server-side INTERNALDATE (when the message
arrived in the mailbox), never the sender-controlled Date header: mail
delivered late or sent from a host with a wrong clock is still seen
(issue #15). The item ID is the Message-ID header when present, with a
UIDVALIDITY:UID fallback for messages that lack one. Only headers are
fetched, never bodies, and headers are fetched in one batch.

Protocol care (issue #19): IMAP dates are formatted from a fixed
English month table, never the OS locale; headers are parsed with
email.policy.default so RFC 2047 encoded-words arrive decoded; the
connection has an explicit socket timeout; the folder name is quoted
and the select result is checked; and a Message-ID is escaped before
it is interpolated into a SEARCH command, with control characters
rejected outright, so a crafted header cannot inject IMAP criteria.
"""

from __future__ import annotations

import email
import email.policy
import imaplib
import os
import re
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Optional

from .base import Item, SourceAdapter, SourceUnavailable

_MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
           "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
# UID is requested explicitly: real servers only include the UID in
# a fetch response when it is asked for, and without it messages that
# lack a Message-ID header cannot be given a stable id and are
# dropped (issue #15).
_HEADER_SPEC = "(UID INTERNALDATE BODY.PEEK[HEADER.FIELDS " \
               "(MESSAGE-ID SUBJECT FROM DATE)])"
_TIMEOUT_SECONDS = 30


def _imap_day(ts: float) -> str:
    """Format a day the way IMAP SINCE wants it, locale-free."""
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    return f"{dt.day:02d}-{_MONTHS[dt.month - 1]}-{dt.year}"


def _parse_internaldate(value: str) -> float:
    """Parse an IMAP INTERNALDATE string to epoch seconds."""
    try:
        date_part, _, time_part = value.partition(" ")
        day, mon, year = date_part.split("-")
        month = _MONTHS.index(mon) + 1
        bits = time_part.split(" ")
        hh, mm, ss = (int(x) for x in bits[0].split(":"))
        tz = timezone.utc
        if len(bits) > 1 and bits[1]:
            sign = 1 if bits[1].startswith("+") else -1
            off = bits[1][1:]
            tz = timezone(sign * timedelta(hours=int(off[:2]),
                                           minutes=int(off[2:])))
        return datetime(int(year), month, int(day), hh, mm, ss,
                        tzinfo=tz).timestamp()
    except Exception:
        return 0.0


def _quote(value: str) -> str:
    """Quote a string for an IMAP command, escaping backslashes and
    quotes. Control characters are rejected: they could break out of
    the quoted string and inject protocol commands."""
    if any(c in value for c in "\r\n\x00"):
        raise SourceUnavailable("value contains control characters")
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


class EmailAdapter(SourceAdapter):
    name = "email"

    def __init__(self, settings: dict):
        self.host = settings["host"]
        self.port = int(settings.get("port", 993))
        self.username = settings["username"]
        self.folder = settings.get("folder", "INBOX")
        self.password_env = settings.get(
            "password_env", "PROACTIVITY_IMAP_PASSWORD")
        # Test seam: a factory returning an IMAP connection object.
        self._connect_factory = settings.get("_connect_factory")

    def coverage(self, live: bool = False):
        return {"sees": f"the {self.folder} folder of {self.username}",
                "cannot_see": "other folders and other mailboxes"}

    def _connect(self):
        if self._connect_factory is not None:
            conn = self._connect_factory()
            self._select(conn)
            return conn
        password = os.environ.get(self.password_env)
        if password is None:
            raise SourceUnavailable(
                f"environment variable {self.password_env} is not set")
        try:
            conn = imaplib.IMAP4_SSL(
                self.host, self.port, timeout=_TIMEOUT_SECONDS)
            conn.login(self.username, password)
            self._select(conn)
            return conn
        except SourceUnavailable:
            raise
        except Exception as exc:  # network, auth, TLS: all "try later"
            raise SourceUnavailable(f"IMAP connect failed: {exc}") from exc

    def _select(self, conn) -> None:
        status, _data = conn.select(_quote(self.folder), readonly=True)
        if status != "OK":
            raise SourceUnavailable(
                f"IMAP select of folder {self.folder!r} failed: {status}")

    @staticmethod
    def _uidvalidity(conn) -> str:
        try:
            _code, data = conn.response("UIDVALIDITY")
            if data and data[0]:
                value = data[0]
                return value.decode() if isinstance(value, bytes) \
                    else str(value)
        except Exception:
            pass
        return "0"

    @staticmethod
    def _parse_header(raw: bytes) -> tuple[str, float, dict]:
        msg = email.message_from_bytes(raw, policy=email.policy.default)
        message_id = str(msg.get("Message-ID") or "").strip()
        date_raw = str(msg.get("Date") or "")
        date_ts = 0.0
        if date_raw:
            try:
                dt = parsedate_to_datetime(date_raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                date_ts = dt.timestamp()
            except (TypeError, ValueError):
                date_ts = 0.0
        payload = {
            "subject": str(msg.get("Subject") or ""),
            "from": str(msg.get("From") or ""),
            "date": date_raw,
        }
        return message_id, date_ts, payload

    def _entry_to_item(self, conn, entry) -> Optional[Item]:
        if not isinstance(entry, tuple) or len(entry) < 2:
            return None
        meta = entry[0]
        if isinstance(meta, str):
            meta = meta.encode()
        raw = entry[1]
        if not isinstance(raw, (bytes, bytearray)):
            return None
        ts = 0.0
        m = re.search(rb'INTERNALDATE "([^"]+)"', meta)
        if m:
            ts = _parse_internaldate(m.group(1).decode("ascii", "replace"))
        message_id, date_ts, payload = self._parse_header(bytes(raw))
        if ts == 0.0:
            ts = date_ts  # last resort: the sender's Date header
        if not message_id:
            um = re.search(rb"\bUID (\d+)", meta)
            if not um:
                return None
            message_id = f"uid:{self._uidvalidity(conn)}:" \
                         f"{um.group(1).decode()}"
        return Item(source=self.name, source_id=message_id,
                    timestamp=ts, kind="message", payload=payload)

    def _search_ids(self, conn, criteria: str) -> list[bytes]:
        status, data = conn.search(None, criteria)
        if status != "OK" or not data or data[0] is None:
            return []
        return data[0].split()

    def poll(self, since: float) -> list[Item]:
        conn = self._connect()
        try:
            # SINCE is day-granular and compared against the server's
            # internal date; search a day early and let the exact
            # INTERNALDATE filter below enforce the watermark.
            criteria = f"SINCE {_imap_day(since - 86400)}"
            nums = self._search_ids(conn, criteria)
            if not nums:
                return []
            num_set = ",".join(n.decode() for n in nums)
            status, data = conn.fetch(num_set, _HEADER_SPEC)
            if status != "OK":
                raise SourceUnavailable(f"IMAP fetch failed: {status}")
            items = []
            for entry in data or []:
                item = self._entry_to_item(conn, entry)
                if item is not None and item.timestamp > since:
                    items.append(item)
            return items
        except SourceUnavailable:
            raise
        except Exception as exc:
            raise SourceUnavailable(f"IMAP poll failed: {exc}") from exc
        finally:
            self._logout(conn)

    def fetch(self, source_id: str) -> Optional[Item]:
        conn = self._connect()
        try:
            if source_id.startswith("uid:"):
                uid = source_id.rsplit(":", 1)[-1]
                if not uid.isdigit():
                    return None
                # The id embeds the UIDVALIDITY it was minted under
                # (issue #15): if the mailbox has been recreated
                # since, the same UID now names a different message,
                # and fetching it would verify against the wrong mail.
                parts = source_id.split(":")
                if len(parts) == 3 and parts[1] \
                        and parts[1] != self._uidvalidity(conn):
                    return None
                status, data = conn.uid("FETCH", uid, _HEADER_SPEC)
                if status != "OK":
                    raise SourceUnavailable(
                        f"IMAP uid fetch failed: {status}")
                for entry in data or []:
                    item = self._entry_to_item(conn, entry)
                    if item is not None:
                        return item
                return None
            criteria = f"HEADER Message-ID {_quote(source_id)}"
            ids = self._search_ids(conn, criteria)
            if not ids:
                return None
            status, data = conn.fetch(ids[0], _HEADER_SPEC)
            if status != "OK":
                raise SourceUnavailable(f"IMAP fetch failed: {status}")
            for entry in data or []:
                item = self._entry_to_item(conn, entry)
                if item is not None:
                    return item
            return None
        except SourceUnavailable:
            raise
        except Exception as exc:
            raise SourceUnavailable(f"IMAP fetch failed: {exc}") from exc
        finally:
            self._logout(conn)

    @staticmethod
    def _logout(conn) -> None:
        try:
            conn.logout()
        except Exception:
            pass
