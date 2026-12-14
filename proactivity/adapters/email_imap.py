"""Email adapter over IMAP, standard library only.

Config (under adapters.email in config.json):
  host, port (default 993), username, folder (default INBOX),
  password_env: name of the environment variable holding the password.

poll(since) returns one Item per message whose Date header is after the
watermark; the item ID is the Message-ID header, which is stable across
polls. Only headers are fetched, never bodies.
"""

from __future__ import annotations

import email
import imaplib
import os
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Optional

from .base import Item, SourceAdapter, SourceUnavailable


class EmailAdapter(SourceAdapter):
    name = "email"

    def __init__(self, settings: dict):
        self.host = settings["host"]
        self.port = int(settings.get("port", 993))
        self.username = settings["username"]
        self.folder = settings.get("folder", "INBOX")
        self.password_env = settings.get("password_env", "PROACTIVITY_IMAP_PASSWORD")
        # Test seam: a factory returning an IMAP connection object.
        self._connect_factory = settings.get("_connect_factory")

    def _connect(self):
        if self._connect_factory is not None:
            return self._connect_factory()
        password = os.environ.get(self.password_env)
        if password is None:
            raise SourceUnavailable(
                f"environment variable {self.password_env} is not set")
        try:
            conn = imaplib.IMAP4_SSL(self.host, self.port)
            conn.login(self.username, password)
            conn.select(self.folder, readonly=True)
            return conn
        except Exception as exc:  # network, auth, TLS: all "try later"
            raise SourceUnavailable(f"IMAP connect failed: {exc}") from exc

    @staticmethod
    def _parse_header(raw: bytes) -> tuple[str, float, dict]:
        msg = email.message_from_bytes(raw)
        message_id = (msg.get("Message-ID") or "").strip()
        date_raw = msg.get("Date")
        ts = 0.0
        if date_raw:
            try:
                dt = parsedate_to_datetime(date_raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                ts = dt.timestamp()
            except (TypeError, ValueError):
                ts = 0.0
        payload = {
            "subject": str(msg.get("Subject") or ""),
            "from": str(msg.get("From") or ""),
            "date": str(date_raw or ""),
        }
        return message_id, ts, payload

    def _search_ids(self, conn, criteria: str) -> list[bytes]:
        status, data = conn.search(None, criteria)
        if status != "OK" or not data or data[0] is None:
            return []
        return data[0].split()

    def _fetch_item(self, conn, num: bytes) -> Optional[Item]:
        status, data = conn.fetch(
            num, "(BODY.PEEK[HEADER.FIELDS (MESSAGE-ID SUBJECT FROM DATE)])")
        if status != "OK" or not data or not isinstance(data[0], tuple):
            return None
        message_id, ts, payload = self._parse_header(data[0][1])
        if not message_id:
            return None
        return Item(source=self.name, source_id=message_id,
                    timestamp=ts, kind="message", payload=payload)

    def poll(self, since: float) -> list[Item]:
        conn = self._connect()
        try:
            # IMAP SINCE is day-granular; the client-side filter below is
            # what enforces the exact watermark.
            day = datetime.fromtimestamp(since, tz=timezone.utc)
            criteria = f'SINCE {day.strftime("%d-%b-%Y")}'
            items = []
            for num in self._search_ids(conn, criteria):
                item = self._fetch_item(conn, num)
                if item is not None and item.timestamp > since:
                    items.append(item)
            return items
        except SourceUnavailable:
            raise
        except Exception as exc:
            raise SourceUnavailable(f"IMAP poll failed: {exc}") from exc
        finally:
            try:
                conn.logout()
            except Exception:
                pass

    def fetch(self, source_id: str) -> Optional[Item]:
        conn = self._connect()
        try:
            criteria = f'HEADER Message-ID "{source_id}"'
            ids = self._search_ids(conn, criteria)
            if not ids:
                return None
            return self._fetch_item(conn, ids[0])
        except SourceUnavailable:
            raise
        except Exception as exc:
            raise SourceUnavailable(f"IMAP fetch failed: {exc}") from exc
        finally:
            try:
                conn.logout()
            except Exception:
                pass
