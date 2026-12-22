"""Triggers: scheduled looks via Hermes cron, look-backs via hooks.

Cron registration is the one place where the documented Hermes surface
leaves the exact plugin mechanism open (see DECISIONS.md). The design
therefore puts registration behind the CronBackend interface:

  DispatchCronBackend   preferred. Uses ctx.dispatch_tool to call the
                        model-facing `cronjob_manage` tool (the name in
                        the current Hermes docs, checked 2026-12-14;
                        older installs may call it `cronjob`, so that
                        name is tried as a fallback). Jobs are
                        reconciled, not just created (issue #8): a job
                        whose schedule, prompt, or deliver target no
                        longer matches the config is updated, stale
                        proactivity-* jobs are removed, and if the job
                        list cannot be read at all, nothing is created,
                        because creating blind is how duplicates happen.
  DeferredCronBackend   non-error deferral. Returned when neither
                        `cronjob_manage` nor `cronjob` is exposed in the
                        current process/session ("unknown tool"). Logs at
                        info level without writing `cron-jobs.json`, while
                        keeping session-start retries armed until a
                        session with cron access reconciles the jobs
                        (issues #82, #97).
  ManifestCronBackend   error fallback. Writes cron-jobs.json into the
                        plugin data directory when a present cron tool
                        returns a real error, and logs that an operator
                        (or the agent in a normal session) still needs to
                        create them. Nothing is silently half-registered:
                        the status tool reports which backend is active.

Delivery targets: Hermes cron accepts comma-combined deliver targets
(for example "origin,telegram"), so the `both` route maps to
"origin,<channel>" on the job itself. Jobs preload the qualified
proactivity skill (issue #21) and set attach_to_session, so a reply
to a "Decision needed" message lands in a session that has the
context. (An earlier build passed `continuable`, which Hermes flags
as an unknown argument and ignores; issue #8.)

The look-back sweep attaches a lightweight Python `monitor` script
placed in `<HERMES_HOME>/scripts/` (where Hermes's cron script validator
requires relative script paths to live; issue #30). Each tick Hermes
runs the script with no LLM and hashes its stdout: empty output on idle
ticks matches the previous hash and skips the agent run entirely, while
newly due sessions change the output and wake the agent. The sweep
prompt keeps `proactivity_lookback_due` as a backstop (and as the sole
check whenever no scripts directory is available or the host disables
cron scripts).

The look prompts are deliberately thin. All deterministic work happens
inside the plugin tools; the cron session contributes only judgment.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Optional

from .config import (Config, cron_days, cron_expression,
                     resolve_home_channel_platform)

SKILL_NAME = "proactivity:proactivity"
LOOKBACK_MONITOR_SCRIPT = "proactivity-lookback-monitor.py"
URGENT_MONITOR_SCRIPT = "proactivity-urgent-monitor.py"

_MONITOR_SCRIPT_TEMPLATE = '''"""Hermes cron monitor for proactivity-for-hermes look-back sweep.

Prints sorted session IDs due for look-back (empty stdout when none).
Hermes hashes exact stdout bytes and skips the LLM session whenever the
output matches the previous tick (issue #30). If an agent run fails
after Hermes has already persisted the hash, a coarse hourly retry
bucket advances the output so overdue sessions still get another try.
"""

import sqlite3
import sys
import time
from pathlib import Path

DB_PATH = Path({db_path!r})
IDLE_DELAY_SECONDS = {idle_delay_seconds!r}
RETRY_BUCKET_SECONDS = 3600.0


def main() -> int:
    if not DB_PATH.is_file():
        return 0
    now = time.time()
    cutoff = now - IDLE_DELAY_SECONDS
    try:
        conn = sqlite3.connect(
            f"file:{{DB_PATH}}?mode=ro", uri=True, timeout=5.0)
        try:
            rows = conn.execute(
                "SELECT session_id, ended_ts FROM lookbacks "
                "WHERE status = 'waiting' AND ended_ts <= ? "
                "ORDER BY session_id",
                (cutoff,),
            ).fetchall()
        finally:
            conn.close()
    except sqlite3.OperationalError:
        return 0
    lines = []
    for session_id, ended_ts in rows:
        overdue = now - (float(ended_ts) + IDLE_DELAY_SECONDS)
        if overdue >= RETRY_BUCKET_SECONDS:
            bucket = int(overdue // RETRY_BUCKET_SECONDS)
            lines.append(f"{{session_id}} retry:{{bucket}}")
        else:
            lines.append(str(session_id))
    if lines:
        sys.stdout.write("\\n".join(lines) + "\\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
'''

_URGENT_MONITOR_TEMPLATE = '''"""Hermes cron monitor for proactivity-for-hermes urgent sweep (issue #35).

Polls cheap local and remote fingerprints (tasks.json, IMAP STATUS
UIDVALIDITY/UIDNEXT, and CalDAV PROPFIND getctag/getetag) without
waking an LLM. Prints a deterministic sorted fingerprint (empty stdout
when nothing changed), so unchanged ticks cost zero tokens.

Note: Hermes sanitizes cron script environments by default; for IMAP
and CalDAV monitoring, list their password_env variable names under
terminal.env_passthrough in ~/.hermes/config.yaml.
"""

import base64
import hashlib
import imaplib
import json
import os
import re
import sqlite3
import sys
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

DB_PATH = Path({db_path!r})
TASKS_PATH = Path({tasks_path!r})
EMAIL_CFG = {email_cfg!r}
CALENDAR_CFG = {calendar_cfg!r}
SLACK_CFG = {slack_cfg!r}
HUBSPOT_CFG = {hubspot_cfg!r}


def _load_known(conn):
    wm = {{}}
    seen = {{}}
    urgent_seen = {{}}
    handled = set()
    source_fps = {{}}
    try:
        for adapter, ts in conn.execute("SELECT adapter, since_ts FROM watermarks"):
            wm[adapter] = float(ts)
        for k, h in conn.execute("SELECT dedupe_key, content_hash FROM seen_items"):
            seen[k] = h
        for k, h in conn.execute("SELECT dedupe_key, content_hash FROM urgent_seen"):
            urgent_seen[k] = h
        for (k,) in conn.execute("SELECT dedupe_key FROM handled_items"):
            handled.add(k)
        for src, fp in conn.execute("SELECT source, fingerprint FROM source_fingerprints"):
            if fp:
                source_fps[src] = fp
    except sqlite3.OperationalError:
        pass
    return wm, seen, urgent_seen, handled, source_fps


def _fingerprint_imap(cfg):
    host = cfg.get("host")
    username = cfg.get("username")
    password_env = cfg.get("password_env", "PROACTIVITY_IMAP_PASSWORD")
    password = os.environ.get(password_env)
    if not host or not username or password is None:
        return None
    port = int(cfg.get("port", 993))
    folder = cfg.get("folder", "INBOX")
    use_ssl = bool(cfg.get("use_ssl", True))
    quoted = '"' + folder.replace("\\\\", "\\\\\\\\").replace('"', '\\\\"') + '"'
    conn = None
    try:
        conn = (imaplib.IMAP4_SSL(host, port, timeout=10) if use_ssl
                else imaplib.IMAP4(host, port, timeout=10))
        conn.login(username, password)
        status, data = conn.status(quoted, "(UIDVALIDITY UIDNEXT)")
        if status != "OK" or not data:
            return None
        raw = b" ".join(d for d in data if isinstance(d, (bytes, bytearray))).decode(
            "utf-8", errors="replace")
        m_val = re.search(r"UIDVALIDITY\\s+(\\d+)", raw, re.IGNORECASE)
        m_next = re.search(r"UIDNEXT\\s+(\\d+)", raw, re.IGNORECASE)
        if m_val or m_next:
            return f"email:{{m_val.group(1) if m_val else '0'}}:{{m_next.group(1) if m_next else '0'}}"
    except Exception:
        return None
    finally:
        if conn is not None:
            try:
                conn.logout()
            except Exception:
                pass
    return None


def _fingerprint_caldav(cfg):
    url = cfg.get("url")
    username = cfg.get("username", "")
    password_env = cfg.get("password_env", "PROACTIVITY_CALDAV_PASSWORD")
    password = os.environ.get(password_env)
    if not url or password is None:
        return None
    body = (
        '<?xml version="1.0" encoding="utf-8" ?>'
        '<D:propfind xmlns:D="DAV:" xmlns:CS="http://calendarserver.org/ns/">'
        '<D:prop><CS:getctag/><D:getetag/></D:prop>'
        '</D:propfind>'
    ).encode("utf-8")
    req = urllib.request.Request(
        url, data=body,
        headers={{"Content-Type": "application/xml; charset=utf-8", "Depth": "1"}},
        method="PROPFIND",
    )
    if username:
        token = base64.b64encode(f"{{username}}:{{password}}".encode()).decode()
        req.add_unredirected_header("Authorization", f"Basic {{token}}")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            xml_text = resp.read().decode("utf-8", errors="replace")
        root = ET.fromstring(xml_text)
        tokens = []
        for elem in root.iter():
            tag = elem.tag.lower()
            if (tag.endswith("getctag") or tag.endswith("getetag")) and elem.text:
                tokens.append(f"{{tag.split('}}')[-1]}}={{elem.text.strip()}}")
        if tokens:
            digest = hashlib.sha256("\\n".join(sorted(set(tokens))).encode()).hexdigest()
            return f"calendar:{{digest[:16]}}"
    except Exception:
        return None
    return None


def _fingerprint_slack(cfg):
    token_env = cfg.get("token_env", "SLACK_BOT_TOKEN")
    token = os.environ.get(token_env)
    channels = list(cfg.get("channels") or [])
    all_channels = bool(cfg.get("all_channels", False))
    include_dms = bool(cfg.get("include_dms", False) or cfg.get("include_bot_dms", False))
    raw_excl = [str(x).strip() for x in (cfg.get("exclude_channels") or []) if str(x).strip()]
    excl_ids = set(raw_excl)
    excl_names = {{x.lstrip("#").lower() for x in raw_excl}}
    base_url = str(cfg.get("base_url", "https://slack.com/api")).rstrip("/")
    if not token or not (channels or all_channels or include_dms):
        return []

    def _get(method, params):
        qs = urllib.parse.urlencode(params)
        req = urllib.request.Request(
            f"{{base_url}}/{{method}}?{{qs}}", method="GET")
        req.add_unredirected_header("Authorization", f"Bearer {{token}}")
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8", errors="replace"))

    target_ids = [cid for cid in channels if cid not in excl_ids]
    if all_channels:
        cursor = None
        for _ in range(10):
            params = {{
                "types": "public_channel,private_channel",
                "exclude_archived": "true",
                "limit": 200,
            }}
            if cursor:
                params["cursor"] = cursor
            try:
                data = _get("conversations.list", params)
            except Exception:
                break
            if not data.get("ok"):
                break
            for ch in data.get("channels") or []:
                if not ch.get("is_member"):
                    continue
                cid = str(ch.get("id") or "").strip()
                cname = str(ch.get("name") or "").strip().lower()
                if not cid or cid in excl_ids or (cname and cname in excl_names):
                    continue
                if cid not in target_ids:
                    target_ids.append(cid)
            cursor = str((data.get("response_metadata") or {{}}).get("next_cursor") or "").strip()
            if not cursor:
                break
    if include_dms:
        cursor = None
        for _ in range(10):
            params = {{"types": "im", "exclude_archived": "true", "limit": 200}}
            if cursor:
                params["cursor"] = cursor
            try:
                data = _get("conversations.list", params)
            except Exception:
                break
            if not data.get("ok"):
                break
            for ch in data.get("channels") or []:
                cid = str(ch.get("id") or "").strip()
                if cid and cid not in excl_ids and cid not in target_ids:
                    target_ids.append(cid)
            cursor = str((data.get("response_metadata") or {{}}).get("next_cursor") or "").strip()
            if not cursor:
                break

    out = []
    for cid in target_ids:
        try:
            data = _get("conversations.history", {{"channel": cid, "limit": 1}})
            if data.get("ok"):
                msgs = data.get("messages") or []
                if msgs and msgs[0].get("ts"):
                    out.append(f"slack:{{cid}}:{{msgs[0]['ts']}}")
        except Exception:
            continue
    return out


def _fingerprint_hubspot(cfg):
    token_env = cfg.get("token_env", "HUBSPOT_ACCESS_TOKEN")
    token = os.environ.get(token_env)
    objects = cfg.get("objects") or ["deals", "tasks"]
    base_url = str(cfg.get("base_url", "https://api.hubapi.com")).rstrip("/")
    owner_id = cfg.get("owner_id")
    if not token:
        return []
    out = []
    for obj in objects:
        body = {{
            "properties": ["hs_lastmodifieddate"],
            "sorts": [{{"propertyName": "hs_lastmodifieddate",
                        "direction": "DESCENDING"}}],
            "limit": 1,
        }}
        if owner_id:
            body["filterGroups"] = [{{"filters": [{{
                "propertyName": "hubspot_owner_id",
                "operator": "EQ",
                "value": str(owner_id),
            }}]}}]
        req = urllib.request.Request(
            f"{{base_url}}/crm/v3/objects/{{obj}}/search",
            data=json.dumps(body).encode("utf-8"),
            headers={{"Content-Type": "application/json",
                      "Accept": "application/json"}},
            method="POST",
        )
        req.add_unredirected_header("Authorization", f"Bearer {{token}}")
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                data = json.loads(resp.read().decode("utf-8", errors="replace"))
            results = data.get("results") or []
            if results:
                rec = results[0]
                rid = rec.get("id", "")
                mod = (rec.get("properties") or {{}}).get("hs_lastmodifieddate", "")
                out.append(f"hubspot:{{obj}}:{{rid}}:{{mod}}")
        except Exception:
            continue
    return out


def main() -> int:
    if not DB_PATH.is_file():
        return 0
    try:
        conn = sqlite3.connect(
            f"file:{{DB_PATH}}?mode=ro", uri=True, timeout=5.0)
        try:
            wm, seen, urgent_seen, handled, source_fps = _load_known(conn)
        finally:
            conn.close()
    except sqlite3.OperationalError:
        return 0

    lines = []
    if TASKS_PATH.is_file():
        try:
            data = json.loads(TASKS_PATH.read_text(encoding="utf-8"))
            mtime = TASKS_PATH.stat().st_mtime
            since = wm.get("tasks")
            if since is not None and isinstance(data, dict):
                for task in data.get("tasks", []):
                    if not isinstance(task, dict) or "id" not in task:
                        continue
                    ts = float(task.get("updated_at") or mtime)
                    if ts <= since:
                        continue
                    payload = {{
                        "title": task.get("title", ""),
                        "status": task.get("status", "open"),
                        "due": task.get("due"),
                        "notes": task.get("notes", ""),
                    }}
                    ch = hashlib.sha256(
                        json.dumps(payload, sort_keys=True, default=str).encode()
                    ).hexdigest()
                    key = f"tasks:{{task['id']}}"
                    if key in handled:
                        continue
                    if seen.get(key) == ch or urgent_seen.get(key) == ch:
                        continue
                    lines.append(f"{{key}}:{{ch[:12]}}")
        except Exception:
            pass

    if EMAIL_CFG:
        fp = _fingerprint_imap(EMAIL_CFG)
        if fp:
            lines.append(fp)
    if CALENDAR_CFG:
        fp = _fingerprint_caldav(CALENDAR_CFG)
        if fp:
            lines.append(fp)
    if SLACK_CFG:
        lines.extend(_fingerprint_slack(SLACK_CFG))
    if HUBSPOT_CFG:
        lines.extend(_fingerprint_hubspot(HUBSPOT_CFG))
    for src, fp in sorted(source_fps.items()):
        lines.append(f"connector:{{src}}:{{fp}}")

    lines.sort()
    if lines:
        sys.stdout.write("\\n".join(lines) + "\\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
'''

URGENT_PROMPT = (
    "Run the proactivity urgent look now, following the "
    "proactivity:proactivity skill: call proactivity_collect_brief "
    "with window \"urgent\". If the brief reports paused: true or "
    "quiet_hours: true, respond [SILENT] verbatim and stop. Judge the "
    "briefed items against a strict urgency bar: surface ONLY items "
    "that require action or a decision before the next scheduled look. "
    "Leave non-urgent items out (they stay unseen for the next "
    "scheduled look). Call proactivity_submit_candidates with window "
    "\"urgent\", the brief_id, your urgent candidates as JSON (empty "
    "list if nothing is urgent), and delivery_mode \"final_response\". "
    "If the report lists execute_actions, run each one, call "
    "proactivity_resolve_pending with \"done\" (or \"failed\") for "
    "its id, and call proactivity_finalize_report with report_id. "
    "If should_deliver is false, respond [SILENT] and nothing else. "
    "If active_chat_ready is true, compose your short, natural message "
    "covering ONLY outreach_items, call "
    "proactivity_deliver_active_chat(report_id, message), and respond "
    "[SILENT] verbatim if injected is true (otherwise send the message "
    "normally). If slack_buttons_ready is true, compose your short, "
    "natural message covering ONLY outreach_items, call "
    "proactivity_deliver_slack_buttons(report_id, message), and "
    "respond [SILENT] verbatim if queued is true (otherwise send the "
    "message normally). Otherwise, write a short, natural message "
    "directly to the user in your own voice covering ONLY the approved "
    "outreach_items — no headings, no numbered or bulleted lists, no "
    "IDs or slash-command footers."
)

LOOK_PROMPT = (
    "Run the proactivity {window} look now, following the "
    "proactivity:proactivity skill: call proactivity_collect_brief "
    "with window \"{window}\". If the brief reports paused: true or "
    "quiet_hours: true, respond [SILENT] verbatim and stop. Judge the "
    "briefed items (including any carry_forwards from recent chats) "
    "against the preferences in the brief, and call "
    "proactivity_submit_candidates with the brief_id from the brief, "
    "your candidates as JSON, and delivery_mode \"final_response\". "
    "Never submit 'all clear' or status-check filler when nothing "
    "needs attention. If the report lists changed candidates, resubmit "
    "each once with its fresh_items as the evidence, passing the "
    "report's follow_up_brief_id as brief_id. If the report lists "
    "execute_actions, run each one with your tools, call "
    "proactivity_resolve_pending with decision \"done\" (or \"failed\" "
    "if it fails) for its id, and then call "
    "proactivity_finalize_report with the report's report_id. "
    "If should_deliver is false, respond [SILENT] verbatim and nothing "
    "else. If active_chat_ready is true, compose your short, natural "
    "message covering ONLY outreach_items, call "
    "proactivity_deliver_active_chat(report_id, message), and respond "
    "[SILENT] verbatim if injected is true (otherwise send the message "
    "normally). If slack_buttons_ready is true, compose your short, "
    "natural message covering ONLY outreach_items, call "
    "proactivity_deliver_slack_buttons(report_id, message), and "
    "respond [SILENT] verbatim if queued is true (otherwise send the "
    "message normally). Otherwise, write a short, natural message "
    "directly to the user in your own voice — like a helpful personal "
    "assistant DMing them — covering ONLY the approved outreach_items "
    "(preserving truthful done/failed status and casually noting when "
    "something came from an earlier chat). No headings, no numbered "
    "lists or bullet logs, no ID tags, and no slash-command footers."
)

LOOKBACK_PROMPT = (
    "Run the silent background proactivity look-back now. First call "
    "proactivity_lookback_due: if it reports zero due sessions, "
    "respond [SILENT] and stop. Otherwise, following the "
    "proactivity:proactivity skill, call proactivity_collect_brief "
    "with window \"lookback\", read each finished conversation with "
    "session_search, and check brief.pending_decisions so you never "
    "duplicate or create meta-decisions about items already parked. "
    "Review each conversation for genuine carry-forwards (open loops, "
    "promises, things worth watching, or explicit facts/goals to save) "
    "and call proactivity_submit_candidates with window \"lookback\", "
    "the brief_id, your candidates as JSON (cite each candidate's "
    "session_id), and delivery_mode \"final_response\". If the report "
    "lists execute_actions, run each one quietly with your tools and "
    "mark each \"done\" (or \"failed\") via proactivity_resolve_pending. "
    "Look-backs are silent background capture only: always make your "
    "final response [SILENT] verbatim, with nothing else."
)


def resolve_scripts_dir(ctx=None, config: Optional[Config] = None) -> Optional[Path]:
    """Locate the profile's `<HERMES_HOME>/scripts` directory where
    Hermes requires cron monitor scripts to live (issue #30).

    Resolves from `ctx.state.data_dir` (profile-scoped under
    `<HERMES_HOME>/plugin-data/<ns>`) or a `config.data_dir` under
    `plugin-data`. Returns None for standalone data dirs outside
    `plugin-data` (such as unit tests using a temp directory, even when
    `TMPDIR` itself lives inside `$HERMES_HOME`), so tests never touch a
    live `$HERMES_HOME/scripts/`.
    """
    if ctx is not None:
        state = getattr(ctx, "state", None)
        data_dir = getattr(state, "data_dir", None)
        if data_dir:
            p = Path(data_dir).expanduser()
            if p.parent.name == "plugin-data":
                return p.parent.parent / "scripts"
    if config is not None:
        if config.data_dir.parent.name == "plugin-data":
            return config.data_dir.parent.parent / "scripts"
        return None
    hermes_home = os.environ.get("HERMES_HOME")
    if hermes_home:
        return Path(hermes_home).expanduser() / "scripts"
    return None


def ensure_lookback_monitor_script(
    config: Config, scripts_dir: Optional[Path],
) -> Optional[str]:
    """Write the look-back monitor script into `<HERMES_HOME>/scripts/`
    and return its relative filename for `cronjob_manage(monitor=...)`.

    Returns None if no scripts directory is available.
    """
    if scripts_dir is None:
        return None
    scripts_dir = Path(scripts_dir)
    scripts_dir.mkdir(parents=True, exist_ok=True)
    target = scripts_dir / LOOKBACK_MONITOR_SCRIPT
    content = _MONITOR_SCRIPT_TEMPLATE.format(
        db_path=str(config.state_db_path.resolve()),
        idle_delay_seconds=float(config.idle_delay_minutes * 60),
    )
    if not target.exists() or target.read_text(encoding="utf-8") != content:
        target.write_text(content, encoding="utf-8")
    return LOOKBACK_MONITOR_SCRIPT


def ensure_urgent_monitor_script(
    config: Config, scripts_dir: Optional[Path],
) -> Optional[str]:
    """Write the urgent-lane monitor script into `<HERMES_HOME>/scripts/`
    when `config.urgent["enabled"]` is True (issue #35).

    Embeds non-secret IMAP/CalDAV coordinates (never passwords — only
    the password_env name) so the script can cheaply fingerprint mail
    and calendar alongside local tasks.json.
    """
    if scripts_dir is None or not config.urgent.get("enabled"):
        return None
    scripts_dir = Path(scripts_dir)
    scripts_dir.mkdir(parents=True, exist_ok=True)
    target = scripts_dir / URGENT_MONITOR_SCRIPT
    raw_email = config.adapters.get("email")
    email_cfg = None
    if isinstance(raw_email, dict) and raw_email.get("host") \
            and raw_email.get("username") \
            and str(raw_email.get("type", "")).lower() not in ("mcp", "tool"):
        email_cfg = {
            "host": str(raw_email["host"]),
            "port": int(raw_email.get("port", 993)),
            "username": str(raw_email["username"]),
            "folder": str(raw_email.get("folder", "INBOX")),
            "password_env": str(raw_email.get(
                "password_env", "PROACTIVITY_IMAP_PASSWORD")),
            "use_ssl": bool(raw_email.get("use_ssl", True)),
        }
    raw_cal = config.adapters.get("calendar")
    calendar_cfg = None
    if isinstance(raw_cal, dict) and raw_cal.get("url") \
            and str(raw_cal.get("type", "")).lower() not in ("mcp", "tool"):
        calendar_cfg = {
            "url": str(raw_cal["url"]),
            "username": str(raw_cal.get("username", "")),
            "password_env": str(raw_cal.get(
                "password_env", "PROACTIVITY_CALDAV_PASSWORD")),
        }
    raw_slack = config.adapters.get("slack")
    slack_cfg = None
    has_slack_targets = isinstance(raw_slack, dict) and bool(
        raw_slack.get("channels")
        or raw_slack.get("all_channels")
        or raw_slack.get("include_dms")
        or raw_slack.get("include_bot_dms")
    )
    if has_slack_targets \
            and str(raw_slack.get("type", "")).lower() not in ("mcp", "tool"):
        slack_cfg = {
            "token_env": str(raw_slack.get("token_env", "SLACK_BOT_TOKEN")),
            "channels": [str(c) for c in raw_slack.get("channels") or []],
            "all_channels": bool(raw_slack.get("all_channels", False)),
            "exclude_channels": [
                str(c) for c in raw_slack.get("exclude_channels") or []
            ],
            "include_dms": bool(
                raw_slack.get("include_dms", False)
                or raw_slack.get("include_bot_dms", False)
            ),
            "base_url": str(raw_slack.get("base_url", "https://slack.com/api")),
        }
    raw_hs = config.adapters.get("hubspot")
    hubspot_cfg = None
    if isinstance(raw_hs, dict) \
            and str(raw_hs.get("type", "")).lower() not in ("mcp", "tool"):
        hubspot_cfg = {
            "token_env": str(raw_hs.get("token_env", "HUBSPOT_ACCESS_TOKEN")),
            "objects": [str(o) for o in (raw_hs.get("objects") or ["deals", "tasks"])],
            "base_url": str(raw_hs.get("base_url", "https://api.hubapi.com")),
            "owner_id": raw_hs.get("owner_id"),
        }
    content = _URGENT_MONITOR_TEMPLATE.format(
        db_path=str(config.state_db_path.resolve()),
        tasks_path=str(config.tasks_path.resolve()),
        email_cfg=email_cfg,
        calendar_cfg=calendar_cfg,
        slack_cfg=slack_cfg,
        hubspot_cfg=hubspot_cfg,
    )
    if not target.exists() or target.read_text(encoding="utf-8") != content:
        target.write_text(content, encoding="utf-8")
    return URGENT_MONITOR_SCRIPT


def desired_jobs(config: Config,
                 monitor_script: Optional[str] = None,
                 urgent_monitor_script: Optional[str] = None,
                 *,
                 home_target: Optional[str] = None) -> list[dict]:
    """The cron jobs this plugin wants to exist, as plain dicts."""
    # Hermes delivers a cron job's final response to its deliver
    # target, and targets combine with commas (issue #8):
    # - "home" (default): targets the install's configured Hermes home
    #   channel via its bare platform name (e.g. "slack", "telegram"),
    #   so jobs created during hook_session_start never pin to a random
    #   chat's `origin` while preserving `attach_to_session` continuity.
    #   Falls back to None (Hermes default) when no gateway home channel
    #   is configured (e.g. CLI/Desktop-only installs).
    # - "active_chat": injects into the most recent live chat when
    #   allow_gateway_injection is enabled; cron deliver falls back to
    #   the home channel target when injection is unavailable.
    # - "channel": explicit Hermes deliver target in delivery_channel.
    # - "both": `origin,<delivery_channel>`.
    # - "chat": omits deliver so Hermes uses the origin/chat default.
    deliver = None
    if config.delivery_route == "channel" and config.delivery_channel:
        deliver = config.delivery_channel
    elif config.delivery_route == "both" and config.delivery_channel:
        deliver = f"origin,{config.delivery_channel}"
    elif config.delivery_route in ("home", "active_chat"):
        if config.delivery_channel:
            deliver = config.delivery_channel
        elif home_target:
            deliver = home_target
    tz = str(config.timezone or "").strip() or None
    jobs = []
    for window, hhmm in config.look_times.items():
        job = {
            "name": f"proactivity-look-{window}",
            "schedule": cron_expression(
                hhmm, config.look_days.get(window)),
            "prompt": LOOK_PROMPT.format(window=window),
            "window": window,
            "deliver": deliver,
            "skills": [SKILL_NAME],
            "attach_to_session": True,
            "wrap_response": "off",
        }
        if tz:
            job["timezone"] = tz
        jobs.append(job)
    lookback_job = {
        "name": "proactivity-lookback-sweep",
        # Every 15 minutes; silent background capture (always deliver="local",
        # never posts to any chat or channel). When a monitor script is
        # installed in <HERMES_HOME>/scripts/, unchanged ticks skip the
        # agent run at zero LLM cost (issue #30), and the prompt's due
        # check remains as a backstop.
        "schedule": "*/15 * * * *",
        "prompt": LOOKBACK_PROMPT,
        "window": "lookback",
        "deliver": "local",
        "skills": [SKILL_NAME],
        "attach_to_session": False,
        "wrap_response": "off",
    }
    if tz:
        lookback_job["timezone"] = tz
    if monitor_script:
        lookback_job["monitor"] = monitor_script
    jobs.append(lookback_job)
    if config.urgent.get("enabled"):
        interval = max(1, min(59, int(config.urgent.get("interval_minutes", 15))))
        urgent_job = {
            "name": "proactivity-urgent-sweep",
            # Day rules (issue #59): cron itself skips excluded days,
            # so an excluded weekend tick costs nothing at all.
            "schedule": f"*/{interval} * * * "
                        f"{cron_days(config.urgent_days())}",
            "prompt": URGENT_PROMPT,
            "window": "urgent",
            "deliver": deliver,
            "skills": [SKILL_NAME],
            "attach_to_session": True,
            "wrap_response": "off",
        }
        if tz:
            urgent_job["timezone"] = tz
        if urgent_monitor_script:
            urgent_job["monitor"] = urgent_monitor_script
        jobs.append(urgent_job)
    return jobs


class CronToolUnavailableError(RuntimeError):
    """Raised when neither cronjob_manage nor cronjob is exposed in the
    current process/session (startup load race or restricted session,
    issues #82, #97)."""


class CronBackend:
    def register(self, jobs: list[dict]) -> list[str]:
        """Register jobs; return human-readable status lines."""
        raise NotImplementedError


def _parse_job_list(result) -> Optional[dict]:
    """Parse a cronjob list result into {name: job}. None when the
    result is not structured enough to reconcile against."""
    text = result if isinstance(result, str) else json.dumps(result)
    try:
        data = json.loads(text)
    except (ValueError, TypeError):
        return None
    jobs = None
    if isinstance(data, dict):
        if isinstance(data.get("jobs"), list):
            jobs = data["jobs"]
        elif isinstance(data.get("result"), dict) \
                and isinstance(data["result"].get("jobs"), list):
            jobs = data["result"]["jobs"]
    elif isinstance(data, list):
        jobs = data
    if jobs is None:
        return None
    out = {}
    for job in jobs:
        if isinstance(job, dict) and job.get("name"):
            out[job["name"]] = job
    return out


class DispatchCronBackend(CronBackend):
    # Current Hermes docs name the tool cronjob_manage; older installs
    # exposed it as cronjob. Try the documented name first.
    TOOL_NAMES = ("cronjob_manage", "cronjob")
    # Fields a Hermes version might not accept on create/update; a
    # rejection mentioning arguments drops them and retries once.
    OPTIONAL_FIELDS = ("skills", "attach_to_session", "wrap_response",
                       "monitor", "timezone")

    def __init__(self, ctx):
        self.ctx = ctx
        self.tool_name = self.TOOL_NAMES[0]

    @staticmethod
    def _raise_for_error_payload(result) -> None:
        """Hermes' registry.dispatch catches handler exceptions and
        returns them as JSON strings ({"error": ...} or
        {"success": false, "error": ...}) instead of raising (issue
        #8). Treat those payloads as the failures they are, so the
        caller's retry and fallback logic actually fires and a failed
        create or update is never reported as success."""
        text = result if isinstance(result, str) else None
        data = result if isinstance(result, dict) else None
        if text is not None:
            try:
                parsed = json.loads(text)
            except (ValueError, TypeError):
                parsed = None
            if isinstance(parsed, dict):
                data = parsed
        if isinstance(data, dict) and (
                data.get("success") is False or bool(data.get("error"))):
            raise RuntimeError(
                f"cron tool reported an error: {data.get('error')}")

    def _dispatch(self, args: dict):
        last_exc = None
        for name in self.TOOL_NAMES:
            try:
                result = self.ctx.dispatch_tool(name, args)
            except Exception as exc:
                last_exc = exc
                continue
            text = result if isinstance(result, str) else json.dumps(result)
            if "unknown tool" in text.lower():
                continue
            self._raise_for_error_payload(result)
            self.tool_name = name
            return result
        if last_exc is not None:
            raise last_exc
        raise CronToolUnavailableError("no cron management tool answered")

    def _call(self, args: dict):
        """Dispatch one create/update/remove, retrying once without
        the optional fields if the tool rejects the arguments."""
        try:
            return self._dispatch(args)
        except CronToolUnavailableError:
            raise
        except Exception:
            trimmed = {k: v for k, v in args.items()
                       if k not in self.OPTIONAL_FIELDS}
            if len(trimmed) == len(args):
                raise
            return self._dispatch(trimmed)

    @staticmethod
    def _job_args(action: str, job: dict, existing: Optional[dict]) -> dict:
        args = {
            "action": action,
            "name": job["name"],
            "schedule": job["schedule"],
            "prompt": job["prompt"],
        }
        if job.get("deliver"):
            args["deliver"] = job["deliver"]
        elif action == "update" and existing \
                and existing.get("deliver") not in (None, "", "local", "origin"):
            # Switching back from an explicit channel/both route to the
            # default chat route must clear the stored channel target.
            args["deliver"] = "origin"
        for key in DispatchCronBackend.OPTIONAL_FIELDS:
            if key in job:
                args[key] = job[key]
        if action == "update" and "timezone" not in args and existing \
                and str(existing.get("timezone") or "").strip():
            # Clearing config.timezone unpins the job so it inherits the
            # profile cron timezone again.
            args["timezone"] = ""
        if existing:
            for key in ("job_id", "id"):
                if existing.get(key):
                    args[key] = existing[key]
                    break
        return args

    @staticmethod
    def _differs(existing: dict, job: dict) -> bool:
        if str(existing.get("schedule", "")) != job["schedule"]:
            return True
        if "prompt" in existing:
            if str(existing.get("prompt", "")) != job["prompt"]:
                return True
        elif "prompt_preview" in existing:
            # Hermes cronjob_manage(action="list") returns a 100-char
            # prompt_preview rather than the full prompt; comparing
            # against it avoids spurious updates on every restart.
            preview = str(existing.get("prompt_preview") or "")
            expected = (
                job["prompt"][:100] + "..."
                if len(job["prompt"]) > 100 else job["prompt"]
            )
            if preview != expected:
                return True
        current = existing.get("deliver") or None
        wanted = job.get("deliver") or None
        if wanted is None:
            # When created with no explicit deliver target, Hermes
            # defaults to "local" (CLI) or "origin" (gateway).
            if current not in (None, "local", "origin"):
                return True
        elif current != wanted:
            return True
        current_monitor = (
            existing.get("monitor_script")
            or existing.get("monitor")
            or None
        )
        if current_monitor != (job.get("monitor") or None):
            return True
        current_tz = str(existing.get("timezone") or "").strip() or None
        wanted_tz = str(job.get("timezone") or "").strip() or None
        return current_tz != wanted_tz

    def register(self, jobs: list[dict]) -> list[str]:
        # If the list cannot be read, creating blind would duplicate
        # every job on every restart (issue #8). Raise instead; the
        # caller falls back to the manifest backend.
        listed = self._dispatch({"action": "list"})
        existing = _parse_job_list(listed)
        if existing is None:
            # Unstructured answer: spot names in the raw text. Presence
            # can be confirmed this way, differences cannot.
            text = listed if isinstance(listed, str) else json.dumps(listed)
            existing = {job["name"]: None for job in jobs
                        if job["name"] in text}
        lines: list[str] = []
        failures = 0
        handled = 0
        desired_names = {job["name"] for job in jobs}
        for job in jobs:
            current = existing.get(job["name"], False)
            if current is None:  # spotted in text output only
                lines.append(f"cron job present: {job['name']}")
                handled += 1
                continue
            if current is False:
                try:
                    self._call(self._job_args("create", job, None))
                    lines.append(f"cron job created: {job['name']}")
                except Exception as exc:
                    failures += 1
                    lines.append(
                        f"cron job FAILED: {job['name']}: {exc}")
                handled += 1
                continue
            if self._differs(current, job):
                try:
                    self._call(self._job_args("update", job, current))
                    lines.append(f"cron job updated: {job['name']}")
                except Exception as exc:
                    failures += 1
                    lines.append(
                        f"cron job update FAILED: {job['name']}: {exc}")
            else:
                lines.append(f"cron job present: {job['name']}")
            handled += 1
        for name, current in existing.items():
            if name.startswith("proactivity-") \
                    and name not in desired_names \
                    and isinstance(current, dict):
                try:
                    args = {"action": "remove", "name": name}
                    for key in ("job_id", "id"):
                        if current.get(key):
                            args[key] = current[key]
                            break
                    self._call(args)
                    lines.append(f"cron job removed (stale): {name}")
                except Exception as exc:
                    lines.append(
                        f"cron job remove FAILED: {name}: {exc}")
        if failures and handled == failures:
            raise RuntimeError(
                f"every cron job operation failed ({failures})")
        return lines


class DeferredCronBackend(CronBackend):
    """Non-error deferral when the cron management tool is not exposed in
    the current process/session (issues #82, #97). Does not write
    `cron-jobs.json` so status never falsely claims jobs need manual
    creation while keeping session-start retries armed."""

    def register(self, jobs: list[dict]) -> list[str]:
        return [
            "cron registration deferred: cron management tool is not "
            "exposed in this session; will retry when a session with "
            "cron access starts."
        ]


class ManifestCronBackend(CronBackend):
    def __init__(self, data_dir: Path):
        self.path = Path(data_dir) / "cron-jobs.json"

    def register(self, jobs: list[dict]) -> list[str]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(jobs, indent=2), encoding="utf-8")
        return [
            "cron registration fell back to a manifest at "
            f"{self.path}; create these jobs with the cronjob_manage tool or "
            "`hermes cron` to activate scheduled looks."
        ]


def register_triggers(ctx, config: Config, state, *,
                      initial_load: bool = False) -> tuple[CronBackend, list]:
    """Try the dispatch backend; defer if the cron tool is absent, or fall
    back to the manifest backend on a real cron tool error.

    When neither `cronjob_manage` nor `cronjob` is exposed in the current
    process/session (`CronToolUnavailableError`), both load-time and
    session-start retry paths treat it as deferred (info-level
    `cron_dispatch_deferred`, `DeferredCronBackend`, no `cron-jobs.json`
    written; issues #82, #97). Any real error from a present cron tool
    logs at error (`cron_dispatch_failed`) and falls back to
    `ManifestCronBackend`.
    """
    del initial_load  # kept for caller compatibility; both paths classify identically
    monitor_script = None
    urgent_monitor_script = None
    scripts_dir = resolve_scripts_dir(ctx, config)
    if scripts_dir is not None:
        try:
            monitor_script = ensure_lookback_monitor_script(
                config, scripts_dir)
        except Exception as exc:
            state.log("warning", "monitor_script_failed", str(exc))
        try:
            urgent_monitor_script = ensure_urgent_monitor_script(
                config, scripts_dir)
        except Exception as exc:
            state.log("warning", "urgent_monitor_script_failed", str(exc))
    home_target = None
    if config.delivery_route in ("home", "active_chat") \
            and not config.delivery_channel:
        home_target, _ = resolve_home_channel_platform(config, ctx=ctx)
    jobs = desired_jobs(
        config,
        monitor_script=monitor_script,
        urgent_monitor_script=urgent_monitor_script,
        home_target=home_target,
    )
    backend: CronBackend = DispatchCronBackend(ctx)
    try:
        lines = backend.register(jobs)
        return backend, lines
    except CronToolUnavailableError as exc:
        state.log("info", "cron_dispatch_deferred", str(exc))
        deferred = DeferredCronBackend()
        return deferred, deferred.register(jobs)
    except Exception as exc:
        state.log("error", "cron_dispatch_failed", str(exc))
        fallback = ManifestCronBackend(config.data_dir)
        return fallback, fallback.register(jobs)
