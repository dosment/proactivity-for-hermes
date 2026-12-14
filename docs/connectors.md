# Adding Connectors (Source Adapters)

`proactivity-for-hermes` polls external systems through a small, uniform
`SourceAdapter` interface so every source automatically gets dedupe,
watermarks, look-ahead (`upcoming`), verification before delivery,
quiet hours, volume capping, and feedback handling.

There are three ways to add a new source, from least code to most control:

1. **Zero-code MCP connector** (`type: "mcp"`) — reuse any MCP server
   already connected to Hermes.
2. **Zero-code Hermes plugin tool connector** (`type: "tool"`) — reuse
   tools registered by another Hermes plugin (such as the bundled
   `google` plugin).
3. **Native Python `SourceAdapter`** — full control over pagination,
   threads, rate limits, auth headers, `upcoming()`, and cheap
   urgent-lane monitor fingerprinting (e.g., Slack `#47`, HubSpot `#48`).

---

## Path 1: Zero-code MCP connector (`type: "mcp"`)

Best when Hermes already talks to the service over MCP (Google Calendar,
Gmail, Linear, Notion, Todoist, etc.).

### 1. Grant Hermes MCP access

Hermes denies plugin MCP calls by default. Allowlist the server name in
`~/.hermes/config.yaml`:

```yaml
plugins:
  entries:
    proactivity:
      mcp_allowlist:
        - my-mcp-server
```

### 2. Configure the source in `config.json`

Add an entry under `adapters.<name>` in
`<HERMES_HOME>/plugin-data/proactivity/config.json`:

```json
{
  "adapters": {
    "linear": {
      "type": "mcp",
      "server": "linear",
      "kind": "task",
      "list_tool": "list_issues",
      "list_args": {"assignee": "me", "limit": 30},
      "since_arg": "updatedAfter",
      "since_format": "iso",
      "get_tool": "get_issue",
      "get_id_arg": "id",
      "get_args": {},
      "upcoming_tool": "list_issues",
      "upcoming_start_arg": "dueAfter",
      "upcoming_end_arg": "dueBefore",
      "items_path": "issues",
      "fields": {
        "id": "id",
        "timestamp": ["updatedAt", "createdAt"],
        "starts_at": ["dueDate"],
        "summary": "title",
        "status": "state.name",
        "description": "description"
      }
    }
  }
}
```

Field mapping rules (`proactivity/adapters/mcp_adapter.py`):
- Dotted paths (`"state.name"`, `"start.dateTime"`) traverse nested dicts.
- Lists of paths (`["start.dateTime", "start.date"]`) act as fallbacks.
- `fields.status` + `done_values` (case-insensitive): configures nested
  status extraction (exposed as `payload["status"]`) and filters closed
  items out of `upcoming()` (`#45`).
- Date-only `starts_at` / `due` values span the full local day in
  `Config.timezone` (or system tz) so items due *today* match morning
  looks (`#43`).
- `max_items`: caps mapped items to the newest N and reports overflow
  counts in `brief["truncated_sources"]` (`#46`).
- `since_format`: `"iso"` (UTC ISO-8601) or `"epoch"` (float seconds).
- If `get_tool` is omitted, `fetch()` runs `list_tool` once per look
  and verifies all evidence items against the cached snapshot (`#46`).
- `urgent_monitor: true` (plus optional `monitor_tool` / `monitor_args`):
  enables plugin-side fingerprinting into `state.db` (`source_fingerprints`)
  via `ctx.spawn_task` / `proactivity_urgent_fingerprint` so
  `proactivity-urgent-monitor.py` wakes on MCP changes (`#44`).
- Any MCP error or `PermissionError` is wrapped as `SourceUnavailable`
  so one failing server never breaks the rest of a look.
- **Note:** Hermes truncates `ctx.call_mcp` responses at ~64 KB, so keep
  `list_args` bounded (`limit` / `maxResults`).

### MCP Presets (Linear, HubSpot, Slack)

Allowlist the servers in `~/.hermes/config.yaml`:

```yaml
plugins:
  entries:
    proactivity:
      mcp_allowlist:
        - linear
        - hubspot
        - slack
```

Example `adapters` entries in `config.json`:

```json
{
  "adapters": {
    "linear": {
      "type": "mcp",
      "server": "linear",
      "kind": "task",
      "list_tool": "list_issues",
      "list_args": {"assignee": "me", "limit": 30},
      "since_arg": "updatedAfter",
      "get_tool": "get_issue",
      "get_id_arg": "id",
      "upcoming_start_arg": "dueAfter",
      "upcoming_end_arg": "dueBefore",
      "items_path": "issues",
      "max_items": 25,
      "done_values": ["completed", "canceled", "cancelled", "done"],
      "urgent_monitor": true,
      "fields": {
        "id": "id",
        "timestamp": ["updatedAt", "createdAt"],
        "starts_at": "dueDate",
        "status": ["state.type", "state.name"],
        "summary": "title",
        "description": "description"
      }
    },
    "hubspot_mcp": {
      "type": "mcp",
      "server": "hubspot",
      "kind": "deal",
      "list_tool": "search_deals",
      "list_args": {"limit": 25},
      "get_tool": "get_deal",
      "get_id_arg": "dealId",
      "items_path": "results",
      "max_items": 25,
      "done_values": ["closedwon", "closedlost", "completed"],
      "fields": {
        "id": "id",
        "timestamp": "properties.hs_lastmodifieddate",
        "starts_at": "properties.closedate",
        "status": "properties.dealstage",
        "summary": "properties.dealname"
      }
    },
    "slack_mentions": {
      "type": "mcp",
      "server": "slack",
      "kind": "message",
      "list_tool": "search_messages",
      "list_args": {"query": "to:me OR @me", "count": 20},
      "items_path": "messages.matches",
      "max_items": 20,
      "urgent_monitor": true,
      "fields": {
        "id": "iid",
        "timestamp": "ts",
        "summary": "text",
        "from": "username"
      }
    }
  }
}
```

> Prefer the built-in native adapters (`adapters.slack` with `SLACK_BOT_TOKEN`
> and `adapters.hubspot` with `HUBSPOT_ACCESS_TOKEN`) when you want direct
> zero-MCP polling, thread verification, and standalone urgent-monitor
> fingerprinting; see `README.md` for their config blocks.

---

## Path 2: Zero-code Hermes plugin tool connector (`type: "tool"`)

Best when another installed Hermes plugin already exposes tools via
Hermes's tool registry (for example, Hermes's bundled `google` plugin).

Configure with `"type": "tool"` instead of `"mcp"` (no `server` or
`mcp_allowlist` needed):

```json
{
  "adapters": {
    "google_calendar": {
      "type": "tool",
      "kind": "event",
      "list_tool": "google_calendar_list_events",
      "list_args": {"calendar_id": "primary", "max_results": 25},
      "get_tool": "google_calendar_get_event",
      "get_id_arg": "event_id",
      "upcoming_start_arg": "time_min",
      "upcoming_end_arg": "time_max",
      "items_path": "events",
      "fields": {
        "id": "id",
        "timestamp": "updated",
        "starts_at": ["start.dateTime", "start.date"],
        "ends_at": ["end.dateTime", "end.date"],
        "summary": "summary"
      }
    }
  }
}
```

`ToolAdapter` shares the exact same mapping engine as `McpAdapter`,
invoking `ctx.dispatch_tool(tool, args)`.

---

## Path 3: Native Python `SourceAdapter`

Use a native adapter when a connector needs custom pagination, thread
walking, API-specific filtering, rich `upcoming()` semantics, or
zero-LLM urgent-lane monitor fingerprinting.

### 1. Implement `SourceAdapter` (`proactivity/adapters/<service>.py`)

Keep the plugin **standard-library only** (`urllib.request`, `json`,
`datetime`, `zoneinfo`, etc.). Subclass `SourceAdapter` from
`proactivity/adapters/base.py`:

```python
from .base import Item, SourceAdapter, SourceUnavailable

class MyServiceAdapter(SourceAdapter):
    name = "myservice"

    def __init__(self, settings: dict):
        self.token_env = settings.get("token_env", "PROACTIVITY_MYSERVICE_TOKEN")
        self._request = settings.get("_request")  # test seam

    def poll(self, since: float) -> list[Item]:
        """Return items created or changed strictly after `since` (epoch seconds)."""
        ...

    def fetch(self, source_id: str) -> Optional[Item]:
        """Re-fetch one item by `source_id` for VerificationGate.

        - Return the fresh Item if it still exists.
        - Return None ONLY when the item is truly deleted/archived/cancelled.
        - Raise SourceUnavailable on network errors, 429, 5xx, or missing creds.
        """
        ...

    def upcoming(self, window_start: float, window_end: float) -> list[Item]:
        """Optional (#34): return items starting or due overlapping
        [window_start, window_end], even when unchanged since watermark."""
        return []
```

### 2. Required invariants (do not skip)

- **Strict `poll(since)`:** Return only items with `item.timestamp > since`.
  `LookEngine` clamps watermarks to `now`, so clock-skewed future
  timestamps won't poison watermarks, and `PluginRuntime.start()`
  baselines new adapters at `now` on first install.
- **Stable `source_id` and `content_hash()`:**
  - `Item.content_hash()` hashes `Item.payload` deterministically.
  - Exclude volatile/server-regenerated fields (like iCalendar `DTSTAMP`
    or ephemeral request IDs) from `payload`, or every `fetch()` will
    look "changed" and force unnecessary rebuilds.
  - `poll()`, `upcoming()`, and `fetch()` MUST produce identical
    `payload` dicts (and therefore identical `content_hash()`) for the
    same unchanged record.
- **`SourceUnavailable` vs. `None` in `fetch()`:**
  - `None` tells `VerificationGate` the fact is gone → candidate is **dropped**.
  - `SourceUnavailable` (or any exception) tells `VerificationGate` the
    source is unreachable → candidate is **held** and retried on later
    looks (never delivered unverified).
- **Never store secrets in `config.json` or generated scripts:**
  - Accept a `token_env` / `password_env` setting naming an environment
    variable, read it at call time via `os.environ.get(...)`, and raise
    `SourceUnavailable` when unset.
  - For HTTP auth headers with `urllib.request`, use
    `req.add_unredirected_header("Authorization", ...)` so redirects
    cannot leak credentials to another host.
- **Timezone handling for `upcoming()`:**
  - Accept optional `timezone` (inherited from `Config.timezone`,
    falling back to `datetime.now().astimezone().tzinfo`).
  - Interpret date-only values (`YYYY-MM-DD`) as spanning the full local
    day `[00:00 local, next_day 00:00 local)` and test overlap
    (`end >= window_start and start <= window_end`) so items due *today*
    still surface in a morning look.
  - Populate `payload["starts_at"]` (epoch float) or `payload["due"]`
    so `upcoming_seen` dedupe and `low`-level deadline ranking work
    automatically.
- **Testability seam:** Accept an optional `_request` (or equivalent
  callable) in `settings` so unit tests run completely offline without
  monkeypatching globals.

### 3. Wire into the plugin

1. **Adapter registry** (`proactivity/adapters/__init__.py`):
   Export the adapter and wire it in `build_adapters(config, ctx=None)`
   (forwarding `config.timezone` if the adapter uses dates/times).
2. **Urgent-lane monitor (optional, `#35`)**:
   - In `proactivity/triggers.py` (`ensure_urgent_monitor_script` &
     `_URGENT_MONITOR_TEMPLATE`), embed only non-secret coordinates +
     the `token_env` name (never the token value) and add a cheap
     fingerprint helper (e.g., latest `ts`, `UIDNEXT`, `ctag/etag`, or
     `limit=1` descending `lastmodified` search).
   - In `proactivity/runtime.py` (`tool_status`), append the adapter's
     `token_env` to `urgent_passthrough` when `urgent.enabled` is true
     so `/proactivity status` reminds the user to list it in Hermes's
     `terminal.env_passthrough`.
3. **Permissions & outbound actions:**
   Read-only polling needs no new action categories. If the agent will
   propose outbound actions against the service, use the existing
   vocabulary in `proactivity/gates.py` (consequential categories like
   `send_message` / `contact_person` always park for user approval;
   unknown categories also park safely by default).
4. **Docs:** Document the `adapters.<name>` config block, required API
   scopes/tokens, and any visibility boundaries in `README.md`.

### 4. Test checklist

Add unit tests (offline, using the `_request` seam) covering:
- `poll(since)`: strict `> since` filtering, timestamp conversion, empty
  results, and noise/self filtering.
- `fetch(source_id)`: unchanged item (`content_hash()` matches `poll()`),
  edited item (hash changes), deleted/archived item (`None`), and
  transient HTTP `429`/5xx/missing-env (`SourceUnavailable`).
- `upcoming(window_start, window_end)` (if implemented): approaching
  items, completed/closed items excluded, and non-UTC timezone test
  (e.g., `America/Chicago` morning look finding a date-only item due today).
- `build_adapters()` instantiation from `Config`.
- Urgent monitor script test (if added): verifies secrets are never
  written into the script and that remote changes alter stdout.
- Full verification:
  ```bash
  TZ=America/Chicago python3 -W default -m unittest discover -s tests -t .
  TZ=UTC python3 -W default -m unittest discover -s tests -t .
  hermes plugins validate .
  ```
