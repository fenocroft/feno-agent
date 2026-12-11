# `WP-9` — Additive MCP Event Sources (`io.modelcontextprotocol/events` Beta / SEP-3415)

## 1. Objective & Architectural Context

Extend `fenod`’s event ingress subsystem (`crates/fenod/src/ingress/`) with an **additive** MCP Events Beta (`io.modelcontextprotocol/events`, SEP-3415) consumer built atop the Host MCP Plugin runtime (`WP-7`).

**Crucial Design Constraint — Additive, Not Replacement:**
`fenod`’s built-in zero-dependency event sources (`git_poll`, `heartbeat`, `inotify`, `webhook`, and `cli`) **MUST remain untouched, first-class, and fully operational with zero MCP plugins configured.** MCP event sources act purely as an additional producer feeding the exact same `IngressSink` -> `events` SQLite table -> `TriageGate` pipeline as built-in triggers, plus an optional dynamic `events.watch_and_sleep` tool so active runs can yield while waiting on external MCP occurrences (such as CI completion).

```text
  Built-in Sources (WP-5 — Unchanged)
  ├── Heartbeat Scheduler ────────────┐
  ├── Git Mirror `ls-remote` Poller ──┤
  ├── Local `inotify` Watcher ────────┼──► Normalized `InboundTrigger` ──► `events` Table ──► Triage Gate
  └── Native HTTP / CLI Triggers ─────┤                                         ▲
                                      │                                         │ (or direct wake for
  Additive MCP Sources (WP-9)         │                                         │  `wake_run_id` watchers)
  └── `McpEventSupervisor` (Push / Poll / Webhook via WP-7 Plugins) ────────────┘
```

### Hard Invariants (MUST NOT Be Violated)
1. **Zero Regression to Built-In Ingress:** Built-in schedulers (`crates/fenod/src/ingress/schedulers.rs`) continue running natively in Rust without wrapping them in MCP subprocesses. If `[agents.mcp_events]` is empty or omitted, `McpEventSupervisor` performs zero work and spawns zero tasks.
2. **Unified `events` Table & Deduplication:** Every static MCP event occurrence normalizes into the existing `events` table (`source = 'mcp_event'`) with `dedupe_key = "mcp:{plugin_id}:{sub_id}:{event_id}"` so deduplication, audit logging, and Triage Gate logic remain single-path.
3. **Privilege Ceiling (`max_run_mode`):** Because upstream MCP event payloads (e.g., public GitHub issues, Sentry stack traces) are untrusted external input, each `[[agents.mcp_events]]` entry defines `max_run_mode` (`"readonly"` or `"mutating"`). Even if prompt-injected text inside `occurrence.data` convinces the `gate_model` to request `"mutating"`, `fenod` clamps the resulting run's mode to `min(inferred_mode, max_run_mode)`.
4. **Client-Owned Durable Watermarks:** Per SEP-3415, servers do not store client cursors across restarts. `fenod` MUST persist the latest `cursor` in SQLite *within the same transaction* that inserts the `events` row (or updates a `notifications/events/active` heartbeat) so crashes neither drop events nor re-trigger duplicate runs.
5. **NAT-First Delivery Negotiation:** Unless `daemon.public_webhook_base_url` is explicitly configured (e.g., Tailscale Funnel / Cloudflare Tunnel) or `"webhook"` is the server's sole supported delivery mode, `fenod` negotiates **`push` (`events/stream`) -> `poll` (`events/poll`)** so homelabs work with zero open firewall ports.

---

## 2. File Ownership Boundaries

* **Depends On:** `WP-1` (`crates/feno-protocol`), `WP-5` (`crates/fenod/src/ingress/`), and `WP-7` (`crates/fenod/src/mcp_host/`).
* **Files Untouched:** `crates/fenod/src/ingress/schedulers.rs` (built-in `heartbeat`, `git_poll`, `inotify` stay intact).
* **Files Created / Modified:**
  * `migrations/0003_mcp_events.sql` — Adds `mcp_event_subscriptions` table (no breaking changes to `events`; `events.source` already accepts `'mcp_event'` as `TEXT`).
  * `crates/feno-protocol/src/config.rs` — Adds optional `public_webhook_base_url: Option<String>` on `DaemonConfig` and `mcp_events: Vec<AgentMcpEventSourceConfig>` on `AgentConfig`.
  * `crates/feno-protocol/src/mcp_events.rs` — SEP-3415 wire DTOs (`EventDescriptor`, `EventOccurrence`, `EventsListResult`, `EventsPollParams/Result`, `EventsStreamParams`, `EventsSubscribeParams/Result`, Standard Webhooks verification helpers).
  * `crates/fenod/src/mcp_host/events_client.rs` — Extends `McpTransport` (`stdio` + Streamable HTTP) with `events/list`, `events/poll`, `events/stream`, `events/subscribe`, `events/unsubscribe`, `Mcp-Name` HTTP header injection, and `io.modelcontextprotocol/events` capability negotiation.
  * `crates/fenod/src/ingress/mcp_events.rs` — `McpEventSupervisor` managing per-subscription Push tasks, Poll scheduler loop, Webhook TTL renewal loop, `truncated` gap reconciliation, and dynamic `events.watch_and_sleep` tool handler.
  * `crates/fenod/src/control.rs` — Adds optional `POST /v1/mcp-webhooks/{sub_ulid}` endpoint (mounted only when `public_webhook_base_url` is set) with Standard Webhooks synchronous challenge + HMAC-SHA256 verification.

---

## 3. SQLite Schema Delta (`migrations/0003_mcp_events.sql`)

```sql
-- Tracks both static TOML-configured MCP event sources and dynamic mid-run watchers.
-- Built-in sources (git_poll, heartbeat, inotify, cli, webhook) do NOT use this table.
CREATE TABLE IF NOT EXISTS mcp_event_subscriptions (
    id                  TEXT PRIMARY KEY,         -- ULID (used in local webhook path /v1/mcp-webhooks/{id})
    agent_id            TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    plugin_id           TEXT NOT NULL,            -- Key in [mcp_plugins.<id>]
    event_name          TEXT NOT NULL,            -- Remote SEP-3415 event name (e.g., 'issue.labeled')
    args_json           TEXT NOT NULL,            -- Canonicalized JSON filter validated against inputSchema
    config_hash         TEXT,                     -- Non-null for static fenod.toml rows (reconciled on reload)
    delivery_mode       TEXT NOT NULL CHECK (delivery_mode IN ('push', 'poll', 'webhook')),
    max_run_mode        TEXT NOT NULL DEFAULT 'readonly'
                        CHECK (max_run_mode IN ('readonly', 'mutating')),
    bypass_triage       INTEGER NOT NULL DEFAULT 0,
    remote_sub_id       TEXT,                     -- Server-assigned ID (matched against X-MCP-Subscription-Id)
    webhook_secret      TEXT,                     -- 'whsec_<base64>' secret generated by fenod for webhook HMAC
    cursor              TEXT,                     -- Client-owned opaque SEP-3415 watermark (NULL = live from now)
    max_age_ms          INTEGER NOT NULL DEFAULT 300000, -- Bounded replay window on reconnect (default 5m)
    wake_run_id         TEXT REFERENCES runs(id) ON DELETE CASCADE, -- Non-null for dynamic watch_and_sleep
    wake_tool_use_id    TEXT,                     -- Pairs occurrence directly with waiting ToolResult on wake
    one_shot            INTEGER NOT NULL DEFAULT 0,
    status              TEXT NOT NULL CHECK (status IN ('ACTIVE', 'PAUSED', 'EXPIRED', 'ERROR')),
    last_error          TEXT,
    next_action_at      INTEGER,                  -- Next events/poll timestamp OR webhook 80%-TTL renewal time
    expires_at          INTEGER,                  -- Hard expiry for dynamic run watchers
    updated_at          INTEGER NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_mcp_subs_static_hash
    ON mcp_event_subscriptions(config_hash) WHERE config_hash IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_mcp_subs_scheduler
    ON mcp_event_subscriptions(status, delivery_mode, next_action_at);

CREATE INDEX IF NOT EXISTS idx_mcp_subs_remote_id
    ON mcp_event_subscriptions(remote_sub_id) WHERE remote_sub_id IS NOT NULL;
```

---

## 4. Configuration Contract (`fenod.toml` Additions)

Built-in fields (`heartbeat_interval`, `[[agents.repos]]` `poll_interval`, local `inotify` watches) remain exactly as specified in `SPEC.md`. Users opt into MCP event sources per agent via `[[agents.mcp_events]]`:

```toml
[daemon]
# ... existing daemon settings ...
# Optional: set ONLY if exposing `/v1/mcp-webhooks/*` via Tailscale Funnel / Cloudflare Tunnel.
# When empty/omitted, fenod strictly uses outbound-only 'push' (events/stream) or 'poll' (events/poll).
public_webhook_base_url = ""

# --- Existing Host MCP Plugins (WP-7) ---
[mcp_plugins.github]
transport = "stdio"
command = "/usr/local/bin/github-mcp-server"
args = ["stdio"]
env_passthrough = ["PATH"]
[mcp_plugins.github.env_from_host]
GITHUB_PERSONAL_ACCESS_TOKEN = "FENO_GITHUB_PAT"

[mcp_plugins.sentry]
transport = "http"
url = "https://mcp.sentry.io/mcp"
bearer_token_env = "FENO_SENTRY_TOKEN"

[[agents]]
id = "core-maintainer"
heartbeat_interval = "20m"                  # Built-in heartbeat still runs!

[[agents.repos]]                            # Built-in git_poll still runs!
id = "core-repo"
remote = "git@github.com:org/core-repo.git"
poll_interval = "5m"
watch_branches = ["main"]

# --- Additive MCP Event Sources (WP-9) ---
[[agents.mcp_events]]
plugin = "github"
event = "issue.labeled"
arguments = { owner = "org", repo = "core-repo", label = "feno-investigate" }
delivery = "auto"                           # "auto" | "push" | "poll" | "webhook"
max_replay_age_ms = 600000                  # Cap reconnect replay to 10 minutes
max_run_mode = "readonly"                   # Untrusted public issues clamped to ephemeral readonly worker
bypass_triage_gate = false

[[agents.mcp_events]]
plugin = "sentry"
event = "issue.regression"
arguments = { project = "core-api", environment = "production" }
delivery = "auto"
max_replay_age_ms = 300000
max_run_mode = "mutating"
bypass_triage_gate = false
```

---

## 5. SEP-3415 Protocol & State Machine Specification

### 5.1 Capability Discovery & Validation (`events_client.rs`)
1. **Extension Negotiation:** Every MCP request emitted by `events_client.rs` MUST include `"capabilities": { "extensions": { "io.modelcontextprotocol/events": {} } }` in `params._meta` (per MCP `2026-07-28` stateless capability passing, or during `initialize` on legacy stateful transports).
2. **Discovery (`events/list`):** On startup (and cached per `schema_cache_ttl_sec`), call `events/list` (paginating `nextCursor` if present).
   * Verify each configured `[[agents.mcp_events]]` `event` exists on the target plugin.
   * Validate `arguments` against the descriptor's `inputSchema` (using `jsonschema` crate) at config load / subscription creation time, failing fast on invalid filters.
3. **Streamable HTTP Header Rule:** Whenever calling `events/poll`, `events/stream`, `events/subscribe`, or `events/unsubscribe` over `transport = "http"`, attach HTTP header `Mcp-Name: <event_name>` so HTTP routing proxies never fail with `HeaderMismatch (-32020)`.

### 5.2 Delivery Mode Selection (`delivery = "auto"`)
Given `descriptor.delivery` (non-empty subset of `["poll", "push", "webhook"]`):
1. If `public_webhook_base_url` is non-empty AND `"webhook"` is supported -> select `webhook`.
2. Else if `"push"` is supported -> select `push`.
3. Else if `"poll"` is supported -> select `poll`.
4. Else (server *only* supports `"webhook"` and `public_webhook_base_url` is unset) -> log a clear configuration error marking subscription `status = 'ERROR'` (`"Plugin requires webhook delivery; set daemon.public_webhook_base_url"`).

### 5.3 The Three Transport Drivers (`ingress/mcp_events.rs`)

#### A. Push Driver (`events/stream`)
* Spawns a dedicated supervised Tokio task per `ACTIVE` push subscription.
* Sends `events/stream` with `{ name, arguments, cursor, maxAgeMs }`.
* Handles streaming JSON-RPC notifications associated with the request:
  * `notifications/events/active` (`{ cursor }`): Updates `mcp_event_subscriptions.cursor` in SQLite (advancing watermark across quiet periods) and resets a dead-connection watchdog timer (e.g., 120s).
  * `notifications/events/event` (`{ occurrence, truncated }`): Commits occurrence + new `occurrence.cursor` atomically via `ingest_occurrence()`.
* **Error & Reconnect Handling:**
  * On `InvalidCursor (-32023)`: Clear `cursor = NULL` in SQLite, emit a synthetic reconciliation warning into `events`, and reconnect immediately.
  * On EOF / transport timeout: Reconnect with exponential backoff (`1s -> 2s -> 5s -> 30s` + jitter) passing the last committed `cursor` and `maxAgeMs`.

#### B. Poll Driver (`events/poll`)
* Driven by a single central timer loop querying `WHERE status = 'ACTIVE' AND delivery_mode = 'poll' AND next_action_at <= now_ms()`.
* Calls `events/poll` with `{ name, arguments, cursor, maxAgeMs, limit: 50 }`.
* Processes `result.events` sequentially in a single SQLite transaction, advancing `cursor = result.cursor`.
* **Adaptive Cadence:** If `result.hasMore == true`, schedule `next_action_at = now_ms()` (immediate drain, capped at 10 consecutive pages before yielding). Otherwise set `next_action_at = now_ms() + result.nextPollMs.unwrap_or(30_000).max(1_000)`.
* On `InvalidCursor (-32023)`, reset `cursor = NULL` and retry on the next tick.

#### C. Webhook Driver (`events/subscribe` + `/v1/mcp-webhooks/{sub_id}`)
* **Secret Generation:** Generate 32 cryptographic random bytes (`rand::rngs::OsRng`), base64-encode them, and store `whsec_<base64>` in `webhook_secret`.
* **Registration & Synchronous Challenge:** Call `events/subscribe` with `{ name, arguments, endpoint: "{public_webhook_base_url}/v1/mcp-webhooks/{sub.id}", secret: webhook_secret }`.
  * While `events/subscribe` is in flight, the server issues a Standard Webhooks verification request (`GET` or `POST` challenge) to `/v1/mcp-webhooks/{sub.id}`. Verify the HMAC signature using `webhook_secret` before echoing the challenge response.
  * Persist returned `subscriptionId` in `remote_sub_id` and schedule renewal at `next_action_at = now_ms() + (granted_ttl_ms * 4 / 5)`.
* **Inbound Delivery (`POST /v1/mcp-webhooks/{sub_id}`):**
  * Enforce body size cap (`<= 256 KiB` -> `413 Payload Too Large`).
  * Validate `X-MCP-Subscription-Id` matches `remote_sub_id`.
  * Validate Standard Webhooks headers (`webhook-id`, `webhook-timestamp` within `±300s`, `webhook-signature` `v1,<base64_hmac_sha256>` over `"{webhook_id}.{webhook_timestamp}.{raw_body}"` using the decoded raw bytes after `whsec_`). Reject mismatches with `401 Unauthorized`.
  * Call `ingest_occurrence()` synchronously before returning `200 OK` (per SEP-3415, returning `5xx` allows the upstream server to retry safely because `dedupe_key` is idempotent).
* **Clean Teardown:** On subscription removal or dynamic watcher completion, call `events/unsubscribe` (`{ name, subscriptionId }`).

---

## 6. Occurrence Ingestion, Security Envelope & `events.watch_and_sleep`

### 6.1 `ingest_occurrence()` Pipeline
For each received `EventOccurrence { event_id, name, timestamp, data, cursor }` (plus optional `truncated: bool`):

1. **Payload Sanitization & Untrusted Framing:**
   Serialize `data` (truncating UTF-8 cleanly at 32 KiB if oversized) inside an explicit untrusted envelope so neither `gate_model` nor `worker_model` mistakes external user strings for system instructions:
   ```json
   {
     "envelope": "UNTRUSTED_EXTERNAL_MCP_EVENT",
     "plugin_id": "github",
     "event_name": "issue.labeled",
     "event_id": "evt_01J...",
     "timestamp": "2026-12-11T21:45:00Z",
     "gap_truncated": false,
     "max_run_mode": "readonly",
     "data": { ... }
   }
   ```
   *(If `truncated == true`, set `"gap_truncated": true` and prepend a reconciliation notice instructing the agent to query current state via read tools because prior occurrences were aged out while offline.)*

2. **Branch A — Static Agent Trigger (`wake_run_id IS NULL`):**
   * Inside one SQLite write transaction:
     * `INSERT OR IGNORE INTO events (id, agent_id, source, dedupe_key, payload_json, triage_status, created_at)` with `source = 'mcp_event'`, `dedupe_key = "mcp:{plugin_id}:{sub.id}:{event_id}"`, and `triage_status = if bypass_triage { 'ACCEPTED' } else { 'PENDING' }`.
     * `UPDATE mcp_event_subscriptions SET cursor = COALESCE(?new_cursor, cursor), updated_at = ?now WHERE id = ?sub_id`.
   * Signal `IngressNotify`. When `TriageGate` evaluates `'mcp_event'` rows, enforce `final_mode = clamp_mode(gate_result.mode, payload.max_run_mode)`.

3. **Branch B — Dynamic Run Watcher (`wake_run_id IS SOME`):**
   * Used when an active run called the host tool `events.watch_and_sleep`.
   * Inside one SQLite write transaction:
     * Append the matching `TOOL_RESULT` step (`idempotency_key = "watch_wake:{wake_run_id}:{wake_tool_use_id}"`) containing the untrusted event envelope directly into `run_steps` for `wake_run_id`.
     * If `one_shot == 1`, mark `mcp_event_subscriptions.status = 'EXPIRED'`.
     * Transition `runs.state` from `'SLEEPING'` -> `'QUEUED'` (if currently `SLEEPING`).
   * Signal `Orchestrator` `wake_signal` and spawn background cleanup (`events/unsubscribe` if webhook mode).

### 6.2 Built-In Host Tool: `events.watch_and_sleep`
Expose `events.watch_and_sleep` to `mutating` and `readonly` runs whenever at least one attached MCP plugin advertises `io.modelcontextprotocol/events`:
* **Arguments:** `{ "plugin": String, "event": String, "arguments": Value, "timeout_ms": u64 }` (capped at 24h).
* **Orchestrator Execution:** Validates `(plugin, event, arguments)` against the plugin's `events/list` schema, inserts an `ACTIVE` `one_shot = 1` row in `mcp_event_subscriptions` with `wake_run_id = run.id` and `wake_tool_use_id = call_id`, transitions `runs.state = 'SLEEPING'` *without* committing a `TOOL_RESULT` yet, and exits `execute_run` cleanly.
* **Expiry Sweep:** If `now_ms() >= expires_at` before any matching occurrence arrives, the scheduler commits a timeout `TOOL_RESULT` (`is_error: false`, `"WATCH_TIMEOUT_EXPIRED"`), marks the subscription `EXPIRED` (calling `events/unsubscribe` if needed), and flips the run back to `QUEUED` so the agent can inspect status or bail out gracefully.

---

## 7. Verification & Acceptance Tests (`Done Criteria`)

Coding agents implementing `WP-9` MUST build a mock SEP-3415 server (`crates/fenod/tests/fixtures/mock_events_mcp.rs`) supporting `events/list`, `events/poll`, `events/stream`, and `events/subscribe` and verify all six tests:

1. **Coexistence with Built-In Schedulers (`builtin_and_mcp_events_coexist_test`):**
   Boot `fenod` ingress with both a built-in `heartbeat` + `git_poll` source AND an MCP `push` event source active simultaneously. Verify all three insert normalized rows into `events` with their respective `source` tags (`'heartbeat'`, `'git_poll'`, `'mcp_event'`) and zero interference when `[agents.mcp_events]` is empty.
2. **Push Stream Watermark & `InvalidCursor` Recovery (`push_stream_cursor_and_reset_test`):**
   Stream 3 occurrences + 1 `notifications/events/active` heartbeat over `stdio`, kill the stream, assert SQLite holds cursor `#4`, reconnect asserting `fenod` sends `cursor = "#4"` + `maxAgeMs`, then have the mock return JSON-RPC `-32023 (InvalidCursor)` and verify `fenod` clears `cursor = NULL` and recovers automatically.
3. **Adaptive Poll Drain & `Mcp-Name` Header Test (`http_poll_burst_and_header_test`):**
   Against an HTTP mock server that rejects requests missing `Mcp-Name: ci.completed` with `-32020`, return `hasMore: true` on page 1 and `hasMore: false, nextPollMs: 15000` on page 2. Assert `fenod` drains page 2 immediately without sleeping, deduplicates repeated `eventId`s via `events.dedupe_key`, and schedules `next_action_at` ~15s out.
4. **Standard Webhooks HMAC & Replay Protection (`webhook_hmac_and_challenge_test`):**
   Verify `events/subscribe` passes the synchronous challenge handshake, accepts valid `v1,<hmac>` deliveries, rejects tampered bodies (`401`), rejects timestamps older than 5 minutes (`401`), rejects mismatched `X-MCP-Subscription-Id` (`400`), and renews TTL at 80% expiry.
5. **Privilege Ceiling Clamp (`untrusted_event_mode_clamp_test`):**
   Configure `max_run_mode = "readonly"` on a `github` `issue.labeled` subscription. Have a mocked `gate_model` return `{"wake": true, "mode": "mutating", "goal": "edit files"}` in response to a prompt-injected payload. Assert the created row in `runs` has `mode == "readonly"`.
6. **Dynamic `events.watch_and_sleep` Wake & Timeout (`watch_and_sleep_lifecycle_test`):**
   Have an active run emit `events.watch_and_sleep`, assert `runs.state == 'SLEEPING'` with zero unanswered-tool errors on restart, fire a matching occurrence on `mock_events_mcp`, and assert the run transitions to `QUEUED`, receives the `TOOL_RESULT` paired to `wake_tool_use_id`, and tears down the one-shot subscription.