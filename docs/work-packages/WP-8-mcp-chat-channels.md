# `WP-8` — Bidirectional ChatOps via Thin MCP Channel Plugins (`fenod`)

## 1. Objective & Architectural Context

Extend `fenod`'s Host-Side MCP Plugin runtime (`WP-7`) so chat platforms (**Discord**, **Slack**, **WhatsApp**, **Telegram**, **Matrix**, etc.) run as **stateless, polyglot MCP Channel Plugins** while `fenod` retains 100% ownership of durable state, RBAC authorization, thread-to-run bindings, and zero-token status coalescing.

This avoids building a monolithic multi-SDK chat bridge in Rust and lets users write or drop in ~150-line plugins in whatever ecosystem has the best SDK (e.g., Go `whatsmeow` or TS `Baileys` for WhatsApp, TS `@slack/bolt` for Slack Socket Mode, Rust `serenity` or TS `discord.js` for Discord) without exposing `state.db`, LLM keys, or approval logic to plugin processes.

### Hard Invariants (MUST NOT Be Violated)
1. **Zero LLM Tokens for Telemetry & Approvals:** Status card updates (`feno_chat.upsert_status`), run completion notices (`feno_chat.finish_run`), steering reaction acks (`feno_chat.ack_input`), and approval button prompts (`feno_chat.prompt_approval`) are invoked *deterministically by `fenod` in Rust*—NEVER via LLM tool calls.
2. **Strict Dual-Visibility Tool Partitioning:** Any tool advertised by an MCP plugin whose remote name starts with `feno_chat.` MUST be stripped from the `Vec<ToolSpec>` sent to LLM providers. Non-reserved tools on the same plugin (e.g., `read_thread`, `search_messages`) remain eligible for LLM exposure as `mcp.<plugin_id>.<tool_name>` under normal `WP-7` `expose_tools`, `readonly_tools`, and `[agents.policy]` rules.
3. **Platform Identity Pinning (Anti-Spoofing):** Each chat plugin is bound in `fenod.toml` to a single `chat_platform = "<slug>"` (e.g., `"slack"`). Inbound frames from that plugin process MUST have their `platform` overridden/validated against that configured slug so a buggy or compromised WhatsApp plugin can never spoof `slack:U049ADMIN` approver credentials.
4. **Centralized RBAC on Immutable Actor IDs:** Plugins report raw immutable platform user IDs (Slack Member ID `U049...`, Discord Snowflake `1849...`, WhatsApp E.164 `+16035550199`, Matrix MXID `@user:domain`). `fenod` evaluates `viewer` / `steerer` / `approver` permissions against `[chat.rbac]` before touching `events`, `run_steering`, or `approvals`.
5. **Durable At-Least-Once Outbound Delivery:** `fenod` persists outbound lifecycle transitions in `notification_outbox` inside the *same* SQLite WAL transaction as `runs` / `approvals` mutations, coalescing high-frequency `RUNNING` step updates in memory (default: max 1 edit per 3 seconds per bound thread) while delivering `WAITING_APPROVAL`, `COMPLETED`, and `FAILED` transitions immediately.

---

## 2. File Ownership Boundaries

* **Depends On:** `WP-1` (`crates/feno-protocol`), `WP-5` (`orchestrator.rs`, `control.rs`), and `WP-7` (`crates/fenod/src/mcp_host/`).
* **Files Created / Modified:**
  * `migrations/0002_chat_channels.sql` — Adds `notification_outbox` and `chat_thread_bindings` tables.
  * `crates/feno-protocol/src/config.rs` — Adds `ChatConfig`, `ChatRbacConfig`, `AgentChatRouteConfig`, and optional `chat_platform` / `live_edits` fields on `McpPluginConfig`.
  * `crates/feno-protocol/src/chat.rs` — Typed serde structs for `feno_chat.*` MCP tool arguments/results and `notifications/feno.chat.inbound` JSON-RPC payloads.
  * `crates/fenod/src/mcp_host/stdio.rs` & `http.rs` — Intercepts server-to-client `notifications/feno.chat.inbound` frames on the full-duplex stdio reader (and exposes `POST /v1/chat/inbound` on `control.sock` for HTTP-mode plugins), forwarding them into an `mpsc::Sender<VerifiedInboundChatEvent>`.
  * `crates/fenod/src/mcp_host/mod.rs` — Filters `feno_chat.*` out of `tool_specs_for_agent()` and exposes `call_system_tool(plugin_id, "feno_chat.*", payload)` for `fenod`'s internal dispatcher.
  * `crates/fenod/src/chat/mod.rs` — Top-level `ChatCoordinator` wiring outbound outbox worker + inbound event router.
  * `crates/fenod/src/chat/coalescer.rs` — Per-thread token-bucket coalescer (3s edit throttle for rich-edit platforms; milestone-only filter for append-only messengers like WhatsApp).
  * `crates/fenod/src/chat/rbac.rs` — Actor authorization (`Viewer`, `Steerer`, `Approver`) + fallback text command parser (`approve`, `deny: <note>`, `#<short_code>`).
  * `crates/fenod/src/store.rs` — Transactional outbox writes inside `append_step`, `park_for_approval`, and `transition_run_state`, plus thread/message binding CRUD.

---

## 3. SQLite Schema Delta (`migrations/0002_chat_channels.sql`)

```sql
-- 1. Transactional outbox for guaranteed milestone & approval delivery
CREATE TABLE IF NOT EXISTS notification_outbox (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    agent_id          TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    kind              TEXT NOT NULL CHECK (kind IN (
                          'RUN_STARTED', 'APPROVAL_REQUESTED', 'STEERING_CONSUMED',
                          'RUN_COMPLETED', 'RUN_FAILED', 'RUN_CANCELLED'
                      )),
    payload_json      TEXT NOT NULL,
    delivered_at      INTEGER,                  -- Null until fanned out to all bound/routed channels
    retry_count       INTEGER NOT NULL DEFAULT 0,
    next_attempt_at   INTEGER NOT NULL DEFAULT 0,
    created_at        INTEGER NOT NULL
);

-- 2. Bidirectional mapping between fenod runs/approvals and platform threads/messages
CREATE TABLE IF NOT EXISTS chat_thread_bindings (
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    short_code        TEXT NOT NULL,            -- 4-char uppercase suffix of run ULID (e.g. "8Q2K") for WhatsApp
    plugin_id         TEXT NOT NULL,            -- Key in [mcp_plugins.<id>]
    platform          TEXT NOT NULL,            -- e.g., 'slack', 'discord', 'whatsapp'
    channel_id        TEXT NOT NULL,            -- Channel ID, Room ID, or E.164 chat ID
    thread_id         TEXT NOT NULL,            -- Slack thread_ts, Discord ThreadId, or WhatsApp root wamid
    status_msg_id     TEXT,                     -- Pinned status card message ID for in-place edits
    created_by_actor  TEXT,                     -- e.g., 'slack:U049XYZ' (grants Steerer ownership on own runs)
    updated_at        INTEGER NOT NULL,
    PRIMARY KEY (run_id, plugin_id, channel_id)
);

-- Fast reverse lookup when a user replies inside a thread or quotes a WhatsApp message
CREATE INDEX IF NOT EXISTS idx_chat_bindings_reverse
    ON chat_thread_bindings(plugin_id, channel_id, thread_id);

CREATE INDEX IF NOT EXISTS idx_chat_bindings_shortcode
    ON chat_thread_bindings(short_code, updated_at DESC);

-- Maps rendered approval card message IDs to approval_id for emoji/quoted-reply fallbacks
CREATE TABLE IF NOT EXISTS chat_approval_messages (
    plugin_id         TEXT NOT NULL,
    channel_id        TEXT NOT NULL,
    message_id        TEXT NOT NULL,
    approval_id       TEXT NOT NULL REFERENCES approvals(id) ON DELETE CASCADE,
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    PRIMARY KEY (plugin_id, channel_id, message_id)
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
    ON notification_outbox(next_attempt_at, id) WHERE delivered_at IS NULL;
```

---

## 4. Configuration Contract (`fenod.toml` Additions)

```toml
# --- Chat Channel MCP Plugins (extends [mcp_plugins.<id>] from WP-7) ---

[mcp_plugins.slack_chat]
transport = "stdio"
command = "node"
args = ["/opt/feno-plugins/mcp-slack/dist/index.js"]
chat_platform = "slack"                     # Marks plugin as a Chat Channel & pins platform slug
supports_live_edits = true                  # true = 3s live-edited status card; false = milestones only
env_passthrough = ["PATH"]
[mcp_plugins.slack_chat.env_from_host]
SLACK_APP_TOKEN = "FENO_SLACK_APP_TOKEN"     # xapp-... (Socket Mode: zero open firewall ports)
SLACK_BOT_TOKEN = "FENO_SLACK_BOT_TOKEN"     # xoxb-...

[mcp_plugins.discord_chat]
transport = "stdio"
command = "/usr/local/bin/feno-mcp-discord"
chat_platform = "discord"
supports_live_edits = true
env_passthrough = ["PATH"]
[mcp_plugins.discord_chat.env_from_host]
DISCORD_BOT_TOKEN = "FENO_DISCORD_BOT_TOKEN"

[mcp_plugins.whatsapp_chat]
transport = "stdio"
command = "/usr/local/bin/feno-mcp-whatsapp" # e.g., Go whatsmeow or WAHA REST wrapper
chat_platform = "whatsapp"
supports_live_edits = false                 # Suppresses step edits; sends milestones + [#XXXX] tags
env_passthrough = ["PATH", "HOME"]
[mcp_plugins.whatsapp_chat.env_from_host]
WAHA_API_KEY = "FENO_WAHA_API_KEY"

# --- Global Chat Coalescing & RBAC ---

[chat]
status_edit_interval_ms = 3000              # Per-thread token bucket for feno_chat.upsert_status
diff_preview_max_chars = 1800               # Truncate git diff previews inside approval cards

[chat.rbac]
# Format: "<chat_platform>:<immutable_actor_id>"
approvers = [
    "slack:U049XYZ123",
    "discord:184920112233445566",
    "whatsapp:+16035550199"
]
steerers = [
    "slack:U051TEAMMATE"
]
viewers = ["*"]                             # Unlisted users in shared channels cannot trigger/approve

# --- Per-Agent Channel Routing ---

[[agents]]
id = "core-maintainer"
# ... existing agent config ...

[agents.chat]
# Default channels notified when runs start from non-chat triggers (git_poll, heartbeat, webhook):
announce_channels = [
    "slack_chat:C06ABC123",                 # "<plugin_id>:<channel_id>"
    "discord_chat:1209384756102938",
    "whatsapp_chat:+16035550199"
]
mention_approvers_on_gate = true
```

---

## 5. Wire Protocol Contract (`crates/feno-protocol/src/chat.rs`)

### 5.1 Outbound Orchestrator-Only MCP Tools (`fenod` → Plugin via `tools/call`)

Every Chat Channel MCP Plugin MUST implement these four `feno_chat.*` tools. `fenod` strips all `feno_chat.*` tools before constructing LLM prompts.

#### 1. `feno_chat.upsert_status`
Creates the root status card (and platform thread) when `thread_id` / `status_msg_id` are `null`, or edits the existing pinned card in place when provided.
* **Arguments:**
  ```json
  {
    "channel_id": "C06ABC123",
    "thread_id": null,
    "status_msg_id": null,
    "run_id": "01JF8Q9M2P7X4R3K8Q2K",
    "short_code": "8Q2K",
    "agent_id": "core-maintainer",
    "mode": "mutating",
    "state": "RUNNING",
    "goal": "Fix DNS-rebinding edge case in croft/proxy.rs",
    "step_current": 4,
    "step_budget": 25,
    "active_tool": "shell.exec (cargo test -p fenod)",
    "cache_hit_pct": 92,
    "show_cancel_button": true
  }
  ```
* **Result (`structuredContent` or JSON text body):**
  ```json
  {
    "thread_id": "1733948102.001400",
    "status_msg_id": "1733948102.001400"
  }
  ```

#### 2. `feno_chat.prompt_approval`
Posts an interactive approval card inside the bound thread (or with `[#8Q2K]` header on WhatsApp).
* **Arguments:**
  ```json
  {
    "channel_id": "C06ABC123",
    "thread_id": "1733948102.001400",
    "run_id": "01JF8Q9M2P7X4R3K8Q2K",
    "short_code": "8Q2K",
    "approval_id": "01JF8R1Z99ABC",
    "agent_id": "core-maintainer",
    "tool_name": "git.remote.push_branch",
    "tool_args_preview": "{\"branch\": \"fix/proxy-ipv6-ula\"}",
    "risk_summary": "Pushes branch fix/proxy-ipv6-ula (2 commits) to origin",
    "diff_preview": "@@ -84,6 +84,9 @@ fn is_global_ip(ip: IpAddr) -> bool {\n+    if is_ipv6_ula(ip) { return false; }",
    "mention_actor_ids": ["U049XYZ123"]
  }
  ```
* **Result:** `{"message_id": "1733948188.004200"}` *(stored in `chat_approval_messages`)*.

#### 3. `feno_chat.finish_run`
Posts final outcome message (and updates pinned card state if `status_msg_id` is present).
* **Arguments:**
  ```json
  {
    "channel_id": "C06ABC123",
    "thread_id": "1733948102.001400",
    "status_msg_id": "1733948102.001400",
    "run_id": "01JF8Q9M2P7X4R3K8Q2K",
    "short_code": "8Q2K",
    "agent_id": "core-maintainer",
    "state": "COMPLETED",
    "summary_markdown": "Added IPv6 ULA/link-local rejection tests and pushed `fix/proxy-ipv6-ula`."
  }
  ```
* **Result:** `{"message_id": "1733948250.009100"}`

#### 4. `feno_chat.ack_input`
Adds a lightweight reaction (or short reply fallback) to acknowledge inbound human messages (`👀` = queued in `run_steering`, `✅` = consumed by next turn, `⛔` = RBAC denied).
* **Arguments:**
  ```json
  {
    "channel_id": "C06ABC123",
    "message_id": "1733948199.002100",
    "reaction": "eyes"
  }
  ```
* **Result:** `{"ok": true}`

---

### 5.2 Inbound Events (Plugin → `fenod`)

* **Over `stdio` MCP:** Plugin writes a newline-delimited JSON-RPC 2.0 notification frame to `stdout` (`method = "notifications/feno.chat.inbound"`). `fenod`'s `stdio.rs` reader demultiplexes frames: frames with an `"id"` resolve in-flight `tools/call` `oneshot` channels; frames with `method == "notifications/feno.chat.inbound"` route directly to `ChatCoordinator`.
* **Over `http` MCP:** Plugin sends `POST /v1/chat/inbound` over `$FENOD_CONTROL_SOCKET` (or Bearer-authenticated TCP) with header `X-Feno-Plugin-Id: <plugin_id>` and a per-plugin HMAC/token generated by `fenod`.

```json
{
  "jsonrpc": "2.0",
  "method": "notifications/feno.chat.inbound",
  "params": {
    "actor_id": "U049XYZ123",
    "channel_id": "C06ABC123",
    "thread_id": "1733948102.001400",
    "source_msg_id": "1733948199.002100",
    "reply_to_msg_id": null,
    "action": {
      "kind": "thread_message",
      "text": "Don't add a new crate—use std::net::Ipv6Addr methods directly."
    }
  }
}
```

#### Supported `params.action` Variants (`#[serde(tag = "kind", rename_all = "snake_case")]`)
1. **`trigger`**: `{"kind": "trigger", "agent_id": Option<String>, "mode": Option<RunMode>, "prompt": String}` — Emitted on `@feno <prompt>` or `/feno` slash command in a root channel.
2. **`thread_message`**: `{"kind": "thread_message", "text": String}` — Emitted when a user replies inside a thread, quotes a bot message (`reply_to_msg_id`), or sends a DM.
3. **`approval_decision`**: `{"kind": "approval_decision", "approval_id": String, "approved": bool, "note": Option<String>}` — Emitted by interactive `[Approve]` / `[Deny]` / modal buttons.
4. **`cancel_run`**: `{"kind": "cancel_run", "run_id": String}` — Emitted by the `[Cancel Run]` button.

---

## 6. Routing, Coalescing & Text-Fallback Rules (`crates/fenod/src/chat/`)

### 6.1 Inbound Resolution & WhatsApp Text Grammar (`rbac.rs` + `mod.rs`)
When `thread_message` arrives, `fenod` resolves context in this exact order:
1. **Direct Approval Reply Check:** If `reply_to_msg_id` matches a row in `chat_approval_messages` (or the bound `run_id` is currently `WAITING_APPROVAL` and text matches the approval grammar below):
   * `approve` | `yes` | `lgtm` → maps to `approval_decision { approved: true, note: None }`.
   * `deny` | `no` | `deny: <reason>` | `reject: <reason>` → maps to `approval_decision { approved: false, note: Some(reason) }`.
2. **Short-Code Prefix Check (WhatsApp / SMS-style channels):** If text starts with `#XXXX ` (e.g., `#8Q2K deny: keep v1 flag` or `#8Q2K also check tests`), look up `run_id` via `idx_chat_bindings_shortcode`, strip the `#XXXX ` prefix, and apply step 1 (if approval grammar while `WAITING_APPROVAL`) or step 4 (steering).
3. **Thread Binding Lookup:** Look up `(plugin_id, channel_id, thread_id)` (or `reply_to_msg_id == thread_id`) in `chat_thread_bindings` to find `run_id`.
4. **Mid-Run Steering Injection:** Verify RBAC (`Approver`, or `Steerer` when `created_by_actor == actor` or listed in `steerers`). Insert into `run_steering`, call `feno_chat.ack_input(..., "eyes")`, and wake the run if `SLEEPING`. Once `orchestrator.rs` drains `run_steering` into a `TOOL_RESULT` / `USER` turn, emit `STEERING_CONSUMED` to flip the reaction to `"white_check_mark"`.
5. **Origin Channel Affinity:** If a run was triggered from chat (e.g., a Slack DM or specific Discord channel), bind *that* originating `(plugin_id, channel_id)` in `chat_thread_bindings` immediately so replies stay in the conversation where the user asked, rather than broadcasting noisy threads to unrelated `announce_channels`.

### 6.2 RBAC Matrix
| Action | `viewer` | `steerer` | `approver` |
| :--- | :---: | :---: | :---: |
| View status & milestone cards | Allowed | Allowed | Allowed |
| Trigger `readonly` run (`@feno explain...`) | Denied (`⛔`) | Allowed | Allowed |
| Steer / cancel **own** `readonly` run | Denied (`⛔`) | Allowed | Allowed |
| Trigger `mutating` run (`@feno fix...`) | Denied (`⛔`) | Denied (`⛔`) | Allowed |
| Steer or cancel **any** `mutating` run | Denied (`⛔`) | Denied (`⛔`) | Allowed |
| Decide `WAITING_APPROVAL` (`approve` / `deny`) | Denied (`⛔`) | Denied (`⛔`) | Allowed |

*(On RBAC denial, `fenod` logs an audit warning and calls `feno_chat.ack_input` with `"no_entry"`—never exposing internal stack traces or workspace data.)*

### 6.3 Two-Speed Outbound Coalescer (`coalescer.rs`)
* **Durable Milestones (`notification_outbox` poller):**
  * `RUN_STARTED`: For plugins with `supports_live_edits == true`, call `feno_chat.upsert_status` immediately to open the thread and store `(thread_id, status_msg_id)` in `chat_thread_bindings`. For `supports_live_edits == false` (WhatsApp), record the target channel binding lazily without sending noisy step chatter unless the run originated from a direct user message on that channel.
  * `APPROVAL_REQUESTED`: Immediately flush any pending status edit, then call `feno_chat.prompt_approval` on all bound/routed channels and record returned `message_id`s in `chat_approval_messages`.
  * `RUN_COMPLETED` / `RUN_FAILED` / `RUN_CANCELLED`: Immediately call `feno_chat.finish_run` and mark outbox row `delivered_at = now_ms()`.
  * Retry transient plugin errors with exponential backoff (`2s`, `5s`, `15s`, `60s`, max 8 retries) using `next_attempt_at`.
* **Ephemeral Step Telemetry (In-Memory Broadcast Listener):**
  * Subscribes to `fenod`'s internal step broadcast channel.
  * Ignores plugins where `supports_live_edits == false`.
  * For `supports_live_edits == true`, maintains a ` dirty: Option<StatusSnapshot>` + `last_edit: Instant` per `(run_id, plugin_id, channel_id)`. Edits fire at most once every `status_edit_interval_ms` (3000 ms), coalescing bursts of fast `fs.read_range` / `ripgrep` calls into a single smooth card update.

---

## 7. Verification & Acceptance Tests (`Done Criteria`)

Coding agents implementing `WP-8` MUST ship a mock stdio Chat Channel MCP binary in `crates/fenod/tests/fixtures/mock_chat_mcp.rs` and verify all six scenarios:

1. **Tool Visibility Isolation (`feno_chat_tools_hidden_from_llm_test`):**
   Register `mock_chat_mcp` advertising `feno_chat.upsert_status`, `feno_chat.prompt_approval`, `feno_chat.finish_run`, `feno_chat.ack_input`, and `read_channel_history`. Assert `tool_specs_for_agent()` includes `mcp.mock_chat.read_channel_history` and **never** includes any `feno_chat.*` tool in either `Mutating` or `Readonly` mode.
2. **Full-Duplex Stdio Demux (`stdio_inbound_notification_while_call_inflight_test`):**
   Hold a `tools/call` request open on `mock_chat_mcp`, have the child emit three `notifications/feno.chat.inbound` frames on `stdout` *before* returning the `tools/call` response, and assert all three inbound events route to `ChatCoordinator` while the RPC call resolves cleanly without frame corruption.
3. **Platform Anti-Spoofing & RBAC Enforcement (`rbac_and_platform_pinning_test`):**
   Configure `mock_chat_mcp` with `chat_platform = "whatsapp"` and `[chat.rbac] approvers = ["slack:U049ADMIN"]`. Have `mock_chat_mcp` emit an `approval_decision` claiming `"platform": "slack", "actor_id": "U049ADMIN"`. Assert `fenod` overrides platform to `"whatsapp"`, rejects `whatsapp:U049ADMIN`, leaves the `approvals` row `PENDING`, and sends `feno_chat.ack_input(..., "no_entry")`.
4. **Coalescing Rate-Limit Test (`status_edit_coalescing_test`):**
   Emit 15 rapid step events inside 400 ms on a run bound to both a `supports_live_edits = true` plugin and a `supports_live_edits = false` plugin. Assert the live-edit plugin receives at most 2 `feno_chat.upsert_status` calls (initial + trailing flush) and the `supports_live_edits = false` plugin receives 0 intermediate step calls.
5. **Interactive + Text-Fallback Approval Round-Trip (`chat_approval_and_denial_note_test`):**
   Park a run on `git.remote.push_branch`. Verify `feno_chat.prompt_approval` fires via `notification_outbox`. Simulate a WhatsApp quoted reply (`"#XXXX deny: squash commits first"`) from an authorized `approver`, assert `approvals.decision == 'DENIED'`, `runs.state` transitions back to `QUEUED`, and the model receives `USER_DENIED_ACTION: squash commits first` on the very next turn.
6. **Live Thread Steering & Reaction Lifecycle (`thread_steering_reaction_test`):**
   Simulate a `thread_message` inside an active run's `thread_id`. Verify `feno_chat.ack_input(..., "eyes")` fires immediately, the message lands in `run_steering`, the next tool turn appends `[USER STEERING]: ...`, and `feno_chat.ack_input(..., "white_check_mark")` fires once `consumed_by_seq` commits.