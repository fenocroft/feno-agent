# Work Package 7 (`WP-7`): Host-Side MCP Plugin Subsystem (`fenod` External Integrations)

## 1. Objective & Architectural Context

Extend `fenod` so users can attach arbitrary external **Model Context Protocol (MCP)** servers (Jira, Linear, GitHub, GitLab, Forgejo, Plane, Notion, Sentry, etc.) directly in `fenod.toml` without baking bespoke REST/GraphQL clients into `fenod` or exposing API tokens inside `feno-croft` sandboxes.

### Hard Invariants (MUST NOT Be Violated)
1. **Host-Only Execution & Credential Isolation:** Host MCP plugins execute *exclusively* as child processes of `fenod` (stdio transport) or remote HTTP/SSE endpoints called by `fenod`. `feno-croft` containers/microVMs NEVER receive plugin environment variables, tokens, or direct network routes to plugin processes.
2. **Deterministic Tool Prefixing & KV-Cache Stability:** Tools discovered from plugin `<id>` MUST be namespaced as `mcp.<id>.<tool_name>`. Tool lists MUST be sorted lexicographically by full namespaced name and have their `inputSchema` keys recursively sorted via `feno_protocol::canonical::canonicalize_json` before prompt assembly so OpenAI/vLLM prefix caches and Anthropic `cache_control` breakpoints never invalidate across turns.
3. **Mandatory Policy Interception:** Every `mcp.<id>.*` call passes through `fenod`'s `PolicyEvaluator` (`Autonomous`, `RequireApproval`, `Deny`) prior to dispatch—identical to built-in host tools.
4. **Read-Only Run Filtering (`readonly` vs `mutating`):** For `runs.mode == "readonly"` (ephemeral worker runs), `fenod` MUST omit mutating plugin tools from the LLM tool schema *and* reject execution if invoked, using explicit config allowlists (`readonly_tools`) paired with MCP `ToolAnnotations` (`readOnlyHint == true` only when `trust_readonly_annotations = true`).
5. **Dual MCP Wire Compatibility:** Unlike `feno-croft` (which uses our internal stateless `2026-07-28` NDJSON framing), third-party community MCP servers overwhelmingly speak stateful **`2024-11-05` / `2025-03-26`** MCP (`initialize` -> `notifications/initialized` handshake) over stdio or Streamable HTTP, alongside newer **`2026-07-28`** servers. The host plugin client MUST support the standard `initialize` handshake automatically.

---

## 2. File Ownership Boundaries

* **Depends On:** `WP-1` (`crates/feno-protocol`), integrates cleanly alongside `WP-5` (`policy.rs` / `orchestrator.rs`).
* **Files Created / Modified:**
  * `crates/feno-protocol/src/config.rs` — Add `McpPluginConfig`, `McpTransportKind`, and `AgentMcpAttachment`.
  * `crates/fenod/src/mcp_host/mod.rs` — `McpPluginManager` registry, tool schema caching (`ttl`), namespace routing, and `RunMode` filtering.
  * `crates/fenod/src/mcp_host/stdio.rs` — Managed child-process stdio transport (clean env scrub, stderr tracing capture, crash backoff restart, `initialize` handshake).
  * `crates/fenod/src/mcp_host/http.rs` — Streamable HTTP / JSON-RPC client transport with custom bearer/header injection from host env vars (and `Mcp-Session-Id` session header tracking).
  * `crates/fenod/src/providers/{mod.rs,openai.rs,anthropic.rs}` — Bidirectional `^[a-zA-Z0-9_-]{1,64}$` wire tool-name codec (`mcp.linear.get_issue` <-> `mcp__linear__get_issue`).
  * `crates/fenod/src/policy.rs` & `crates/fenod/src/main.rs` — Register `mcp.<id>.*` inside the host `ToolRouter` dispatch table and `feno doctor`.

---

## 3. Configuration Contract (`fenod.toml` Additions)

Add top-level `[mcp_plugins.<id>]` definitions and per-agent `[[agents.mcp]]` attachments:

```toml
# --- Host-Side External MCP Servers ---

[mcp_plugins.linear]
transport = "stdio"                         # "stdio" | "http"
command = "npx"
args = ["-y", "@linear/mcp-server"]
env_passthrough = ["PATH", "HOME"]          # Scrub all other host env vars!
startup_timeout_ms = 15000
call_timeout_ms = 30000
schema_cache_ttl_sec = 3600
max_output_bytes = 16384                    # Head/tail truncate oversized JSON payloads
[mcp_plugins.linear.env_from_host]          # Maps child_env_key = "HOST_ENV_VAR_NAME"
LINEAR_API_KEY = "FENO_LINEAR_API_KEY"

[mcp_plugins.jira]
transport = "http"
url = "http://127.0.0.1:9100/mcp"
bearer_token_env = "FENO_JIRA_MCP_TOKEN"
extra_headers = {}
call_timeout_ms = 30000
schema_cache_ttl_sec = 3600
max_output_bytes = 16384

[mcp_plugins.forgejo]
transport = "stdio"
command = "/usr/local/bin/forgejo-mcp"
args = ["--url", "https://git.homelab.local"]
env_passthrough = ["PATH"]
[mcp_plugins.forgejo.env_from_host]
FORGEJO_TOKEN = "FENO_FORGEJO_TOKEN"

# --- Per-Agent Attachment & Read-Only Safety ---

[[agents]]
id = "core-maintainer"
# ... existing agent fields ...

[[agents.mcp]]
plugin = "linear"
# Glob patterns (against unprefixed remote tool names) exposed during `readonly` runs:
readonly_tools = ["get_*", "list_*", "search_*"]
# Optional filter restricting which tools from this server the agent ever sees:
expose_tools = ["get_*", "list_*", "search_*", "create_comment", "update_issue"]
trust_readonly_annotations = false          # Never trust 3rd-party annotations unless opted in

[agents.policy]
autonomous = [
    "fs.*", "search.*", "shell.*", "memory.*",
    "mcp.linear.get_*", "mcp.linear.list_*", "mcp.linear.search_*"
]
require_approval = [
    "git.remote.push_branch",
    "mcp.linear.create_comment",
    "mcp.linear.update_issue"
]
deny = [
    "git.remote.force_push",
    "mcp.linear.delete_*"
]
```

---

## 4. Detailed Subsystem Design

### 4.1 Child Environment Scrubbing (`stdio.rs`)
When spawning a `transport = "stdio"` plugin via `tokio::process::Command`:
1. Call `cmd.env_clear()` immediately so `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `FENOD_CONTROL_TOKEN`, and SSH agent sockets are **never** inherited by third-party Node/Python MCP binaries.
2. Re-inject only keys listed in `env_passthrough` plus resolved variables from `env_from_host` (fail plugin startup clearly if a required host env var is missing or empty).
3. Set `kill_on_drop(true)` and place the child in its own process group (`process_group(0)` on Unix) so daemon shutdown or plugin restarts never leave orphaned `npx` / Python subprocesses.
4. Pipe `stdout` to the newline-delimited JSON-RPC reader, `stdin` to the request writer, and spawn a background task draining `stderr` line-by-line into `tracing::warn!(plugin = %id, "{line}")`.

### 4.2 Lifecycle, Handshake, Wire Tool-Name Codec & Schema Caching
1. **Standard MCP Handshake:** Send JSON-RPC `initialize` (`protocolVersion = "2025-03-26"`, `capabilities: {}`, `clientInfo: {"name": "fenod", "version": "0.1.0"}`), followed immediately by `{"jsonrpc": "2.0", "method": "notifications/initialized"}`.
2. **Schema Discovery & Normalization:**
   * Call `tools/list` (handling pagination `nextCursor` if present).
   * Filter against `expose_tools` globs.
   * Canonical internal & policy name: `mcp.{plugin_id}.{remote_name}`.
   * **Provider Wire Encoding (`^[a-zA-Z0-9_-]{1,64}$`):** Replace `.` with `__` (`mcp__linear__get_issue`, deterministic hash-shortened if >64 chars) on outbound OpenAI & Anthropic requests and decode back to the exact canonical name when parsing `ToolUse` responses (for both built-in `fs.*` and `mcp.<id>.*` tools).
   * Recursively canonicalize `inputSchema` JSON keys (`BTreeMap`) and cache for `schema_cache_ttl_sec`.
3. **Crash Supervision:** Multiplex in-flight requests by ID; on unexpected `stdout` EOF, fail in-flight calls with a retriable `TOOL_EXEC_ERROR`, mark dead, and respawn lazily with exponential backoff (`1s -> 2s -> 5s -> 30s` cap) on subsequent calls.

### 4.3 `RunMode` Filtering & Output Truncation
* **`Mutating`:** Return all `expose_tools` for attached plugins.
* **`Readonly`:** Include a tool ONLY if it matches `readonly_tools` globs OR (`trust_readonly_annotations == true` AND `annotations.readOnlyHint == Some(true)`), and enforce the same check inside `dispatch()`.
* **Truncation:** Flatten MCP `result.content` items; if byte length exceeds `max_output_bytes` (default `16_384`), apply UTF-8-safe head/tail truncation (`4 KiB` head + banner + `12 KiB` tail, or proportional within `max_output_bytes`).

---

## 5. Verification & Acceptance Tests (`Done Criteria`)

1. **`stdio_env_isolation_test`:** Verify scrubbed host secrets do not leak into stdio MCP children while `env_from_host` mappings are injected cleanly.
2. **`wire_name_and_cache_stability_test`:** Verify `mcp.linear.get_issue` <-> `mcp__linear__get_issue` (`^[a-zA-Z0-9_-]{1,64}$`, including >64-char names) round-trips across OpenAI and Anthropic adapters and produces byte-identical tool JSON across 50 shuffled `tools/list` responses.
3. **`readonly_mode_blocks_mutations_test`:** Verify `readonly` runs omit unapproved plugin tools from schemas AND reject direct `dispatch()` calls.
4. **`mcp_approval_park_and_resume_test`:** Verify `require_approval = ["mcp.mock.create_comment"]` parks in `WAITING_APPROVAL` without invoking the MCP server, resumes after approval, and invokes the MCP server exactly once (backed by `tool_receipts` crash idempotency).
5. **`stdio_crash_recovery_and_truncation_test`:** Verify oversized `200 KiB` MCP payloads truncate cleanly to `<= max_output_bytes` on UTF-8 boundaries, and mid-session child `exit(1)` cleanly respawns and re-initializes on the next call.
