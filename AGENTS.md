# AGENTS.md — FenoCroft Workspace Guide

FenoCroft is a self-hosted, always-on background agent runtime for Linux workstations and homelabs (with a platform-agnostic OS sandbox seam for macOS). It strictly separates **privileged event listening, LLM inference, host MCP plugins, and external host mutations** (`fenod`) from **untrusted sandboxed tool execution** (`feno-croft`) running inside zero-image native OS sandboxes (`bubblewrap` / `sandbox-exec`), rootless Podman containers (`crun`), or hardware-isolated KVM MicroVMs (`krun` / `libkrun`). Use FenoCroft for the project and `feno` for the CLI, package, or technical identifier.

---

## 1. Source of Truth Documents

Before implementing or modifying any subsystem, read:
- **`docs/SPEC.md`** — System architecture, SQLite WAL schema, wire contracts, and REST/SSE API specification.
- **`docs/PLAN.md`** — Engineering implementation plan, Option B (`podman` + `krun` MicroVM) sandbox design, and critical bug fixes over `docs/reference-sketch/`.
- **`docs/TASKS.md`** — Granular work-package checklist (`WP-0` through `WP-6`). Keep task statuses (`[ ]`, `[~]`, `[x]`) up to date as work progresses.
- **`docs/work-packages/WP-1..10`** — Individual work-package scope & done criteria (including `WP-7-host-mcp-plugins.md`, `WP-8-mcp-chat-channels.md`, `WP-9-additive-mcp-event-sources.md`, and `WP-10-routine-playbooks.md`).
- **`docs/reference-sketch/`** — Early design sketches (`types.rs`, `store.rs`, `providers.rs`, `orchestrator.rs`). **Do NOT copy blindly**—apply all fixes documented in `docs/PLAN.md` Section 2.

---

## 2. Crate Glossary

- **`crates/feno-protocol`** — Pure-data shared crate (canonical turns/blocks, `BTreeMap` JSON schema canonicalization, `fenod.toml` config structs & validation including `CroftKind::Native`, `McpPluginConfig` / `AgentMcpAttachment`, `ChatConfig` / `ChatRbacConfig`, `AgentMcpEventSourceConfig`, and `RoutineSpec` / `parse_routine_playbook_markdown`, stateless MCP `2026-07-28` JSON-RPC 2.0 types, `feno_chat.*` ChatOps DTOs, SEP-3415 `io.modelcontextprotocol/events` DTOs, `/v1/routines/*` DTOs, and control-plane REST/SSE DTOs). **Zero async runtime or DB dependencies.**
- **`crates/feno-croft`** — Unprivileged stateless MCP guest server executed directly inside native OS sandboxes (`croft.kind = "native"`) or baked into `Containerfile.croft` (`localhost/feno-croft:latest`). Exposes `fs.*`, `search.*`, and `shell.*` tools with `/tmp/artifacts/{call_id}.log` spillover truncation and process-group cancellation.
- **`crates/fenod`** — Privileged host daemon: SQLite WAL `StateStore`, BYOM HTTP `ModelProvider`s (`SemaphoreProvider`), Git mirror + Tree-sitter + FTS5 context engine, `NativeCroftManager` (`bwrap` / `sandbox-exec`) & `PodmanCroftManager` (`crun` containers + `krun` KVM MicroVMs), DNS-safe `CONNECT` allowlist proxy, host-side `McpPluginManager` (`mcp_host` stdio & HTTP MCP servers), bidirectional `ChatCoordinator` (`WP-8` MCP ChatOps channels, `[chat.rbac]`, 3s status coalescer, durable `notification_outbox`), additive `McpEventSupervisor` (`WP-9` SEP-3415 `push`/`poll`/Standard Webhooks + `events.watch_and_sleep`), `RoutineEngine` (`WP-10` scheduled & event-driven playbooks, predicate filter, partitioned debounce, concurrency arbiter, `routines.*` host tools), house-rule `PolicyEvaluator`, crash-only `Orchestrator`, and `axum` Unix/TCP HTTP + SSE control plane.
- **`crates/feno`** — Thin CLI & `ratatui` TUI client (`init`, `doctor`, `tui`, `status`, `trigger`, `routine`, `runs`, `logs -f`, `steer`, `approvals`, `approve`, `deny`, `cancel`) talking exclusively to `control.sock` or Bearer-authenticated TCP.

---

## 3. Hard Architectural Invariants (NEVER Violate)

1. **Zero Secrets in the Croft:** Never mount or pass LLM API keys, Git SSH keys/PATs, MCP plugin tokens, webhook secrets, or `state.db` into `feno-croft` native sandboxes, containers, or MicroVMs. All inference, host MCP plugins (`mcp.<id>.*`), ChatOps channel calls (`feno_chat.*`), and external mutations (`git.remote.*`, `scm.*`, `notify_webhooks`) run on the host inside `fenod`. For `stdio` MCP plugins, always call `cmd.env_clear()` and re-inject only `env_passthrough` keys plus explicit `env_from_host` mappings.
2. **Zero Model Lifecycle Management:** Treat every model strictly as an external HTTP endpoint (`openai_chat`, `openai_responses`, `anthropic_messages`) wrapped in a per-provider `tokio::sync::Semaphore` (`max_concurrency`).
3. **Byte-Identical Static Prompt Prefixes:** Strip orchestrator-only `feno_chat.*` tools before constructing LLM tool schemas, sort `ToolSpec` lists alphabetically by canonical `name` (including `mcp.<id>.<tool>`, encoded bidirectionally on OpenAI/Anthropic wires as `mcp__<id>__<tool>` matching `^[a-zA-Z0-9_-]{1,64}$`), recursively sort tool `json_schema` keys via `canonicalize_json()` (`BTreeMap`), and sort selected `repomap_text` signatures by `(file_path, line_number)` so KV caches and Anthropic `cache_control` breakpoints remain byte-stable.
4. **Crash-Only Single-Writer SQLite State:** Use 1 writer connection + 4 read-only connections with WAL pragmas (`WAL`, `NORMAL`, `foreign_keys = ON`, `temp_store = MEMORY`, `mmap_size = 268435456`, `busy_timeout = 5000`). Use `&'static str` SQL literals only (`sqlx` `0.9.x` `SqlSafeStr`—never `format!` SQL strings). Record per-`tool_use_id` receipts around host side-effect tools (including `mcp.<id>.*`) so crash recovery is idempotent.
5. **No Orphaned Tool Calls:** Every Assistant `ToolUse` turn must remain paired with a User `ToolResult` turn across both crash recovery and context compaction. Ensure `COMPACTION` rows sort *before* surviving recent turns (`CASE WHEN kind = 'COMPACTION' THEN 0 ELSE 1 END, seq ASC`) and coalesce consecutive `Role::User` turns when serializing for strict alternating-role APIs (Anthropic).
6. **Host-Enforced Network Policy:** Enforce all four network modes (`none`, `allowlist`, `public_only`, `unrestricted`) on the host boundary. In `allowlist` mode, the host `CONNECT` proxy must reject IP literals and ports other than `80`/`443`, resolve DNS on the host, reject the connection if *any* resolved `SocketAddr` falls in a non-global IPv4/IPv6/IPv4-mapped range, and dial the validated `SocketAddr` directly to defeat DNS rebinding.

---

## 4. Toolchain & Common Commands

- **Rust Toolchain:** Edition `2024`, `rust-version = "1.94"` (`~/.cargo/bin` in `PATH`).
- **Check & Build:**
  - `cargo check --workspace`
  - `cargo build --workspace`
- **Test & Lint:**
  - `cargo test --workspace`
  - `cargo test -p feno-protocol`
  - `cargo test -p feno-croft`
  - `cargo test -p fenod`
  - `cargo test -p feno`
  - `cargo clippy --workspace --all-targets -- -D warnings`
- **Croft Image Build (Rootless Podman & `krun` MicroVM; not needed for `croft.kind = "native"`):**
  - `podman build -f Containerfile.croft -t localhost/feno-croft:latest .`

---

## 5. Parallel Agent Coordination & File Ownership

When running parallel subagents across `WP-2`..`WP-10` (after `WP-1` completes), **strictly respect file ownership boundaries** so concurrent tracks never cause merge conflicts:

- **`WP-1` (Foundation — must complete first):** `Cargo.toml`, `config/fenod.example.toml`, `crates/feno-protocol/**`, `crates/*/Cargo.toml`, `crates/fenod/src/lib.rs`
- **`WP-2` (Track A):** `crates/feno-croft/**`, `Containerfile.croft`
- **`WP-3` (Track B):** `migrations/0001_v1_schema.sql`, `crates/fenod/src/store.rs`, `crates/fenod/src/providers/**`, `crates/fenod/src/context/**`
- **`WP-4` (Track C):** `crates/fenod/src/croft/**`
- **`WP-5` (Track D):** `crates/fenod/src/policy.rs`, `crates/fenod/src/ingress/**`, `crates/fenod/src/orchestrator.rs`, `crates/fenod/src/control.rs`, `crates/fenod/src/main.rs`
- **`WP-6` (CLI & E2E):** `crates/feno/**`, `config/systemd/fenod.service`
- **`WP-7` (Host MCP Plugins):** `crates/fenod/src/mcp_host/**`
- **`WP-8` (Bidirectional MCP ChatOps Channels):** `migrations/0002_chat_channels.sql`, `crates/feno-protocol/src/chat.rs`, `crates/fenod/src/chat/**`
- **`WP-9` (Additive MCP Event Sources / SEP-3415):** `migrations/0003_mcp_events.sql`, `crates/feno-protocol/src/mcp_events.rs`, `crates/fenod/src/mcp_host/events_client.rs`, `crates/fenod/src/ingress/mcp_events.rs` (`crates/fenod/src/ingress/schedulers.rs` remains untouched)
- **`WP-10` (Routine Playbooks & Event Dispatch):** `migrations/0004_routines.sql`, `crates/feno-protocol/src/routines.rs`, `crates/fenod/src/routines/**`, `crates/feno/src/{client,cli,format,onboarding}.rs`, `crates/feno/tests/routine_cli_tests.rs`

If a parallel track needs a new shared trait method or dependency in `Cargo.toml` / `crates/fenod/src/lib.rs`, coordinate through the lead agent rather than making uncoordinated edits outside owned paths.

Packaging (`WP-11`) uses `feno_protocol::paths::PlatformPaths` for configuration, data, sockets, shared assets, and guest discovery. Release builds link Linux host tools against glibc 2.34 and ship a static musl `feno-croft` under `libexec/feno`. Podman and MicroVM launches bind that guest read-only at `/run/feno/bin/feno-croft`; image-bundled guests serve source installs without an installed static payload. Package hooks reload unit definitions only; use `feno service install --enable` as the daemon user.

---

## 6. Sandbox Runtime Tiers, Host MCP Plugins, ChatOps Channels, Additive MCP Events & Routine Playbooks

- **Three Croft Sandbox Tiers (`[agents.croft] kind`):**
  - **`kind = "native"`:** Zero-image OS process sandbox (`bubblewrap` / `bwrap` namespaces on Linux; Seatbelt `/usr/bin/sandbox-exec` seam on macOS) running the `feno-croft` binary directly (resolved via `FENO_CROFT_BIN`, adjacent to current executable, `$PATH`, or `croft.image` path override) over host `AF_UNIX` RPC and proxy sockets. Requires zero Podman or OCI images.
  - **`kind = "podman"`:** Rootless OCI containers (`podman --runtime=crun`) booting `localhost/feno-croft:latest` and communicating over `/run/feno/{rpc,proxy}.sock` (`AF_UNIX`).
  - **`kind = "microvm"`:** Hardware-isolated KVM MicroVMs (`podman --runtime=krun` via `libkrun` + `/dev/kvm`) booting `localhost/feno-croft:latest`. Because `virtio-fs` shares files across kernels rather than host kernel `AF_UNIX` socket peer tables, route `microvm` host<->guest RPC and `allowlist` proxy traffic over `libkrun` TSI (`tcp://127.0.0.1:<port>` inside Podman's isolated container network namespace) or `AF_VSOCK`.
- **Read-Only Run Enforcement:** For `readonly` runs, mount the detached git worktree and `/cache` as read-only (`:ro` / `--ro-bind`), mount `/tmp` as an ephemeral `noexec` tmpfs, and strip all mutating tools (`fs.apply_patch`, `git.remote.*`, `scm.*`) plus unapproved host MCP plugin tools from the model's tool list.
- **Host-Side MCP Plugins (`WP-7` — `[mcp_plugins.<id>]` & `[[agents.mcp]]`):**
  - Configured globally under `[mcp_plugins.<id>]` (`transport = "stdio"` or `"http"`) and attached per agent via `[[agents.mcp]]` (`expose_tools`, `readonly_tools`, `trust_readonly_annotations = false` default).
  - Canonical tool names are `mcp.<id>.<tool>` (evaluated by `PolicyEvaluator` globs and recorded in `tool_receipts`) and round-trip on LLM provider wires as `mcp__<id>__<tool>` (`^[a-zA-Z0-9_-]{1,64}$`).
  - `stdio` plugin child processes always call `cmd.env_clear()`, re-inject only `env_passthrough` + `env_from_host`, run in their own process group with `kill_on_drop(true)`, and respawn lazily with exponential backoff on crash.
- **Bidirectional MCP ChatOps Channels (`WP-8` — `chat_platform`, `[chat]`, `[chat.rbac]` & `[agents.chat]`):**
  - Slack, Discord, WhatsApp, Telegram, Matrix run as thin stateless MCP plugins (`chat_platform = "<slug>"`, `supports_live_edits = true | false`) while `fenod` owns durable SQLite state (`notification_outbox`, `chat_thread_bindings`, `chat_approval_messages`), RBAC, and coalescing.
  - Orchestrator-only `feno_chat.*` tools (`upsert_status`, `prompt_approval`, `finish_run`, `ack_input`) are invoked deterministically by `fenod` in Rust (zero LLM tokens) and **always stripped** from LLM tool schemas; non-reserved tools on the same plugin remain eligible as `mcp.<id>.<tool>`.
  - Inbound events (`notifications/feno.chat.inbound` over full-duplex `stdio` or `POST /v1/chat/inbound` over `control.sock` / Bearer TCP) enforce platform identity pinning (`chat_platform`) against spoofing and evaluate `[chat.rbac]` (`approvers`, `steerers`, `viewers`) on immutable actor IDs (`slack:U049...`, `discord:1849...`, `whatsapp:+16035550199`).
  - Outbound delivery writes milestones atomically to `notification_outbox`, coalesces live status edits to at most 1 edit per `status_edit_interval_ms` (3s default) when `supports_live_edits = true`, and supports `#XXXX` 4-char run short-codes plus quoted/text-reply approval fallbacks (`approve`, `deny: <reason>`) for append-only channels (`supports_live_edits = false`).
- **Additive MCP Event Sources (`WP-9` — `io.modelcontextprotocol/events` / SEP-3415 & `[[agents.mcp_events]]`):**
  - Strictly additive alongside built-in zero-dependency `heartbeat`, `git_poll`, `inotify`, `webhook`, and `cli` triggers (`ingress/schedulers.rs` untouched; zero tasks spawned when `[[agents.mcp_events]]` is empty). Static occurrences normalize into `events` (`source = 'mcp_event'`, `dedupe_key = "mcp:{plugin_id}:{sub_id}:{event_id}"`).
  - NAT-first delivery negotiation (`push` `events/stream` -> `poll` `events/poll` with `Mcp-Name` HTTP headers, or Standard Webhooks `events/subscribe` + HMAC-SHA256 challenge/delivery verification on `POST /v1/mcp-webhooks/{id}` when `daemon.public_webhook_base_url` is set).
  - Commits client-owned SQLite `cursor` watermarks atomically with `events` writes (`max_replay_age_ms` bounded replay; `-32023 InvalidCursor` auto-reset).
  - Wraps external payloads in an explicit `UNTRUSTED_EXTERNAL_MCP_EVENT` envelope, clamps run mode to `min(inferred_mode, max_run_mode)`, and exposes the dynamic host tool `events.watch_and_sleep` so active runs can yield (`SLEEPING`) until a one-shot external MCP occurrence or timeout wakes them.
- **Routine Playbooks & Event Dispatch (`WP-10` — `~/.config/feno/routines/*.md`, `[[agents.routines]]` & `feno routine`):**
  - Hot-reloads `+++` TOML-frontmatter Markdown playbooks (`*.md`) from `daemon.routines_dir` (`~/.config/feno/routines`, created by `feno init` and validated by `feno doctor`) via `inotify` content hashing; static playbooks (`origin IN ('file', 'toml')`) are immutable at runtime (`DELETE /v1/routines/{id}` returns `409 Conflict`).
  - Supports IANA DST-aware `cron`, post-completion `interval` (with `jitter_ms`), and one-shot `at` triggers with homelab misfire policies (`skip` vs `fire_once_within`), alongside `built_in_event` (`git_poll`, `inotify`, `webhook`) and `mcp_event` triggers.
  - Evaluates zero-token JSON dot-path predicate filters (`eq`, `ne`, `in`, `contains`, 64 KiB bounded-DFA `matches`, `exists`) in Rust before `gate_model` or `feno-croft`, coalesces bursts per `partition_key` inside `routine_batches` (`debounce_ms` / `max_batch_wait_ms`), and arbitrates concurrency via `queue`, `forbid`, `steer_active`, `cancel_previous`, or `parallel` (`readonly` only).
  - Isolates external payloads inside `<untrusted_event_batch>` tags (sanitizing scalar `{{ event.data.* }}` placeholders), monotonically narrows agent capabilities via `[policy_override] allow_only`, gates agent-proposed routines (`routines.propose`) in `PENDING_APPROVAL` until human approval, promotes `routines.set_cursor` watermarks transactionally only on `COMPLETED` runs, trips an `ERROR` circuit breaker after `max_consecutive_failures`, and exposes `/v1/routines/*` via `feno routine {ls,inspect,add,fire,pause,resume,rm}`.
