# AGENTS.md — `hob` Workspace Guide

`hob` is a self-hosted, always-on background agent runtime for Linux workstations and homelabs (with a platform-agnostic OS sandbox seam for macOS). It strictly separates **privileged event listening, LLM inference, host MCP plugins, and external host mutations** (`hobd`) from **untrusted sandboxed tool execution** (`hob-hearth`) running inside zero-image native OS sandboxes (`bubblewrap` / `sandbox-exec`), rootless Podman containers (`crun`), or hardware-isolated KVM MicroVMs (`krun` / `libkrun`).

---

## 1. Source of Truth Documents

Before implementing or modifying any subsystem, read:
- **`docs/SPEC.md`** — System architecture, SQLite WAL schema, wire contracts, and REST/SSE API specification.
- **`docs/PLAN.md`** — Engineering implementation plan, Option B (`podman` + `krun` MicroVM) sandbox design, and critical bug fixes over `docs/reference-sketch/`.
- **`docs/TASKS.md`** — Granular work-package checklist (`WP-0` through `WP-6`). Keep task statuses (`[ ]`, `[~]`, `[x]`) up to date as work progresses.
- **`docs/work-packages/WP-1..7`** — Individual work-package scope & done criteria (including `WP-7-host-mcp-plugins.md`).
- **`docs/reference-sketch/`** — Early design sketches (`types.rs`, `store.rs`, `providers.rs`, `orchestrator.rs`). **Do NOT copy blindly**—apply all fixes documented in `docs/PLAN.md` Section 2.

---

## 2. Crate Glossary

- **`crates/hob-protocol`** — Pure-data shared crate (canonical turns/blocks, `BTreeMap` JSON schema canonicalization, `hobd.toml` config structs & validation including `HearthKind::Native` and `McpPluginConfig` / `AgentMcpAttachment`, stateless MCP `2026-07-28` JSON-RPC 2.0 types, control-plane REST/SSE DTOs). **Zero async runtime or DB dependencies.**
- **`crates/hob-hearth`** — Unprivileged stateless MCP guest server executed directly inside native OS sandboxes (`hearth.kind = "native"`) or baked into `Containerfile.hearth` (`localhost/hob-hearth:latest`). Exposes `fs.*`, `search.*`, and `shell.*` tools with `/tmp/artifacts/{call_id}.log` spillover truncation and process-group cancellation.
- **`crates/hobd`** — Privileged host daemon: SQLite WAL `StateStore`, BYOM HTTP `ModelProvider`s (`SemaphoreProvider`), Git mirror + Tree-sitter + FTS5 context engine, `NativeHearthManager` (`bwrap` / `sandbox-exec`) & `PodmanHearthManager` (`crun` containers + `krun` KVM MicroVMs), DNS-safe `CONNECT` allowlist proxy, host-side `McpPluginManager` (`mcp_host` stdio & HTTP MCP servers), house-rule `PolicyEvaluator`, crash-only `Orchestrator`, and `axum` Unix/TCP HTTP + SSE control plane.
- **`crates/hob`** — Thin CLI & `ratatui` TUI client (`init`, `doctor`, `tui`, `status`, `trigger`, `runs`, `logs -f`, `steer`, `approvals`, `approve`, `deny`, `cancel`) talking exclusively to `control.sock` or Bearer-authenticated TCP.

---

## 3. Hard Architectural Invariants (NEVER Violate)

1. **Zero Secrets in the Hearth:** Never mount or pass LLM API keys, Git SSH keys/PATs, MCP plugin tokens, webhook secrets, or `state.db` into `hob-hearth` native sandboxes, containers, or MicroVMs. All inference, host MCP plugins (`mcp.<id>.*`), and external mutations (`git.remote.*`, `scm.*`, `notify_webhooks`) run on the host inside `hobd`. For `stdio` MCP plugins, always call `cmd.env_clear()` and re-inject only `env_passthrough` keys plus explicit `env_from_host` mappings.
2. **Zero Model Lifecycle Management:** Treat every model strictly as an external HTTP endpoint (`openai_chat`, `openai_responses`, `anthropic_messages`) wrapped in a per-provider `tokio::sync::Semaphore` (`max_concurrency`).
3. **Byte-Identical Static Prompt Prefixes:** Sort `ToolSpec` lists alphabetically by canonical `name` (including `mcp.<id>.<tool>`, encoded bidirectionally on OpenAI/Anthropic wires as `mcp__<id>__<tool>` matching `^[a-zA-Z0-9_-]{1,64}$`), recursively sort tool `json_schema` keys via `canonicalize_json()` (`BTreeMap`), and sort selected `repomap_text` signatures by `(file_path, line_number)` so KV caches and Anthropic `cache_control` breakpoints remain byte-stable.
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
  - `cargo test -p hob-protocol`
  - `cargo test -p hob-hearth`
  - `cargo test -p hobd`
  - `cargo test -p hob`
  - `cargo clippy --workspace --all-targets -- -D warnings`
- **Hearth Image Build (Rootless Podman & `krun` MicroVM; not needed for `hearth.kind = "native"`):**
  - `podman build -f Containerfile.hearth -t localhost/hob-hearth:latest .`

---

## 5. Parallel Agent Coordination & File Ownership

When running parallel subagents across `WP-2`..`WP-7` (after `WP-1` completes), **strictly respect file ownership boundaries** so concurrent tracks never cause merge conflicts:

- **`WP-1` (Foundation — must complete first):** `Cargo.toml`, `config/hobd.example.toml`, `crates/hob-protocol/**`, `crates/*/Cargo.toml`, `crates/hobd/src/lib.rs`
- **`WP-2` (Track A):** `crates/hob-hearth/**`, `Containerfile.hearth`
- **`WP-3` (Track B):** `migrations/0001_v1_schema.sql`, `crates/hobd/src/store.rs`, `crates/hobd/src/providers/**`, `crates/hobd/src/context/**`
- **`WP-4` (Track C):** `crates/hobd/src/hearth/**`
- **`WP-5` (Track D):** `crates/hobd/src/policy.rs`, `crates/hobd/src/ingress/**`, `crates/hobd/src/orchestrator.rs`, `crates/hobd/src/control.rs`, `crates/hobd/src/main.rs`
- **`WP-6` (CLI & E2E):** `crates/hob/**`, `config/systemd/hobd.service`
- **`WP-7` (Host MCP Plugins):** `crates/hobd/src/mcp_host/**`

If a parallel track needs a new shared trait method or dependency in `Cargo.toml` / `crates/hobd/src/lib.rs`, coordinate through the lead agent rather than making uncoordinated edits outside owned paths.

---

## 6. Sandbox Runtime Tiers (`native` vs `podman` vs `microvm`) & Host MCP Plugins

- **Three Hearth Sandbox Tiers (`[agents.hearth] kind`):**
  - **`kind = "native"`:** Zero-image OS process sandbox (`bubblewrap` / `bwrap` namespaces on Linux; Seatbelt `/usr/bin/sandbox-exec` seam on macOS) running the `hob-hearth` binary directly (resolved via `HOB_HEARTH_BIN`, adjacent to current executable, `$PATH`, or `hearth.image` path override) over host `AF_UNIX` RPC and proxy sockets. Requires zero Podman or OCI images.
  - **`kind = "podman"`:** Rootless OCI containers (`podman --runtime=crun`) booting `localhost/hob-hearth:latest` and communicating over `/run/hob/{rpc,proxy}.sock` (`AF_UNIX`).
  - **`kind = "microvm"`:** Hardware-isolated KVM MicroVMs (`podman --runtime=krun` via `libkrun` + `/dev/kvm`) booting `localhost/hob-hearth:latest`. Because `virtio-fs` shares files across kernels rather than host kernel `AF_UNIX` socket peer tables, route `microvm` host<->guest RPC and `allowlist` proxy traffic over `libkrun` TSI (`tcp://127.0.0.1:<port>` inside Podman's isolated container network namespace) or `AF_VSOCK`.
- **Read-Only Run Enforcement:** For `readonly` runs, mount the detached git worktree and `/cache` as read-only (`:ro` / `--ro-bind`), mount `/tmp` as an ephemeral `noexec` tmpfs, and strip all mutating tools (`fs.apply_patch`, `git.remote.*`, `scm.*`) plus unapproved host MCP plugin tools from the model's tool list.
- **Host-Side MCP Plugins (`[mcp_plugins.<id>]` & `[[agents.mcp]]`):**
  - Configured globally under `[mcp_plugins.<id>]` (`transport = "stdio"` or `"http"`) and attached per agent via `[[agents.mcp]]` (`expose_tools`, `readonly_tools`, `trust_readonly_annotations = false` default).
  - Canonical tool names are `mcp.<id>.<tool>` (evaluated by `PolicyEvaluator` globs and recorded in `tool_receipts`) and round-trip on LLM provider wires as `mcp__<id>__<tool>` (`^[a-zA-Z0-9_-]{1,64}$`).
  - `stdio` plugin child processes always call `cmd.env_clear()`, re-inject only `env_passthrough` + `env_from_host`, run in their own process group with `kill_on_drop(true)`, and respawn lazily with exponential backoff on crash.
