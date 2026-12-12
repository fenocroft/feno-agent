# FenoCroft — v1 Implementation Plan

This document defines the complete engineering execution plan for **FenoCroft** (`feno-protocol`, `feno-croft`, `fenod`, and `feno`), incorporating the architectural specification (`docs/SPEC.md`), work-package tickets (`docs/work-packages/WP-1..6`), Option B KVM MicroVM support (`podman --runtime=krun` via `libkrun`), and fixes identified during the pre-implementation audit of `docs/reference-sketch/`.

Track execution status in [`docs/TASKS.md`](./TASKS.md).

---

## 1. Architectural Invariants (Non-Negotiable)

Every crate and work package MUST uphold these six invariants from `docs/SPEC.md`:

1. **Zero Secrets in the Croft (Sandbox):** Neither `podman` containers nor `microvm` guests ever receive LLM API keys, Git SSH keys/PATs, webhook tokens, or access to `state.db`. All LLM inference and external host mutations (`git.remote.*`, `scm.*`, outbound webhooks) execute inside `fenod` on the host.
2. **Zero Local Model Lifecycle Management:** `fenod` never spawns, loads, or unloads weights in vLLM, Ollama, or `llama.cpp`. Every model is an external HTTP endpoint (`openai_chat`, `openai_responses`, or `anthropic_messages`) gated by a shared per-provider `tokio::sync::Semaphore` (`max_concurrency`).
3. **Byte-Identical Static Prompt Prefixes:** Tool lists (`Vec<ToolSpec>`) MUST be sorted alphabetically by `name` with JSON schema object keys recursively sorted via `BTreeMap` (`canonicalize_json`), and `repomap_text` MUST be deterministically ordered by `(file_path, line_number)` after top-K ranking so local KV caches and Anthropic `cache_control` breakpoints never invalidate across steps.
4. **Crash-Only Single-Writer State:** All persistent state lives in a single SQLite WAL database (`max_connections = 1` writer pool; `max_connections = 4` read-only pool). State transitions, `run_steps` rows, and host side-effect intent/receipts commit *before* or atomically around external side effects, using `&'static str` SQL literals (`sqlx` `SqlSafeStr`).
5. **No Orphaned Tool Calls:** Neither crash recovery nor context compaction may leave an Assistant `ToolUse` turn without a matching User `ToolResult` turn (or an orphaned `ToolResult` without its preceding `ToolUse`).
6. **Host-Enforced Network Policy:** All four croft network modes (`none`, `allowlist`, `public_only`, `unrestricted`) are enforced on the host boundary (Podman network namespace flags, host netns firewall rules, and host-side DNS resolution + IP validation inside the `CONNECT` proxy), never via guest-mutable firewall rules.

---

## 2. Pre-Implementation Audit & Refinements Over `docs/reference-sketch/`

Auditing the host environment and `docs/reference-sketch/*` surfaced critical refinements that MUST be applied during implementation:

### 2.1 Host Toolchain & `libkrun` MicroVM Runtime (Option B)
* **Host Inspection:** Fedora Linux with `/dev/kvm` accessible, `podman 6.2.1`, `pasta`, `git`, `rg`, `qemu-system-x86_64`, and `crun 1.31` compiled with `+LIBKRUN`. `rustc`/`cargo` are not yet installed.
* **Action (`WP-0`):** Install Rust `1.94+` (Edition `2024`) via `rustup`, ensure `libkrun` / `crun-krun` (`krun`) packages are present on the host, and verify rootless `podman run --rm --runtime=krun` boots against `/dev/kvm`.

### 2.2 Parallel Work-Package Seam (`Cargo.toml` & `crates/fenod/src/lib.rs`)
* **Issue:** `WP-3`, `WP-4`, and `WP-5` all implement submodules inside `crates/fenod/`. Without pre-declared dependencies and module/trait stubs, parallel coding agents would collide on `crates/fenod/Cargo.toml` and `crates/fenod/src/main.rs`.
* **Fix (`WP-1`):** Pre-populate workspace and crate `Cargo.toml` dependencies in `WP-1`, and introduce `crates/fenod/src/lib.rs` declaring stubbed module files (`store`, `providers`, `context`, `croft`, `policy`, `ingress`, `orchestrator`, `control`) and shared trait boundaries (`ModelProvider`, `ContextProvider`, `CroftManager`, `PolicyEvaluator`, `ToolRouter`, `ScmProvider`).

### 2.3 Compaction Ordering & Tool-Pairing Bug (`reference-sketch/{store,orchestrator}.rs`)
* **Bug A — Wrong Prompt Position:** `compact_older_steps` inserts the `COMPACTION` summary row at `new_seq = MAX(seq) + 1`, while `load_active_turns` queries `WHERE compacted_by_seq IS NULL ORDER BY seq ASC`. That places the checkpoint summary *after* the 4 kept recent turns instead of *before* them.
  * **Fix:** Keep monotonic `seq` (preserving append-only SSE `?after_seq=N` semantics), and sort `load_active_turns` by `ORDER BY CASE WHEN kind = 'COMPACTION' THEN 0 ELSE 1 END ASC, seq ASC`.
* **Bug B — Orphaned `ToolUse` / `ToolResult` & Non-Contiguous `seq`:** Splitting unconditionally at `turns.len() - 4` and `cutoff_seq = max_seq - 4` fails after a prior compaction (when `seq` has gaps) and can split right between an Assistant `ToolUse` turn and its User `ToolResult` turn.
  * **Fix:** Load `(seq, kind, CanonicalTurn)` tuples in `load_active_turns`, adjust `split_idx` backward if `turns[split_idx]` contains `ToolResult` blocks (or `turns[split_idx - 1]` contains `ToolUse` blocks), and pass the actual `seq` of `turns[split_idx - 1]` as `up_to_seq`.

### 2.4 Consecutive `Role::User` Turn Merging & Run Seeding
* **Issue:** Newly created runs have zero `run_steps` rows unless seeded, and operations like `[COMPACTION (User)]` followed by `[User]` (or steering drained while `SLEEPING`) can create adjacent `Role::User` turns, which Anthropic `/v1/messages` rejects.
* **Fix:**
  1. Seed every accepted `runs` row with an initial `SYSTEM_EVENT` (`Role::User`) step containing the normalized event/trigger prompt.
  2. Merge adjacent same-role turns when serializing provider message arrays in `providers/anthropic.rs` (and normalize cleanly in `providers/openai.rs`).
  3. Drain any unconsumed `run_steering` rows not only when committing `TOOL_RESULT`, but also when waking a `SLEEPING` run before the next model turn.

### 2.5 Full Provider Protocol Coverage (`openai_chat` + `openai_responses` + `anthropic_messages`)
* **Issue:** `fenod.example.toml` defines `protocol = "openai_chat" | "openai_responses" | "anthropic_messages"` and `extra_headers`, whereas `reference-sketch/providers.rs` only sketches `/chat/completions` and `/messages`.
* **Fix (`WP-3`):** Support both `/chat/completions` (`openai_chat`) and `/responses` (`openai_responses`) in `crates/fenod/src/providers/openai.rs`, apply configured `extra_headers`, and share a single `Arc<Semaphore>` across all model profiles referencing the same `[providers.<name>]`.

### 2.6 Per-Agent Concurrent Run Scheduling & Side-Effect Idempotency
* **Issue:** `reference-sketch/orchestrator.rs` runs one run globally in a blocking loop (`serve_forever`), and `claim_next_run` ignores `mode` concurrency caps.
* **Fix (`WP-3` & `WP-5`):**
  * `claim_next_run` enforces per-agent capacity: at most **1 active `mutating` run** and up to **`max_ephemeral_workers` active `readonly` runs** per agent (plus reclaiming expired `RUNNING` leases).
  * `Orchestrator` spawns supervised async worker tasks per claimed run with per-run `CancellationToken`s.
  * Record per-`tool_use_id` execution receipts in SQLite around host side-effect tools (`git.remote.push_branch`, `scm.open_pull_request`) so mid-turn crash recovery never double-pushes or opens duplicate PRs.

### 2.7 Workspace Root Artifact Promotion
* Copy `docs/config/fenod.example.toml` -> `config/fenod.example.toml`, `docs/config/systemd/fenod.service` -> `config/systemd/fenod.service`, and `docs/migrations/0001_v1_schema.sql` -> `migrations/0001_v1_schema.sql` to match `docs/SPEC.md` Section 2 while keeping `docs/` intact as architecture reference.

---

## 3. Sandbox Architecture (Option B: Rootless Podman `crun` + `krun` KVM MicroVMs)

Both v1 sandbox kinds boot the **exact same rootless container image** (`Containerfile.croft` -> `localhost/feno-croft:latest`), eliminating any separate guest kernel/qcow2 image build pipeline:

| Dimension | `kind = "podman"` | `kind = "microvm"` | `kind = "kvm"` |
| :--- | :--- | :--- | :--- |
| **OCI Runtime** | `crun` (Linux namespaces + seccomp) | `krun` (`libkrun` KVM hardware MicroVM) | Reserved for v2 (fails config validation with guidance) |
| **Resource Flags** | `--cpus={cpus} --memory={memory_mb}m` | `--runtime=krun --annotation krun.cpus={cpus} --annotation krun.ram_mib={memory_mb}` | N/A in v1 |
| **Filesystem Sharing** | Bind mounts (`/workspace`, `/cache`, `/run/feno`) | `virtio-fs` mounts (`/workspace`, `/cache`; `:ro` on ephemeral workers) | N/A in v1 |
| **Host <-> Guest IPC** | `AF_UNIX` over `/run/feno/rpc.sock` & `/run/feno/proxy.sock` | `libkrun` TSI (`tcp://127.0.0.1:<port>` inside isolated Podman netns) or `AF_VSOCK` | N/A in v1 |
| **`none` Network** | `--network=none` (no `proxy.sock`) | `--network=none` netns around `krun` (only netns `lo` for RPC) | N/A in v1 |
| **`allowlist` Network** | `--network=none` + `proxy.sock` -> guest localhost HTTP proxy | `--network=none` netns around `krun` + host `CONNECT` proxy bound in isolated netns | N/A in v1 |
| **`public_only` Network** | `--network=pasta:--no-map-gw` + host netns private-IP drop rules | `--annotation krun.use_passt=1 --network=pasta:--no-map-gw` + host netns private-IP drop rules | N/A in v1 |
| **`unrestricted` Network** | Default rootless `pasta` | `--annotation krun.use_passt=1` + default rootless `pasta` | N/A in v1 |

**Why Cross-Kernel IPC Matters for `microvm`:** `virtio-fs` shares file contents across host and guest kernels, *not* host kernel `AF_UNIX` socket peer tables. Supporting `unix://`, `vsock://`, and `tcp://127.0.0.1:<port>` (bridged via `libkrun` TSI into Podman's isolated container network namespace) in `feno-croft` and `CroftTransport` ensures `none` and `allowlist` modes work cleanly in both `crun` containers and `krun` KVM MicroVMs with zero external network interfaces.

---

## 4. Execution DAG & File Ownership Boundaries

```text
WP-0: Toolchain & Runtime Bootstrap (rustup 1.94+, podman + krun check)
  │
  ▼
WP-1: Workspace Scaffold, `feno-protocol` & `fenod` Trait/Module Seams
  │
  ├──────────────────────┬──────────────────────┬──────────────────────┐
  ▼                      ▼                      ▼                      ▼
WP-2: `feno-croft`     WP-3: SQLite Store,    WP-4: CroftManager    WP-5: Policy, Ingress,
& Containerfile.croft Providers & Context    (Podman+krun) & Proxy  Orchestrator & Control
  │                      │                      │                      │
  └──────────────────────┴──────────────────────┴──────────┬───────────┘
                                                           ▼
                                               WP-6: `feno` CLI, Systemd &
                                                     Full E2E Integration
```

### Strict File Ownership Matrix (Zero Overlap Across `WP-2`..`WP-5`)

| Work Package | Owned Paths | Depends On |
| :--- | :--- | :--- |
| **`WP-0`** | Host environment (`~/.cargo`, system runtime verification) | — |
| **`WP-1`** | `Cargo.toml`, `config/fenod.example.toml`, `crates/feno-protocol/**`, crate `Cargo.toml` files, `crates/fenod/src/lib.rs` (+ initial stub files) | `WP-0` |
| **`WP-2`** | `crates/feno-croft/**`, `Containerfile.croft` | `WP-1` |
| **`WP-3`** | `migrations/0001_v1_schema.sql`, `crates/fenod/src/store.rs`, `crates/fenod/src/providers/**`, `crates/fenod/src/context/**` | `WP-1` |
| **`WP-4`** | `crates/fenod/src/croft/**` | `WP-1` |
| **`WP-5`** | `crates/fenod/src/policy.rs`, `crates/fenod/src/ingress/**`, `crates/fenod/src/orchestrator.rs`, `crates/fenod/src/control.rs`, `crates/fenod/src/main.rs` | `WP-1` (integrates `WP-3` & `WP-4` traits) |
| **`WP-6`** | `crates/feno/**`, `config/systemd/fenod.service`, workspace E2E tests | `WP-1`, `WP-2`, `WP-3`, `WP-4`, `WP-5` |

---

## 5. Detailed Work Package Specifications

### `WP-0`: Environment & Toolchain Bootstrap
1. Install Rust `1.94+` (Edition `2024`) via `rustup` (`default-toolchain stable`, components `rustfmt`, `clippy`).
2. Verify `podman`, `pasta`, `git`, `rg`, `/dev/kvm`, and `libkrun` / `crun-krun` (`krun`) availability on the host.
3. Confirm crate version compatibility against crates.io (verifying `sqlx` `0.9.x` `SqlSafeStr`, `axum`, `reqwest`, `tokio-vsock`, and `tree-sitter` language crates).

### `WP-1`: Workspace Scaffold, `feno-protocol` & Trait Seams
1. **Workspace Setup:** Root `Cargo.toml` (`edition = "2024"`, `rust-version = "1.94"`), shared `[workspace.dependencies]`, and all 4 member crates (`feno-protocol`, `feno-croft`, `fenod`, `feno`). Promote `config/fenod.example.toml`.
2. **`crates/feno-protocol/src/canonical.rs`:**
   * `Role`, `ContentBlock` (`Text`, `Reasoning`, `ToolUse`, `ToolResult`), `CanonicalTurn`, `ToolSpec`, `ContextPayload`, `TokenUsage`, `StopReason`, `ModelOutput`.
   * `canonicalize_json(Value) -> Value` using `BTreeMap` for deterministic key ordering, plus `ToolSpec::canonicalized()`.
3. **`crates/feno-protocol/src/config.rs`:**
   * Typed `serde` structs for `fenod.toml`: `FenoConfig`, `DaemonConfig`, `ProviderConfig`, `ProviderProtocol` (`OpenaiChat`, `OpenaiResponses`, `AnthropicMessages`), `ModelProfileConfig`, `AgentConfig`, `CroftConfig`, `CroftKind` (`Podman`, `Microvm`, `Kvm`), `NetworkMode` (`None`, `Allowlist`, `PublicOnly`, `Unrestricted`), `RepoConfig`, `PolicyConfig` (including optional `oci_runtime` override and SCM token env).
   * Path tilde/env expansion (`$XDG_RUNTIME_DIR/feno` fallback), human duration parsing (`"20m"`, `"5m"`), and `FenoConfig::validate()` enforcing provider/model cross-references, `allowlist` non-empty `allowed_domains`, non-loopback TCP requiring `control_bearer_token_env`, and rejecting `CroftKind::Kvm` in v1 with an actionable error pointing to `microvm` or `podman`.
4. **`crates/feno-protocol/src/mcp.rs`:**
   * Stateless MCP (`protocolVersion = "2026-07-28"`) JSON-RPC 2.0 envelopes (`JsonRpcRequest`, `JsonRpcResponse`, `JsonRpcNotification`, `JsonRpcError`) and typed payloads for `ping`, `tools/list` (`ttlMs: 3600000`), `tools/call`, and `notifications/cancelled`.
5. **`crates/feno-protocol/src/api.rs`:**
   * REST DTOs (`HealthResponse`, `PostEventRequest`, `PostEventResponse`, `RunSummary`, `RunDetail`, `SteerRequest`, `ApprovalItem`, `ApprovalDecisionRequest`) and SSE `RunStreamEvent` enum (`StepCommitted`, `ApprovalRequested`, `SteeringQueued`, `StateChanged`).
6. **`crates/fenod/src/lib.rs` Seams:**
   * Define shared traits (`ModelProvider`, `ContextProvider`, `CroftManager`, `CroftSession`, `PolicyEvaluator`, `ToolRouter`, `ScmProvider`) and module skeletons so `cargo check --workspace` passes cleanly before parallel fan-out.
* **Gate:** `cargo test -p feno-protocol && cargo check --workspace`.

### `WP-2`: `feno-croft` Stateless MCP Server & `Containerfile.croft`
1. **CLI & Listeners (`main.rs`, `server.rs`):**
   * Support `--listen <unix://path | vsock://port | tcp://host:port>` and optional `--proxy-bridge <unix://path | vsock://port | tcp://host:port>`.
   * When `--proxy-bridge` is set, spawn a `127.0.0.1` HTTP forwarder inside the guest bridging raw streams to the host `CONNECT` proxy endpoint.
   * Implement concurrent NDJSON JSON-RPC 2.0 request/notification handling (`ping`, `tools/list`, `tools/call`, `notifications/cancelled`).
   * Track active child process groups (`process_group(0)`) by `requestId`; on `notifications/cancelled`, send `SIGTERM` to `-pgid`, wait up to 2s, then `SIGKILL`.
2. **Artifact Spillover & Truncation (`truncate.rs`):**
   * Persist full output of every tool call to `/tmp/artifacts/{call_id}.log`.
   * If `<= 12 KiB` (`12_288` bytes), return verbatim; if `> 12 KiB`, return UTF-8-safe `<first 4096 bytes>\n\n[... TRUNCATED {omitted_bytes} bytes; full log at /tmp/artifacts/{call_id}.log — inspect with fs.read_range ...]\n\n<last 8192 bytes>`.
3. **Built-in Guest Tools (`tools/`):**
   * `fs.rs`: Workspace-root path sandboxing (allowing `/workspace` RW/RO and `/tmp/artifacts` RO); `fs.read_range` (1-based line-numbered slices), `fs.apply_patch` (atomic search/replace and unified diff application via temp file + rename), `fs.list_dir`.
   * `search.rs`: `search.ripgrep` (spawns `rg --json` with match cap), `search.file_outline` (`tree-sitter` structural symbol outline for `.rs`, `.go`, `.ts`/`.tsx`, `.py`).
   * `shell.rs`: `shell.exec` (`cwd`, `env`, `timeout_ms`, own process group), `shell.spawn_bg`, `shell.poll_handle`.
4. **`Containerfile.croft`:**
   * Build `localhost/feno-croft:latest` with `feno-croft`, `git`, `ripgrep`, `ca-certificates`, non-root user, and pre-created `/workspace`, `/cache`, `/run/feno`, `/tmp/artifacts`. Compatible with both `podman --runtime=crun` and `podman --runtime=krun`.
* **Gate:** `cargo test -p feno-croft` (Unix & TCP socket RPC tests, `>12 KiB` truncation + `fs.read_range` verification, path-traversal rejection, `notifications/cancelled` process-group kill test).

### `WP-3`: SQLite WAL Store, BYOM Model Providers & Zero-Vector Context Engine
1. **`migrations/0001_v1_schema.sql` & `crates/fenod/src/store.rs`:**
   * Promote `0001_v1_schema.sql` (adding an optional `tool_receipts` table or column for per-`tool_use_id` host side-effect idempotency).
   * Open `writer` (`max_connections = 1`) and `reader` (`max_connections = 4`, `read_only = true`) pools with all 6 required pragmas (`WAL`, `NORMAL`, `foreign_keys = ON`, `temp_store = MEMORY`, `mmap_size = 268435456`, `busy_timeout = 5000`). Use `&'static str` SQL queries exclusively.
   * Implement agent registration/upsert, event insertion + `dedupe_key` conflict handling, triage status updates + initial `SYSTEM_EVENT` run seeding, mode-aware `claim_next_run` (1 `mutating`, `max_ephemeral_workers` `readonly`, plus stale lease recovery), `renew_lease`, `COMPACTION`-first `load_active_turns` returning `(seq, kind, CanonicalTurn)`, `append_step_with_steering`, `park_for_approval`, `record_approval_decision` (`WAITING_APPROVAL -> QUEUED`), `expire_stale_approvals`, `queue_steering` (waking `SLEEPING -> QUEUED`), `drain_pending_steering`, `compact_older_steps`, `repo_snapshots` upsert/get, `agent_notes` CRUD, and `fts_documents` BM25 indexing/search.
2. **`crates/fenod/src/providers/`:**
   * `mod.rs`: `ModelProvider` trait, `SemaphoreProvider` (`Arc<Semaphore>` per configured provider), deterministic tool-list canonicalizer/sorter, and SHA-256 `static_prefix_sha` helper.
   * `openai.rs`: `OpenAiChatProvider` (`/chat/completions`) and `OpenAiResponsesProvider` (`/responses`) supporting `prompt_cache_key = "feno:{agent_id}:{static_prefix_sha}"`, `extra_headers`, optional empty `api_key`, and reasoning content blocks.
   * `anthropic.rs`: `AnthropicProvider` (`/messages`) emitting 3 `cache_control: {"type": "ephemeral"}` breakpoints (final tool, Block A static system + repomap, Block B pinned notes + goal), thinking signature round-tripping, and consecutive same-role turn coalescing.
3. **`crates/fenod/src/context/`:**
   * `git_mirror.rs`: Bare `git clone --mirror` / `git fetch --prune`, watched branch SHA diffing, and RAII detached `git worktree` creation/removal for ephemeral `readonly` runs (plus workspace cloning/syncing for primary `mutating` crofts).
   * `repomap.rs`: Compiled-in `tree-sitter` parser (Rust, Go, TypeScript/TSX, Python) extracting exported symbol definitions & cross-file identifier references, scoring symbols by incoming cross-file reference count, capping to `repomap_token_budget` (~4 chars/token), and sorting selected entries deterministically by `(file_path, line_number)`.
   * `fts.rs`: Indexing `docs_globs` blobs from mirror `HEAD` and `agent_notes` into `fts_documents` (`porter unicode61`) and exposing BM25 `snippet()` search.
* **Gate:** `cargo test -p fenod --lib store providers context` (`wiremock` breakpoint/cache-key/semaphore tests, concurrent SQLite WAL read/write stress test with zero `SQLITE_BUSY`, deterministic `repomap_text` byte-equality test).

### `WP-4`: Hybrid Podman/`krun` Croft Manager & DNS-Safe Allowlist Proxy
1. **`crates/fenod/src/croft/mod.rs`:**
   * `CroftTransport` framing NDJSON stateless MCP calls (`ping`, `tools/list` with `ttlMs` cache, `tools/call`, `notifications/cancelled`) over `UnixStream`, `TcpStream` (isolated container netns TSI), and `VsockStream` (`#[cfg(target_os = "linux")]`).
2. **`crates/fenod/src/croft/podman.rs` (`PodmanCroftManager`):**
   * Support both `CroftKind::Podman` (`--runtime=crun`) and `CroftKind::Microvm` (`--runtime=krun`, `/dev/kvm` preflight check, `krun.cpus` & `krun.ram_mib` annotations).
   * **Primary Croft (`mutating`):** Per-agent async `Mutex`, lazy creation/start of persistent `feno-{agent_id}-primary`, persistent RW `/workspace` and `/cache` volumes (`CARGO_HOME`, `GOMODCACHE`, `npm_config_cache`), isolated IPC mount/netns, zero host secret env inheritance.
   * **Ephemeral Worker (`readonly`):** Per-agent `Semaphore` (`max_ephemeral_workers`), `podman run --rm --read-only --tmpfs /tmp:rw,noexec,size=1G`, `:ro` detached git worktree at `/workspace` and `:ro` `/cache`, automatic container + worktree cleanup on drop, and strict omission of mutating tools (`fs.apply_patch`, `git.remote.*`, `scm.*`).
3. **`crates/fenod/src/croft/proxy.rs` (4-Tier Host Network Boundary):**
   * `none`: `--network=none`, no proxy listener.
   * `allowlist`: `--network=none` + host HTTP `CONNECT` proxy (`proxy.sock` for `podman`; isolated netns loopback/vsock `5051` for `microvm`).
     * Reject non-`CONNECT` methods, ports other than `80`/`443`, and raw IPv4/IPv6 literals.
     * Match normalized lowercase host against `allowed_domains` (exact match or `.domain` suffix).
     * **DNS-Rebinding Guard:** Resolve via host `DnsResolver` trait (`tokio::net::lookup_host` in production, mockable in unit tests). Inspect **every** returned `SocketAddr` and abort if *any* address is non-global: loopback (`127.0.0.0/8`, `::1`), RFC1918 (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), CGNAT (`100.64.0.0/10`), link-local (`169.254.0.0/16`, `fe80::/10`), unspecified/broadcast, multicast, documentation/benchmarking, IPv6 ULA (`fc00::/7`), or IPv4-mapped IPv6 equivalents (`::ffff:...`). Dial the validated `SocketAddr` directly so DNS cannot rebind between check and connect.
   * `public_only`: `--network=pasta:--no-map-gw` (plus `--annotation krun.use_passt=1` on `microvm`) with host netns firewall rules dropping egress to all non-global IP ranges above (TCP/UDP/ICMP, forcing non-LAN DNS).
   * `unrestricted`: Standard rootless `pasta` (`krun.use_passt=1` on `microvm`).
* **Gate:** `cargo test -p fenod --lib croft` (exhaustive IP/domain/DNS-rebinding proxy rejection tests, `readonly` tool filtering tests, and container/microvm smoke tests when `localhost/feno-croft:latest` is built).

### `WP-5`: Policy Engine, Ingress, Crash-Only Orchestrator & Control Plane
1. **`crates/fenod/src/policy.rs`:**
   * Precedence glob matcher (`deny` > `require_approval` > `autonomous`; default `Deny` if unmatched; force `Deny` on mutating tools when `run.mode == "readonly"`).
   * Host tool router & executors: `git.history`, `git.remote.push_branch`, `scm.open_pull_request` (via `ScmProvider` trait + GitHub REST API v1 adapter), `memory.upsert_note` (updating `agent_notes` + `fts_documents`), `memory.search_docs` (FTS5 BM25 query), plus outbound `notify_webhooks` sender.
   * Per-`tool_use_id` SQLite receipt check around `git.remote.push_branch` and `scm.open_pull_request` to prevent duplicate external mutations on crash recovery.
2. **`crates/fenod/src/ingress/`:**
   * `schedulers.rs`: Per-agent heartbeat timers (also waking `SLEEPING` runs), `git` mirror pollers (`poll_interval`), and `inotify` directory watchers (`notify` crate) producing normalized events with deterministic `dedupe_key`s.
   * `mod.rs`: Deduplicating event ingest + **Triage Gate** (`gate_model`, `max_output_tokens = 128`, `temperature = 0.0`, empty tools -> strict JSON `{"wake": bool, "mode": "mutating" | "readonly", "goal": "...", "reason": "..."}`). Accepted events create a `QUEUED` run seeded with step `seq = 1` (`SYSTEM_EVENT`) and notify `Orchestrator`. Direct CLI triggers with explicit `mode` bypass the Triage Gate directly into `QUEUED`.
3. **`crates/fenod/src/orchestrator.rs`:**
   * Multi-agent/multi-run scheduler loop spawning concurrent run tasks, maintaining a `DashMap`/`Mutex<HashMap<RunId, CancellationToken>>`, and publishing `RunStreamEvent`s over a `tokio::sync::broadcast` channel.
   * Step loop executing in exact spec order:
     1. Cancellation token check & `renew_lease`.
     2. Pairing-safe compaction check (`last_prompt_tokens > max_context_tokens * compaction_trigger_ratio` and active turns `> 6`).
     3. Unanswered `ToolUse` recovery (or drain pending steering + invoke `worker_model` / `escalation_model` on `consecutive_tool_errors >= escalation_failure_threshold` with `boggart_escalation` log event; commit `MODEL_TURN`; transition `COMPLETED` if `stop_reason != ToolUse`).
     4. House-rule approval evaluation (`park_for_approval` -> `WAITING_APPROVAL` + `notify_webhooks` + SSE `ApprovalRequested`; `DENIED`/`EXPIRED` -> synthesize `is_error: true` `"USER_DENIED_ACTION: <note>"`; `PolicyDecision::Deny` -> synthesize `"POLICY_DENIED"`).
     5. Tool execution via `feno-croft` or host executor + atomic `append_step_with_steering` (`TOOL_RESULT` + drained `[USER STEERING]` blocks).
     6. `max_steps_per_wake` exhaustion -> transition `SLEEPING`.
4. **`crates/fenod/src/control.rs` & `crates/fenod/src/main.rs`:**
   * `axum` HTTP + SSE server listening on `control_unix_socket` (`chmod 0600`, removing stale socket file on startup) and optional `control_tcp_bind` (enforcing Bearer token auth from `control_bearer_token_env`).
   * Endpoints: `GET /v1/health`, `POST /v1/events`, `GET /v1/runs`, `GET /v1/runs/{id}`, `GET /v1/runs/{id}/events` (replays SQLite steps `seq > after_seq` then tails `broadcast::Receiver` while deduplicating by `seq`), `POST /v1/runs/{id}/steer`, `POST /v1/runs/{id}/cancel` (trips `CancellationToken` + forwards MCP `notifications/cancelled` + marks `CANCELLED`), `GET /v1/approvals`, `POST /v1/approvals/{id}/decide`.
   * `main.rs`: `--config` CLI parsing, `tracing_subscriber` setup, DB init, provider/context/croft/ingress/orchestrator/control startup, and graceful `SIGINT`/`SIGTERM` shutdown.
* **Gate:** `cargo test -p fenod` (including mid-tool-call and `WAITING_APPROVAL` crash-recovery integration tests proving zero orphaned `ToolUse` turns and zero duplicate side effects).

### `WP-6`: `feno` Thin CLI Client, Systemd Unit & End-to-End Smoke Suite
1. **`crates/feno/src/main.rs`:**
   * Dual-transport HTTP client connecting over Unix socket (`$XDG_RUNTIME_DIR/feno/control.sock` or `--socket`) by default, or TCP (`--url http://host:port` with `$FENOD_CONTROL_TOKEN` Bearer header).
   * `clap` subcommands:
     * `feno status`
     * `feno trigger <agent_id> --mode <mutating|readonly> "<prompt>"`
     * `feno runs [--agent <id>] [--state <state>] [--mode <mode>]`
     * `feno logs [-f] <run_id> [--after-seq <n>]` (SSE stream consumer formatting model turns, tool calls, truncated outputs, token/KV-cache hit rates, steering injections, and pending approval banners)
     * `feno steer <run_id> "<instruction>"`
     * `feno approvals`
     * `feno approve <approval_id> [--note "..."]`
     * `feno deny <approval_id> --note "<reason>"`
2. **Systemd Packaging:** Promote `config/systemd/fenod.service`.
3. **End-to-End Integration Suite:**
   * Full Unix-socket smoke test exercising `feno trigger` -> `feno logs -f` -> `feno steer` -> `WAITING_APPROVAL` -> `feno approve` -> `COMPLETED` against an in-process `fenod` + local `feno-croft` + `wiremock` LLM server.
   * Container & `krun` MicroVM image build verification (`podman build -f Containerfile.croft -t localhost/feno-croft:latest .`) and dual-runtime (`podman` + `microvm`) sandbox test.
* **Gate:** `cargo test --workspace && cargo clippy --workspace --all-targets -- -D warnings`.
