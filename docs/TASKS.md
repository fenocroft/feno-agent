# `hob` — Implementation Task Tracker

Status Legend:
- `[ ]` Not started
- `[~]` In progress
- `[x]` Completed & verified

Refer to [`docs/PLAN.md`](./PLAN.md) and [`docs/SPEC.md`](./SPEC.md) for architectural details and acceptance criteria.

---

## Dependency & Parallelism Overview

- **Sequential Foundation:** `WP-0` -> `WP-1`
- **Parallel Tracks (Zero File Overlap):** `WP-2` || `WP-3` || `WP-4` || `WP-5` (all unblock as soon as `WP-1` is `[x]`)
- **Final Integration & CLI:** `WP-6` (unblocks once `WP-2`..`WP-5` are `[x]`)

---

## `WP-0`: Environment & Toolchain Bootstrap
**Owner:** Lead / Setup
**Depends On:** None

- [x] **`WP0-1`** Install Rust `1.94+` (Edition `2024`) via `rustup` (`rustfmt`, `clippy`) and verify `cargo --version` / `rustc --version`.
- [x] **`WP0-2`** Verify rootless `podman`, `pasta`, `git`, `rg`, `/dev/kvm`, and `libkrun` / `crun-krun` (`krun`) runtime availability on the host.
- [x] **`WP0-3`** Verify workspace dependency versions resolve cleanly on crates.io (`sqlx` `0.9.x`, `axum`, `reqwest`, `tokio-vsock`, `tree-sitter` grammars).

---

## `WP-1`: Workspace Scaffold, `hob-protocol` & `hobd` Trait Seams
**Strict Paths:** `Cargo.toml`, `config/hobd.example.toml`, `crates/hob-protocol/**`, `crates/*/Cargo.toml`, `crates/hobd/src/lib.rs` (+ empty module stubs)
**Depends On:** `WP-0`

- [x] **`WP1-1`** Create root `Cargo.toml` (`edition = "2024"`, `rust-version = "1.94"`) and crate `Cargo.toml` manifests for `hob-protocol`, `hob-hearth`, `hobd`, and `hob`.
- [x] **`WP1-2`** Promote `docs/config/hobd.example.toml` to `config/hobd.example.toml`.
- [x] **`WP1-3`** Implement `crates/hob-protocol/src/canonical.rs` (`Role`, `ContentBlock`, `CanonicalTurn`, `ToolSpec`, `ContextPayload`, `TokenUsage`, `StopReason`, `ModelOutput`, `canonicalize_json`).
- [x] **`WP1-4`** Implement `crates/hob-protocol/src/config.rs` (typed config structs, `HearthKind` supporting `podman` + `microvm` in v1 and rejecting `kvm` with v2 guidance, `oci_runtime` override, path expansion, duration parsing, and cross-reference validation).
- [x] **`WP1-5`** Implement `crates/hob-protocol/src/mcp.rs` (stateless MCP `2026-07-28` JSON-RPC 2.0 wire types for `ping`, `tools/list`, `tools/call`, `notifications/cancelled`).
- [x] **`WP1-6`** Implement `crates/hob-protocol/src/api.rs` (control-plane REST DTOs and SSE `RunStreamEvent` payloads).
- [x] **`WP1-7`** Create `crates/hobd/src/lib.rs` with shared traits (`ModelProvider`, `ContextProvider`, `HearthManager`, `PolicyEvaluator`, `ToolRouter`, `ScmProvider`) and module stubs so `WP-3`, `WP-4`, and `WP-5` can compile independently with zero file collisions.
- [x] **`WP1-8`** **Verification Gate:** Pass `cargo test -p hob-protocol` (config round-trip + invalid config tests + `canonicalize_json` byte determinism) and `cargo check --workspace`.

---

## `WP-2`: `hob-hearth` Stateless MCP Binary & `Containerfile.hearth` (Parallel Track A)
**Strict Paths:** `crates/hob-hearth/**`, `Containerfile.hearth`
**Depends On:** `WP-1`

- [x] **`WP2-1`** Implement CLI & listener setup in `crates/hob-hearth/src/main.rs` supporting `--listen <unix:// | vsock:// | tcp://>` and `--proxy-bridge <unix:// | vsock:// | tcp://>` (guest localhost HTTP proxy forwarder).
- [x] **`WP2-2`** Implement NDJSON stateless MCP dispatcher in `crates/hob-hearth/src/server.rs` (`ping`, `tools/list` w/ `ttlMs: 3600000`, `tools/call`, and `notifications/cancelled` sending `SIGTERM` -> 2s -> `SIGKILL` to tracked child process groups).
- [x] **`WP2-3`** Implement `crates/hob-hearth/src/truncate.rs` (`/tmp/artifacts/{call_id}.log` spillover + UTF-8-safe `<= 12 KiB` verbatim / `4 KiB head + banner + 8 KiB tail` truncation).
- [x] **`WP2-4`** Implement filesystem tools in `crates/hob-hearth/src/tools/fs.rs` (`fs.read_range`, `fs.apply_patch`, `fs.list_dir`) with `/workspace` and `/tmp/artifacts` path jailing.
- [x] **`WP2-5`** Implement search tools in `crates/hob-hearth/src/tools/search.rs` (`search.ripgrep` via `rg --json`, `search.file_outline` via `tree-sitter`).
- [x] **`WP2-6`** Implement shell tools in `crates/hob-hearth/src/tools/shell.rs` (`shell.exec` with `timeout_ms` & dedicated process group, `shell.spawn_bg`, `shell.poll_handle`).
- [x] **`WP2-7`** Write `Containerfile.hearth` producing rootless `localhost/hob-hearth:latest` compatible with both `podman --runtime=crun` and `podman --runtime=krun`.
- [x] **`WP2-8`** **Verification Gate:** Pass `cargo test -p hob-hearth` (Unix & TCP RPC tests, `>12 KiB` truncation + `fs.read_range` artifact inspection, path traversal rejection, and `notifications/cancelled` process-group termination).

---

## `WP-3`: SQLite Store, Model Providers & Zero-Vector Context Engine (Parallel Track B)
**Strict Paths:** `migrations/0001_v1_schema.sql`, `crates/hobd/src/store.rs`, `crates/hobd/src/providers/**`, `crates/hobd/src/context/**`
**Depends On:** `WP-1`

- [x] **`WP3-1`** Promote `docs/migrations/0001_v1_schema.sql` to `migrations/0001_v1_schema.sql` (including per-`tool_use_id` host side-effect receipt tracking).
- [x] **`WP3-2`** Implement `crates/hobd/src/store.rs` with 1-writer / 4-reader SQLite WAL pools, all 6 pragmas, `&'static str` SQL queries, per-agent mode-aware `claim_next_run` (1 `mutating` / `max_ephemeral_workers` `readonly` + expired lease claim), `COMPACTION`-first `load_active_turns`, steering queue/drain, approval parking/decision/expiry, compaction, and FTS5 helpers.
- [x] **`WP3-3`** Implement `crates/hobd/src/providers/mod.rs` (`SemaphoreProvider`, deterministic sorted `ToolSpec` builder, SHA-256 `static_prefix_sha`).
- [x] **`WP3-4`** Implement `crates/hobd/src/providers/openai.rs` supporting both `openai_chat` (`/chat/completions`) and `openai_responses` (`/responses`), `prompt_cache_key`, `extra_headers`, and reasoning extraction.
- [x] **`WP3-5`** Implement `crates/hobd/src/providers/anthropic.rs` (`/messages`) with 3 `cache_control: {"type": "ephemeral"}` breakpoints, thinking signature preservation, and consecutive same-role turn coalescing.
- [x] **`WP3-6`** Implement `crates/hobd/src/context/git_mirror.rs` (bare `git clone --mirror` / `git fetch --prune`, branch SHA diffing, RAII detached `git worktree` lifecycle).
- [x] **`WP3-7`** Implement `crates/hobd/src/context/repomap.rs` (compiled-in `tree-sitter` Rust/Go/TS/Python symbol & cross-file reference ranker with deterministic `(file_path, line_number)` output capped at `repomap_token_budget`).
- [x] **`WP3-8`** Implement `crates/hobd/src/context/fts.rs` (`docs_globs` + `agent_notes` sync into `fts_documents` and BM25 `snippet()` queries).
- [x] **`WP3-9`** **Verification Gate:** Pass `wiremock` provider tests, concurrent SQLite WAL read/write stress test (zero `SQLITE_BUSY`), and deterministic `repomap_text` byte-equality test.

---

## `WP-4`: Hybrid Podman/`krun` Hearth Manager & DNS-Safe Proxy (Parallel Track C)
**Strict Paths:** `crates/hobd/src/hearth/**`
**Depends On:** `WP-1`

- [x] **`WP4-1`** Implement `HearthTransport` in `crates/hobd/src/hearth/mod.rs` supporting NDJSON MCP framing, timeouts, `tools/list` caching, and `notifications/cancelled` over `UnixStream`, `TcpStream` (netns TSI), and `VsockStream`.
- [x] **`WP4-2`** Implement `PodmanHearthManager` in `crates/hobd/src/hearth/podman.rs` supporting both `HearthKind::Podman` (`--runtime=crun`) and `HearthKind::Microvm` (`--runtime=krun` + `/dev/kvm` preflight + `krun.cpus` / `krun.ram_mib` annotations).
- [x] **`WP4-3`** Wire persistent primary hearths (`mutating`, per-agent mutex, RW `/workspace` + `/cache`) and ephemeral read-only worker hearths (`readonly`, per-agent semaphore, `--read-only`, `:ro` detached git worktree + `:ro` `/cache`, mutating tools stripped).
- [x] **`WP4-4`** Implement DNS-rebinding-safe HTTP `CONNECT` proxy in `crates/hobd/src/hearth/proxy.rs` (`allowlist` mode: ports `80`/`443` only, no IP literals, domain/subdomain match, pluggable host DNS lookup rejecting all non-global IPv4/IPv6/IPv4-mapped ranges, direct dial to validated `SocketAddr`).
- [x] **`WP4-5`** Implement host-enforced network setup for all 4 tiers (`none`, `allowlist`, `public_only` via `pasta:--no-map-gw` + non-global egress drops, and `unrestricted`, including `krun.use_passt=1` handling for `microvm`).
- [x] **`WP4-6`** **Verification Gate:** Pass proxy unit & socket tests rejecting `127.0.0.1`, `192.168.1.1`, `10.0.0.1`, `100.64.0.1`, `[::1]`, `[fd00::1]`, `[::ffff:127.0.0.1]`, non-80/443 ports, unallowed domains, and mocked DNS-rebinding records.

---

## `WP-5`: Policy Engine, Ingress, Orchestrator & Control Plane (Parallel Track D)
**Strict Paths:** `crates/hobd/src/policy.rs`, `crates/hobd/src/ingress/**`, `crates/hobd/src/orchestrator.rs`, `crates/hobd/src/control.rs`, `crates/hobd/src/main.rs`
**Depends On:** `WP-1` (integrates `WP-3` & `WP-4`)

- [x] **`WP5-1`** Implement `crates/hobd/src/policy.rs`: precedence glob matcher (`deny` > `require_approval` > `autonomous`), host tools (`git.history`, `git.remote.push_branch`, `scm.open_pull_request` via `ScmProvider` + GitHub REST v1 adapter, `memory.upsert_note`, `memory.search_docs`), per-`tool_use_id` receipt idempotency, and `notify_webhooks`.
- [x] **`WP5-2`** Implement `crates/hobd/src/ingress/schedulers.rs` (heartbeat timers, `git` mirror pollers, `inotify` directory watchers) and `crates/hobd/src/ingress/mod.rs` (deduplication + `gate_model` Triage Gate + initial `SYSTEM_EVENT` run seeding).
- [x] **`WP5-3`** Implement `crates/hobd/src/orchestrator.rs`: concurrent per-agent run task supervisor, `CancellationToken` registry, SSE `broadcast` bus, pairing-safe compaction rollover, unanswered `ToolUse` crash recovery, `boggart_escalation`, approval parking & `USER_DENIED_ACTION` synthesis, mid-run `run_steering` drain, and `max_steps_per_wake` `SLEEPING` yield.
- [x] **`WP5-4`** Implement `crates/hobd/src/control.rs`: `axum` router on `control_unix_socket` (`0600`) + optional Bearer-authenticated TCP listener serving all 9 `/v1/*` REST & SSE replay+live endpoints.
- [x] **`WP5-5`** Implement `crates/hobd/src/main.rs`: `--config` startup, subsystem wiring, agent registration, and `SIGINT`/`SIGTERM` graceful shutdown.
- [x] **`WP5-6`** **Verification Gate:** Pass end-to-end crash-recovery integration tests (termination mid-tool-call and while `WAITING_APPROVAL` -> clean resume with zero orphaned `ToolUse` turns and zero duplicate side effects).

---

## `WP-6`: `hob` CLI, Systemd Service & Full Workspace E2E
**Strict Paths:** `crates/hob/**`, `config/systemd/hobd.service` (+ workspace E2E tests)
**Depends On:** `WP-2`, `WP-3`, `WP-4`, `WP-5`

- [x] **`WP6-1`** Implement Unix-socket + Bearer-TCP HTTP/SSE client and all `clap` subcommands in `crates/hob/src/main.rs` (`status`, `trigger`, `runs`, `logs -f`, `steer`, `approvals`, `approve`, `deny`).
- [x] **`WP6-2`** Promote `docs/config/systemd/hobd.service` to `config/systemd/hobd.service`.
- [x] **`WP6-3`** Build `localhost/hob-hearth:latest` from `Containerfile.hearth` and run dual-runtime (`kind = "podman"` and `kind = "microvm"`) sandbox integration tests.
- [x] **`WP6-4`** Run full CLI smoke test (`hob trigger` -> `hob logs -f` -> `hob steer` -> `WAITING_APPROVAL` -> `hob approve` -> `COMPLETED`) over a temporary Unix control socket.
- [x] **`WP6-5`** **Final Release Gate:** `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` pass 100%.
