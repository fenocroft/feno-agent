# FenoCroft — Implementation Task Tracker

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

## `WP-1`: Workspace Scaffold, `feno-protocol` & `fenod` Trait Seams
**Strict Paths:** `Cargo.toml`, `config/fenod.example.toml`, `crates/feno-protocol/**`, `crates/*/Cargo.toml`, `crates/fenod/src/lib.rs` (+ empty module stubs)
**Depends On:** `WP-0`

- [x] **`WP1-1`** Create root `Cargo.toml` (`edition = "2024"`, `rust-version = "1.94"`) and crate `Cargo.toml` manifests for `feno-protocol`, `feno-croft`, `fenod`, and `feno`.
- [x] **`WP1-2`** Promote `docs/config/fenod.example.toml` to `config/fenod.example.toml`.
- [x] **`WP1-3`** Implement `crates/feno-protocol/src/canonical.rs` (`Role`, `ContentBlock`, `CanonicalTurn`, `ToolSpec`, `ContextPayload`, `TokenUsage`, `StopReason`, `ModelOutput`, `canonicalize_json`).
- [x] **`WP1-4`** Implement `crates/feno-protocol/src/config.rs` (typed config structs, `CroftKind` supporting `podman` + `microvm` in v1 and rejecting `kvm` with v2 guidance, `oci_runtime` override, path expansion, duration parsing, and cross-reference validation).
- [x] **`WP1-5`** Implement `crates/feno-protocol/src/mcp.rs` (stateless MCP `2026-07-28` JSON-RPC 2.0 wire types for `ping`, `tools/list`, `tools/call`, `notifications/cancelled`).
- [x] **`WP1-6`** Implement `crates/feno-protocol/src/api.rs` (control-plane REST DTOs and SSE `RunStreamEvent` payloads).
- [x] **`WP1-7`** Create `crates/fenod/src/lib.rs` with shared traits (`ModelProvider`, `ContextProvider`, `CroftManager`, `PolicyEvaluator`, `ToolRouter`, `ScmProvider`) and module stubs so `WP-3`, `WP-4`, and `WP-5` can compile independently with zero file collisions.
- [x] **`WP1-8`** **Verification Gate:** Pass `cargo test -p feno-protocol` (config round-trip + invalid config tests + `canonicalize_json` byte determinism) and `cargo check --workspace`.

---

## `WP-2`: `feno-croft` Stateless MCP Binary & `Containerfile.croft` (Parallel Track A)
**Strict Paths:** `crates/feno-croft/**`, `Containerfile.croft`
**Depends On:** `WP-1`

- [x] **`WP2-1`** Implement CLI & listener setup in `crates/feno-croft/src/main.rs` supporting `--listen <unix:// | vsock:// | tcp://>` and `--proxy-bridge <unix:// | vsock:// | tcp://>` (guest localhost HTTP proxy forwarder).
- [x] **`WP2-2`** Implement NDJSON stateless MCP dispatcher in `crates/feno-croft/src/server.rs` (`ping`, `tools/list` w/ `ttlMs: 3600000`, `tools/call`, and `notifications/cancelled` sending `SIGTERM` -> 2s -> `SIGKILL` to tracked child process groups).
- [x] **`WP2-3`** Implement `crates/feno-croft/src/truncate.rs` (`/tmp/artifacts/{call_id}.log` spillover + UTF-8-safe `<= 12 KiB` verbatim / `4 KiB head + banner + 8 KiB tail` truncation).
- [x] **`WP2-4`** Implement filesystem tools in `crates/feno-croft/src/tools/fs.rs` (`fs.read_range`, `fs.apply_patch`, `fs.list_dir`) with `/workspace` and `/tmp/artifacts` path jailing.
- [x] **`WP2-5`** Implement search tools in `crates/feno-croft/src/tools/search.rs` (`search.ripgrep` via `rg --json`, `search.file_outline` via `tree-sitter`).
- [x] **`WP2-6`** Implement shell tools in `crates/feno-croft/src/tools/shell.rs` (`shell.exec` with `timeout_ms` & dedicated process group, `shell.spawn_bg`, `shell.poll_handle`).
- [x] **`WP2-7`** Write `Containerfile.croft` producing rootless `localhost/feno-croft:latest` compatible with both `podman --runtime=crun` and `podman --runtime=krun`.
- [x] **`WP2-8`** **Verification Gate:** Pass `cargo test -p feno-croft` (Unix & TCP RPC tests, `>12 KiB` truncation + `fs.read_range` artifact inspection, path traversal rejection, and `notifications/cancelled` process-group termination).

---

## `WP-3`: SQLite Store, Model Providers & Zero-Vector Context Engine (Parallel Track B)
**Strict Paths:** `migrations/0001_v1_schema.sql`, `crates/fenod/src/store.rs`, `crates/fenod/src/providers/**`, `crates/fenod/src/context/**`
**Depends On:** `WP-1`

- [x] **`WP3-1`** Promote `docs/migrations/0001_v1_schema.sql` to `migrations/0001_v1_schema.sql` (including per-`tool_use_id` host side-effect receipt tracking).
- [x] **`WP3-2`** Implement `crates/fenod/src/store.rs` with 1-writer / 4-reader SQLite WAL pools, all 6 pragmas, `&'static str` SQL queries, per-agent mode-aware `claim_next_run` (1 `mutating` / `max_ephemeral_workers` `readonly` + expired lease claim), `COMPACTION`-first `load_active_turns`, steering queue/drain, approval parking/decision/expiry, compaction, and FTS5 helpers.
- [x] **`WP3-3`** Implement `crates/fenod/src/providers/mod.rs` (`SemaphoreProvider`, deterministic sorted `ToolSpec` builder, SHA-256 `static_prefix_sha`).
- [x] **`WP3-4`** Implement `crates/fenod/src/providers/openai.rs` supporting both `openai_chat` (`/chat/completions`) and `openai_responses` (`/responses`), `prompt_cache_key`, `extra_headers`, and reasoning extraction.
- [x] **`WP3-5`** Implement `crates/fenod/src/providers/anthropic.rs` (`/messages`) with 3 `cache_control: {"type": "ephemeral"}` breakpoints, thinking signature preservation, and consecutive same-role turn coalescing.
- [x] **`WP3-6`** Implement `crates/fenod/src/context/git_mirror.rs` (bare `git clone --mirror` / `git fetch --prune`, branch SHA diffing, RAII detached `git worktree` lifecycle).
- [x] **`WP3-7`** Implement `crates/fenod/src/context/repomap.rs` (compiled-in `tree-sitter` Rust/Go/TS/Python symbol & cross-file reference ranker with deterministic `(file_path, line_number)` output capped at `repomap_token_budget`).
- [x] **`WP3-8`** Implement `crates/fenod/src/context/fts.rs` (`docs_globs` + `agent_notes` sync into `fts_documents` and BM25 `snippet()` queries).
- [x] **`WP3-9`** **Verification Gate:** Pass `wiremock` provider tests, concurrent SQLite WAL read/write stress test (zero `SQLITE_BUSY`), and deterministic `repomap_text` byte-equality test.

---

## `WP-4`: Hybrid Podman/`krun` Croft Manager & DNS-Safe Proxy (Parallel Track C)
**Strict Paths:** `crates/fenod/src/croft/**`
**Depends On:** `WP-1`

- [x] **`WP4-1`** Implement `CroftTransport` in `crates/fenod/src/croft/mod.rs` supporting NDJSON MCP framing, timeouts, `tools/list` caching, and `notifications/cancelled` over `UnixStream`, `TcpStream` (netns TSI), and `VsockStream`.
- [x] **`WP4-2`** Implement `PodmanCroftManager` in `crates/fenod/src/croft/podman.rs` supporting both `CroftKind::Podman` (`--runtime=crun`) and `CroftKind::Microvm` (`--runtime=krun` + `/dev/kvm` preflight + `krun.cpus` / `krun.ram_mib` annotations).
- [x] **`WP4-3`** Wire persistent primary crofts (`mutating`, per-agent mutex, RW `/workspace` + `/cache`) and ephemeral read-only worker crofts (`readonly`, per-agent semaphore, `--read-only`, `:ro` detached git worktree + `:ro` `/cache`, mutating tools stripped).
- [x] **`WP4-4`** Implement DNS-rebinding-safe HTTP `CONNECT` proxy in `crates/fenod/src/croft/proxy.rs` (`allowlist` mode: ports `80`/`443` only, no IP literals, domain/subdomain match, pluggable host DNS lookup rejecting all non-global IPv4/IPv6/IPv4-mapped ranges, direct dial to validated `SocketAddr`).
- [x] **`WP4-5`** Implement host-enforced network setup for all 4 tiers (`none`, `allowlist`, `public_only` via `pasta:--no-map-gw` + non-global egress drops, and `unrestricted`, including `krun.use_passt=1` handling for `microvm`).
- [x] **`WP4-6`** **Verification Gate:** Pass proxy unit & socket tests rejecting `127.0.0.1`, `192.168.1.1`, `10.0.0.1`, `100.64.0.1`, `[::1]`, `[fd00::1]`, `[::ffff:127.0.0.1]`, non-80/443 ports, unallowed domains, and mocked DNS-rebinding records.

---

## `WP-5`: Policy Engine, Ingress, Orchestrator & Control Plane (Parallel Track D)
**Strict Paths:** `crates/fenod/src/policy.rs`, `crates/fenod/src/ingress/**`, `crates/fenod/src/orchestrator.rs`, `crates/fenod/src/control.rs`, `crates/fenod/src/main.rs`
**Depends On:** `WP-1` (integrates `WP-3` & `WP-4`)

- [x] **`WP5-1`** Implement `crates/fenod/src/policy.rs`: precedence glob matcher (`deny` > `require_approval` > `autonomous`), host tools (`git.history`, `git.remote.push_branch`, `scm.open_pull_request` via `ScmProvider` + GitHub REST v1 adapter, `memory.upsert_note`, `memory.search_docs`), per-`tool_use_id` receipt idempotency, and `notify_webhooks`.
- [x] **`WP5-2`** Implement `crates/fenod/src/ingress/schedulers.rs` (heartbeat timers, `git` mirror pollers, `inotify` directory watchers) and `crates/fenod/src/ingress/mod.rs` (deduplication + `gate_model` Triage Gate + initial `SYSTEM_EVENT` run seeding).
- [x] **`WP5-3`** Implement `crates/fenod/src/orchestrator.rs`: concurrent per-agent run task supervisor, `CancellationToken` registry, SSE `broadcast` bus, pairing-safe compaction rollover, unanswered `ToolUse` crash recovery, `boggart_escalation`, approval parking & `USER_DENIED_ACTION` synthesis, mid-run `run_steering` drain, and `max_steps_per_wake` `SLEEPING` yield.
- [x] **`WP5-4`** Implement `crates/fenod/src/control.rs`: `axum` router on `control_unix_socket` (`0600`) + optional Bearer-authenticated TCP listener serving all 9 `/v1/*` REST & SSE replay+live endpoints.
- [x] **`WP5-5`** Implement `crates/fenod/src/main.rs`: `--config` startup, subsystem wiring, agent registration, and `SIGINT`/`SIGTERM` graceful shutdown.
- [x] **`WP5-6`** **Verification Gate:** Pass end-to-end crash-recovery integration tests (termination mid-tool-call and while `WAITING_APPROVAL` -> clean resume with zero orphaned `ToolUse` turns and zero duplicate side effects).

---

## `WP-6`: `feno` CLI, Systemd Service & Full Workspace E2E
**Strict Paths:** `crates/feno/**`, `config/systemd/fenod.service` (+ workspace E2E tests)
**Depends On:** `WP-2`, `WP-3`, `WP-4`, `WP-5`

- [x] **`WP6-1`** Implement Unix-socket + Bearer-TCP HTTP/SSE client and all `clap` subcommands in `crates/feno/src/main.rs` (`status`, `trigger`, `runs`, `logs -f`, `steer`, `approvals`, `approve`, `deny`).
- [x] **`WP6-2`** Promote `docs/config/systemd/fenod.service` to `config/systemd/fenod.service`.
- [x] **`WP6-3`** Build `localhost/feno-croft:latest` from `Containerfile.croft` and run dual-runtime (`kind = "podman"` and `kind = "microvm"`) sandbox integration tests.
- [x] **`WP6-4`** Run full CLI smoke test (`feno trigger` -> `feno logs -f` -> `feno steer` -> `WAITING_APPROVAL` -> `feno approve` -> `COMPLETED`) over a temporary Unix control socket.
- [x] **`WP6-5`** **Final Release Gate:** `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` pass 100%.

## Routine Playbooks and Distribution

- [x] [`WP-10`: Routine Playbooks & Event Dispatch](work-packages/WP-10-routine-playbooks.md)
- [x] [`WP-11`: Packaging, Release Distribution & macOS Readiness](work-packages/WP-11-packaging-and-distribution.md)
- [x] [`WP-12`: Progressive Skills & Three-Tier Taint-Safe Memory](work-packages/WP-12-skills-and-memory.md)
- [~] [`WP-13`: Project Website & Signed Package Repositories](work-packages/WP-13-website-and-package-repositories.md) — implemented and verified locally; production Pages deployment and vanity redirects are pending.
- [~] `WP-14`: Website and signed package repository migration — website and package publishing move to [`fenocroft.github.io`](https://github.com/fenocroft/fenocroft.github.io); custom-domain handoff and live verification are operator steps.
