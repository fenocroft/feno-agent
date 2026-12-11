# `hob` — Self-Hosted Always-On Agent Daemon

`hob` is a self-hosted, event-driven background agent runtime for Linux workstations and homelabs. Named after the household workshop sprite of folklore—quietly tending chores overnight while respecting strict house rules—it strictly separates **privileged event listening, credentialed LLM inference, and external host mutations** (`hobd`) from **untrusted sandboxed code and tool execution** (`hob-hearth`).

---

## Architecture Overview

```text
┌────────────────────────────────────────────────────────────────────────────┐
│ Host (User Session / systemd --user)                                       │
│                                                                            │
│  ┌───────────┐   Unix Socket (0600) / Bearer TCP   ┌────────────────────┐  │
│  │ `hob` CLI │ ──────────────────────────────────▶ │      `hobd`        │  │
│  └───────────┘   REST + Live SSE (/v1/*)           │                    │  │
│                                                    │ • SQLite WAL + FTS5│  │
│  • Git bare mirror poller                          │ • Tree-sitter map  │  │
│  • Heartbeat & inotify watchers  ────────────────▶ │ • Triage Gate      │  │
│  • Forge webhooks (/v1/webhooks/*, /v1/events)     │ • Semaphore BYOM   │  │
│  • Additive MCP events (SEP-3415 push/poll/webhook)│ • House-rule policy│  │
│  • MCP ChatOps (Slack/Discord/WhatsApp/Matrix) ◀─▶ │ • Host git push/PR │  │
│                                                    │ • Host MCP plugins │  │
│  • LLM HTTP APIs (vLLM / LM Studio / OpenAI /      │ • DNS-safe proxy   │  │
│    Ollama / llama.cpp / Anthropic) ◀────────────── │                    │  │
│                                                    └─────────┬──────────┘  │
└──────────────────────────────────────────────────────────────┼─────────────┘
                                                               │
                            Stateless MCP 2026-07-28 (NDJSON)  │  CONNECT Proxy
                            rpc.sock / libkrun TSI / AF_VSOCK  │  proxy.sock
                                                               ▼
┌────────────────────────────────────────────────────────────────────────────┐
│ Hearth Sandbox (`native` OS Sandbox | Rootless Podman | `libkrun` MicroVM) │
│                                                                            │
│  `hob-hearth` (Zero API keys, zero SSH keys/PATs, zero DB access)          │
│  • Mutating runs: persistent primary hearth (`/workspace:rw`, `/cache:rw`) │
│  • Readonly runs: parallel ephemeral `--read-only` workers + `:ro` worktree│
│  • Tools: `fs.*`, `search.ripgrep`, `search.file_outline`, `shell.*`       │
│  • Spillover logs: `/tmp/artifacts/{call_id}.log` (4 KiB head + 8 KiB tail)│
└────────────────────────────────────────────────────────────────────────────┘
```

### Workspace Crates

| Crate | Binary / Lib | Role |
| :--- | :--- | :--- |
| `crates/hob-protocol` | `hob_protocol` | Pure-data shared crate: canonical turns, `BTreeMap` JSON schema canonicalization, `hobd.toml` config & validation, stateless MCP JSON-RPC 2.0 wire types, and control-plane REST/SSE DTOs. |
| `crates/hob-hearth` | `hob-hearth` | Unprivileged guest RPC server run directly inside OS sandboxes (`hearth.kind = "native"`) or baked into `Containerfile.hearth` (`localhost/hob-hearth:latest`) for `podman` / `microvm`. |
| `crates/hobd` | `hobd` | Privileged host orchestrator daemon (`systemd --user` service). |
| `crates/hob` | `hob` | Thin CLI & `ratatui` TUI client (`init`, `doctor`, `tui`, `status`, `trigger`, `runs`, `logs -f`, `steer`, `approvals`, `approve`, `deny`, `cancel`) over `control.sock` or Bearer-authenticated TCP. |

---

## Six Architectural Invariants

1. **Zero Secrets in the Hearth:** Sandboxes run with scrubbed environments and never receive LLM API keys, Git SSH keys/PATs, MCP plugin tokens, webhook tokens, or `state.db`. Upstream git pushes, PR creation, and external MCP plugins (`[mcp_plugins.<id>]`) execute exclusively on the host inside `hobd` after house-rule policy checks, and `stdio` MCP plugin children call `cmd.env_clear()` before re-injecting only explicit `env_passthrough` + `env_from_host` keys.
2. **Zero Model Lifecycle Management:** `hobd` treats every model strictly as an external HTTP endpoint (`openai_chat`, `openai_responses`, or `anthropic_messages`), protected by per-provider `tokio::sync::Semaphore` concurrency limits so local GPUs are never hammered into OOM.
3. **Byte-Identical Static Prompt Prefixes:** Tool lists (including `mcp.<id>.<tool>` plugin schemas encoded on LLM wires as `mcp__<id>__<tool>`, with reserved orchestrator-only `hob_chat.*` tools stripped), JSON schemas (`BTreeMap` recursive key sorting), and Tree-sitter repository maps (`(file_path, line_number)` ordering) serialize deterministically so vLLM/OpenAI KV prefix caches and Anthropic `cache_control` breakpoints stay warm across turns.
4. **Crash-Only Single-Writer SQLite State:** All state lives in a single SQLite WAL database (`1` writer + `4` read-only connections) with idempotent `tool_receipts` so mid-turn crash recovery never double-executes external side effects.
5. **No Orphaned Tool Calls:** Both crash recovery and context compaction preserve `ToolUse` -> `ToolResult` pairing boundaries and place `COMPACTION` checkpoints ahead of surviving turns.
6. **Host-Enforced Network Policy:** All four sandbox network modes (`none`, `allowlist`, `public_only`, `unrestricted`) are enforced on the host boundary—including a DNS-rebinding-safe `CONNECT` proxy in `allowlist` mode that resolves DNS on the host, rejects all non-global IPv4/IPv6/IPv4-mapped addresses, and dials validated `SocketAddr`s directly.

---

## Hearth Sandbox Tiers & Prerequisites

Each agent chooses one of three isolation tiers via `[agents.hearth] kind = "..."`:

| Tier (`hearth.kind`) | Isolation Mechanism | Image / Binary Requirement |
| :--- | :--- | :--- |
| `"native"` | Zero-image OS process sandbox (`bubblewrap` / `bwrap` namespaces on Linux; Seatbelt `/usr/bin/sandbox-exec` seam on macOS) | `hob-hearth` binary (`HOB_HEARTH_BIN`, adjacent to `hobd`, `$PATH`, or `hearth.image` override) — **no Podman or OCI image required** |
| `"podman"` | Rootless OCI containers (`podman --runtime=crun` + `pasta`) | `localhost/hob-hearth:latest` (`Containerfile.hearth`) |
| `"microvm"` | Hardware-isolated KVM MicroVMs (`podman --runtime=krun` via `libkrun` + `/dev/kvm`) | `localhost/hob-hearth:latest` + `/dev/kvm` + `crun-krun` / `libkrun` |

### Host Prerequisites
* `git` and `ripgrep` (`rg`).
* **Rust `1.94+`** (Edition `2024`) with a C/C++ toolchain (`gcc`, `g++`, `pkg-config`) for bundled SQLite & Tree-sitter grammars.
* **Sandbox runtime (one or more):**
  * *For `hearth.kind = "native"`*: `bubblewrap` (`bwrap`) on Linux, or `/usr/bin/sandbox-exec` on macOS.
  * *For `hearth.kind = "podman"`*: Rootless **Podman** (`podman` + `pasta` + `crun`).
  * *For `hearth.kind = "microvm"`*: Rootless **Podman** + `/dev/kvm` + `crun-krun` / `libkrun` (e.g. `sudo dnf install crun-krun libkrun` on Fedora).

---

## Build & Install

### 1. Build & Install Binaries (`hobd`, `hob`, and `hob-hearth`)

```bash
cargo build --release --workspace
cargo install --path crates/hobd
cargo install --path crates/hob
# Required for hearth.kind = "native" (optional for podman/microvm):
cargo install --path crates/hob-hearth
```

### 2. Build the Hearth Container Image (for `podman` & `microvm` tiers)

```bash
podman build -f Containerfile.hearth -t localhost/hob-hearth:latest .
```

Both `hearth.kind = "podman"` (`--runtime=crun`) and `hearth.kind = "microvm"` (`--runtime=krun`) boot this same rootless image. Agents configured with `hearth.kind = "native"` skip container images entirely.

---

## Quickstart & Configuration (`hob init` & `hob doctor`)

Scaffold a validated starter `~/.config/hob/hobd.toml`, `~/.config/hob/prompts/core-maintainer.md`, and `~/.config/systemd/user/hobd.service` in one command, then run preflight diagnostics:

```bash
# Scaffold starter config, maintainer system prompt, and user systemd unit
# (preserves existing files unless --force is passed; use --skip-systemd for containers/CI)
hob init

# Customize inference endpoints, repositories, MCP plugins, and house-rule policies
$EDITOR ~/.config/hob/hobd.toml
$EDITOR ~/.config/hob/prompts/core-maintainer.md

# Verify config, git/rg, native sandbox, Podman/hearth image, KVM/krun, MCP plugins, providers & hobd health
hob doctor
```

Key configuration sections in `config/hobd.example.toml`:
* **`[daemon]`** — Paths for `state.db`, bare `mirrors/`, ephemeral `worktrees/`, `control.sock` (`0600`), optional `control_tcp_bind` + `control_bearer_token_env` (for Tailscale/LAN remote CLI access), optional `webhook_secret_env` for signed forge webhooks, and optional `public_webhook_base_url` for SEP-3415 `/v1/mcp-webhooks/*` (empty/unset defaults to NAT-first outbound `push`/`poll`).
* **`[providers.<name>]`** — `openai_chat` (vLLM, LM Studio, Ollama, `llama.cpp`, OpenAI), `openai_responses`, or `anthropic_messages` (with 3 explicit `cache_control` breakpoints) + `max_concurrency`.
* **`[models.<profile>]`** — Context/output token budgets, temperature, and `compaction_trigger_ratio`.
* **`[mcp_plugins.<id>]`** — Optional host-side external MCP servers (`transport = "stdio"` or `"http"`) with secret-scrubbed environment injection (`env_passthrough` + `env_from_host`), HTTP `bearer_token_env`, and optional `chat_platform` / `supports_live_edits` for ChatOps channel plugins.
* **`[chat]` & `[chat.rbac]`** — Coalesced live status-card edit cadence (`status_edit_interval_ms = 3000`), approval diff truncation (`diff_preview_max_chars`), and centralized RBAC on immutable platform actor IDs (`approvers`, `steerers`, `viewers`).
* **`[[agents]]`** — System prompt path, `gate_model` (triage), `worker_model`, optional `compactor_model`, optional `escalation_model` ("boggart" fallback after consecutive tool failures), `[agents.hearth]` (`native`, `podman`, or `microvm` + `none` / `allowlist` / `public_only` / `unrestricted`), `[[agents.repos]]`, `[[agents.mcp]]`, `[[agents.mcp_events]]`, `[agents.chat]`, and `[agents.policy]` (`autonomous`, `require_approval`, `deny`).

### Host-Side MCP Plugins (`[mcp_plugins.<id>]` & `[[agents.mcp]]`)

Attach external Model Context Protocol servers (Linear, Jira, GitHub, GitLab, Forgejo, Sentry, Notion, etc.) directly in `hobd.toml` while keeping credentials strictly on the host:
* **Host-Only Execution & `cmd.env_clear()` Secret Scrubbing:** `transport = "stdio"` plugins spawn as managed child processes of `hobd` that immediately call `cmd.env_clear()` so `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `HOBD_CONTROL_TOKEN`, and SSH agent sockets never leak into third-party Node/Python MCP servers—only explicit `env_passthrough` keys and `env_from_host` mappings (`CHILD_VAR = "HOST_ENV_VAR"`) are injected. `transport = "http"` plugins connect from `hobd` using `bearer_token_env` and `extra_headers`.
* **Canonical Namespacing & Wire Codec:** Tools from `[mcp_plugins.<id>]` are namespaced internally as `mcp.<id>.<tool>` (e.g. `mcp.linear.get_issue`) for `[agents.policy]` globs (`"mcp.linear.*"`) and `tool_receipts`, and automatically encoded/decoded on OpenAI and Anthropic wires as `mcp__<id>__<tool>` (`^[a-zA-Z0-9_-]{1,64}$`).
* **Read-Only Run Filtering (`readonly_tools`):** Each `[[agents.mcp]]` attachment supports `expose_tools` and `readonly_tools` globs (with `trust_readonly_annotations = false` by default). During `readonly` runs, non-allowlisted plugin tools are stripped from the model's tool schema and rejected at dispatch.

### Bidirectional MCP ChatOps Channels (`[chat]`, `[chat.rbac]` & `[agents.chat]`)

Chat platforms (**Slack**, **Discord**, **WhatsApp**, **Telegram**, **Matrix**, etc.) run as **thin, stateless polyglot MCP Channel Plugins** (`chat_platform = "<slug>"` on `[mcp_plugins.<id>]`) while `hobd` retains 100% ownership of durable state, RBAC authorization, thread-to-run bindings, and status coalescing:
* **Orchestrator-Only `hob_chat.*` Tools (Zero LLM Tokens):** Status card updates (`hob_chat.upsert_status`), interactive approval cards (`hob_chat.prompt_approval`), final run summaries (`hob_chat.finish_run`), and reaction acknowledgments (`hob_chat.ack_input`) are invoked deterministically by `hobd` in Rust and **strictly stripped** from the LLM's `ToolSpec` list. Non-reserved tools on the same plugin (e.g., `read_thread`, `search_messages`) remain eligible for LLM use under `[[agents.mcp]]` and `[agents.policy]`.
* **Platform Identity Pinning & Immutable-ID RBAC:** Inbound frames (`notifications/hob.chat.inbound` over full-duplex `stdio` or `POST /v1/chat/inbound` for `http` plugins) have their platform pinned to the plugin's configured `chat_platform` slug so a compromised plugin can never spoof another platform's credentials. `hobd` authorizes every trigger, mid-run steering reply, cancel, and approval decision against `[chat.rbac]` (`approvers`, `steerers`, `viewers`) using raw immutable actor IDs (`slack:U049...`, `discord:1849...`, `whatsapp:+16035550199`, `matrix:@user:domain`).
* **Durable `notification_outbox`, 3s Live-Edit Coalescer & `#XXXX` Fallbacks:** Lifecycle milestones (`RUN_STARTED`, `APPROVAL_REQUESTED`, `STEERING_CONSUMED`, `RUN_COMPLETED`, `RUN_FAILED`, `RUN_CANCELLED`) commit atomically into SQLite `notification_outbox` alongside `runs` / `approvals` writes. Rich-edit platforms (`supports_live_edits = true`) coalesce rapid tool steps into smooth 3-second pinned card edits, while append-only channels like WhatsApp (`supports_live_edits = false`) suppress intermediate step chatter and support `#XXXX` 4-char run short-codes plus quoted/text-reply approval and steering fallbacks (`approve`, `deny: <reason>`, `#8Q2K also run clippy`).

### Additive MCP Event Sources (`[[agents.mcp_events]]` / SEP-3415)

`hobd` supports the MCP Events Beta extension (`io.modelcontextprotocol/events`, SEP-3415) as a **strictly additive** event producer alongside built-in `heartbeat`, `git_poll`, `inotify`, `webhook`, and `cli` triggers:
* **Zero Regression to Built-In Ingress:** Built-in schedulers (`heartbeat_interval`, `[[agents.repos]]` `poll_interval`, `watch_dirs`, and `/v1/webhooks/*`) always run natively in Rust with zero MCP dependencies. Static `[[agents.mcp_events]]` occurrences normalize into the unified `events` SQLite table (`source = 'mcp_event'`, `dedupe_key = "mcp:{plugin_id}:{sub_id}:{event_id}"`) feeding the same Triage Gate.
* **NAT-First Delivery Negotiation (`push` -> `poll` -> Standard Webhooks):** When `delivery = "auto"`, `hobd` negotiates outbound `push` (`events/stream`) -> `poll` (`events/poll`, injecting `Mcp-Name: <event>` on Streamable HTTP) so homelabs work with zero open firewall ports, upgrading to Standard Webhooks (`events/subscribe` + HMAC-SHA256 challenge/delivery verification on `POST /v1/mcp-webhooks/{id}`) when `daemon.public_webhook_base_url` is configured.
* **Client-Owned SQLite Watermarks:** `hobd` commits SEP-3415 `cursor` watermarks atomically inside the same SQLite transaction as ingested `events` rows (and `notifications/events/active` heartbeats), bounding reconnect replay via `max_replay_age_ms` and recovering automatically on `-32023 (InvalidCursor)`.
* **`UNTRUSTED_EXTERNAL_MCP_EVENT` Envelope, `max_run_mode` Ceiling & `events.watch_and_sleep`:** External payloads are wrapped in an explicit `UNTRUSTED_EXTERNAL_MCP_EVENT` envelope and clamped to each subscription's `max_run_mode` (`"readonly"` or `"mutating"`) even if prompt-injected text asks the triage model to mutate. Whenever an attached plugin advertises `io.modelcontextprotocol/events`, runs also gain the host tool `events.watch_and_sleep` to yield (`SLEEPING`) on a one-shot external occurrence (such as CI completion) with clean timeout expiry.

### Signed Forge Webhooks & Multi-Forge PR/MR Creation

`hobd` natively integrates with **GitHub**, **Forgejo** / **Gitea**, and **GitLab** without ever exposing credentials or webhook secrets inside `hob-hearth`:
* **Signed Forge Webhooks (`POST /v1/webhooks/{github|forgejo|gitea|gitlab}`):** Verifies webhook signatures/tokens on the host (`X-Hub-Signature-256` HMAC-SHA256 for GitHub/Forgejo/Gitea; `X-Gitlab-Token` constant-time verification for GitLab) using `daemon.webhook_secret_env` or per-repo `webhook_secret_env`, deduplicates deliveries, and routes events through the Triage Gate.
* **Multi-Forge Pull/Merge Requests (`scm.open_pull_request`):** Set `scm_kind = "github" | "forgejo" | "gitea" | "gitlab"`, `scm_token_env`, and optional `scm_api_base_url` on `[[agents.repos]]` to open GitHub/Forgejo/Gitea Pull Requests or GitLab Merge Requests from `hobd` after house-rule policy evaluation.
* **Git Diff Previews on Pending Approvals:** Whenever a mutating run hits a `require_approval` gate (such as `git.remote.push_branch` or `scm.open_pull_request`), `hobd` captures a unified git `diff_preview` of the worktree changes so operators can inspect exact code diffs directly in `hob approvals`, `hob run <RUN_ID>`, `hob logs -f`, and `hob tui`.

### Running Under `systemd --user`

```bash
# `hob init` installs ~/.config/systemd/user/hobd.service automatically:
systemctl --user daemon-reload
systemctl --user enable --now hobd.service
journalctl --user -u hobd.service -f
```

---

## `hob` CLI Usage

By default, `hob` connects to `$XDG_RUNTIME_DIR/hob/control.sock` (override with `--socket <PATH>`, or `--url http://host:8420 --token $HOBD_CONTROL_TOKEN` for remote TCP). Add `--json` to any command for machine-readable output.

```bash
# Scaffold starter configuration & run preflight environment/daemon diagnostics
hob init
hob doctor --config ~/.config/hob/hobd.toml

# Check daemon uptime, SQLite WAL health, and active hearth counts
hob status

# Trigger a parallel read-only investigation (ephemeral --read-only container + detached worktree)
hob trigger core-maintainer --mode readonly "Audit crates/hobd/src/hearth/proxy.rs for edge cases"

# Trigger a mutating chore on the agent's persistent primary hearth
hob trigger core-maintainer --mode mutating "Add a troubleshooting section to docs/ and push a branch"

# List runs (filter by --agent, --state, --mode) or inspect a single run
hob runs
hob runs --state WAITING_APPROVAL
hob run <RUN_ID>

# Tail live run events over SSE (live token-by-token ModelDelta streaming, tool calls, KV-cache %, diff approvals)
hob logs -f <RUN_ID>

# Inject mid-run human steering (drained atomically into the next user/tool-result turn)
hob steer <RUN_ID> "Keep changes under 40 lines and include a curl example"

# Review pending approval gates (with unified git diff previews) and approve or deny
hob approvals
hob approve <APPROVAL_ID> --note "Looks clean, push it"
hob deny <APPROVAL_ID> --note "Target branch feat/docs-troubleshooting instead"

# Cooperatively cancel an active run (kills in-flight guest process groups via MCP cancellation)
hob cancel <RUN_ID>

# Launch the interactive full-screen terminal dashboard
hob tui
hob tui --refresh-ms 1000 --agent core-maintainer
```

### `hob tui` Interactive Dashboard

`hob tui` opens a live full-screen terminal interface over the Unix control socket (`control.sock`) or remote Bearer-authenticated TCP (`--url` + `--token`):
* **Top Health & KV-Cache Bar:** Live online/offline badge, SQLite WAL status, active primary/ephemeral hearths, aggregate KV-cache hit rate, and filter tabs.
* **Runs & Approvals Queue (Left Pane):** Color-coded state badges (`RUNNING`, `!APPROVAL`, `QUEUED`, `SLEEPING`, `COMPLETED`, `FAILED`, `CANCELLED`), mode (`RW`/`RO`), step counts, KV-cache %, and a highlighted pending approvals queue.
* **Live Token-by-Token SSE Inspector & Diff Card (Right Pane):** Streams in-flight `RunStreamEvent::ModelDelta` reasoning, text, and tool-call badges live inside a `[step #N] STREAMING... ▍` card (seamlessly replaced on `StepCommitted` without duplication), alongside committed step history and syntax-highlighted unified git `diff_preview` approval cards.

| Key | Action |
| :--- | :--- |
| `Tab` / `Shift+Tab` / `h` / `l` | Switch focus between Runs list (left) and Stream Inspector (right) |
| `1` / `2` / `3` / `4` | Filter runs: `All` / `Active` / `Waiting Approval` / `Done` |
| `A` | Cycle discovered agent filter (`All Agents` / per-agent) |
| `j` / `k` / `↑` / `↓` | Move selected run (re-attaching live SSE) or scroll stream viewport |
| `PgUp` / `PgDn` / `g` / `G` | Page scroll or jump to top (`g`, pauses follow) / bottom (`G`, resumes follow) |
| `f` | Toggle live stream tailing (`[FOLLOW]` vs `[PAUSED]`) |
| `t` | Open **Trigger Run** modal (`↑`/`↓` agent, `Tab`/`Ctrl+t` `readonly` ⇄ `mutating`) |
| `s` | Open **Steer Run** modal to queue mid-run instructions |
| `a` / `d` | Open **Approve** (optional note) or **Deny** (required reason note) modal |
| `c` | Open **Cancel Run** confirmation modal for an active run |
| `r` | Force immediate daemon poll / reconnect |
| `?` | Toggle keyboard shortcuts help overlay |
| `q` / `Ctrl+c` | Quit `hob tui` |

---

## Development & Verification

```bash
# Run all unit, crash-recovery, CLI, rootless Podman, and live KVM MicroVM (`krun`) E2E tests
cargo test --workspace

# Run live hardware-isolated KVM MicroVM (`hearth.kind = "microvm"`, `podman --runtime=krun`) E2E suite directly
cargo test -p hobd --test wp7_microvm_krun_e2e

# Enforce zero lint warnings across all targets
cargo clippy --workspace --all-targets -- -D warnings
```

Design and engineering documentation lives under [`docs/`](./docs):
* [`docs/SPEC.md`](./docs/SPEC.md) — Engineering specification & wire contracts
* [`docs/PLAN.md`](./docs/PLAN.md) — Architecture audit & phased implementation plan
* [`docs/TASKS.md`](./docs/TASKS.md) — Work-package tracker (`WP-0` .. `WP-6`)
* [`docs/work-packages/`](./docs/work-packages) — Detailed specs for `WP-1` .. `WP-9` (including `WP-7` Host MCP Plugins, `WP-8` Bidirectional MCP ChatOps Channels, and `WP-9` Additive MCP Event Sources / SEP-3415)
