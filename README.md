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
│  • External webhooks (/v1/events)                  │ • Semaphore BYOM   │  │
│                                                    │ • House-rule policy│  │
│  • LLM HTTP APIs (vLLM / LM Studio / OpenAI /      │ • Host git push/PR │  │
│    Ollama / llama.cpp / Anthropic) ◀────────────── │ • DNS-safe proxy   │  │
│                                                    └─────────┬──────────┘  │
└──────────────────────────────────────────────────────────────┼─────────────┘
                                                               │
                            Stateless MCP 2026-07-28 (NDJSON)  │  CONNECT Proxy
                            rpc.sock / libkrun TSI / AF_VSOCK  │  proxy.sock
                                                               ▼
┌────────────────────────────────────────────────────────────────────────────┐
│ Hearth Sandbox (Rootless Podman `crun` OR `libkrun` KVM MicroVM `krun`)    │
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
| `crates/hob-hearth` | `hob-hearth` | Unprivileged guest RPC server baked into `Containerfile.hearth` (`localhost/hob-hearth:latest`). |
| `crates/hobd` | `hobd` | Privileged host orchestrator daemon (`systemd --user` service). |
| `crates/hob` | `hob` | Thin CLI client communicating over `control.sock` or Bearer-authenticated TCP. |

---

## Six Architectural Invariants

1. **Zero Secrets in the Hearth:** Sandboxes run with `--env-host=false` and never receive LLM API keys, Git SSH keys/PATs, webhook tokens, or `state.db`. Upstream git pushes and PR creation execute on the host inside `hobd` after house-rule policy checks.
2. **Zero Model Lifecycle Management:** `hobd` treats every model strictly as an external HTTP endpoint (`openai_chat`, `openai_responses`, or `anthropic_messages`), protected by per-provider `tokio::sync::Semaphore` concurrency limits so local GPUs are never hammered into OOM.
3. **Byte-Identical Static Prompt Prefixes:** Tool lists, JSON schemas (`BTreeMap` recursive key sorting), and Tree-sitter repository maps (`(file_path, line_number)` ordering) serialize deterministically so vLLM/OpenAI KV prefix caches and Anthropic `cache_control` breakpoints stay warm across turns.
4. **Crash-Only Single-Writer SQLite State:** All state lives in a single SQLite WAL database (`1` writer + `4` read-only connections) with idempotent `tool_receipts` so mid-turn crash recovery never double-executes external side effects.
5. **No Orphaned Tool Calls:** Both crash recovery and context compaction preserve `ToolUse` -> `ToolResult` pairing boundaries and place `COMPACTION` checkpoints ahead of surviving turns.
6. **Host-Enforced Network Policy:** All four sandbox network modes (`none`, `allowlist`, `public_only`, `unrestricted`) are enforced on the host boundary—including a DNS-rebinding-safe `CONNECT` proxy in `allowlist` mode that resolves DNS on the host, rejects all non-global IPv4/IPv6/IPv4-mapped addresses, and dials validated `SocketAddr`s directly.

---

## Prerequisites

* **Linux** with rootless **Podman** (`podman` + `pasta` + `crun`), `git`, and `ripgrep` (`rg`).
* **Rust `1.94+`** (Edition `2024`) with a C/C++ toolchain (`gcc`, `g++`, `pkg-config`) for bundled SQLite & Tree-sitter grammars.
* *(Optional — KVM Hardware MicroVMs)* `/dev/kvm` + `crun-krun` / `libkrun` (e.g. `sudo dnf install crun-krun libkrun` on Fedora) to run agents with `hearth.kind = "microvm"`.

---

## Build & Install

### 1. Build the Hearth Sandbox Image

```bash
podman build -f Containerfile.hearth -t localhost/hob-hearth:latest .
```

Both `hearth.kind = "podman"` (`--runtime=crun`) and `hearth.kind = "microvm"` (`--runtime=krun`) boot this same rootless image.

### 2. Build & Install Host Binaries (`hobd` and `hob`)

```bash
cargo build --release --workspace
cargo install --path crates/hobd
cargo install --path crates/hob
```

---

## Configuration (`hobd.toml`)

Copy the reference configuration and customize your inference endpoints, repositories, and house-rule policies:

```bash
mkdir -p ~/.config/hob/prompts
cp config/hobd.example.toml ~/.config/hob/hobd.toml
$EDITOR ~/.config/hob/prompts/core-maintainer.md
$EDITOR ~/.config/hob/hobd.toml
```

Key configuration sections in `config/hobd.example.toml`:
* **`[daemon]`** — Paths for `state.db`, bare `mirrors/`, ephemeral `worktrees/`, `control.sock` (`0600`), and optional `control_tcp_bind` + `control_bearer_token_env` (for Tailscale/LAN remote CLI access).
* **`[providers.<name>]`** — `openai_chat` (vLLM, LM Studio, Ollama, `llama.cpp`, OpenAI), `openai_responses`, or `anthropic_messages` (with 3 explicit `cache_control` breakpoints) + `max_concurrency`.
* **`[models.<profile>]`** — Context/output token budgets, temperature, and `compaction_trigger_ratio`.
* **`[[agents]]`** — System prompt path, `gate_model` (triage), `worker_model`, optional `compactor_model`, optional `escalation_model` ("boggart" fallback after consecutive tool failures), `[agents.hearth]` (`podman` or `microvm` + `none` / `allowlist` / `public_only` / `unrestricted`), `[[agents.repos]]`, and `[agents.policy]` (`autonomous`, `require_approval`, `deny`).

### Running Under `systemd --user`

```bash
mkdir -p ~/.config/systemd/user
cp config/systemd/hobd.service ~/.config/systemd/user/hobd.service
systemctl --user daemon-reload
systemctl --user enable --now hobd.service
journalctl --user -u hobd.service -f
```

---

## `hob` CLI Usage

By default, `hob` connects to `$XDG_RUNTIME_DIR/hob/control.sock` (override with `--socket <PATH>`, or `--url http://host:8420 --token $HOBD_CONTROL_TOKEN` for remote TCP). Add `--json` to any command for machine-readable output.

```bash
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

# Tail live run events over SSE (tool calls, KV-cache hit %, steering, approval banners)
hob logs -f <RUN_ID>

# Inject mid-run human steering (drained atomically into the next user/tool-result turn)
hob steer <RUN_ID> "Keep changes under 40 lines and include a curl example"

# Review and decide human-in-the-loop house-rule approval gates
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
* **Live SSE Inspector & Diff Card (Right Pane):** Real-time `RunStreamEvent` step replay & tailing (reasoning, tool calls/results, live steering notices) plus syntax-highlighted unified `diff_preview` approval cards.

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
# Run all unit, crash-recovery, CLI, and rootless Podman full-stack E2E tests
cargo test --workspace

# Enforce zero lint warnings across all targets
cargo clippy --workspace --all-targets -- -D warnings
```

Design and engineering documentation lives under [`docs/`](./docs):
* [`docs/SPEC.md`](./docs/SPEC.md) — Engineering specification & wire contracts
* [`docs/PLAN.md`](./docs/PLAN.md) — Architecture audit & phased implementation plan
* [`docs/TASKS.md`](./docs/TASKS.md) — Work-package tracker (`WP-0` .. `WP-6`)
