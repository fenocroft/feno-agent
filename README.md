# FenoCroft — Self-Hosted Always-On Agent Daemon

FenoCroft ([github.com/fenocroft/feno-agent](https://github.com/fenocroft/feno-agent)) is a self-hosted, event-driven background agent runtime for Linux workstations and homelabs. Named after the *fenoderee*—the helpful household and farmstead sprite of Manx folklore that quietly tends chores overnight in the workshop and croft while respecting strict house rules—it strictly separates **privileged event listening, credentialed LLM inference, and external host mutations** (`fenod`) from **untrusted sandboxed code and tool execution** (`feno-croft`).

---

## Architecture Overview

```text
┌────────────────────────────────────────────────────────────────────────────┐
│ Host (User Session / systemd --user)                                       │
│                                                                            │
│  ┌───────────┐   Unix Socket (0600) / Bearer TCP   ┌────────────────────┐  │
│  │ `feno` CLI │ ──────────────────────────────────▶ │      `fenod`        │  │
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
│ Croft Sandbox (`native` OS Sandbox | Rootless Podman | `libkrun` MicroVM) │
│                                                                            │
│  `feno-croft` (Zero API keys, zero SSH keys/PATs, zero DB access)          │
│  • Mutating runs: persistent primary croft (`/workspace:rw`, `/cache:rw`) │
│  • Readonly runs: parallel ephemeral `--read-only` workers + `:ro` worktree│
│  • Tools: `fs.*`, `search.ripgrep`, `search.file_outline`, `shell.*`       │
│  • Spillover logs: `/tmp/artifacts/{call_id}.log` (4 KiB head + 8 KiB tail)│
└────────────────────────────────────────────────────────────────────────────┘
```

### Workspace Crates

| Crate | Binary / Lib | Role |
| :--- | :--- | :--- |
| `crates/feno-protocol` | `feno_protocol` | Pure-data shared crate: canonical turns, `BTreeMap` JSON schema canonicalization, `fenod.toml` config & validation, stateless MCP JSON-RPC 2.0 wire types, and control-plane REST/SSE DTOs. |
| `crates/feno-croft` | `feno-croft` | Unprivileged guest RPC server run directly inside OS sandboxes (`croft.kind = "native"`) or baked into `Containerfile.croft` (`localhost/feno-croft:latest`) for `podman` / `microvm`. |
| `crates/fenod` | `fenod` | Privileged host orchestrator daemon (`systemd --user` service). |
| `crates/feno` | `feno` | Thin CLI & `ratatui` TUI client (`init`, `doctor`, `tui`, `status`, `trigger`, `routine`, `runs`, `logs -f`, `steer`, `approvals`, `approve`, `deny`, `cancel`) over `control.sock` or Bearer-authenticated TCP. |

---

## Six Architectural Invariants

1. **Zero Secrets in the Croft:** Sandboxes run with scrubbed environments and never receive LLM API keys, Git SSH keys/PATs, MCP plugin tokens, webhook tokens, or `state.db`. Upstream git pushes, PR creation, and external MCP plugins (`[mcp_plugins.<id>]`) execute exclusively on the host inside `fenod` after house-rule policy checks, and `stdio` MCP plugin children call `cmd.env_clear()` before re-injecting only explicit `env_passthrough` + `env_from_host` keys.
2. **Zero Model Lifecycle Management:** `fenod` treats every model strictly as an external HTTP endpoint (`openai_chat`, `openai_responses`, or `anthropic_messages`), protected by per-provider `tokio::sync::Semaphore` concurrency limits so local GPUs are never hammered into OOM.
3. **Byte-Identical Static Prompt Prefixes:** Tool lists (including `mcp.<id>.<tool>` plugin schemas encoded on LLM wires as `mcp__<id>__<tool>`, with reserved orchestrator-only `feno_chat.*` tools stripped), JSON schemas (`BTreeMap` recursive key sorting), and Tree-sitter repository maps (`(file_path, line_number)` ordering) serialize deterministically so vLLM/OpenAI KV prefix caches and Anthropic `cache_control` breakpoints stay warm across turns.
4. **Crash-Only Single-Writer SQLite State:** All state lives in a single SQLite WAL database (`1` writer + `4` read-only connections) with idempotent `tool_receipts` so mid-turn crash recovery never double-executes external side effects.
5. **No Orphaned Tool Calls:** Both crash recovery and context compaction preserve `ToolUse` -> `ToolResult` pairing boundaries and place `COMPACTION` checkpoints ahead of surviving turns.
6. **Host-Enforced Network Policy:** All four sandbox network modes (`none`, `allowlist`, `public_only`, `unrestricted`) are enforced on the host boundary—including a DNS-rebinding-safe `CONNECT` proxy in `allowlist` mode that resolves DNS on the host, rejects all non-global IPv4/IPv6/IPv4-mapped addresses, and dials validated `SocketAddr`s directly.

---

## Croft Sandbox Tiers & Prerequisites

Each agent chooses one of three isolation tiers via `[agents.croft] kind = "..."`:

| Tier (`croft.kind`) | Isolation Mechanism | Image / Binary Requirement |
| :--- | :--- | :--- |
| `"native"` | Zero-image OS process sandbox (`bubblewrap` / `bwrap` namespaces on Linux; Seatbelt `/usr/bin/sandbox-exec` seam on macOS) | `feno-croft` binary (`FENO_CROFT_BIN`, adjacent to `fenod`, `$PATH`, or `croft.image` override) — **no Podman or OCI image required** |
| `"podman"` | Rootless OCI containers (`podman --runtime=crun` + `pasta`) | OCI base image plus the installed static guest; images built from `Containerfile.croft` also bundle the guest |
| `"microvm"` | Hardware-isolated KVM MicroVMs (`podman --runtime=krun` via `libkrun` + `/dev/kvm`) | Same guest and image setup as Podman, plus `/dev/kvm` + `crun-krun` / `libkrun` |

### Host Prerequisites
* `git` and `ripgrep` (`rg`).
* **Rust `1.94+`** (Edition `2024`) with a C/C++ toolchain (`gcc`, `g++`, `pkg-config`) for bundled SQLite & Tree-sitter grammars.
* **Sandbox runtime (one or more):**
  * *For `croft.kind = "native"`*: `bubblewrap` (`bwrap`) on Linux, or `/usr/bin/sandbox-exec` on macOS.
  * *For `croft.kind = "podman"`*: Rootless **Podman** (`podman` + `pasta` + `crun`).
  * *For `croft.kind = "microvm"`*: Rootless **Podman** + `/dev/kvm` + `crun-krun` / `libkrun` (e.g. `sudo dnf install crun-krun libkrun` on Fedora).

---

## Build & Install

See the [FenoCroft website](https://fenocroft.dev) for the universal installer and
signed APT and DNF sources. The [Pages deployment guide](https://github.com/fenocroft/fenocroft.github.io#pages-cutover)
covers repository signing and domain setup.

The [release pipeline](.github/workflows/release.yml) builds DEB, RPM, Arch, and fully static
tarball bundles for Linux x86-64 and ARM64. Packaged `feno` and `fenod` target glibc 2.34;
`feno-croft` is statically linked with musl. Install a downloaded package with
`apt install ./feno_<version>_<arch>.deb`, `dnf install ./feno-<version>-1.<arch>.rpm`, or
`pacman -U ./feno-<version>-1-<arch>.pkg.tar.zst`. These commands require administrator
privileges; run `feno init` and manage the daemon as your regular user.

For an unprivileged install, verify the archive against the release's `SHA256SUMS`,
then extract it with `mkdir -p ~/.local` and
`tar --zstd -xf <archive>.tar.zst -C ~/.local --strip-components=1`.
Ensure `~/.local/bin` is on `PATH` and your system has a CA certificate bundle for HTTPS.
Nix users can use `nix profile install github:fenocroft/feno-agent`
or import `homeManagerModules.feno` and set `services.feno.enable` and `services.feno.settings`.
The release also includes the `feno-bin` PKGBUILD; the [Fedora spec](packaging/fedora/feno.spec)
uses vendored sources from the release for offline COPR builds. The Homebrew and LaunchAgent
templates prepare for macOS distribution; macOS guest runtime support is separate.

### 1. Build & Install Binaries (`fenod`, `feno`, and `feno-croft`)

```bash
cargo build --release --workspace
cargo install --path crates/fenod
cargo install --path crates/feno
# Required for croft.kind = "native" (optional for podman/microvm):
cargo install --path crates/feno-croft
```

### 2. Build the Croft Container Image (for `podman` & `microvm` tiers)

```bash
podman build -f Containerfile.croft -t localhost/feno-croft:latest .
```

The default image can also be pulled from `ghcr.io/fenocroft/feno-croft` and selected in
`[agents.croft].image`. Both container tiers use the installed static guest at
`/usr/libexec/feno/feno-croft` (or `FENO_CROFT_BIN`) when present, mounting it read-only.
For a custom image, include any tools your routine scripts need in that image. Agents using
the Linux native tier can run the installed guest directly.

---

## Quickstart & Configuration (`feno init` & `feno doctor`)

Scaffold `fenod.toml`, the starter prompt, and a `routines/` directory, then run preflight diagnostics:

```bash
# Scaffold starter config, maintainer system prompt, and user systemd unit
# (preserves existing files unless --force is passed; use --skip-systemd for containers/CI)
feno init

# Customize inference endpoints, repositories, MCP plugins, and house-rule policies
$EDITOR ~/.config/feno/fenod.toml
$EDITOR ~/.config/feno/prompts/core-maintainer.md

# Verify config, git/rg, native sandbox, Podman/croft image, KVM/krun, MCP plugins, providers & fenod health
feno doctor
feno service install --enable
feno service status
```

On Linux, configuration and state default to `$XDG_CONFIG_HOME/feno` and
`$XDG_DATA_HOME/feno` (usually `~/.config/feno` and `~/.local/share/feno`). Runtime sockets
use `$XDG_RUNTIME_DIR/feno`, with a private `/tmp/feno-<uid>` fallback. On macOS the
client defaults to `~/Library/Application Support/feno` (and honors an existing
`~/.config/feno`) and uses `$TMPDIR` for sockets when the path fits. Override the
directories with `FENO_CONFIG_DIR`, `FENO_DATA_DIR`, `FENO_SOCKET_DIR`, and `FENO_SHARE_DIR`.
An explicit daemon TOML path takes precedence. Set `FENO_SOCKET` or `--socket` when
connecting to a custom control socket.

Key configuration sections in `config/fenod.example.toml`:
* **`[daemon]`** — Paths for `state.db`, bare `mirrors/`, ephemeral `worktrees/`, `control.sock` (`0600`), `routines_dir` (`~/.config/feno/routines` watched via `inotify` for `*.md` routine playbooks), optional `control_tcp_bind` + `control_bearer_token_env` (for Tailscale/LAN remote CLI access), optional `webhook_secret_env` for signed forge webhooks, and optional `public_webhook_base_url` for SEP-3415 `/v1/mcp-webhooks/*` (empty/unset defaults to NAT-first outbound `push`/`poll`).
* **`[providers.<name>]`** — `openai_chat` (vLLM, LM Studio, Ollama, `llama.cpp`, OpenAI), `openai_responses`, or `anthropic_messages` (with 3 explicit `cache_control` breakpoints) + `max_concurrency`.
* **`[models.<profile>]`** — Context/output token budgets, temperature, and `compaction_trigger_ratio`.
* **`[mcp_plugins.<id>]`** — Optional host-side external MCP servers (`transport = "stdio"` or `"http"`) with secret-scrubbed environment injection (`env_passthrough` + `env_from_host`), HTTP `bearer_token_env`, and optional `chat_platform` / `supports_live_edits` for ChatOps channel plugins.
* **`[chat]` & `[chat.rbac]`** — Coalesced live status-card edit cadence (`status_edit_interval_ms = 3000`), approval diff truncation (`diff_preview_max_chars`), and centralized RBAC on immutable platform actor IDs (`approvers`, `steerers`, `viewers`).
* **`[[agents]]`** — System prompt path, `gate_model` (triage), `worker_model`, optional `compactor_model`, optional `escalation_model` ("boggart" fallback after consecutive tool failures), `[agents.croft]` (`native`, `podman`, or `microvm` + `none` / `allowlist` / `public_only` / `unrestricted`), `[[agents.repos]]`, `[[agents.mcp]]`, `[[agents.mcp_events]]`, `[[agents.routines]]`, `[agents.chat]`, and `[agents.policy]` (`autonomous`, `require_approval`, `deny`).

### Customize skills and routines

Create your own `SKILL.md` packs and routine Markdown playbooks, with runnable examples,
CLI verification, and the distinction between direct files and curated blueprints:
[Skills and memory](docs/skills-and-memory.md) · [Routine playbooks](docs/routines.md).

### Host-Side MCP Plugins (`[mcp_plugins.<id>]` & `[[agents.mcp]]`)

Use the [curated catalog](https://github.com/fenocroft/feno-plugins) to discover servers and inspect their configuration before attaching them:

```sh
feno plugin sync
feno plugin search --tier official --role events
feno plugin info forgejo
# Once the server has a pinned release:
feno plugin install forgejo --method auto
feno plugin enable forgejo --agent core-maintainer
feno plugin ls
feno plugin disable forgejo --agent core-maintainer
```

Search uses a one-hour cache and can fall back to the embedded catalog offline. `pending release` entries cannot be downloaded. For development, an already-installed native binary in `/usr/bin` or the Feno data directory's `plugins/bin` can be attached by name. `--method binary` verifies the archive's SHA-256 before installation. `--method package` uses the system package manager.

For a plugin with a published `oci_image`, choose rootless Podman instead:

```sh
feno plugin install forgejo --method container
feno plugin enable forgejo --agent core-maintainer --method container
```

Run these commands as the daemon user. Podman runs the pinned image over stdio without a TTY. Only the configured plugin variables are forwarded into the container. Use a Forgejo URL that is reachable from the container, rather than the host's loopback address. To build a local image before a release, see [native and container delivery](https://github.com/fenocroft/feno-plugins#native-and-container-delivery).

Set `FENOD_CONFIG` or pass `--config` to select the daemon TOML. Enablement preserves existing policy rules and prints the host environment variables to configure. Supply those to the `fenod` service, then restart it to load changes. Chat RBAC, channel routing, and event subscriptions are configured separately. Disabling detaches the tools from one agent; it preserves shared definitions and policy rules.

Attach external Model Context Protocol servers (Linear, Jira, GitHub, GitLab, Forgejo, Sentry, Notion, etc.) directly in `fenod.toml` while keeping credentials strictly on the host:
* **Host-Only Execution & `cmd.env_clear()` Secret Scrubbing:** `transport = "stdio"` plugins spawn as managed child processes of `fenod` that immediately call `cmd.env_clear()` so `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `FENOD_CONTROL_TOKEN`, and SSH agent sockets never leak into third-party Node/Python MCP servers—only explicit `env_passthrough` keys and `env_from_host` mappings (`CHILD_VAR = "HOST_ENV_VAR"`) are injected. `transport = "http"` plugins connect from `fenod` using `bearer_token_env` and `extra_headers`.
* **Canonical Namespacing & Wire Codec:** Tools from `[mcp_plugins.<id>]` are namespaced internally as `mcp.<id>.<tool>` (e.g. `mcp.linear.get_issue`) for `[agents.policy]` globs (`"mcp.linear.*"`) and `tool_receipts`, and automatically encoded/decoded on OpenAI and Anthropic wires as `mcp__<id>__<tool>` (`^[a-zA-Z0-9_-]{1,64}$`).
* **Read-Only Run Filtering (`readonly_tools`):** Each `[[agents.mcp]]` attachment supports `expose_tools` and `readonly_tools` globs (with `trust_readonly_annotations = false` by default). During `readonly` runs, non-allowlisted plugin tools are stripped from the model's tool schema and rejected at dispatch.

### Bidirectional MCP ChatOps Channels (`[chat]`, `[chat.rbac]` & `[agents.chat]`)

Chat platforms (**Slack**, **Discord**, **WhatsApp**, **Telegram**, **Matrix**, etc.) run as **thin, stateless polyglot MCP Channel Plugins** (`chat_platform = "<slug>"` on `[mcp_plugins.<id>]`) while `fenod` retains 100% ownership of durable state, RBAC authorization, thread-to-run bindings, and status coalescing:
* **Orchestrator-Only `feno_chat.*` Tools (Zero LLM Tokens):** Status card updates (`feno_chat.upsert_status`), interactive approval cards (`feno_chat.prompt_approval`), final run summaries (`feno_chat.finish_run`), and reaction acknowledgments (`feno_chat.ack_input`) are invoked deterministically by `fenod` in Rust and **strictly stripped** from the LLM's `ToolSpec` list. Non-reserved tools on the same plugin (e.g., `read_thread`, `search_messages`) remain eligible for LLM use under `[[agents.mcp]]` and `[agents.policy]`.
* **Platform Identity Pinning & Immutable-ID RBAC:** Inbound frames (`notifications/feno.chat.inbound` over full-duplex `stdio` or `POST /v1/chat/inbound` for `http` plugins) have their platform pinned to the plugin's configured `chat_platform` slug so a compromised plugin can never spoof another platform's credentials. `fenod` authorizes every trigger, mid-run steering reply, cancel, and approval decision against `[chat.rbac]` (`approvers`, `steerers`, `viewers`) using raw immutable actor IDs (`slack:U049...`, `discord:1849...`, `whatsapp:+16035550199`, `matrix:@user:domain`).
* **Durable `notification_outbox`, 3s Live-Edit Coalescer & `#XXXX` Fallbacks:** Lifecycle milestones (`RUN_STARTED`, `APPROVAL_REQUESTED`, `STEERING_CONSUMED`, `RUN_COMPLETED`, `RUN_FAILED`, `RUN_CANCELLED`) commit atomically into SQLite `notification_outbox` alongside `runs` / `approvals` writes. Rich-edit platforms (`supports_live_edits = true`) coalesce rapid tool steps into smooth 3-second pinned card edits, while append-only channels like WhatsApp (`supports_live_edits = false`) suppress intermediate step chatter and support `#XXXX` 4-char run short-codes plus quoted/text-reply approval and steering fallbacks (`approve`, `deny: <reason>`, `#8Q2K also run clippy`).

### Additive MCP Event Sources (`[[agents.mcp_events]]` / SEP-3415)

`fenod` supports the MCP Events Beta extension (`io.modelcontextprotocol/events`, SEP-3415) as a **strictly additive** event producer alongside built-in `heartbeat`, `git_poll`, `inotify`, `webhook`, and `cli` triggers:
* **Zero Regression to Built-In Ingress:** Built-in schedulers (`heartbeat_interval`, `[[agents.repos]]` `poll_interval`, `watch_dirs`, and `/v1/webhooks/*`) always run natively in Rust with zero MCP dependencies. Static `[[agents.mcp_events]]` occurrences normalize into the unified `events` SQLite table (`source = 'mcp_event'`, `dedupe_key = "mcp:{plugin_id}:{sub_id}:{event_id}"`) feeding the same Triage Gate.
* **NAT-First Delivery Negotiation (`push` -> `poll` -> Standard Webhooks):** When `delivery = "auto"`, `fenod` negotiates outbound `push` (`events/stream`) -> `poll` (`events/poll`, injecting `Mcp-Name: <event>` on Streamable HTTP) so homelabs work with zero open firewall ports, upgrading to Standard Webhooks (`events/subscribe` + HMAC-SHA256 challenge/delivery verification on `POST /v1/mcp-webhooks/{id}`) when `daemon.public_webhook_base_url` is configured.
* **Client-Owned SQLite Watermarks:** `fenod` commits SEP-3415 `cursor` watermarks atomically inside the same SQLite transaction as ingested `events` rows (and `notifications/events/active` heartbeats), bounding reconnect replay via `max_replay_age_ms` and recovering automatically on `-32023 (InvalidCursor)`.
* **`UNTRUSTED_EXTERNAL_MCP_EVENT` Envelope, `max_run_mode` Ceiling & `events.watch_and_sleep`:** External payloads are wrapped in an explicit `UNTRUSTED_EXTERNAL_MCP_EVENT` envelope and clamped to each subscription's `max_run_mode` (`"readonly"` or `"mutating"`) even if prompt-injected text asks the triage model to mutate. Whenever an attached plugin advertises `io.modelcontextprotocol/events`, runs also gain the host tool `events.watch_and_sleep` to yield (`SLEEPING`) on a one-shot external occurrence (such as CI completion) with clean timeout expiry.

### Routine Playbooks & Event Dispatch (`~/.config/feno/routines/*.md` & `[[agents.routines]]`)

The **Routine Engine** (`WP-10`) binds scheduled timers and inbound events (`git_poll`, `inotify`, `webhook`, `mcp_event`) to structured playbooks with deterministic zero-token filtering, partitioned debounce coalescing, concurrency arbitration, and strict privilege narrowing:
* **Hot-Reloaded `+++` Frontmatter Playbooks (`~/.config/feno/routines/*.md`):** Drop Markdown playbooks with `+++` TOML frontmatter into `daemon.routines_dir` (created automatically by `feno init` and validated by `feno doctor`). Static playbooks (`origin IN ('file', 'toml')`) hot-reload via `inotify` content hashing and are strictly immutable against REST/CLI delete (`409 Conflict`) and LLM tool mutations.
* **DST-Aware Schedules & Homelab Misfire Policies:** Supports IANA timezone/DST-aware `cron` schedules, post-completion `interval` timers (with optional `jitter_ms` so long local inference runs never stack), and one-shot `at` timestamps, paired with `misfire = { policy = "skip" | "fire_once_within", window_ms = ... }` so suspended or offline workstations never replay missed historical ticks in a loop.
* **Zero-Token Predicate Filters & Partitioned Debounce Coalescing:** JSON dot-path predicates (`eq`, `ne`, `in` with glob matching, `contains`, 64 KiB bounded-DFA `matches`, `exists`) evaluate in Rust at 0 token cost before consulting `gate_model` or spawning a `feno-croft` sandbox. Matching bursts coalesce per templated `partition_key` inside `routine_batches` up to `debounce_ms` / `max_batch_wait_ms` and arbitrate active runs via `queue`, `forbid`, `steer_active`, `cancel_previous`, or `parallel` (`readonly` routines only).
* **Untrusted Event Isolation, Monotonic `allow_only` Narrowing & Circuit Breaking:** Scalar template variables (`{{ event.data.* }}`) strip control bytes, newlines, and XML/HTML tags while raw payloads render exclusively inside `<untrusted_event_batch>` blocks. `[policy_override] allow_only` globs monotonically narrow (never escalate) the parent agent's `[agents.policy]`, agent-created proposals via `routines.propose` enter `PENDING_APPROVAL` behind human approval gates, and `routines.set_cursor` watermarks promote transactionally only on `COMPLETED` runs while `max_consecutive_failures` trips an automatic `ERROR` circuit breaker.

### Skills and Memory

Put a `SKILL.md` with `name` and `description` frontmatter in a directory under the feno config directory's `skills/` folder. YAML (`---`) and TOML (`+++`) are supported, along with optional `scripts/` and `references/` containing regular files. `feno skill install` copies a local skill pack or clones an HTTPS Git repository. When using a remote daemon, pass an absolute path on the daemon host or an HTTPS URL.

The agent gets a compact catalog and loads instructions with `skills.activate`. Installed skill scripts run in the croft from read-only mounts on Linux. Repo skills under `.feno/skills/` use the existing worktree sandbox, are labeled untrusted, and cannot shadow installed packs. `agents.skills` filters skill slugs; `allow_repo_skills = false` disables repo discovery. Agent-proposed packs show their full diff in the approval queue.

See [Skills and memory](docs/skills-and-memory.md) for an authoring example and
[Routine playbooks](docs/routines.md) for custom Markdown playbooks and blueprint templates.

Trusted pinned facts enter the next run's core memory. Archival facts are searchable and versioned; past compaction checkpoints and completed-run outcomes are searchable through `memory.search_episodes`. Writes from untrusted runs enter quarantine until an operator approves them. After upgrading from `agent_notes`, use `feno memory ls --quarantined` to review migrated notes, then pin any approved facts that belong in core memory.

### Signed Forge Webhooks & Multi-Forge PR/MR Creation

`fenod` natively integrates with **GitHub**, **Forgejo** / **Gitea**, and **GitLab** without ever exposing credentials or webhook secrets inside `feno-croft`:
* **Signed Forge Webhooks (`POST /v1/webhooks/{github|forgejo|gitea|gitlab}`):** Verifies webhook signatures/tokens on the host (`X-Hub-Signature-256` HMAC-SHA256 for GitHub/Forgejo/Gitea; `X-Gitlab-Token` constant-time verification for GitLab) using `daemon.webhook_secret_env` or per-repo `webhook_secret_env`, deduplicates deliveries, and routes events through the Triage Gate.
* **Multi-Forge Pull/Merge Requests (`scm.open_pull_request`):** Set `scm_kind = "github" | "forgejo" | "gitea" | "gitlab"`, `scm_token_env`, and optional `scm_api_base_url` on `[[agents.repos]]` to open GitHub/Forgejo/Gitea Pull Requests or GitLab Merge Requests from `fenod` after house-rule policy evaluation.
* **Git Diff Previews on Pending Approvals:** Whenever a mutating run hits a `require_approval` gate (such as `git.remote.push_branch` or `scm.open_pull_request`), `fenod` captures a unified git `diff_preview` of the worktree changes so operators can inspect exact code diffs directly in `feno approvals`, `feno run <RUN_ID>`, `feno logs -f`, and `feno tui`.

### Running Under `systemd --user`

```bash
feno service install --enable
journalctl --user -u fenod.service -f
```

---

## `feno` CLI Usage

By default, `feno` connects to `$XDG_RUNTIME_DIR/feno/control.sock` (override with `--socket <PATH>`, or `--url http://host:8420 --token $FENOD_CONTROL_TOKEN` for remote TCP). Add `--json` to any command for machine-readable output.

```bash
# Scaffold starter configuration & run preflight environment/daemon diagnostics
feno init
feno doctor --config ~/.config/feno/fenod.toml

# Check daemon uptime, SQLite WAL health, and active croft counts
feno status

# Trigger a parallel read-only investigation (ephemeral --read-only container + detached worktree)
feno trigger core-maintainer --mode readonly "Audit crates/fenod/src/croft/proxy.rs for edge cases"

# Trigger a mutating chore on the agent's persistent primary croft
feno trigger core-maintainer --mode mutating "Add a troubleshooting section to docs/ and push a branch"

# List runs (filter by --agent, --state, --mode) or inspect a single run
feno runs
feno runs --state WAITING_APPROVAL
feno run <RUN_ID>

# Tail live run events over SSE (live token-by-token ModelDelta streaming, tool calls, KV-cache %, diff approvals)
feno logs -f <RUN_ID>

# Inject mid-run human steering (drained atomically into the next user/tool-result turn)
feno steer <RUN_ID> "Keep changes under 40 lines and include a curl example"

# Review pending approval gates (with unified git diff previews) and approve or deny
feno approvals
feno approve <APPROVAL_ID> --note "Looks clean, push it"
feno deny <APPROVAL_ID> --note "Target branch feat/docs-troubleshooting instead"

# Cooperatively cancel an active run (kills in-flight guest process groups via MCP cancellation)
feno cancel <RUN_ID>

# Manage scheduled & event-driven routines (/v1/routines/*)
feno routine ls --agent core-maintainer
feno routine add weekday-audit --agent core-maintainer --cron "0 9 * * MON-FRI" --tz America/New_York --mode readonly --prompt "Run dependency & security audit"
feno routine inspect weekday-audit
feno routine fire weekday-audit --dry-run --event-json '{"data":{"draft":false,"pr_number":104}}'
feno routine pause weekday-audit
feno routine resume weekday-audit
feno routine rm weekday-audit

# Install or inspect a skill pack and review quarantined memory
feno skill install ./skills/build-check
feno skill ls --agent core-maintainer
feno skill inspect build-check
feno memory search "build command"
feno memory ls --quarantined
feno memory approve <MEMORY_ID>
feno memory pin <MEMORY_ID>

# Launch the interactive full-screen terminal dashboard
feno tui
feno tui --refresh-ms 1000 --agent core-maintainer
```

### `feno tui` Interactive Dashboard

`feno tui` opens a live full-screen terminal interface over the Unix control socket (`control.sock`) or remote Bearer-authenticated TCP (`--url` + `--token`):
* **Top Health & KV-Cache Bar:** Live online/offline badge, SQLite WAL status, active primary/ephemeral crofts, aggregate KV-cache hit rate, and filter tabs.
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
| `q` / `Ctrl+c` | Quit `feno tui` |

---

## Development & Verification

```bash
# Run all unit, crash-recovery, CLI, rootless Podman, and live KVM MicroVM (`krun`) E2E tests
cargo test --workspace

# Run live hardware-isolated KVM MicroVM (`croft.kind = "microvm"`, `podman --runtime=krun`) E2E suite directly
cargo test -p fenod --test microvm_krun_e2e

# Enforce zero lint warnings across all targets
cargo clippy --workspace --all-targets -- -D warnings
```

Design and engineering documentation lives under [`docs/`](./docs):
* [`docs/SPEC.md`](./docs/SPEC.md) — Engineering specification & wire contracts
* [`docs/PLAN.md`](./docs/PLAN.md) — Architecture audit & phased implementation plan
* [`docs/TASKS.md`](./docs/TASKS.md) — Work-package tracker (`WP-0` .. `WP-6`)
* [`docs/work-packages/`](./docs/work-packages) — Work-package specifications and handoffs.

## License

FenoCroft is licensed under the [Apache License, Version 2.0](./LICENSE).
