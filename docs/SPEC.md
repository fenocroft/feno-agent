# FenoCroft — Self-Hosted Always-On Agent Daemon (v1 Engineering Handoff Spec)

## Naming & Glossary
* **FenoCroft** — The project and agent runtime as a whole.
* **`feno`** — Thin CLI/TUI client binary (`feno status`, `feno steer`, `feno approve`).
* **`fenod`** — Privileged Host Orchestrator daemon running as a user-level `systemd` service (`fenod.service`).
* **`feno-croft`** — Unprivileged, isolated sandbox guest RPC server baked into a rootless Podman container or MicroVM/KVM image (`Containerfile.croft` -> `localhost/feno-croft:latest`).
* **`feno-protocol`** — Pure-data Rust crate shared across `fenod`, `feno-croft`, and `feno`.

---

## 1. System Overview & Architectural Invariants

`fenod` is a self-hosted, event-driven background agent runtime for Linux workstations and homelabs. Like its folklore namesake—a household workshop sprite that quietly tends chores overnight while respecting strict house rules—it decouples **event listening and credentialed orchestration** (`fenod` on the host) from **untrusted code/tool execution** (`feno-croft` inside a rootless Podman container or MicroVM/KVM guest).

### Hard Invariants (MUST NOT Be Violated)
1. **Zero Secrets in the Croft (Sandbox):** Croft containers/VMs never receive LLM API keys, Git SSH keys/PATs, webhook secrets, or direct access to `state.db`. All inference requests and external mutations (`git push`, PR creation, outbound notifications) execute inside `fenod` on the host.
2. **Zero Local Model Lifecycle Management:** `fenod` never spawns, loads, or unloads model weights in Ollama, vLLM, or `llama.cpp`. Every model is treated strictly as an external HTTP endpoint (`openai_chat`, `openai_responses`, or `anthropic_messages`), protected by per-provider `tokio::sync::Semaphore` concurrency limits.
3. **Byte-Identical Static Prompt Prefixes:** Context assembly MUST serialize tools and static repository context in a deterministic byte order (`BTreeMap`-sorted JSON keys, sorted symbol maps) so local vLLM/OpenAI prefix KV caches and Anthropic `cache_control` breakpoints never invalidate across steps.
4. **Crash-Only Single-Writer State:** All run state lives in a single SQLite WAL database (`max_connections = 1` on the writer pool; `max_connections = 4` on a read-only pool). Every state transition and `run_steps` row commits *before* executing side effects.
5. **No Orphaned Tool Calls:** Neither OpenAI nor Anthropic permits an assistant `ToolUse` turn without a matching `ToolResult` turn. Both crash recovery and context compaction MUST preserve `ToolUse` -> `ToolResult` pairing boundaries.
6. **Host-Enforced Network Policy:** All four croft network tiers (`none`, `allowlist`, `public_only`, `unrestricted`) are enforced on the host boundary (Podman flags, host netns rules, and host-side DNS resolution in the CONNECT proxy), never via guest-mutable firewall rules.

---

## 2. Cargo Workspace & File Ownership Layout

Target **Rust Edition 2024** (`rust-version = "1.94"`). Use `sqlx = "0.9.1"` with `features = ["runtime-tokio", "tls-rustls", "sqlite"]` (note: `sqlx` 0.9 requires `&'static str` SQL literals via `SqlSafeStr`; never pass dynamically `format!`-ed SQL strings to `sqlx::query`).

```text
feno/
├── Cargo.toml                        # Workspace root
├── config/
│   ├── fenod.example.toml             # Reference daemon configuration
│   └── systemd/
│       └── fenod.service              # User-level systemd unit
├── migrations/
│   └── 0001_v1_schema.sql            # SQLite WAL schema & FTS5 tables
├── Containerfile.croft              # Rootless croft image containing feno-croft, rg, git
└── crates/
    ├── feno-protocol/                 # Shared pure-data crate (NO async runtime or DB deps)
    │   └── src/
    │       ├── lib.rs
    │       ├── canonical.rs          # CanonicalTurn, ContentBlock, ToolSpec, canonicalize_json()
    │       ├── config.rs             # Typed serde structs for fenod.toml
    │       ├── mcp.rs                # Stateless MCP (2026-07-28) JSON-RPC 2.0 wire structs
    │       └── api.rs                # Control plane REST + SSE payload DTOs
    ├── feno-croft/                   # Static binary baked into container / VM image
    │   └── src/
    │       ├── main.rs               # CLI args: --listen unix:///... or vsock://5050
    │       ├── server.rs             # NDJSON stateless MCP dispatcher
    │       ├── truncate.rs           # Artifact spillover (/tmp/artifacts) + 4KB/8KB head/tail
    │       └── tools/
    │           ├── fs.rs             # fs.read_range, fs.apply_patch, fs.list_dir
    │           ├── search.rs         # search.ripgrep, search.file_outline (tree-sitter)
    │           └── shell.rs          # shell.exec, shell.spawn_bg, shell.poll_handle (PTY)
    ├── fenod/                         # Privileged Host Orchestrator daemon
    │   └── src/
    │       ├── main.rs               # Startup, signal handling, subsystem wiring
    │       ├── store.rs              # SQLite single-writer + reader pools, migrations, FTS5
    │       ├── providers/
    │       │   ├── mod.rs            # ModelProvider trait + SemaphoreProvider wrapper
    │       │   ├── openai.rs         # OpenAI & vLLM/Ollama/llama.cpp adapter
    │       │   └── anthropic.rs      # Anthropic Messages adapter w/ explicit cache breakpoints
    │       ├── croft/
    │       │   ├── mod.rs            # CroftManager + CroftTransport (Unix + AF_VSOCK)
    │       │   ├── podman.rs         # Persistent primary croft + ephemeral read-only workers
    │       │   └── proxy.rs          # Host HTTP CONNECT allowlist proxy w/ DNS-rebinding guard
    │       ├── context/
    │       │   ├── mod.rs            # ContextProvider trait
    │       │   ├── git_mirror.rs     # Bare mirror fetch + detached git worktree lifecycle
    │       │   ├── repomap.rs        # In-process tree-sitter symbol extractor & ranker
    │       │   └── fts.rs            # SQLite FTS5 BM25 indexer for Markdown docs & memory notes
    │       ├── ingress/
    │       │   ├── mod.rs            # Event normalization, deduplication, Triage Gate
    │       │   └── schedulers.rs     # Heartbeat timers, git ls-remote poller, inotify watcher
    │       ├── policy.rs             # Autonomous / RequireApproval / Deny + host tool router
    │       ├── orchestrator.rs       # Crash-only run state machine, compaction, steering drain
    │       └── control.rs            # axum HTTP + SSE server (Unix socket + optional Bearer TCP)
    └── feno/                          # Thin CLI/TUI client talking exclusively to control.sock/TCP
        └── src/
            └── main.rs               # runs, logs (SSE tail), steer, approve/deny, trigger
```

---

## 3. Configuration Contract (`fenod.toml`)

See `config/fenod.example.toml` in this archive for the complete reference file.

```toml
[daemon]
state_db = "~/.local/share/feno/state.db"
mirror_dir = "~/.local/share/feno/mirrors"
worktree_dir = "~/.local/share/feno/worktrees"
socket_dir = "/run/user/1000/feno"            # Fallback to $XDG_RUNTIME_DIR/feno
control_unix_socket = "/run/user/1000/feno/control.sock"
control_tcp_bind = "127.0.0.1:8420"          # Optional; requires control_bearer_token_env if non-loopback
control_bearer_token_env = "FENOD_CONTROL_TOKEN"

# --- External / Self-Hosted Inference Providers ---
[providers.local_vllm]
protocol = "openai_chat"                     # "openai_chat" | "openai_responses" | "anthropic_messages"
base_url = "http://127.0.0.1:8000/v1"
api_key_env = ""                             # Empty allowed for local endpoints
max_concurrency = 2                          # Enforced via tokio::sync::Semaphore
extra_headers = {}

[providers.anthropic]
protocol = "anthropic_messages"
base_url = "https://api.anthropic.com/v1"
api_key_env = "ANTHROPIC_API_KEY"
max_concurrency = 4
enable_explicit_cache_breakpoints = true

[providers.openai]
protocol = "openai_responses"
base_url = "https://api.openai.com/v1"
api_key_env = "OPENAI_API_KEY"
max_concurrency = 4

# --- Named Model Profiles ---
[models.local_primary]
provider = "local_vllm"
model = "Qwen3-30B-A3B"
max_context_tokens = 32768
max_output_tokens = 4096
temperature = 0.0
compaction_trigger_ratio = 0.70

[models.cloud_frontier]
provider = "anthropic"
model = "claude-sonnet-4-5"
max_context_tokens = 200000
max_output_tokens = 8192
temperature = 0.0
compaction_trigger_ratio = 0.75

# --- Agent Definitions ---
[[agents]]
id = "core-maintainer"
system_prompt_file = "~/.config/feno/prompts/core-maintainer.md"
gate_model = "local_primary"                 # Reuses resident local model by default (zero VRAM swap)
worker_model = "local_primary"
compactor_model = "local_primary"            # Optional; defaults to worker_model
escalation_model = "cloud_frontier"          # Optional ("boggart" escalation after repeated tool errors)
escalation_failure_threshold = 3
heartbeat_interval = "20m"
max_steps_per_wake = 25
lease_ms = 180000

[agents.croft]
kind = "podman"                              # "podman" | "microvm" | "kvm"
image = "localhost/feno-croft:latest"
cpus = 4
memory_mb = 8192
max_ephemeral_workers = 3
network_mode = "allowlist"                   # "none" | "allowlist" | "public_only" | "unrestricted"
allowed_domains = [
    "crates.io",
    "static.crates.io",
    "index.crates.io",
    "proxy.golang.org",
    "sum.golang.org",
    "registry.npmjs.org",
    "pypi.org",
    "files.pythonhosted.org"
]

[[agents.repos]]
id = "core-repo"
remote = "git@github.com:org/core-repo.git"
poll_interval = "5m"
watch_branches = ["main"]
repomap_token_budget = 3072
docs_globs = ["README.md", "docs/**/*.md", "ARCHITECTURE.md"]

[agents.policy]
autonomous = ["fs.*", "search.*", "shell.*", "git.history", "memory.*"]
require_approval = ["git.remote.push_branch", "scm.open_pull_request"]
deny = ["git.remote.force_push", "scm.merge_pull_request"]
approval_ttl_ms = 86400000
notify_webhooks = ["http://127.0.0.1:9090/feno-hook"]
```

---

## 4. Complete SQLite Database Schema (v1 Final)

Connection setup pragmas MUST be applied to every connection in both pools:
`journal_mode = WAL`, `synchronous = NORMAL`, `foreign_keys = ON`, `temp_store = MEMORY`, `mmap_size = 268435456`, `busy_timeout = 5000`.

See `migrations/0001_v1_schema.sql` in this archive.

```sql
-- Connection initialization pragmas (apply on every pool connection)
-- PRAGMA journal_mode = WAL;
-- PRAGMA synchronous = NORMAL;
-- PRAGMA foreign_keys = ON;
-- PRAGMA temp_store = MEMORY;
-- PRAGMA mmap_size = 268435456;
-- PRAGMA busy_timeout = 5000;

-- 1. Agent runtime state
CREATE TABLE IF NOT EXISTS agents (
    id                TEXT PRIMARY KEY,
    name              TEXT NOT NULL UNIQUE,
    croft_kind       TEXT NOT NULL CHECK (croft_kind IN ('podman', 'microvm', 'kvm')),
    primary_ref       TEXT,                     -- Container/VM ID of persistent primary croft
    status            TEXT NOT NULL CHECK (status IN ('IDLE', 'RUNNING', 'PAUSED', 'ERROR')),
    static_prefix_sha TEXT,
    next_heartbeat_at INTEGER,
    created_at        INTEGER NOT NULL
);

-- 2. Inbound normalized events
CREATE TABLE IF NOT EXISTS events (
    id                TEXT PRIMARY KEY,         -- ULID
    agent_id          TEXT NOT NULL REFERENCES agents(id),
    source            TEXT NOT NULL,            -- 'git_poll', 'heartbeat', 'webhook', 'inotify', 'cli'
    dedupe_key        TEXT NOT NULL UNIQUE,
    payload_json      TEXT NOT NULL,
    triage_status     TEXT NOT NULL CHECK (triage_status IN ('PENDING', 'DROPPED', 'ACCEPTED')),
    inferred_mode     TEXT CHECK (inferred_mode IN ('mutating', 'readonly')),
    triage_reason     TEXT,
    created_at        INTEGER NOT NULL
);

-- 3. Execution runs (mutating = sequential on primary croft; readonly = parallel ephemeral workers)
CREATE TABLE IF NOT EXISTS runs (
    id                TEXT PRIMARY KEY,         -- ULID
    agent_id          TEXT NOT NULL REFERENCES agents(id),
    trigger_event_id  TEXT REFERENCES events(id),
    mode              TEXT NOT NULL CHECK (mode IN ('mutating', 'readonly')),
    state             TEXT NOT NULL CHECK (state IN (
                          'QUEUED', 'RUNNING', 'WAITING_APPROVAL',
                          'SLEEPING', 'COMPLETED', 'FAILED', 'CANCELLED'
                      )),
    goal_summary      TEXT NOT NULL,
    repo_id           TEXT,
    worktree_branch   TEXT,
    worktree_head_sha TEXT,
    step_count        INTEGER NOT NULL DEFAULT 0,
    prompt_tokens     INTEGER NOT NULL DEFAULT 0,
    cached_tokens     INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    lease_expires_at  INTEGER,
    updated_at        INTEGER NOT NULL
);

-- 4. Durable append-only step log
CREATE TABLE IF NOT EXISTS run_steps (
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    seq               INTEGER NOT NULL,
    kind              TEXT NOT NULL CHECK (kind IN (
                          'SYSTEM_EVENT', 'MODEL_TURN', 'TOOL_RESULT', 'COMPACTION'
                      )),
    idempotency_key   TEXT NOT NULL UNIQUE,
    model_id          TEXT,
    content_json      TEXT NOT NULL,            -- Serialized CanonicalTurn
    compacted_by_seq  INTEGER,                  -- Non-null when superseded by a COMPACTION row
    duration_ms       INTEGER,
    created_at        INTEGER NOT NULL,
    PRIMARY KEY (run_id, seq)
);

-- 5. Mid-run human steering queue (drained between tool turns)
CREATE TABLE IF NOT EXISTS run_steering (
    id                TEXT PRIMARY KEY,         -- ULID
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    author            TEXT NOT NULL,
    message           TEXT NOT NULL,
    consumed_by_seq   INTEGER,                  -- Null until injected into a run_steps turn
    created_at        INTEGER NOT NULL
);

-- 6. Human-in-the-loop house-rule approval gates
CREATE TABLE IF NOT EXISTS approvals (
    id                TEXT PRIMARY KEY,         -- ULID
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    step_seq          INTEGER NOT NULL,
    tool_use_id       TEXT NOT NULL,
    tool_name         TEXT NOT NULL,
    tool_args_json    TEXT NOT NULL,
    risk_summary      TEXT NOT NULL,
    decision          TEXT NOT NULL DEFAULT 'PENDING'
                      CHECK (decision IN ('PENDING', 'APPROVED', 'DENIED', 'EXPIRED')),
    decision_note     TEXT,
    decided_by        TEXT,
    decided_at        INTEGER,
    expires_at        INTEGER NOT NULL,
    FOREIGN KEY (run_id, step_seq) REFERENCES run_steps(run_id, seq)
);

-- 7. Git mirror & Tree-sitter structural map cache
CREATE TABLE IF NOT EXISTS repo_snapshots (
    repo_id           TEXT PRIMARY KEY,
    remote_url        TEXT NOT NULL,
    mirror_path       TEXT NOT NULL,
    indexed_head_sha  TEXT NOT NULL,
    repomap_text      TEXT NOT NULL,
    updated_at        INTEGER NOT NULL
);

-- 8. Persistent behavioral/project memory notes
CREATE TABLE IF NOT EXISTS agent_notes (
    id                TEXT PRIMARY KEY,         -- ULID
    agent_id          TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    topic             TEXT NOT NULL,
    body              TEXT NOT NULL,
    pinned            INTEGER NOT NULL DEFAULT 0, -- 1 = injected into semi-static goal block
    updated_at        INTEGER NOT NULL,
    UNIQUE(agent_id, topic)
);

-- 9. Zero-dependency BM25 lexical search over Markdown docs & agent notes
CREATE VIRTUAL TABLE IF NOT EXISTS fts_documents USING fts5(
    owner_kind,       -- 'repo_doc' | 'agent_note'
    owner_id,         -- repo_id or agent_id
    path_or_topic,
    body,
    tokenize = 'porter unicode61'
);

CREATE INDEX IF NOT EXISTS idx_events_pending
    ON events(agent_id, triage_status, created_at);
CREATE INDEX IF NOT EXISTS idx_runs_scheduler
    ON runs(agent_id, mode, state, lease_expires_at, updated_at);
CREATE INDEX IF NOT EXISTS idx_steps_active
    ON run_steps(run_id, seq) WHERE compacted_by_seq IS NULL;
CREATE INDEX IF NOT EXISTS idx_steering_pending
    ON run_steering(run_id, created_at) WHERE consumed_by_seq IS NULL;
```

---

## 5. Subsystem Specifications

### 5.1 Provider Layer & KV-Cache Strategy (`crates/fenod/src/providers/`)
* **Canonical Internal Blocks (`CanonicalTurn`):**
  * `Role::User` | `Role::Assistant`
  * `ContentBlock`: `Text { text }`, `Reasoning { text, signature }`, `ToolUse { id, name, input: Value }`, `ToolResult { tool_use_id, content, is_error }`.
* **Concurrency Wrapper:** Wrap each configured `[providers.<name>]` instance in a shared `Arc<tokio::sync::Semaphore>` initialized with `max_concurrency`. Every `complete()` call acquires a permit before issuing HTTP I/O.
* **Prefix Determinism:**
  1. Sort `Vec<ToolSpec>` alphabetically by `ToolSpec.name` and recursively canonicalize `json_schema` keys via `BTreeMap`.
  2. Assemble prompt prefix strictly as:
      * Block A (Static): `system_instructions` + `\n\n# Repository Map\n` + `repomap_text` + the frozen, sorted skill catalog.
      * Block B (Semi-Static): Frozen trusted and pinned core memory + `runs.goal_summary`.
     * Block C (Dynamic): Uncompacted `run_steps` ordered by `seq ASC`.
  3. On **Anthropic**, emit `cache_control: {"type": "ephemeral"}` on the final tool in `tools`, on Block A, and on Block B.
  4. On **OpenAI / vLLM / llama.cpp**, emit Block A + Block B as the leading `system` message and pass `prompt_cache_key = format!("feno:{}:{}", agent_id, static_prefix_sha)`.
* **Triage Gate Call:** Uses `gate_model` with `max_output_tokens = 128`, `temperature = 0.0`, no tool schemas, requesting strict JSON:
  `{"wake": bool, "mode": "mutating" | "readonly", "goal": "string", "reason": "string"}`.

### 5.2 Croft Lifecycle & Network Enforcement (`crates/fenod/src/croft/`)
* **Concurrency & Pool Rules:**
  * **`mutating` Run:** Acquires per-agent async mutex for the persistent primary container (`feno-{agent_id}-primary`). Container starts lazily on first mutating run and stays running across runs. Mounts:
    * Persistent RW workspace volume -> `/workspace`
    * Persistent RW dependency cache volume -> `/cache` (`CARGO_HOME`, `GOMODCACHE`, `npm_config_cache`)
    * Host socket dir `$XDG_RUNTIME_DIR/feno/agents/{id}/primary/` -> `/run/feno` (`rpc.sock` + optional `proxy.sock`)
  * **`readonly` Run:** Acquires 1 permit from per-agent `ephemeral_semaphore` (`max_ephemeral_workers`). Creates a detached git worktree on the host (`git worktree add --detach <path> <sha>`), spawns `podman run --rm --read-only --tmpfs /tmp:rw,noexec,size=1G`, bind-mounts the worktree `:ro` at `/workspace`, bind-mounts `/cache:ro`, and removes the container + worktree on run exit. **Write tools (`fs.apply_patch`, `git.remote.*`, `scm.*`) MUST be omitted from the tool list for `readonly` runs.**
* **Four Network Modes:**
  1. `none`: `--network=none`. No `proxy.sock` mounted.
  2. `allowlist`: `--network=none`. Mount `proxy.sock` into `/run/feno/proxy.sock` (or listen on `AF_VSOCK` port `5051` for VMs). Inject `HTTP_PROXY` and `HTTPS_PROXY` pointing to `feno-croft`'s localhost forwarder bridged to `proxy.sock`.
     * **DNS-Rebinding Guard inside `proxy.rs`:** Parse `CONNECT host:port`. Reject raw IP literals. Match `host` against `allowed_domains` (exact match or `.domain` suffix, port `443` or `80` only). Resolve DNS on the host via `tokio::net::lookup_host`, inspect *every* returned `SocketAddr`, and **abort the connection** if any resolved IP is loopback, RFC1918 private, CGNAT (`100.64.0.0/10`), link-local (`169.254.0.0/16`, `fe80::/10`), multicast, or IPv6 ULA (`fc00::/7`). Dial the validated `SocketAddr` directly so DNS cannot rebind between check and connect.
  3. `public_only`: `--network=pasta:--no-map-gw` (containers) or dedicated `tap` netns (VMs), with host netns firewall rules dropping egress to all non-global IPs listed above (UDP/TCP/ICMP, including LAN DNS resolvers—force public upstream DNS or host-filtered DNS).
  4. `unrestricted`: Standard rootless Podman `pasta` / VM NAT networking.

### 5.3 Stateless MCP RPC Wire Contract (`crates/feno-protocol/src/mcp.rs` & `crates/feno-croft/`)
* **Framing:** Newline-delimited JSON-RPC 2.0 (`\n`-terminated UTF-8 frames) over `UnixStream` or `tokio_vsock::VsockStream`. No stateful MCP `initialize` handshake required; every request carries `params._meta.protocolVersion = "2026-07-28"`.
* **Methods Supported by `feno-croft`:**
  * `ping` -> `{"ok": true}`
  * `tools/list` -> returns tool schemas + `ttlMs: 3600000`
  * `tools/call` -> executes guest tool, supporting cooperative cancellation via `notifications/cancelled` (`requestId`) which sends `SIGTERM` -> 2s grace -> `SIGKILL` to the spawned process group.
* **Stdout/Stderr Truncation Rule (`truncate.rs`):**
  * Capture combined/separated output streams to `/tmp/artifacts/{call_id}.log`.
  * If output <= 12 KiB, return verbatim.
  * If output > 12 KiB, return:
    `<first 4096 bytes>\n\n[... TRUNCATED {omitted_bytes} bytes; full log at /tmp/artifacts/{call_id}.log — inspect with fs.read_range ...]\n\n<last 8192 bytes>`.

### 5.4 Zero-Vector Context Engine (`crates/fenod/src/context/`)
Implement behind `#[async_trait] pub trait ContextProvider: Send + Sync` so `sqlite-vec` or LSP sidecars can attach in v2:
1. **Bare Git Mirror (`git_mirror.rs`):** Clone attached repos once with `git clone --mirror <remote> <mirror_dir>/<repo_id>.git`. Poll changes via `git fetch --prune` and compare `refs/heads/<branch>` SHAs against `repo_snapshots.indexed_head_sha`.
2. **Tree-sitter Repo Map (`repomap.rs`):** When `HEAD` changes:
   * Enumerate tracked source files (`git -C <mirror> ls-tree -r --name-only HEAD`).
   * Parse `.rs`, `.go`, `.ts`/`.tsx`, `.py` blobs using compiled-in `tree-sitter` grammars to extract `(definitions: Vec<Symbol>, identifiers_referenced: HashSet<String>)`.
   * Score files/symbols by incoming cross-file identifier reference count.
   * Format top-ranked file paths and exported signatures (structs, traits, functions, methods—no bodies) up to `repomap_token_budget` (~4 chars/token heuristic), sorted deterministically by `(file_path, line_number)` after top-K selection so prefix bytes stay stable.
3. **FTS5 Docs & Memory:** Index files matching `docs_globs` from the mirror `HEAD` into `fts_documents`. [WP-12](work-packages/WP-12-skills-and-memory.md) adds active trusted memory facts and episodic run summaries in distinct FTS5 namespaces. Quarantined, rejected, archived, and superseded facts are excluded from the active fact index.

### 5.5 Execution Loop, Steering & Approval Recovery (`crates/fenod/src/orchestrator.rs`)
Each step iteration in `execute_run` performs these operations in exact order:
1. **Cancellation & Lease Check:** Check per-run `CancellationToken`; renew `runs.lease_expires_at`.
2. **Compaction Check:** If `last_prompt_tokens` exceeds `max_context_tokens * compaction_trigger_ratio` and uncompacted turn count exceeds 6, summarize turns `[0 .. len - 4]` using `compactor_model` into a `COMPACTION` row and set `compacted_by_seq` on older rows.
3. **Unanswered Tool Recovery:** Load active turns (`compacted_by_seq IS NULL`). Inspect the final turn:
   * If the final turn is NOT an unanswered `Role::Assistant` `ToolUse`, assemble `ContextPayload`, invoke `worker_model` (or `escalation_model`—logged as `boggart_escalation`—if `consecutive_tool_errors >= threshold`), commit `MODEL_TURN`, and exit to `COMPLETED` if `stop_reason != ToolUse`.
4. **Policy & Approval Gate (House Rules):** For each `ToolUse` in the active assistant turn:
   * Check `approvals` table for an existing decision matching `(run_id, step_seq, tool_use_id)`.
   * If policy returns `RequireApproval` and no decision exists: insert `PENDING` row into `approvals`, set `runs.state = 'WAITING_APPROVAL'`, fire outbound `notify_webhooks`, and return cleanly from the worker task.
   * If an approval exists with `decision == 'DENIED'`: synthesize an `is_error: true` `ToolResult` containing `"USER_DENIED_ACTION: " + decision_note` without executing the tool.
   * If policy returns `Deny`: synthesize an `is_error: true` `ToolResult` containing `"POLICY_DENIED"`.
   * Otherwise (`Autonomous` or `APPROVED`): dispatch to `feno-croft` (for `fs.*`, `search.*`, `shell.*`) or host executor (for `git.remote.*`, `scm.*`, `memory.*`).
5. **Mid-Run Steering Drain:** Within the same transaction that commits the `TOOL_RESULT` turn, query `run_steering WHERE run_id = ?1 AND consumed_by_seq IS NULL ORDER BY created_at ASC`. Append any steering messages as `ContentBlock::Text { text: format!("[USER STEERING]: {}", msg) }` inside that same `Role::User` turn and mark `consumed_by_seq = new_seq`.
6. **Wake Budget Yield:** If `step_idx` hits `max_steps_per_wake`, transition `runs.state = 'SLEEPING'` so the next heartbeat resumes cleanly.

### 5.6 Control Plane HTTP + SSE API (`crates/fenod/src/control.rs` & `crates/feno/`)
Bind `axum` router to `control_unix_socket` (`0600`) and optionally `control_tcp_bind` (enforcing `Authorization: Bearer <token>` middleware on TCP listeners).

| Endpoint | Method | Behavior |
| :--- | :--- | :--- |
| `/v1/health` | `GET` | Daemon uptime, SQLite WAL status, active croft counts. |
| `/v1/events` | `POST` | Inject external webhook or manual CLI trigger event (`202 Accepted` + `event_id`). |
| `/v1/runs` | `GET` | Filter runs by `agent_id`, `state`, `mode`, cursor pagination. |
| `/v1/runs/{id}` | `GET` | Run metadata, token/KV-cache hit stats, active worktree/branch, pending approvals. |
| `/v1/runs/{id}/events` | `GET` | **SSE Stream (`text/event-stream`)**: replays recent steps from `?after_seq=N` then streams live `step_committed`, `approval_requested`, `steering_queued`, and `state_changed` events via `tokio::sync::broadcast`. |
| `/v1/runs/{id}/steer` | `POST` | Body: `{"author": "cli", "message": "..."}`. Queues into `run_steering`; wakes run if `SLEEPING`. |
| `/v1/runs/{id}/cancel` | `POST` | Trips run `CancellationToken`, sends MCP `notifications/cancelled` to `feno-croft`, sets `CANCELLED`. |
| `/v1/approvals` | `GET` | Lists `PENDING` approvals across all agents (including git diff preview when applicable). |
| `/v1/approvals/{id}/decide` | `POST` | Body: `{"decision": "APPROVED" \| "DENIED", "decided_by": "cli", "note": "..."}`. Updates `approvals`, flips `runs.state` from `WAITING_APPROVAL` -> `QUEUED`, and signals `Orchestrator` `Notify`. |
| `/v1/skills` | `GET` | List skill manifests and sandbox paths; optional `?agent=<id>`. |
| `/v1/skills/{name}` | `GET` | Inspect a manifest, instructions, scripts, and references. |
| `/v1/skills/install` | `POST` | Body: `{"source": "https://… or /absolute/daemon/local/path"}`. Install a validated user skill pack. |
| `/v1/memory` | `GET` | List memory; optional `scope`, `pinned`, and `quarantined` filters. |
| `/v1/memory/search` | `GET` | Search trusted active facts by `query`, with optional `limit`. |
| `/v1/memory/history` | `GET` | List versions and supersession links for a `scope` and `topic`. |
| `/v1/memory/{id}/{action}` | `POST` | Review an entry with `approve`, `reject`, `pin`, or `unpin`. |

**`feno` CLI v1 Subcommands:**
* `feno status`
* `feno trigger <agent_id> --mode <mutating|readonly> "<prompt>"`
* `feno runs [--state WAITING_APPROVAL]`
* `feno logs -f <run_id>` (attaches to SSE endpoint)
* `feno steer <run_id> "<instruction>"`
* `feno approvals` / `feno approve <approval_id>` / `feno deny <approval_id> --note "<reason>"`

---

## 6. Execution DAG for Coding Agents (Parallel Work Packages)

Execute `WP-1` first to freeze shared types. Once `WP-1` compiles, **`WP-2`, `WP-3`, `WP-4`, and `WP-5` have zero overlapping files and can be assigned to four parallel coding agents.** Individual sub-agent ticket files are provided in `work-packages/`.

1. **`WP-1` (Foundation):** Workspace Scaffold & `feno-protocol` crate (`Cargo.toml`, `crates/feno-protocol/**`, `config/fenod.example.toml`).
2. **`WP-2` (Parallel Track A):** `feno-croft` stateless MCP binary & `Containerfile.croft`.
3. **`WP-3` (Parallel Track B):** SQLite WAL `StateStore`, OpenAI/vLLM + Anthropic `ModelProvider` adapters with `SemaphoreProvider`, and Tree-sitter/FTS5 Zero-Vector Context Engine.
4. **`WP-4` (Parallel Track C):** Hybrid rootless Podman `CroftManager` (persistent primary + ephemeral read-only worktrees) & DNS-rebinding-safe `CONNECT` allowlist proxy.
5. **`WP-5` (Parallel Track D / Integration):** Policy Engine, crash-only `Orchestrator` loop, Ingress/Triage Gate, and `axum` Unix/TCP HTTP + SSE Control Plane.
6. **`WP-6` (CLI & Packaging):** `feno` CLI client & user-level `systemd` unit (`fenod.service`).
