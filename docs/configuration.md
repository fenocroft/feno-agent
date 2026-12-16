+++
title = "Configuration reference"
description = "Configure fenod.toml: daemon paths, model providers, agents, crofts, integrations, and routines."
weight = 16
[taxonomies]
topics = ["getting started", "configuration"]
+++

`fenod.toml` configures the FenoCroft daemon. Run `feno init` to create a starter file, a system prompt, and a routines directory. This reference gives the defaults used when a key is omitted; the starter file explicitly sets some keys to different values.

- [Find, validate, and reload the configuration](#find-validate-and-reload-the-configuration)
- [Daemon](#daemon)
- [Providers](#providers)
- [Model profiles](#model-profiles)
- [Agents](#agents)
  - [Repositories](#repositories)
  - [Skills and memory](#skills-and-memory)
- [Croft sandbox and networking](#croft-sandbox-and-networking)
- [Tool policy](#tool-policy)
- [Host MCP plugins](#host-mcp-plugins)
  - [Per-agent tool attachments](#per-agent-tool-attachments)
  - [MCP event sources](#mcp-event-sources)
- [ChatOps](#chatops)
- [Routines](#routines)
  - [Triggers and misfires](#triggers-and-misfires)
  - [Filters and predicates](#filters-and-predicates)
  - [Execution and policy overrides](#execution-and-policy-overrides)
- [Security and credentials](#security-and-credentials)

## Find, validate, and reload the configuration

`fenod` selects the file in this order:

1. `fenod --config PATH` (short form `-c PATH`).
2. `FENOD_CONFIG`, the full filename.
3. `fenod.toml` in the platform configuration directory. `FENO_CONFIG_DIR` overrides that directory. On Linux the default is `$XDG_CONFIG_HOME/feno` or `~/.config/feno`; on macOS the daemon uses `~/.config/feno` if that directory exists, otherwise `~/Library/Application Support/feno`.

There is one configuration file per daemon invocation. Selecting an alternate file does not change default data, socket, or routines directories. `feno doctor --config PATH` uses the same file selection (including `FENOD_CONFIG`), but its connection to a running daemon is separate: use `feno --socket PATH …` or `FENO_SOCKET` for a custom socket. For a remote daemon use `feno --url URL …` or `FENO_URL`, with a token supplied via `FENOD_CONTROL_TOKEN` or `--token`. A URL takes precedence over the socket. Regular control commands do not obtain a socket path from `fenod.toml`.

Use absolute filesystem paths where possible. Path settings passed through the daemon's path helper (such as `state_db`, `system_prompt_file`, and `watch_dirs`) expand leading `~/`, `$HOME`, and `$XDG_RUNTIME_DIR`. Relative paths are relative to the process's working directory. TOML strings do not generally interpolate environment variables. Values of `*_env` keys are **variable names**, not secret values.

Before restarting, run `feno doctor` (or `feno doctor --config PATH` for a custom file). The `config` check loads the same parser and validator as `fenod`. Doctor also checks runtime dependencies, providers, plugins, playbooks, and the running daemon, so an overall failure can be separate from a valid `config` check. Startup and first use can still reveal errors such as an unusable socket, invalid policy glob, or missing plugin credentials. Unknown keys can be ignored by the parser, so a successful check alone does not catch typos in optional keys.

The daemon reads `fenod.toml` at startup. After editing it, use `systemctl --user restart fenod` for a systemd user service, or stop and relaunch a foreground `fenod` with the same arguments. A generated user unit can specify an explicit `--config`; check `systemctl --user cat fenod` when validating an alternate file. The daemon watches Markdown playbooks in the configured routines directory; inline TOML routine changes require a restart.

In the listings below, **required** means the key or table must be provided where used; **unset** means omit the key for the default behavior. `[daemon]` is required. The provider, model, and plugin maps default to empty; `[[agents]]` also defaults to an empty list, so `[daemon]` alone can parse but configures no agents. In an array of tables, nested tables belong to the most recent entry: put `[agents.croft]` and the other agent settings immediately after the corresponding `[[agents]]` before adding another agent.

## Daemon

`[daemon]` controls storage, control-plane listeners, and webhook and playbook paths.

- `state_db` — path string; default `<data directory>/state.db`, the SQLite database.
- `mirror_dir` — path string; default `<data directory>/mirrors`, for Git mirrors.
- `worktree_dir` — path string; default `<data directory>/worktrees`, for run worktrees.
- `socket_dir` — path string; default `FENO_SOCKET_DIR`, otherwise `$XDG_RUNTIME_DIR/feno` on Linux or `$TMPDIR/feno-<uid>` on macOS. If the platform candidate is missing, relative, or too long, the daemon uses `/tmp/feno-<uid>`. The directory must be private and fit worker socket paths under the 100-byte limit.
- `control_unix_socket` — path string; default `""`. A nonempty value wins over `FENO_SOCKET`; otherwise the daemon uses a nonempty `FENO_SOCKET` or `<socket_dir>/control.sock`. The full path must be shorter than 100 bytes. Use a dedicated parent directory owned by the daemon user; private directory setup enforces mode `0700`, and the socket uses `0600`.
- `control_tcp_bind` — optional string; default unset. Unset or blank disables TCP. Use an IP address and port, e.g. `127.0.0.1:8787` or `[::1]:8787`. TCP also requires an active personal access token (PAT) or a usable legacy bearer token. To bootstrap a PAT over the local socket, run `feno token create bootstrap --role admin`, then restart `fenod`.
- `control_bearer_token_env` — optional string; default unset. Environment variable for a legacy control TCP bearer token. An absent or blank value does not supply a token; PATs belong in the daemon's token store. The CLI's `FENOD_CONTROL_TOKEN` is a separate client setting.
- `webhook_secret_env` — optional string; default unset. Environment variable for built-in SCM webhook signature verification when the repository does not set its own. Signature verification is required for these webhooks on the TCP listener.
- `public_webhook_base_url` — optional string; default unset. External base URL for MCP webhook callbacks, with `http://` or `https://`; use HTTPS for public traffic. A blank value acts as unset. This setting supplies a callback URL to the MCP server; it does not open a listener or publish a route by itself.
- `routines_dir` — path string; default `<configuration directory>/routines`. Set `""` to disable loading and watching Markdown playbooks. Inline TOML routines are still loaded.

The data directory defaults to `$XDG_DATA_HOME/feno` or `~/.local/share/feno` on Linux, and `~/Library/Application Support/feno/data` on macOS. `FENO_DATA_DIR` overrides these defaults; explicit TOML paths still take precedence.

## Providers

`[providers.<id>]` defines an external inference endpoint or an [Agent Client Protocol (ACP)](@/docs/acp-providers.md) coding agent. `fenod` sends requests and limits concurrency; start and manage external HTTP inference servers separately.

- `protocol` — required string: `openai_chat`, `openai_responses`, `anthropic_messages`, or `acp`.
- `base_url` — required, nonblank string for HTTP providers and remote ACP (`http`/`websocket`); leave empty for `acp` with `transport = "stdio"`. For HTTP inference adapters, include the API prefix (often `/v1`); the adapters append `/chat/completions`, `/responses`, or `/messages`, respectively.
- `api_key_env` — string; default `""`. Name of the API key or bearer token variable in `secrets.env` or the daemon environment. Omit it for an unauthenticated local endpoint. An unset variable supplies no usable key; validation does not test credentials.
- `max_concurrency` — integer ≥ 1; default `2`. Simultaneous requests shared by all model profiles using this provider.
- `enable_explicit_cache_breakpoints` — boolean; default `false`. Enables explicit prompt-cache breakpoints for Anthropic Messages.
- `extra_headers` — string-to-string table; default `{}`. Additional headers on provider requests, written as an inline table or `[providers.<id>.extra_headers]`.

### ACP provider settings

When `protocol = "acp"`, configure `[providers.<id>.acp]` (see [ACP providers](@/docs/acp-providers.md) for examples and security modes):

- `transport` — string: `stdio` (default), `http` (Streamable HTTP+SSE), or `websocket`.
- `sandbox` — optional string: `croft` (default for `stdio`) or `host` (automatic for `http`/`websocket`, opt-in for `stdio`).
- `command` — required for `transport = "stdio"`; executable name on `$PATH` or absolute path (including adapters installed via `feno acp install <id>`).
- `args` — array of strings; default `[]`. Arguments passed to `command` (e.g. `["acp"]` or `["--acp"]`).
- `upstream_url`, `upstream_auth_header`, `upstream_auth_prefix`, `upstream_env_url_var`, `upstream_env_key_var` — optional host credential-injecting reverse proxy settings for `sandbox = "croft"` (`https://` upstream URL). Keeps API keys on the host while passing a dummy placeholder and `http://127.0.0.1:8119/upstream` to the guest.
- `allow_credentials_in_croft` — boolean; default `false`. Required explicit opt-in before `config_mounts` or `env_from_host` may be used in `sandbox = "croft"`.
- `config_mounts` — array of `{ host_path, guest_path = "", readonly = false }` tables; requires `allow_credentials_in_croft = true`. Defaults `guest_path` to `/tmp/feno-home/<basename>`.
- `ro_mounts` — array of additional read-only host paths mounted into native crofts beyond automatic toolchain prefix resolution.
- `env_passthrough` — array of host environment variable names forwarded in `sandbox = "host"` stdio mode after `env_clear()`.
- `env_from_host` — string-to-string table mapping child env vars to secret/host env keys (requires `allow_credentials_in_croft = true` in croft mode).
- `expose_mcp_bridge` — optional boolean; defaults to `true` for `stdio` and `false` for remote `http`/`websocket`. Exposes FenoCroft's policy-gated Host MCP Bridge in `session/new.mcpServers`.
- `auth_method_id` — optional ACP `authenticate` method ID advertised by the agent.
- `config_options` — string-to-string table of extra ACP `session/set_config_option` pairs applied after `session/new`.
- `startup_timeout_ms`, `prompt_timeout_ms` — positive integers; defaults `15000` ms and `1800000` ms.

## Model profiles

`[models.<id>]` names a model and its run limits. Agent model fields reference this profile ID; the provider receives the `model` string.

- `provider` — required string; must name an existing `[providers.<id>]`.
- `model` — required, nonblank string; exact model identifier advertised by the server.
- `max_context_tokens` — required positive integer, in tokens. Budget used for context management.
- `max_output_tokens` — required positive integer, in tokens. Maximum generated output requested per model call.
- `temperature` — number; default `0.0`. Sampling temperature; choose a value the endpoint accepts.
- `compaction_trigger_ratio` — number in `0.1` through `0.99` inclusive; default `0.75`. Fraction of the context budget at which to compact.

## Agents

Use one `[[agents]]` entry per agent. Each requires both `[agents.croft]` and `[agents.policy]`; see the [sandbox](#croft-sandbox-and-networking) and [policy](#tool-policy) sections.

- `id` — required, nonblank string; unique across agents. Used by commands such as `feno trigger`.
- `system_prompt_file` — required path string. Use a Markdown prompt created by `feno init` or supply your own. If the file is unreadable or empty, the daemon uses built-in instructions.
- `gate_model`, `worker_model` — required model profile IDs (strings). The gate decides whether/how to act on incoming events; the worker executes the run.
- `compactor_model` — optional model profile ID; defaults to the `worker_model` when omitted.
- `escalation_model` — optional model profile ID; default unset.
- `escalation_failure_threshold` — nonnegative integer; default `3`. The escalation model, if configured, takes over at this many consecutive failures; `0` makes it eligible immediately.
- `heartbeat_interval` — duration string; default `"20m"`. This and repo `poll_interval` take one positive integer followed by `ms`, `s`, `m`, `h`, or `d` (e.g. `"500ms"`, `"2h"`). They do not take combined durations like `"1h30m"`. Built-in ingress has no separate `[events]` table: heartbeat uses this interval, Git polling uses repo settings, and filesystem events use `watch_dirs`.
- `max_steps_per_wake` — integer ≥ 1; default `25`. Steps the worker can take per wake.
- `lease_ms` — positive integer; default `180000` ms (3 minutes). Run lease for execution and recovery.
- `watch_dirs` — array of path strings; default `[]`. Filesystem directories watched for built-in `inotify` events. Missing directories are skipped.
- `skills`, `allow_repo_skills` — see [Skills and memory](#skills-and-memory).

This is a complete configuration. Point `base_url` and `model` at your running inference server, and create the indicated prompt (or use the prompt from `feno init`).

```toml
[daemon]
# Use the platform storage and Unix socket defaults.

[providers.local]
protocol = "openai_chat"
base_url = "http://127.0.0.1:8000/v1"

[models.main]
provider = "local"
model = "your-served-model"
max_context_tokens = 32768
max_output_tokens = 4096

[[agents]]
id = "core-maintainer"
system_prompt_file = "~/.config/feno/prompts/core-maintainer.md"
gate_model = "main"
worker_model = "main"

[agents.croft]
kind = "native"
network_mode = "none"

[agents.policy]
autonomous = ["fs.read_range", "fs.list_dir", "search.*"]
```

### Repositories

`[[agents.repos]]` creates a per-agent Git mirror poller. Defaults to no repositories. The initial mirror sync indexes the repo; later changes emit `git_poll` events.

- `id` — required, nonblank string, unique within the agent.
- `remote` — required string; a remote Git can clone or fetch from as the daemon user. Prefer a URL without embedded credentials.
- `poll_interval` — positive duration string; default `"5m"`.
- `watch_branches` — array of branch-name strings; default `[]`. The mirror tries the listed refs in order, then falls back to HEAD and finally its first local branch ref.
- `repomap_token_budget` — nonnegative integer, in tokens; default `3072`. Context budget for repository signatures.
- `docs_globs` — array of repository-relative glob strings; default `[]`. Files to index for full-text documentation search.
- `scm_kind` — optional string: `github`, `forgejo` (alias `gitea`), or `gitlab`. When unset, host SCM tooling checks the remote and optional API base URL for forge names, then falls back to GitHub.
- `scm_token_env` — optional string. Override the token variable for forge API operations. The default names are `GITHUB_TOKEN`, `FORGEJO_TOKEN` (with `GITEA_TOKEN` fallback), and `GITLAB_TOKEN`.
- `scm_api_base_url` — optional string; default unset. Override the base URL used by host SCM tooling for a custom forge.
- `webhook_secret_env` — optional string; default unset. Repository-level built-in webhook secret variable, taking precedence over `daemon.webhook_secret_env`.

Append to the example agent to enable Git polling and Markdown indexing:

```toml
[[agents.repos]]
id = "handbook"
remote = "https://git.example.org/team/handbook.git"
watch_branches = ["main"]
poll_interval = "10m"
docs_globs = ["README.md", "docs/**/*.md"]
```

### Skills and memory

- `agents.skills` — array of skill slug globs on `[[agents]]`; default `["*"]`. Use `[]` to select no skills.
- `agents.allow_repo_skills` — boolean on `[[agents]]`; default `true`. Set `false` to exclude repo-supplied `.feno/skills` from this agent.
- `max_core_memory_bytes` — nonnegative integer on `[agents.memory]`; default `8192` bytes. Cap for the core-memory text included in the prompt.
- `consolidate_after_mutating_runs` — boolean on `[agents.memory]`; default `true`. Enable post-run memory consolidation after completed mutating runs.

See [Skills and memory](@/docs/skills-and-memory.md) for the discovery and trust rules.

## Croft sandbox and networking

In `[agents.croft]`:

- `kind` — required string: `native`, `podman`, or `microvm`. `native` runs a local guest binary under Linux `bubblewrap` or macOS Seatbelt. `podman` runs a rootless OCI container; `microvm` uses Podman with `krun`/libkrun and KVM. The standalone `kvm` value is reserved and rejected.
- `image` — string; default `""`. A nonblank OCI image reference is required for `podman` and `microvm`. For `native`, omit it for guest discovery, or give an executable path. Native discovery looks at a configured path first, then `FENO_CROFT_BIN`, installed libexec/nearby binaries, and `PATH`. For OCI backends `FENO_CROFT_BIN` can override the installed guest payload and must point to a static Linux guest for the correct architecture.
- `oci_runtime` — optional string. Omitted or blank uses `crun` for `podman` and `krun` for `microvm`; the native backend does not use an OCI runtime.
- `cpus`, `memory_mb` — positive integers; defaults `2` CPUs and `4096` MiB. Applied by the Podman and MicroVM backends.
- `max_ephemeral_workers` — integer ≥ 1; default `2`. Maximum ephemeral workers for this agent.
- `network_mode` — required string, one of the modes below.
- `allowed_domains` — array of hostname strings; default `[]`. Required and nonempty for `allowlist`. Use bare hostnames, with no scheme, path, port, or IP literal. A hostname also permits its subdomains, case-insensitively; no wildcard is needed.

**Network modes**

- `none` — no external network access from the croft.
- `allowlist` — host-mediated HTTP(S) proxy for allowed hostnames. The proxy allows ports `80` and `443`, rejects IP literals, and refuses a destination if any DNS answer is non-global.
- `public_only` — public network egress with private destinations blocked by the Linux backend's firewall. With native Linux this requires `pasta` (from `passt`) and firewall tooling. The macOS Seatbelt backend has more limited filtering; use `none` or `allowlist` when you require strict destination limits.
- `unrestricted` — network egress without FenoCroft's destination restrictions.

To allow guest downloads from a specific registry in a rootless OCI croft, replace the example's `[agents.croft]` block:

```toml
[agents.croft]
kind = "podman"
image = "ghcr.io/fenocroft/feno-croft:latest"
network_mode = "allowlist"
allowed_domains = ["registry.npmjs.org"]
```

The croft network mode applies to guest processes. Inference, Git mirror maintenance, and host MCP calls use the daemon's network. See [Croft security](@/docs/croft-security.md) for the sandbox boundary.

## Tool policy

`[agents.policy]` is a required table, even if empty. Its rule lists contain tool-name globs such as `search.*` or `mcp.catalog.lookup`.

- `autonomous` — string array; default `[]`. Matching tools can run without waiting for approval.
- `require_approval` — string array; default `[]`. Matching tools pause for approval.
- `deny` — string array; default `[]`. Matching tools are blocked.
- `approval_ttl_ms` — integer in milliseconds; default `86400000` (24 hours). Time before an outstanding approval expires. Use a positive value.
- `notify_webhooks` — string array of outbound notification URLs; default `[]`. Used for approval notifications; independent of the inbound webhook secrets and ChatOps routes.

Read-only restrictions are applied first. For tools available in the run, `deny` takes precedence over `require_approval`, which takes precedence over `autonomous`. Unmatched tools are normally denied. Where available, `routines.propose` and `skills.propose` always require approval unless denied; built-in helpers such as `events.watch_and_sleep`, `routines.list`, `routines.set_cursor`, skill browsing/activation, and memory search can run by default. A routine's `allow_only` can narrow this policy further. In TOML the run mode values are `readonly` and `mutating`.

## Host MCP plugins

`[mcp_plugins.<id>]` defines an MCP server running on or reached from the host. The ID must be nonempty, contain only ASCII letters, digits, `_`, and `-`, and must not contain `__`. Registering a server does not expose its tools to any agent.

- `transport` — required string: `stdio` or `http`.
- `command` — required nonblank executable string for `stdio`. Prefer an absolute path.
- `args` — `stdio` array of argument strings; default `[]`. Each argument is passed separately.
- `env_passthrough` — `stdio` array of variable names copied unchanged into the plugin; default `[]`. Missing variables are skipped.
- `env_from_host` — `stdio` string-to-string table of `child_name = "HOST_NAME"` mappings; default `{}`. Mapped variables must resolve to nonblank values at launch. The child starts with a cleared environment.
- `url` — required nonblank MCP endpoint URL for `http`, starting with `http://` or `https://`.
- `bearer_token_env` — optional string for `http`; default unset. If set to a variable name, requests require that variable to resolve to a nonblank token.
- `extra_headers` — `http` string-to-string table; default `{}`. Additional request headers. Both table fields can be inline or placed under `[mcp_plugins.<id>.env_from_host]` and `[mcp_plugins.<id>.extra_headers]`, respectively.
- `startup_timeout_ms` — positive integer; default `15000` ms.
- `call_timeout_ms` — positive integer; default `30000` ms.
- `schema_cache_ttl_sec` — nonnegative integer; default `3600` seconds. Cache duration for discovered tool and event schemas; `0` disables caching.
- `max_output_bytes` — integer ≥ 256; default `16384` bytes. Limits tool result output passed back to the agent.
- `chat_platform` — optional string; default unset. Marks a ChatOps plugin and pins inbound actor identity to this platform slug. Use ASCII letters, digits, `_`, or `-`, with no surrounding whitespace.
- `supports_live_edits` — boolean; default `true` (alias `live_edits`). Set `false` for append-only chat transports to suppress intermediate status edits.

### Per-agent tool attachments

`[[agents.mcp]]` defaults to no tool attachments. Each `plugin` is a required string referencing a registered plugin; attach each plugin at most once per agent.

- `expose_tools` — string array of upstream tool-name globs; default `[]` means no exposure filter.
- `readonly_tools` — string array of upstream tool-name globs allowed in read-only runs; default `[]`.
- `trust_readonly_annotations` — boolean; default `false`. If enabled, the plugin's read-only annotations can also make a tool eligible in read-only runs.

Attachments match the plugin's original tool names. Tool policy uses canonical names such as `mcp.catalog.lookup`; on provider APIs those names are encoded as `mcp__catalog__lookup`. Attachment rules control tool availability and the agent's policy still applies. Reserved `feno_chat.*` tools are for the daemon and are excluded from model schemas.

Example additions to the configuration above. Use an actual MCP URL and server-advertised tool name. Add `mcp.catalog.lookup` to the example agent's `autonomous` list if it should be callable without approval.

```toml
[mcp_plugins.catalog]
transport = "http"
url = "https://mcp.example.org/mcp"
bearer_token_env = "CATALOG_MCP_TOKEN"

[[agents.mcp]]
plugin = "catalog"
expose_tools = ["lookup"]
readonly_tools = ["lookup"]
```

### MCP event sources

`[[agents.mcp_events]]` declares static subscriptions to a plugin that implements MCP Events (SEP-3415). It defaults to `[]` and is independent of tool attachments and built-in ingress.

- `plugin` — required string; must name a registered MCP plugin.
- `event` — required, nonblank string; event name advertised by that plugin.
- `arguments` — TOML table compatible with a JSON object; default `{}`. Pass fields from the event's advertised subscription schema.
- `delivery` — string; default `"auto"`. Choose `"push"` for streaming, `"poll"` for polling, or `"webhook"` for inbound Standard Webhooks. Explicit `webhook` requires `daemon.public_webhook_base_url`. With `auto`, an advertised webhook mode is preferred when a public base URL is configured; otherwise push is preferred over poll.
- `max_replay_age_ms` — nonnegative integer; default `300000` ms (5 minutes). Maximum replay age requested from the event source when streaming or polling.
- `max_run_mode` — string; default `"readonly"`. Caps the run mode inferred by triage; `"mutating"` permits that mode but does not grant tool permission.
- `bypass_triage_gate` — boolean; default `false`. Direct runs can skip the agent's gate model and use `max_run_mode` as their run mode. Matching routines still apply their own filters and triage settings.

Example for an event-capable `catalog` server. Replace the event name and arguments with those from the server:

```toml
[[agents.mcp_events]]
plugin = "catalog"
event = "entry.updated"
arguments = { collection = "handbook" }
delivery = "poll"
max_run_mode = "readonly"
```

MCP event payloads are treated as untrusted external data. A public reverse proxy for MCP webhooks should expose only the callback routes under `/v1/mcp-webhooks/`; MCP webhook signatures are separate from the built-in SCM webhook secret.

## ChatOps

ChatOps uses MCP plugins with `chat_platform` set. An announcement uses the **plugin ID** plus the channel ID; an RBAC entry uses the **platform slug** plus an immutable actor ID.

`[chat]` sets daemon-wide delivery behavior:

- `status_edit_interval_ms` — positive integer; default `3000` ms. Minimum interval between coalesced live status edits.
- `diff_preview_max_chars` — positive integer; default `1800` characters. Limit for a diff preview sent to chat.

`[chat.rbac]` assigns inbound roles. All keys are string arrays and default to `[]`:

- `approvers` — can approve or deny actions, start runs in either mode, and steer or cancel runs.
- `steerers` — can start read-only runs, and steer or cancel read-only runs they created or that have no chat creator.
- `viewers` — lowest configured role; cannot trigger, steer, cancel, or decide approvals.

Use exact entries such as `slack:U049XYZ123`. The evaluator also accepts `slack:*` and `*`; avoid granting approval or steering privileges through wildcards. Highest matching role wins, and an unmatched actor has no role.

`[agents.chat]` controls routing per agent:

- `announce_channels` — array of `"<plugin_id>:<channel_id>"` strings; default `[]`. Both parts must be nonblank and the referenced plugin must set `chat_platform`. Used for status and milestones when a run does not already have a bound chat destination.
- `mention_approvers_on_gate` — boolean; default `true`. Mention explicitly configured approver IDs for this platform in approval messages.

Example additions for the same agent, assuming the Slack plugin is installed and the daemon has the environment variables required by that plugin:

```toml
[mcp_plugins.slack_chat]
transport = "stdio"
command = "/usr/local/bin/feno-mcp-slack"
chat_platform = "slack"
env_passthrough = ["SLACK_BOT_TOKEN", "SLACK_APP_TOKEN"]

[chat.rbac]
approvers = ["slack:U049XYZ123"]

[agents.chat]
announce_channels = ["slack_chat:C06ABC123"]
```

## Routines

An inline `[[agents.routines]]` entry binds a routine to the enclosing agent. Each agent defaults to no inline routines. The same schema is used by Markdown playbooks with `+++` frontmatter, except the Markdown file must name `agent_id`, uses unprefixed tables like `[[triggers]]`, and takes the prompt from the Markdown body. See [Routine playbooks](@/docs/routines.md).

- `id` — required string, globally unique among inline routines. Use 1–128 ASCII characters from `[a-zA-Z0-9_.-]`. Use distinct IDs for Markdown playbooks too.
- `name` — required, nonblank display string.
- `agent_id` — string; omitted or blank inherits the enclosing agent ID. If supplied, must match that ID.
- `enabled` — boolean; default `true`.
- `mode` — string; default `"readonly"`; also accepts `"mutating"`.
- `prompt_template` — nonblank string, required for a valid inline routine. May use scalar placeholders such as `{{ event.data.title }}`. External values remain untrusted.
- `max_consecutive_failures` — integer ≥ 1; default `5`. The routine enters `ERROR` at this many consecutive run failures.
- `triggers` — array of tables, at least one required. `filter`, `execution`, and `policy_override` are optional tables described below.

### Triggers and misfires

Each `[[agents.routines.triggers]]` needs a string `kind` and the fields for that kind:

- `cron` — required cron expression string `expr` (e.g. `"0 9 * * MON-FRI"`); `tz` is an IANA timezone string, default `"UTC"`. Scheduling uses the zone's DST rules. Optional `misfire` table.
- `interval` — required positive integer `every_ms` in milliseconds. Schedules after completion (the initial fire is delayed by `every_ms`). `jitter_ms` is a nonnegative integer in milliseconds, default `0`.
- `at` — required positive integer `timestamp_ms`, Unix epoch milliseconds; one-shot. Optional `misfire` table.
- `built_in_event` — required `source` string: `git_poll`, `inotify`, `webhook`, `heartbeat`, or `cli`.
- `mcp_event` — required nonblank `plugin` and `event` strings. The plugin must exist in `[mcp_plugins]` and the trigger matches its incoming event. Configure an event source separately to receive occurrences.

For `cron` and `at`, `misfire` defaults to `{ policy = "fire_once_within", window_ms = 3600000 }`. Use `{ policy = "skip" }` to drop missed occurrences, or supply `policy = "fire_once_within"` with a nonnegative integer `window_ms` to allow one catch-up within that many milliseconds.

### Filters and predicates

`[agents.routines.filter]` defaults to no predicates and no model triage.

- `predicates` — array of predicate tables; default `[]`. Every predicate must match. Each needs a nonblank `path` string (a dotted JSON path like `data.items.0.name`), an `op` string, and, for most operators, a JSON-compatible `value` (defaults to null when omitted).
- `triage` — string; `"skip"` by default, or `"gate"` to ask the agent's gate model whether to run a batch that passed the predicates.
- `gate_prompt` — optional string; default unset. Custom prompt text for `triage = "gate"`.

Predicate operators: `eq` and `ne` compare values (missing paths also satisfy `ne`); `in` compares against an array of candidates, with string globs supported; `contains` tests a string substring or an array member; `matches` requires a string regex with 64 KiB compilation limits; `exists` checks presence (`value = false` checks absence, omission checks presence).

### Execution and policy overrides

In `[agents.routines.execution]`:

- `partition_key` — optional string; default one shared partition. A literal or template such as `"entry:{{ event.data.id }}"` separates batches and concurrency by key.
- `debounce_ms` — nonnegative integer; default `0` ms. Time to coalesce incoming events in one partition.
- `max_batch_wait_ms` — nonnegative integer; default `180000` ms. Maximum batching delay; must be at least `debounce_ms` when debounce is enabled.
- `concurrency` — string; default `"queue"`, which keeps a waiting batch. Use `"forbid"` to drop overlap, `"steer_active"` to forward new input to the active run, `"cancel_previous"` to replace it, or `"parallel"` to allow overlap. `parallel` requires `mode = "readonly"`.
- `max_steps` — optional integer ≥ 1; default unset (use the agent's step budget).
- `worktree_ref` — optional string; default unset. Select the run's Git ref, optionally rendered from an event placeholder.
- `preload_skills` — array of unique skill slugs; default `[]`. Slugs are 2–49 characters, start with a lowercase ASCII letter or digit, and contain only lowercase ASCII letters, digits, and hyphens. Skills must be available to the agent and run.

In `[agents.routines.policy_override]`:

- `allow_only` — optional string array of canonical tool-name globs; omission preserves the agent's tool policy. An empty array excludes all tools. Matching a glob cannot grant permission the agent lacks.
- `notify_channels` — optional string array; omission or `[]` inherits agent notification routing. Each entry is `"<plugin_id>:<channel_id>"` and must reference an existing chat plugin for inline routines.

Example addition for the `catalog` event source above. A read-only run handles each entry in its own partition and ignores draft events:

```toml
[[agents.routines]]
id = "summarize-entry"
name = "Summarize updated handbook entries"
prompt_template = "Summarize changes to handbook entry {{ event.data.id }}."

[[agents.routines.triggers]]
kind = "mcp_event"
plugin = "catalog"
event = "entry.updated"

[agents.routines.filter]
predicates = [{ path = "data.draft", op = "eq", value = false }]

[agents.routines.execution]
partition_key = "entry:{{ event.data.id }}"
debounce_ms = 30000
max_steps = 10

[agents.routines.policy_override]
allow_only = ["fs.read_range", "fs.list_dir", "search.*"]
```

## Security and credentials

- Run `fenod` as a dedicated or regular unprivileged user. Keep the config, state database, and local socket restricted to that account. Use the Unix socket for local administration; if remote access is needed, prefer a scoped PAT and a private network or a TLS-terminating proxy.
- Supply provider keys, SCM tokens, plugin credentials, and webhook secrets to the daemon through the environment it actually runs in. A shell export alone does not configure a systemd user service. Keep secrets out of TOML literals, including `extra_headers`, URLs, and command arguments.
- Host MCP plugins are trusted host processes or services. Grant only the environment variables, tool exposure, and approval permissions they need. Croft restrictions apply to guest tools; host plugins, inference providers, and SCM integrations operate outside the croft with their own access.
- Keep external events and repository content separate from authority to take actions. Use read-only modes, narrow tool policies, and explicit chat approver IDs when connecting external inputs.
