+++
title = "Agent Client Protocol (ACP) providers"
description = "Connect ACP coding agents (Claude Code, Codex, Gemini CLI, OpenCode, or custom CLIs) inside isolated crofts or over remote HTTP/WebSocket."
weight = 42
[taxonomies]
topics = ["inference", "security"]
+++

FenoCroft supports the **Agent Client Protocol (ACP)** as a first-class provider protocol (`protocol = "acp"`). You can connect local `stdio` ACP agents (such as Claude Code, Codex, Gemini CLI, OpenCode, or custom CLIs like `agy acp`) as well as remote Streamable HTTP+SSE or WebSocket ACP servers.

ACP worker runs stream tool activity and assistant output into FenoCroft's SQLite run ledger, gate permissions through `[agents.policy]` and the durable approval inbox (web UI, desktop app, `feno tui`, CLI, and ChatOps), and expose FenoCroft's policy-gated Host MCP Bridge (`memory.*`, `skills.*`, `scm.*`, and attached MCP plugins).

## Install an adapter from the Official ACP Registry

Many coding agents use an ACP adapter published in the official registry (`https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json`). FenoCroft can browse and install official `binary` (SHA-256 verified), `npx`, and `uvx` adapters into `<data_dir>/acp/<id>/<version>/`:

```sh
# Search the official ACP Registry
feno acp catalog codex

# Install an adapter (automatically prefers binary -> npx -> uvx)
feno acp install claude-acp
feno acp install codex-acp
```

You can also browse and one-click install adapters directly from **Settings → Providers & models** or the **Setup wizard** under **Official ACP Registry (optional)**.

## Choose a sandbox and credential model

Local `stdio` ACP providers default to `sandbox = "croft"`, running the ACP subprocess inside the agent's `feno-croft` sandbox.

| Mode | Security posture | When to use |
| --- | --- | --- |
| **Croft + Host API-key proxy** (default) | `croft · zero-secrets` | API-key providers. The host proxy injects the real secret from `secrets.env` on the host; the guest receives only a placeholder token and `http://127.0.0.1:8119/upstream`. Works even with `network_mode = "none"`. |
| **Croft + Opt-in config mount** | `croft · credentials mounted (policy bypass)` | Subscription/OAuth CLIs (`~/.claude`, `~/.codex`, `~/.gemini`, `~/.local/share/opencode`). Requires `allow_credentials_in_croft = true` and explicitly bypasses FenoCroft's *Zero Secrets in the Croft* invariant. |
| **Host process / Remote ACP** | `host · advisory policy` | Remote `http`/`websocket` ACP servers, or local `stdio` CLIs run on the host while routing ACP `fs/*` and `terminal/*` callbacks into `feno-croft`. |

### Croft sandbox with Host API-key proxy (Zero Secrets)

```toml
[providers.claude_acp]
protocol = "acp"
api_key_env = "ANTHROPIC_API_KEY"

[providers.claude_acp.acp]
transport = "stdio"
sandbox = "croft"
command = "/home/you/.local/share/feno/acp/claude-acp/0.118.1/claude-agent-acp"
upstream_url = "https://api.anthropic.com"
upstream_auth_header = "x-api-key"
upstream_env_url_var = "ANTHROPIC_BASE_URL"
upstream_env_key_var = "ANTHROPIC_API_KEY"

[models.claude_worker]
provider = "claude_acp"
model = "default"
max_context_tokens = 200000
max_output_tokens = 8192
```

### Croft sandbox with opt-in subscription config mount

To reuse an existing subscription login inside a native croft, opt in explicitly with `allow_credentials_in_croft = true`:

```toml
[providers.codex_acp]
protocol = "acp"

[providers.codex_acp.acp]
transport = "stdio"
sandbox = "croft"
command = "/home/you/.local/share/feno/acp/codex-acp/2.16.1/node_modules/.bin/codex-acp"
allow_credentials_in_croft = true
config_mounts = [
  { host_path = "~/.codex", readonly = false }
]
```

> Mounting a config directory into a croft makes its OAuth/subscription tokens readable to processes running inside that sandbox. FenoCroft flags these providers in the UI and in `feno doctor`. Make sure `[agents.croft]` allows egress to the provider's API domains when not using the host proxy.

### Custom ACP CLIs (not in the registry)

Any executable that speaks ACP over `stdio` works directly—no registry entry is required. In the Setup wizard, select **Custom ACP (stdio)**, or configure it in `fenod.toml`:

```toml
[providers.agy]
protocol = "acp"

[providers.agy.acp]
transport = "stdio"
sandbox = "croft" # or "host"
command = "agy"
args = ["acp"]
```

### Remote HTTP+SSE or WebSocket ACP servers

```toml
[providers.remote_acp]
protocol = "acp"
base_url = "wss://acp.example.internal/acp" # or https://.../acp with transport = "http"
api_key_env = "FENO_REMOTE_ACP_TOKEN"

[providers.remote_acp.acp]
transport = "websocket" # or "http"
```

## Safe toolchain auto-mounting

When running `stdio` ACP providers inside a Linux `bubblewrap` croft (`croft.kind = "native"`), `fenod` resolves the command on `$PATH`, follows symlinks, inspects `#!` shebang interpreters (such as NVM Node.js), and mounts only the resolved toolchain prefix or managed `<data_dir>/acp/<id>/<version>` directory read-only. Broad or sensitive paths (`$HOME`, `~/.local`, `~/.ssh`, `~/.gnupg`, `~/.aws`, `state.db`, and `secrets.env`) are always blocked. Use `ro_mounts = [...]` if a custom CLI requires an additional read-only asset directory.

See the [Configuration reference](@/docs/configuration.md#acp-provider-settings) for every `[providers.<id>.acp]` field and [Croft security](@/docs/croft-security.md) for sandbox boundaries.
