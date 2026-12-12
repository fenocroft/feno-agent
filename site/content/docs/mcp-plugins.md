+++
title = "MCP plugins, ChatOps, and events"
description = "Attach host-side tools, use chat approvals, and subscribe to external events."
weight = 50
[taxonomies]
topics = ["integrations"]
+++

Define `[mcp_plugins.<id>]` for a trusted stdio or HTTP server. Stdio subprocesses start with a cleared environment; pass only named variables. An HTTP plugin can load a bearer token from a host environment variable.

```toml
[mcp_plugins.tracker]
transport = "http"
url = "http://127.0.0.1:9100/mcp"
bearer_token_env = "FENO_TRACKER_TOKEN"
```

Inside the agent definition, attach the plugin:

```toml
[[agents.mcp]]
plugin = "tracker"
expose_tools = ["get_*", "list_*", "create_issue"]
readonly_tools = ["get_*", "list_*"]
```

Set policy using names such as `mcp.tracker.get_issue` and `mcp.tracker.create_issue`. `readonly_tools` limits what can run in a read-only run. These plugins run in `fenod`, outside the croft.

## ChatOps

A compatible adapter declares `chat_platform` and implements FenoCroft's chat tools and inbound notifications. Assign immutable IDs such as `slack:U049…` to `chat.rbac.approvers`, `steerers`, or `viewers`. Add `announce_channels` under `[agents.chat]` to post updates. The daemon persists delivery and approval state and keeps its reserved chat tools out of the model context.

## External events

Attach an SEP-3415 MCP event source under `[[agents.mcp_events]]`. Configure its `plugin`, `event`, arguments, and `max_run_mode`. `delivery = "auto"` prefers an outbound stream or poll and works behind NAT; webhook delivery requires a public HTTPS base URL. Event payloads carry an untrusted marker. Route them through [routine playbooks](@/docs/routines.md) for filtering, batching, and read-only limits.
