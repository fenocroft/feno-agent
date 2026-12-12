+++
title = "Architecture"
description = "How the host daemon, external inference, tool sandbox, and control plane fit together."
weight = 20
[taxonomies]
topics = ["internals"]
+++

FenoCroft separates persistent control and credentials from workspace execution:

| Component | Responsibility |
| --- | --- |
| `fenod` | Routes events, reads repo context, calls models, enforces policy, and records history in SQLite WAL. Host MCP processes and authenticated forge operations stay here. |
| `feno-croft` | Executes file, search, and shell tools inside an OS-native sandbox, rootless container, or KVM MicroVM. |
| `feno` | Sends requests over the private Unix control socket or authenticated HTTP; displays run events over SSE. |
| Model endpoint | Supplies inference over HTTP. Model loading and lifecycle are outside the daemon. |

## From event to run

1. A CLI trigger, timer, file event, git poll, signed forge webhook, or MCP event arrives.
2. A matching [routine](@/docs/routines.md) can filter and batch the event; the normal triage path decides whether a run is warranted.
3. The daemon builds a stable prompt prefix and starts a worker in a primary mutating or detached read-only workspace.
4. Host policy approves, denies, or pauses proposed tool calls. Approved workspace commands go to the guest. Authenticated service calls stay on the host.
5. The daemon commits paired calls and results, updates durable run state, and streams progress to operators.

Each agent runs at most one active mutating run and can have multiple independent read-only workers. Persisted steps, leases, and tool receipts support recovery from daemon restarts. Pairing-safe compaction keeps recent steps usable while summarizing older context.

## Control plane

The CLI uses a private Unix socket by default. For remote access, configure `daemon.control_tcp_bind` and `daemon.control_bearer_token_env`, then use `feno --url <url>` with `FENOD_CONTROL_TOKEN` set on the client. Put a nonlocal connection behind HTTPS or a private encrypted network.
