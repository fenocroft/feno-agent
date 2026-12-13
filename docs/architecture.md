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

The CLI and local desktop profile use the private `control.sock` Unix socket. The daemon checks the connecting user's UID. A desktop SSH profile can forward the same socket without a TCP listener on the server.

### Browser access

1. Start `fenod` as the daemon user. Use `feno token create laptop --role approver --expires-in 24h` on that machine to mint a named access token over the Unix socket. Copy it at creation; `feno token ls` only shows metadata.
2. Set `control_tcp_bind = "127.0.0.1:9470"` under `[daemon]` in `fenod.toml` and restart the service. Open `http://127.0.0.1:9470/` on the same machine. TCP requires authentication even on loopback. For remote browsers, terminate HTTPS at a reverse proxy, preserve `Host`, set `X-Forwarded-Proto: https`, and disable buffering for `/v1/events/stream`.
3. Sign in with the token. The browser exchanges it for an HttpOnly session cookie. Mutations require both the same origin and a session-specific `X-Feno-CSRF` header. For a remote CLI, set `FENOD_CONTROL_TOKEN` on the client and run `feno --url https://your-host ...`.

Choose `viewer` to inspect, `operator` to run and steer, `approver` to decide gates, or `admin` to author content, change plugins, write secrets and manage tokens. Each role includes the previous role. Revoke a lost token using `feno token revoke` from a trusted admin connection.

### Build with the shared UI

Build `packages/ui` in [feno-ui](https://github.com/fenocroft/feno-ui) first. From the `feno-agent` checkout, with both repositories in the same directory:

```sh
cargo run -p xtask -- export-ui-types --out ../feno-ui/packages/ui/src/api/feno-api-types.ts
(cd ../feno-ui && pnpm install --frozen-lockfile && pnpm --filter @fenocroft/ui build)
FENO_UI_DIST_DIR="$PWD/../feno-ui/packages/ui/dist" cargo build --release -p fenod
```

Without a UI directory, Cargo builds serve a minimal status page. Tagged Linux releases use the matching `feno-ui` release and check its exported types before embedding the bundle.
