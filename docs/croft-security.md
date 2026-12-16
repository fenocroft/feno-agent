+++
title = "Croft security"
description = "Choose sandbox isolation, network egress, and tool approval boundaries."
weight = 30
[taxonomies]
topics = ["security"]
+++

## Choose an isolation tier

* **Native:** Uses `bubblewrap` namespaces on Linux, without an OCI image. The macOS Seatbelt backend is part of ongoing macOS readiness.
* **Podman:** Runs a rootless OCI container with `crun`. The packaged static guest is mounted read-only and started inside the container.
* **MicroVM:** Runs through rootless Podman with `krun` and `/dev/kvm`. It uses a separate kernel; RPC uses libkrun transport or vsock rather than attempting to share Unix sockets across kernels.

The daemon keeps inference keys, repository credentials, MCP tokens, webhook secrets, and `state.db` outside the workspace sandbox. A read-only run uses a detached worktree with read-only workspace and cache mounts and has fewer tools available. A mutating run can change its primary worktree; configured policy controls pushes, pull requests, and other host effects.

## Set egress explicitly

| Mode | Use |
| --- | --- |
| `none` | Disable network access. |
| `allowlist` | Reach named destinations through the host `CONNECT` proxy. This mode checks DNS answers and does not allow IP literals or non-global addresses. |
| `public_only` | Reach public destinations without access to private host network ranges. Linux configurations can require `pasta` (from `passt`). |
| `unrestricted` | Permit network access without a destination filter. |

Set `network_mode` under `[agents.croft]`, and `allowed_domains` for allowlist mode. Treat `[agents.policy]` as an independent control: configure `autonomous`, `require_approval`, and `deny` tool globs for the agent's job. A routine can narrow that policy; it cannot grant extra privileges. Host-side [MCP plugins](@/docs/mcp-plugins.md) run with host privileges, so only attach plugins you trust and tools the agent needs.

## ACP providers inside crofts

Local `stdio` [ACP providers](@/docs/acp-providers.md) default to `sandbox = "croft"`. When configured with `upstream_url` and `api_key_env`, the host reverse proxy (`127.0.0.1:8119/upstream`) injects the real API key on the host so secrets never enter the sandbox. Managed ACP adapters installed under `<data_dir>/acp/<id>/<version>` and resolved binary toolchain prefixes are mounted read-only without exposing `<data_dir>`, `state.db`, or `secrets.env`.

If you opt into mounting a subscription CLI's credential directory (such as `~/.claude`, `~/.codex`, or `~/.gemini`) via `config_mounts`, you must explicitly set `allow_credentials_in_croft = true`. This deliberately bypasses the *Zero Secrets in the Croft* invariant for that provider and is flagged in the UI and `feno doctor`.
