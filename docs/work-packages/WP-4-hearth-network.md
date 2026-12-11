# Work Package 4 (`WP-4`): Hybrid Podman Hearth Manager & DNS-Safe Allowlist Proxy

## Role & Scope
You own host-side container/VM transport, hearth lifecycle orchestration, and the 4-tier network enforcement boundary inside `hobd`.
**Depends On:** `WP-1` (`hob-protocol`).
**Strict File Ownership (ONLY touch these paths):**
- `crates/hobd/src/hearth/**`

## Requirements
1. Read `SPEC.md` Section 5.2 carefully.
2. `HearthTransport`:
   - Frame NDJSON stateless MCP requests over `tokio::net::UnixStream` (containers) and `AF_VSOCK` (VMs), with timeout and `notifications/cancelled` propagation.
3. `podman.rs` (`PodmanHearthManager`):
   - **Primary Hearth (`mutating`):** Per-agent async mutex, persistent container `hob-{agent_id}-primary`, persistent `/workspace` and `/cache` volumes, mounted socket directory `$XDG_RUNTIME_DIR/hob/agents/{id}/primary/` -> `/run/hob`.
   - **Ephemeral Workers (`readonly`):** Per-agent semaphore (`max_ephemeral_workers`), spawns `podman run --rm --read-only --tmpfs /tmp:rw,noexec,size=1G` mounting detached git worktree `:ro` at `/workspace` and `/cache:ro`, tearing down container and worktree on drop/completion. Filter out all mutating tools for `readonly` runs.
4. `proxy.rs` & 4 Network Modes:
   - Implement host-enforced setup for `none`, `allowlist`, `public_only`, and `unrestricted`.
   - Implement HTTP `CONNECT` proxy over `proxy.sock` / vsock port `5051` for `allowlist` mode:
     - Reject raw IP targets and ports other than `80` / `443`.
     - Match hostname against `allowed_domains` (exact or `.domain` suffix).
     - **DNS-Rebinding Protection:** Resolve via `tokio::net::lookup_host` on the host, verify EVERY returned `SocketAddr` is globally routable (reject loopback, RFC1918, CGNAT `100.64.0.0/10`, link-local `169.254.0.0/16` & `fe80::/10`, multicast, IPv6 ULA `fc00::/7`), and dial the validated `SocketAddr` directly.

## Done Criteria
- Unit and socket tests proving `proxy.rs` rejects `127.0.0.1`, `192.168.1.1`, `10.0.0.1`, `100.64.0.1`, `[::1]`, `[fd00::1]`, unallowed domains, and mocked DNS-rebinding responses where an allowed domain resolves to a private IP.
