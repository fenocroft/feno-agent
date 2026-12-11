# Work Package 2 (`WP-2`): `hob-hearth` Binary & Hearth Container Image

## Role & Scope
You own the unprivileged in-sandbox RPC server `hob-hearth` and `Containerfile.hearth`.
**Depends On:** `WP-1` (`hob-protocol`).
**Strict File Ownership (ONLY touch these paths):**
- `crates/hob-hearth/**`
- `Containerfile.hearth`

## Requirements
1. Read `SPEC.md` Section 5.3 before writing code.
2. CLI flags: `--listen unix:///run/hob/rpc.sock` or `--listen vsock://5050`, plus optional `--proxy-bridge unix:///run/hob/proxy.sock` (exposing a localhost HTTP CONNECT forwarder inside the network-isolated hearth when `allowlist` mode is active).
3. Implement newline-delimited JSON-RPC 2.0 stateless MCP server handling `ping`, `tools/list` (`ttlMs: 3600000`), `tools/call`, and `notifications/cancelled` (track active child process groups by `requestId`; send `SIGTERM`, wait 2s, then `SIGKILL`).
4. Implement `truncate.rs`:
   - Write full stdout/stderr of tool invocations to `/tmp/artifacts/{call_id}.log`.
   - Return verbatim if <= 12 KiB; otherwise return first 4096 bytes + truncation banner pointing to `/tmp/artifacts/{call_id}.log` + last 8192 bytes.
5. Implement tools:
   - `fs.read_range` (line-numbered range reader), `fs.apply_patch` (atomic search/replace or unified diff), `fs.list_dir`.
   - `search.ripgrep` (invokes `rg --json`), `search.file_outline` (`tree-sitter` symbol summary for a file).
   - `shell.exec` (foreground command with `timeout_ms` in its own process group), `shell.spawn_bg`, `shell.poll_handle`.
6. Write `Containerfile.hearth` building a minimal rootless image (`localhost/hob-hearth:latest`) containing `hob-hearth`, `git`, `ripgrep`, and standard build essentials.

## Done Criteria
- `cargo test -p hob-hearth` passes integration tests over a temporary Unix socket verifying >12 KiB output truncation, `fs.read_range` artifact inspection, and active process-group cancellation via `notifications/cancelled`.
