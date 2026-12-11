# Work Package 6 (`WP-6`): `feno` CLI & Systemd Service

## Role & Scope
You own the thin CLI client `feno` and user-level `systemd` packaging (`fenod.service`).
**Depends On:** `WP-1` (`feno-protocol`), `WP-5` (`control.rs` endpoints).
**Strict File Ownership (ONLY touch these paths):**
- `crates/feno/**`
- `config/systemd/fenod.service`

## Requirements
1. Read `SPEC.md` Section 5.6.
2. Connect over `$XDG_RUNTIME_DIR/feno/control.sock` by default, or `--url http://host:port` with `$FENOD_CONTROL_TOKEN` Bearer auth for remote/Tailscale access.
3. Implement `clap` subcommands:
   - `feno status`
   - `feno trigger <agent_id> --mode <mutating|readonly> "<prompt>"`
   - `feno runs [--agent <id>] [--state <state>]`
   - `feno logs -f <run_id> [--after-seq <n>]` (attaches to `/v1/runs/{id}/events` SSE stream and formats tool calls, truncated outputs, token/KV-cache hit rates, steering notes, and approval prompts)
   - `feno steer <run_id> "<instruction>"`
   - `feno approvals`
   - `feno approve <approval_id> [--note "..."]`
   - `feno deny <approval_id> --note "<reason>"`

## Done Criteria
- End-to-end CLI smoke test exercising `feno trigger` -> `feno logs -f` -> `feno steer` -> `feno approve` -> `COMPLETED` over a Unix domain socket.
