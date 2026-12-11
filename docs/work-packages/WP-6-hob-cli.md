# Work Package 6 (`WP-6`): `hob` CLI & Systemd Service

## Role & Scope
You own the thin CLI client `hob` and user-level `systemd` packaging (`hobd.service`).
**Depends On:** `WP-1` (`hob-protocol`), `WP-5` (`control.rs` endpoints).
**Strict File Ownership (ONLY touch these paths):**
- `crates/hob/**`
- `config/systemd/hobd.service`

## Requirements
1. Read `SPEC.md` Section 5.6.
2. Connect over `$XDG_RUNTIME_DIR/hob/control.sock` by default, or `--url http://host:port` with `$HOBD_CONTROL_TOKEN` Bearer auth for remote/Tailscale access.
3. Implement `clap` subcommands:
   - `hob status`
   - `hob trigger <agent_id> --mode <mutating|readonly> "<prompt>"`
   - `hob runs [--agent <id>] [--state <state>]`
   - `hob logs -f <run_id> [--after-seq <n>]` (attaches to `/v1/runs/{id}/events` SSE stream and formats tool calls, truncated outputs, token/KV-cache hit rates, steering notes, and approval prompts)
   - `hob steer <run_id> "<instruction>"`
   - `hob approvals`
   - `hob approve <approval_id> [--note "..."]`
   - `hob deny <approval_id> --note "<reason>"`

## Done Criteria
- End-to-end CLI smoke test exercising `hob trigger` -> `hob logs -f` -> `hob steer` -> `hob approve` -> `COMPLETED` over a Unix domain socket.
