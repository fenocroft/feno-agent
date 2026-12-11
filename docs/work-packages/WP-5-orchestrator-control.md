# Work Package 5 (`WP-5`): Policy Engine, Crash-Only Orchestrator, Ingress & `axum` Control Plane

## Role & Scope
You own the `fenod` daemon state machine, triage ingress, host side-effect tools, and the HTTP + SSE control API.
**Depends On:** `WP-1` (types), integrates `WP-3` and `WP-4` traits.
**Strict File Ownership (ONLY touch these paths):**
- `crates/fenod/src/orchestrator.rs`
- `crates/fenod/src/policy.rs`
- `crates/fenod/src/ingress/**`
- `crates/fenod/src/control.rs`
- `crates/fenod/src/main.rs`

## Requirements
1. Read `SPEC.md` Sections 5.5 and 5.6, and review `reference-sketch/orchestrator.rs`.
2. `ingress/`:
   - Normalize and deduplicate events (`dedupe_key`) from heartbeat timers, `git ls-remote` pollers, `inotify`, and `/v1/events`.
   - Triage Gate calling `gate_model` to classify `wake: bool` and `mode: "mutating" | "readonly"`.
3. `policy.rs`:
   - Glob-based `Autonomous`, `RequireApproval`, and `Deny` house-rule matching.
   - Host-executed tools: `git.remote.push_branch`, `scm.open_pull_request`, `memory.upsert_note`, `memory.search_docs`, plus outbound `notify_webhooks`.
4. `orchestrator.rs`:
   - Crash-only step loop implementing lease renewal, compaction rollover, unanswered `ToolUse` recovery, `escalation_model` ("boggart") fallback on consecutive errors, approval parking, `USER_DENIED_ACTION` synthesis when an approval is denied with a note, and mid-run `run_steering` drain into the `TOOL_RESULT` user turn.
5. `control.rs`:
   - `axum` router bound to `control_unix_socket` (`0600`) and optional `control_tcp_bind` (with Bearer auth middleware reading `$FENOD_CONTROL_TOKEN`).
   - Implement `/v1/health`, `/v1/events`, `/v1/runs`, `/v1/runs/{id}`, `/v1/runs/{id}/events` (SSE replay + live broadcast), `/v1/runs/{id}/steer`, `/v1/runs/{id}/cancel`, `/v1/approvals`, and `/v1/approvals/{id}/decide`.

## Done Criteria
- End-to-end crash-recovery integration test: simulate `fenod` termination mid-tool-call and while `WAITING_APPROVAL`, restart `Orchestrator`, verify seamless resumption with zero orphaned `ToolUse` turns and zero duplicate side-effect execution.
