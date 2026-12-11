# Work Package 1 (`WP-1`): Workspace Scaffold & `hob-protocol`

## Role & Scope
You own the `hob` Cargo workspace root and the shared pure-data crate `crates/hob-protocol`.
**Depends On:** None (Blocker for WP-2 through WP-6).
**Strict File Ownership (ONLY touch these paths):**
- `Cargo.toml`
- `crates/hob-protocol/**`
- `config/hobd.example.toml`

## Requirements
1. Configure a Rust Edition 2024 (`rust-version = "1.94"`) Cargo workspace listing `crates/hob-protocol`, `crates/hob-hearth`, `crates/hobd`, and `crates/hob` (create minimal `main.rs` stubs for the binary crates if needed so `cargo check --workspace` succeeds).
2. Implement `canonical.rs`:
   - `Role`, `ContentBlock` (`Text`, `Reasoning`, `ToolUse`, `ToolResult`), `CanonicalTurn`, `ToolSpec`, `ContextPayload`, `TokenUsage`, `StopReason`, `ModelOutput`.
   - `canonicalize_json(Value) -> Value` recursively sorting JSON object keys via `BTreeMap` so tool schema serialization produces deterministic bytes for KV prefix caching.
3. Implement `config.rs`:
   - Typed `serde` structs matching `config/hobd.example.toml` (`DaemonConfig`, `ProviderConfig`, `ModelProfileConfig`, `AgentConfig`, `HearthConfig`, `NetworkMode` enum: `None`, `Allowlist`, `PublicOnly`, `Unrestricted`, `RepoConfig`, `PolicyConfig`).
   - Validation function checking that all referenced provider/model names exist and `allowlist` mode specifies non-empty domains.
4. Implement `mcp.rs`:
   - Stateless MCP (`protocolVersion = "2026-07-28"`) JSON-RPC 2.0 request/response/notification wire structs (`ping`, `tools/list`, `tools/call`, `notifications/cancelled`).
5. Implement `api.rs`:
   - Control plane REST request/response structs and SSE event enum (`StepCommitted`, `ApprovalRequested`, `SteeringQueued`, `StateChanged`).

## Done Criteria
- `cargo test -p hob-protocol` passes 100%, including tests verifying deterministic key sorting in `canonicalize_json` and round-trip parsing of `config/hobd.example.toml`.
