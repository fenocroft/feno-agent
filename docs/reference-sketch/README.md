# Reference Rust Implementation Sketches (`feno` / `fenod`)

These four files capture the core Rust architecture drafted during design (`types.rs`, `providers.rs`, `store.rs`, `orchestrator.rs`).

When integrating into the production crates (`WP-1`, `WP-3`, `WP-5`):
1. Move `types.rs` into `crates/feno-protocol/src/canonical.rs`.
2. Place `providers.rs` under `crates/fenod/src/providers/` (`SemaphoreProvider` enforces `providers.<name>.max_concurrency`).
3. Place `store.rs` and `orchestrator.rs` inside `crates/fenod/src/` (`runs.mode`, `approvals.decision_note`, and `run_steering` draining are already included).
