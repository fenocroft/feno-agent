# Work Package 3 (`WP-3`): SQLite Store, Model Providers & Zero-Vector Context Engine

## Role & Scope
You own persistence, BYOM HTTP inference adapters, and the Git/Tree-sitter/FTS5 context stack inside `fenod`.
**Depends On:** `WP-1` (`feno-protocol`), `reference-sketch/*`.
**Strict File Ownership (ONLY touch these paths):**
- `migrations/0001_v1_schema.sql`
- `crates/fenod/src/store.rs`
- `crates/fenod/src/providers/**`
- `crates/fenod/src/context/**`

## Requirements
1. Read `SPEC.md` Sections 4, 5.1, and 5.4, and review `reference-sketch/store.rs` and `reference-sketch/providers.rs`.
2. `store.rs`:
   - Use `sqlx = "0.9.1"` (`runtime-tokio`, `tls-rustls`, `sqlite`) with `&'static str` SQL queries only.
   - Configure 1-connection `writer` pool + 4-connection `read_only` `reader` pool with WAL pragmas.
   - Support `mode` (`mutating` vs `readonly`) in `claim_next_run` (ensuring at most 1 active `mutating` run per agent while allowing up to `max_ephemeral_workers` `readonly` runs).
   - Implement `append_step_with_steering`, `park_for_approval`, `record_approval_decision`, `queue_steering`, `compact_older_steps`, and FTS5 upsert/search helpers.
3. `providers/`:
   - `ModelProvider` trait + `SemaphoreProvider` wrapping `Arc<tokio::sync::Semaphore>` (`max_concurrency`).
   - `OpenAiCompatibleProvider` (OpenAI + vLLM/Ollama/llama.cpp) with sorted tool schemas and `prompt_cache_key`.
   - `AnthropicProvider` with 3 explicit `cache_control: {"type": "ephemeral"}` breakpoints (final tool, static system + repomap block, semi-static pinned notes + goal block).
4. `context/`:
   - `ContextProvider` trait.
   - `git_mirror.rs`: bare `git clone --mirror` / `git fetch --prune` + detached `git worktree` creation/cleanup for ephemeral `readonly` runs.
   - `repomap.rs`: in-process `tree-sitter` parser (Rust, Go, TypeScript, Python) ranking symbols by cross-file reference frequency and emitting deterministic, sorted signatures capped at `repomap_token_budget`.
   - `fts.rs`: indexes `docs_globs` from mirror `HEAD` and `agent_notes` into `fts_documents`.

## Done Criteria
- `wiremock` unit tests verifying Anthropic `cache_control` JSON breakpoints, OpenAI `tool_calls` serialization, and `SemaphoreProvider` concurrency gating.
- SQLite test proving zero `SQLITE_BUSY` errors under concurrent reads + writes, and Tree-sitter test proving byte-identical `repomap_text` across repeated runs.
