-- Connection initialization pragmas (apply on every pool connection)
-- PRAGMA journal_mode = WAL;
-- PRAGMA synchronous = NORMAL;
-- PRAGMA foreign_keys = ON;
-- PRAGMA temp_store = MEMORY;
-- PRAGMA mmap_size = 268435456;
-- PRAGMA busy_timeout = 5000;

-- 1. Agent (Hob) runtime state
CREATE TABLE IF NOT EXISTS agents (
    id                TEXT PRIMARY KEY,
    name              TEXT NOT NULL UNIQUE,
    hearth_kind       TEXT NOT NULL CHECK (hearth_kind IN ('native', 'podman', 'microvm', 'kvm')),
    primary_ref       TEXT,                     -- Container/VM ID of persistent primary hearth
    status            TEXT NOT NULL CHECK (status IN ('IDLE', 'RUNNING', 'PAUSED', 'ERROR')),
    static_prefix_sha TEXT,
    next_heartbeat_at INTEGER,
    created_at        INTEGER NOT NULL
);

-- 2. Inbound normalized events
CREATE TABLE IF NOT EXISTS events (
    id                TEXT PRIMARY KEY,         -- ULID
    agent_id          TEXT NOT NULL REFERENCES agents(id),
    source            TEXT NOT NULL,            -- 'git_poll', 'heartbeat', 'webhook', 'inotify', 'cli'
    dedupe_key        TEXT NOT NULL UNIQUE,
    payload_json      TEXT NOT NULL,
    triage_status     TEXT NOT NULL CHECK (triage_status IN ('PENDING', 'DROPPED', 'ACCEPTED')),
    inferred_mode     TEXT CHECK (inferred_mode IN ('mutating', 'readonly')),
    triage_reason     TEXT,
    created_at        INTEGER NOT NULL
);

-- 3. Execution runs (mutating = sequential on primary hearth; readonly = parallel ephemeral workers)
CREATE TABLE IF NOT EXISTS runs (
    id                TEXT PRIMARY KEY,         -- ULID
    agent_id          TEXT NOT NULL REFERENCES agents(id),
    trigger_event_id  TEXT REFERENCES events(id),
    mode              TEXT NOT NULL CHECK (mode IN ('mutating', 'readonly')),
    state             TEXT NOT NULL CHECK (state IN (
                          'QUEUED', 'RUNNING', 'WAITING_APPROVAL',
                          'SLEEPING', 'COMPLETED', 'FAILED', 'CANCELLED'
                      )),
    goal_summary      TEXT NOT NULL,
    repo_id           TEXT,
    worktree_branch   TEXT,
    worktree_head_sha TEXT,
    step_count        INTEGER NOT NULL DEFAULT 0,
    prompt_tokens     INTEGER NOT NULL DEFAULT 0,
    last_prompt_tokens INTEGER NOT NULL DEFAULT 0,
    cached_tokens     INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    lease_expires_at  INTEGER,
    updated_at        INTEGER NOT NULL
);

-- 4. Durable append-only step log
CREATE TABLE IF NOT EXISTS run_steps (
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    seq               INTEGER NOT NULL,
    kind              TEXT NOT NULL CHECK (kind IN (
                          'SYSTEM_EVENT', 'MODEL_TURN', 'TOOL_RESULT', 'COMPACTION'
                      )),
    idempotency_key   TEXT NOT NULL UNIQUE,
    model_id          TEXT,
    content_json      TEXT NOT NULL,            -- Serialized CanonicalTurn
    compacted_by_seq  INTEGER,                  -- Non-null when superseded by a COMPACTION row
    duration_ms       INTEGER,
    created_at        INTEGER NOT NULL,
    PRIMARY KEY (run_id, seq)
);

-- 5. Mid-run human steering queue (drained between tool turns)
CREATE TABLE IF NOT EXISTS run_steering (
    id                TEXT PRIMARY KEY,         -- ULID
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    author            TEXT NOT NULL,
    message           TEXT NOT NULL,
    consumed_by_seq   INTEGER,                  -- Null until injected into a run_steps turn
    created_at        INTEGER NOT NULL
);

-- 6. Human-in-the-loop house-rule approval gates
CREATE TABLE IF NOT EXISTS approvals (
    id                TEXT PRIMARY KEY,         -- ULID
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    step_seq          INTEGER NOT NULL,
    tool_use_id       TEXT NOT NULL,
    tool_name         TEXT NOT NULL,
    tool_args_json    TEXT NOT NULL,
    risk_summary      TEXT NOT NULL,
    diff_preview      TEXT,
    decision          TEXT NOT NULL DEFAULT 'PENDING'
                      CHECK (decision IN ('PENDING', 'APPROVED', 'DENIED', 'EXPIRED')),
    decision_note     TEXT,
    decided_by        TEXT,
    decided_at        INTEGER,
    expires_at        INTEGER NOT NULL,
    FOREIGN KEY (run_id, step_seq) REFERENCES run_steps(run_id, seq)
);

-- 7. Git mirror & Tree-sitter structural map cache
CREATE TABLE IF NOT EXISTS repo_snapshots (
    repo_id           TEXT PRIMARY KEY,
    remote_url        TEXT NOT NULL,
    mirror_path       TEXT NOT NULL,
    indexed_head_sha  TEXT NOT NULL,
    repomap_text      TEXT NOT NULL,
    updated_at        INTEGER NOT NULL
);

-- 8. Persistent behavioral/project memory notes
CREATE TABLE IF NOT EXISTS agent_notes (
    id                TEXT PRIMARY KEY,         -- ULID
    agent_id          TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    topic             TEXT NOT NULL,
    body              TEXT NOT NULL,
    pinned            INTEGER NOT NULL DEFAULT 0, -- 1 = injected into semi-static goal block
    updated_at        INTEGER NOT NULL,
    UNIQUE(agent_id, topic)
);

-- 9. Zero-dependency BM25 lexical search over Markdown docs & agent notes
CREATE VIRTUAL TABLE IF NOT EXISTS fts_documents USING fts5(
    owner_kind,       -- 'repo_doc' | 'agent_note'
    owner_id,         -- repo_id or agent_id
    path_or_topic,
    body,
    tokenize = 'porter unicode61'
);

-- 10. Per-tool_use_id idempotency receipts for host side-effect tools & multi-tool crash recovery
CREATE TABLE IF NOT EXISTS tool_receipts (
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    tool_use_id       TEXT NOT NULL,
    tool_name         TEXT NOT NULL,
    output_text       TEXT NOT NULL,
    is_error          INTEGER NOT NULL DEFAULT 0,
    created_at        INTEGER NOT NULL,
    PRIMARY KEY (run_id, tool_use_id)
);

CREATE INDEX IF NOT EXISTS idx_events_pending
    ON events(agent_id, triage_status, created_at);
CREATE INDEX IF NOT EXISTS idx_runs_scheduler
    ON runs(agent_id, mode, state, lease_expires_at, updated_at);
CREATE INDEX IF NOT EXISTS idx_steps_active
    ON run_steps(run_id, seq) WHERE compacted_by_seq IS NULL;
CREATE INDEX IF NOT EXISTS idx_steering_pending
    ON run_steering(run_id, created_at) WHERE consumed_by_seq IS NULL;
