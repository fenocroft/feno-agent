-- 1. Routine definitions (file-synced playbooks, TOML definitions, and dynamic user/agent routines)
CREATE TABLE IF NOT EXISTS routines (
    id                       TEXT PRIMARY KEY,         -- Slug (e.g., 'pr-review-sync') or ULID
    agent_id                 TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    name                     TEXT NOT NULL,
    origin                   TEXT NOT NULL CHECK (origin IN ('file', 'toml', 'cli', 'chat', 'agent')),
    source_path              TEXT,                     -- Populated when origin = 'file'
    source_hash              TEXT,                     -- BLAKE3/SHA-256 of raw file to skip no-op reloads
    source_enabled           INTEGER NOT NULL DEFAULT 1, -- Last configured value for static routines.
    status                   TEXT NOT NULL CHECK (status IN (
                                 'ACTIVE', 'PAUSED', 'PENDING_APPROVAL', 'COMPLETED', 'ERROR'
                             )),
    mode                     TEXT NOT NULL CHECK (mode IN ('mutating', 'readonly')),
    triggers_json            TEXT NOT NULL,            -- Serialized Vec<TriggerSpec>
    filter_json              TEXT NOT NULL,            -- Serialized FilterSpec
    execution_json           TEXT NOT NULL,            -- Serialized ExecutionPolicy
    policy_override_json     TEXT,                     -- Serialized Option<RoutinePolicyOverride>
    prompt_template          TEXT NOT NULL,
    -- Time Scheduling & Watermark State
    next_fire_at             INTEGER,                  -- Next scheduled epoch ms (NULL for event-only)
    trigger_deadlines_json   TEXT,                     -- Deadline per trigger, NULL entry for consumed/unscheduled triggers
    last_fired_at            INTEGER,
    last_success_at          INTEGER,
    run_count                INTEGER NOT NULL DEFAULT 0,
    cursor_json              TEXT,                     -- Opaque JSON watermark promoted on COMPLETED
    consecutive_failures     INTEGER NOT NULL DEFAULT 0,
    max_consecutive_failures INTEGER NOT NULL DEFAULT 5,
    last_error               TEXT,
    created_by               TEXT NOT NULL,            -- 'file', 'cli', 'slack:U049...', 'agent:core'
    proposal_approval_id     TEXT UNIQUE REFERENCES approvals(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    updated_at               INTEGER NOT NULL
);

-- 2. Partitioned debounce & event-coalescing staging buffer
CREATE TABLE IF NOT EXISTS routine_batches (
    routine_id               TEXT NOT NULL REFERENCES routines(id) ON DELETE CASCADE,
    partition_key            TEXT NOT NULL,            -- Defaults to routine_id if untemplated
    events_json              TEXT NOT NULL,            -- Bounded JSON array (max 50) of matched events
    event_count              INTEGER NOT NULL DEFAULT 1,
    first_event_at           INTEGER NOT NULL,
    fire_after_at            INTEGER NOT NULL,         -- Extended on new event up to first_event_at + max_wait_ms
    PRIMARY KEY (routine_id, partition_key)
);

-- 3. Audit & runtime binding between `runs` and `routines`
CREATE TABLE IF NOT EXISTS routine_runs (
    run_id                   TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
    -- Keep the policy snapshot when a definition is deleted. Clear the live link
    -- so an old run cannot advance the cursor of a new routine with the same ID.
    routine_id               TEXT REFERENCES routines(id) ON DELETE SET NULL,
    partition_key            TEXT NOT NULL,
    trigger_summary          TEXT NOT NULL,            -- e.g., 'cron:0 8 * * 1-5' or 'batch(4 events)'
    narrowed_tools_json      TEXT,                     -- Optional allow_only glob list enforced by PolicyEvaluator
    max_steps                INTEGER,
    notify_channels_json     TEXT,                     -- Optional per-routine ChatOps target override
    proposed_cursor_json     TEXT,                     -- Staged by `routines.set_cursor`; promoted on COMPLETED
    created_at               INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_routines_due
    ON routines(status, next_fire_at) WHERE status = 'ACTIVE' AND next_fire_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_routine_batches_due
    ON routine_batches(fire_after_at);

CREATE INDEX IF NOT EXISTS idx_routine_runs_active_partition
    ON routine_runs(routine_id, partition_key);

CREATE TRIGGER IF NOT EXISTS reject_denied_routine_proposal
AFTER UPDATE OF decision ON approvals
WHEN NEW.decision = 'DENIED'
BEGIN
    DELETE FROM routines WHERE proposal_approval_id = NEW.id AND status = 'PENDING_APPROVAL';
END;
