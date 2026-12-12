ALTER TABLE events ADD COLUMN trusted_origin INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN provenance_trust TEXT NOT NULL DEFAULT 'untrusted'
    CHECK (provenance_trust IN ('trusted', 'untrusted'));
ALTER TABLE runs ADD COLUMN core_memory_snapshot TEXT;
ALTER TABLE runs ADD COLUMN skill_snapshot_json TEXT;

CREATE TABLE memory_entries (
    id TEXT PRIMARY KEY,
    scope_kind TEXT NOT NULL CHECK (scope_kind IN ('global', 'agent', 'repo')),
    scope_id TEXT NOT NULL,
    category TEXT NOT NULL CHECK (category IN ('preference','architecture','gotcha','runbook','decision')),
    topic TEXT NOT NULL,
    body TEXT NOT NULL,
    pinned INTEGER NOT NULL DEFAULT 0 CHECK (pinned = 0 OR trust_level = 'trusted'),
    trust_level TEXT NOT NULL CHECK (trust_level IN ('trusted','quarantined','rejected')),
    source_run_id TEXT REFERENCES runs(id) ON DELETE SET NULL,
    supersedes_id TEXT REFERENCES memory_entries(id),
    superseded_by_id TEXT REFERENCES memory_entries(id),
    archived INTEGER NOT NULL DEFAULT 0,
    hit_count INTEGER NOT NULL DEFAULT 0,
    last_verified_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX idx_memory_active_topic ON memory_entries(scope_kind, scope_id, topic)
    WHERE superseded_by_id IS NULL AND archived = 0 AND trust_level = 'trusted';
CREATE INDEX idx_memory_pinned_core ON memory_entries(scope_kind, scope_id, category, topic)
    WHERE pinned = 1 AND superseded_by_id IS NULL AND archived = 0 AND trust_level = 'trusted';
CREATE INDEX idx_memory_quarantined ON memory_entries(created_at DESC)
    WHERE trust_level = 'quarantined';

CREATE TRIGGER memory_fts_insert AFTER INSERT ON memory_entries
WHEN NEW.superseded_by_id IS NULL AND NEW.archived = 0 AND NEW.trust_level = 'trusted'
BEGIN
    INSERT INTO fts_documents(owner_kind, owner_id, path_or_topic, body)
    VALUES ('memory', NEW.id, NEW.topic, NEW.body);
END;
CREATE TRIGGER memory_fts_update AFTER UPDATE OF archived, superseded_by_id, trust_level ON memory_entries
BEGIN
    DELETE FROM fts_documents WHERE owner_kind = 'memory' AND owner_id = OLD.id;
    INSERT INTO fts_documents(owner_kind, owner_id, path_or_topic, body)
    SELECT 'memory', NEW.id, NEW.topic, NEW.body
    WHERE NEW.superseded_by_id IS NULL AND NEW.archived = 0 AND NEW.trust_level = 'trusted';
END;
CREATE TRIGGER memory_fts_delete AFTER DELETE ON memory_entries
BEGIN
    DELETE FROM fts_documents WHERE owner_kind = 'memory' AND owner_id = OLD.id;
END;

-- Legacy rows have no reliable provenance. Preserve them for human review.
INSERT INTO memory_entries (id, scope_kind, scope_id, category, topic, body, pinned,
    trust_level, last_verified_at, created_at)
SELECT id, 'agent', agent_id, 'decision', topic, body, 0, 'quarantined', updated_at, updated_at
FROM agent_notes;
DELETE FROM agent_notes;
DELETE FROM fts_documents WHERE owner_kind = 'agent_note';

CREATE TRIGGER episode_compaction AFTER INSERT ON run_steps WHEN NEW.kind = 'COMPACTION'
BEGIN
    INSERT INTO fts_documents(owner_kind, owner_id, path_or_topic, body)
    VALUES ('episode', NEW.run_id, 'compaction:' || NEW.seq,
            COALESCE(json_extract(NEW.content_json, '$.blocks[0].text'), NEW.content_json));
END;
CREATE TRIGGER episode_completion AFTER UPDATE OF state ON runs
WHEN NEW.state = 'COMPLETED' AND OLD.state <> 'COMPLETED'
BEGIN
    DELETE FROM fts_documents WHERE owner_kind = 'episode' AND owner_id = NEW.id
        AND path_or_topic = 'completed';
    INSERT INTO fts_documents(owner_kind, owner_id, path_or_topic, body)
    VALUES ('episode', NEW.id, 'completed', NEW.goal_summary || char(10) ||
        COALESCE((SELECT group_concat(json_extract(block.value, '$.text'), char(10))
                  FROM json_each((SELECT content_json FROM run_steps
                    WHERE run_id = NEW.id AND kind = 'MODEL_TURN' ORDER BY seq DESC LIMIT 1),
                    '$.blocks') AS block), ''));
END;
CREATE TRIGGER episode_delete AFTER DELETE ON runs
BEGIN
    DELETE FROM fts_documents WHERE owner_kind = 'episode' AND owner_id = OLD.id;
END;
INSERT INTO fts_documents(owner_kind, owner_id, path_or_topic, body)
SELECT 'episode', run_id, 'compaction:' || seq,
    COALESCE(json_extract(content_json, '$.blocks[0].text'), content_json)
FROM run_steps WHERE kind = 'COMPACTION';
INSERT INTO fts_documents(owner_kind, owner_id, path_or_topic, body)
SELECT 'episode', r.id, 'completed', r.goal_summary || char(10) ||
    COALESCE((SELECT group_concat(json_extract(block.value, '$.text'), char(10))
              FROM json_each((SELECT content_json FROM run_steps
                WHERE run_id = r.id AND kind = 'MODEL_TURN' ORDER BY seq DESC LIMIT 1),
                '$.blocks') AS block), '')
FROM runs AS r WHERE r.state = 'COMPLETED';

CREATE TABLE staged_skill_proposals (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    approval_id TEXT NOT NULL UNIQUE REFERENCES approvals(id) ON DELETE CASCADE,
    skill_slug TEXT NOT NULL,
    staging_dir TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING','APPROVED','DENIED')),
    created_at INTEGER NOT NULL
);

PRAGMA user_version = 5;
