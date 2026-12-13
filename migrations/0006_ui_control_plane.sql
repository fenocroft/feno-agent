CREATE TABLE IF NOT EXISTS api_tokens (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    token_prefix    TEXT NOT NULL UNIQUE,
    argon2_hash     TEXT NOT NULL,
    role            TEXT NOT NULL CHECK (role IN ('viewer', 'operator', 'approver', 'admin')),
    created_at      INTEGER NOT NULL,
    expires_at      INTEGER,
    last_used_at    INTEGER,
    revoked_at      INTEGER
);

CREATE TABLE IF NOT EXISTS web_sessions (
    session_id_hash TEXT PRIMARY KEY,
    token_id        TEXT NOT NULL REFERENCES api_tokens(id) ON DELETE CASCADE,
    csrf_token      TEXT NOT NULL,
    role            TEXT NOT NULL CHECK (role IN ('viewer', 'operator', 'approver', 'admin')),
    user_agent      TEXT,
    created_at      INTEGER NOT NULL,
    expires_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS ui_events (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type      TEXT NOT NULL,
    agent_id        TEXT,
    run_id          TEXT,
    payload_json    TEXT NOT NULL,
    created_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS daemon_identity (
    singleton       INTEGER PRIMARY KEY CHECK (singleton = 1),
    instance_id     TEXT NOT NULL
);
INSERT OR IGNORE INTO daemon_identity VALUES (1, lower(hex(randomblob(16))));

CREATE INDEX IF NOT EXISTS idx_ui_events_created ON ui_events(created_at);
CREATE INDEX IF NOT EXISTS idx_api_tokens_prefix ON api_tokens(token_prefix) WHERE revoked_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_web_sessions_token ON web_sessions(token_id);
CREATE INDEX IF NOT EXISTS idx_web_sessions_expiry ON web_sessions(expires_at);

PRAGMA user_version = 6;
