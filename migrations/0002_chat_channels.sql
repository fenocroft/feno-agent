-- 1. Transactional outbox for guaranteed milestone & approval delivery
CREATE TABLE IF NOT EXISTS notification_outbox (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    agent_id          TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    kind              TEXT NOT NULL CHECK (kind IN (
                          'RUN_STARTED', 'APPROVAL_REQUESTED', 'STEERING_CONSUMED',
                          'RUN_COMPLETED', 'RUN_FAILED', 'RUN_CANCELLED'
                      )),
    payload_json      TEXT NOT NULL,
    delivered_at      INTEGER,                  -- Null until fanned out to all bound/routed channels
    retry_count       INTEGER NOT NULL DEFAULT 0,
    next_attempt_at   INTEGER NOT NULL DEFAULT 0,
    created_at        INTEGER NOT NULL
);

-- 2. Bidirectional mapping between fenod runs/approvals and platform threads/messages
CREATE TABLE IF NOT EXISTS chat_thread_bindings (
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    short_code        TEXT NOT NULL,            -- 4-char uppercase suffix of run ULID (e.g. "8Q2K") for WhatsApp
    plugin_id         TEXT NOT NULL,            -- Key in [mcp_plugins.<id>]
    platform          TEXT NOT NULL,            -- e.g., 'slack', 'discord', 'whatsapp'
    channel_id        TEXT NOT NULL,            -- Channel ID, Room ID, or E.164 chat ID
    thread_id         TEXT NOT NULL,            -- Slack thread_ts, Discord ThreadId, or WhatsApp root wamid
    status_msg_id     TEXT,                     -- Pinned status card message ID for in-place edits
    created_by_actor  TEXT,                     -- e.g., 'slack:U049XYZ' (grants Steerer ownership on own runs)
    updated_at        INTEGER NOT NULL,
    PRIMARY KEY (run_id, plugin_id, channel_id)
);

-- Fast reverse lookup when a user replies inside a thread or quotes a WhatsApp message
CREATE INDEX IF NOT EXISTS idx_chat_bindings_reverse
    ON chat_thread_bindings(plugin_id, channel_id, thread_id);

CREATE INDEX IF NOT EXISTS idx_chat_bindings_shortcode
    ON chat_thread_bindings(short_code, updated_at DESC);

-- Maps rendered approval card message IDs to approval_id for emoji/quoted-reply fallbacks
CREATE TABLE IF NOT EXISTS chat_approval_messages (
    plugin_id         TEXT NOT NULL,
    channel_id        TEXT NOT NULL,
    message_id        TEXT NOT NULL,
    approval_id       TEXT NOT NULL REFERENCES approvals(id) ON DELETE CASCADE,
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    PRIMARY KEY (plugin_id, channel_id, message_id)
);

-- Maps inbound chat steering messages to their originating platform message for reaction flips
CREATE TABLE IF NOT EXISTS chat_steering_messages (
    steering_id       TEXT PRIMARY KEY REFERENCES run_steering(id) ON DELETE CASCADE,
    run_id            TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    plugin_id         TEXT NOT NULL,
    channel_id        TEXT NOT NULL,
    message_id        TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
    ON notification_outbox(next_attempt_at, id) WHERE delivered_at IS NULL;
