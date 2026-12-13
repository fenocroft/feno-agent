use crate::{DocSearchHit, RepoSnapshotInfo};
use anyhow::{Context, Result, bail};
use feno_protocol::{
    ApprovalDecisionResponse, ApprovalDecisionValue, ApprovalItem, CanonicalTurn,
    ChatOriginMetadata, ContentBlock, CroftKind, EventOccurrence, ExecutionPolicy, FilterSpec,
    ListRoutinesQuery, ListRoutinesResponse, ListRunsQuery, ListRunsResponse, McpEventDeliveryMode,
    Role, RoutineDetailResponse, RoutineMutationResponse, RoutineOrigin, RoutinePolicyOverride,
    RoutineRunHistoryItem, RoutineSpec, RoutineStatus, RoutineSummaryDto, RunMode, RunStepDto,
    RunSummary, TokenUsage, TriggerSpec, UntrustedMcpEventEnvelope, compute_initial_next_fire_ms,
    run_short_code,
    ui_api::{RunDiffResponse, RunProvenanceTrust, UiListRunsResponse, UiRunSummary, UiSseEvent},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow, SqliteSynchronous},
};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    str::FromStr,
    sync::atomic::{AtomicBool, Ordering},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use thiserror::Error;
use tokio::sync::broadcast;
use tracing::warn;
use ulid::{Generator as UlidGenerator, Ulid};

const V1_SCHEMA_SQL: &str = include_str!("../../../migrations/0001_v1_schema.sql");
const V2_CHAT_SCHEMA_SQL: &str = include_str!("../../../migrations/0002_chat_channels.sql");
const V3_MCP_EVENTS_SCHEMA_SQL: &str = include_str!("../../../migrations/0003_mcp_events.sql");
const V4_ROUTINES_SCHEMA_SQL: &str = include_str!("../../../migrations/0004_routines.sql");
const V5_SKILLS_MEMORY_SCHEMA_SQL: &str =
    include_str!("../../../migrations/0005_skills_and_memory.sql");
const V6_UI_CONTROL_PLANE_SCHEMA_SQL: &str =
    include_str!("../../../migrations/0006_ui_control_plane.sql");

const UI_EVENT_MAX_AGE_MS: i64 = 24 * 60 * 60 * 1_000;

// Capture events in the transaction that produces the change, including paths that bypass
// the orchestrator (lease recovery, ChatOps approvals, routine dispatch and MCP watches).
const UI_EVENT_TRIGGERS: &str = "
CREATE TRIGGER IF NOT EXISTS ui_events_prune AFTER INSERT ON ui_events BEGIN
    DELETE FROM ui_events WHERE created_at < CAST(unixepoch('subsec') * 1000 AS INTEGER) - 86400000;
    DELETE FROM ui_events WHERE seq <= NEW.seq - 10000;
END;
CREATE TRIGGER IF NOT EXISTS ui_run_created AFTER INSERT ON runs BEGIN
    INSERT INTO ui_events (event_type, agent_id, run_id, payload_json, created_at)
    VALUES ('run.created', NEW.agent_id, NEW.id, json_object(
        'run_id', NEW.id, 'agent_id', NEW.agent_id, 'state', NEW.state,
        'updated_at', NEW.updated_at), CAST(unixepoch('subsec') * 1000 AS INTEGER));
END;
CREATE TRIGGER IF NOT EXISTS ui_run_changed AFTER UPDATE OF state, worktree_branch, worktree_head_sha ON runs
WHEN OLD.state <> NEW.state OR OLD.worktree_branch IS NOT NEW.worktree_branch
    OR OLD.worktree_head_sha IS NOT NEW.worktree_head_sha BEGIN
    INSERT INTO ui_events (event_type, agent_id, run_id, payload_json, created_at)
    VALUES (CASE WHEN OLD.state <> NEW.state AND NEW.state IN ('COMPLETED', 'FAILED', 'CANCELLED')
        THEN 'run.finished' ELSE 'run.updated' END, NEW.agent_id, NEW.id, json_object(
        'run_id', NEW.id, 'agent_id', NEW.agent_id, 'state', NEW.state,
        'updated_at', NEW.updated_at), CAST(unixepoch('subsec') * 1000 AS INTEGER));
END;
CREATE TRIGGER IF NOT EXISTS ui_run_steered AFTER INSERT ON run_steering BEGIN
    INSERT INTO ui_events (event_type, agent_id, run_id, payload_json, created_at)
    SELECT 'run.updated', agent_id, id, json_object('run_id', id, 'agent_id', agent_id,
        'state', state, 'updated_at', NEW.created_at),
        CAST(unixepoch('subsec') * 1000 AS INTEGER) FROM runs WHERE id = NEW.run_id;
END;
CREATE TRIGGER IF NOT EXISTS ui_step_completed AFTER INSERT ON run_steps BEGIN
    INSERT INTO ui_events (event_type, agent_id, run_id, payload_json, created_at)
    SELECT 'run.step_completed', agent_id, id, json_object(
        'run_id', id, 'agent_id', agent_id,
        'step', json_patch(json_object('run_id', id, 'seq', NEW.seq, 'kind', NEW.kind,
            'turn', json(NEW.content_json), 'created_at', NEW.created_at),
            json_object('model_id', NEW.model_id, 'duration_ms', NEW.duration_ms)),
        'prompt_tokens', prompt_tokens, 'cached_tokens', cached_tokens,
        'completion_tokens', completion_tokens), CAST(unixepoch('subsec') * 1000 AS INTEGER)
    FROM runs WHERE id = NEW.run_id;
END;
CREATE VIEW IF NOT EXISTS ui_approval_payloads AS
SELECT a.id, a.run_id, r.agent_id, json_object('run_id', a.run_id, 'agent_id', r.agent_id,
    'approval', json_patch(
        json_object('id', a.id, 'run_id', a.run_id, 'agent_id', r.agent_id,
            'step_seq', a.step_seq, 'tool_use_id', a.tool_use_id, 'tool_name', a.tool_name,
            'tool_args', json(a.tool_args_json), 'risk_summary', a.risk_summary,
            'decision', a.decision, 'expires_at', a.expires_at),
        json_object('decision_note', a.decision_note, 'decided_by', a.decided_by,
            'decided_at', a.decided_at, 'diff_preview', a.diff_preview))) AS payload_json
FROM approvals a JOIN runs r ON r.id = a.run_id;
CREATE TRIGGER IF NOT EXISTS ui_approval_created AFTER INSERT ON approvals BEGIN
    INSERT INTO ui_events (event_type, agent_id, run_id, payload_json, created_at)
    SELECT 'approval.created', agent_id, run_id, payload_json,
        CAST(unixepoch('subsec') * 1000 AS INTEGER) FROM ui_approval_payloads WHERE id = NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS ui_approval_decided AFTER UPDATE OF decision ON approvals
WHEN OLD.decision <> NEW.decision BEGIN
    INSERT INTO ui_events (event_type, agent_id, run_id, payload_json, created_at)
    SELECT 'approval.decided', agent_id, run_id, payload_json,
        CAST(unixepoch('subsec') * 1000 AS INTEGER) FROM ui_approval_payloads WHERE id = NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS ui_routine_created AFTER INSERT ON routines BEGIN
    INSERT INTO ui_events (event_type, agent_id, payload_json, created_at)
    VALUES ('routine.updated', NEW.agent_id, json_object('routine_id', NEW.id,
        'agent_id', NEW.agent_id), CAST(unixepoch('subsec') * 1000 AS INTEGER));
END;
CREATE TRIGGER IF NOT EXISTS ui_routine_updated AFTER UPDATE ON routines BEGIN
    INSERT INTO ui_events (event_type, agent_id, payload_json, created_at)
    VALUES ('routine.updated', NEW.agent_id, json_object('routine_id', NEW.id,
        'agent_id', NEW.agent_id), CAST(unixepoch('subsec') * 1000 AS INTEGER));
END;
CREATE TRIGGER IF NOT EXISTS ui_routine_deleted AFTER DELETE ON routines BEGIN
    INSERT INTO ui_events (event_type, agent_id, payload_json, created_at)
    VALUES ('routine.updated', OLD.agent_id, json_object('routine_id', OLD.id,
        'agent_id', OLD.agent_id), CAST(unixepoch('subsec') * 1000 AS INTEGER));
END;
CREATE TRIGGER IF NOT EXISTS ui_batch_created AFTER INSERT ON routine_batches BEGIN
    INSERT INTO ui_events (event_type, agent_id, payload_json, created_at)
    SELECT 'routine.batch_staged', agent_id, json_object('routine_id', NEW.routine_id,
        'agent_id', agent_id, 'batch_id', NEW.partition_key),
        CAST(unixepoch('subsec') * 1000 AS INTEGER) FROM routines WHERE id = NEW.routine_id;
END;
CREATE TRIGGER IF NOT EXISTS ui_batch_updated AFTER UPDATE OF events_json ON routine_batches
WHEN OLD.events_json <> NEW.events_json BEGIN
    INSERT INTO ui_events (event_type, agent_id, payload_json, created_at)
    SELECT 'routine.batch_staged', agent_id, json_object('routine_id', NEW.routine_id,
        'agent_id', agent_id, 'batch_id', NEW.partition_key),
        CAST(unixepoch('subsec') * 1000 AS INTEGER) FROM routines WHERE id = NEW.routine_id;
END;
CREATE TRIGGER IF NOT EXISTS ui_memory_quarantined AFTER INSERT ON memory_entries
WHEN NEW.trust_level = 'quarantined' BEGIN
    INSERT INTO ui_events (event_type, agent_id, run_id, payload_json, created_at)
    VALUES ('memory.quarantined',
        COALESCE((SELECT agent_id FROM runs WHERE id = NEW.source_run_id),
            CASE WHEN NEW.scope_kind = 'agent' THEN NEW.scope_id END),
        NEW.source_run_id, json_object('memory_id', NEW.id,
            'agent_id', COALESCE((SELECT agent_id FROM runs WHERE id = NEW.source_run_id),
                CASE WHEN NEW.scope_kind = 'agent' THEN NEW.scope_id END)),
        CAST(unixepoch('subsec') * 1000 AS INTEGER));
END;
CREATE TABLE IF NOT EXISTS interactive_runs (
    run_id TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
    requested_ref TEXT,
    preload_skills TEXT NOT NULL,
    parent_thread_run_id TEXT REFERENCES runs(id) ON DELETE SET NULL
);
CREATE TABLE IF NOT EXISTS run_diff_snapshots (
    run_id TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
    base_sha TEXT,
    diff_json TEXT
);";

pub(crate) fn next_monotonic_ulid() -> String {
    static GEN: OnceLock<Mutex<UlidGenerator>> = OnceLock::new();
    let mutex = GEN.get_or_init(|| Mutex::new(UlidGenerator::new()));
    let mut guard = mutex.lock().unwrap_or_else(|e| e.into_inner());
    guard
        .generate()
        .unwrap_or_else(|_| Ulid::new())
        .to_string()
}

#[derive(Clone)]
pub struct StateStore {
    pub(crate) writer: SqlitePool,
    pub(crate) reader: SqlitePool,
    paths: feno_protocol::paths::PlatformPaths,
    _temp_cleanup: Option<Arc<TempDbCleanup>>,
    ui_event_signal: broadcast::Sender<()>,
}

pub(crate) struct UiEventRow {
    pub(crate) seq: i64,
    pub(crate) event_type: String,
    pub(crate) payload_json: String,
}

pub(crate) struct UiEventPage {
    pub(crate) high_water: i64,
    pub(crate) needs_resync: bool,
    pub(crate) events: Vec<UiEventRow>,
}

pub(crate) struct InteractiveRunOptions<'a> {
    pub(crate) branch_or_ref: Option<&'a str>,
    pub(crate) preload_skills: &'a [String],
    pub(crate) parent_thread_run_id: Option<&'a str>,
}

pub(crate) struct ControlRunDetail {
    pub(crate) run: UiRunSummary,
    pub(crate) goal: String,
    pub(crate) parent_thread_run_id: Option<String>,
}

struct TempDbCleanup {
    dir: PathBuf,
}

impl Drop for TempDbCleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveRun {
    pub id: String,
    pub agent_id: String,
    pub mode: RunMode,
    pub goal_summary: String,
    pub repo_id: Option<String>,
    pub worktree_branch: Option<String>,
    pub worktree_head_sha: Option<String>,
    pub step_count: i64,
    pub last_prompt_tokens: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ActiveStep {
    pub seq: i64,
    pub kind: String,
    pub turn: CanonicalTurn,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentRecord {
    pub id: String,
    pub name: String,
    pub croft_kind: String,
    pub primary_ref: Option<String>,
    pub status: String,
    pub static_prefix_sha: Option<String>,
    pub next_heartbeat_at: Option<i64>,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredEvent {
    pub id: String,
    pub agent_id: String,
    pub source: String,
    pub dedupe_key: String,
    pub payload_json: String,
    pub triage_status: String,
    pub inferred_mode: Option<RunMode>,
    pub triage_reason: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxRecord {
    pub id: i64,
    pub run_id: String,
    pub agent_id: String,
    pub kind: String,
    pub payload_json: String,
    pub delivered_at: Option<i64>,
    pub retry_count: i64,
    pub next_attempt_at: i64,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatThreadBinding {
    pub run_id: String,
    pub short_code: String,
    pub plugin_id: String,
    pub platform: String,
    pub channel_id: String,
    pub thread_id: String,
    pub status_msg_id: Option<String>,
    pub created_by_actor: Option<String>,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpSubscriptionRow {
    pub id: String,
    pub agent_id: String,
    pub plugin_id: String,
    pub event_name: String,
    pub args_json: String,
    pub config_hash: Option<String>,
    pub delivery_mode: McpEventDeliveryMode,
    pub max_run_mode: RunMode,
    pub bypass_triage: bool,
    pub remote_sub_id: Option<String>,
    pub webhook_secret: Option<String>,
    pub cursor: Option<String>,
    pub max_age_ms: i64,
    pub wake_run_id: Option<String>,
    pub wake_tool_use_id: Option<String>,
    pub one_shot: bool,
    pub status: String,
    pub last_error: Option<String>,
    pub next_action_at: Option<i64>,
    pub expires_at: Option<i64>,
    pub updated_at: i64,
}

#[derive(Debug, Clone)]
pub struct UpsertStaticMcpSubSpec<'a> {
    pub agent_id: &'a str,
    pub plugin_id: &'a str,
    pub event_name: &'a str,
    pub args_json: &'a str,
    pub config_hash: &'a str,
    pub delivery_mode: McpEventDeliveryMode,
    pub max_run_mode: RunMode,
    pub bypass_triage: bool,
    pub max_age_ms: i64,
}

#[derive(Debug, Clone)]
pub struct NewDynamicWatchSubSpec<'a> {
    pub agent_id: &'a str,
    pub plugin_id: &'a str,
    pub event_name: &'a str,
    pub args_json: &'a str,
    pub delivery_mode: McpEventDeliveryMode,
    pub max_run_mode: RunMode,
    pub max_age_ms: i64,
    pub wake_run_id: &'a str,
    pub wake_tool_use_id: &'a str,
    pub expires_at: i64,
}

#[derive(Debug, Clone)]
pub enum IngestMcpOccurrenceOutcome {
    StaticEvent {
        event_id: String,
        deduplicated: bool,
        bypassed_run_id: Option<String>,
    },
    WokeWatchRun {
        run_id: String,
        step: Option<RunStepDto>,
        subscription_expired: bool,
        unsub_info: Option<(String, String, String)>,
    },
    SubscriptionInactive,
}

#[derive(Debug, Clone)]
pub struct ExpiredWatchOutcome {
    pub subscription: McpSubscriptionRow,
    pub run_id: String,
    pub step: Option<RunStepDto>,
    pub woke_run: bool,
}

pub const MAX_ROUTINE_BATCH_EVENTS: usize = 50;

#[derive(Debug, Error)]
pub enum RoutineStoreError {
    #[error("routine '{0}' not found")]
    NotFound(String),
    #[error("unknown agent '{0}'")]
    UnknownAgent(String),
    #[error("routine '{id}' already exists")]
    AlreadyExists { id: String },
    #[error("routine '{0}' is pending human approval")]
    PendingApproval(String),
    #[error(
        "static routine '{id}' (origin = '{origin}'{hint}) is immutable at runtime; edit or delete the source file instead"
    )]
    StaticRoutineImmutable {
        id: String,
        origin: String,
        source_path: Option<String>,
        hint: String,
    },
    #[error("{0}")]
    Validation(String),
    #[error("{0:#}")]
    Internal(#[from] anyhow::Error),
}

#[derive(Debug, Clone, PartialEq)]
pub struct RoutineRecord {
    pub id: String,
    pub agent_id: String,
    pub name: String,
    pub origin: RoutineOrigin,
    pub source_path: Option<String>,
    pub source_hash: Option<String>,
    pub status: RoutineStatus,
    pub mode: RunMode,
    pub triggers: Vec<TriggerSpec>,
    pub filter: FilterSpec,
    pub execution: ExecutionPolicy,
    pub policy_override: Option<RoutinePolicyOverride>,
    pub prompt_template: String,
    pub next_fire_at: Option<i64>,
    pub trigger_deadlines: Vec<Option<i64>>,
    pub last_fired_at: Option<i64>,
    pub last_success_at: Option<i64>,
    pub run_count: i64,
    pub cursor: Option<Value>,
    pub consecutive_failures: u32,
    pub max_consecutive_failures: u32,
    pub last_error: Option<String>,
    pub created_by: String,
    pub updated_at: i64,
}

impl RoutineRecord {
    pub fn to_spec(&self) -> RoutineSpec {
        RoutineSpec {
            id: self.id.clone(),
            name: self.name.clone(),
            agent_id: self.agent_id.clone(),
            enabled: self.status == RoutineStatus::Active,
            mode: self.mode,
            triggers: self.triggers.clone(),
            filter: self.filter.clone(),
            execution: self.execution.clone(),
            policy_override: self.policy_override.clone(),
            prompt_template: self.prompt_template.clone(),
            max_consecutive_failures: self.max_consecutive_failures,
        }
    }

    pub fn to_summary_dto(&self, pending_batch_count: usize) -> RoutineSummaryDto {
        RoutineSummaryDto {
            id: self.id.clone(),
            agent_id: self.agent_id.clone(),
            name: self.name.clone(),
            origin: self.origin.as_str().to_string(),
            source_path: self.source_path.clone(),
            status: self.status.as_str().to_string(),
            mode: self.mode.as_str().to_string(),
            next_fire_at: self.next_fire_at,
            last_fired_at: self.last_fired_at,
            last_success_at: self.last_success_at,
            run_count: self.run_count,
            consecutive_failures: self.consecutive_failures,
            max_consecutive_failures: self.max_consecutive_failures,
            last_error: self.last_error.clone(),
            pending_batch_count,
            created_by: self.created_by.clone(),
            updated_at: self.updated_at,
        }
    }
}

#[derive(Debug, Clone)]
pub struct StaticRoutineSyncItem {
    pub spec: RoutineSpec,
    pub source_path: Option<String>,
    pub source_hash: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StagedRoutineEvent {
    pub event_id: String,
    pub source_label: String,
    pub timestamp: String,
    pub payload: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_run_mode: Option<RunMode>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RoutineBatchRecord {
    pub routine_id: String,
    pub partition_key: String,
    pub events: Vec<StagedRoutineEvent>,
    pub event_count: i64,
    pub first_event_at: i64,
    pub fire_after_at: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RoutineRunRecord {
    pub run_id: String,
    pub routine_id: Option<String>,
    pub partition_key: String,
    pub trigger_summary: String,
    pub narrowed_tools: Option<Vec<String>>,
    pub max_steps: Option<usize>,
    pub notify_channels: Option<Vec<String>>,
    pub proposed_cursor: Option<Value>,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivePartitionRun {
    pub run_id: String,
    pub state: String,
    pub mode: RunMode,
}

#[derive(Debug, Clone)]
pub struct CreateRoutineRunSpec<'a> {
    pub routine_id: &'a str,
    pub agent_id: &'a str,
    pub trigger_event_id: Option<&'a str>,
    pub mode: RunMode,
    pub goal_summary: &'a str,
    pub repo_id: Option<&'a str>,
    pub worktree_ref: Option<&'a str>,
    pub initial_user_prompt: &'a str,
    pub partition_key: &'a str,
    pub trigger_summary: &'a str,
    pub narrowed_tools: Option<&'a [String]>,
    pub max_steps: Option<usize>,
    pub notify_channels: Option<&'a [String]>,
    pub fired_at_ms: i64,
    pub consume_batch: bool,
    pub trusted_origin: bool,
}

/// Parses and validates a `routines.propose` JSON argument object, pinning `agent_id` to
/// `run_agent_id` so an agent can never propose a routine onto a different agent.
pub fn parse_and_validate_proposed_routine(
    run_agent_id: &str,
    tool_args: &Value,
) -> Result<RoutineSpec> {
    let mut spec: RoutineSpec = serde_json::from_value(tool_args.clone())
        .context("invalid arguments for routines.propose")?;
    if spec.agent_id.trim().is_empty() {
        spec.agent_id = run_agent_id.to_string();
    } else if spec.agent_id.trim() != run_agent_id {
        bail!(
            "routines.propose cannot target agent '{}' from run belonging to agent '{run_agent_id}'",
            spec.agent_id
        );
    }
    spec.enabled = true;
    spec.validate()?;
    Ok(spec)
}

/// Computes a tool-pairing-safe compaction split index `split_idx` over `steps` (`steps[..split_idx]`
/// will be summarized and compacted; `steps[split_idx..]` will remain uncompacted in recent context).
///
/// Guarantees that an Assistant `ToolUse` turn is NEVER separated from its matching User `ToolResult` turn.
pub fn compute_safe_compaction_split(steps: &[ActiveStep], keep_tail: usize) -> Option<usize> {
    let keep = keep_tail.max(1);
    if steps.len() <= keep {
        return None;
    }

    let mut split_idx = steps.len() - keep;
    while split_idx > 0
        && (steps[split_idx].turn.has_tool_result() || steps[split_idx - 1].turn.has_tool_use())
    {
        split_idx -= 1;
    }

    if split_idx == 0 {
        return None;
    }
    // Avoid re-compacting solely an existing COMPACTION row with zero additional steps.
    if split_idx == 1 && steps[0].kind == "COMPACTION" {
        return None;
    }

    Some(split_idx)
}

pub(crate) fn sanitize_fts5_query(raw: &str) -> Option<String> {
    let terms: Vec<String> = raw
        .split_whitespace()
        .map(|tok| {
            tok.trim_matches(|c: char| !c.is_alphanumeric() && c != '_' && c != '-')
                .replace('"', "\"\"")
        })
        .filter(|tok| !tok.is_empty())
        .map(|tok| format!("\"{tok}\""))
        .collect();

    if terms.is_empty() {
        None
    } else {
        Some(terms.join(" OR "))
    }
}

async fn migrate_agents_croft_kind_if_needed(writer: &SqlitePool) -> Result<()> {
    let agents_sql: Option<String> = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'agents'",
    )
    .fetch_optional(writer)
    .await?;

    let Some(ddl) = agents_sql else {
        return Ok(());
    };
    if ddl.contains("'native'") {
        return Ok(());
    }

    use sqlx::Acquire;
    let mut conn = writer.acquire().await?;
    sqlx::query("PRAGMA foreign_keys = OFF")
        .execute(&mut *conn)
        .await?;

    let migrate_res: Result<()> = async {
        let mut tx = conn.begin().await?;
        sqlx::query("DROP TABLE IF EXISTS agents_new")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "CREATE TABLE agents_new (
                id                TEXT PRIMARY KEY,
                name              TEXT NOT NULL UNIQUE,
                croft_kind       TEXT NOT NULL CHECK (croft_kind IN ('native', 'podman', 'microvm', 'kvm')),
                primary_ref       TEXT,
                status            TEXT NOT NULL CHECK (status IN ('IDLE', 'RUNNING', 'PAUSED', 'ERROR')),
                static_prefix_sha TEXT,
                next_heartbeat_at INTEGER,
                created_at        INTEGER NOT NULL
            )",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO agents_new
                (id, name, croft_kind, primary_ref, status, static_prefix_sha, next_heartbeat_at, created_at)
             SELECT id, name, croft_kind, primary_ref, status, static_prefix_sha, next_heartbeat_at, created_at
             FROM agents",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query("DROP TABLE agents")
            .execute(&mut *tx)
            .await?;
        sqlx::query("ALTER TABLE agents_new RENAME TO agents")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }
    .await;

    let fk_res = sqlx::query("PRAGMA foreign_keys = ON")
        .execute(&mut *conn)
        .await;

    migrate_res.context("failed migrating agents.croft_kind CHECK constraint for 'native'")?;
    fk_res.context("failed re-enabling PRAGMA foreign_keys = ON after agents migration")?;
    Ok(())
}

impl StateStore {
    pub async fn open(db_path: &Path) -> Result<Self> {
        if let Some(parent) = db_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).with_context(|| {
                format!("failed to create parent directory for {}", db_path.display())
            })?;
        }

        let base_opts = SqliteConnectOptions::new()
            .filename(db_path)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_millis(5_000))
            .pragma("temp_store", "MEMORY")
            .pragma("mmap_size", "268435456");

        let (ui_event_signal, _) = broadcast::channel(64);
        let ui_event_dirty = Arc::new(AtomicBool::new(false));
        let hook_dirty = Arc::clone(&ui_event_dirty);
        let signal = ui_event_signal.clone();
        let writer = SqlitePoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .after_connect(move |conn, _| {
                let dirty = Arc::clone(&hook_dirty);
                Box::pin(async move {
                    conn.lock_handle().await?.set_update_hook(move |update| {
                        if update.table == "ui_events"
                            && matches!(update.operation, sqlx::sqlite::SqliteOperation::Insert)
                        {
                            dirty.store(true, Ordering::Relaxed);
                        }
                    });
                    Ok(())
                })
            })
            // Return the writer to the pool after notifying. Readers will only see committed
            // events; a rolled back insertion can produce a harmless empty wakeup.
            .after_release(move |_, _| {
                if ui_event_dirty.swap(false, Ordering::Relaxed) {
                    let _ = signal.send(());
                }
                Box::pin(async { Ok(true) })
            })
            .connect_with(base_opts.clone().create_if_missing(true))
            .await
            .with_context(|| format!("failed to open SQLite writer pool at {}", db_path.display()))?;

        sqlx::raw_sql(V1_SCHEMA_SQL)
            .execute(&writer)
            .await
            .context("failed to apply v1 SQLite WAL schema")?;

        migrate_agents_croft_kind_if_needed(&writer).await?;

        sqlx::raw_sql(V2_CHAT_SCHEMA_SQL)
            .execute(&writer)
            .await
            .context("failed to apply v2 chat channels SQLite schema")?;

        sqlx::raw_sql(V3_MCP_EVENTS_SCHEMA_SQL)
            .execute(&writer)
            .await
            .context("failed to apply v3 MCP event subscriptions SQLite schema")?;

        sqlx::raw_sql(V4_ROUTINES_SCHEMA_SQL)
            .execute(&writer)
            .await
            .context("failed to apply v4 routines SQLite schema")?;

        let mut tx = writer.begin().await?;
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&mut *tx)
            .await?;
        if version < 5 {
            sqlx::raw_sql(V5_SKILLS_MEMORY_SCHEMA_SQL)
                .execute(&mut *tx)
                .await
                .context("failed to apply v5 skills and memory SQLite schema")?;
        }
        if version < 6 {
            sqlx::raw_sql(V6_UI_CONTROL_PLANE_SCHEMA_SQL)
                .execute(&mut *tx)
                .await
                .context("failed to apply v6 UI control plane SQLite schema")?;
        }
        tx.commit().await?;

        // Automatically upgrade pre-existing state.db files created before `diff_preview` existed.
        let _ = sqlx::query("ALTER TABLE approvals ADD COLUMN diff_preview TEXT")
            .execute(&writer)
            .await;

        sqlx::raw_sql(UI_EVENT_TRIGGERS)
            .execute(&writer)
            .await
            .context("failed to install UI state transition triggers")?;

        let reader = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(base_opts.read_only(true))
            .await
            .with_context(|| format!("failed to open SQLite reader pool at {}", db_path.display()))?;

        let store = Self {
            writer,
            reader,
            paths: feno_protocol::paths::PlatformPaths::discover(),
            _temp_cleanup: None,
            ui_event_signal,
        };
        store.prune_ui_events().await?;
        Ok(store)
    }

    pub fn with_platform_paths(mut self, paths: feno_protocol::paths::PlatformPaths) -> Self {
        self.paths = paths;
        self
    }

    pub fn platform_paths(&self) -> &feno_protocol::paths::PlatformPaths {
        &self.paths
    }

    /// Opens an isolated temporary file-backed SQLite WAL store (suitable for tests so both the
    /// single-writer pool and 4-connection `read_only` reader pool share real WAL files).
    pub async fn open_in_memory_or_temp() -> Result<Self> {
        let base_tmp = PathBuf::from("/tmp/opencode");
        let root = if base_tmp.is_dir() {
            base_tmp
        } else {
            std::env::temp_dir()
        };
        let dir = root.join(format!("fenod-store-{}", next_monotonic_ulid()));
        std::fs::create_dir_all(&dir)
            .with_context(|| format!("failed to create temp store dir {}", dir.display()))?;
        let db_path = dir.join("state.db");

        let mut store = Self::open(&db_path).await?;
        store._temp_cleanup = Some(Arc::new(TempDbCleanup { dir }));
        Ok(store)
    }

    pub fn compute_safe_compaction_split(steps: &[ActiveStep], keep_tail: usize) -> Option<usize> {
        compute_safe_compaction_split(steps, keep_tail)
    }

    pub async fn wal_health_check(&self) -> Result<bool> {
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&self.writer)
            .await
            .context("writer WAL health check failed")?;
        let ping: i64 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&self.reader)
            .await
            .context("reader pool health check failed")?;
        Ok(ping == 1 && mode.eq_ignore_ascii_case("wal"))
    }

    pub fn now_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock before UNIX_EPOCH")
            .as_millis() as i64
    }

    pub(crate) fn subscribe_ui_events(&self) -> broadcast::Receiver<()> {
        self.ui_event_signal.subscribe()
    }

    pub(crate) async fn append_ui_event(
        &self,
        agent_id: Option<&str>,
        run_id: Option<&str>,
        event: UiSseEvent,
    ) -> Result<()> {
        let mut event = serde_json::to_value(event)?;
        let payload = event["data"].take();
        let event_type = event["type"].as_str().context("missing UI event type")?;
        sqlx::query(
            "INSERT INTO ui_events (event_type, agent_id, run_id, payload_json, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(event_type)
        .bind(agent_id)
        .bind(run_id)
        .bind(payload.to_string())
        .bind(Self::now_ms())
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub(crate) async fn prune_ui_events(&self) -> Result<()> {
        sqlx::query("DELETE FROM ui_events WHERE created_at < ?1")
            .bind(Self::now_ms() - UI_EVENT_MAX_AGE_MS)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub(crate) async fn ui_events_page(
        &self,
        after: Option<u64>,
        reconnecting: bool,
    ) -> Result<UiEventPage> {
        let cutoff = Self::now_ms() - UI_EVENT_MAX_AGE_MS;
        let mut tx = self.reader.begin().await?;
        let high_water: i64 = sqlx::query_scalar(
            "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'ui_events'), 0)",
        )
        .fetch_one(&mut *tx)
        .await?;
        let mut needs_resync = false;
        let mut events = Vec::new();
        if let Some(after) = after {
            let oldest: Option<i64> = sqlx::query_scalar(
                "SELECT seq FROM ui_events WHERE created_at >= ?1 ORDER BY seq LIMIT 1",
            )
            .bind(cutoff)
            .fetch_optional(&mut *tx)
            .await?;
            let oldest_allowed = match oldest {
                Some(seq) if !reconnecting => seq - 1,
                Some(seq) => seq,
                None => high_water,
            };
            needs_resync = after > high_water as u64
                || (after < high_water as u64 && after < oldest_allowed as u64);
            if !needs_resync {
                let rows = sqlx::query(
                    "SELECT seq, event_type, payload_json FROM ui_events
                     WHERE seq > ?1 AND created_at >= ?2 ORDER BY seq LIMIT 128",
                )
                .bind(after as i64)
                .bind(cutoff)
                .fetch_all(&mut *tx)
                .await?;
                events.extend(rows.into_iter().map(|row| UiEventRow {
                    seq: row.get("seq"),
                    event_type: row.get("event_type"),
                    payload_json: row.get("payload_json"),
                }));
            }
        }
        tx.commit().await?;
        Ok(UiEventPage {
            high_water,
            needs_resync,
            events,
        })
    }

    // ========================================================================
    // 1. Agent State
    // ========================================================================

    pub async fn upsert_agent(
        &self,
        id: &str,
        name: &str,
        croft_kind: CroftKind,
        static_prefix_sha: Option<&str>,
        next_heartbeat_at: Option<i64>,
    ) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query(
            "INSERT INTO agents
                (id, name, croft_kind, status, static_prefix_sha, next_heartbeat_at, created_at)
             VALUES (?1, ?2, ?3, 'IDLE', ?4, ?5, ?6)
             ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                croft_kind = excluded.croft_kind,
                static_prefix_sha = COALESCE(excluded.static_prefix_sha, agents.static_prefix_sha),
                next_heartbeat_at = COALESCE(excluded.next_heartbeat_at, agents.next_heartbeat_at)",
        )
        .bind(id)
        .bind(name)
        .bind(croft_kind.as_str())
        .bind(static_prefix_sha)
        .bind(next_heartbeat_at)
        .bind(now)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn set_agent_status(&self, agent_id: &str, status: &str) -> Result<()> {
        sqlx::query("UPDATE agents SET status = ?1 WHERE id = ?2")
            .bind(status)
            .bind(agent_id)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn set_agent_primary_ref(
        &self,
        agent_id: &str,
        primary_ref: Option<&str>,
    ) -> Result<()> {
        sqlx::query("UPDATE agents SET primary_ref = ?1 WHERE id = ?2")
            .bind(primary_ref)
            .bind(agent_id)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn set_agent_next_heartbeat(
        &self,
        agent_id: &str,
        next_heartbeat_at: i64,
    ) -> Result<()> {
        sqlx::query("UPDATE agents SET next_heartbeat_at = ?1 WHERE id = ?2")
            .bind(next_heartbeat_at)
            .bind(agent_id)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn set_agent_static_prefix_sha(
        &self,
        agent_id: &str,
        static_prefix_sha: &str,
    ) -> Result<()> {
        sqlx::query("UPDATE agents SET static_prefix_sha = ?1 WHERE id = ?2")
            .bind(static_prefix_sha)
            .bind(agent_id)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn get_agent(&self, agent_id: &str) -> Result<Option<AgentRecord>> {
        let row = sqlx::query(
            "SELECT id, name, croft_kind, primary_ref, status, static_prefix_sha,
                    next_heartbeat_at, created_at
             FROM agents
             WHERE id = ?1",
        )
        .bind(agent_id)
        .fetch_optional(&self.reader)
        .await?;

        Ok(row.map(|r| AgentRecord {
            id: r.get("id"),
            name: r.get("name"),
            croft_kind: r.get("croft_kind"),
            primary_ref: r.get("primary_ref"),
            status: r.get("status"),
            static_prefix_sha: r.get("static_prefix_sha"),
            next_heartbeat_at: r.get("next_heartbeat_at"),
            created_at: r.get("created_at"),
        }))
    }

    // ========================================================================
    // 2. Events & Run Creation
    // ========================================================================

    /// Inserts an inbound event or returns the existing `event_id` if `dedupe_key` already exists.
    /// Returns `(event_id, deduplicated)`.
    pub async fn insert_event(
        &self,
        agent_id: &str,
        source: &str,
        dedupe_key: &str,
        payload_json: &str,
    ) -> Result<(String, bool)> {
        self.insert_event_with_origin(agent_id, source, dedupe_key, payload_json, false)
            .await
    }

    pub(crate) async fn insert_event_with_origin(
        &self,
        agent_id: &str,
        source: &str,
        dedupe_key: &str,
        payload_json: &str,
        trusted_origin: bool,
    ) -> Result<(String, bool)> {
        let now = Self::now_ms();
        let candidate_id = next_monotonic_ulid();
        let mut tx = self.writer.begin().await?;

        let res = sqlx::query(
            "INSERT OR IGNORE INTO events
                (id, agent_id, source, dedupe_key, payload_json, triage_status, created_at, trusted_origin)
             VALUES (?1, ?2, ?3, ?4, ?5, 'PENDING', ?6, ?7)",
        )
        .bind(&candidate_id)
        .bind(agent_id)
        .bind(source)
        .bind(dedupe_key)
        .bind(payload_json)
        .bind(now)
        .bind(trusted_origin)
        .execute(&mut *tx)
        .await?;

        if res.rows_affected() == 1 {
            tx.commit().await?;
            return Ok((candidate_id, false));
        }

        let existing_id: String =
            sqlx::query_scalar("SELECT id FROM events WHERE dedupe_key = ?1")
                .bind(dedupe_key)
                .fetch_one(&mut *tx)
                .await?;
        tx.commit().await?;
        Ok((existing_id, true))
    }

    pub async fn get_event(&self, event_id: &str) -> Result<Option<StoredEvent>> {
        let row = sqlx::query(
            "SELECT id, agent_id, source, dedupe_key, payload_json, triage_status,
                    inferred_mode, triage_reason, created_at
             FROM events
             WHERE id = ?1",
        )
        .bind(event_id)
        .fetch_optional(&self.reader)
        .await?;

        row.map(|r| Self::decode_stored_event(&r)).transpose()
    }

    pub async fn list_pending_events(
        &self,
        agent_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<StoredEvent>> {
        let rows = sqlx::query(
            "SELECT id, agent_id, source, dedupe_key, payload_json, triage_status,
                    inferred_mode, triage_reason, created_at
             FROM events
             WHERE triage_status = 'PENDING'
               AND (?1 IS NULL OR agent_id = ?1)
             ORDER BY created_at ASC, id ASC
             LIMIT ?2",
        )
        .bind(agent_id)
        .bind(limit.max(1))
        .fetch_all(&self.reader)
        .await?;

        rows.iter().map(Self::decode_stored_event).collect()
    }

    fn decode_stored_event(r: &SqliteRow) -> Result<StoredEvent> {
        let mode_raw: Option<String> = r.get("inferred_mode");
        let inferred_mode = mode_raw.as_deref().map(RunMode::from_str).transpose()?;
        Ok(StoredEvent {
            id: r.get("id"),
            agent_id: r.get("agent_id"),
            source: r.get("source"),
            dedupe_key: r.get("dedupe_key"),
            payload_json: r.get("payload_json"),
            triage_status: r.get("triage_status"),
            inferred_mode,
            triage_reason: r.get("triage_reason"),
            created_at: r.get("created_at"),
        })
    }

    pub async fn mark_event_triaged(
        &self,
        event_id: &str,
        status: &str,
        mode: Option<RunMode>,
        reason: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE events
             SET triage_status = ?1, inferred_mode = ?2, triage_reason = ?3
             WHERE id = ?4",
        )
        .bind(status)
        .bind(mode.map(|m| m.as_str()))
        .bind(reason)
        .bind(event_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    /// Atomically creates a `QUEUED` run and seeds `run_steps` `seq = 1` (`SYSTEM_EVENT`)
    /// with `CanonicalTurn::user_text(initial_user_prompt)`.
    pub async fn create_run_with_initial_turn(
        &self,
        agent_id: &str,
        trigger_event_id: Option<&str>,
        mode: RunMode,
        goal_summary: &str,
        repo_id: Option<&str>,
        initial_user_prompt: &str,
    ) -> Result<String> {
        self.create_run_with_initial_turn_and_chat_origin(
            agent_id,
            trigger_event_id,
            mode,
            goal_summary,
            repo_id,
            initial_user_prompt,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_run_with_initial_turn_and_chat_origin(
        &self,
        agent_id: &str,
        trigger_event_id: Option<&str>,
        mode: RunMode,
        goal_summary: &str,
        repo_id: Option<&str>,
        initial_user_prompt: &str,
        chat_origin: Option<&ChatOriginMetadata>,
    ) -> Result<String> {
        self.create_run(
            agent_id,
            trigger_event_id,
            mode,
            goal_summary,
            repo_id,
            initial_user_prompt,
            chat_origin,
            None,
        )
        .await
    }

    pub(crate) async fn create_interactive_run(
        &self,
        agent_id: &str,
        mode: RunMode,
        goal: &str,
        repo_id: Option<&str>,
        options: InteractiveRunOptions<'_>,
    ) -> Result<String> {
        self.create_run(
            agent_id,
            None,
            mode,
            goal,
            repo_id,
            goal,
            None,
            Some(options),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_run(
        &self,
        agent_id: &str,
        trigger_event_id: Option<&str>,
        mode: RunMode,
        goal_summary: &str,
        repo_id: Option<&str>,
        initial_user_prompt: &str,
        chat_origin: Option<&ChatOriginMetadata>,
        interactive: Option<InteractiveRunOptions<'_>>,
    ) -> Result<String> {
        let now = Self::now_ms();
        let run_id = next_monotonic_ulid();
        let short_code = run_short_code(&run_id);
        let init_turn = CanonicalTurn::user_text(initial_user_prompt);
        let content_json = serde_json::to_string(&init_turn)?;
        let idempotency_key = format!("init:{run_id}");

        let mut tx = self.writer.begin().await?;

        sqlx::query(
            "INSERT INTO runs
                (id, agent_id, trigger_event_id, mode, state, goal_summary, repo_id, step_count,
                 updated_at, provenance_trust)
             VALUES (?1, ?2, ?3, ?4, 'QUEUED', ?5, ?6, 1, ?7,
                CASE WHEN EXISTS (
                    SELECT 1 FROM events WHERE id = ?3 AND agent_id = ?2 AND trusted_origin = 1
                    AND (source NOT IN ('git_poll', 'webhook') OR ?4 = 'mutating')
                ) THEN 'trusted' ELSE 'untrusted' END)",
        )
        .bind(&run_id)
        .bind(agent_id)
        .bind(trigger_event_id)
        .bind(mode.as_str())
        .bind(goal_summary)
        .bind(repo_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO run_steps
                (run_id, seq, kind, idempotency_key, model_id, content_json, duration_ms, created_at)
             VALUES (?1, 1, 'SYSTEM_EVENT', ?2, NULL, ?3, 0, ?4)",
        )
        .bind(&run_id)
        .bind(&idempotency_key)
        .bind(&content_json)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        if let Some(origin) = chat_origin {
            sqlx::query(
                "INSERT INTO chat_thread_bindings
                    (run_id, short_code, plugin_id, platform, channel_id, thread_id, status_msg_id, created_by_actor, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, ?7, ?8)
                 ON CONFLICT(run_id, plugin_id, channel_id) DO UPDATE SET
                    thread_id = CASE WHEN excluded.thread_id != '' THEN excluded.thread_id ELSE chat_thread_bindings.thread_id END,
                    created_by_actor = COALESCE(excluded.created_by_actor, chat_thread_bindings.created_by_actor),
                    updated_at = excluded.updated_at",
            )
            .bind(&run_id)
            .bind(&short_code)
            .bind(&origin.plugin_id)
            .bind(&origin.platform)
            .bind(&origin.channel_id)
            .bind(&origin.thread_id)
            .bind(&origin.created_by_actor)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }

        if let Some(options) = interactive {
            sqlx::query(
                "INSERT INTO interactive_runs
                 (run_id, requested_ref, preload_skills, parent_thread_run_id)
                 VALUES (?1, ?2, ?3, ?4)",
            )
            .bind(&run_id)
            .bind(options.branch_or_ref)
            .bind(serde_json::to_string(options.preload_skills)?)
            .bind(options.parent_thread_run_id)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(run_id)
    }

    pub(crate) async fn interactive_run_options(
        &self,
        run_id: &str,
    ) -> Result<(Option<String>, Vec<String>)> {
        let row = sqlx::query(
            "SELECT requested_ref, preload_skills FROM interactive_runs WHERE run_id = ?1",
        )
        .bind(run_id)
        .fetch_optional(&self.reader)
        .await?;
        if let Some(row) = row {
            Ok((
                row.get("requested_ref"),
                serde_json::from_str(row.get("preload_skills"))?,
            ))
        } else {
            Ok((None, Vec::new()))
        }
    }

    pub(crate) async fn save_run_diff(&self, diff: &RunDiffResponse) -> Result<()> {
        sqlx::query(
            "INSERT INTO run_diff_snapshots (run_id, diff_json) VALUES (?1, ?2)
             ON CONFLICT (run_id) DO UPDATE SET diff_json = excluded.diff_json",
        )
        .bind(&diff.run_id)
        .bind(serde_json::to_string(diff)?)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub(crate) async fn run_diff_snapshot(&self, run_id: &str) -> Result<Option<RunDiffResponse>> {
        let diff: Option<String> = sqlx::query_scalar(
            "SELECT diff_json FROM run_diff_snapshots WHERE run_id = ?1 AND diff_json IS NOT NULL",
        )
        .bind(run_id)
        .fetch_optional(&self.reader)
        .await?;
        Ok(diff.as_deref().map(serde_json::from_str).transpose()?)
    }

    pub(crate) async fn run_diff_base(&self, run_id: &str) -> Result<Option<String>> {
        Ok(sqlx::query_scalar(
            "SELECT base_sha FROM run_diff_snapshots WHERE run_id = ?1 AND base_sha IS NOT NULL",
        )
        .bind(run_id)
        .fetch_optional(&self.reader)
        .await?)
    }

    // ========================================================================
    // 3. Mode-Aware Run Scheduling & Leases
    // ========================================================================

    /// Atomically claims the oldest eligible `QUEUED` run (or crashed `RUNNING` run with an expired
    /// lease) for `agent_id`, enforcing per-agent concurrency limits:
    /// - At most **1** active `mutating` run (`lease_expires_at >= now`).
    /// - At most **`max_ephemeral_workers`** active `readonly` runs (`lease_expires_at >= now`).
    pub async fn claim_next_run_for_agent(
        &self,
        agent_id: &str,
        max_ephemeral_workers: usize,
        lease_ms: i64,
    ) -> Result<Option<ActiveRun>> {
        let now = Self::now_ms();
        let lease_until = now + lease_ms;
        let mut tx = self.writer.begin().await?;

        let claimed =
            Self::try_claim_for_agent_in_tx(&mut tx, agent_id, max_ephemeral_workers, now, lease_until)
                .await?;
        tx.commit().await?;
        Ok(claimed)
    }

    /// Scans `capacities` (`(agent_id, max_ephemeral_workers)`) and claims the next eligible run.
    pub async fn claim_any_next_run(
        &self,
        capacities: &[(String, usize)],
        default_lease_ms: i64,
    ) -> Result<Option<ActiveRun>> {
        if capacities.is_empty() {
            return Ok(None);
        }
        let now = Self::now_ms();
        let lease_until = now + default_lease_ms;
        let mut tx = self.writer.begin().await?;

        for (agent_id, max_ephemeral_workers) in capacities {
            if let Some(run) = Self::try_claim_for_agent_in_tx(
                &mut tx,
                agent_id,
                *max_ephemeral_workers,
                now,
                lease_until,
            )
            .await?
            {
                tx.commit().await?;
                return Ok(Some(run));
            }
        }

        tx.commit().await?;
        Ok(None)
    }

    async fn try_claim_for_agent_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        agent_id: &str,
        max_ephemeral_workers: usize,
        now: i64,
        lease_until: i64,
    ) -> Result<Option<ActiveRun>> {
        let active_mutating: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)
             FROM runs
             WHERE agent_id = ?1
               AND mode = 'mutating'
               AND state = 'RUNNING'
               AND lease_expires_at >= ?2",
        )
        .bind(agent_id)
        .bind(now)
        .fetch_one(&mut **tx)
        .await?;

        let active_readonly: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)
             FROM runs
             WHERE agent_id = ?1
               AND mode = 'readonly'
               AND state = 'RUNNING'
               AND lease_expires_at >= ?2",
        )
        .bind(agent_id)
        .bind(now)
        .fetch_one(&mut **tx)
        .await?;

        let allow_mutating = i64::from(active_mutating < 1);
        let allow_readonly = i64::from((active_readonly as usize) < max_ephemeral_workers);

        if allow_mutating == 0 && allow_readonly == 0 {
            return Ok(None);
        }

        let row = sqlx::query(
            "SELECT id, agent_id, mode, goal_summary, repo_id, worktree_branch,
                    worktree_head_sha, step_count, last_prompt_tokens
             FROM runs
             WHERE agent_id = ?1
               AND (
                   state = 'QUEUED'
                   OR (state = 'RUNNING' AND (lease_expires_at IS NULL OR lease_expires_at < ?2))
               )
               AND (
                   (?3 = 1 AND mode = 'mutating')
                   OR (?4 = 1 AND mode = 'readonly')
               )
             ORDER BY updated_at ASC, rowid ASC
             LIMIT 1",
        )
        .bind(agent_id)
        .bind(now)
        .bind(allow_mutating)
        .bind(allow_readonly)
        .fetch_optional(&mut **tx)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let run_id: String = row.get("id");
        let mode_str: String = row.get("mode");
        let mode = RunMode::from_str(&mode_str)?;
        let goal_summary: String = row.get("goal_summary");

        sqlx::query(
            "UPDATE runs
             SET state = 'RUNNING', lease_expires_at = ?1, updated_at = ?2
             WHERE id = ?3",
        )
        .bind(lease_until)
        .bind(now)
        .bind(&run_id)
        .execute(&mut **tx)
        .await?;

        Self::enqueue_run_started_outbox_in_tx(
            tx,
            &run_id,
            agent_id,
            mode.as_str(),
            &goal_summary,
            now,
        )
        .await?;

        Ok(Some(ActiveRun {
            id: run_id,
            agent_id: row.get("agent_id"),
            mode,
            goal_summary,
            repo_id: row.get("repo_id"),
            worktree_branch: row.get("worktree_branch"),
            worktree_head_sha: row.get("worktree_head_sha"),
            step_count: row.get("step_count"),
            last_prompt_tokens: row.get("last_prompt_tokens"),
        }))
    }

    pub async fn count_running_runs(&self) -> Result<usize> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM runs WHERE state = 'RUNNING'")
            .fetch_one(&self.reader)
            .await?;
        Ok(count.max(0) as usize)
    }

    pub async fn list_agent_ids(&self) -> Result<Vec<String>> {
        let rows = sqlx::query("SELECT id FROM agents ORDER BY id ASC")
            .fetch_all(&self.reader)
            .await?;
        Ok(rows.into_iter().map(|r| sqlx::Row::get(&r, "id")).collect())
    }

    pub(crate) async fn list_agent_statuses(&self) -> Result<HashMap<String, String>> {
        let rows = sqlx::query_as(
            "SELECT id, CASE
                WHEN status IN ('PAUSED', 'ERROR') THEN status
                WHEN EXISTS (SELECT 1 FROM runs WHERE agent_id = agents.id AND state = 'RUNNING')
                    THEN 'RUNNING'
                ELSE 'IDLE'
             END FROM agents",
        )
        .fetch_all(&self.reader)
        .await?;
        Ok(rows.into_iter().collect())
    }

    pub async fn renew_lease(&self, run_id: &str, lease_ms: i64) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query("UPDATE runs SET lease_expires_at = ?1, updated_at = ?2 WHERE id = ?3")
            .bind(now + lease_ms)
            .bind(now)
            .bind(run_id)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn set_run_worktree(
        &self,
        run_id: &str,
        branch: Option<&str>,
        head_sha: Option<&str>,
    ) -> Result<()> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;
        sqlx::query(
            "INSERT INTO run_diff_snapshots (run_id, base_sha)
             SELECT id, ?2 FROM runs WHERE id = ?1 AND mode = 'mutating' AND ?2 IS NOT NULL
             ON CONFLICT (run_id) DO UPDATE
             SET base_sha = COALESCE(run_diff_snapshots.base_sha, excluded.base_sha)",
        )
        .bind(run_id)
        .bind(head_sha)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE runs
             SET worktree_branch = ?1, worktree_head_sha = ?2, updated_at = ?3
             WHERE id = ?4",
        )
        .bind(branch)
        .bind(head_sha)
        .bind(now)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn enqueue_run_started_outbox_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
        agent_id: &str,
        mode_str: &str,
        goal_summary: &str,
        now: i64,
    ) -> Result<()> {
        let already_started: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM notification_outbox WHERE run_id = ?1 AND kind = 'RUN_STARTED'",
        )
        .bind(run_id)
        .fetch_one(&mut **tx)
        .await?;

        if already_started == 0 {
            let payload_json = serde_json::to_string(&json!({
                "run_id": run_id,
                "agent_id": agent_id,
                "mode": mode_str,
                "goal": goal_summary,
            }))?;
            sqlx::query(
                "INSERT INTO notification_outbox
                    (run_id, agent_id, kind, payload_json, next_attempt_at, created_at)
                 VALUES (?1, ?2, 'RUN_STARTED', ?3, 0, ?4)",
            )
            .bind(run_id)
            .bind(agent_id)
            .bind(&payload_json)
            .bind(now)
            .execute(&mut **tx)
            .await?;
        }
        Ok(())
    }

    pub async fn transition_run_state(&self, run_id: &str, new_state: &str) -> Result<()> {
        self.transition_run_state_with_error(run_id, new_state, None)
            .await
    }

    pub async fn fail_run_with_error(&self, run_id: &str, error_msg: &str) -> Result<()> {
        self.transition_run_state_with_error(run_id, "FAILED", Some(error_msg))
            .await
    }

    pub async fn transition_run_state_with_error(
        &self,
        run_id: &str,
        new_state: &str,
        error_msg: Option<&str>,
    ) -> Result<()> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;

        let existing = sqlx::query(
            "SELECT agent_id, mode, state, goal_summary
             FROM runs
             WHERE id = ?1",
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE runs
             SET state = ?1, lease_expires_at = NULL, updated_at = ?2
             WHERE id = ?3",
        )
        .bind(new_state)
        .bind(now)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;

        if let Some(run_row) = existing {
            let agent_id: String = run_row.get("agent_id");
            let mode_str: String = run_row.get("mode");
            let prev_state: String = run_row.get("state");
            let goal_summary: String = run_row.get("goal_summary");

            if new_state == "RUNNING" {
                Self::enqueue_run_started_outbox_in_tx(
                    &mut tx,
                    run_id,
                    &agent_id,
                    &mode_str,
                    &goal_summary,
                    now,
                )
                .await?;
            } else if prev_state != new_state {
                let circuit_breaker_notice = Self::apply_routine_terminal_hook_in_tx(
                    &mut tx, run_id, new_state, error_msg, now,
                )
                .await?;

                let outbox_kind = match new_state {
                    "COMPLETED" => Some("RUN_COMPLETED"),
                    "FAILED" => Some("RUN_FAILED"),
                    "CANCELLED" => Some("RUN_CANCELLED"),
                    _ => None,
                };
                if let Some(kind) = outbox_kind {
                    let latest_model_json: Option<String> = sqlx::query_scalar(
                        "SELECT content_json
                         FROM run_steps
                         WHERE run_id = ?1 AND kind = 'MODEL_TURN'
                         ORDER BY seq DESC
                         LIMIT 1",
                    )
                    .bind(run_id)
                    .fetch_optional(&mut *tx)
                    .await?;

                    let mut summary_markdown = latest_model_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<CanonicalTurn>(raw).ok())
                        .map(|turn| {
                            turn.blocks
                                .into_iter()
                                .filter_map(|b| match b {
                                    ContentBlock::Text { text } if !text.trim().is_empty() => {
                                        Some(text)
                                    }
                                    _ => None,
                                })
                                .collect::<Vec<_>>()
                                .join("\n")
                        })
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_else(|| match error_msg {
                            Some(e) if !e.trim().is_empty() => {
                                format!("Run {new_state}: {goal_summary} ({e})")
                            }
                            _ => format!("Run {new_state}: {goal_summary}"),
                        });

                    if let Some(cb_alert) = circuit_breaker_notice {
                        summary_markdown = format!("{cb_alert}\n\n{summary_markdown}");
                    }

                    let payload_json = serde_json::to_string(&json!({
                        "run_id": run_id,
                        "agent_id": &agent_id,
                        "state": new_state,
                        "goal": &goal_summary,
                        "summary_markdown": summary_markdown,
                    }))?;

                    sqlx::query(
                        "INSERT INTO notification_outbox
                            (run_id, agent_id, kind, payload_json, next_attempt_at, created_at)
                         VALUES (?1, ?2, ?3, ?4, 0, ?5)",
                    )
                    .bind(run_id)
                    .bind(&agent_id)
                    .bind(kind)
                    .bind(&payload_json)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                }
            }
        }

        tx.commit().await?;
        Ok(())
    }

    /// Transitions all `SLEEPING` runs for `agent_id` (excluding runs parked on an `ACTIVE`
    /// `events.watch_and_sleep` `mcp_event_subscriptions` watcher) back to `QUEUED` and returns woken run IDs.
    pub async fn wake_sleeping_runs(&self, agent_id: &str) -> Result<Vec<String>> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;

        let rows = sqlx::query(
            "SELECT id
             FROM runs
             WHERE agent_id = ?1
               AND state = 'SLEEPING'
               AND NOT EXISTS (
                   SELECT 1
                   FROM mcp_event_subscriptions s
                   WHERE s.wake_run_id = runs.id
                     AND s.status = 'ACTIVE'
               )
             ORDER BY updated_at ASC, id ASC",
        )
        .bind(agent_id)
        .fetch_all(&mut *tx)
        .await?;

        let mut woken = Vec::with_capacity(rows.len());
        for row in rows {
            let run_id: String = row.get("id");
            sqlx::query("UPDATE runs SET state = 'QUEUED', updated_at = ?1 WHERE id = ?2")
                .bind(now)
                .bind(&run_id)
                .execute(&mut *tx)
                .await?;
            woken.push(run_id);
        }

        tx.commit().await?;
        Ok(woken)
    }

    // ========================================================================
    // 4. Steps, Compaction, Steering & Tool Receipts
    // ========================================================================

    /// Loads uncompacted steps ordered with any active `COMPACTION` checkpoint FIRST, followed by
    /// surviving recent turns in monotonic `seq ASC` order (`PLAN.md` Section 2.3 fix).
    pub async fn load_active_steps(&self, run_id: &str) -> Result<Vec<ActiveStep>> {
        let rows = sqlx::query(
            "SELECT seq, kind, content_json
             FROM run_steps
             WHERE run_id = ?1 AND compacted_by_seq IS NULL
             ORDER BY CASE WHEN kind = 'COMPACTION' THEN 0 ELSE 1 END ASC, seq ASC",
        )
        .bind(run_id)
        .fetch_all(&self.reader)
        .await?;

        let mut steps = Vec::with_capacity(rows.len());
        for row in rows {
            let content_json: String = row.get("content_json");
            let turn: CanonicalTurn = serde_json::from_str(&content_json)?;
            steps.push(ActiveStep {
                seq: row.get("seq"),
                kind: row.get("kind"),
                turn,
            });
        }
        Ok(steps)
    }

    /// Returns `(max_seq, ordered_turns)` where any active `COMPACTION` checkpoint summary precedes
    /// surviving recent turns in prompt order.
    pub async fn load_active_turns(&self, run_id: &str) -> Result<(i64, Vec<CanonicalTurn>)> {
        let steps = self.load_active_steps(run_id).await?;
        let max_seq = steps.iter().map(|s| s.seq).max().unwrap_or(0);
        let turns = steps.into_iter().map(|s| s.turn).collect();
        Ok((max_seq, turns))
    }

    pub async fn list_steps_after(&self, run_id: &str, after_seq: i64) -> Result<Vec<RunStepDto>> {
        let rows = sqlx::query(
            "SELECT run_id, seq, kind, model_id, content_json, duration_ms, created_at
             FROM run_steps
             WHERE run_id = ?1 AND seq > ?2
             ORDER BY seq ASC",
        )
        .bind(run_id)
        .bind(after_seq)
        .fetch_all(&self.reader)
        .await?;

        rows.iter().map(Self::decode_run_step_dto).collect()
    }

    fn decode_run_step_dto(row: &SqliteRow) -> Result<RunStepDto> {
        let content_json: String = row.get("content_json");
        let turn: CanonicalTurn = serde_json::from_str(&content_json)?;
        Ok(RunStepDto {
            run_id: row.get("run_id"),
            seq: row.get("seq"),
            kind: row.get("kind"),
            model_id: row.get("model_id"),
            turn,
            duration_ms: row.get("duration_ms"),
            created_at: row.get("created_at"),
        })
    }

    pub async fn find_step_by_idempotency(&self, key: &str) -> Result<Option<CanonicalTurn>> {
        let row = sqlx::query("SELECT content_json FROM run_steps WHERE idempotency_key = ?1")
            .bind(key)
            .fetch_optional(&self.reader)
            .await?;

        match row {
            Some(r) => {
                let raw: String = r.get("content_json");
                Ok(Some(serde_json::from_str(&raw)?))
            }
            None => Ok(None),
        }
    }

    pub(crate) async fn next_step_seq(&self, run_id: &str) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) + 1 FROM run_steps WHERE run_id = ?1")
                .bind(run_id)
                .fetch_one(&self.reader)
                .await?,
        )
    }

    /// Appends a step to `run_steps` (returning idempotently if `idempotency_key` already exists)
    /// and optionally drains pending `run_steering` rows into the same `Role::User` turn.
    #[allow(clippy::too_many_arguments)]
    pub async fn append_step_with_steering(
        &self,
        run_id: &str,
        kind: &str,
        idempotency_key: &str,
        model_id: Option<&str>,
        mut turn: CanonicalTurn,
        usage: Option<&TokenUsage>,
        duration_ms: i64,
        drain_steering: bool,
    ) -> Result<RunStepDto> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;

        if let Some(existing) = sqlx::query(
            "SELECT run_id, seq, kind, model_id, content_json, duration_ms, created_at
             FROM run_steps
             WHERE idempotency_key = ?1",
        )
        .bind(idempotency_key)
        .fetch_optional(&mut *tx)
        .await?
        {
            let dto = Self::decode_run_step_dto(&existing)?;
            tx.commit().await?;
            return Ok(dto);
        }

        let next_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM run_steps WHERE run_id = ?1",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;

        if drain_steering && turn.role == Role::User {
            let steering_rows = sqlx::query(
                "SELECT rs.id, rs.author, rs.message, csm.plugin_id, csm.channel_id, csm.message_id
                 FROM run_steering rs
                 LEFT JOIN chat_steering_messages csm ON csm.steering_id = rs.id
                 WHERE rs.run_id = ?1 AND rs.consumed_by_seq IS NULL
                 ORDER BY rs.created_at ASC, rs.id ASC",
            )
            .bind(run_id)
            .fetch_all(&mut *tx)
            .await?;

            if !steering_rows.is_empty() {
                let run_agent_id: Option<String> =
                    sqlx::query_scalar("SELECT agent_id FROM runs WHERE id = ?1")
                        .bind(run_id)
                        .fetch_optional(&mut *tx)
                        .await?;

                for srow in steering_rows {
                    let sid: String = srow.get("id");
                    let author: String = srow.get("author");
                    let msg: String = srow.get("message");
                    let chat_plugin: Option<String> = srow.get("plugin_id");
                    let chat_channel: Option<String> = srow.get("channel_id");
                    let chat_msg_id: Option<String> = srow.get("message_id");

                    turn.blocks.push(ContentBlock::Text {
                        text: format!("[USER STEERING ({author})]: {msg}"),
                    });
                    sqlx::query("UPDATE run_steering SET consumed_by_seq = ?1 WHERE id = ?2")
                        .bind(next_seq)
                        .bind(&sid)
                        .execute(&mut *tx)
                        .await?;

                    if let (Some(agent_id), Some(plugin_id), Some(channel_id), Some(message_id)) =
                        (run_agent_id.as_deref(), chat_plugin, chat_channel, chat_msg_id)
                    {
                        let payload_json = serde_json::to_string(&json!({
                            "steering_id": sid,
                            "plugin_id": plugin_id,
                            "channel_id": channel_id,
                            "message_id": message_id,
                            "consumed_by_seq": next_seq,
                        }))?;
                        sqlx::query(
                            "INSERT INTO notification_outbox
                                (run_id, agent_id, kind, payload_json, next_attempt_at, created_at)
                             VALUES (?1, ?2, 'STEERING_CONSUMED', ?3, 0, ?4)",
                        )
                        .bind(run_id)
                        .bind(agent_id)
                        .bind(&payload_json)
                        .bind(now)
                        .execute(&mut *tx)
                        .await?;
                    }
                }
            }
        }

        let content_json = serde_json::to_string(&turn)?;

        let (p_tok, c_tok, out_tok) = usage
            .map(|u| (u.prompt_tokens, u.cached_tokens, u.completion_tokens))
            .unwrap_or((0, 0, 0));

        sqlx::query(
            "UPDATE runs
             SET step_count = step_count + 1,
                 prompt_tokens = prompt_tokens + ?1,
                 last_prompt_tokens = CASE WHEN ?1 > 0 THEN ?1 ELSE last_prompt_tokens END,
                 cached_tokens = cached_tokens + ?2,
                 completion_tokens = completion_tokens + ?3,
                 updated_at = ?4
             WHERE id = ?5",
        )
        .bind(p_tok)
        .bind(c_tok)
        .bind(out_tok)
        .bind(now)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;

        // The UI step trigger reads the accumulated token counts from this transaction.
        sqlx::query(
            "INSERT INTO run_steps
                (run_id, seq, kind, idempotency_key, model_id, content_json, duration_ms, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )
        .bind(run_id)
        .bind(next_seq)
        .bind(kind)
        .bind(idempotency_key)
        .bind(model_id)
        .bind(&content_json)
        .bind(duration_ms)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(RunStepDto {
            run_id: run_id.to_string(),
            seq: next_seq,
            kind: kind.to_string(),
            model_id: model_id.map(str::to_string),
            turn,
            duration_ms: Some(duration_ms),
            created_at: now,
        })
    }

    /// Enqueues a human steering instruction for `run_id`.
    /// If the run is currently `SLEEPING`, atomically wakes it (`SLEEPING -> QUEUED`).
    /// Returns `(steering_id, updated_run_state)`.
    pub async fn queue_steering(
        &self,
        run_id: &str,
        author: &str,
        message: &str,
    ) -> Result<(String, String)> {
        self.queue_steering_with_batch(run_id, author, message, None, false)
            .await
    }

    pub(crate) async fn queue_steering_with_batch(
        &self,
        run_id: &str,
        author: &str,
        message: &str,
        batch: Option<(&str, &str)>,
        untrusted: bool,
    ) -> Result<(String, String)> {
        let now = Self::now_ms();
        let steering_id = next_monotonic_ulid();
        let mut tx = self.writer.begin().await?;

        let current_state: Option<String> =
            sqlx::query_scalar("SELECT state FROM runs WHERE id = ?1")
                .bind(run_id)
                .fetch_optional(&mut *tx)
                .await?;
        let Some(current_state) = current_state else {
            bail!("run '{run_id}' not found");
        };
        if let Some((routine_id, partition)) = batch {
            if !matches!(
                current_state.as_str(),
                "QUEUED" | "RUNNING" | "WAITING_APPROVAL" | "SLEEPING"
            ) {
                bail!("run '{run_id}' finished before routine steering");
            }
            Self::consume_routine_batch(&mut tx, routine_id, partition).await?;
        }
        if untrusted {
            sqlx::query("UPDATE runs SET provenance_trust = 'untrusted' WHERE id = ?1")
                .bind(run_id)
                .execute(&mut *tx)
                .await?;
        }

        sqlx::query(
            "INSERT INTO run_steering (id, run_id, author, message, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(&steering_id)
        .bind(run_id)
        .bind(author)
        .bind(message)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        let updated_state = if current_state == "SLEEPING" {
            Self::interrupt_active_watches_on_steering_in_tx(&mut tx, run_id, now).await?;
            sqlx::query("UPDATE runs SET state = 'QUEUED', updated_at = ?1 WHERE id = ?2")
                .bind(now)
                .bind(run_id)
                .execute(&mut *tx)
                .await?;
            "QUEUED".to_string()
        } else {
            current_state
        };

        tx.commit().await?;
        Ok((steering_id, updated_state))
    }

    /// Drains any pending unconsumed `run_steering` rows into a standalone `SYSTEM_EVENT` (`Role::User`)
    /// step (used when a `SLEEPING` run wakes up before invoking the next model turn).
    pub async fn drain_pending_steering_as_step(
        &self,
        run_id: &str,
    ) -> Result<Option<RunStepDto>> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;

        let steering_rows = sqlx::query(
            "SELECT rs.id, rs.author, rs.message, csm.plugin_id, csm.channel_id, csm.message_id
             FROM run_steering rs
             LEFT JOIN chat_steering_messages csm ON csm.steering_id = rs.id
             WHERE rs.run_id = ?1 AND rs.consumed_by_seq IS NULL
             ORDER BY rs.created_at ASC, rs.id ASC",
        )
        .bind(run_id)
        .fetch_all(&mut *tx)
        .await?;

        if steering_rows.is_empty() {
            tx.commit().await?;
            return Ok(None);
        }

        let run_agent_id: Option<String> =
            sqlx::query_scalar("SELECT agent_id FROM runs WHERE id = ?1")
                .bind(run_id)
                .fetch_optional(&mut *tx)
                .await?;

        let next_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM run_steps WHERE run_id = ?1",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;

        let mut blocks = Vec::with_capacity(steering_rows.len());
        for srow in steering_rows {
            let sid: String = srow.get("id");
            let author: String = srow.get("author");
            let msg: String = srow.get("message");
            let chat_plugin: Option<String> = srow.get("plugin_id");
            let chat_channel: Option<String> = srow.get("channel_id");
            let chat_msg_id: Option<String> = srow.get("message_id");

            blocks.push(ContentBlock::Text {
                text: format!("[USER STEERING ({author})]: {msg}"),
            });
            sqlx::query("UPDATE run_steering SET consumed_by_seq = ?1 WHERE id = ?2")
                .bind(next_seq)
                .bind(&sid)
                .execute(&mut *tx)
                .await?;

            if let (Some(agent_id), Some(plugin_id), Some(channel_id), Some(message_id)) =
                (run_agent_id.as_deref(), chat_plugin, chat_channel, chat_msg_id)
            {
                let payload_json = serde_json::to_string(&json!({
                    "steering_id": sid,
                    "plugin_id": plugin_id,
                    "channel_id": channel_id,
                    "message_id": message_id,
                    "consumed_by_seq": next_seq,
                }))?;
                sqlx::query(
                    "INSERT INTO notification_outbox
                        (run_id, agent_id, kind, payload_json, next_attempt_at, created_at)
                     VALUES (?1, ?2, 'STEERING_CONSUMED', ?3, 0, ?4)",
                )
                .bind(run_id)
                .bind(agent_id)
                .bind(&payload_json)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            }
        }

        let turn = CanonicalTurn {
            role: Role::User,
            blocks,
        };
        let content_json = serde_json::to_string(&turn)?;
        let idempotency_key = format!("steering:{run_id}:{next_seq}");

        sqlx::query(
            "INSERT INTO run_steps
                (run_id, seq, kind, idempotency_key, model_id, content_json, duration_ms, created_at)
             VALUES (?1, ?2, 'SYSTEM_EVENT', ?3, NULL, ?4, 0, ?5)",
        )
        .bind(run_id)
        .bind(next_seq)
        .bind(&idempotency_key)
        .bind(&content_json)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE runs
             SET step_count = step_count + 1, updated_at = ?1
             WHERE id = ?2",
        )
        .bind(now)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(Some(RunStepDto {
            run_id: run_id.to_string(),
            seq: next_seq,
            kind: "SYSTEM_EVENT".to_string(),
            model_id: None,
            turn,
            duration_ms: Some(0),
            created_at: now,
        }))
    }

    /// Commits a `COMPACTION` summary checkpoint step and marks all active steps with `seq <= up_to_seq`
    /// (as well as any prior active `COMPACTION` checkpoint) as `compacted_by_seq = new_seq`.
    pub async fn compact_older_steps(
        &self,
        run_id: &str,
        up_to_seq: i64,
        summary_markdown: &str,
    ) -> Result<RunStepDto> {
        let now = Self::now_ms();
        let idempotency_key = format!("compact:{run_id}:{up_to_seq}");
        let compaction_turn = CanonicalTurn {
            role: Role::User,
            blocks: vec![ContentBlock::Text {
                text: format!("## Prior Execution Checkpoint Summary\n{summary_markdown}"),
            }],
        };
        let content_json = serde_json::to_string(&compaction_turn)?;

        let mut tx = self.writer.begin().await?;

        if let Some(existing) = sqlx::query(
            "SELECT run_id, seq, kind, model_id, content_json, duration_ms, created_at
             FROM run_steps
             WHERE idempotency_key = ?1",
        )
        .bind(&idempotency_key)
        .fetch_optional(&mut *tx)
        .await?
        {
            let dto = Self::decode_run_step_dto(&existing)?;
            tx.commit().await?;
            return Ok(dto);
        }

        let new_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM run_steps WHERE run_id = ?1",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO run_steps
                (run_id, seq, kind, idempotency_key, model_id, content_json, duration_ms, created_at)
             VALUES (?1, ?2, 'COMPACTION', ?3, NULL, ?4, 0, ?5)",
        )
        .bind(run_id)
        .bind(new_seq)
        .bind(&idempotency_key)
        .bind(&content_json)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE run_steps
             SET compacted_by_seq = ?1
             WHERE run_id = ?2
               AND seq < ?1
               AND (seq <= ?3 OR kind = 'COMPACTION')
               AND compacted_by_seq IS NULL",
        )
        .bind(new_seq)
        .bind(run_id)
        .bind(up_to_seq)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE runs
             SET step_count = step_count + 1, updated_at = ?1
             WHERE id = ?2",
        )
        .bind(now)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(RunStepDto {
            run_id: run_id.to_string(),
            seq: new_seq,
            kind: "COMPACTION".to_string(),
            model_id: None,
            turn: compaction_turn,
            duration_ms: Some(0),
            created_at: now,
        })
    }

    pub async fn get_tool_receipt(
        &self,
        run_id: &str,
        tool_use_id: &str,
    ) -> Result<Option<(String, bool)>> {
        let row = sqlx::query(
            "SELECT output_text, is_error
             FROM tool_receipts
             WHERE run_id = ?1 AND tool_use_id = ?2",
        )
        .bind(run_id)
        .bind(tool_use_id)
        .fetch_optional(&self.reader)
        .await?;

        Ok(row.map(|r| {
            let output_text: String = r.get("output_text");
            let is_error: i64 = r.get("is_error");
            (output_text, is_error != 0)
        }))
    }

    pub async fn record_tool_receipt(
        &self,
        run_id: &str,
        tool_use_id: &str,
        tool_name: &str,
        output_text: &str,
        is_error: bool,
    ) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query(
            "INSERT INTO tool_receipts
                (run_id, tool_use_id, tool_name, output_text, is_error, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(run_id, tool_use_id) DO UPDATE SET
                output_text = excluded.output_text,
                is_error = excluded.is_error",
        )
        .bind(run_id)
        .bind(tool_use_id)
        .bind(tool_name)
        .bind(output_text)
        .bind(i64::from(is_error))
        .bind(now)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    // ========================================================================
    // 5. Approvals
    // ========================================================================

    #[allow(clippy::too_many_arguments)]
    pub async fn park_for_approval(
        &self,
        run_id: &str,
        step_seq: i64,
        tool_use_id: &str,
        tool_name: &str,
        tool_args: &Value,
        risk_summary: &str,
        ttl_ms: i64,
        diff_preview: Option<&str>,
    ) -> Result<ApprovalItem> {
        let now = Self::now_ms();
        let expires_at = now + ttl_ms;
        let args_json = serde_json::to_string(tool_args)?;
        let mut tx = self.writer.begin().await?;

        let agent_id: Option<String> =
            sqlx::query_scalar("SELECT agent_id FROM runs WHERE id = ?1")
                .bind(run_id)
                .fetch_optional(&mut *tx)
                .await?;
        let Some(resolved_agent_str) = agent_id.as_deref() else {
            bail!("run '{run_id}' not found");
        };

        if let Some(existing) = sqlx::query(
            "SELECT id, decision, decision_note, decided_by, decided_at, expires_at, diff_preview
             FROM approvals
             WHERE run_id = ?1 AND step_seq = ?2 AND tool_use_id = ?3",
        )
        .bind(run_id)
        .bind(step_seq)
        .bind(tool_use_id)
        .fetch_optional(&mut *tx)
        .await?
        {
            let existing_id: String = existing.get("id");
            let existing_preview: Option<String> = existing.get("diff_preview");
            let effective_preview = match (existing_preview, diff_preview) {
                (Some(prev), _) => Some(prev),
                (None, Some(new_prev)) => {
                    sqlx::query("UPDATE approvals SET diff_preview = ?1 WHERE id = ?2")
                        .bind(new_prev)
                        .bind(&existing_id)
                        .execute(&mut *tx)
                        .await?;
                    Some(new_prev.to_string())
                }
                (None, None) => None,
            };

            sqlx::query(
                "UPDATE runs
                 SET state = 'WAITING_APPROVAL', lease_expires_at = NULL, updated_at = ?1
                 WHERE id = ?2",
            )
            .bind(now)
            .bind(run_id)
            .execute(&mut *tx)
            .await?;

            let item = ApprovalItem {
                id: existing_id,
                run_id: run_id.to_string(),
                agent_id,
                step_seq,
                tool_use_id: tool_use_id.to_string(),
                tool_name: tool_name.to_string(),
                tool_args: tool_args.clone(),
                risk_summary: risk_summary.to_string(),
                decision: existing.get("decision"),
                decision_note: existing.get("decision_note"),
                decided_by: existing.get("decided_by"),
                decided_at: existing.get("decided_at"),
                expires_at: existing.get("expires_at"),
                diff_preview: effective_preview,
            };
            tx.commit().await?;
            return Ok(item);
        }

        // WP-10 Hard Invariant #3: When parking `routines.propose` for human approval, stage the
        // validated routine into `routines` with `origin = 'agent'` and `status = 'PENDING_APPROVAL'`
        // (`next_fire_at = NULL`) inside the exact same transaction so it cannot self-activate.
        let approval_id = next_monotonic_ulid();
        let staged_skill = if tool_name == "skills.propose" {
            let pack = crate::skills::SkillPack::proposal(tool_args)?;
            let stage =
                pack.stage(&self.paths.data_dir.join("staged-skills").join(&approval_id))?;
            Some((pack, stage))
        } else {
            None
        };
        let skill_diff = staged_skill.as_ref().map(|(pack, _)| pack.diff());
        let diff_preview = skill_diff.as_deref().or(diff_preview);
        if tool_name == "routines.propose" {
            let spec = parse_and_validate_proposed_routine(resolved_agent_str, tool_args)?;
            let existing_routine: Option<String> =
                sqlx::query_scalar("SELECT origin FROM routines WHERE id = ?1")
                    .bind(&spec.id)
                    .fetch_optional(&mut *tx)
                    .await?;
            if existing_routine.is_some() {
                bail!("routine '{}' already exists", spec.id);
            }
            let triggers_json = serde_json::to_string(&spec.triggers)?;
            let filter_json = serde_json::to_string(&spec.filter)?;
            let execution_json = serde_json::to_string(&spec.execution)?;
            let policy_override_json = spec
                .policy_override
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            let created_by = format!("agent:{resolved_agent_str}");

            sqlx::query(
                "INSERT INTO routines
                    (id, agent_id, name, origin, source_path, source_hash, status, mode,
                     triggers_json, filter_json, execution_json, policy_override_json,
                     prompt_template, next_fire_at, max_consecutive_failures, created_by, updated_at,
                     proposal_approval_id)
                 VALUES (?1, ?2, ?3, 'agent', NULL, NULL, 'PENDING_APPROVAL', ?4,
                         ?5, ?6, ?7, ?8, ?9, NULL, ?10, ?11, ?12, ?13)",
            )
            .bind(&spec.id)
            .bind(&spec.agent_id)
            .bind(&spec.name)
            .bind(spec.mode.as_str())
            .bind(&triggers_json)
            .bind(&filter_json)
            .bind(&execution_json)
            .bind(policy_override_json.as_deref())
            .bind(&spec.prompt_template)
            .bind(i64::from(spec.max_consecutive_failures))
            .bind(&created_by)
            .bind(now)
            .bind(&approval_id)
            .execute(&mut *tx)
            .await?;
        }

        sqlx::query(
            "INSERT INTO approvals
                (id, run_id, step_seq, tool_use_id, tool_name, tool_args_json, risk_summary, diff_preview, decision, expires_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'PENDING', ?9)",
        )
        .bind(&approval_id)
        .bind(run_id)
        .bind(step_seq)
        .bind(tool_use_id)
        .bind(tool_name)
        .bind(&args_json)
        .bind(risk_summary)
        .bind(diff_preview)
        .bind(expires_at)
        .execute(&mut *tx)
        .await?;

        if let Some((pack, stage)) = staged_skill {
            sqlx::query(
                "INSERT INTO staged_skill_proposals
                    (id, agent_id, run_id, approval_id, skill_slug, staging_dir, status, created_at)
                 VALUES (?1, ?2, ?3, ?1, ?4, ?5, 'PENDING', ?6)",
            )
            .bind(&approval_id)
            .bind(resolved_agent_str)
            .bind(run_id)
            .bind(pack.slug)
            .bind(stage.to_string_lossy().as_ref())
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }

        sqlx::query(
            "UPDATE runs
             SET state = 'WAITING_APPROVAL', lease_expires_at = NULL, updated_at = ?1
             WHERE id = ?2",
        )
        .bind(now)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;

        let item = ApprovalItem {
            id: approval_id,
            run_id: run_id.to_string(),
            agent_id: agent_id.clone(),
            step_seq,
            tool_use_id: tool_use_id.to_string(),
            tool_name: tool_name.to_string(),
            tool_args: tool_args.clone(),
            risk_summary: risk_summary.to_string(),
            decision: "PENDING".to_string(),
            decision_note: None,
            decided_by: None,
            decided_at: None,
            expires_at,
            diff_preview: diff_preview.map(str::to_string),
        };

        if let Some(ref resolved_agent_id) = agent_id {
            let outbox_payload = serde_json::to_string(&item)?;
            sqlx::query(
                "INSERT INTO notification_outbox
                    (run_id, agent_id, kind, payload_json, next_attempt_at, created_at)
                 VALUES (?1, ?2, 'APPROVAL_REQUESTED', ?3, 0, ?4)",
            )
            .bind(run_id)
            .bind(resolved_agent_id)
            .bind(&outbox_payload)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;

        Ok(item)
    }

    pub async fn get_approval_decision(
        &self,
        run_id: &str,
        step_seq: i64,
        tool_use_id: &str,
    ) -> Result<Option<(String, Option<String>)>> {
        let row = sqlx::query(
            "SELECT decision, decision_note
             FROM approvals
             WHERE run_id = ?1 AND step_seq = ?2 AND tool_use_id = ?3",
        )
        .bind(run_id)
        .bind(step_seq)
        .bind(tool_use_id)
        .fetch_optional(&self.reader)
        .await?;

        Ok(row.map(|r| (r.get("decision"), r.get("decision_note"))))
    }

    pub async fn list_pending_approvals(
        &self,
        run_id_filter: Option<&str>,
    ) -> Result<Vec<ApprovalItem>> {
        let rows = sqlx::query(
            "SELECT a.id, a.run_id, r.agent_id, a.step_seq, a.tool_use_id, a.tool_name,
                    a.tool_args_json, a.risk_summary, a.diff_preview, a.decision, a.decision_note,
                    a.decided_by, a.decided_at, a.expires_at
             FROM approvals a
             JOIN runs r ON r.id = a.run_id
             WHERE a.decision = 'PENDING'
               AND (?1 IS NULL OR a.run_id = ?1)
             ORDER BY a.expires_at ASC, a.id ASC",
        )
        .bind(run_id_filter)
        .fetch_all(&self.reader)
        .await?;

        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            let args_raw: String = row.get("tool_args_json");
            let tool_args: Value = serde_json::from_str(&args_raw).unwrap_or(Value::Null);
            items.push(ApprovalItem {
                id: row.get("id"),
                run_id: row.get("run_id"),
                agent_id: row.get("agent_id"),
                step_seq: row.get("step_seq"),
                tool_use_id: row.get("tool_use_id"),
                tool_name: row.get("tool_name"),
                tool_args,
                risk_summary: row.get("risk_summary"),
                decision: row.get("decision"),
                decision_note: row.get("decision_note"),
                decided_by: row.get("decided_by"),
                decided_at: row.get("decided_at"),
                expires_at: row.get("expires_at"),
                diff_preview: row.get("diff_preview"),
            });
        }
        Ok(items)
    }

    pub async fn record_approval_decision(
        &self,
        approval_id: &str,
        decision: ApprovalDecisionValue,
        decided_by: &str,
        note: Option<&str>,
    ) -> Result<ApprovalDecisionResponse> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;

        let row = sqlx::query(
            "SELECT run_id, decision, tool_name, tool_args_json, expires_at FROM approvals WHERE id = ?1",
        )
        .bind(approval_id)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(row) = row else {
            bail!("approval '{approval_id}' not found");
        };
        let run_id: String = row.get("run_id");
        let current_decision: String = row.get("decision");
        let tool_name: String = row.get("tool_name");
        if current_decision != "PENDING" {
            bail!("approval '{approval_id}' is already decided ({current_decision})");
        }
        if tool_name == "skills.propose" && row.get::<i64, _>("expires_at") <= now {
            bail!("approval '{approval_id}' has expired");
        }

        sqlx::query(
            "UPDATE approvals
             SET decision = ?1, decision_note = ?2, decided_by = ?3, decided_at = ?4
             WHERE id = ?5",
        )
        .bind(decision.as_str())
        .bind(note)
        .bind(decided_by)
        .bind(now)
        .bind(approval_id)
        .execute(&mut *tx)
        .await?;

        if tool_name == "routines.propose"
            && decision == ApprovalDecisionValue::Approved
            && let Some(row) = sqlx::query(
                "SELECT id, triggers_json FROM routines
                 WHERE proposal_approval_id = ?1 AND status = 'PENDING_APPROVAL'",
            )
            .bind(approval_id)
            .fetch_optional(&mut *tx)
            .await?
        {
            let id: String = row.get("id");
            let triggers: Vec<TriggerSpec> =
                serde_json::from_str(row.get::<&str, _>("triggers_json"))?;
            Self::reset_routine_schedule(&mut tx, &id, &triggers, now).await?;
            sqlx::query("UPDATE routines SET status = 'ACTIVE', updated_at = ?1 WHERE id = ?2")
                .bind(now)
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        if tool_name == "skills.propose" && decision != ApprovalDecisionValue::Approved {
            sqlx::query(
                "UPDATE staged_skill_proposals SET status = 'DENIED' WHERE approval_id = ?1",
            )
            .bind(approval_id)
            .execute(&mut *tx)
            .await?;
        }

        sqlx::query(
            "UPDATE runs
             SET state = CASE WHEN state = 'WAITING_APPROVAL' THEN 'QUEUED' ELSE state END,
                 updated_at = ?1
             WHERE id = ?2",
        )
        .bind(now)
        .bind(&run_id)
        .execute(&mut *tx)
        .await?;

        let run_state: String = sqlx::query_scalar("SELECT state FROM runs WHERE id = ?1")
            .bind(&run_id)
            .fetch_one(&mut *tx)
            .await?;

        tx.commit().await?;

        Ok(ApprovalDecisionResponse {
            approval_id: approval_id.to_string(),
            run_id,
            decision: decision.as_str().to_string(),
            run_state,
        })
    }

    pub async fn expire_stale_approvals(&self) -> Result<usize> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;

        let stale_rows = sqlx::query(
            "SELECT id, run_id, tool_name, tool_args_json
             FROM approvals
             WHERE decision = 'PENDING' AND expires_at <= ?1",
        )
        .bind(now)
        .fetch_all(&mut *tx)
        .await?;

        let count = stale_rows.len();
        for row in stale_rows {
            let approval_id: String = row.get("id");
            let run_id: String = row.get("run_id");
            let tool_name: String = row.get("tool_name");
            let tool_args_json: String = row.get("tool_args_json");
            if tool_name == "skills.propose" {
                sqlx::query(
                    "UPDATE staged_skill_proposals SET status = 'DENIED' WHERE approval_id = ?1",
                )
                .bind(&approval_id)
                .execute(&mut *tx)
                .await?;
            }

            sqlx::query(
                "UPDATE approvals
                 SET decision = 'EXPIRED',
                     decision_note = COALESCE(decision_note, 'Approval TTL expired'),
                     decided_at = ?1
                 WHERE id = ?2",
            )
            .bind(now)
            .bind(&approval_id)
            .execute(&mut *tx)
            .await?;

            if tool_name == "routines.propose"
                && let Ok(args_val) = serde_json::from_str::<Value>(&tool_args_json)
                && let Some(routine_id) = args_val.get("id").and_then(Value::as_str).map(str::trim)
                && !routine_id.is_empty()
            {
                sqlx::query(
                    "DELETE FROM routines
                     WHERE id = ?1 AND origin = 'agent' AND status = 'PENDING_APPROVAL'",
                )
                .bind(routine_id)
                .execute(&mut *tx)
                .await?;
            }

            sqlx::query(
                "UPDATE runs
                 SET state = CASE WHEN state = 'WAITING_APPROVAL' THEN 'QUEUED' ELSE state END,
                     updated_at = ?1
                 WHERE id = ?2",
            )
            .bind(now)
            .bind(&run_id)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(count)
    }

    // ========================================================================
    // 6. Control Plane Queries
    // ========================================================================

    pub async fn get_run_summary(&self, run_id: &str) -> Result<Option<RunSummary>> {
        let row = sqlx::query(
            "SELECT id, agent_id, trigger_event_id, mode, state, goal_summary, repo_id,
                    worktree_branch, worktree_head_sha, step_count, prompt_tokens,
                    cached_tokens, completion_tokens, updated_at
             FROM runs
             WHERE id = ?1",
        )
        .bind(run_id)
        .fetch_optional(&self.reader)
        .await?;

        Ok(row.map(|r| Self::decode_run_summary(&r)))
    }

    pub async fn list_runs(&self, query: &ListRunsQuery) -> Result<ListRunsResponse> {
        let response = self.list_control_runs(query).await?;
        Ok(ListRunsResponse {
            runs: response.runs.into_iter().map(|run| run.summary).collect(),
            next_cursor: response.next_cursor,
        })
    }

    pub(crate) async fn get_control_run(&self, run_id: &str) -> Result<Option<ControlRunDetail>> {
        let row = sqlx::query(
            "SELECT r.id, r.agent_id, r.trigger_event_id, r.mode, r.state, r.goal_summary, r.repo_id,
                    r.worktree_branch, r.worktree_head_sha, r.step_count, r.prompt_tokens,
                    r.cached_tokens, r.completion_tokens, r.updated_at, r.provenance_trust,
                    COALESCE(e.source, CASE WHEN ir.run_id IS NOT NULL THEN 'ui'
                        WHEN rr.run_id IS NOT NULL THEN 'routine' END) AS trigger_source,
                    COALESCE(initial.created_at, e.created_at, r.updated_at) AS created_at,
                    COALESCE(CASE WHEN json_valid(initial.content_json)
                        THEN json_extract(initial.content_json, '$.blocks[0].text') END, r.goal_summary) AS goal,
                    ir.parent_thread_run_id
             FROM runs r
             LEFT JOIN events e ON e.id = r.trigger_event_id
             LEFT JOIN run_steps initial ON initial.run_id = r.id AND initial.seq = 1
             LEFT JOIN interactive_runs ir ON ir.run_id = r.id
             LEFT JOIN routine_runs rr ON rr.run_id = r.id
             WHERE r.id = ?1",
        )
        .bind(run_id)
        .fetch_optional(&self.reader)
        .await?;
        Ok(row.map(|row| ControlRunDetail {
            run: Self::decode_control_run_summary(&row),
            goal: row.get("goal"),
            parent_thread_run_id: row.get("parent_thread_run_id"),
        }))
    }

    pub(crate) async fn list_control_runs(&self, query: &ListRunsQuery) -> Result<UiListRunsResponse> {
        let limit = query.limit.unwrap_or(50).clamp(1, 200) as i64;

        let (cursor_ts, cursor_id): (Option<i64>, Option<String>) =
            if let Some(raw_cursor) = query.cursor.as_deref().map(str::trim).filter(|s| !s.is_empty())
            {
                if let Some((ts_str, id_str)) = raw_cursor.split_once(':') {
                    let ts: i64 = ts_str.parse().context("invalid pagination cursor timestamp")?;
                    (Some(ts), Some(id_str.to_string()))
                } else {
                    let ts: Option<i64> =
                        sqlx::query_scalar("SELECT updated_at FROM runs WHERE id = ?1")
                            .bind(raw_cursor)
                            .fetch_optional(&self.reader)
                            .await?;
                    match ts {
                        Some(t) => (Some(t), Some(raw_cursor.to_string())),
                        None => (None, None),
                    }
                }
            } else {
                (None, None)
            };

        let rows = sqlx::query(
            "SELECT r.id, r.agent_id, r.trigger_event_id, r.mode, r.state, r.goal_summary, r.repo_id,
                    r.worktree_branch, r.worktree_head_sha, r.step_count, r.prompt_tokens,
                    r.cached_tokens, r.completion_tokens, r.updated_at, r.provenance_trust,
                    COALESCE(e.source, CASE WHEN ir.run_id IS NOT NULL THEN 'ui'
                        WHEN rr.run_id IS NOT NULL THEN 'routine' END) AS trigger_source,
                    COALESCE(initial.created_at, e.created_at, r.updated_at) AS created_at
             FROM runs r
             LEFT JOIN events e ON e.id = r.trigger_event_id
             LEFT JOIN run_steps initial ON initial.run_id = r.id AND initial.seq = 1
             LEFT JOIN interactive_runs ir ON ir.run_id = r.id
             LEFT JOIN routine_runs rr ON rr.run_id = r.id
             WHERE (?1 IS NULL OR r.agent_id = ?1)
               AND (?2 IS NULL OR r.state = ?2)
               AND (?3 IS NULL OR r.mode = ?3)
               AND (?4 IS NULL OR r.updated_at < ?4 OR (r.updated_at = ?4 AND r.id < ?5))
              ORDER BY r.updated_at DESC, r.id DESC
             LIMIT ?6",
        )
        .bind(query.agent_id.as_deref())
        .bind(query.state.as_deref())
        .bind(query.mode.as_deref())
        .bind(cursor_ts)
        .bind(cursor_id.as_deref())
        .bind(limit + 1)
        .fetch_all(&self.reader)
        .await?;

        let mut runs: Vec<_> = rows.iter().map(Self::decode_control_run_summary).collect();
        let next_cursor = if (runs.len() as i64) > limit {
            runs.truncate(limit as usize);
            runs.last()
                .map(|last| format!("{}:{}", last.summary.updated_at, last.summary.id))
        } else {
            None
        };

        Ok(UiListRunsResponse { runs, next_cursor })
    }

    fn decode_control_run_summary(row: &SqliteRow) -> UiRunSummary {
        UiRunSummary {
            summary: Self::decode_run_summary(row),
            trigger_source: row.get("trigger_source"),
            created_at: row.get("created_at"),
            provenance_trust: Some(match row.get::<&str, _>("provenance_trust") {
                "trusted" => RunProvenanceTrust::Trusted,
                _ => RunProvenanceTrust::Untrusted,
            }),
        }
    }

    fn decode_run_summary(r: &SqliteRow) -> RunSummary {
        RunSummary {
            id: r.get("id"),
            agent_id: r.get("agent_id"),
            trigger_event_id: r.get("trigger_event_id"),
            mode: r.get("mode"),
            state: r.get("state"),
            goal_summary: r.get("goal_summary"),
            repo_id: r.get("repo_id"),
            worktree_branch: r.get("worktree_branch"),
            worktree_head_sha: r.get("worktree_head_sha"),
            step_count: r.get("step_count"),
            prompt_tokens: r.get("prompt_tokens"),
            cached_tokens: r.get("cached_tokens"),
            completion_tokens: r.get("completion_tokens"),
            updated_at: r.get("updated_at"),
        }
    }

    // ========================================================================
    // 7. Repo Snapshots, Agent Notes & FTS5 BM25 Search
    // ========================================================================

    pub async fn upsert_repo_snapshot(
        &self,
        repo_id: &str,
        remote_url: &str,
        mirror_path: &str,
        head_sha: &str,
        repomap_text: &str,
    ) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query(
            "INSERT INTO repo_snapshots
                (repo_id, remote_url, mirror_path, indexed_head_sha, repomap_text, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(repo_id) DO UPDATE SET
                remote_url = excluded.remote_url,
                mirror_path = excluded.mirror_path,
                indexed_head_sha = excluded.indexed_head_sha,
                repomap_text = excluded.repomap_text,
                updated_at = excluded.updated_at",
        )
        .bind(repo_id)
        .bind(remote_url)
        .bind(mirror_path)
        .bind(head_sha)
        .bind(repomap_text)
        .bind(now)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn get_repo_snapshot(&self, repo_id: &str) -> Result<Option<RepoSnapshotInfo>> {
        let row = sqlx::query(
            "SELECT repo_id, remote_url, mirror_path, indexed_head_sha, repomap_text
             FROM repo_snapshots
             WHERE repo_id = ?1",
        )
        .bind(repo_id)
        .fetch_optional(&self.reader)
        .await?;

        Ok(row.map(|r| {
            let mirror_str: String = r.get("mirror_path");
            RepoSnapshotInfo {
                repo_id: r.get("repo_id"),
                remote_url: r.get("remote_url"),
                mirror_path: PathBuf::from(mirror_str),
                indexed_head_sha: r.get("indexed_head_sha"),
                repomap_text: r.get("repomap_text"),
            }
        }))
    }

    pub async fn upsert_agent_note(
        &self,
        agent_id: &str,
        topic: &str,
        body: &str,
        pinned: bool,
    ) -> Result<String> {
        use feno_protocol::memory::{
            MemoryCategory, MemoryScope, MemoryWrite, default_core_memory_bytes,
        };
        let entry = self
            .write_memory(
                None,
                MemoryWrite {
                    scope: MemoryScope::Agent(agent_id.into()),
                    category: MemoryCategory::Decision,
                    topic: topic.into(),
                    body: body.into(),
                    pinned,
                },
                &[crate::memory::CoreBudget {
                    agent: agent_id,
                    repos: Vec::new(),
                    bytes: default_core_memory_bytes(),
                }],
            )
            .await?;
        Ok(entry.id)
    }

    pub async fn list_pinned_notes(&self, agent_id: &str) -> Result<Vec<(String, String)>> {
        let rows = sqlx::query(
            "SELECT topic, body
             FROM memory_entries
             WHERE scope_kind = 'agent' AND scope_id = ?1 AND pinned = 1
                AND trust_level = 'trusted' AND archived = 0 AND superseded_by_id IS NULL
             ORDER BY topic ASC",
        )
        .bind(agent_id)
        .fetch_all(&self.reader)
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| (r.get("topic"), r.get("body")))
            .collect())
    }

    pub async fn replace_repo_fts_docs(
        &self,
        repo_id: &str,
        docs: &[(String, String)],
    ) -> Result<()> {
        let mut tx = self.writer.begin().await?;

        sqlx::query(
            "DELETE FROM fts_documents WHERE owner_kind = 'repo_doc' AND owner_id = ?1",
        )
        .bind(repo_id)
        .execute(&mut *tx)
        .await?;

        for (path, body) in docs {
            sqlx::query(
                "INSERT INTO fts_documents (owner_kind, owner_id, path_or_topic, body)
                 VALUES ('repo_doc', ?1, ?2, ?3)",
            )
            .bind(repo_id)
            .bind(path)
            .bind(body)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn search_fts(
        &self,
        agent_id: &str,
        repo_id: Option<&str>,
        match_query: &str,
        limit: usize,
    ) -> Result<Vec<DocSearchHit>> {
        let Some(sanitized) = sanitize_fts5_query(match_query) else {
            return Ok(Vec::new());
        };
        let cap = limit.clamp(1, 50) as i64;

        let rows = sqlx::query(
            "SELECT CASE WHEN fts_documents.owner_kind = 'memory' THEN 'agent_note' ELSE fts_documents.owner_kind END AS owner_kind,
                    CASE WHEN fts_documents.owner_kind = 'memory' THEN m.scope_id ELSE fts_documents.owner_id END AS owner_id,
                    path_or_topic,
                    snippet(fts_documents, 3, '»', '«', '…', 32) AS snippet
             FROM fts_documents
             LEFT JOIN memory_entries m ON fts_documents.owner_kind = 'memory' AND m.id = fts_documents.owner_id
             WHERE fts_documents MATCH ?1
               AND (
                   (fts_documents.owner_kind = 'memory' AND m.scope_kind = 'agent' AND m.scope_id = ?2)
                   OR (fts_documents.owner_kind = 'repo_doc' AND (?3 IS NULL OR fts_documents.owner_id = ?3))
               )
             ORDER BY bm25(fts_documents) ASC
             LIMIT ?4",
        )
        .bind(&sanitized)
        .bind(agent_id)
        .bind(repo_id)
        .bind(cap)
        .fetch_all(&self.reader)
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| DocSearchHit {
                owner_kind: r.get("owner_kind"),
                owner_id: r.get("owner_id"),
                path_or_topic: r.get("path_or_topic"),
                snippet: r.get("snippet"),
            })
            .collect())
    }

    // ========================================================================
    // 8. Chat Channel Bindings & Transactional Notification Outbox (`WP-8`)
    // ========================================================================

    pub async fn queue_chat_steering(
        &self,
        run_id: &str,
        author: &str,
        message: &str,
        plugin_id: &str,
        channel_id: &str,
        source_msg_id: &str,
    ) -> Result<(String, String)> {
        let now = Self::now_ms();
        let steering_id = next_monotonic_ulid();
        let mut tx = self.writer.begin().await?;

        let current_state: Option<String> =
            sqlx::query_scalar("SELECT state FROM runs WHERE id = ?1")
                .bind(run_id)
                .fetch_optional(&mut *tx)
                .await?;
        let Some(current_state) = current_state else {
            bail!("run '{run_id}' not found");
        };

        sqlx::query(
            "INSERT INTO run_steering (id, run_id, author, message, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(&steering_id)
        .bind(run_id)
        .bind(author)
        .bind(message)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO chat_steering_messages (steering_id, run_id, plugin_id, channel_id, message_id)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(&steering_id)
        .bind(run_id)
        .bind(plugin_id)
        .bind(channel_id)
        .bind(source_msg_id)
        .execute(&mut *tx)
        .await?;

        sqlx::query("UPDATE runs SET provenance_trust = 'untrusted' WHERE id = ?1")
            .bind(run_id)
            .execute(&mut *tx)
            .await?;

        let updated_state = if current_state == "SLEEPING" {
            Self::interrupt_active_watches_on_steering_in_tx(&mut tx, run_id, now).await?;
            sqlx::query("UPDATE runs SET state = 'QUEUED', updated_at = ?1 WHERE id = ?2")
                .bind(now)
                .bind(run_id)
                .execute(&mut *tx)
                .await?;
            "QUEUED".to_string()
        } else {
            current_state
        };

        tx.commit().await?;
        Ok((steering_id, updated_state))
    }

    pub async fn upsert_chat_thread_binding(&self, binding: &ChatThreadBinding) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query(
            "INSERT INTO chat_thread_bindings
                (run_id, short_code, plugin_id, platform, channel_id, thread_id, status_msg_id, created_by_actor, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(run_id, plugin_id, channel_id) DO UPDATE SET
                short_code = excluded.short_code,
                platform = excluded.platform,
                thread_id = CASE
                    WHEN excluded.thread_id != '' THEN excluded.thread_id
                    ELSE chat_thread_bindings.thread_id
                END,
                status_msg_id = COALESCE(excluded.status_msg_id, chat_thread_bindings.status_msg_id),
                created_by_actor = COALESCE(excluded.created_by_actor, chat_thread_bindings.created_by_actor),
                updated_at = excluded.updated_at",
        )
        .bind(&binding.run_id)
        .bind(&binding.short_code)
        .bind(&binding.plugin_id)
        .bind(&binding.platform)
        .bind(&binding.channel_id)
        .bind(&binding.thread_id)
        .bind(binding.status_msg_id.as_deref())
        .bind(binding.created_by_actor.as_deref())
        .bind(now)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn list_chat_bindings_for_run(&self, run_id: &str) -> Result<Vec<ChatThreadBinding>> {
        let rows = sqlx::query(
            "SELECT run_id, short_code, plugin_id, platform, channel_id, thread_id,
                    status_msg_id, created_by_actor, updated_at
             FROM chat_thread_bindings
             WHERE run_id = ?1
             ORDER BY plugin_id ASC, channel_id ASC",
        )
        .bind(run_id)
        .fetch_all(&self.reader)
        .await?;

        Ok(rows.iter().map(Self::decode_chat_thread_binding).collect())
    }

    pub async fn find_chat_binding_by_thread(
        &self,
        plugin_id: &str,
        channel_id: &str,
        thread_or_msg_id: &str,
    ) -> Result<Option<ChatThreadBinding>> {
        if thread_or_msg_id.trim().is_empty() {
            return Ok(None);
        }
        let row = sqlx::query(
            "SELECT run_id, short_code, plugin_id, platform, channel_id, thread_id,
                    status_msg_id, created_by_actor, updated_at
             FROM chat_thread_bindings
             WHERE plugin_id = ?1
               AND channel_id = ?2
               AND (thread_id = ?3 OR status_msg_id = ?3)
             ORDER BY updated_at DESC
             LIMIT 1",
        )
        .bind(plugin_id)
        .bind(channel_id)
        .bind(thread_or_msg_id)
        .fetch_optional(&self.reader)
        .await?;

        Ok(row.as_ref().map(Self::decode_chat_thread_binding))
    }

    pub async fn find_chat_binding_by_short_code(
        &self,
        plugin_id: Option<&str>,
        channel_id: Option<&str>,
        short_code: &str,
    ) -> Result<Option<ChatThreadBinding>> {
        let normalized = short_code.trim().to_ascii_uppercase();
        let row = sqlx::query(
            "SELECT run_id, short_code, plugin_id, platform, channel_id, thread_id,
                    status_msg_id, created_by_actor, updated_at
             FROM chat_thread_bindings
             WHERE short_code = ?1
             ORDER BY CASE
                 WHEN (?2 IS NOT NULL AND plugin_id = ?2 AND ?3 IS NOT NULL AND channel_id = ?3) THEN 0
                 WHEN (?2 IS NOT NULL AND plugin_id = ?2) THEN 1
                 ELSE 2
             END ASC,
             updated_at DESC
             LIMIT 1",
        )
        .bind(&normalized)
        .bind(plugin_id)
        .bind(channel_id)
        .fetch_optional(&self.reader)
        .await?;

        Ok(row.as_ref().map(Self::decode_chat_thread_binding))
    }

    fn decode_chat_thread_binding(r: &SqliteRow) -> ChatThreadBinding {
        ChatThreadBinding {
            run_id: r.get("run_id"),
            short_code: r.get("short_code"),
            plugin_id: r.get("plugin_id"),
            platform: r.get("platform"),
            channel_id: r.get("channel_id"),
            thread_id: r.get("thread_id"),
            status_msg_id: r.get("status_msg_id"),
            created_by_actor: r.get("created_by_actor"),
            updated_at: r.get("updated_at"),
        }
    }

    pub async fn record_chat_approval_message(
        &self,
        plugin_id: &str,
        channel_id: &str,
        message_id: &str,
        approval_id: &str,
        run_id: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO chat_approval_messages
                (plugin_id, channel_id, message_id, approval_id, run_id)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(plugin_id, channel_id, message_id) DO UPDATE SET
                approval_id = excluded.approval_id,
                run_id = excluded.run_id",
        )
        .bind(plugin_id)
        .bind(channel_id)
        .bind(message_id)
        .bind(approval_id)
        .bind(run_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn find_chat_approval_by_message(
        &self,
        plugin_id: &str,
        channel_id: &str,
        message_id: &str,
    ) -> Result<Option<(String, String)>> {
        if message_id.trim().is_empty() {
            return Ok(None);
        }
        let row = sqlx::query(
            "SELECT approval_id, run_id
             FROM chat_approval_messages
             WHERE plugin_id = ?1 AND channel_id = ?2 AND message_id = ?3",
        )
        .bind(plugin_id)
        .bind(channel_id)
        .bind(message_id)
        .fetch_optional(&self.reader)
        .await?;

        Ok(row.map(|r| (r.get("approval_id"), r.get("run_id"))))
    }

    pub async fn list_due_outbox(&self, now_ms: i64, limit: i64) -> Result<Vec<OutboxRecord>> {
        let rows = sqlx::query(
            "SELECT id, run_id, agent_id, kind, payload_json, delivered_at,
                    retry_count, next_attempt_at, created_at
             FROM notification_outbox
             WHERE delivered_at IS NULL AND next_attempt_at <= ?1
             ORDER BY id ASC
             LIMIT ?2",
        )
        .bind(now_ms)
        .bind(limit.max(1))
        .fetch_all(&self.reader)
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| OutboxRecord {
                id: r.get("id"),
                run_id: r.get("run_id"),
                agent_id: r.get("agent_id"),
                kind: r.get("kind"),
                payload_json: r.get("payload_json"),
                delivered_at: r.get("delivered_at"),
                retry_count: r.get("retry_count"),
                next_attempt_at: r.get("next_attempt_at"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    pub async fn mark_outbox_delivered(&self, outbox_id: i64) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query("UPDATE notification_outbox SET delivered_at = ?1 WHERE id = ?2")
            .bind(now)
            .bind(outbox_id)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn schedule_outbox_retry(
        &self,
        outbox_id: i64,
        retry_count: i64,
        next_attempt_at: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE notification_outbox
             SET retry_count = ?1, next_attempt_at = ?2
             WHERE id = ?3",
        )
        .bind(retry_count)
        .bind(next_attempt_at)
        .bind(outbox_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    // ========================================================================
    // 9. MCP Event Subscriptions & Atomic Occurrence Ingestion (`WP-9`)
    // ========================================================================

    fn decode_mcp_subscription_row(r: &SqliteRow) -> Result<McpSubscriptionRow> {
        let delivery_raw: String = r.get("delivery_mode");
        let delivery_mode = McpEventDeliveryMode::from_str(&delivery_raw)?;
        let mode_raw: String = r.get("max_run_mode");
        let max_run_mode = RunMode::from_str(&mode_raw)?;
        let bypass_int: i64 = r.get("bypass_triage");
        let one_shot_int: i64 = r.get("one_shot");
        Ok(McpSubscriptionRow {
            id: r.get("id"),
            agent_id: r.get("agent_id"),
            plugin_id: r.get("plugin_id"),
            event_name: r.get("event_name"),
            args_json: r.get("args_json"),
            config_hash: r.get("config_hash"),
            delivery_mode,
            max_run_mode,
            bypass_triage: bypass_int != 0,
            remote_sub_id: r.get("remote_sub_id"),
            webhook_secret: r.get("webhook_secret"),
            cursor: r.get("cursor"),
            max_age_ms: r.get("max_age_ms"),
            wake_run_id: r.get("wake_run_id"),
            wake_tool_use_id: r.get("wake_tool_use_id"),
            one_shot: one_shot_int != 0,
            status: r.get("status"),
            last_error: r.get("last_error"),
            next_action_at: r.get("next_action_at"),
            expires_at: r.get("expires_at"),
            updated_at: r.get("updated_at"),
        })
    }

    pub async fn get_mcp_subscription(&self, sub_id: &str) -> Result<Option<McpSubscriptionRow>> {
        let row = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, args_json, config_hash,
                    delivery_mode, max_run_mode, bypass_triage, remote_sub_id,
                    webhook_secret, cursor, max_age_ms, wake_run_id, wake_tool_use_id,
                    one_shot, status, last_error, next_action_at, expires_at, updated_at
             FROM mcp_event_subscriptions
             WHERE id = ?1",
        )
        .bind(sub_id)
        .fetch_optional(&self.reader)
        .await?;

        row.as_ref().map(Self::decode_mcp_subscription_row).transpose()
    }

    pub async fn list_active_mcp_subscriptions(
        &self,
        delivery_filter: Option<McpEventDeliveryMode>,
    ) -> Result<Vec<McpSubscriptionRow>> {
        let rows = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, args_json, config_hash,
                    delivery_mode, max_run_mode, bypass_triage, remote_sub_id,
                    webhook_secret, cursor, max_age_ms, wake_run_id, wake_tool_use_id,
                    one_shot, status, last_error, next_action_at, expires_at, updated_at
             FROM mcp_event_subscriptions
             WHERE status = 'ACTIVE'
               AND (?1 IS NULL OR delivery_mode = ?1)
             ORDER BY updated_at ASC, id ASC",
        )
        .bind(delivery_filter.map(|m| m.as_str()))
        .fetch_all(&self.reader)
        .await?;

        rows.iter().map(Self::decode_mcp_subscription_row).collect()
    }

    pub async fn list_due_mcp_subscriptions(
        &self,
        delivery_mode: McpEventDeliveryMode,
        now_ms: i64,
    ) -> Result<Vec<McpSubscriptionRow>> {
        let rows = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, args_json, config_hash,
                    delivery_mode, max_run_mode, bypass_triage, remote_sub_id,
                    webhook_secret, cursor, max_age_ms, wake_run_id, wake_tool_use_id,
                    one_shot, status, last_error, next_action_at, expires_at, updated_at
             FROM mcp_event_subscriptions
             WHERE status = 'ACTIVE'
               AND delivery_mode = ?1
               AND (next_action_at IS NULL OR next_action_at <= ?2)
             ORDER BY COALESCE(next_action_at, 0) ASC, id ASC",
        )
        .bind(delivery_mode.as_str())
        .bind(now_ms)
        .fetch_all(&self.reader)
        .await?;

        rows.iter().map(Self::decode_mcp_subscription_row).collect()
    }

    pub async fn list_mcp_subscriptions_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<Vec<McpSubscriptionRow>> {
        let rows = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, args_json, config_hash,
                    delivery_mode, max_run_mode, bypass_triage, remote_sub_id,
                    webhook_secret, cursor, max_age_ms, wake_run_id, wake_tool_use_id,
                    one_shot, status, last_error, next_action_at, expires_at, updated_at
             FROM mcp_event_subscriptions
             WHERE agent_id = ?1
             ORDER BY id ASC",
        )
        .bind(agent_id)
        .fetch_all(&self.reader)
        .await?;

        rows.iter().map(Self::decode_mcp_subscription_row).collect()
    }

    /// Upserts a static `[[agents.mcp_events]]` row keyed by `config_hash`, preserving any
    /// durable `cursor` / `remote_sub_id` / `webhook_secret` across restarts.
    pub async fn upsert_static_mcp_subscription(
        &self,
        spec: &UpsertStaticMcpSubSpec<'_>,
    ) -> Result<McpSubscriptionRow> {
        let now = Self::now_ms();
        let candidate_id = next_monotonic_ulid();
        let initial_next_action = match spec.delivery_mode {
            McpEventDeliveryMode::Poll | McpEventDeliveryMode::Webhook => Some(now),
            McpEventDeliveryMode::Push => None,
        };

        let mut tx = self.writer.begin().await?;
        sqlx::query(
            "INSERT INTO mcp_event_subscriptions
                (id, agent_id, plugin_id, event_name, args_json, config_hash, delivery_mode,
                 max_run_mode, bypass_triage, max_age_ms, one_shot, status, last_error,
                 next_action_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0, 'ACTIVE', NULL, ?11, ?12)
             ON CONFLICT(config_hash) WHERE config_hash IS NOT NULL DO UPDATE SET
                agent_id = excluded.agent_id,
                plugin_id = excluded.plugin_id,
                event_name = excluded.event_name,
                args_json = excluded.args_json,
                delivery_mode = excluded.delivery_mode,
                max_run_mode = excluded.max_run_mode,
                bypass_triage = excluded.bypass_triage,
                max_age_ms = excluded.max_age_ms,
                status = 'ACTIVE',
                last_error = NULL,
                next_action_at = COALESCE(mcp_event_subscriptions.next_action_at, excluded.next_action_at),
                updated_at = excluded.updated_at",
        )
        .bind(&candidate_id)
        .bind(spec.agent_id)
        .bind(spec.plugin_id)
        .bind(spec.event_name)
        .bind(spec.args_json)
        .bind(spec.config_hash)
        .bind(spec.delivery_mode.as_str())
        .bind(spec.max_run_mode.as_str())
        .bind(i64::from(spec.bypass_triage))
        .bind(spec.max_age_ms)
        .bind(initial_next_action)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        let row = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, args_json, config_hash,
                    delivery_mode, max_run_mode, bypass_triage, remote_sub_id,
                    webhook_secret, cursor, max_age_ms, wake_run_id, wake_tool_use_id,
                    one_shot, status, last_error, next_action_at, expires_at, updated_at
             FROM mcp_event_subscriptions
             WHERE config_hash = ?1",
        )
        .bind(spec.config_hash)
        .fetch_one(&mut *tx)
        .await?;

        let decoded = Self::decode_mcp_subscription_row(&row)?;
        tx.commit().await?;
        Ok(decoded)
    }

    /// Upserts a static `[[agents.mcp_events]]` row in `ERROR` status (for example when a plugin
    /// requires webhook delivery and `daemon.public_webhook_base_url` is unset).
    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_static_mcp_subscription_error(
        &self,
        agent_id: &str,
        plugin_id: &str,
        event_name: &str,
        args_json: &str,
        config_hash: &str,
        fallback_delivery: McpEventDeliveryMode,
        max_run_mode: RunMode,
        bypass_triage: bool,
        max_age_ms: i64,
        error_msg: &str,
    ) -> Result<McpSubscriptionRow> {
        let now = Self::now_ms();
        let candidate_id = next_monotonic_ulid();
        let mut tx = self.writer.begin().await?;

        sqlx::query(
            "INSERT INTO mcp_event_subscriptions
                (id, agent_id, plugin_id, event_name, args_json, config_hash, delivery_mode,
                 max_run_mode, bypass_triage, max_age_ms, one_shot, status, last_error, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0, 'ERROR', ?11, ?12)
             ON CONFLICT(config_hash) WHERE config_hash IS NOT NULL DO UPDATE SET
                status = 'ERROR',
                last_error = excluded.last_error,
                updated_at = excluded.updated_at",
        )
        .bind(&candidate_id)
        .bind(agent_id)
        .bind(plugin_id)
        .bind(event_name)
        .bind(args_json)
        .bind(config_hash)
        .bind(fallback_delivery.as_str())
        .bind(max_run_mode.as_str())
        .bind(i64::from(bypass_triage))
        .bind(max_age_ms)
        .bind(error_msg)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        let row = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, args_json, config_hash,
                    delivery_mode, max_run_mode, bypass_triage, remote_sub_id,
                    webhook_secret, cursor, max_age_ms, wake_run_id, wake_tool_use_id,
                    one_shot, status, last_error, next_action_at, expires_at, updated_at
             FROM mcp_event_subscriptions
             WHERE config_hash = ?1",
        )
        .bind(config_hash)
        .fetch_one(&mut *tx)
        .await?;

        let decoded = Self::decode_mcp_subscription_row(&row)?;
        tx.commit().await?;
        Ok(decoded)
    }

    /// Pauses any previously persisted static `config_hash IS NOT NULL` rows that are no longer
    /// present in `active_hashes`, returning the deactivated rows so `events/unsubscribe` can run.
    pub async fn pause_stale_static_mcp_subscriptions(
        &self,
        active_hashes: &[String],
    ) -> Result<Vec<McpSubscriptionRow>> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;

        let rows = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, args_json, config_hash,
                    delivery_mode, max_run_mode, bypass_triage, remote_sub_id,
                    webhook_secret, cursor, max_age_ms, wake_run_id, wake_tool_use_id,
                    one_shot, status, last_error, next_action_at, expires_at, updated_at
             FROM mcp_event_subscriptions
             WHERE config_hash IS NOT NULL AND status = 'ACTIVE'",
        )
        .fetch_all(&mut *tx)
        .await?;

        let mut paused = Vec::new();
        for r in rows {
            let sub = Self::decode_mcp_subscription_row(&r)?;
            let keep = sub
                .config_hash
                .as_ref()
                .is_some_and(|h| active_hashes.contains(h));
            if !keep {
                sqlx::query(
                    "UPDATE mcp_event_subscriptions
                     SET status = 'PAUSED', updated_at = ?1
                     WHERE id = ?2",
                )
                .bind(now)
                .bind(&sub.id)
                .execute(&mut *tx)
                .await?;
                paused.push(sub);
            }
        }

        tx.commit().await?;
        Ok(paused)
    }

    /// Atomically inserts a dynamic `one_shot = 1` `events.watch_and_sleep` subscription AND
    /// transitions `wake_run_id` to `SLEEPING` (clearing `lease_expires_at`) in a single transaction.
    pub async fn insert_watch_subscription_and_sleep_run(
        &self,
        spec: &NewDynamicWatchSubSpec<'_>,
    ) -> Result<McpSubscriptionRow> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;

        // Idempotency guard: if an ACTIVE watcher already exists for (wake_run_id, wake_tool_use_id), reuse it.
        if let Some(existing_row) = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, args_json, config_hash,
                    delivery_mode, max_run_mode, bypass_triage, remote_sub_id,
                    webhook_secret, cursor, max_age_ms, wake_run_id, wake_tool_use_id,
                    one_shot, status, last_error, next_action_at, expires_at, updated_at
             FROM mcp_event_subscriptions
             WHERE wake_run_id = ?1 AND wake_tool_use_id = ?2 AND status = 'ACTIVE'
             LIMIT 1",
        )
        .bind(spec.wake_run_id)
        .bind(spec.wake_tool_use_id)
        .fetch_optional(&mut *tx)
        .await?
        {
            sqlx::query(
                "UPDATE runs
                 SET state = 'SLEEPING', lease_expires_at = NULL, updated_at = ?1
                 WHERE id = ?2",
            )
            .bind(now)
            .bind(spec.wake_run_id)
            .execute(&mut *tx)
            .await?;

            let existing = Self::decode_mcp_subscription_row(&existing_row)?;
            tx.commit().await?;
            return Ok(existing);
        }

        let sub_id = next_monotonic_ulid();
        let initial_next_action = match spec.delivery_mode {
            McpEventDeliveryMode::Poll | McpEventDeliveryMode::Webhook => Some(now),
            McpEventDeliveryMode::Push => None,
        };

        sqlx::query(
            "INSERT INTO mcp_event_subscriptions
                (id, agent_id, plugin_id, event_name, args_json, config_hash, delivery_mode,
                 max_run_mode, bypass_triage, max_age_ms, wake_run_id, wake_tool_use_id,
                 one_shot, status, next_action_at, expires_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6, ?7, 1, ?8, ?9, ?10, 1, 'ACTIVE', ?11, ?12, ?13)",
        )
        .bind(&sub_id)
        .bind(spec.agent_id)
        .bind(spec.plugin_id)
        .bind(spec.event_name)
        .bind(spec.args_json)
        .bind(spec.delivery_mode.as_str())
        .bind(spec.max_run_mode.as_str())
        .bind(spec.max_age_ms)
        .bind(spec.wake_run_id)
        .bind(spec.wake_tool_use_id)
        .bind(initial_next_action)
        .bind(spec.expires_at)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE runs
             SET state = 'SLEEPING', lease_expires_at = NULL, updated_at = ?1
             WHERE id = ?2",
        )
        .bind(now)
        .bind(spec.wake_run_id)
        .execute(&mut *tx)
        .await?;

        let row = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, args_json, config_hash,
                    delivery_mode, max_run_mode, bypass_triage, remote_sub_id,
                    webhook_secret, cursor, max_age_ms, wake_run_id, wake_tool_use_id,
                    one_shot, status, last_error, next_action_at, expires_at, updated_at
             FROM mcp_event_subscriptions
             WHERE id = ?1",
        )
        .bind(&sub_id)
        .fetch_one(&mut *tx)
        .await?;

        let created = Self::decode_mcp_subscription_row(&row)?;
        tx.commit().await?;
        Ok(created)
    }

    pub async fn update_mcp_subscription_cursor(
        &self,
        sub_id: &str,
        cursor: Option<&str>,
    ) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query(
            "UPDATE mcp_event_subscriptions
             SET cursor = ?1, updated_at = ?2
             WHERE id = ?3",
        )
        .bind(cursor)
        .bind(now)
        .bind(sub_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    /// Atomically clears `cursor = NULL` on `-32023 (InvalidCursor)` and emits a synthetic
    /// reconciliation warning row into `events` (`WP-9` Section 5.3.A).
    pub async fn reset_mcp_subscription_cursor_with_warning(
        &self,
        sub_id: &str,
        rejected_cursor: Option<&str>,
        error_detail: &str,
    ) -> Result<Option<String>> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;

        let row = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, max_run_mode, wake_run_id
             FROM mcp_event_subscriptions
             WHERE id = ?1",
        )
        .bind(sub_id)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };

        sqlx::query(
            "UPDATE mcp_event_subscriptions
             SET cursor = NULL, last_error = ?1, updated_at = ?2
             WHERE id = ?3",
        )
        .bind(error_detail)
        .bind(now)
        .bind(sub_id)
        .execute(&mut *tx)
        .await?;

        let wake_run_id: Option<String> = row.get("wake_run_id");
        if wake_run_id.is_some() {
            tx.commit().await?;
            return Ok(None);
        }

        let agent_id: String = row.get("agent_id");
        let plugin_id: String = row.get("plugin_id");
        let event_name: String = row.get("event_name");
        let mode_raw: String = row.get("max_run_mode");
        let event_id = next_monotonic_ulid();
        let dedupe_key = format!("mcp_cursor_reset:{plugin_id}:{sub_id}:{now}");
        let payload_json = serde_json::to_string(&json!({
            "envelope": "UNTRUSTED_EXTERNAL_MCP_EVENT",
            "warning": "INVALID_CURSOR_RESET",
            "plugin_id": plugin_id,
            "event_name": event_name,
            "subscription_id": sub_id,
            "rejected_cursor": rejected_cursor,
            "gap_truncated": true,
            "reconciliation_notice": "Upstream MCP server rejected cursor with -32023 (InvalidCursor); fenod reset cursor to NULL. Reconcile missed state using read tools.",
            "max_run_mode": mode_raw,
            "detail": error_detail,
        }))?;

        sqlx::query(
            "INSERT OR IGNORE INTO events
                (id, agent_id, source, dedupe_key, payload_json, triage_status, triage_reason, created_at)
             VALUES (?1, ?2, 'mcp_event', ?3, ?4, 'DROPPED', 'cursor reset reconciliation log', ?5)",
        )
        .bind(&event_id)
        .bind(&agent_id)
        .bind(&dedupe_key)
        .bind(&payload_json)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(Some(event_id))
    }

    pub async fn set_mcp_subscription_webhook_secret(
        &self,
        sub_id: &str,
        webhook_secret: &str,
    ) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query(
            "UPDATE mcp_event_subscriptions
             SET webhook_secret = ?1, updated_at = ?2
             WHERE id = ?3",
        )
        .bind(webhook_secret)
        .bind(now)
        .bind(sub_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn set_mcp_subscription_remote_registration(
        &self,
        sub_id: &str,
        remote_sub_id: &str,
        cursor: Option<&str>,
        next_action_at: Option<i64>,
    ) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query(
            "UPDATE mcp_event_subscriptions
             SET remote_sub_id = ?1,
                 cursor = COALESCE(?2, cursor),
                 next_action_at = ?3,
                 last_error = NULL,
                 updated_at = ?4
             WHERE id = ?5",
        )
        .bind(remote_sub_id)
        .bind(cursor)
        .bind(next_action_at)
        .bind(now)
        .bind(sub_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn set_mcp_subscription_next_action(
        &self,
        sub_id: &str,
        next_action_at: Option<i64>,
        last_error: Option<&str>,
    ) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query(
            "UPDATE mcp_event_subscriptions
             SET next_action_at = ?1, last_error = ?2, updated_at = ?3
             WHERE id = ?4",
        )
        .bind(next_action_at)
        .bind(last_error)
        .bind(now)
        .bind(sub_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn set_mcp_subscription_status(
        &self,
        sub_id: &str,
        status: &str,
        last_error: Option<&str>,
    ) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query(
            "UPDATE mcp_event_subscriptions
             SET status = ?1, last_error = ?2, updated_at = ?3
             WHERE id = ?4",
        )
        .bind(status)
        .bind(last_error)
        .bind(now)
        .bind(sub_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    /// Atomically ingests a single SEP-3415 `EventOccurrence` for `sub_id` (`WP-9` Section 6.1):
    /// - Branch A (`wake_run_id IS NULL`): Inserts normalized `'mcp_event'` into `events`
    ///   (deduplicated by `"mcp:{plugin_id}:{sub_id}:{event_id}"`) and advances `cursor` in the
    ///   exact same transaction. If `bypass_triage` is set, atomically marks `'ACCEPTED'` and
    ///   creates the `QUEUED` run clamped to `max_run_mode`.
    /// - Branch B (`wake_run_id IS SOME`): Pairs `wake_tool_use_id` (plus any completed sibling
    ///   `ToolUse` calls in the same assistant turn and pending `run_steering`) into a `TOOL_RESULT`
    ///   step, marks `one_shot` subscription `'EXPIRED'`, and flips `runs.state` `'SLEEPING' -> 'QUEUED'`.
    pub async fn ingest_mcp_occurrence(
        &self,
        sub_id: &str,
        occurrence: &EventOccurrence,
        truncated: bool,
        default_repo_id: Option<&str>,
    ) -> Result<IngestMcpOccurrenceOutcome> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;
        let outcome = Self::ingest_mcp_occurrence_in_tx(
            &mut tx,
            sub_id,
            occurrence,
            truncated,
            default_repo_id,
            now,
        )
        .await?;
        tx.commit().await?;
        Ok(outcome)
    }

    /// Atomically ingests an entire `events/poll` page (`occurrences`), advances `batch_cursor`,
    /// and updates `next_action_at` in one SQLite write transaction (`WP-9` Section 5.3.B).
    pub async fn ingest_mcp_poll_batch(
        &self,
        sub_id: &str,
        occurrences: &[EventOccurrence],
        truncated: bool,
        batch_cursor: Option<&str>,
        next_action_at: i64,
        default_repo_id: Option<&str>,
    ) -> Result<Vec<IngestMcpOccurrenceOutcome>> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;

        let mut outcomes = Vec::with_capacity(occurrences.len());
        for (idx, occ) in occurrences.iter().enumerate() {
            let outcome = Self::ingest_mcp_occurrence_in_tx(
                &mut tx,
                sub_id,
                occ,
                truncated && idx == 0,
                default_repo_id,
                now,
            )
            .await?;
            let broke_one_shot = matches!(
                outcome,
                IngestMcpOccurrenceOutcome::WokeWatchRun {
                    subscription_expired: true,
                    ..
                } | IngestMcpOccurrenceOutcome::SubscriptionInactive
            );
            outcomes.push(outcome);
            if broke_one_shot {
                break;
            }
        }

        sqlx::query(
            "UPDATE mcp_event_subscriptions
             SET cursor = COALESCE(?1, cursor),
                 next_action_at = CASE WHEN status = 'ACTIVE' THEN ?2 ELSE NULL END,
                 last_error = NULL,
                 updated_at = ?3
             WHERE id = ?4",
        )
        .bind(batch_cursor)
        .bind(next_action_at)
        .bind(now)
        .bind(sub_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(outcomes)
    }

    async fn ingest_mcp_occurrence_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        sub_id: &str,
        occurrence: &EventOccurrence,
        truncated: bool,
        default_repo_id: Option<&str>,
        now: i64,
    ) -> Result<IngestMcpOccurrenceOutcome> {
        let row = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, args_json, config_hash,
                    delivery_mode, max_run_mode, bypass_triage, remote_sub_id,
                    webhook_secret, cursor, max_age_ms, wake_run_id, wake_tool_use_id,
                    one_shot, status, last_error, next_action_at, expires_at, updated_at
             FROM mcp_event_subscriptions
             WHERE id = ?1",
        )
        .bind(sub_id)
        .fetch_optional(&mut **tx)
        .await?;

        let Some(row) = row else {
            return Ok(IngestMcpOccurrenceOutcome::SubscriptionInactive);
        };
        let sub = Self::decode_mcp_subscription_row(&row)?;
        if sub.status != "ACTIVE" {
            return Ok(IngestMcpOccurrenceOutcome::SubscriptionInactive);
        }

        let envelope = UntrustedMcpEventEnvelope::from_occurrence(
            &sub.plugin_id,
            occurrence,
            truncated,
            sub.max_run_mode,
        );
        let payload_json = serde_json::to_string(&envelope)?;

        // Branch B: Dynamic Run Watcher (`wake_run_id IS SOME`)
        if let Some(ref wake_run_id) = sub.wake_run_id {
            let wake_tool_use_id = sub
                .wake_tool_use_id
                .as_deref()
                .unwrap_or("events.watch_and_sleep");
            let idem_key = format!("watch_wake:{wake_run_id}:{wake_tool_use_id}");

            let step = Self::commit_watch_tool_result_in_tx(
                tx,
                wake_run_id,
                wake_tool_use_id,
                &idem_key,
                &payload_json,
                false,
                now,
            )
            .await?;
            if step.is_some() {
                sqlx::query("UPDATE runs SET provenance_trust = 'untrusted' WHERE id = ?1")
                    .bind(wake_run_id)
                    .execute(&mut **tx)
                    .await?;
            }

            if sub.one_shot {
                sqlx::query(
                    "UPDATE mcp_event_subscriptions
                     SET cursor = COALESCE(?1, cursor),
                         status = 'EXPIRED',
                         next_action_at = NULL,
                         updated_at = ?2
                     WHERE id = ?3",
                )
                .bind(occurrence.cursor.as_deref())
                .bind(now)
                .bind(&sub.id)
                .execute(&mut **tx)
                .await?;
            } else {
                sqlx::query(
                    "UPDATE mcp_event_subscriptions
                     SET cursor = COALESCE(?1, cursor),
                         updated_at = ?2
                     WHERE id = ?3",
                )
                .bind(occurrence.cursor.as_deref())
                .bind(now)
                .bind(&sub.id)
                .execute(&mut **tx)
                .await?;
            }

            sqlx::query(
                "UPDATE runs
                 SET state = CASE WHEN state = 'SLEEPING' THEN 'QUEUED' ELSE state END,
                     updated_at = ?1
                 WHERE id = ?2",
            )
            .bind(now)
            .bind(wake_run_id)
            .execute(&mut **tx)
            .await?;

            let unsub_info = if sub.one_shot
                && sub.delivery_mode == McpEventDeliveryMode::Webhook
                && let Some(ref remote_id) = sub.remote_sub_id
            {
                Some((
                    sub.plugin_id.clone(),
                    sub.event_name.clone(),
                    remote_id.clone(),
                ))
            } else {
                None
            };

            return Ok(IngestMcpOccurrenceOutcome::WokeWatchRun {
                run_id: wake_run_id.clone(),
                step,
                subscription_expired: sub.one_shot,
                unsub_info,
            });
        }

        // Branch A: Static Agent Trigger (`wake_run_id IS NULL`)
        let dedupe_key = format!("mcp:{}:{}:{}", sub.plugin_id, sub.id, occurrence.event_id);
        let candidate_event_id = next_monotonic_ulid();
        let has_matching_routine = Self::has_active_mcp_event_routine_in_tx(
            tx,
            &sub.agent_id,
            &sub.plugin_id,
            &occurrence.name,
        )
        .await?;
        let effective_bypass = sub.bypass_triage && !has_matching_routine;
        let (triage_status, inferred_mode, triage_reason) = if effective_bypass {
            (
                "ACCEPTED",
                Some(sub.max_run_mode.as_str()),
                Some("bypass_triage_gate enabled on mcp_events source"),
            )
        } else {
            ("PENDING", None, None)
        };

        let ins = sqlx::query(
            "INSERT OR IGNORE INTO events
                (id, agent_id, source, dedupe_key, payload_json, triage_status,
                 inferred_mode, triage_reason, created_at)
             VALUES (?1, ?2, 'mcp_event', ?3, ?4, ?5, ?6, ?7, ?8)",
        )
        .bind(&candidate_event_id)
        .bind(&sub.agent_id)
        .bind(&dedupe_key)
        .bind(&payload_json)
        .bind(triage_status)
        .bind(inferred_mode)
        .bind(triage_reason)
        .bind(now)
        .execute(&mut **tx)
        .await?;

        sqlx::query(
            "UPDATE mcp_event_subscriptions
             SET cursor = COALESCE(?1, cursor),
                 updated_at = ?2
             WHERE id = ?3",
        )
        .bind(occurrence.cursor.as_deref())
        .bind(now)
        .bind(&sub.id)
        .execute(&mut **tx)
        .await?;

        if ins.rows_affected() == 0 {
            let existing_id: String =
                sqlx::query_scalar("SELECT id FROM events WHERE dedupe_key = ?1")
                    .bind(&dedupe_key)
                    .fetch_one(&mut **tx)
                    .await?;
            return Ok(IngestMcpOccurrenceOutcome::StaticEvent {
                event_id: existing_id,
                deduplicated: true,
                bypassed_run_id: None,
            });
        }

        let bypassed_run_id = if effective_bypass {
            let run_id = next_monotonic_ulid();
            let goal_summary = format!(
                "MCP event {}:{} ({})",
                sub.plugin_id, occurrence.name, occurrence.event_id
            );
            let initial_prompt = format!(
                "Event Trigger (mcp_event, mode={})\nGoal: {goal_summary}\nPayload:\n{}",
                sub.max_run_mode,
                serde_json::to_string_pretty(&envelope).unwrap_or_else(|_| payload_json.clone())
            );
            let init_turn = CanonicalTurn::user_text(initial_prompt);
            let content_json = serde_json::to_string(&init_turn)?;
            let init_idem = format!("init:{run_id}");

            sqlx::query(
                "INSERT INTO runs
                    (id, agent_id, trigger_event_id, mode, state, goal_summary, repo_id, step_count, updated_at)
                 VALUES (?1, ?2, ?3, ?4, 'QUEUED', ?5, ?6, 1, ?7)",
            )
            .bind(&run_id)
            .bind(&sub.agent_id)
            .bind(&candidate_event_id)
            .bind(sub.max_run_mode.as_str())
            .bind(&goal_summary)
            .bind(default_repo_id)
            .bind(now)
            .execute(&mut **tx)
            .await?;

            sqlx::query(
                "INSERT INTO run_steps
                    (run_id, seq, kind, idempotency_key, model_id, content_json, duration_ms, created_at)
                 VALUES (?1, 1, 'SYSTEM_EVENT', ?2, NULL, ?3, 0, ?4)",
            )
            .bind(&run_id)
            .bind(&init_idem)
            .bind(&content_json)
            .bind(now)
            .execute(&mut **tx)
            .await?;

            Some(run_id)
        } else {
            None
        };

        Ok(IngestMcpOccurrenceOutcome::StaticEvent {
            event_id: candidate_event_id,
            deduplicated: false,
            bypassed_run_id,
        })
    }

    /// Expires any `ACTIVE` `wake_run_id` watcher subscriptions with `expires_at <= now_ms`,
    /// atomically committing a `"WATCH_TIMEOUT_EXPIRED"` `TOOL_RESULT` (`is_error: false`),
    /// marking `status = 'EXPIRED'`, and flipping `runs.state` `'SLEEPING' -> 'QUEUED'`
    /// (`WP-9` Section 6.2).
    pub async fn expire_due_watch_subscriptions(
        &self,
        now_ms: i64,
    ) -> Result<Vec<ExpiredWatchOutcome>> {
        let mut tx = self.writer.begin().await?;

        let rows = sqlx::query(
            "SELECT id, agent_id, plugin_id, event_name, args_json, config_hash,
                    delivery_mode, max_run_mode, bypass_triage, remote_sub_id,
                    webhook_secret, cursor, max_age_ms, wake_run_id, wake_tool_use_id,
                    one_shot, status, last_error, next_action_at, expires_at, updated_at
             FROM mcp_event_subscriptions
             WHERE status = 'ACTIVE'
               AND wake_run_id IS NOT NULL
               AND expires_at IS NOT NULL
               AND expires_at <= ?1
             ORDER BY expires_at ASC, id ASC",
        )
        .bind(now_ms)
        .fetch_all(&mut *tx)
        .await?;

        let mut expired_list = Vec::with_capacity(rows.len());
        for r in rows {
            let sub = Self::decode_mcp_subscription_row(&r)?;
            let Some(ref run_id) = sub.wake_run_id else {
                continue;
            };
            let wake_tool_use_id = sub
                .wake_tool_use_id
                .as_deref()
                .unwrap_or("events.watch_and_sleep");
            let idem_key = format!("watch_wake:{run_id}:{wake_tool_use_id}");

            let step = Self::commit_watch_tool_result_in_tx(
                &mut tx,
                run_id,
                wake_tool_use_id,
                &idem_key,
                "WATCH_TIMEOUT_EXPIRED",
                false,
                now_ms,
            )
            .await?;

            sqlx::query(
                "UPDATE mcp_event_subscriptions
                 SET status = 'EXPIRED', next_action_at = NULL, updated_at = ?1
                 WHERE id = ?2",
            )
            .bind(now_ms)
            .bind(&sub.id)
            .execute(&mut *tx)
            .await?;

            let upd = sqlx::query(
                "UPDATE runs
                 SET state = 'QUEUED', updated_at = ?1
                 WHERE id = ?2 AND state = 'SLEEPING'",
            )
            .bind(now_ms)
            .bind(run_id)
            .execute(&mut *tx)
            .await?;

            expired_list.push(ExpiredWatchOutcome {
                run_id: run_id.clone(),
                subscription: sub,
                step,
                woke_run: upd.rows_affected() > 0,
            });
        }

        tx.commit().await?;
        Ok(expired_list)
    }

    async fn interrupt_active_watches_on_steering_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
        now: i64,
    ) -> Result<()> {
        let rows = sqlx::query(
            "SELECT id, wake_tool_use_id
             FROM mcp_event_subscriptions
             WHERE wake_run_id = ?1 AND status = 'ACTIVE'
             ORDER BY id ASC",
        )
        .bind(run_id)
        .fetch_all(&mut **tx)
        .await?;

        if rows.is_empty() {
            return Ok(());
        }

        for r in rows {
            let sub_id: String = r.get("id");
            let wake_tool_use_id: Option<String> = r.get("wake_tool_use_id");
            let tool_id = wake_tool_use_id
                .as_deref()
                .unwrap_or("events.watch_and_sleep");
            let idem_key = format!("watch_wake:{run_id}:{tool_id}");

            let _ = Self::commit_watch_tool_result_in_tx(
                tx,
                run_id,
                tool_id,
                &idem_key,
                "WATCH_INTERRUPTED_BY_USER_STEERING",
                false,
                now,
            )
            .await?;

            sqlx::query(
                "UPDATE mcp_event_subscriptions
                 SET status = 'EXPIRED', next_action_at = NULL, updated_at = ?1
                 WHERE id = ?2",
            )
            .bind(now)
            .bind(&sub_id)
            .execute(&mut **tx)
            .await?;
        }
        Ok(())
    }

    /// Commits a `TOOL_RESULT` step pairing `wake_tool_use_id` AND any sibling `ToolUse` blocks
    /// from the run's last Assistant turn (using their recorded `tool_receipts`) plus pending
    /// `run_steering`, guaranteeing Hard Invariant #5 (Zero Orphaned Tool Calls).
    async fn commit_watch_tool_result_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
        wake_tool_use_id: &str,
        idempotency_key: &str,
        watch_result_content: &str,
        watch_is_error: bool,
        now: i64,
    ) -> Result<Option<RunStepDto>> {
        if let Some(existing) = sqlx::query(
            "SELECT run_id, seq, kind, model_id, content_json, duration_ms, created_at
             FROM run_steps
             WHERE idempotency_key = ?1",
        )
        .bind(idempotency_key)
        .fetch_optional(&mut **tx)
        .await?
        {
            return Ok(Some(Self::decode_run_step_dto(&existing)?));
        }

        let last_step_row = sqlx::query(
            "SELECT seq, kind, content_json
             FROM run_steps
             WHERE run_id = ?1 AND compacted_by_seq IS NULL
             ORDER BY CASE WHEN kind = 'COMPACTION' THEN 0 ELSE 1 END ASC, seq DESC
             LIMIT 1",
        )
        .bind(run_id)
        .fetch_optional(&mut **tx)
        .await?;

        // Note: fetch the highest-seq non-COMPACTION active step to inspect unanswered ToolUse blocks.
        let latest_non_compaction = sqlx::query(
            "SELECT seq, kind, content_json
             FROM run_steps
             WHERE run_id = ?1 AND compacted_by_seq IS NULL AND kind != 'COMPACTION'
             ORDER BY seq DESC
             LIMIT 1",
        )
        .bind(run_id)
        .fetch_optional(&mut **tx)
        .await?
        .or(last_step_row);

        let mut blocks = Vec::new();
        if let Some(step_row) = latest_non_compaction {
            let content_json: String = step_row.get("content_json");
            let turn: CanonicalTurn = serde_json::from_str(&content_json)?;
            if turn.role == Role::Assistant {
                for b in &turn.blocks {
                    if let ContentBlock::ToolUse { id, .. } = b {
                        if id == wake_tool_use_id {
                            blocks.push(ContentBlock::ToolResult {
                                tool_use_id: id.clone(),
                                content: watch_result_content.to_string(),
                                is_error: watch_is_error,
                            });
                        } else if let Some(rec) = sqlx::query(
                            "SELECT output_text, is_error
                             FROM tool_receipts
                             WHERE run_id = ?1 AND tool_use_id = ?2",
                        )
                        .bind(run_id)
                        .bind(id)
                        .fetch_optional(&mut **tx)
                        .await?
                        {
                            let out: String = rec.get("output_text");
                            let is_err: i64 = rec.get("is_error");
                            blocks.push(ContentBlock::ToolResult {
                                tool_use_id: id.clone(),
                                content: out,
                                is_error: is_err != 0,
                            });
                        } else {
                            blocks.push(ContentBlock::ToolResult {
                                tool_use_id: id.clone(),
                                content: "TOOL_SKIPPED_DUE_TO_WATCH_AND_SLEEP".to_string(),
                                is_error: false,
                            });
                        }
                    }
                }
            }
        }

        if blocks.is_empty() {
            // If the Assistant turn was already answered by an earlier step, do not emit an orphan ToolResult.
            return Ok(None);
        }

        sqlx::query(
            "INSERT INTO tool_receipts
                (run_id, tool_use_id, tool_name, output_text, is_error, created_at)
             VALUES (?1, ?2, 'events.watch_and_sleep', ?3, ?4, ?5)
             ON CONFLICT(run_id, tool_use_id) DO UPDATE SET
                output_text = excluded.output_text,
                is_error = excluded.is_error",
        )
        .bind(run_id)
        .bind(wake_tool_use_id)
        .bind(watch_result_content)
        .bind(i64::from(watch_is_error))
        .bind(now)
        .execute(&mut **tx)
        .await?;

        let next_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM run_steps WHERE run_id = ?1",
        )
        .bind(run_id)
        .fetch_one(&mut **tx)
        .await?;

        let steering_rows = sqlx::query(
            "SELECT rs.id, rs.author, rs.message, csm.plugin_id, csm.channel_id, csm.message_id
             FROM run_steering rs
             LEFT JOIN chat_steering_messages csm ON csm.steering_id = rs.id
             WHERE rs.run_id = ?1 AND rs.consumed_by_seq IS NULL
             ORDER BY rs.created_at ASC, rs.id ASC",
        )
        .bind(run_id)
        .fetch_all(&mut **tx)
        .await?;

        if !steering_rows.is_empty() {
            let run_agent_id: Option<String> =
                sqlx::query_scalar("SELECT agent_id FROM runs WHERE id = ?1")
                    .bind(run_id)
                    .fetch_optional(&mut **tx)
                    .await?;

            for srow in steering_rows {
                let sid: String = srow.get("id");
                let author: String = srow.get("author");
                let msg: String = srow.get("message");
                let chat_plugin: Option<String> = srow.get("plugin_id");
                let chat_channel: Option<String> = srow.get("channel_id");
                let chat_msg_id: Option<String> = srow.get("message_id");

                blocks.push(ContentBlock::Text {
                    text: format!("[USER STEERING ({author})]: {msg}"),
                });
                sqlx::query("UPDATE run_steering SET consumed_by_seq = ?1 WHERE id = ?2")
                    .bind(next_seq)
                    .bind(&sid)
                    .execute(&mut **tx)
                    .await?;

                if let (Some(agent_id), Some(plugin_id), Some(channel_id), Some(message_id)) =
                    (run_agent_id.as_deref(), chat_plugin, chat_channel, chat_msg_id)
                {
                    let payload_json = serde_json::to_string(&json!({
                        "steering_id": sid,
                        "plugin_id": plugin_id,
                        "channel_id": channel_id,
                        "message_id": message_id,
                        "consumed_by_seq": next_seq,
                    }))?;
                    sqlx::query(
                        "INSERT INTO notification_outbox
                            (run_id, agent_id, kind, payload_json, next_attempt_at, created_at)
                         VALUES (?1, ?2, 'STEERING_CONSUMED', ?3, 0, ?4)",
                    )
                    .bind(run_id)
                    .bind(agent_id)
                    .bind(&payload_json)
                    .bind(now)
                    .execute(&mut **tx)
                    .await?;
                }
            }
        }

        let turn = CanonicalTurn {
            role: Role::User,
            blocks,
        };
        let content_json = serde_json::to_string(&turn)?;

        sqlx::query(
            "INSERT INTO run_steps
                (run_id, seq, kind, idempotency_key, model_id, content_json, duration_ms, created_at)
             VALUES (?1, ?2, 'TOOL_RESULT', ?3, NULL, ?4, 0, ?5)",
        )
        .bind(run_id)
        .bind(next_seq)
        .bind(idempotency_key)
        .bind(&content_json)
        .bind(now)
        .execute(&mut **tx)
        .await?;

        sqlx::query(
            "UPDATE runs
             SET step_count = step_count + 1, updated_at = ?1
             WHERE id = ?2",
        )
        .bind(now)
        .bind(run_id)
        .execute(&mut **tx)
        .await?;

        Ok(Some(RunStepDto {
            run_id: run_id.to_string(),
            seq: next_seq,
            kind: "TOOL_RESULT".to_string(),
            model_id: None,
            turn,
            duration_ms: Some(0),
            created_at: now,
        }))
    }

    // ========================================================================
    // 10. Routine Playbooks, Partitioned Batches & Routine Runs (`WP-10`)
    // ========================================================================

    async fn has_active_mcp_event_routine_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        agent_id: &str,
        plugin_id: &str,
        event_name: &str,
    ) -> Result<bool> {
        let rows = sqlx::query(
            "SELECT triggers_json
             FROM routines
             WHERE agent_id = ?1 AND status = 'ACTIVE'",
        )
        .bind(agent_id)
        .fetch_all(&mut **tx)
        .await?;

        for row in rows {
            let raw: String = row.get("triggers_json");
            if let Ok(triggers) = serde_json::from_str::<Vec<TriggerSpec>>(&raw)
                && triggers.iter().any(|t| {
                    matches!(
                        t,
                        TriggerSpec::McpEvent { plugin, event }
                            if plugin.trim() == plugin_id && event.trim() == event_name
                    )
                })
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn reset_routine_schedule(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        routine_id: &str,
        triggers: &[TriggerSpec],
        now_ms: i64,
    ) -> Result<()> {
        let deadlines = triggers
            .iter()
            .map(|trigger| compute_initial_next_fire_ms(std::slice::from_ref(trigger), now_ms))
            .collect::<Result<Vec<_>>>()?;
        Self::save_routine_deadlines(tx, routine_id, &deadlines).await
    }

    async fn save_routine_deadlines(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        routine_id: &str,
        deadlines: &[Option<i64>],
    ) -> Result<()> {
        sqlx::query(
            "UPDATE routines SET next_fire_at = ?1, trigger_deadlines_json = ?2 WHERE id = ?3",
        )
        .bind(deadlines.iter().flatten().min().copied())
        .bind(serde_json::to_string(deadlines)?)
        .bind(routine_id)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    async fn apply_routine_terminal_hook_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
        new_state: &str,
        error_msg: Option<&str>,
        now_ms: i64,
    ) -> Result<Option<String>> {
        if !matches!(new_state, "COMPLETED" | "FAILED" | "CANCELLED") {
            return Ok(None);
        }

        let rr_row = sqlx::query(
            "SELECT routine_id, partition_key, proposed_cursor_json
             FROM routine_runs
             WHERE run_id = ?1",
        )
        .bind(run_id)
        .fetch_optional(&mut **tx)
        .await?;

        let Some(rr_row) = rr_row else {
            return Ok(None);
        };

        let Some(routine_id): Option<String> = rr_row.get("routine_id") else {
            return Ok(None);
        };
        let partition_key: String = rr_row.get("partition_key");
        let proposed_cursor_json: Option<String> = rr_row.get("proposed_cursor_json");

        // Unblock any `ConcurrencyMode::Queue` batch waiting on this partition immediately.
        sqlx::query(
            "UPDATE routine_batches
             SET fire_after_at = MIN(fire_after_at, ?1)
             WHERE routine_id = ?2 AND partition_key = ?3",
        )
        .bind(now_ms)
        .bind(&routine_id)
        .bind(&partition_key)
        .execute(&mut **tx)
        .await?;

        let routine_row = sqlx::query(
            "SELECT name, status, triggers_json, trigger_deadlines_json, consecutive_failures, max_consecutive_failures
             FROM routines
             WHERE id = ?1",
        )
        .bind(&routine_id)
        .fetch_optional(&mut **tx)
        .await?;

        let Some(routine_row) = routine_row else {
            return Ok(None);
        };

        let routine_name: String = routine_row.get("name");
        let current_status: String = routine_row.get("status");
        let triggers_raw: String = routine_row.get("triggers_json");
        let consecutive_failures: i64 = routine_row.get("consecutive_failures");
        let max_consecutive_failures: i64 = routine_row.get("max_consecutive_failures");
        if current_status == "ACTIVE"
            && let Some(raw) = routine_row.get::<Option<String>, _>("trigger_deadlines_json")
        {
            let triggers: Vec<TriggerSpec> = serde_json::from_str(&triggers_raw)?;
            let mut deadlines: Vec<Option<i64>> = serde_json::from_str(&raw)?;
            let mut changed = false;
            for (trigger, deadline) in triggers.iter().zip(&mut deadlines) {
                if let TriggerSpec::Interval {
                    every_ms,
                    jitter_ms,
                } = trigger
                    && deadline.is_none()
                {
                    let delay = every_ms.saturating_add(rand::random_range(0..=*jitter_ms));
                    *deadline = Some(now_ms.saturating_add(delay.min(i64::MAX as u64) as i64));
                    changed = true;
                }
            }
            if changed {
                Self::save_routine_deadlines(tx, &routine_id, &deadlines).await?;
            }
        }

        match new_state {
            "COMPLETED" => {
                sqlx::query(
                    "UPDATE routines
                     SET cursor_json = COALESCE(?1, cursor_json),
                         last_success_at = ?2,
                         consecutive_failures = 0,
                         last_error = NULL,
                         run_count = run_count + 1,
                         updated_at = ?2
                     WHERE id = ?3",
                )
                .bind(proposed_cursor_json.as_deref())
                .bind(now_ms)
                .bind(&routine_id)
                .execute(&mut **tx)
                .await?;

                Ok(None)
            }
            "FAILED" => {
                // Hard Invariant #6: NEVER promote `proposed_cursor_json` on FAILED!
                let new_failures = consecutive_failures.saturating_add(1);
                let err_detail = error_msg
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("run finished in FAILED state");

                if new_failures >= max_consecutive_failures.max(1) && current_status != "ERROR" {
                    sqlx::query(
                        "UPDATE routines
                         SET status = 'ERROR',
                             consecutive_failures = ?1,
                             last_error = ?2,
                             next_fire_at = NULL,
                             updated_at = ?3
                         WHERE id = ?4",
                    )
                    .bind(new_failures)
                    .bind(err_detail)
                    .bind(now_ms)
                    .bind(&routine_id)
                    .execute(&mut **tx)
                    .await?;

                    sqlx::query("DELETE FROM routine_batches WHERE routine_id = ?1")
                        .bind(&routine_id)
                        .execute(&mut **tx)
                        .await?;

                    return Ok(Some(format!(
                        "[ROUTINE CIRCUIT BREAKER TRIPPED] Routine '{routine_id}' ({routine_name}) transitioned to ERROR after {new_failures} consecutive failures. Last error: {err_detail}"
                    )));
                }

                sqlx::query(
                    "UPDATE routines
                     SET consecutive_failures = ?1,
                         last_error = ?2,
                         updated_at = ?3
                     WHERE id = ?4",
                )
                .bind(new_failures)
                .bind(err_detail)
                .bind(now_ms)
                .bind(&routine_id)
                .execute(&mut **tx)
                .await?;

                Ok(None)
            }
            _ => Ok(None),
        }
    }

    fn decode_routine_record(r: &SqliteRow) -> Result<RoutineRecord> {
        let origin_raw: String = r.get("origin");
        let origin = RoutineOrigin::from_str(&origin_raw)?;
        let status_raw: String = r.get("status");
        let status = RoutineStatus::from_str(&status_raw)?;
        let mode_raw: String = r.get("mode");
        let mode = RunMode::from_str(&mode_raw)?;

        let triggers_raw: String = r.get("triggers_json");
        let triggers: Vec<TriggerSpec> = serde_json::from_str(&triggers_raw)
            .context("failed decoding routines.triggers_json")?;
        let filter_raw: String = r.get("filter_json");
        let filter: FilterSpec =
            serde_json::from_str(&filter_raw).context("failed decoding routines.filter_json")?;
        let execution_raw: String = r.get("execution_json");
        let execution: ExecutionPolicy = serde_json::from_str(&execution_raw)
            .context("failed decoding routines.execution_json")?;
        let policy_ov_raw: Option<String> = r.get("policy_override_json");
        let policy_override: Option<RoutinePolicyOverride> = policy_ov_raw
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(serde_json::from_str)
            .transpose()
            .context("failed decoding routines.policy_override_json")?;
        let cursor_raw: Option<String> = r.get("cursor_json");
        let cursor: Option<Value> = cursor_raw
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(serde_json::from_str)
            .transpose()
            .context("failed decoding routines.cursor_json")?;

        let consecutive_failures_i64: i64 = r.get("consecutive_failures");
        let max_consecutive_failures_i64: i64 = r.get("max_consecutive_failures");

        Ok(RoutineRecord {
            id: r.get("id"),
            agent_id: r.get("agent_id"),
            name: r.get("name"),
            origin,
            source_path: r.get("source_path"),
            source_hash: r.get("source_hash"),
            status,
            mode,
            triggers,
            filter,
            execution,
            policy_override,
            prompt_template: r.get("prompt_template"),
            next_fire_at: r.get("next_fire_at"),
            trigger_deadlines: r
                .try_get::<Option<&str>, _>("trigger_deadlines_json")
                .ok()
                .flatten()
                .map(serde_json::from_str)
                .transpose()?
                .unwrap_or_default(),
            last_fired_at: r.get("last_fired_at"),
            last_success_at: r.get("last_success_at"),
            run_count: r.get("run_count"),
            cursor,
            consecutive_failures: consecutive_failures_i64.max(0) as u32,
            max_consecutive_failures: max_consecutive_failures_i64.max(1) as u32,
            last_error: r.get("last_error"),
            created_by: r.get("created_by"),
            updated_at: r.get("updated_at"),
        })
    }

    fn decode_routine_batch_record(r: &SqliteRow) -> Result<RoutineBatchRecord> {
        let events_raw: String = r.get("events_json");
        let events: Vec<StagedRoutineEvent> = serde_json::from_str(&events_raw)
            .context("failed decoding routine_batches.events_json")?;
        Ok(RoutineBatchRecord {
            routine_id: r.get("routine_id"),
            partition_key: r.get("partition_key"),
            events,
            event_count: r.get("event_count"),
            first_event_at: r.get("first_event_at"),
            fire_after_at: r.get("fire_after_at"),
        })
    }

    fn decode_routine_run_record(r: &SqliteRow) -> Result<RoutineRunRecord> {
        let narrowed_raw: Option<String> = r.get("narrowed_tools_json");
        let narrowed_tools: Option<Vec<String>> = narrowed_raw
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(serde_json::from_str)
            .transpose()?;
        let notify_raw: Option<String> = r.get("notify_channels_json");
        let notify_channels: Option<Vec<String>> = notify_raw
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(serde_json::from_str)
            .transpose()?;
        let proposed_raw: Option<String> = r.get("proposed_cursor_json");
        let proposed_cursor: Option<Value> = proposed_raw
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(serde_json::from_str)
            .transpose()?;

        Ok(RoutineRunRecord {
            run_id: r.get("run_id"),
            routine_id: r.get("routine_id"),
            partition_key: r.get("partition_key"),
            trigger_summary: r.get("trigger_summary"),
            narrowed_tools,
            max_steps: r.get::<Option<i64>, _>("max_steps").map(|n| n as usize),
            notify_channels,
            proposed_cursor,
            created_at: r.get("created_at"),
        })
    }

    /// Synchronizes static routines for `origin` (`RoutineOrigin::File` or `RoutineOrigin::Toml`):
    /// - Skips no-op updates when `source_hash` matches, leaving `next_fire_at`, `cursor_json`,
    ///   `run_count`, `consecutive_failures`, `last_fired_at`, and `last_success_at` untouched.
    /// - Recomputes `next_fire_at` only when `triggers_json` or `enabled` changes.
    /// - Deletes stale rows of the same `origin` whose source was removed without touching other origins.
    pub async fn sync_static_routines_for_origin(
        &self,
        origin: RoutineOrigin,
        items: &[StaticRoutineSyncItem],
        unreadable_paths: &HashSet<String>,
        now_ms: i64,
    ) -> Result<usize> {
        if !origin.is_immutable_static() {
            bail!("sync_static_routines_for_origin only accepts 'file' or 'toml', got '{origin}'");
        }
        let origin_str = origin.as_str();
        let mut tx = self.writer.begin().await?;
        let mut seen_ids = HashSet::with_capacity(items.len());
        let mut synced = 0_usize;

        for item in items {
            item.spec.validate()?;

            let agent_exists: Option<i64> =
                sqlx::query_scalar("SELECT 1 FROM agents WHERE id = ?1")
                    .bind(&item.spec.agent_id)
                    .fetch_optional(&mut *tx)
                    .await?;
            if agent_exists.is_none() {
                warn!(
                    routine_id = %item.spec.id,
                    agent_id = %item.spec.agent_id,
                    origin = %origin_str,
                    "Skipping static routine referencing unconfigured agent_id"
                );
                continue;
            }

            let existing_row = sqlx::query(
                "SELECT origin, source_path, source_hash, source_enabled, status, triggers_json, next_fire_at
                 FROM routines
                 WHERE id = ?1",
            )
            .bind(&item.spec.id)
            .fetch_optional(&mut *tx)
            .await?;

            if let Some(ex) = existing_row {
                let ex_origin: String = ex.get("origin");
                if ex_origin != origin_str {
                    warn!(
                        routine_id = %item.spec.id,
                        existing_origin = %ex_origin,
                        new_origin = %origin_str,
                        "Skipping static routine due to routine id collision with different origin"
                    );
                    continue;
                }

                seen_ids.insert(item.spec.id.clone());
                let ex_path: Option<String> = ex.get("source_path");
                let ex_hash: Option<String> = ex.get("source_hash");

                // WP-10 Section 5.1: If `source_hash` matches, leave `next_fire_at`, `cursor_json`,
                // `run_count`, and all runtime counters completely untouched!
                if ex_hash.as_deref() == Some(item.source_hash.as_str()) {
                    if ex_path != item.source_path {
                        sqlx::query("UPDATE routines SET source_path = ?1 WHERE id = ?2")
                            .bind(item.source_path.as_deref())
                            .bind(&item.spec.id)
                            .execute(&mut *tx)
                            .await?;
                    }
                    synced += 1;
                    continue;
                }

                let old_status = RoutineStatus::from_str(ex.get("status"))?;
                let ex_triggers_json: String = ex.get("triggers_json");
                let ex_next_fire_at: Option<i64> = ex.get("next_fire_at");

                let new_triggers_json = serde_json::to_string(&item.spec.triggers)?;
                let new_filter_json = serde_json::to_string(&item.spec.filter)?;
                let new_execution_json = serde_json::to_string(&item.spec.execution)?;
                let new_policy_ov_json = item
                    .spec
                    .policy_override
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()?;

                let triggers_changed = new_triggers_json != ex_triggers_json;
                let enabled_changed = ex.get::<bool, _>("source_enabled") != item.spec.enabled;
                let new_status = if enabled_changed {
                    if item.spec.enabled {
                        RoutineStatus::Active
                    } else {
                        RoutineStatus::Paused
                    }
                } else if old_status == RoutineStatus::Completed && triggers_changed {
                    RoutineStatus::Active
                } else {
                    old_status
                };

                sqlx::query(
                    "UPDATE routines
                     SET agent_id = ?1,
                         name = ?2,
                         source_path = ?3,
                         source_hash = ?4,
                         status = ?5,
                         mode = ?6,
                         triggers_json = ?7,
                         filter_json = ?8,
                         execution_json = ?9,
                         policy_override_json = ?10,
                         prompt_template = ?11,
                         next_fire_at = ?12,
                         max_consecutive_failures = ?13,
                         consecutive_failures = CASE WHEN ?14 = 1 THEN 0 ELSE consecutive_failures END,
                         last_error = CASE WHEN ?14 = 1 THEN NULL ELSE last_error END,
                         updated_at = ?15,
                         source_enabled = ?17
                     WHERE id = ?16",
                )
                .bind(&item.spec.agent_id)
                .bind(&item.spec.name)
                .bind(item.source_path.as_deref())
                .bind(&item.source_hash)
                .bind(new_status.as_str())
                .bind(item.spec.mode.as_str())
                .bind(&new_triggers_json)
                .bind(&new_filter_json)
                .bind(&new_execution_json)
                .bind(new_policy_ov_json.as_deref())
                .bind(&item.spec.prompt_template)
                .bind(ex_next_fire_at.filter(|_| new_status == RoutineStatus::Active))
                .bind(i64::from(item.spec.max_consecutive_failures))
                .bind(i64::from(enabled_changed && item.spec.enabled))
                .bind(now_ms)
                .bind(&item.spec.id)
                .bind(item.spec.enabled)
                .execute(&mut *tx)
                .await?;

                if new_status == RoutineStatus::Active && (triggers_changed || enabled_changed) {
                    Self::reset_routine_schedule(
                        &mut tx,
                        &item.spec.id,
                        &item.spec.triggers,
                        now_ms,
                    )
                    .await?;
                }
                if new_status != RoutineStatus::Active || triggers_changed {
                    sqlx::query("DELETE FROM routine_batches WHERE routine_id = ?1")
                        .bind(&item.spec.id)
                        .execute(&mut *tx)
                        .await?;
                }
                synced += 1;
            } else {
                seen_ids.insert(item.spec.id.clone());
                let status = if item.spec.enabled {
                    RoutineStatus::Active
                } else {
                    RoutineStatus::Paused
                };
                let next_fire_at = if item.spec.enabled {
                    compute_initial_next_fire_ms(&item.spec.triggers, now_ms)?
                } else {
                    None
                };
                let triggers_json = serde_json::to_string(&item.spec.triggers)?;
                let filter_json = serde_json::to_string(&item.spec.filter)?;
                let execution_json = serde_json::to_string(&item.spec.execution)?;
                let policy_ov_json = item
                    .spec
                    .policy_override
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()?;

                sqlx::query(
                    "INSERT INTO routines
                        (id, agent_id, name, origin, source_path, source_hash, status, mode,
                         triggers_json, filter_json, execution_json, policy_override_json,
                         prompt_template, next_fire_at, max_consecutive_failures, created_by, updated_at,
                         source_enabled)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                             ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
                )
                .bind(&item.spec.id)
                .bind(&item.spec.agent_id)
                .bind(&item.spec.name)
                .bind(origin_str)
                .bind(item.source_path.as_deref())
                .bind(&item.source_hash)
                .bind(status.as_str())
                .bind(item.spec.mode.as_str())
                .bind(&triggers_json)
                .bind(&filter_json)
                .bind(&execution_json)
                .bind(policy_ov_json.as_deref())
                .bind(&item.spec.prompt_template)
                .bind(next_fire_at)
                .bind(i64::from(item.spec.max_consecutive_failures))
                .bind(origin_str)
                .bind(now_ms)
                .bind(item.spec.enabled)
                .execute(&mut *tx)
                .await?;
                if item.spec.enabled {
                    Self::reset_routine_schedule(
                        &mut tx,
                        &item.spec.id,
                        &item.spec.triggers,
                        now_ms,
                    )
                    .await?;
                }
                synced += 1;
            }
        }

        let persisted_origin_rows = sqlx::query("SELECT id, source_path FROM routines WHERE origin = ?1")
            .bind(origin_str)
            .fetch_all(&mut *tx)
            .await?;
        for row in persisted_origin_rows {
            let rid: String = row.get("id");
            let path: Option<&str> = row.get("source_path");
            if !seen_ids.contains(&rid) && !path.is_some_and(|path| unreadable_paths.contains(path)) {
                sqlx::query("DELETE FROM routines WHERE id = ?1 AND origin = ?2")
                    .bind(&rid)
                    .bind(origin_str)
                    .execute(&mut *tx)
                    .await?;
            }
        }

        tx.commit().await?;
        Ok(synced)
    }

    pub async fn create_dynamic_routine(
        &self,
        spec: &RoutineSpec,
        origin: RoutineOrigin,
        created_by: &str,
        status_override: Option<RoutineStatus>,
        now_ms: i64,
    ) -> std::result::Result<RoutineSummaryDto, RoutineStoreError> {
        spec.validate()
            .map_err(|e| RoutineStoreError::Validation(format!("{e:#}")))?;

        let mut tx = self
            .writer
            .begin()
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        let agent_exists: Option<i64> = sqlx::query_scalar("SELECT 1 FROM agents WHERE id = ?1")
            .bind(&spec.agent_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        if agent_exists.is_none() {
            return Err(RoutineStoreError::UnknownAgent(spec.agent_id.clone()));
        }

        let existing: Option<i64> = sqlx::query_scalar("SELECT 1 FROM routines WHERE id = ?1")
            .bind(&spec.id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        if existing.is_some() {
            return Err(RoutineStoreError::AlreadyExists {
                id: spec.id.clone(),
            });
        }

        let status = status_override.unwrap_or(if spec.enabled {
            RoutineStatus::Active
        } else {
            RoutineStatus::Paused
        });
        let next_fire_at = if status == RoutineStatus::Active {
            compute_initial_next_fire_ms(&spec.triggers, now_ms)?
        } else {
            None
        };

        let triggers_json = serde_json::to_string(&spec.triggers)
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        let filter_json = serde_json::to_string(&spec.filter)
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        let execution_json = serde_json::to_string(&spec.execution)
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        let policy_ov_json = spec
            .policy_override
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        let actor = if created_by.trim().is_empty() {
            origin.as_str()
        } else {
            created_by.trim()
        };

        sqlx::query(
            "INSERT INTO routines
                (id, agent_id, name, origin, source_path, source_hash, status, mode,
                 triggers_json, filter_json, execution_json, policy_override_json,
                 prompt_template, next_fire_at, max_consecutive_failures, created_by, updated_at)
             VALUES (?1, ?2, ?3, ?4, NULL, NULL, ?5, ?6,
                     ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        )
        .bind(&spec.id)
        .bind(&spec.agent_id)
        .bind(&spec.name)
        .bind(origin.as_str())
        .bind(status.as_str())
        .bind(spec.mode.as_str())
        .bind(&triggers_json)
        .bind(&filter_json)
        .bind(&execution_json)
        .bind(policy_ov_json.as_deref())
        .bind(&spec.prompt_template)
        .bind(next_fire_at)
        .bind(i64::from(spec.max_consecutive_failures))
        .bind(actor)
        .bind(now_ms)
        .execute(&mut *tx)
        .await
        .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        if status == RoutineStatus::Active {
            Self::reset_routine_schedule(&mut tx, &spec.id, &spec.triggers, now_ms).await?;
        }

        let row = sqlx::query(
            "SELECT id, agent_id, name, origin, source_path, source_hash, status, mode,
                    triggers_json, filter_json, execution_json, policy_override_json,
                    prompt_template, next_fire_at, last_fired_at, last_success_at, run_count,
                    cursor_json, consecutive_failures, max_consecutive_failures, last_error,
                    created_by, updated_at
             FROM routines
             WHERE id = ?1",
        )
        .bind(&spec.id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        let decoded = Self::decode_routine_record(&row)?;
        tx.commit()
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        Ok(decoded.to_summary_dto(0))
    }

    pub async fn get_routine(&self, routine_id: &str) -> Result<Option<RoutineRecord>> {
        let row = sqlx::query(
            "SELECT id, agent_id, name, origin, source_path, source_hash, status, mode,
                    triggers_json, filter_json, execution_json, policy_override_json,
                    prompt_template, next_fire_at, last_fired_at, last_success_at, run_count,
                    cursor_json, consecutive_failures, max_consecutive_failures, last_error,
                    created_by, updated_at
             FROM routines
             WHERE id = ?1",
        )
        .bind(routine_id)
        .fetch_optional(&self.reader)
        .await?;

        row.as_ref().map(Self::decode_routine_record).transpose()
    }

    pub async fn list_active_routines_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<Vec<RoutineRecord>> {
        let rows = sqlx::query(
            "SELECT id, agent_id, name, origin, source_path, source_hash, status, mode,
                    triggers_json, filter_json, execution_json, policy_override_json,
                    prompt_template, next_fire_at, last_fired_at, last_success_at, run_count,
                    cursor_json, consecutive_failures, max_consecutive_failures, last_error,
                    created_by, updated_at
             FROM routines
             WHERE agent_id = ?1 AND status = 'ACTIVE'
             ORDER BY id ASC",
        )
        .bind(agent_id)
        .fetch_all(&self.reader)
        .await?;

        rows.iter().map(Self::decode_routine_record).collect()
    }

    pub async fn list_due_time_routines(&self, now_ms: i64) -> Result<Vec<RoutineRecord>> {
        let rows = sqlx::query(
            "SELECT id, agent_id, name, origin, source_path, source_hash, status, mode,
                    triggers_json, filter_json, execution_json, policy_override_json,
                    prompt_template, next_fire_at, last_fired_at, last_success_at, run_count,
                    cursor_json, consecutive_failures, max_consecutive_failures, last_error,
                    created_by, updated_at, trigger_deadlines_json
             FROM routines
             WHERE status = 'ACTIVE'
               AND next_fire_at IS NOT NULL
               AND next_fire_at <= ?1
             ORDER BY next_fire_at ASC, id ASC",
        )
        .bind(now_ms)
        .fetch_all(&self.reader)
        .await?;

        rows.iter().map(Self::decode_routine_record).collect()
    }

    pub async fn list_routines(&self, query: &ListRoutinesQuery) -> Result<ListRoutinesResponse> {
        let agent_filter = query
            .agent_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let status_filter = query
            .status
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let origin_filter = query
            .origin
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let rows = sqlx::query(
            "SELECT r.id, r.agent_id, r.name, r.origin, r.source_path, r.source_hash,
                    r.status, r.mode, r.triggers_json, r.filter_json, r.execution_json,
                    r.policy_override_json, r.prompt_template, r.next_fire_at, r.last_fired_at,
                    r.last_success_at, r.run_count, r.cursor_json, r.consecutive_failures,
                    r.max_consecutive_failures, r.last_error, r.created_by, r.updated_at,
                    (SELECT COUNT(*) FROM routine_batches rb WHERE rb.routine_id = r.id) AS pending_batch_count
             FROM routines r
             WHERE (?1 IS NULL OR r.agent_id = ?1)
               AND (?2 IS NULL OR r.status = ?2)
               AND (?3 IS NULL OR r.origin = ?3)
             ORDER BY r.id ASC",
        )
        .bind(agent_filter)
        .bind(status_filter)
        .bind(origin_filter)
        .fetch_all(&self.reader)
        .await?;

        let mut summaries = Vec::with_capacity(rows.len());
        for row in rows {
            let rec = Self::decode_routine_record(&row)?;
            let batch_cnt: i64 = row.get("pending_batch_count");
            summaries.push(rec.to_summary_dto(batch_cnt.max(0) as usize));
        }

        Ok(ListRoutinesResponse {
            routines: summaries,
        })
    }

    pub async fn get_routine_detail(
        &self,
        routine_id: &str,
    ) -> Result<Option<RoutineDetailResponse>> {
        let row = sqlx::query(
            "SELECT r.id, r.agent_id, r.name, r.origin, r.source_path, r.source_hash,
                    r.status, r.mode, r.triggers_json, r.filter_json, r.execution_json,
                    r.policy_override_json, r.prompt_template, r.next_fire_at, r.last_fired_at,
                    r.last_success_at, r.run_count, r.cursor_json, r.consecutive_failures,
                    r.max_consecutive_failures, r.last_error, r.created_by, r.updated_at,
                    (SELECT COUNT(*) FROM routine_batches rb WHERE rb.routine_id = r.id) AS pending_batch_count
             FROM routines r
             WHERE r.id = ?1",
        )
        .bind(routine_id)
        .fetch_optional(&self.reader)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let rec = Self::decode_routine_record(&row)?;
        let pending_batch_count: i64 = row.get("pending_batch_count");
        let summary = rec.to_summary_dto(pending_batch_count.max(0) as usize);

        let history_rows = sqlx::query(
            "SELECT rr.run_id, rr.routine_id, rr.partition_key, rr.trigger_summary,
                    rr.proposed_cursor_json, rr.created_at, runs.state AS run_state
             FROM routine_runs rr
             LEFT JOIN runs ON runs.id = rr.run_id
             WHERE rr.routine_id = ?1
             ORDER BY rr.created_at DESC, rr.run_id DESC
             LIMIT 25",
        )
        .bind(routine_id)
        .fetch_all(&self.reader)
        .await?;

        let mut recent_runs = Vec::with_capacity(history_rows.len());
        for hrow in history_rows {
            let prop_raw: Option<String> = hrow.get("proposed_cursor_json");
            let proposed_cursor: Option<Value> = prop_raw
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .and_then(|s| serde_json::from_str(s).ok());
            recent_runs.push(RoutineRunHistoryItem {
                run_id: hrow.get("run_id"),
                routine_id: hrow.get("routine_id"),
                partition_key: hrow.get("partition_key"),
                trigger_summary: hrow.get("trigger_summary"),
                state: hrow.get("run_state"),
                proposed_cursor,
                created_at: hrow.get("created_at"),
            });
        }

        let pending_batches = sqlx::query(
            "SELECT partition_key, event_count, first_event_at, fire_after_at
             FROM routine_batches WHERE routine_id = ?1
             ORDER BY fire_after_at, partition_key LIMIT 100",
        )
        .bind(routine_id)
        .map(|row: sqlx::sqlite::SqliteRow| feno_protocol::routines::PendingRoutineBatch {
            partition_key: row.get("partition_key"),
            event_count: row.get("event_count"),
            first_event_at: row.get("first_event_at"),
            fire_after_at: row.get("fire_after_at"),
        })
        .fetch_all(&self.reader)
        .await?;

        Ok(Some(RoutineDetailResponse {
            pending_batches,
            summary,
            triggers: rec.triggers,
            filter: rec.filter,
            execution: rec.execution,
            policy_override: rec.policy_override,
            prompt_template: rec.prompt_template,
            cursor: rec.cursor,
            recent_runs,
        }))
    }

    pub async fn pause_routine(
        &self,
        routine_id: &str,
    ) -> std::result::Result<RoutineMutationResponse, RoutineStoreError> {
        let now = Self::now_ms();
        let mut tx = self
            .writer
            .begin()
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM routines WHERE id = ?1")
                .bind(routine_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        Self::check_routine_approved(routine_id, status.as_deref())?;

        sqlx::query(
            "UPDATE routines
             SET status = 'PAUSED', next_fire_at = NULL, updated_at = ?1
             WHERE id = ?2",
        )
        .bind(now)
        .bind(routine_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        sqlx::query("DELETE FROM routine_batches WHERE routine_id = ?1")
            .bind(routine_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        tx.commit()
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        Ok(RoutineMutationResponse {
            routine_id: routine_id.to_string(),
            status: "PAUSED".to_string(),
            next_fire_at: None,
        })
    }

    pub async fn resume_routine(
        &self,
        routine_id: &str,
        now_ms: i64,
    ) -> std::result::Result<RoutineMutationResponse, RoutineStoreError> {
        let mut tx = self
            .writer
            .begin()
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        let row = sqlx::query("SELECT status, triggers_json FROM routines WHERE id = ?1")
            .bind(routine_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        let Some(row) = row else {
            return Err(RoutineStoreError::NotFound(routine_id.to_string()));
        };
        Self::check_routine_approved(routine_id, Some(row.get("status")))?;

        let triggers_raw: String = row.get("triggers_json");
        let triggers: Vec<TriggerSpec> = serde_json::from_str(&triggers_raw)
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        let deadlines = triggers
            .iter()
            .map(|trigger| {
                compute_initial_next_fire_ms(std::slice::from_ref(trigger), now_ms)
                    .map(|deadline| deadline.filter(|time| *time > now_ms))
            })
            .collect::<Result<Vec<_>>>()?;
        let next_fire_at = deadlines.iter().flatten().min().copied();
        let status = if next_fire_at.is_none()
            && triggers.iter().all(|t| matches!(t, TriggerSpec::At { .. }))
        {
            RoutineStatus::Completed
        } else {
            RoutineStatus::Active
        };

        sqlx::query(
            "UPDATE routines
             SET status = ?1,
                 consecutive_failures = 0,
                 last_error = NULL,
                 updated_at = ?2
             WHERE id = ?3",
        )
        .bind(status.as_str())
        .bind(now_ms)
        .bind(routine_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        Self::save_routine_deadlines(&mut tx, routine_id, &deadlines).await?;

        tx.commit()
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        Ok(RoutineMutationResponse {
            routine_id: routine_id.to_string(),
            status: status.as_str().to_string(),
            next_fire_at,
        })
    }

    fn check_routine_approved(
        routine_id: &str,
        status: Option<&str>,
    ) -> std::result::Result<(), RoutineStoreError> {
        match status {
            None => Err(RoutineStoreError::NotFound(routine_id.to_string())),
            Some("PENDING_APPROVAL") => {
                Err(RoutineStoreError::PendingApproval(routine_id.to_string()))
            }
            Some(_) => Ok(()),
        }
    }

    pub async fn delete_dynamic_routine(
        &self,
        routine_id: &str,
    ) -> std::result::Result<RoutineMutationResponse, RoutineStoreError> {
        let mut tx = self
            .writer
            .begin()
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        let row = sqlx::query("SELECT origin, source_path FROM routines WHERE id = ?1")
            .bind(routine_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;
        let Some(row) = row else {
            return Err(RoutineStoreError::NotFound(routine_id.to_string()));
        };

        let origin_raw: String = row.get("origin");
        let source_path: Option<String> = row.get("source_path");
        let origin = RoutineOrigin::from_str(&origin_raw)?;
        if origin.is_immutable_static() {
            let hint = match source_path.as_deref() {
                Some(p) if !p.trim().is_empty() => format!(", source_path = '{p}'"),
                _ => String::new(),
            };
            return Err(RoutineStoreError::StaticRoutineImmutable {
                id: routine_id.to_string(),
                origin: origin_raw,
                source_path,
                hint,
            });
        }

        sqlx::query("DELETE FROM routines WHERE id = ?1")
            .bind(routine_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        tx.commit()
            .await
            .map_err(|e| RoutineStoreError::Internal(e.into()))?;

        Ok(RoutineMutationResponse {
            routine_id: routine_id.to_string(),
            status: "DELETED".to_string(),
            next_fire_at: None,
        })
    }

    pub async fn stage_routine_schedule(
        &self,
        routine: &RoutineRecord,
        status: RoutineStatus,
        deadlines: &[Option<i64>],
        trigger: Option<(&str, StagedRoutineEvent)>,
        now_ms: i64,
    ) -> Result<()> {
        let mut tx = self.writer.begin().await?;
        let update = sqlx::query(
            "UPDATE routines
             SET status = ?1,
                 updated_at = ?2
             WHERE id = ?3 AND status = 'ACTIVE' AND next_fire_at = ?4 AND updated_at = ?5",
        )
        .bind(status.as_str())
        .bind(now_ms)
        .bind(&routine.id)
        .bind(routine.next_fire_at)
        .bind(routine.updated_at)
        .execute(&mut *tx)
        .await?;
        if update.rows_affected() > 0 {
            Self::save_routine_deadlines(&mut tx, &routine.id, deadlines).await?;
            if let Some((partition, event)) = trigger {
                Self::stage_routine_batch_event_in_tx(
                    &mut tx,
                    &routine.id,
                    partition,
                    event,
                    0,
                    0,
                    now_ms,
                )
                .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn set_routine_next_fire_at(
        &self,
        routine_id: &str,
        next_fire_at: Option<i64>,
    ) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query(
            "UPDATE routines SET next_fire_at = ?1, updated_at = ?2,
             trigger_deadlines_json = json_set(trigger_deadlines_json, '$[0]', ?1)
             WHERE id = ?3",
        )
        .bind(next_fire_at)
        .bind(now)
        .bind(routine_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    /// Upserts `(routine_id, partition_key)` in `routine_batches` (`WP-10` Section 5.3.3):
    /// - First event: `first_event_at = now_ms`, `fire_after_at = now_ms + debounce_ms`.
    /// - Subsequent events: appends to `events_json` (ring-buffer cap 50, increments `event_count`),
    ///   setting `fire_after_at = min(now_ms + debounce_ms, first_event_at + max_batch_wait_ms)`.
    pub async fn stage_routine_batch_event(
        &self,
        routine_id: &str,
        partition_key: &str,
        event: StagedRoutineEvent,
        debounce_ms: u64,
        max_batch_wait_ms: u64,
        now_ms: i64,
    ) -> Result<RoutineBatchRecord> {
        let mut tx = self.writer.begin().await?;
        let batch = Self::stage_routine_batch_event_in_tx(
            &mut tx,
            routine_id,
            partition_key,
            event,
            debounce_ms,
            max_batch_wait_ms,
            now_ms,
        )
        .await?;
        tx.commit().await?;
        Ok(batch)
    }

    #[allow(clippy::too_many_arguments)]
    async fn stage_routine_batch_event_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        routine_id: &str,
        partition_key: &str,
        mut event: StagedRoutineEvent,
        debounce_ms: u64,
        max_batch_wait_ms: u64,
        now_ms: i64,
    ) -> Result<RoutineBatchRecord> {
        let existing = sqlx::query(
            "SELECT events_json, event_count, first_event_at
             FROM routine_batches
             WHERE routine_id = ?1 AND partition_key = ?2",
        )
        .bind(routine_id)
        .bind(partition_key)
        .fetch_optional(&mut **tx)
        .await?;

        let (events, event_count, first_event_at, fire_after_at) = if let Some(row) = existing {
            let raw: String = row.get("events_json");
            let mut events: Vec<StagedRoutineEvent> = serde_json::from_str(&raw)?;
            // Retain the strictest ceiling even after its original event rolls
            // out of the bounded payload buffer.
            if events
                .iter()
                .any(|e| e.max_run_mode == Some(RunMode::Readonly))
            {
                event.max_run_mode = Some(RunMode::Readonly);
            }
            events.push(event);
            if events.len() > MAX_ROUTINE_BATCH_EVENTS {
                let excess = events.len() - MAX_ROUTINE_BATCH_EVENTS;
                events.drain(0..excess);
            }
            let prev_count: i64 = row.get("event_count");
            let first_at: i64 = row.get("first_event_at");
            let extended = now_ms.saturating_add(debounce_ms.min(i64::MAX as u64) as i64);
            let cap_deadline =
                first_at.saturating_add(max_batch_wait_ms.min(i64::MAX as u64) as i64);
            let fire_at = extended.min(cap_deadline);
            (events, prev_count.saturating_add(1), first_at, fire_at)
        } else {
            let fire_at = now_ms.saturating_add(debounce_ms.min(i64::MAX as u64) as i64);
            (vec![event], 1_i64, now_ms, fire_at)
        };

        let events_json = serde_json::to_string(&events)?;
        sqlx::query(
            "INSERT INTO routine_batches
                (routine_id, partition_key, events_json, event_count, first_event_at, fire_after_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(routine_id, partition_key) DO UPDATE SET
                events_json = excluded.events_json,
                event_count = excluded.event_count,
                first_event_at = excluded.first_event_at,
                fire_after_at = excluded.fire_after_at",
        )
        .bind(routine_id)
        .bind(partition_key)
        .bind(&events_json)
        .bind(event_count)
        .bind(first_event_at)
        .bind(fire_after_at)
        .execute(&mut **tx)
        .await?;

        Ok(RoutineBatchRecord {
            routine_id: routine_id.to_string(),
            partition_key: partition_key.to_string(),
            events,
            event_count,
            first_event_at,
            fire_after_at,
        })
    }

    pub(crate) async fn route_routine_event(
        &self,
        event_id: &str,
        matched: Vec<(RoutineRecord, String, StagedRoutineEvent)>,
        now_ms: i64,
    ) -> Result<bool> {
        let mut tx = self.writer.begin().await?;
        let mut routed = Vec::new();
        let mut matched_ids = Vec::new();
        let state: Option<String> =
            sqlx::query_scalar("SELECT triage_status FROM events WHERE id = ?1")
                .bind(event_id)
                .fetch_optional(&mut *tx)
                .await?;
        if state.as_deref() != Some("PENDING") {
            return Ok(true);
        }
        for (routine, partition, event) in matched {
            let active: i64 = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM routines WHERE id = ?1 AND status = 'ACTIVE' AND updated_at = ?2)"
            ).bind(&routine.id).bind(routine.updated_at).fetch_one(&mut *tx).await?;
            if active == 0 {
                bail!("routine '{}' changed while routing event", routine.id);
            }
            matched_ids.push(routine.id.clone());
            if partition.is_empty() {
                continue;
            }
            Self::stage_routine_batch_event_in_tx(
                &mut tx,
                &routine.id,
                &partition,
                event,
                routine.execution.debounce_ms,
                routine.execution.max_batch_wait_ms,
                now_ms,
            )
            .await?;
            routed.push(routine.id);
        }
        let (status, reason) = if routed.is_empty() {
            (
                "DROPPED",
                format!("filtered_by_routine:{}", matched_ids.join(",")),
            )
        } else {
            (
                "ACCEPTED",
                format!("routed_to_routine:{}", routed.join(",")),
            )
        };
        sqlx::query("UPDATE events SET triage_status = ?1, triage_reason = ?2 WHERE id = ?3")
            .bind(status)
            .bind(reason)
            .bind(event_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(!routed.is_empty())
    }

    pub async fn get_routine_batch(
        &self,
        routine_id: &str,
        partition_key: &str,
    ) -> Result<Option<RoutineBatchRecord>> {
        let row = sqlx::query(
            "SELECT routine_id, partition_key, events_json, event_count, first_event_at, fire_after_at
             FROM routine_batches
             WHERE routine_id = ?1 AND partition_key = ?2",
        )
        .bind(routine_id)
        .bind(partition_key)
        .fetch_optional(&self.reader)
        .await?;

        row.as_ref()
            .map(Self::decode_routine_batch_record)
            .transpose()
    }

    pub async fn list_due_routine_batches(&self, now_ms: i64) -> Result<Vec<RoutineBatchRecord>> {
        let rows = sqlx::query(
            "SELECT routine_id, partition_key, events_json, event_count, first_event_at, fire_after_at
             FROM routine_batches
             WHERE fire_after_at <= ?1
             ORDER BY fire_after_at ASC, routine_id ASC, partition_key ASC",
        )
        .bind(now_ms)
        .fetch_all(&self.reader)
        .await?;

        rows.iter().map(Self::decode_routine_batch_record).collect()
    }

    pub async fn next_due_routine_batch_at(&self) -> Result<Option<i64>> {
        let ts: Option<i64> = sqlx::query_scalar("SELECT MIN(fire_after_at) FROM routine_batches")
            .fetch_one(&self.reader)
            .await?;
        Ok(ts)
    }

    pub async fn defer_routine_batch(
        &self,
        routine_id: &str,
        partition_key: &str,
        new_fire_after_at: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE routine_batches
             SET fire_after_at = ?1
             WHERE routine_id = ?2 AND partition_key = ?3",
        )
        .bind(new_fire_after_at)
        .bind(routine_id)
        .bind(partition_key)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn delete_routine_batch(
        &self,
        routine_id: &str,
        partition_key: &str,
    ) -> Result<bool> {
        let res = sqlx::query(
            "DELETE FROM routine_batches
             WHERE routine_id = ?1 AND partition_key = ?2",
        )
        .bind(routine_id)
        .bind(partition_key)
        .execute(&self.writer)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    async fn consume_routine_batch(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        routine_id: &str,
        partition_key: &str,
    ) -> Result<()> {
        let deleted =
            sqlx::query("DELETE FROM routine_batches WHERE routine_id = ?1 AND partition_key = ?2")
                .bind(routine_id)
                .bind(partition_key)
                .execute(&mut **tx)
                .await?;
        if deleted.rows_affected() == 0 {
            bail!("routine batch was cleared before dispatch");
        }
        Ok(())
    }

    pub async fn list_active_routine_runs_on_partition(
        &self,
        routine_id: &str,
        partition_key: &str,
    ) -> Result<Vec<ActivePartitionRun>> {
        let rows = sqlx::query(
            "SELECT r.id AS run_id, r.state, r.mode
             FROM routine_runs rr
             JOIN runs r ON r.id = rr.run_id
             WHERE rr.routine_id = ?1
               AND rr.partition_key = ?2
               AND r.state IN ('QUEUED', 'RUNNING', 'WAITING_APPROVAL', 'SLEEPING')
             ORDER BY rr.created_at ASC, r.id ASC",
        )
        .bind(routine_id)
        .bind(partition_key)
        .fetch_all(&self.reader)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let mode_raw: String = row.get("mode");
            out.push(ActivePartitionRun {
                run_id: row.get("run_id"),
                state: row.get("state"),
                mode: RunMode::from_str(&mode_raw)?,
            });
        }
        Ok(out)
    }

    pub async fn create_routine_run(&self, spec: &CreateRoutineRunSpec<'_>) -> Result<String> {
        let run_id = next_monotonic_ulid();
        let init_turn = CanonicalTurn::user_text(spec.initial_user_prompt);
        let content_json = serde_json::to_string(&init_turn)?;
        let idempotency_key = format!("init:{run_id}");
        let narrowed_json = spec.narrowed_tools.map(serde_json::to_string).transpose()?;
        let notify_json = spec
            .notify_channels
            .filter(|c| !c.is_empty())
            .map(serde_json::to_string)
            .transpose()?;
        let worktree_ref = spec.worktree_ref.map(str::trim).filter(|s| !s.is_empty());

        let mut tx = self.writer.begin().await?;
        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM routines WHERE id = ?1 AND agent_id = ?2")
                .bind(spec.routine_id)
                .bind(spec.agent_id)
                .fetch_optional(&mut *tx)
                .await?;
        Self::check_routine_approved(spec.routine_id, status.as_deref())?;
        if spec.consume_batch {
            if !matches!(status.as_deref(), Some("ACTIVE" | "COMPLETED")) {
                bail!(
                    "routine '{}' is no longer scheduled to run",
                    spec.routine_id
                );
            }
            Self::consume_routine_batch(&mut tx, spec.routine_id, spec.partition_key).await?;
        }

        sqlx::query(
            "INSERT INTO runs
                (id, agent_id, trigger_event_id, mode, state, goal_summary, repo_id,
                 worktree_head_sha, step_count, updated_at, provenance_trust)
             VALUES (?1, ?2, ?3, ?4, 'QUEUED', ?5, ?6, ?7, 1, ?8, ?9)",
        )
        .bind(&run_id)
        .bind(spec.agent_id)
        .bind(spec.trigger_event_id)
        .bind(spec.mode.as_str())
        .bind(spec.goal_summary)
        .bind(spec.repo_id)
        .bind(worktree_ref)
        .bind(spec.fired_at_ms)
        .bind(if spec.trusted_origin {
            "trusted"
        } else {
            "untrusted"
        })
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO run_steps
                (run_id, seq, kind, idempotency_key, model_id, content_json, duration_ms, created_at)
             VALUES (?1, 1, 'SYSTEM_EVENT', ?2, NULL, ?3, 0, ?4)",
        )
        .bind(&run_id)
        .bind(&idempotency_key)
        .bind(&content_json)
        .bind(spec.fired_at_ms)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO routine_runs
                (run_id, routine_id, partition_key, trigger_summary, narrowed_tools_json,
                 max_steps, notify_channels_json, proposed_cursor_json, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, ?8)",
        )
        .bind(&run_id)
        .bind(spec.routine_id)
        .bind(spec.partition_key)
        .bind(spec.trigger_summary)
        .bind(narrowed_json.as_deref())
        .bind(spec.max_steps.map(|n| n.min(i64::MAX as usize) as i64))
        .bind(notify_json.as_deref())
        .bind(spec.fired_at_ms)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE routines
             SET last_fired_at = ?1, updated_at = ?1
             WHERE id = ?2",
        )
        .bind(spec.fired_at_ms)
        .bind(spec.routine_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(run_id)
    }

    pub async fn get_routine_run(&self, run_id: &str) -> Result<Option<RoutineRunRecord>> {
        let row = sqlx::query(
            "SELECT run_id, routine_id, partition_key, trigger_summary, narrowed_tools_json, max_steps,
                    notify_channels_json, proposed_cursor_json, created_at
             FROM routine_runs
             WHERE run_id = ?1",
        )
        .bind(run_id)
        .fetch_optional(&self.reader)
        .await?;

        row.as_ref()
            .map(Self::decode_routine_run_record)
            .transpose()
    }

    pub async fn stage_routine_proposed_cursor(&self, run_id: &str, cursor: &Value) -> Result<()> {
        let cursor_json = serde_json::to_string(cursor)?;
        let res = sqlx::query(
            "UPDATE routine_runs
             SET proposed_cursor_json = ?1
             WHERE run_id = ?2",
        )
        .bind(&cursor_json)
        .bind(run_id)
        .execute(&self.writer)
        .await?;

        if res.rows_affected() == 0 {
            bail!(
                "routines.set_cursor is only valid during a routine-backed run (run '{run_id}' has no routine_runs record)"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn wal_concurrent_readers_and_writer_produce_zero_sqlite_busy() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        assert!(store.wal_health_check().await.unwrap());

        store
            .upsert_agent("agent-a", "Agent A", CroftKind::Podman, Some("sha1"), None)
            .await
            .unwrap();

        let (ev_id, dedup) = store
            .insert_event("agent-a", "cli", "dedupe-1", "{\"prompt\":\"hi\"}")
            .await
            .unwrap();
        assert!(!dedup);
        let (ev_id_2, dedup_2) = store
            .insert_event("agent-a", "cli", "dedupe-1", "{\"prompt\":\"hi\"}")
            .await
            .unwrap();
        assert!(dedup_2);
        assert_eq!(ev_id, ev_id_2);

        let run_id = store
            .create_run_with_initial_turn(
                "agent-a",
                Some(&ev_id),
                RunMode::Mutating,
                "Stress test WAL",
                Some("core-repo"),
                "Start work",
            )
            .await
            .unwrap();

        let writer_store = store.clone();
        let writer_run = run_id.clone();
        let writer_task = tokio::spawn(async move {
            for i in 0..80_i64 {
                let key = format!("stress-step:{i}");
                let turn = if i % 2 == 0 {
                    CanonicalTurn::assistant_text(format!("assistant step {i}"))
                } else {
                    CanonicalTurn::user_text(format!("user step {i}"))
                };
                writer_store
                    .append_step_with_steering(
                        &writer_run,
                        "MODEL_TURN",
                        &key,
                        Some("qwen"),
                        turn,
                        Some(&TokenUsage {
                            prompt_tokens: 100 + i,
                            cached_tokens: 80,
                            completion_tokens: 20,
                        }),
                        5,
                        false,
                    )
                    .await
                    .expect("writer must never hit SQLITE_BUSY");
            }
        });

        let mut reader_tasks = Vec::new();
        for _ in 0..8 {
            let r_store = store.clone();
            let r_run = run_id.clone();
            reader_tasks.push(tokio::spawn(async move {
                for _ in 0..40 {
                    let (_seq, turns) = r_store
                        .load_active_turns(&r_run)
                        .await
                        .expect("reader must never hit SQLITE_BUSY");
                    assert!(!turns.is_empty());
                    let summary = r_store
                        .get_run_summary(&r_run)
                        .await
                        .expect("summary query must succeed")
                        .unwrap();
                    assert_eq!(summary.id, r_run);
                }
            }));
        }

        writer_task.await.unwrap();
        for t in reader_tasks {
            t.await.unwrap();
        }

        let steps = store.list_steps_after(&run_id, 0).await.unwrap();
        assert_eq!(steps.len(), 81); // 1 initial SYSTEM_EVENT + 80 appended turns
    }

    #[tokio::test]
    async fn mode_aware_scheduler_caps_mutating_to_one_and_readonly_to_ephemeral_limit() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        store
            .upsert_agent("agent-cap", "Cap Agent", CroftKind::Podman, None, None)
            .await
            .unwrap();

        let m1 = store
            .create_run_with_initial_turn(
                "agent-cap",
                None,
                RunMode::Mutating,
                "mut 1",
                None,
                "p1",
            )
            .await
            .unwrap();
        let m2 = store
            .create_run_with_initial_turn(
                "agent-cap",
                None,
                RunMode::Mutating,
                "mut 2",
                None,
                "p2",
            )
            .await
            .unwrap();
        let r1 = store
            .create_run_with_initial_turn(
                "agent-cap",
                None,
                RunMode::Readonly,
                "ro 1",
                None,
                "p3",
            )
            .await
            .unwrap();
        let r2 = store
            .create_run_with_initial_turn(
                "agent-cap",
                None,
                RunMode::Readonly,
                "ro 2",
                None,
                "p4",
            )
            .await
            .unwrap();
        let r3 = store
            .create_run_with_initial_turn(
                "agent-cap",
                None,
                RunMode::Readonly,
                "ro 3",
                None,
                "p5",
            )
            .await
            .unwrap();

        // max_ephemeral_workers = 2 -> can claim m1, r1, r2, then None (m2 and r3 blocked)
        let c1 = store
            .claim_next_run_for_agent("agent-cap", 2, 60_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(c1.id, m1);
        assert_eq!(c1.mode, RunMode::Mutating);

        let c2 = store
            .claim_next_run_for_agent("agent-cap", 2, 60_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(c2.id, r1);
        assert_eq!(c2.mode, RunMode::Readonly);

        let c3 = store
            .claim_next_run_for_agent("agent-cap", 2, 60_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(c3.id, r2);
        assert_eq!(c3.mode, RunMode::Readonly);

        // Capacity saturated (1 mutating + 2 readonly running)
        assert!(
            store
                .claim_next_run_for_agent("agent-cap", 2, 60_000)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(store.count_running_runs().await.unwrap(), 3);

        // Complete m1 -> m2 can now be claimed!
        store.transition_run_state(&m1, "COMPLETED").await.unwrap();
        let c4 = store
            .claim_next_run_for_agent("agent-cap", 2, 60_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(c4.id, m2);

        // Complete r1 -> r3 can now be claimed!
        store.transition_run_state(&r1, "COMPLETED").await.unwrap();
        let c5 = store
            .claim_next_run_for_agent("agent-cap", 2, 60_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(c5.id, r3);
    }

    #[tokio::test]
    async fn compaction_sorts_checkpoint_before_recent_turns_and_preserves_tool_pairing() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        store
            .upsert_agent("agent-cmp", "Compactor", CroftKind::Podman, None, None)
            .await
            .unwrap();

        // seq 1: SYSTEM_EVENT (User)
        let run_id = store
            .create_run_with_initial_turn(
                "agent-cmp",
                None,
                RunMode::Mutating,
                "Refactor parser",
                None,
                "Initial goal",
            )
            .await
            .unwrap();

        // seq 2..7: 3 pairs of (Assistant ToolUse -> User ToolResult), then seq 8: Assistant Text
        for pair in 1..=3 {
            let call_id = format!("call_{pair}");
            store
                .append_step_with_steering(
                    &run_id,
                    "MODEL_TURN",
                    &format!("m:{pair}"),
                    Some("claude"),
                    CanonicalTurn {
                        role: Role::Assistant,
                        blocks: vec![ContentBlock::ToolUse {
                            id: call_id.clone(),
                            name: "fs.read_range".into(),
                            input: json!({"path": "src/lib.rs"}),
                        }],
                    },
                    None,
                    10,
                    false,
                )
                .await
                .unwrap();

            store
                .append_step_with_steering(
                    &run_id,
                    "TOOL_RESULT",
                    &format!("t:{pair}"),
                    None,
                    CanonicalTurn {
                        role: Role::User,
                        blocks: vec![ContentBlock::ToolResult {
                            tool_use_id: call_id,
                            content: "ok".into(),
                            is_error: false,
                        }],
                    },
                    None,
                    5,
                    false,
                )
                .await
                .unwrap();
        }

        // seq 8: Assistant text
        store
            .append_step_with_steering(
                &run_id,
                "MODEL_TURN",
                "m:final",
                Some("claude"),
                CanonicalTurn::assistant_text("Continuing analysis"),
                None,
                10,
                false,
            )
            .await
            .unwrap();

        let steps = store.load_active_steps(&run_id).await.unwrap();
        assert_eq!(steps.len(), 8);
        // Naive len - 4 = index 4, which is seq 5 (TOOL_RESULT for call_2!).
        // compute_safe_compaction_split MUST snap backward to index 3 (seq 4, MODEL_TURN for call_2)
        // so call_2's ToolUse + ToolResult stay paired in the surviving tail!
        let split_idx = compute_safe_compaction_split(&steps, 4).unwrap();
        assert_eq!(split_idx, 3);
        assert!(!steps[split_idx].turn.has_tool_result());
        assert!(!steps[split_idx - 1].turn.has_tool_use());

        let up_to_seq = steps[split_idx - 1].seq;
        assert_eq!(up_to_seq, 3);

        let comp_dto = store
            .compact_older_steps(&run_id, up_to_seq, "- Read initial files")
            .await
            .unwrap();
        assert_eq!(comp_dto.seq, 9);
        assert_eq!(comp_dto.kind, "COMPACTION");

        // Reload active steps: COMPACTION (seq 9) MUST be at index 0 BEFORE seq 4..8!
        let after = store.load_active_steps(&run_id).await.unwrap();
        assert_eq!(after.len(), 6);
        assert_eq!(after[0].kind, "COMPACTION");
        assert_eq!(after[0].seq, 9);
        assert_eq!(
            after[1..].iter().map(|s| s.seq).collect::<Vec<_>>(),
            vec![4, 5, 6, 7, 8]
        );

        // Multi-generation compaction: add 2 more turns (seq 10, 11) and compact again;
        // verify old COMPACTION (seq 9) is superseded by new COMPACTION (seq 12)!
        store
            .append_step_with_steering(
                &run_id,
                "SYSTEM_EVENT",
                "u:10",
                None,
                CanonicalTurn::user_text("next instruction"),
                None,
                1,
                false,
            )
            .await
            .unwrap();
        store
            .append_step_with_steering(
                &run_id,
                "MODEL_TURN",
                "m:11",
                Some("claude"),
                CanonicalTurn::assistant_text("done"),
                None,
                1,
                false,
            )
            .await
            .unwrap();

        let steps_gen2 = store.load_active_steps(&run_id).await.unwrap();
        let split2 = compute_safe_compaction_split(&steps_gen2, 4).unwrap();
        let up_to_seq2 = steps_gen2[..split2]
            .iter()
            .filter(|s| s.kind != "COMPACTION")
            .map(|s| s.seq)
            .max()
            .unwrap();
        let comp2 = store
            .compact_older_steps(&run_id, up_to_seq2, "- Gen 2 checkpoint")
            .await
            .unwrap();
        assert_eq!(comp2.seq, 12);

        let after_gen2 = store.load_active_steps(&run_id).await.unwrap();
        assert_eq!(
            after_gen2.iter().filter(|s| s.kind == "COMPACTION").count(),
            1,
            "only the newest COMPACTION row may remain active"
        );
        assert_eq!(after_gen2[0].seq, 12);
    }

    #[tokio::test]
    async fn steering_wakes_sleeping_run_and_drains_into_tool_result_or_standalone_step() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        store
            .upsert_agent("agent-st", "Steerer", CroftKind::Podman, None, None)
            .await
            .unwrap();

        let run_id = store
            .create_run_with_initial_turn(
                "agent-st",
                None,
                RunMode::Mutating,
                "Goal",
                None,
                "Hello",
            )
            .await
            .unwrap();

        // Transition to SLEEPING and verify steering atomically flips SLEEPING -> QUEUED
        store.transition_run_state(&run_id, "SLEEPING").await.unwrap();
        let (_sid, new_state) = store
            .queue_steering(&run_id, "cli", "Focus on src/store.rs")
            .await
            .unwrap();
        assert_eq!(new_state, "QUEUED");

        // Drain standalone steering when waking from SLEEPING
        let step = store
            .drain_pending_steering_as_step(&run_id)
            .await
            .unwrap()
            .expect("steering step created");
        assert_eq!(step.turn.role, Role::User);
        assert!(matches!(
            &step.turn.blocks[0],
            ContentBlock::Text { text } if text.contains("[USER STEERING (cli)]: Focus on src/store.rs")
        ));
        assert!(
            store
                .drain_pending_steering_as_step(&run_id)
                .await
                .unwrap()
                .is_none()
        );

        // Queue another steering message and drain directly into a TOOL_RESULT turn
        store
            .queue_steering(&run_id, "operator", "Skip benchmarks")
            .await
            .unwrap();
        let tr_step = store
            .append_step_with_steering(
                &run_id,
                "TOOL_RESULT",
                "tr:1",
                None,
                CanonicalTurn {
                    role: Role::User,
                    blocks: vec![ContentBlock::ToolResult {
                        tool_use_id: "call_99".into(),
                        content: "exit 0".into(),
                        is_error: false,
                    }],
                },
                None,
                12,
                true,
            )
            .await
            .unwrap();
        assert_eq!(tr_step.turn.blocks.len(), 2);
        assert!(matches!(
            &tr_step.turn.blocks[1],
            ContentBlock::Text { text } if text.contains("Skip benchmarks")
        ));
    }

    #[tokio::test]
    async fn approval_lifecycle_and_tool_receipts_roundtrip() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        store
            .upsert_agent("agent-ap", "Approver", CroftKind::Podman, None, None)
            .await
            .unwrap();

        let run_id = store
            .create_run_with_initial_turn(
                "agent-ap",
                None,
                RunMode::Mutating,
                "Open PR",
                None,
                "Go",
            )
            .await
            .unwrap();

        let model_step = store
            .append_step_with_steering(
                &run_id,
                "MODEL_TURN",
                "m:ap1",
                Some("claude"),
                CanonicalTurn {
                    role: Role::Assistant,
                    blocks: vec![ContentBlock::ToolUse {
                        id: "tu_push".into(),
                        name: "git.remote.push_branch".into(),
                        input: json!({"branch": "fix/wal"}),
                    }],
                },
                None,
                15,
                false,
            )
            .await
            .unwrap();

        let sample_diff = " src/store.rs | 2 +-\n 1 file changed, 1 insertion(+), 1 deletion(-)\n@@ -1 +1 @@\n-old\n+new";
        let item = store
            .park_for_approval(
                &run_id,
                model_step.seq,
                "tu_push",
                "git.remote.push_branch",
                &json!({"branch": "fix/wal"}),
                "Pushes branch to origin",
                60_000,
                Some(sample_diff),
            )
            .await
            .unwrap();
        assert_eq!(item.decision, "PENDING");
        assert_eq!(item.diff_preview.as_deref(), Some(sample_diff));

        let run_summary = store.get_run_summary(&run_id).await.unwrap().unwrap();
        assert_eq!(run_summary.state, "WAITING_APPROVAL");

        let pending = store.list_pending_approvals(None).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, item.id);
        assert_eq!(pending[0].diff_preview.as_deref(), Some(sample_diff));

        let decided = store
            .record_approval_decision(
                &item.id,
                ApprovalDecisionValue::Approved,
                "cli",
                Some("ship it"),
            )
            .await
            .unwrap();
        assert_eq!(decided.decision, "APPROVED");
        assert_eq!(decided.run_state, "QUEUED");

        let (dec_val, dec_note) = store
            .get_approval_decision(&run_id, model_step.seq, "tu_push")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dec_val, "APPROVED");
        assert_eq!(dec_note.as_deref(), Some("ship it"));

        // Tool receipt idempotency
        assert!(store.get_tool_receipt(&run_id, "tu_push").await.unwrap().is_none());
        store
            .record_tool_receipt(
                &run_id,
                "tu_push",
                "git.remote.push_branch",
                "pushed fix/wal",
                false,
            )
            .await
            .unwrap();
        let (receipt_out, receipt_err) = store
            .get_tool_receipt(&run_id, "tu_push")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt_out, "pushed fix/wal");
        assert!(!receipt_err);
    }

    #[tokio::test]
    async fn fts5_bm25_indexes_notes_and_repo_docs_with_snippets() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        store
            .upsert_agent("agent-fts", "FTS Agent", CroftKind::Podman, None, None)
            .await
            .unwrap();

        store
            .upsert_agent_note(
                "agent-fts",
                "house-rules",
                "Always run cargo clippy before opening a pull request on the primary croft.",
                true,
            )
            .await
            .unwrap();

        let pinned = store.list_pinned_notes("agent-fts").await.unwrap();
        assert_eq!(pinned.len(), 1);
        assert_eq!(pinned[0].0, "house-rules");

        store
            .replace_repo_fts_docs(
                "core-repo",
                &[
                    (
                        "docs/NETWORK.md".into(),
                        "The allowlist CONNECT proxy resolves DNS on the host to defeat DNS rebinding attacks.".into(),
                    ),
                    (
                        "README.md".into(),
                        "feno is an event-driven background daemon for Linux workstations.".into(),
                    ),
                ],
            )
            .await
            .unwrap();

        // Even queries with punctuation like `CONNECT:proxy` or `DNS-rebinding` must not fail FTS5 syntax
        let hits = store
            .search_fts("agent-fts", Some("core-repo"), "DNS-rebinding CONNECT:proxy", 5)
            .await
            .unwrap();
        assert!(!hits.is_empty());
        assert_eq!(hits[0].path_or_topic, "docs/NETWORK.md");
        assert!(hits[0].snippet.contains('»') && hits[0].snippet.contains('«'));

        let note_hits = store
            .search_fts("agent-fts", Some("core-repo"), "clippy pull request", 5)
            .await
            .unwrap();
        assert!(!note_hits.is_empty());
        assert_eq!(note_hits[0].owner_kind, "agent_note");
        assert_eq!(note_hits[0].path_or_topic, "house-rules");
    }

    #[tokio::test]
    async fn expired_leases_stale_approvals_sleeping_wake_and_cursor_pagination() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        store
            .upsert_agent("agent-rec", "Recovery Agent", CroftKind::Microvm, None, None)
            .await
            .unwrap();

        let r1 = store
            .create_run_with_initial_turn(
                "agent-rec",
                None,
                RunMode::Mutating,
                "crashed run",
                None,
                "recover me",
            )
            .await
            .unwrap();

        // Claim with negative lease_ms so lease_expires_at is immediately in the past
        let claimed1 = store
            .claim_next_run_for_agent("agent-rec", 2, -1_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed1.id, r1);

        // Because the lease is expired, claim_next_run_for_agent MUST reclaim r1!
        let reclaimed = store
            .claim_next_run_for_agent("agent-rec", 2, 60_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reclaimed.id, r1);

        // Park with expired TTL and verify expire_stale_approvals wakes WAITING_APPROVAL -> QUEUED
        let step = store
            .append_step_with_steering(
                &r1,
                "MODEL_TURN",
                "m:exp1",
                Some("qwen"),
                CanonicalTurn {
                    role: Role::Assistant,
                    blocks: vec![ContentBlock::ToolUse {
                        id: "tu_exp".into(),
                        name: "scm.open_pull_request".into(),
                        input: json!({"title": "test"}),
                    }],
                },
                None,
                1,
                false,
            )
            .await
            .unwrap();

        store
            .park_for_approval(
                &r1,
                step.seq,
                "tu_exp",
                "scm.open_pull_request",
                &json!({"title": "test"}),
                "Opens PR",
                -500,
                None,
            )
            .await
            .unwrap();

        let expired_count = store.expire_stale_approvals().await.unwrap();
        assert_eq!(expired_count, 1);
        assert_eq!(
            store.get_run_summary(&r1).await.unwrap().unwrap().state,
            "QUEUED"
        );
        let (dec, _note) = store
            .get_approval_decision(&r1, step.seq, "tu_exp")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dec, "EXPIRED");

        // Sleeping wake + cursor pagination
        store.transition_run_state(&r1, "SLEEPING").await.unwrap();
        let r2 = store
            .create_run_with_initial_turn(
                "agent-rec",
                None,
                RunMode::Readonly,
                "ro run 2",
                None,
                "check",
            )
            .await
            .unwrap();
        let woken = store.wake_sleeping_runs("agent-rec").await.unwrap();
        assert_eq!(woken, vec![r1.clone()]);

        let page1 = store
            .list_runs(&ListRunsQuery {
                agent_id: Some("agent-rec".into()),
                limit: Some(1),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page1.runs.len(), 1);
        assert!(page1.next_cursor.is_some());

        let page2 = store
            .list_runs(&ListRunsQuery {
                agent_id: Some("agent-rec".into()),
                cursor: page1.next_cursor,
                limit: Some(1),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page2.runs.len(), 1);
        assert_ne!(page1.runs[0].id, page2.runs[0].id);
        assert!(
            [r1, r2].contains(&page2.runs[0].id),
            "paginated runs must match created runs"
        );
    }
}
