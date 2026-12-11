use crate::canonical::{CanonicalTurn, RunMode};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub uptime_ms: u64,
    pub wal_ok: bool,
    pub active_primary_hearths: usize,
    pub active_ephemeral_hearths: usize,
    pub running_runs: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PostEventRequest {
    pub agent_id: String,
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedupe_key: Option<String>,
    /// When set (e.g. `hob trigger <agent> --mode mutating "<prompt>"`), bypasses the Triage Gate
    /// and immediately creates a `QUEUED` run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<RunMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<String>,
    #[serde(default)]
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostEventResponse {
    pub event_id: String,
    pub deduplicated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListRunsQuery {
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSummary {
    pub id: String,
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_event_id: Option<String>,
    pub mode: String,
    pub state: String,
    pub goal_summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_head_sha: Option<String>,
    pub step_count: i64,
    pub prompt_tokens: i64,
    pub cached_tokens: i64,
    pub completion_tokens: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListRunsResponse {
    pub runs: Vec<RunSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApprovalItem {
    pub id: String,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub step_seq: i64,
    pub tool_use_id: String,
    pub tool_name: String,
    pub tool_args: Value,
    pub risk_summary: String,
    pub decision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_at: Option<i64>,
    pub expires_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_preview: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunDetailResponse {
    pub run: RunSummary,
    pub cache_hit_ratio: f64,
    pub pending_approvals: Vec<ApprovalItem>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunEventsQuery {
    #[serde(default)]
    pub after_seq: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunStepDto {
    pub run_id: String,
    pub seq: i64,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    pub turn: CanonicalTurn,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    pub created_at: i64,
}

/// Incremental token/chunk kind emitted while a model turn is streaming in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeltaKind {
    Reasoning,
    Text,
    ToolCall,
}

/// SSE event stream union emitted on `GET /v1/runs/{id}/events`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum RunStreamEvent {
    StepCommitted {
        step: RunStepDto,
        prompt_tokens: i64,
        cached_tokens: i64,
        completion_tokens: i64,
    },
    ModelDelta {
        run_id: String,
        step_seq: i64,
        kind: DeltaKind,
        delta: String,
    },
    ApprovalRequested {
        approval: ApprovalItem,
    },
    SteeringQueued {
        run_id: String,
        steering_id: String,
        author: String,
        message: String,
        created_at: i64,
    },
    StateChanged {
        run_id: String,
        state: String,
        updated_at: i64,
    },
}

impl RunStreamEvent {
    pub fn run_id(&self) -> &str {
        match self {
            Self::StepCommitted { step, .. } => &step.run_id,
            Self::ModelDelta { run_id, .. } => run_id,
            Self::ApprovalRequested { approval } => &approval.run_id,
            Self::SteeringQueued { run_id, .. } => run_id,
            Self::StateChanged { run_id, .. } => run_id,
        }
    }

    pub fn event_name(&self) -> &'static str {
        match self {
            Self::StepCommitted { .. } => "step_committed",
            Self::ModelDelta { .. } => "model_delta",
            Self::ApprovalRequested { .. } => "approval_requested",
            Self::SteeringQueued { .. } => "steering_queued",
            Self::StateChanged { .. } => "state_changed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SteerRequest {
    pub author: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SteerResponse {
    pub steering_id: String,
    pub run_state: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelRunResponse {
    pub run_id: String,
    pub state: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ListApprovalsResponse {
    pub approvals: Vec<ApprovalItem>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ApprovalDecisionValue {
    Approved,
    Denied,
}

impl ApprovalDecisionValue {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Approved => "APPROVED",
            Self::Denied => "DENIED",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalDecisionRequest {
    pub decision: ApprovalDecisionValue,
    pub decided_by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalDecisionResponse {
    pub approval_id: String,
    pub run_id: String,
    pub decision: String,
    pub run_state: String,
}

/// Strict JSON output schema returned by `gate_model` during event triage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriageVerdict {
    pub wake: bool,
    #[serde(default = "default_readonly_mode")]
    pub mode: RunMode,
    #[serde(default)]
    pub goal: String,
    #[serde(default)]
    pub reason: String,
}

fn default_readonly_mode() -> RunMode {
    RunMode::Readonly
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_events_serialize_with_event_tag() {
        let ev = RunStreamEvent::StateChanged {
            run_id: "01J00000000000000000000001".into(),
            state: "COMPLETED".into(),
            updated_at: 123456,
        };
        let raw = serde_json::to_string(&ev).unwrap();
        assert!(raw.contains("\"event\":\"state_changed\""));
        let parsed: RunStreamEvent = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed, ev);
    }

    #[test]
    fn approval_decision_serializes_uppercase() {
        let req = ApprovalDecisionRequest {
            decision: ApprovalDecisionValue::Approved,
            decided_by: "cli".into(),
            note: Some("lgtm".into()),
        };
        let raw = serde_json::to_string(&req).unwrap();
        assert!(raw.contains("\"APPROVED\""));
    }
}
