//! Shared REST and multiplexed SSE DTOs for the browser and desktop UI.
//!
//! JSON integers on the UI wire are represented as TypeScript `number`s.
//! `Option` responses serialize as `null` unless the field explicitly skips `None`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use ts_rs::TS;

use crate::{
    ApprovalItem, DeltaKind, RunMode, RunStepDto, RunSummary,
    catalog::CatalogPlugin,
    skills::{CatalogSkill, SkillManifest, SkillOrigin},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ApiErrorResponse {
    pub error: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum CallerRole {
    Viewer,
    Operator,
    Approver,
    Admin,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct DaemonInfo {
    pub instance_id: String,
    pub hostname: String,
    pub version: String,
    pub os: String,
    pub arch: String,
    #[ts(type = "number")]
    pub uptime_ms: u64,
    pub caller_role: CallerRole,
    pub active_runs_count: usize,
    pub pending_approvals_count: usize,
    #[ts(type = "Record<string, AgentTokenBudget>")]
    pub token_budgets_per_agent: BTreeMap<String, AgentTokenBudget>,
    #[serde(default)]
    pub setup_needed: bool,
    #[serde(default)]
    pub restart_required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub control_tcp_bind: Option<String>,
    #[serde(default)]
    pub tcp_listening: bool,
    #[serde(default)]
    pub supervised: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct AgentTokenBudget {
    pub context_window: usize,
    pub system_tokens: usize,
    pub skill_tokens: usize,
    pub schema_tokens: usize,
    pub memory_tokens: usize,
}

#[derive(Serialize, Deserialize, TS)]
pub struct CreateSessionRequest {
    pub token: String,
}

#[derive(Serialize, Deserialize, TS)]
pub struct SessionResponse {
    pub csrf_token: String,
    pub role: CallerRole,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct CreateTokenRequest {
    pub name: String,
    pub role: CallerRole,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(as = "Option<f64>", optional = nullable)]
    pub expires_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TokenMetadata {
    pub id: String,
    pub name: String,
    pub token_prefix: String,
    pub role: CallerRole,
    #[ts(type = "number")]
    pub created_at: i64,
    #[ts(as = "Option<f64>")]
    pub expires_at: Option<i64>,
    #[ts(as = "Option<f64>")]
    pub last_used_at: Option<i64>,
    #[ts(as = "Option<f64>")]
    pub revoked_at: Option<i64>,
}

#[derive(Serialize, Deserialize, TS)]
pub struct CreatedToken {
    #[serde(flatten)]
    pub metadata: TokenMetadata,
    pub token: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ListTokensResponse {
    pub tokens: Vec<TokenMetadata>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RevokeTokenResponse {
    pub id: String,
    pub revoked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct CreateRunRequest {
    pub agent_id: String,
    pub goal: String,
    pub mode: RunMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub repo_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub branch_or_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub preload_skills: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub parent_thread_run_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct CreateRunResponse {
    pub run_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[ts(rename = "RunSummary")]
pub struct UiRunSummary {
    #[serde(flatten)]
    pub summary: RunSummary,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub trigger_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(as = "Option<f64>", optional)]
    pub created_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub provenance_trust: Option<RunProvenanceTrust>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum RunProvenanceTrust {
    Trusted,
    Untrusted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[ts(rename = "ListRunsResponse")]
pub struct UiListRunsResponse {
    pub runs: Vec<UiRunSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
#[ts(rename = "RunDetailResponse")]
pub struct UiRunDetailResponse {
    pub run: UiRunSummary,
    pub cache_hit_ratio: f64,
    pub pending_approvals: Vec<ApprovalItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub goal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub parent_thread_run_id: Option<String>,
}

/// JSON response for `GET /v1/runs/{id}/steps`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct ListRunStepsResponse {
    pub steps: Vec<RunStepDto>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ListAgentsResponse {
    pub agents: Vec<AgentSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct AgentSummary {
    pub id: String,
    pub status: String,
    pub model_id: String,
    pub repos: Vec<AgentRepoSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct AgentRepoSummary {
    pub id: String,
    pub watch_branches: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RunDiffResponse {
    pub run_id: String,
    pub patch: String,
    pub files: Vec<RunDiffFile>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RunDiffFile {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub old_path: Option<String>,
    pub status: RunDiffStatus,
    #[ts(type = "number")]
    pub additions: u64,
    #[ts(type = "number")]
    pub deletions: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum RunDiffStatus {
    Added,
    Modified,
    Deleted,
    Renamed,
    Copied,
    TypeChanged,
    Unmerged,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct UiApprovalDecisionRequest {
    pub approved: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct SkillListItem {
    pub manifest: SkillManifest,
    pub origin: SkillOrigin,
    pub sandbox_path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct SkillDetail {
    #[serde(flatten)]
    pub summary: SkillListItem,
    pub instructions: String,
    pub body: String,
    pub scripts: Vec<String>,
    pub references: Vec<String>,
    pub estimated_tokens: usize,
    pub raw_markdown: String,
    pub files: BTreeMap<String, String>,
    pub stage1_tokens: usize,
    pub stage2_tokens: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum SkillScope {
    #[default]
    User,
    Repo,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct SkillCatalogResponse {
    pub schema_version: u32,
    pub generated_at: String,
    pub skills: Vec<InstalledCatalogSkill>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct InstalledCatalogSkill {
    #[serde(flatten)]
    pub skill: CatalogSkill,
    pub installed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct SaveSkillRequest {
    pub raw_markdown: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub files: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub scope: Option<SkillScope>,
    #[serde(default, alias = "agent", skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub agent_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct InstallSkillRequest {
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub scope: Option<SkillScope>,
    #[serde(default, alias = "agent", skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub agent_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct InstallSkillResponse {
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TestSkillRequest {
    pub command: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub args: Vec<String>,
    #[serde(default, alias = "agent", skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub agent_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TestSkillResponse {
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    #[ts(type = "number")]
    pub duration_ms: u64,
    pub timed_out: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(untagged)]
pub enum BlueprintBinding {
    String(String),
    Number(serde_json::Number),
    Boolean(bool),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct InstantiateRoutineRequest {
    pub slug: String,
    pub agent_id: String,
    #[serde(default, alias = "routine_id", skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[ts(as = "Option<BTreeMap<String, BlueprintBinding>>", optional)]
    pub bindings: BTreeMap<String, BlueprintBinding>,
    #[serde(default)]
    #[ts(as = "Option<bool>", optional)]
    pub start_paused: bool,
    #[serde(default)]
    #[ts(as = "Option<bool>", optional)]
    pub auto_install_skills: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct SaveRoutineFileRequest {
    pub raw_markdown: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RoutineFileResponse {
    pub routine_id: String,
    pub raw_markdown: String,
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct RoutinePreviewRequest {
    pub raw_markdown: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub mock_event: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RoutinePreviewResponse {
    pub valid: bool,
    pub errors: Vec<String>,
    pub next_5_fires_iso: Vec<String>,
    pub predicate_matches: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct RecentEventsResponse {
    pub events: Vec<RecentEvent>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RecentEventsQuery {
    #[serde(default, alias = "agent", skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(as = "Option<f64>", optional)]
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct RecentEvent {
    pub id: String,
    pub agent_id: String,
    pub source: String,
    #[ts(type = "number")]
    pub received_at: i64,
    pub payload: Value,
}

#[derive(Debug, Serialize, Deserialize, TS)]
pub struct PluginRow {
    pub id: String,
    pub name: String,
    pub description: String,
    pub catalog: Option<CatalogPlugin>,
    pub installed: bool,
    pub installed_methods: Vec<String>,
    pub enabled: bool,
    pub enabled_agents: Vec<String>,
    pub connected: bool,
    pub tools_count: usize,
    pub schema_tokens: usize,
    pub events_supported: bool,
    pub last_error: Option<String>,
    pub required_host_env: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, TS)]
pub struct ListPluginsResponse {
    pub plugins: Vec<PluginRow>,
    pub source: Option<String>,
    pub generated_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct PluginDiscoveryResponse {
    pub tools: Vec<PluginDiscoveryItem>,
    pub events: Vec<PluginDiscoveryItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct PluginDiscoveryItem {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional = nullable)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum PluginInstallMethod {
    #[default]
    Auto,
    Package,
    Binary,
    Container,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct InstallPluginRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub method: Option<PluginInstallMethod>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct InstallPluginResponse {
    pub id: String,
    pub message: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum PluginEnableMethod {
    #[default]
    Auto,
    Binary,
    Container,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct EnablePluginRequest {
    #[serde(default, alias = "agent", skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub method: Option<PluginEnableMethod>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct SecretStatus {
    pub key: String,
    pub configured: bool,
    #[ts(as = "Option<f64>")]
    pub updated_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<String>,
}

#[derive(Serialize, Deserialize, TS)]
#[serde(untagged)]
pub enum WriteSecretRequest {
    Object { value: String },
    String(String),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct UiEventsQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(as = "Option<f64>", optional)]
    pub after_seq: Option<u64>,
}

/// A UI preview can contain model deltas or Croft process output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum UiDeltaKind {
    Reasoning,
    Text,
    ToolCall,
    Stdout,
    Stderr,
}

impl From<DeltaKind> for UiDeltaKind {
    fn from(kind: DeltaKind) -> Self {
        match kind {
            DeltaKind::Reasoning => Self::Reasoning,
            DeltaKind::Text => Self::Text,
            DeltaKind::ToolCall => Self::ToolCall,
        }
    }
}

/// UI transport representation. In HTTP SSE, `type` is sent in the `event:`
/// field, `data` is sent in the JSON `data:` field, and `id:` is the sequence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
#[serde(tag = "type", content = "data")]
pub enum UiSseEvent {
    #[serde(rename = "run.created")]
    RunCreated(RunStateChange),
    #[serde(rename = "run.updated")]
    RunUpdated(RunStateChange),
    #[serde(rename = "run.finished")]
    RunFinished(RunStateChange),
    #[serde(rename = "run.step_started")]
    RunStepStarted {
        run_id: String,
        agent_id: String,
        #[ts(type = "number")]
        step_seq: i64,
        kind: String,
        #[ts(type = "number")]
        created_at: i64,
    },
    #[serde(rename = "run.step_delta")]
    RunStepDelta {
        run_id: String,
        agent_id: String,
        #[ts(type = "number")]
        step_seq: i64,
        kind: UiDeltaKind,
        delta: String,
    },
    #[serde(rename = "run.step_completed")]
    RunStepCompleted {
        run_id: String,
        agent_id: String,
        step: RunStepDto,
        #[ts(type = "number")]
        prompt_tokens: i64,
        #[ts(type = "number")]
        cached_tokens: i64,
        #[ts(type = "number")]
        completion_tokens: i64,
    },
    #[serde(rename = "approval.created")]
    ApprovalCreated(ApprovalChange),
    #[serde(rename = "approval.decided")]
    ApprovalDecided(ApprovalChange),
    #[serde(rename = "routine.updated")]
    RoutineUpdated {
        routine_id: String,
        agent_id: String,
    },
    #[serde(rename = "routine.batch_staged")]
    RoutineBatchStaged {
        routine_id: String,
        agent_id: String,
        batch_id: String,
    },
    #[serde(rename = "plugin.health_changed")]
    PluginHealthChanged {
        id: String,
        connected: bool,
        tools_count: usize,
        schema_tokens: usize,
        events_supported: bool,
        last_error: Option<String>,
    },
    #[serde(rename = "memory.quarantined")]
    MemoryQuarantined {
        agent_id: Option<String>,
        memory_id: String,
    },
    #[serde(rename = "config.updated")]
    ConfigUpdated { restart_required: bool },
    #[serde(rename = "resync_required")]
    ResyncRequired {},
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RunStateChange {
    pub run_id: String,
    pub agent_id: String,
    pub state: String,
    #[ts(type = "number")]
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct ApprovalChange {
    pub run_id: String,
    pub agent_id: String,
    pub approval: ApprovalItem,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum DoctorCheckStatus {
    Ok,
    Warn,
    Fail,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct DoctorCheckItem {
    pub name: String,
    pub status: DoctorCheckStatus,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct DoctorResponse {
    pub ok: bool,
    pub recommended_croft_kind: String,
    pub checks: Vec<DoctorCheckItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct DaemonSettingsDto {
    pub config_path: String,
    pub control_unix_socket: String,
    pub control_tcp_bind: Option<String>,
    pub control_bearer_token_env: Option<String>,
    pub webhook_secret_env: Option<String>,
    pub public_webhook_base_url: Option<String>,
    pub routines_dir: Option<String>,
    pub state_db: String,
    pub mirror_dir: String,
    pub worktree_dir: String,
    pub socket_dir: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct UpdateDaemonSettingsRequest {
    #[serde(default)]
    pub control_tcp_bind: Option<String>,
    #[serde(default)]
    pub public_webhook_base_url: Option<String>,
    #[serde(default)]
    pub webhook_secret_env: Option<String>,
    #[serde(default)]
    pub routines_dir: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct AcpProviderDto {
    pub transport: crate::acp::AcpTransportKind,
    pub sandbox: crate::acp::AcpSandboxMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env_passthrough: Vec<String>,
    #[serde(default)]
    #[ts(type = "Record<string, string>")]
    pub env_from_host: BTreeMap<String, String>,
    #[serde(default)]
    pub allow_credentials_in_croft: bool,
    #[serde(default)]
    pub config_mounts: Vec<crate::acp::AcpConfigMount>,
    #[serde(default)]
    pub ro_mounts: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub upstream_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub upstream_auth_header: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub upstream_auth_prefix: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub upstream_env_url_var: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub upstream_env_key_var: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub auth_method_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub expose_mcp_bridge: Option<bool>,
    #[serde(default)]
    #[ts(type = "Record<string, string>")]
    pub config_options: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub security_posture: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct AcpAgentProbeInfo {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub version: Option<String>,
    #[serde(default)]
    pub auth_methods: Vec<String>,
    #[serde(default)]
    pub resolved_toolchain_mounts: Vec<String>,
    pub security_posture: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ProviderSummaryDto {
    pub id: String,
    pub protocol: String,
    pub base_url: String,
    pub api_key_env: String,
    pub api_key_configured: bool,
    pub max_concurrency: usize,
    pub enable_explicit_cache_breakpoints: bool,
    #[ts(type = "Record<string, string>")]
    pub extra_headers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub acp: Option<AcpProviderDto>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct UpsertProviderRequest {
    pub protocol: String,
    #[serde(default)]
    pub base_url: String,
    #[serde(default)]
    #[ts(optional)]
    pub api_key_env: Option<String>,
    #[serde(default)]
    #[ts(optional)]
    pub api_key: Option<String>,
    #[serde(default)]
    #[ts(optional)]
    pub max_concurrency: Option<usize>,
    #[serde(default)]
    #[ts(optional)]
    pub enable_explicit_cache_breakpoints: Option<bool>,
    #[serde(default)]
    #[ts(type = "Record<string, string>", optional)]
    pub extra_headers: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub acp: Option<AcpProviderDto>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TestProviderRequest {
    #[serde(default)]
    #[ts(optional)]
    pub provider_id: Option<String>,
    pub protocol: String,
    #[serde(default)]
    pub base_url: String,
    #[serde(default)]
    #[ts(optional)]
    pub api_key_env: Option<String>,
    #[serde(default)]
    #[ts(optional)]
    pub api_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(type = "Record<string, string>", optional)]
    pub extra_headers: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub acp: Option<AcpProviderDto>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct DiscoveredModelDto {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub owned_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(as = "Option<f64>", optional)]
    pub context_window: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub max_output_tokens: Option<u32>,
    #[serde(default)]
    pub is_default: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum ModelProfileAvailability {
    Available,
    Unavailable,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ProviderModelsDiscoveryDto {
    pub provider_id: String,
    pub protocol: String,
    pub reachable: bool,
    pub status_code: Option<u16>,
    #[ts(type = "number")]
    pub latency_ms: u64,
    #[ts(type = "number")]
    pub fetched_at_ms: i64,
    pub cached: bool,
    pub models: Vec<DiscoveredModelDto>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub acp_agent: Option<AcpAgentProbeInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ListDiscoveredModelsResponse {
    pub providers: Vec<ProviderModelsDiscoveryDto>,
    #[ts(type = "Record<string, ModelProfileAvailability>")]
    pub profile_availability: BTreeMap<String, ModelProfileAvailability>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TestProviderResponse {
    pub reachable: bool,
    pub status_code: Option<u16>,
    #[ts(type = "number")]
    pub latency_ms: u64,
    pub models: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<DiscoveredModelDto>>", optional)]
    pub discovered_models: Vec<DiscoveredModelDto>,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub acp_agent: Option<AcpAgentProbeInfo>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct ModelProfileDto {
    pub id: String,
    pub provider: String,
    pub model: String,
    #[ts(type = "number")]
    pub max_context_tokens: i64,
    pub max_output_tokens: u32,
    pub temperature: Option<f32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct UpsertModelProfileRequest {
    pub provider: String,
    pub model: String,
    #[serde(default)]
    #[ts(type = "number", optional)]
    pub max_context_tokens: Option<i64>,
    #[serde(default)]
    #[ts(optional)]
    pub max_output_tokens: Option<u32>,
    #[serde(default)]
    #[ts(optional)]
    pub temperature: Option<f32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RepoConfigDto {
    pub id: String,
    pub remote: String,
    #[serde(default)]
    pub watch_branches: Vec<String>,
    #[serde(default)]
    pub docs_globs: Vec<String>,
    #[serde(default)]
    pub scm_kind: Option<String>,
    #[serde(default)]
    pub scm_api_base_url: Option<String>,
    #[serde(default)]
    pub scm_token_env: Option<String>,
    #[serde(default)]
    pub webhook_secret_env: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct AgentConfigDto {
    pub id: String,
    pub gate_model: String,
    pub worker_model: String,
    pub compactor_model: Option<String>,
    pub escalation_model: Option<String>,
    pub system_prompt_file: String,
    pub system_prompt: String,
    pub croft_kind: String,
    pub croft_image: String,
    pub network_mode: String,
    pub allow_domains: Vec<String>,
    pub max_ephemeral_workers: usize,
    pub heartbeat_interval: String,
    pub max_steps_per_wake: usize,
    pub skills: Vec<String>,
    pub allow_repo_skills: bool,
    pub autonomous_tools: Vec<String>,
    pub require_approval_tools: Vec<String>,
    pub deny_tools: Vec<String>,
    pub repos: Vec<RepoConfigDto>,
    pub mcp_plugins: Vec<String>,
    pub announce_channels: Vec<String>,
    pub mention_approvers_on_gate: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct UpsertAgentRequest {
    pub gate_model: String,
    pub worker_model: String,
    #[serde(default)]
    #[ts(optional)]
    pub compactor_model: Option<String>,
    #[serde(default)]
    #[ts(optional)]
    pub escalation_model: Option<String>,
    #[serde(default)]
    #[ts(optional)]
    pub system_prompt: Option<String>,
    pub croft_kind: String,
    #[serde(default)]
    #[ts(optional)]
    pub croft_image: Option<String>,
    pub network_mode: String,
    #[serde(default)]
    pub allow_domains: Vec<String>,
    #[serde(default)]
    #[ts(optional)]
    pub max_ephemeral_workers: Option<usize>,
    #[serde(default)]
    #[ts(optional)]
    pub heartbeat_interval: Option<String>,
    #[serde(default)]
    #[ts(optional)]
    pub max_steps_per_wake: Option<usize>,
    #[serde(default)]
    pub skills: Vec<String>,
    #[serde(default)]
    #[ts(optional)]
    pub allow_repo_skills: Option<bool>,
    #[serde(default)]
    pub autonomous_tools: Vec<String>,
    #[serde(default)]
    pub require_approval_tools: Vec<String>,
    #[serde(default)]
    pub deny_tools: Vec<String>,
    #[serde(default)]
    pub repos: Vec<RepoConfigDto>,
    #[serde(default)]
    #[ts(optional)]
    pub announce_channels: Option<Vec<String>>,
    #[serde(default)]
    #[ts(optional)]
    pub mention_approvers_on_gate: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ChatSettingsDto {
    #[ts(type = "number")]
    pub status_edit_interval_ms: u64,
    pub diff_preview_max_chars: usize,
    pub approvers: Vec<String>,
    pub steerers: Vec<String>,
    pub viewers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct DaemonConfigResponse {
    pub daemon: DaemonSettingsDto,
    pub providers: Vec<ProviderSummaryDto>,
    pub models: Vec<ModelProfileDto>,
    pub agents: Vec<AgentConfigDto>,
    pub chat: ChatSettingsDto,
    pub setup_needed: bool,
    pub restart_required: bool,
    pub supervised: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RestartDaemonResponse {
    pub restarting: bool,
    pub supervised: bool,
    pub message: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum AcpInstallMethod {
    #[default]
    Auto,
    Binary,
    Npx,
    Uvx,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct AcpProviderPresetHint {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub api_key_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub upstream_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub upstream_auth_header: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub upstream_auth_prefix: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub upstream_env_url_var: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub upstream_env_key_var: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub config_host_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub notes: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct AcpRegistryEntryDto {
    pub id: String,
    pub name: String,
    pub version: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub repository: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub website: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub license: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub icon: Option<String>,
    pub supported_methods: Vec<String>,
    pub installed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub installed_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub installed_method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub installed_command: Option<String>,
    #[serde(default)]
    pub installed_args: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub on_path_command: Option<String>,
    /// Default executable name declared by the registry distribution for this host
    /// (e.g. `antigravity` from `distribution.binary.<target>.cmd` or package bin name).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub default_command: Option<String>,
    /// Default CLI arguments declared by the registry distribution for this host
    /// (e.g. `["acp", "--process-per-session"]` or `["--acp"]`).
    #[serde(default)]
    pub default_args: Vec<String>,
    /// Default environment variables declared by the registry distribution for this host.
    #[serde(default)]
    pub default_env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub preset_hint: Option<AcpProviderPresetHint>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ListAcpRegistryResponse {
    pub version: String,
    pub source: String,
    #[ts(type = "number")]
    pub fetched_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub refresh_error: Option<String>,
    pub agents: Vec<AcpRegistryEntryDto>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct InstallAcpAgentRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub method: Option<AcpInstallMethod>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct InstallAcpAgentResponse {
    pub id: String,
    pub name: String,
    pub version: String,
    pub method: String,
    pub install_dir: String,
    pub command: String,
    pub args: Vec<String>,
    #[ts(type = "Record<string, string>")]
    pub env: BTreeMap<String, String>,
    pub suggested_acp: AcpProviderDto,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub suggested_api_key_env: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ui_sse_event_envelopes_match_named_sse_payloads() {
        let delta = json!({
            "type": "run.step_delta",
            "data": {
                "run_id": "run-1", "agent_id": "worker", "step_seq": 7,
                "kind": "tool_call", "delta": "output"
            }
        });
        let memory = json!({
            "type": "memory.quarantined",
            "data": { "agent_id": null, "memory_id": "memory-1" }
        });
        let resync = json!({ "type": "resync_required", "data": {} });
        for expected in [delta, memory, resync] {
            let event: UiSseEvent = serde_json::from_value(expected.clone()).unwrap();
            assert_eq!(serde_json::to_value(event).unwrap(), expected);
        }
    }

    #[test]
    fn create_run_preserves_default_and_optional_fields() {
        let expected =
            json!({ "agent_id": "worker", "goal": "Review the patch", "mode": "readonly" });
        let request: CreateRunRequest = serde_json::from_value(expected.clone()).unwrap();
        assert_eq!(request.mode, RunMode::Readonly);
        assert!(request.preload_skills.is_empty());
        assert_eq!(serde_json::to_value(request).unwrap(), expected);
    }

    #[test]
    fn ui_run_detail_adds_optional_metadata_to_the_legacy_shape() {
        let legacy = json!({
            "run": {
                "id": "run-1", "agent_id": "worker", "mode": "readonly",
                "state": "QUEUED", "goal_summary": "Review", "step_count": 0,
                "prompt_tokens": 0, "cached_tokens": 0, "completion_tokens": 0, "updated_at": 2
            },
            "cache_hit_ratio": 0.0, "pending_approvals": []
        });
        let mut detail: UiRunDetailResponse = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(serde_json::to_value(&detail).unwrap(), legacy);

        detail.run.trigger_source = Some("cli".to_owned());
        detail.run.created_at = Some(1);
        detail.run.provenance_trust = Some(RunProvenanceTrust::Trusted);
        detail.goal = Some("Review the patch".to_owned());
        detail.parent_thread_run_id = Some("run-0".to_owned());
        let enriched = serde_json::to_value(detail).unwrap();
        assert_eq!(enriched["run"]["trigger_source"], "cli");
        assert_eq!(enriched["run"]["created_at"], 1);
        assert_eq!(enriched["run"]["provenance_trust"], "trusted");
        assert_eq!(enriched["goal"], "Review the patch");
        assert_eq!(enriched["parent_thread_run_id"], "run-0");
        let legacy_detail: crate::RunDetailResponse = serde_json::from_value(enriched).unwrap();
        assert_eq!(serde_json::to_value(legacy_detail).unwrap(), legacy);
    }

    #[test]
    fn secret_status_is_metadata_only() {
        let status = SecretStatus {
            key: "FENO_GITHUB_TOKEN".to_owned(),
            configured: true,
            updated_at: None,
            sources: Vec::new(),
        };
        assert_eq!(
            serde_json::to_value(status).unwrap(),
            json!({ "key": "FENO_GITHUB_TOKEN", "configured": true, "updated_at": null }),
        );
    }

    #[test]
    fn plugin_discovery_accepts_absent_or_null_descriptions() {
        let result: PluginDiscoveryResponse = serde_json::from_value(json!({
            "tools": [{ "name": "lookup" }],
            "events": [{ "name": "received", "description": null }]
        }))
        .unwrap();
        assert_eq!(result.tools[0].description, None);
        assert_eq!(result.events[0].description, None);
    }

    #[test]
    fn discovered_models_dtos_roundtrip_and_preserve_legacy_test_provider_shape() {
        let legacy: TestProviderResponse = serde_json::from_value(json!({
            "reachable": true,
            "status_code": 200,
            "latency_ms": 14,
            "models": ["qwen3:30b"],
            "message": "Connected"
        }))
        .unwrap();
        assert!(legacy.discovered_models.is_empty());
        let serialized_legacy = serde_json::to_value(&legacy).unwrap();
        assert!(serialized_legacy.get("discovered_models").is_none());

        let resp = ListDiscoveredModelsResponse {
            providers: vec![ProviderModelsDiscoveryDto {
                provider_id: "anthropic".into(),
                protocol: "anthropic_messages".into(),
                reachable: true,
                status_code: Some(200),
                latency_ms: 42,
                fetched_at_ms: 1_700_000_000_000,
                cached: false,
                models: vec![DiscoveredModelDto {
                    id: "claude-sonnet-4-5".into(),
                    display_name: Some("Claude Sonnet 4.5".into()),
                    description: None,
                    owned_by: Some("anthropic".into()),
                    context_window: Some(200_000),
                    max_output_tokens: Some(8192),
                    is_default: true,
                }],
                error: None,
                acp_agent: None,
            }],
            profile_availability: BTreeMap::from([
                ("primary".into(), ModelProfileAvailability::Available),
                ("stale".into(), ModelProfileAvailability::Unavailable),
            ]),
        };
        let encoded = serde_json::to_value(&resp).unwrap();
        assert_eq!(encoded["profile_availability"]["primary"], "available");
        assert_eq!(encoded["profile_availability"]["stale"], "unavailable");
        let decoded: ListDiscoveredModelsResponse = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, resp);
    }
}
