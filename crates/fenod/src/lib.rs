pub mod chat;
pub mod cli;
pub mod context;
pub mod control;
pub mod croft;
pub mod ingress;
pub mod mcp_host;
pub mod memory;
pub mod orchestrator;
pub mod policy;
pub mod providers;
pub mod routines;
pub mod skills;
pub mod store;

use anyhow::Result;
use async_trait::async_trait;
use feno_protocol::{
    ContentBlock, ContextPayload, DeltaKind, ModelOutput, RepoConfig, RunMode, ScmKind,
    ToolCallResult, ToolSpec,
};
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio_util::sync::CancellationToken;

// ============================================================================
// Shared Subsystem Trait Seams (Frozen in WP-1 for Parallel WP-3 / WP-4 / WP-5)
// ============================================================================

pub type StreamDeltaCallback = Arc<dyn Fn(DeltaKind, &str) + Send + Sync>;

#[async_trait]
pub trait ModelProvider: Send + Sync {
    fn model_id(&self) -> &str;
    fn max_context_tokens(&self) -> i64;
    async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput>;

    /// Returns the underlying `AcpProvider` when this model profile is backed by `protocol = "acp"`,
    /// allowing `Orchestrator` to run an ACP-native session loop for worker runs.
    fn as_acp_provider(&self) -> Option<&crate::providers::acp::AcpProvider> {
        None
    }

    /// Acquires the provider's shared concurrency semaphore permit (if wrapped in `SemaphoreProvider`)
    /// for long-running ACP worker sessions.
    async fn acquire_concurrency_permit(&self) -> Result<Option<tokio::sync::OwnedSemaphorePermit>> {
        Ok(None)
    }

    /// Streams incremental reasoning/text/tool-call deltas via `on_delta` while assembling
    /// the final atomic `ModelOutput`. Defaults to `complete()` for non-streaming/mock providers.
    async fn complete_streaming(
        &self,
        payload: &ContextPayload,
        on_delta: Option<StreamDeltaCallback>,
    ) -> Result<ModelOutput> {
        let out = self.complete(payload).await?;
        if let Some(cb) = on_delta {
            for block in &out.blocks {
                match block {
                    ContentBlock::Reasoning { text, .. } if !text.is_empty() => {
                        cb(DeltaKind::Reasoning, text);
                    }
                    ContentBlock::Text { text } if !text.is_empty() => {
                        cb(DeltaKind::Text, text);
                    }
                    ContentBlock::ToolUse { name, .. } => {
                        cb(DeltaKind::ToolCall, name);
                    }
                    _ => {}
                }
            }
        }
        Ok(out)
    }
}

#[derive(Debug, Clone)]
pub struct RepoSnapshotInfo {
    pub repo_id: String,
    pub remote_url: String,
    pub mirror_path: PathBuf,
    pub indexed_head_sha: String,
    pub repomap_text: String,
}

#[derive(Debug, Clone)]
pub struct DocSearchHit {
    pub owner_kind: String,
    pub owner_id: String,
    pub path_or_topic: String,
    pub snippet: String,
}

#[async_trait]
pub trait ContextProvider: Send + Sync {
    /// Polls/clones the bare git mirror, rebuilds the Tree-sitter repomap & FTS5 index if HEAD
    /// changed, and returns `Some(snapshot)` when a new HEAD was indexed (or on initial index).
    async fn refresh_repo(
        &self,
        agent_id: &str,
        repo: &RepoConfig,
    ) -> Result<Option<RepoSnapshotInfo>>;

    /// Returns the combined deterministic `# Repository Map` text across an agent's attached repos.
    async fn current_repomap(&self, agent_id: &str) -> Result<String>;

    /// Creates a detached git worktree on the host for an ephemeral `readonly` run, returning
    /// `(worktree_path, head_sha)`.
    async fn checkout_readonly_worktree(
        &self,
        repo_id: &str,
        run_id: &str,
    ) -> Result<(PathBuf, String)>;

    /// Removes a detached git worktree created for an ephemeral `readonly` run.
    async fn cleanup_readonly_worktree(&self, repo_id: &str, worktree_path: &Path) -> Result<()>;

    /// Initializes or fetches the persistent primary workspace directory for `mutating` runs.
    async fn ensure_primary_workspace(
        &self,
        agent_id: &str,
        workspace_dir: &Path,
    ) -> Result<Option<String>>;

    /// Lexical BM25 search across indexed Markdown docs and agent memory notes.
    async fn search_docs(
        &self,
        agent_id: &str,
        repo_id: Option<&str>,
        query: &str,
        limit: usize,
    ) -> Result<Vec<DocSearchHit>>;
}

#[async_trait]
pub trait CroftManager: Send + Sync {
    /// Lists guest tools exposed by `feno-croft`, automatically filtering out mutating tools
    /// when `mode == RunMode::Readonly`.
    async fn list_tools(&self, agent_id: &str, mode: RunMode) -> Result<Vec<ToolSpec>>;

    /// Executes a guest tool inside the agent's persistent primary croft (`Mutating`) or an
    /// ephemeral read-only worker croft (`Readonly`). Propagates `cancel` as MCP
    /// `notifications/cancelled`.
    #[allow(clippy::too_many_arguments)]
    async fn call_tool(
        &self,
        agent_id: &str,
        run_id: &str,
        mode: RunMode,
        readonly_worktree: Option<&Path>,
        tool_name: &str,
        call_id: &str,
        args: &Value,
        cancel: CancellationToken,
    ) -> Result<ToolCallResult>;

    /// Releases any ephemeral worker resources associated with `(agent_id, run_id)` on run exit.
    async fn release_run(&self, agent_id: &str, run_id: &str, mode: RunMode) -> Result<()>;

    /// Returns `(active_primary_crofts, active_ephemeral_crofts)` for `/v1/health`.
    fn active_counts(&self) -> (usize, usize);

    /// Launches or connects to a run-scoped croft sandbox configured with `options` and upgrades
    /// an RPC stream into a raw bidirectional ACP stdio tunnel via `feno/acp_exec`.
    #[allow(clippy::too_many_arguments)]
    async fn open_acp_stream(
        &self,
        _agent_id: &str,
        _run_id: &str,
        _mode: RunMode,
        _readonly_worktree: Option<&Path>,
        _exec_req: &feno_protocol::FenoAcpExecRequest,
        _options: &crate::croft::AcpCroftOptions,
        _startup_timeout: std::time::Duration,
    ) -> Result<crate::croft::CroftAcpStream> {
        anyhow::bail!("CroftManager implementation does not support sandboxed ACP streams")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyDecision {
    Autonomous,
    RequireApproval,
    Deny,
}

pub trait PolicyEvaluator: Send + Sync {
    fn evaluate(&self, mode: RunMode, tool_name: &str, args: &Value) -> (PolicyDecision, String);
}

#[derive(Debug, Clone)]
pub struct ToolCallContext {
    pub agent_id: String,
    pub run_id: String,
    pub mode: RunMode,
    pub repo_id: Option<String>,
    pub readonly_worktree: Option<PathBuf>,
    pub call_id: String,
    pub cancel: CancellationToken,
}

#[async_trait]
pub trait ToolRouter: Send + Sync {
    /// Bind live host policy before applying any per-routine restrictions.
    fn bind_agent_policy(
        &self,
        _agent_id: &str,
        policy: Arc<dyn PolicyEvaluator>,
    ) -> Arc<dyn PolicyEvaluator> {
        policy
    }

    /// Returns deterministically sorted `ToolSpec`s (guest + host tools) allowed for `(agent_id, mode)`.
    async fn tool_specs(&self, agent_id: &str, mode: RunMode) -> Result<Vec<ToolSpec>>;

    /// Routes a tool invocation either to `CroftManager` (`fs.*`, `search.*`, `shell.*`) or
    /// host-side executors (`git.history`, `git.remote.*`, `scm.*`, `memory.*`).
    async fn dispatch(&self, ctx: &ToolCallContext, tool_name: &str, args: &Value)
        -> Result<String>;
}

#[derive(Debug, Clone)]
pub struct PullRequestSpec {
    pub scm_kind: Option<ScmKind>,
    pub repo_remote: String,
    pub api_base_url: Option<String>,
    pub token_env: Option<String>,
    pub head_branch: String,
    pub base_branch: String,
    pub title: String,
    pub body: String,
    pub draft: bool,
}

#[async_trait]
pub trait ScmProvider: Send + Sync {
    async fn open_pull_request(&self, spec: &PullRequestSpec) -> Result<String>;
}
