pub use crate::{
    PolicyDecision, PolicyEvaluator, PullRequestSpec, ScmProvider, ToolCallContext, ToolRouter,
};

use crate::{ContextProvider, HearthManager, store::StateStore};
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use hob_protocol::{
    AgentConfig, HobConfig, PolicyConfig, RepoConfig, RunMode, ToolSpec, canonicalize_tool_specs,
    expand_path, is_mutating_tool_name,
};
use reqwest::Client;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::process::Command;
use tracing::warn;

/// Computes the deterministic host directory for an agent's persistent primary workspace,
/// matching `PodmanHearthManager::primary_workspace_dir`.
pub fn primary_workspace_dir(workspace_root: &Path, agent_id: &str) -> PathBuf {
    workspace_root
        .join(sanitize_agent_identifier(agent_id))
        .join("workspace")
}

fn sanitize_agent_identifier(raw: &str) -> String {
    let out: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = out.trim_matches('-');
    if trimmed.is_empty() {
        "default".to_string()
    } else {
        trimmed.to_string()
    }
}

fn compile_policy_globs(patterns: &[String]) -> Result<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for pat in patterns {
        let trimmed = pat.trim();
        if trimmed.is_empty() {
            continue;
        }
        let glob = GlobBuilder::new(trimmed)
            .literal_separator(false)
            .build()
            .with_context(|| format!("invalid policy glob pattern '{trimmed}'"))?;
        builder.add(glob);
    }
    builder.build().context("failed building policy GlobSet")
}

/// Glob-based house-rule policy evaluator enforcing strict precedence:
/// 1. `Readonly` mode mutating-tool block (`Deny`)
/// 2. `deny` globs (`Deny`)
/// 3. `require_approval` globs (`RequireApproval` + concise `risk_summary`)
/// 4. `autonomous` globs (`Autonomous`)
/// 5. Unmatched default (`Deny`)
#[derive(Debug, Clone)]
pub struct GlobPolicyEvaluator {
    autonomous: GlobSet,
    require_approval: GlobSet,
    deny: GlobSet,
}

impl GlobPolicyEvaluator {
    pub fn from_config(cfg: &PolicyConfig) -> Result<Self> {
        Ok(Self {
            autonomous: compile_policy_globs(&cfg.autonomous)?,
            require_approval: compile_policy_globs(&cfg.require_approval)?,
            deny: compile_policy_globs(&cfg.deny)?,
        })
    }
}

impl PolicyEvaluator for GlobPolicyEvaluator {
    fn evaluate(&self, mode: RunMode, tool_name: &str, args: &Value) -> (PolicyDecision, String) {
        if mode == RunMode::Readonly && is_mutating_tool_name(tool_name) {
            return (
                PolicyDecision::Deny,
                "mutating tool forbidden in readonly run".to_string(),
            );
        }

        if self.deny.is_match(tool_name) {
            return (
                PolicyDecision::Deny,
                format!("tool '{tool_name}' matched agent deny policy"),
            );
        }

        if self.require_approval.is_match(tool_name) {
            return (
                PolicyDecision::RequireApproval,
                summarize_tool_risk(tool_name, args),
            );
        }

        if self.autonomous.is_match(tool_name) {
            return (
                PolicyDecision::Autonomous,
                format!("tool '{tool_name}' allowed autonomously"),
            );
        }

        (
            PolicyDecision::Deny,
            "tool not matched by agent autonomous/approval policy".to_string(),
        )
    }
}

/// Produces a concise human-readable risk summary for approval prompts and outbound webhooks.
pub fn summarize_tool_risk(tool_name: &str, args: &Value) -> String {
    let mut details = Vec::new();
    for key in [
        "repo_id",
        "remote",
        "branch",
        "head_branch",
        "base_branch",
        "title",
        "topic",
        "path",
        "cmd",
    ] {
        if let Some(val) = args.get(key).and_then(Value::as_str) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                let display: String = trimmed.chars().take(80).collect();
                details.push(format!("{key}={display}"));
            }
        }
    }

    if details.is_empty() {
        format!("Requires operator approval to execute '{tool_name}'")
    } else {
        format!(
            "Requires operator approval to execute '{tool_name}' ({})",
            details.join(", ")
        )
    }
}

// ============================================================================
// GitHub REST API v1 SCM Adapter
// ============================================================================

#[derive(Debug, Clone)]
pub struct GitHubScmProvider {
    client: Client,
}

impl GitHubScmProvider {
    pub fn new(client: Client) -> Self {
        Self { client }
    }
}

impl Default for GitHubScmProvider {
    fn default() -> Self {
        Self::new(Client::new())
    }
}

/// Extracts `(owner, repo)` from GitHub SSH (`git@github.com:owner/repo.git`,
/// `ssh://git@github.com/owner/repo.git`) or HTTP(S) (`https://github.com/owner/repo(.git)`) URLs.
pub fn parse_github_owner_repo(remote: &str) -> Result<(String, String)> {
    let trimmed = remote.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        bail!("repository remote URL cannot be empty");
    }

    let path_part = if let Some(after_scheme) = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .or_else(|| trimmed.strip_prefix("ssh://"))
        .or_else(|| trimmed.strip_prefix("git://"))
    {
        let (_, rest) = after_scheme
            .split_once('/')
            .ok_or_else(|| anyhow!("remote URL '{remote}' missing '/owner/repo' path"))?;
        rest
    } else if let Some((host_part, colon_path)) = trimmed.split_once(':') {
        if host_part.contains('/') || host_part.is_empty() {
            bail!("unsupported git remote format '{remote}'");
        }
        colon_path.trim_start_matches('/')
    } else {
        bail!("unsupported git remote format '{remote}'; expected SSH or HTTPS repository URL");
    };

    let without_git = path_part.strip_suffix(".git").unwrap_or(path_part);
    let segments: Vec<&str> = without_git
        .split('/')
        .filter(|seg| !seg.trim().is_empty())
        .collect();

    if segments.len() < 2 {
        bail!("could not parse GitHub owner/repo from remote '{remote}'");
    }

    let owner = segments[segments.len() - 2].trim();
    let repo = segments[segments.len() - 1].trim();
    if owner.is_empty() || repo.is_empty() {
        bail!("empty owner or repository name in remote '{remote}'");
    }

    Ok((owner.to_string(), repo.to_string()))
}

#[async_trait]
impl ScmProvider for GitHubScmProvider {
    async fn open_pull_request(&self, spec: &PullRequestSpec) -> Result<String> {
        let (owner, repo) = parse_github_owner_repo(&spec.repo_remote)?;
        let token_env = spec
            .token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("GITHUB_TOKEN");

        let token = std::env::var(token_env)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                anyhow!(
                    "SCM token environment variable '{token_env}' is not set or empty on host"
                )
            })?;

        let api_base = spec
            .api_base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("https://api.github.com")
            .trim_end_matches('/');

        let url = format!("{api_base}/repos/{owner}/{repo}/pulls");
        let body = json!({
            "title": spec.title,
            "head": spec.head_branch,
            "base": spec.base_branch,
            "body": spec.body,
            "draft": spec.draft,
        });

        let resp = self
            .client
            .post(&url)
            .header("Authorization", format!("Bearer {token}"))
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", "hobd/0.1")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .json(&body)
            .send()
            .await
            .with_context(|| format!("failed sending GitHub pull request POST to {url}"))?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!(
                "GitHub pull request creation failed with HTTP {}: {}",
                status.as_u16(),
                text.trim()
            );
        }

        let parsed: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "raw": text }));
        let summary = json!({
            "owner": owner,
            "repo": repo,
            "number": parsed.get("number").cloned().unwrap_or(Value::Null),
            "html_url": parsed
                .get("html_url")
                .or_else(|| parsed.get("url"))
                .cloned()
                .unwrap_or(Value::Null),
            "state": parsed.get("state").cloned().unwrap_or_else(|| json!("open")),
            "head": spec.head_branch,
            "base": spec.base_branch,
            "draft": spec.draft,
        });

        Ok(serde_json::to_string(&summary)?)
    }
}

/// Fires outbound approval/notification webhooks on the host.
/// Non-fatal on HTTP or network errors so an unreachable local webhook never crashes a run.
pub async fn fire_notify_webhooks(client: &Client, urls: &[String], payload: &Value) {
    for raw_url in urls {
        let url = raw_url.trim();
        if url.is_empty() {
            continue;
        }
        match client
            .post(url)
            .timeout(Duration::from_secs(5))
            .json(payload)
            .send()
            .await
        {
            Ok(resp) if !resp.status().is_success() => {
                warn!(
                    webhook_url = %url,
                    status = resp.status().as_u16(),
                    "notify_webhook returned non-2xx HTTP status"
                );
            }
            Ok(_) => {}
            Err(err) => {
                warn!(
                    webhook_url = %url,
                    error = %err,
                    "failed delivering notify_webhook (non-fatal)"
                );
            }
        }
    }
}

// ============================================================================
// Host & Hearth Combined Tool Router
// ============================================================================

pub fn is_host_tool(tool_name: &str) -> bool {
    matches!(
        tool_name,
        "git.history"
            | "memory.search_docs"
            | "memory.upsert_note"
            | "git.remote.push_branch"
            | "scm.open_pull_request"
    )
}

/// Returns the canonicalized host-only `ToolSpec` definitions for `mode`.
/// Mutating host tools (`memory.upsert_note`, `git.remote.push_branch`, `scm.open_pull_request`)
/// are strictly omitted when `mode == RunMode::Readonly`.
pub fn host_tool_specs(mode: RunMode) -> Vec<ToolSpec> {
    let mut specs = vec![
        ToolSpec {
            name: "git.history".to_string(),
            description: "Inspect recent git commit history from the repository.".to_string(),
            json_schema: json!({
                "type": "object",
                "properties": {
                    "repo_id": {
                        "type": "string",
                        "description": "Optional attached repository identifier."
                    },
                    "rev": {
                        "type": "string",
                        "description": "Revision or branch to inspect (defaults to HEAD)."
                    },
                    "max_count": {
                        "type": "integer",
                        "description": "Maximum number of commits to return (1..100, default 20)."
                    },
                    "path": {
                        "type": "string",
                        "description": "Optional relative file or directory path filter."
                    }
                },
                "additionalProperties": false
            }),
        },
        ToolSpec {
            name: "memory.search_docs".to_string(),
            description:
                "Lexical BM25 search across indexed repository Markdown documentation and agent memory notes."
                    .to_string(),
            json_schema: json!({
                "type": "object",
                "required": ["query"],
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Keywords or phrase to search."
                    },
                    "repo_id": {
                        "type": "string",
                        "description": "Optional repository ID filter."
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Maximum number of matches to return (1..50, default 10)."
                    }
                },
                "additionalProperties": false
            }),
        },
    ];

    if mode == RunMode::Mutating {
        specs.push(ToolSpec {
            name: "memory.upsert_note".to_string(),
            description:
                "Create or update a persistent agent memory note indexed in FTS5.".to_string(),
            json_schema: json!({
                "type": "object",
                "required": ["topic", "body"],
                "properties": {
                    "topic": {
                        "type": "string",
                        "description": "Unique topic key for this agent note."
                    },
                    "body": {
                        "type": "string",
                        "description": "Markdown content of the note."
                    },
                    "pinned": {
                        "type": "boolean",
                        "description": "When true, pins this note into the semi-static active goal prompt block."
                    }
                },
                "additionalProperties": false
            }),
        });

        specs.push(ToolSpec {
            name: "git.remote.push_branch".to_string(),
            description:
                "Push a non-protected feature branch from the primary workspace to the configured remote on the host (force-push and protected default branches are refused)."
                    .to_string(),
            json_schema: json!({
                "type": "object",
                "required": ["branch"],
                "properties": {
                    "branch": {
                        "type": "string",
                        "description": "Local feature branch name to push (e.g. 'fix/issue-42')."
                    },
                    "remote": {
                        "type": "string",
                        "description": "Optional remote name ('origin' uses the configured repository remote)."
                    },
                    "repo_id": {
                        "type": "string",
                        "description": "Optional repository ID when the agent has multiple attached repos."
                    },
                    "force": {
                        "type": "boolean",
                        "description": "Must be false or omitted; force-pushing is forbidden."
                    }
                },
                "additionalProperties": false
            }),
        });

        specs.push(ToolSpec {
            name: "scm.open_pull_request".to_string(),
            description:
                "Open a pull request against the configured upstream repository via host credentials."
                    .to_string(),
            json_schema: json!({
                "type": "object",
                "required": ["title", "head_branch"],
                "properties": {
                    "title": {
                        "type": "string",
                        "description": "Pull request title."
                    },
                    "head_branch": {
                        "type": "string",
                        "description": "Pushed source branch name."
                    },
                    "base_branch": {
                        "type": "string",
                        "description": "Target base branch (defaults to repository watched branch or 'main')."
                    },
                    "body": {
                        "type": "string",
                        "description": "Pull request description markdown."
                    },
                    "draft": {
                        "type": "boolean",
                        "description": "Whether to open as a draft pull request."
                    },
                    "repo_id": {
                        "type": "string",
                        "description": "Optional repository ID when the agent has multiple attached repos."
                    }
                },
                "additionalProperties": false
            }),
        });
    }

    canonicalize_tool_specs(specs)
}

pub struct HostAndHearthToolRouter {
    store: StateStore,
    context: Arc<dyn ContextProvider>,
    hearth: Arc<dyn HearthManager>,
    scm: Arc<dyn ScmProvider>,
    workspace_root: PathBuf,
    agent_repos: HashMap<String, Vec<RepoConfig>>,
    allowed_protected_branches: HashMap<String, HashSet<String>>,
}

impl HostAndHearthToolRouter {
    pub fn new(
        store: StateStore,
        context: Arc<dyn ContextProvider>,
        hearth: Arc<dyn HearthManager>,
        scm: Arc<dyn ScmProvider>,
        workspace_root: PathBuf,
        agents: &[AgentConfig],
    ) -> Self {
        let mut agent_repos = HashMap::with_capacity(agents.len());
        for agent in agents {
            agent_repos.insert(agent.id.clone(), agent.repos.clone());
        }
        Self {
            store,
            context,
            hearth,
            scm,
            workspace_root,
            agent_repos,
            allowed_protected_branches: HashMap::new(),
        }
    }

    pub fn from_config(
        store: StateStore,
        context: Arc<dyn ContextProvider>,
        hearth: Arc<dyn HearthManager>,
        scm: Arc<dyn ScmProvider>,
        cfg: &HobConfig,
    ) -> Self {
        Self::new(
            store,
            context,
            hearth,
            scm,
            expand_path(&cfg.daemon.worktree_dir),
            &cfg.agents,
        )
    }

    /// Explicitly permits pushing directly to a specific branch for `(agent_id, branch)`.
    /// By default, `main`, `master`, and all `repo.watch_branches` are protected.
    pub fn with_allowed_protected_branch(
        mut self,
        agent_id: impl Into<String>,
        branch: impl Into<String>,
    ) -> Self {
        self.allowed_protected_branches
            .entry(agent_id.into())
            .or_default()
            .insert(branch.into());
        self
    }

    fn resolve_repo_config<'a>(
        &'a self,
        agent_id: &str,
        requested_repo_id: Option<&str>,
    ) -> Result<Option<&'a RepoConfig>> {
        let Some(repos) = self.agent_repos.get(agent_id) else {
            return Ok(None);
        };
        if repos.is_empty() {
            return Ok(None);
        }
        if let Some(rid) = requested_repo_id.map(str::trim).filter(|s| !s.is_empty()) {
            let found = repos
                .iter()
                .find(|r| r.id == rid)
                .ok_or_else(|| anyhow!("unknown repo_id '{rid}' for agent '{agent_id}'"))?;
            return Ok(Some(found));
        }
        Ok(repos.first())
    }

    fn is_branch_protected(
        &self,
        agent_id: &str,
        repo_cfg: Option<&RepoConfig>,
        branch: &str,
    ) -> bool {
        if self
            .allowed_protected_branches
            .get(agent_id)
            .is_some_and(|allowed| allowed.contains(branch))
        {
            return false;
        }
        if matches!(branch, "main" | "master") {
            return true;
        }
        if let Some(repo) = repo_cfg
            && repo.watch_branches.iter().any(|wb| wb.trim() == branch)
        {
            return true;
        }
        false
    }

    async fn exec_git_history(&self, ctx: &ToolCallContext, args: &Value) -> Result<String> {
        let rev = args
            .get("rev")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("HEAD");
        if rev.starts_with('-') {
            bail!("invalid revision '{rev}': cannot start with '-'");
        }

        let max_count = args
            .get("max_count")
            .and_then(Value::as_u64)
            .unwrap_or(20)
            .clamp(1, 100);

        let path_filter = args
            .get("path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(p) = path_filter
            && p.starts_with('-')
        {
            bail!("invalid path filter '{p}': cannot start with '-'");
        }

        let req_repo_id = args
            .get("repo_id")
            .and_then(Value::as_str)
            .or(ctx.repo_id.as_deref());

        let target_git_dir = if ctx.mode == RunMode::Readonly
            && let Some(wt) = &ctx.readonly_worktree
            && wt.exists()
        {
            wt.clone()
        } else {
            let primary_ws = primary_workspace_dir(&self.workspace_root, &ctx.agent_id);
            if ctx.mode == RunMode::Mutating && primary_ws.join(".git").exists() {
                primary_ws
            } else if let Some(repo_cfg) =
                self.resolve_repo_config(&ctx.agent_id, req_repo_id)?
                && let Some(snap) = self.store.get_repo_snapshot(&repo_cfg.id).await?
                && snap.mirror_path.exists()
            {
                snap.mirror_path
            } else if let Some(rid) = req_repo_id
                && let Some(snap) = self.store.get_repo_snapshot(rid).await?
                && snap.mirror_path.exists()
            {
                snap.mirror_path
            } else if primary_ws.join(".git").exists() {
                primary_ws
            } else {
                bail!(
                    "no initialized git workspace or mirror available for agent '{}'",
                    ctx.agent_id
                );
            }
        };

        let mut cmd = Command::new("git");
        cmd.arg("-C")
            .arg(&target_git_dir)
            .arg("log")
            .arg(format!("-n{max_count}"))
            .arg("--date=iso-strict")
            .arg("--pretty=format:%H %ad %an <%ae> %s")
            .arg(rev);
        if let Some(p) = path_filter {
            cmd.arg("--").arg(p);
        }
        cmd.env("GIT_TERMINAL_PROMPT", "0")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let output = tokio::select! {
            biased;
            () = ctx.cancel.cancelled() => bail!("git.history cancelled"),
            res = cmd.output() => res.context("failed spawning git log")?,
        };

        if !output.status.success() {
            bail!(
                "git log failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }

        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    }

    async fn exec_memory_search_docs(&self, ctx: &ToolCallContext, args: &Value) -> Result<String> {
        let query = args
            .get("query")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("memory.search_docs requires a non-empty 'query' string"))?;

        let limit = args
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(10)
            .clamp(1, 50) as usize;

        let repo_filter = args
            .get("repo_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(ctx.repo_id.as_deref());

        let hits = self
            .context
            .search_docs(&ctx.agent_id, repo_filter, query, limit)
            .await?;

        if hits.is_empty() {
            return Ok("No matching documents or notes found.".to_string());
        }

        let items: Vec<Value> = hits
            .into_iter()
            .map(|h| {
                json!({
                    "owner_kind": h.owner_kind,
                    "owner_id": h.owner_id,
                    "path_or_topic": h.path_or_topic,
                    "snippet": h.snippet,
                })
            })
            .collect();

        Ok(serde_json::to_string_pretty(&items)?)
    }

    async fn exec_memory_upsert_note(&self, ctx: &ToolCallContext, args: &Value) -> Result<String> {
        let topic = args
            .get("topic")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("memory.upsert_note requires a non-empty 'topic' string"))?;
        let body = args
            .get("body")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("memory.upsert_note requires a 'body' string"))?;
        let pinned = args
            .get("pinned")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        let note_id = self
            .store
            .upsert_agent_note(&ctx.agent_id, topic, body, pinned)
            .await?;

        let out = serde_json::to_string(&json!({
            "note_id": note_id,
            "topic": topic,
            "pinned": pinned,
        }))?;
        self.store
            .record_tool_receipt(&ctx.run_id, &ctx.call_id, "memory.upsert_note", &out, false)
            .await?;
        Ok(out)
    }

    async fn exec_git_push_branch(&self, ctx: &ToolCallContext, args: &Value) -> Result<String> {
        if args.get("force").and_then(Value::as_bool) == Some(true) {
            bail!("force-pushing is strictly forbidden by host policy");
        }

        let raw_branch = args
            .get("branch")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("git.remote.push_branch requires a non-empty 'branch'"))?;

        let branch = raw_branch
            .strip_prefix("refs/heads/")
            .unwrap_or(raw_branch);

        if branch.is_empty()
            || branch.starts_with('-')
            || branch.starts_with('+')
            || branch.contains(':')
            || branch.contains("..")
            || branch.chars().any(char::is_whitespace)
        {
            bail!("invalid branch name '{raw_branch}' (refspecs and force prefixes are forbidden)");
        }

        let req_repo_id = args
            .get("repo_id")
            .and_then(Value::as_str)
            .or(ctx.repo_id.as_deref());
        let repo_cfg = self.resolve_repo_config(&ctx.agent_id, req_repo_id)?;

        if self.is_branch_protected(&ctx.agent_id, repo_cfg, branch) {
            bail!(
                "refusing to push directly to protected/watched default branch '{branch}'"
            );
        }

        let requested_remote = args
            .get("remote")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let push_target = match (repo_cfg, requested_remote) {
            (Some(cfg), None | Some("origin")) => cfg.remote.clone(),
            (Some(cfg), Some(rem)) if rem == cfg.remote => cfg.remote.clone(),
            (Some(cfg), Some(other)) => {
                bail!(
                    "refusing to push to unconfigured remote '{other}' for repo '{}' (expected 'origin' or configured remote)",
                    cfg.id
                );
            }
            (None, Some(rem)) => {
                if rem.starts_with('-')
                    || rem.contains("://")
                    || rem.contains('@')
                    || rem.starts_with('/')
                {
                    bail!(
                        "refusing to push to ad-hoc remote URL '{rem}' when no [[agents.repos]] is configured"
                    );
                }
                rem.to_string()
            }
            (None, None) => "origin".to_string(),
        };

        let primary_ws = primary_workspace_dir(&self.workspace_root, &ctx.agent_id);
        if !primary_ws.join(".git").exists() {
            bail!(
                "primary workspace git repository does not exist at {}",
                primary_ws.display()
            );
        }

        let refspec = format!("refs/heads/{branch}:refs/heads/{branch}");
        let mut cmd = Command::new("git");
        cmd.arg("-C")
            .arg(&primary_ws)
            .args(["push", "--porcelain", "--", &push_target, &refspec])
            .env("GIT_TERMINAL_PROMPT", "0")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let output = tokio::select! {
            biased;
            () = ctx.cancel.cancelled() => bail!("git.remote.push_branch cancelled"),
            res = cmd.output() => res.context("failed spawning git push")?,
        };

        if !output.status.success() {
            bail!(
                "git push failed for branch '{branch}': {}",
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }

        // Also refresh the local bare mirror if configured so subsequent readonly worktrees see the pushed ref.
        if let Some(cfg) = repo_cfg {
            let _ = self.context.refresh_repo(&ctx.agent_id, cfg).await;
        }

        let out = serde_json::to_string(&json!({
            "pushed": true,
            "branch": branch,
            "stdout": String::from_utf8_lossy(&output.stdout).trim(),
        }))?;
        self.store
            .record_tool_receipt(
                &ctx.run_id,
                &ctx.call_id,
                "git.remote.push_branch",
                &out,
                false,
            )
            .await?;
        Ok(out)
    }

    async fn exec_scm_open_pr(&self, ctx: &ToolCallContext, args: &Value) -> Result<String> {
        let title = args
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("scm.open_pull_request requires a non-empty 'title'"))?
            .to_string();

        let head_branch = args
            .get("head_branch")
            .or_else(|| args.get("head"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("scm.open_pull_request requires a non-empty 'head_branch'"))?
            .to_string();

        let req_repo_id = args
            .get("repo_id")
            .and_then(Value::as_str)
            .or(ctx.repo_id.as_deref());
        let repo_cfg = self
            .resolve_repo_config(&ctx.agent_id, req_repo_id)?
            .ok_or_else(|| {
                anyhow!(
                    "agent '{}' has no configured [[agents.repos]] for scm.open_pull_request",
                    ctx.agent_id
                )
            })?;

        let base_branch = args
            .get("base_branch")
            .or_else(|| args.get("base"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| repo_cfg.watch_branches.first().cloned())
            .unwrap_or_else(|| "main".to_string());

        let body = args
            .get("body")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let draft = args
            .get("draft")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        let spec = PullRequestSpec {
            repo_remote: repo_cfg.remote.clone(),
            api_base_url: repo_cfg.scm_api_base_url.clone(),
            token_env: repo_cfg.scm_token_env.clone(),
            head_branch,
            base_branch,
            title,
            body,
            draft,
        };

        let out = self.scm.open_pull_request(&spec).await?;
        self.store
            .record_tool_receipt(
                &ctx.run_id,
                &ctx.call_id,
                "scm.open_pull_request",
                &out,
                false,
            )
            .await?;
        Ok(out)
    }
}

#[async_trait]
impl ToolRouter for HostAndHearthToolRouter {
    async fn tool_specs(&self, agent_id: &str, mode: RunMode) -> Result<Vec<ToolSpec>> {
        let guest_specs = self.hearth.list_tools(agent_id, mode).await?;
        let host_specs = host_tool_specs(mode);

        let host_names: HashSet<String> = host_specs.iter().map(|s| s.name.clone()).collect();
        let combined = guest_specs
            .into_iter()
            .filter(|g| !host_names.contains(&g.name))
            .chain(host_specs);

        Ok(canonicalize_tool_specs(combined))
    }

    async fn dispatch(
        &self,
        ctx: &ToolCallContext,
        tool_name: &str,
        args: &Value,
    ) -> Result<String> {
        if ctx.mode == RunMode::Readonly && is_mutating_tool_name(tool_name) {
            bail!(
                "mutating tool '{tool_name}' is forbidden in readonly run '{}'",
                ctx.run_id
            );
        }

        // Hard Invariant #4: Check SQLite tool receipt before executing so crash recovery is idempotent.
        if let Some((stored_output, is_error)) = self
            .store
            .get_tool_receipt(&ctx.run_id, &ctx.call_id)
            .await?
        {
            if is_error {
                bail!("{stored_output}");
            }
            return Ok(stored_output);
        }

        match tool_name {
            "git.history" => self.exec_git_history(ctx, args).await,
            "memory.search_docs" => self.exec_memory_search_docs(ctx, args).await,
            "memory.upsert_note" => self.exec_memory_upsert_note(ctx, args).await,
            "git.remote.push_branch" => self.exec_git_push_branch(ctx, args).await,
            "scm.open_pull_request" => self.exec_scm_open_pr(ctx, args).await,
            _ => {
                let res = self
                    .hearth
                    .call_tool(
                        &ctx.agent_id,
                        &ctx.run_id,
                        ctx.mode,
                        ctx.readonly_worktree.as_deref(),
                        tool_name,
                        &ctx.call_id,
                        args,
                        ctx.cancel.clone(),
                    )
                    .await?;
                let text = res.combined_text();
                if res.is_error {
                    bail!("{text}");
                }
                Ok(text)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::ZeroVectorContextEngine;
    use hob_protocol::{HearthConfig, HearthKind, NetworkMode, ToolCallResult};
    use std::{
        process::Command as StdCommand,
        sync::atomic::{AtomicUsize, Ordering},
    };
    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, method, path},
    };

    struct MockHearth {
        tools: Vec<ToolSpec>,
    }

    #[async_trait]
    impl HearthManager for MockHearth {
        async fn list_tools(&self, _agent_id: &str, mode: RunMode) -> Result<Vec<ToolSpec>> {
            let filtered = self
                .tools
                .iter()
                .filter(|t| mode == RunMode::Mutating || !is_mutating_tool_name(&t.name))
                .cloned();
            Ok(canonicalize_tool_specs(filtered))
        }

        async fn call_tool(
            &self,
            _agent_id: &str,
            _run_id: &str,
            _mode: RunMode,
            _readonly_worktree: Option<&Path>,
            tool_name: &str,
            _call_id: &str,
            _args: &Value,
            _cancel: CancellationToken,
        ) -> Result<ToolCallResult> {
            Ok(ToolCallResult::ok_text(format!("guest:{tool_name}"), None))
        }

        async fn release_run(&self, _agent_id: &str, _run_id: &str, _mode: RunMode) -> Result<()> {
            Ok(())
        }

        fn active_counts(&self) -> (usize, usize) {
            (1, 0)
        }
    }

    struct CountingScm {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl ScmProvider for CountingScm {
        async fn open_pull_request(&self, spec: &PullRequestSpec) -> Result<String> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(format!(
                "{{\"pr\":{n},\"head\":\"{}\",\"base\":\"{}\"}}",
                spec.head_branch, spec.base_branch
            ))
        }
    }

    fn git_sync(dir: &Path, args: &[&str]) {
        let out = StdCommand::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[test]
    fn glob_policy_precedence_and_readonly_override() {
        let policy = GlobPolicyEvaluator::from_config(&PolicyConfig {
            autonomous: vec!["fs.*".into(), "git.*".into(), "scm.*".into()],
            require_approval: vec!["git.remote.*".into(), "scm.open_pull_request".into()],
            deny: vec!["git.remote.force_push".into(), "scm.merge_*".into()],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        })
        .unwrap();

        // 1. Readonly mode blocks mutating tools even when matched by autonomous!
        let (dec_ro, reason_ro) =
            policy.evaluate(RunMode::Readonly, "fs.apply_patch", &json!({"path": "a.rs"}));
        assert_eq!(dec_ro, PolicyDecision::Deny);
        assert!(reason_ro.contains("readonly"));

        // Readonly mode still allows non-mutating autonomous tools
        let (dec_ro_read, _) =
            policy.evaluate(RunMode::Readonly, "fs.read_range", &json!({"path": "a.rs"}));
        assert_eq!(dec_ro_read, PolicyDecision::Autonomous);

        // 2. Deny beats require_approval & autonomous
        let (dec_deny, _) =
            policy.evaluate(RunMode::Mutating, "git.remote.force_push", &json!({}));
        assert_eq!(dec_deny, PolicyDecision::Deny);

        // 3. RequireApproval beats autonomous and includes concise risk_summary
        let (dec_ap, risk) = policy.evaluate(
            RunMode::Mutating,
            "git.remote.push_branch",
            &json!({"branch": "fix/wal", "remote": "origin"}),
        );
        assert_eq!(dec_ap, PolicyDecision::RequireApproval);
        assert!(risk.contains("git.remote.push_branch"));
        assert!(risk.contains("branch=fix/wal"));

        // 4. Autonomous match
        let (dec_auto, _) = policy.evaluate(RunMode::Mutating, "git.history", &json!({}));
        assert_eq!(dec_auto, PolicyDecision::Autonomous);

        // 5. Unmatched fallback -> Deny
        let (dec_unmatched, reason_unmatched) =
            policy.evaluate(RunMode::Mutating, "unknown.tool", &json!({}));
        assert_eq!(dec_unmatched, PolicyDecision::Deny);
        assert!(reason_unmatched.contains("not matched"));
    }

    #[test]
    fn parses_github_owner_repo_across_ssh_and_https_formats() {
        assert_eq!(
            parse_github_owner_repo("git@github.com:org/core-repo.git").unwrap(),
            ("org".into(), "core-repo".into())
        );
        assert_eq!(
            parse_github_owner_repo("ssh://git@github.com/org/core-repo.git").unwrap(),
            ("org".into(), "core-repo".into())
        );
        assert_eq!(
            parse_github_owner_repo("https://github.com/octocat/hello-world").unwrap(),
            ("octocat".into(), "hello-world".into())
        );
        assert_eq!(
            parse_github_owner_repo("https://ghe.example.internal/team/service.git/").unwrap(),
            ("team".into(), "service".into())
        );
        assert!(parse_github_owner_repo("invalid-remote").is_err());
    }

    #[tokio::test]
    async fn github_scm_provider_creates_pr_against_mock_api() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/repos/acme/hob/pulls"))
            .and(header("authorization", "Bearer ghp_test_secret"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "number": 42,
                "html_url": "https://github.com/acme/hob/pull/42",
                "state": "open"
            })))
            .mount(&server)
            .await;

        // Unique env var name so parallel tests never race on environment state.
        let env_key = "HOB_TEST_GITHUB_TOKEN_WP5";
        // SAFETY: isolated unique env var used exclusively by this test.
        unsafe {
            std::env::set_var(env_key, "ghp_test_secret");
        }

        let scm = GitHubScmProvider::new(Client::new());
        let out = scm
            .open_pull_request(&PullRequestSpec {
                repo_remote: "git@github.com:acme/hob.git".into(),
                api_base_url: Some(server.uri()),
                token_env: Some(env_key.into()),
                head_branch: "fix/crash-recovery".into(),
                base_branch: "main".into(),
                title: "Fix mid-turn crash recovery".into(),
                body: "Ensures zero orphaned tool calls.".into(),
                draft: false,
            })
            .await
            .unwrap();

        let parsed: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(parsed["number"], 42);
        assert_eq!(parsed["html_url"], "https://github.com/acme/hob/pull/42");
    }

    #[tokio::test]
    async fn host_tool_router_enforces_readonly_branch_protection_and_receipt_idempotency() {
        let tmp = TempDir::new().unwrap();
        let upstream_bare = tmp.path().join("upstream.git");
        std::fs::create_dir_all(&upstream_bare).unwrap();
        git_sync(&upstream_bare, &["init", "--bare", "-b", "main"]);

        // Seed upstream bare repo via a temporary working copy
        let seed_dir = tmp.path().join("seed");
        std::fs::create_dir_all(&seed_dir).unwrap();
        git_sync(&seed_dir, &["init", "-b", "main"]);
        git_sync(&seed_dir, &["config", "user.email", "hob@example.com"]);
        git_sync(&seed_dir, &["config", "user.name", "Hob"]);
        std::fs::write(seed_dir.join("README.md"), "# Hob Architecture\n").unwrap();
        git_sync(&seed_dir, &["add", "."]);
        git_sync(&seed_dir, &["commit", "-m", "initial commit"]);
        git_sync(
            &seed_dir,
            &["remote", "add", "origin", upstream_bare.to_str().unwrap()],
        );
        git_sync(&seed_dir, &["push", "origin", "main"]);

        let repo_cfg = RepoConfig {
            id: "core-repo".into(),
            remote: upstream_bare.to_string_lossy().into_owned(),
            poll_interval: "5m".into(),
            watch_branches: vec!["main".into(), "release".into()],
            repomap_token_budget: 1024,
            docs_globs: vec!["README.md".into()],
            scm_token_env: None,
            scm_api_base_url: None,
        };

        let agent_cfg = AgentConfig {
            id: "agent-1".into(),
            system_prompt_file: "prompt.md".into(),
            gate_model: "m".into(),
            worker_model: "m".into(),
            compactor_model: None,
            escalation_model: None,
            escalation_failure_threshold: 3,
            heartbeat_interval: "20m".into(),
            max_steps_per_wake: 10,
            lease_ms: 60_000,
            watch_dirs: vec![],
            hearth: HearthConfig {
                kind: HearthKind::Podman,
                oci_runtime: None,
                image: "localhost/hob-hearth:latest".into(),
                cpus: 2,
                memory_mb: 2048,
                max_ephemeral_workers: 2,
                network_mode: NetworkMode::None,
                allowed_domains: vec![],
            },
            repos: vec![repo_cfg.clone()],
            policy: PolicyConfig {
                autonomous: vec!["*".into()],
                require_approval: vec![],
                deny: vec![],
                approval_ttl_ms: 60_000,
                notify_webhooks: vec![],
            },
        };

        let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
        store
            .upsert_agent("agent-1", "agent-1", HearthKind::Podman, None, None)
            .await
            .unwrap();
        let run_id = store
            .create_run_with_initial_turn(
                "agent-1",
                None,
                RunMode::Mutating,
                "Push fix",
                Some("core-repo"),
                "go",
            )
            .await
            .unwrap();

        let ws_root = tmp.path().join("worktrees");
        let context = Arc::new(ZeroVectorContextEngine::new(
            store.clone(),
            tmp.path().join("mirrors"),
            ws_root.clone(),
            std::slice::from_ref(&agent_cfg),
        ));
        context.refresh_repo("agent-1", &repo_cfg).await.unwrap();
        let primary_ws = primary_workspace_dir(&ws_root, "agent-1");
        context
            .ensure_primary_workspace("agent-1", &primary_ws)
            .await
            .unwrap();

        let hearth = Arc::new(MockHearth {
            tools: vec![
                ToolSpec {
                    name: "fs.read_range".into(),
                    description: "read".into(),
                    json_schema: json!({"type": "object"}),
                },
                ToolSpec {
                    name: "fs.apply_patch".into(),
                    description: "patch".into(),
                    json_schema: json!({"type": "object"}),
                },
            ],
        });
        let scm = Arc::new(CountingScm {
            calls: AtomicUsize::new(0),
        });
        let router = HostAndHearthToolRouter::new(
            store.clone(),
            context.clone(),
            hearth,
            scm.clone(),
            ws_root,
            &[agent_cfg],
        );

        // 1. Readonly tool_specs MUST omit all mutating tools and be sorted alphabetically
        let ro_specs = router.tool_specs("agent-1", RunMode::Readonly).await.unwrap();
        let ro_names: Vec<&str> = ro_specs.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(
            ro_names,
            vec!["fs.read_range", "git.history", "memory.search_docs"]
        );

        let mut_specs = router.tool_specs("agent-1", RunMode::Mutating).await.unwrap();
        let mut_names: Vec<&str> = mut_specs.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(
            mut_names,
            vec![
                "fs.apply_patch",
                "fs.read_range",
                "git.history",
                "git.remote.push_branch",
                "memory.search_docs",
                "memory.upsert_note",
                "scm.open_pull_request",
            ]
        );

        // 2. Create feature branch in primary workspace
        git_sync(&primary_ws, &["checkout", "-b", "fix/wal-lock"]);
        git_sync(&primary_ws, &["config", "user.email", "hob@example.com"]);
        git_sync(&primary_ws, &["config", "user.name", "Hob"]);
        std::fs::write(primary_ws.join("fix.txt"), "fixed\n").unwrap();
        git_sync(&primary_ws, &["add", "."]);
        git_sync(&primary_ws, &["commit", "-m", "fix wal lock"]);

        let base_ctx = ToolCallContext {
            agent_id: "agent-1".into(),
            run_id: run_id.clone(),
            mode: RunMode::Mutating,
            repo_id: Some("core-repo".into()),
            readonly_worktree: None,
            call_id: "call_push_bad".into(),
            cancel: CancellationToken::new(),
        };

        // Refuse --force, protected default branch 'main', and watched branch 'release'
        assert!(
            router
                .dispatch(
                    &base_ctx,
                    "git.remote.push_branch",
                    &json!({"branch": "fix/wal-lock", "force": true})
                )
                .await
                .is_err()
        );
        assert!(
            router
                .dispatch(
                    &base_ctx,
                    "git.remote.push_branch",
                    &json!({"branch": "main"})
                )
                .await
                .is_err()
        );
        assert!(
            router
                .dispatch(
                    &base_ctx,
                    "git.remote.push_branch",
                    &json!({"branch": "release"})
                )
                .await
                .is_err()
        );

        // Push feature branch succeeds
        let push_ctx = ToolCallContext {
            call_id: "call_push_1".into(),
            ..base_ctx.clone()
        };
        let push_res = router
            .dispatch(
                &push_ctx,
                "git.remote.push_branch",
                &json!({"branch": "fix/wal-lock"}),
            )
            .await
            .unwrap();
        assert!(push_res.contains("\"pushed\":true"));

        // Delete upstreambare repo to prove second call with same call_id returns SQLite receipt without re-running git push!
        std::fs::remove_dir_all(&upstream_bare).unwrap();
        let push_res_replay = router
            .dispatch(
                &push_ctx,
                "git.remote.push_branch",
                &json!({"branch": "fix/wal-lock"}),
            )
            .await
            .unwrap();
        assert_eq!(push_res, push_res_replay);

        // 3. scm.open_pull_request receipt idempotency
        let pr_ctx = ToolCallContext {
            call_id: "call_pr_1".into(),
            ..base_ctx
        };
        let pr_1 = router
            .dispatch(
                &pr_ctx,
                "scm.open_pull_request",
                &json!({"title": "Fix WAL", "head_branch": "fix/wal-lock"}),
            )
            .await
            .unwrap();
        let pr_2 = router
            .dispatch(
                &pr_ctx,
                "scm.open_pull_request",
                &json!({"title": "Fix WAL", "head_branch": "fix/wal-lock"}),
            )
            .await
            .unwrap();
        assert_eq!(pr_1, pr_2);
        assert_eq!(
            scm.calls.load(Ordering::SeqCst),
            1,
            "ScmProvider must be invoked only once due to tool receipt idempotency"
        );
    }
}
