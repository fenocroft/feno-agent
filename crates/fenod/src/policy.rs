pub use crate::{
    PolicyDecision, PolicyEvaluator, PullRequestSpec, ScmProvider, ToolCallContext, ToolRouter,
};

use crate::{
    ContextProvider, CroftManager,
    mcp_host::McpPluginManager,
    routines::tools::{
        HOST_TOOL_ROUTINES_LIST, HOST_TOOL_ROUTINES_PROPOSE, HOST_TOOL_ROUTINES_SET_CURSOR,
        exec_routines_list, exec_routines_propose, exec_routines_set_cursor, is_routine_host_tool,
        routine_host_tool_specs,
    },
    store::StateStore,
};
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use feno_protocol::{
    AgentConfig, AgentMcpAttachment, FenoConfig, PolicyConfig, RepoConfig, RunMode, ScmKind,
    ToolSpec, canonicalize_tool_specs, expand_path, is_mutating_tool_name,
};
use reqwest::Client;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, RwLock as StdRwLock},
    time::Duration,
};
use tokio::process::Command;
use tracing::warn;

/// Computes the deterministic host directory for an agent's persistent primary workspace,
/// matching `PodmanCroftManager::primary_workspace_dir`.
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

struct LivePluginPolicy {
    agent_id: String,
    manager: Arc<McpPluginManager>,
    base: Arc<dyn PolicyEvaluator>,
}

impl PolicyEvaluator for LivePluginPolicy {
    fn evaluate(&self, mode: RunMode, tool_name: &str, args: &Value) -> (PolicyDecision, String) {
        if tool_name.starts_with("mcp.")
            && let Some(policy) = self.manager.agent_policy(&self.agent_id)
        {
            return policy.evaluate(mode, tool_name, args);
        }
        self.base.evaluate(mode, tool_name, args)
    }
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

        // WP-10 Hard Invariant #3: `routines.propose` MUST ALWAYS require human approval
        // even if `autonomous = ["*"]` or `autonomous = ["routines.*"]`.
        if matches!(tool_name, HOST_TOOL_ROUTINES_PROPOSE | "skills.propose") {
            return (
                PolicyDecision::RequireApproval,
                summarize_tool_risk(tool_name, args),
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

        if tool_name == HOST_TOOL_WATCH_AND_SLEEP {
            return (
                PolicyDecision::Autonomous,
                "built-in host event watcher allowed autonomously".to_string(),
            );
        }

        if matches!(
            tool_name,
            HOST_TOOL_ROUTINES_LIST
                | HOST_TOOL_ROUTINES_SET_CURSOR
                | "skills.list"
                | "skills.activate"
                | "skills.read_reference"
                | "memory.search"
                | "memory.search_episodes"
        ) {
            return (
                PolicyDecision::Autonomous,
                format!("built-in host tool '{tool_name}' allowed autonomously"),
            );
        }

        (
            PolicyDecision::Deny,
            "tool not matched by agent autonomous/approval policy".to_string(),
        )
    }
}

/// Monotonic privilege-narrowing policy wrapper (`WP-10` Hard Invariant #1):
/// Rejects any tool outside `allow_only` globs immediately with `PolicyDecision::Deny`,
/// and delegates matched tools to `base` so `allow_only` can NEVER downgrade a `Deny` or
/// `RequireApproval` rule to `Autonomous`.
pub struct NarrowedPolicyEvaluator {
    base: Arc<dyn PolicyEvaluator>,
    allow_only: GlobSet,
}

impl NarrowedPolicyEvaluator {
    pub fn new(base: Arc<dyn PolicyEvaluator>, allow_only_patterns: &[String]) -> Result<Self> {
        Ok(Self {
            base,
            allow_only: compile_policy_globs(allow_only_patterns)?,
        })
    }
}

impl PolicyEvaluator for NarrowedPolicyEvaluator {
    fn evaluate(&self, mode: RunMode, tool_name: &str, args: &Value) -> (PolicyDecision, String) {
        if !self.allow_only.is_match(tool_name) {
            return (
                PolicyDecision::Deny,
                format!("Tool '{tool_name}' excluded by routine allow_only policy"),
            );
        }
        self.base.evaluate(mode, tool_name, args)
    }
}

/// Filters `ToolSpec`s against a routine's `allow_only` glob list while preserving canonical ordering.
pub fn filter_tool_specs_by_allow_only(
    specs: Vec<ToolSpec>,
    allow_only_patterns: &[String],
) -> Result<Vec<ToolSpec>> {
    let allow_set = compile_policy_globs(allow_only_patterns)?;
    Ok(canonicalize_tool_specs(
        specs.into_iter().filter(|s| allow_set.is_match(&s.name)),
    ))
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
        "issue_id",
        "id",
        "key",
        "project",
        "title",
        "topic",
        "path",
        "cmd",
    ] {
        if let Some(val) = args.get(key) {
            let scalar = match val {
                Value::String(s) => Some(s.trim().to_string()),
                Value::Number(n) => Some(n.to_string()),
                _ => None,
            };
            if let Some(trimmed) = scalar.filter(|s| !s.is_empty()) {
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

const MAX_DIFF_PREVIEW_BYTES: usize = 16 * 1024;
const DIFF_TRUNCATION_NOTICE: &str = "\n... [diff preview truncated at 16 KiB]";

fn is_safe_git_ref(raw: &str) -> bool {
    !raw.is_empty()
        && !raw.starts_with('-')
        && !raw.contains('\0')
        && !raw.chars().any(char::is_whitespace)
}

async fn run_git_capture_stdout(workspace_dir: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(workspace_dir)
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    if text.trim().is_empty() {
        None
    } else {
        Some(text.trim_end().to_string())
    }
}

fn cap_diff_preview(raw: String) -> Option<String> {
    if raw.trim().is_empty() {
        return None;
    }
    if raw.len() <= MAX_DIFF_PREVIEW_BYTES {
        return Some(raw);
    }
    let cutoff = raw.floor_char_boundary(MAX_DIFF_PREVIEW_BYTES);
    let mut out = raw[..cutoff].to_string();
    out.push_str(DIFF_TRUNCATION_NOTICE);
    Some(out)
}

/// Computes a unified git diff preview (stat + patch, capped at 16 KiB) for approval-gated
/// git/SCM operations (`git.remote.push_branch` and `scm.open_pull_request`).
pub async fn compute_approval_diff_preview(
    workspace_dir: &Path,
    default_branch: Option<&str>,
    tool_name: &str,
    args: &Value,
) -> Option<String> {
    let (head_ref, explicit_base): (String, Option<String>) = match tool_name {
        "git.remote.push_branch" => {
            let head = args
                .get("branch")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|b| b.strip_prefix("refs/heads/").unwrap_or(b))
                .unwrap_or("HEAD")
                .to_string();
            (head, None)
        }
        "scm.open_pull_request" => {
            let head = args
                .get("head_branch")
                .or_else(|| args.get("head"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|b| b.strip_prefix("refs/heads/").unwrap_or(b))
                .unwrap_or("HEAD")
                .to_string();
            let base = args
                .get("base_branch")
                .or_else(|| args.get("base"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|b| b.strip_prefix("refs/heads/").unwrap_or(b).to_string());
            (head, base)
        }
        _ => return None,
    };

    if !workspace_dir.join(".git").exists() || !is_safe_git_ref(&head_ref) {
        return None;
    }

    let mut base_candidates: Vec<String> = Vec::new();
    let mut push_candidate = |cand: String| {
        if is_safe_git_ref(&cand) && cand != head_ref && !base_candidates.contains(&cand) {
            base_candidates.push(cand);
        }
    };

    if let Some(base) = explicit_base.as_deref() {
        push_candidate(format!("origin/{base}"));
        push_candidate(base.to_string());
    }
    if let Some(def) = default_branch
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|b| b.strip_prefix("refs/heads/").unwrap_or(b))
    {
        push_candidate(format!("origin/{def}"));
        push_candidate(def.to_string());
    }
    for fallback in ["origin/HEAD", "origin/main", "origin/master", "main", "master"] {
        push_candidate(fallback.to_string());
    }

    for base in &base_candidates {
        let range = format!("{base}...{head_ref}");
        if let Some(diff) = run_git_capture_stdout(
            workspace_dir,
            &["diff", "--no-color", "--stat", "--patch", &range],
        )
        .await
        {
            return cap_diff_preview(diff);
        }
    }

    // Fallback for dirty working tree changes or single-branch repositories with no upstream base ref.
    if let Some(dirty_diff) = run_git_capture_stdout(
        workspace_dir,
        &["diff", "--no-color", "--stat", "--patch", "HEAD"],
    )
    .await
    {
        return cap_diff_preview(dirty_diff);
    }

    let show_diff = run_git_capture_stdout(
        workspace_dir,
        &["show", "--no-color", "--stat", "--patch", &head_ref],
    )
    .await?;
    cap_diff_preview(show_diff)
}

// ============================================================================
// Multi-Forge SCM Adapter (`GitHub`, `Forgejo` / `Gitea`, `GitLab`)
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedRemoteRepo {
    /// Derived web origin (e.g. `https://gitlab.example.com` or `http://gitea.local:3000`).
    pub web_origin: Option<String>,
    /// Immediate owner / parent namespace segment (`acme` in `acme/feno`, `platform` in `org/platform/feno`).
    pub owner: String,
    /// Full namespace prefix (`acme` in `acme/feno`, `org/platform` in `org/platform/feno`).
    pub namespace: String,
    /// Repository leaf name (`feno`).
    pub repo: String,
    /// Complete namespace + repository path (`acme/feno` or `org/platform/feno`).
    pub full_path: String,
}

/// Parses SSH (`git@host:group/sub/repo.git`, `ssh://git@host:2222/group/sub/repo.git`) and
/// HTTP(S) (`https://host/group/sub/repo(.git)`) remotes, supporting both 2-segment `owner/repo`
/// and multi-segment GitLab subgroup paths (`group/subgroup/repo`).
pub fn parse_remote_repo_path(remote: &str) -> Result<ParsedRemoteRepo> {
    let trimmed = remote.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        bail!("repository remote URL cannot be empty");
    }

    let (web_origin, path_part) = if let Some(after_https) = trimmed.strip_prefix("https://") {
        let (authority, rest) = after_https
            .split_once('/')
            .ok_or_else(|| anyhow!("remote URL '{remote}' missing '/owner/repo' path"))?;
        let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h).trim();
        let origin = (!host.is_empty()).then(|| format!("https://{host}"));
        (origin, rest)
    } else if let Some(after_http) = trimmed.strip_prefix("http://") {
        let (authority, rest) = after_http
            .split_once('/')
            .ok_or_else(|| anyhow!("remote URL '{remote}' missing '/owner/repo' path"))?;
        let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h).trim();
        let origin = (!host.is_empty()).then(|| format!("http://{host}"));
        (origin, rest)
    } else if let Some(after_ssh) = trimmed
        .strip_prefix("ssh://")
        .or_else(|| trimmed.strip_prefix("git://"))
    {
        let (authority, rest) = after_ssh
            .split_once('/')
            .ok_or_else(|| anyhow!("remote URL '{remote}' missing '/owner/repo' path"))?;
        let host_port = authority.rsplit_once('@').map_or(authority, |(_, h)| h).trim();
        let bare_host = strip_ssh_port(host_port);
        let origin = (!bare_host.is_empty()).then(|| format!("https://{bare_host}"));
        (origin, rest)
    } else if let Some((host_part, colon_path)) = trimmed.split_once(':') {
        if host_part.contains('/') || host_part.is_empty() {
            bail!("unsupported git remote format '{remote}'");
        }
        let bare_host = host_part
            .rsplit_once('@')
            .map_or(host_part, |(_, h)| h)
            .trim();
        let origin = (!bare_host.is_empty()).then(|| format!("https://{bare_host}"));
        (origin, colon_path.trim_start_matches('/'))
    } else {
        bail!("unsupported git remote format '{remote}'; expected SSH or HTTPS repository URL");
    };

    let without_git = path_part.strip_suffix(".git").unwrap_or(path_part);
    let segments: Vec<&str> = without_git
        .split('/')
        .map(str::trim)
        .filter(|seg| !seg.is_empty())
        .collect();

    if segments.len() < 2 {
        bail!("could not parse owner/repo path from remote '{remote}'");
    }

    let owner = segments[segments.len() - 2].to_string();
    let repo = segments[segments.len() - 1].to_string();
    let namespace = segments[..segments.len() - 1].join("/");
    let full_path = segments.join("/");

    Ok(ParsedRemoteRepo {
        web_origin,
        owner,
        namespace,
        repo,
        full_path,
    })
}

fn strip_ssh_port(host_port: &str) -> &str {
    if let Some(bracket_end) = host_port.find(']') {
        return &host_port[..=bracket_end];
    }
    if let Some((h, port)) = host_port.rsplit_once(':')
        && !h.contains(':')
        && port.chars().all(|c| c.is_ascii_digit())
    {
        return h;
    }
    host_port
}

/// Extracts `(owner, repo)` from SSH (`git@github.com:owner/repo.git`,
/// `ssh://git@github.com/owner/repo.git`) or HTTP(S) (`https://github.com/owner/repo(.git)`) URLs.
pub fn parse_github_owner_repo(remote: &str) -> Result<(String, String)> {
    let parsed = parse_remote_repo_path(remote)?;
    Ok((parsed.owner, parsed.repo))
}

/// Resolves the target forge kind for a pull/merge request:
/// 1. Explicit `spec.scm_kind` if `Some(kind)`.
/// 2. Host/URL heuristics on `spec.repo_remote` and `spec.api_base_url`.
/// 3. Fallback `ScmKind::Github`.
pub fn resolve_scm_kind(spec: &PullRequestSpec) -> ScmKind {
    if let Some(explicit) = spec.scm_kind {
        return explicit;
    }

    let combined = format!(
        "{} {}",
        spec.repo_remote.to_ascii_lowercase(),
        spec.api_base_url
            .as_deref()
            .unwrap_or_default()
            .to_ascii_lowercase()
    );

    if combined.contains("gitlab") {
        ScmKind::Gitlab
    } else if combined.contains("forgejo")
        || combined.contains("gitea")
        || combined.contains("codeberg.org")
    {
        ScmKind::Forgejo
    } else {
        ScmKind::Github
    }
}

/// Percent-encodes a GitLab `namespace/project` path (`org/platform/feno` -> `org%2Fplatform%2Ffeno`).
pub fn percent_encode_project_path(path: &str) -> String {
    let mut encoded = String::with_capacity(path.len() + 8);
    for b in path.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            encoded.push(b as char);
        } else {
            encoded.push('%');
            encoded.push( char::from_digit(u32::from(b >> 4), 16).unwrap().to_ascii_uppercase() );
            encoded.push( char::from_digit(u32::from(b & 0x0f), 16).unwrap().to_ascii_uppercase() );
        }
    }
    encoded
}

fn normalize_api_base(explicit: Option<&str>, fallback_origin: Option<&str>, default_origin: &str, suffix: &str) -> String {
    let base = explicit
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or(fallback_origin)
        .unwrap_or(default_origin)
        .trim_end_matches('/');

    if base.ends_with(suffix) {
        base.to_string()
    } else {
        format!("{base}{suffix}")
    }
}

fn read_non_empty_env(var_name: &str) -> Option<String> {
    std::env::var(var_name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

#[derive(Debug, Clone)]
pub struct MultiForgeScmProvider {
    client: Client,
    secrets_path: Option<PathBuf>,
}

pub type GitHubScmProvider = MultiForgeScmProvider;

impl MultiForgeScmProvider {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            secrets_path: None,
        }
    }

    pub fn with_secrets_path(mut self, path: PathBuf) -> Self {
        self.secrets_path = Some(path);
        self
    }

    fn read_token(&self, var_name: &str) -> Option<String> {
        if let Some(path) = &self.secrets_path
            && let Ok(file) = crate::mcp_host::secrets::read(path)
            && let Some(val) = file.values.get(var_name.trim())
        {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
        read_non_empty_env(var_name)
    }

    async fn open_github_pr(&self, spec: &PullRequestSpec, parsed: &ParsedRemoteRepo) -> Result<String> {
        let token_env = spec
            .token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("GITHUB_TOKEN");

        let token = self.read_token(token_env).ok_or_else(|| {
            anyhow!("SCM token environment variable '{token_env}' is not set or empty on host")
        })?;

        let api_base = spec
            .api_base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("https://api.github.com")
            .trim_end_matches('/');

        let url = format!("{api_base}/repos/{}/{}/pulls", parsed.owner, parsed.repo);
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
            .header("User-Agent", "fenod/0.1")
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

        let resp_json: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "raw": text }));
        let summary = json!({
            "forge": "github",
            "owner": parsed.owner,
            "repo": parsed.repo,
            "number": resp_json.get("number").cloned().unwrap_or(Value::Null),
            "html_url": resp_json
                .get("html_url")
                .or_else(|| resp_json.get("url"))
                .cloned()
                .unwrap_or(Value::Null),
            "state": resp_json.get("state").cloned().unwrap_or_else(|| json!("open")),
            "head": spec.head_branch,
            "base": spec.base_branch,
            "draft": spec.draft,
        });

        Ok(serde_json::to_string(&summary)?)
    }

    async fn open_forgejo_pr(&self, spec: &PullRequestSpec, parsed: &ParsedRemoteRepo) -> Result<String> {
        let token = if let Some(explicit_env) = spec
            .token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            self.read_token(explicit_env).ok_or_else(|| {
                anyhow!("SCM token environment variable '{explicit_env}' is not set or empty on host")
            })?
        } else {
            self.read_token("FORGEJO_TOKEN")
                .or_else(|| self.read_token("GITEA_TOKEN"))
                .ok_or_else(|| {
                    anyhow!(
                        "SCM token environment variable 'FORGEJO_TOKEN' (or 'GITEA_TOKEN') is not set or empty on host"
                    )
                })?
        };

        let api_base = normalize_api_base(
            spec.api_base_url.as_deref(),
            parsed.web_origin.as_deref(),
            "https://codeberg.org",
            "/api/v1",
        );

        let effective_title = if spec.draft
            && !spec.title.starts_with("WIP:")
            && !spec.title.starts_with("WIP ")
            && !spec.title.starts_with("Draft:")
            && !spec.title.starts_with("[WIP]")
        {
            format!("WIP: {}", spec.title)
        } else {
            spec.title.clone()
        };

        let url = format!("{api_base}/repos/{}/{}/pulls", parsed.owner, parsed.repo);
        let body = json!({
            "title": effective_title,
            "head": spec.head_branch,
            "base": spec.base_branch,
            "body": spec.body,
        });

        let resp = self
            .client
            .post(&url)
            .header("Authorization", format!("token {token}"))
            .header("Accept", "application/json")
            .header("User-Agent", "fenod/0.1")
            .json(&body)
            .send()
            .await
            .with_context(|| format!("failed sending Forgejo/Gitea pull request POST to {url}"))?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!(
                "Forgejo/Gitea pull request creation failed with HTTP {}: {}",
                status.as_u16(),
                text.trim()
            );
        }

        let resp_json: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "raw": text }));
        let summary = json!({
            "forge": "forgejo",
            "owner": parsed.owner,
            "repo": parsed.repo,
            "number": resp_json.get("number").or_else(|| resp_json.get("index")).cloned().unwrap_or(Value::Null),
            "html_url": resp_json
                .get("html_url")
                .or_else(|| resp_json.get("url"))
                .cloned()
                .unwrap_or(Value::Null),
            "state": resp_json.get("state").cloned().unwrap_or_else(|| json!("open")),
            "head": spec.head_branch,
            "base": spec.base_branch,
            "draft": spec.draft,
        });

        Ok(serde_json::to_string(&summary)?)
    }

    async fn open_gitlab_mr(&self, spec: &PullRequestSpec, parsed: &ParsedRemoteRepo) -> Result<String> {
        let token_env = spec
            .token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("GITLAB_TOKEN");

        let token = self.read_token(token_env).ok_or_else(|| {
            anyhow!("SCM token environment variable '{token_env}' is not set or empty on host")
        })?;

        let api_base = normalize_api_base(
            spec.api_base_url.as_deref(),
            parsed.web_origin.as_deref(),
            "https://gitlab.com",
            "/api/v4",
        );

        let encoded_project = percent_encode_project_path(&parsed.full_path);
        let effective_title = if spec.draft
            && !spec.title.starts_with("Draft:")
            && !spec.title.starts_with("WIP:")
        {
            format!("Draft: {}", spec.title)
        } else {
            spec.title.clone()
        };

        let url = format!("{api_base}/projects/{encoded_project}/merge_requests");
        let body = json!({
            "source_branch": spec.head_branch,
            "target_branch": spec.base_branch,
            "title": effective_title,
            "description": spec.body,
        });

        let resp = self
            .client
            .post(&url)
            .header("PRIVATE-TOKEN", token)
            .header("Accept", "application/json")
            .header("User-Agent", "fenod/0.1")
            .json(&body)
            .send()
            .await
            .with_context(|| format!("failed sending GitLab merge request POST to {url}"))?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!(
                "GitLab merge request creation failed with HTTP {}: {}",
                status.as_u16(),
                text.trim()
            );
        }

        let resp_json: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "raw": text }));
        let summary = json!({
            "forge": "gitlab",
            "project": parsed.full_path,
            "owner": parsed.namespace,
            "repo": parsed.repo,
            "number": resp_json
                .get("iid")
                .or_else(|| resp_json.get("number"))
                .or_else(|| resp_json.get("id"))
                .cloned()
                .unwrap_or(Value::Null),
            "html_url": resp_json
                .get("web_url")
                .or_else(|| resp_json.get("html_url"))
                .or_else(|| resp_json.get("url"))
                .cloned()
                .unwrap_or(Value::Null),
            "state": resp_json.get("state").cloned().unwrap_or_else(|| json!("opened")),
            "head": spec.head_branch,
            "base": spec.base_branch,
            "draft": spec.draft,
        });

        Ok(serde_json::to_string(&summary)?)
    }
}

impl Default for MultiForgeScmProvider {
    fn default() -> Self {
        Self::new(Client::new())
    }
}

#[async_trait]
impl ScmProvider for MultiForgeScmProvider {
    async fn open_pull_request(&self, spec: &PullRequestSpec) -> Result<String> {
        let parsed = parse_remote_repo_path(&spec.repo_remote)?;
        match resolve_scm_kind(spec) {
            ScmKind::Github => self.open_github_pr(spec, &parsed).await,
            ScmKind::Forgejo => self.open_forgejo_pr(spec, &parsed).await,
            ScmKind::Gitlab => self.open_gitlab_mr(spec, &parsed).await,
        }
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
// Host & Croft Combined Tool Router
// ============================================================================

pub const HOST_TOOL_WATCH_AND_SLEEP: &str = "events.watch_and_sleep";

pub fn is_host_tool(tool_name: &str) -> bool {
    matches!(
        tool_name,
        "git.history"
            | "memory.search_docs"
            | "memory.upsert_note"
            | "memory.search"
            | "memory.search_episodes"
            | "memory.upsert"
            | "memory.archive"
            | "skills.list"
            | "skills.activate"
            | "skills.read_reference"
            | "skills.propose"
            | "git.remote.push_branch"
            | "scm.open_pull_request"
            | HOST_TOOL_WATCH_AND_SLEEP
    ) || is_routine_host_tool(tool_name)
        || tool_name.starts_with("mcp.")
}

/// Returns the canonical `ToolSpec` for the dynamic SEP-3415 `events.watch_and_sleep` host tool
/// (`WP-9` Section 6.2).
pub fn watch_and_sleep_tool_spec() -> ToolSpec {
    ToolSpec {
        name: HOST_TOOL_WATCH_AND_SLEEP.to_string(),
        description: "Yield execution and transition this run to SLEEPING until a matching one-shot MCP event occurrence arrives or timeout_ms expires.".to_string(),
        json_schema: json!({
            "type": "object",
            "required": ["plugin", "event", "timeout_ms"],
            "properties": {
                "plugin": {
                    "type": "string",
                    "description": "Attached host MCP plugin ID advertising io.modelcontextprotocol/events."
                },
                "event": {
                    "type": "string",
                    "description": "Remote SEP-3415 event name from events/list (for example 'ci.completed')."
                },
                "arguments": {
                    "type": "object",
                    "description": "Event filter object validated against the event's inputSchema."
                },
                "timeout_ms": {
                    "type": "integer",
                    "description": "Maximum wait duration in milliseconds (capped at 86400000 / 24h)."
                }
            },
            "additionalProperties": false
        }),
    }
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

    specs.extend(crate::memory::tool_specs());
    specs.extend(crate::skills::tool_specs());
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

    specs.extend(routine_host_tool_specs());

    canonicalize_tool_specs(specs)
}

struct ToolRouterAgents {
    agent_repos: HashMap<String, Vec<RepoConfig>>,
    agents: Vec<AgentConfig>,
    agent_mcp: HashMap<String, Vec<AgentMcpAttachment>>,
    agent_event_plugins: HashMap<String, Vec<String>>,
}

impl ToolRouterAgents {
    fn from_agents(agents: &[AgentConfig]) -> Self {
        let mut agent_repos = HashMap::with_capacity(agents.len());
        let mut agent_mcp = HashMap::with_capacity(agents.len());
        let mut agent_event_plugins = HashMap::with_capacity(agents.len());
        for agent in agents {
            agent_repos.insert(agent.id.clone(), agent.repos.clone());
            agent_mcp.insert(agent.id.clone(), agent.mcp.clone());
            let mut ev_plugins: Vec<String> =
                agent.mcp_events.iter().map(|e| e.plugin.clone()).collect();
            ev_plugins.sort();
            ev_plugins.dedup();
            agent_event_plugins.insert(agent.id.clone(), ev_plugins);
        }
        Self {
            agent_repos,
            agents: agents.to_vec(),
            agent_mcp,
            agent_event_plugins,
        }
    }
}

pub struct HostAndCroftToolRouter {
    store: StateStore,
    context: Arc<dyn ContextProvider>,
    croft: Arc<dyn CroftManager>,
    scm: Arc<dyn ScmProvider>,
    workspace_root: PathBuf,
    state: StdRwLock<ToolRouterAgents>,
    mcp_plugins: Option<Arc<McpPluginManager>>,
    allowed_protected_branches: HashMap<String, HashSet<String>>,
}

impl HostAndCroftToolRouter {
    pub fn new(
        store: StateStore,
        context: Arc<dyn ContextProvider>,
        croft: Arc<dyn CroftManager>,
        scm: Arc<dyn ScmProvider>,
        workspace_root: PathBuf,
        agents: &[AgentConfig],
    ) -> Self {
        Self {
            store,
            context,
            croft,
            scm,
            workspace_root,
            state: StdRwLock::new(ToolRouterAgents::from_agents(agents)),
            mcp_plugins: None,
            allowed_protected_branches: HashMap::new(),
        }
    }

    pub fn reload_config(&self, agents: &[AgentConfig]) {
        *self.state.write().unwrap() = ToolRouterAgents::from_agents(agents);
    }

    pub fn from_config(
        store: StateStore,
        context: Arc<dyn ContextProvider>,
        croft: Arc<dyn CroftManager>,
        scm: Arc<dyn ScmProvider>,
        cfg: &FenoConfig,
    ) -> Self {
        let mut router = Self::new(
            store,
            context,
            croft,
            scm,
            expand_path(&cfg.daemon.worktree_dir),
            &cfg.agents,
        );
        if !cfg.mcp_plugins.is_empty()
            && let Ok(mgr) = McpPluginManager::from_configs(&cfg.mcp_plugins, Client::new())
        {
            router = router.with_mcp_plugins(Arc::new(mgr));
        }
        router
    }

    pub fn with_mcp_plugins(mut self, mcp_plugins: Arc<McpPluginManager>) -> Self {
        self.mcp_plugins = Some(mcp_plugins);
        self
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

    fn resolve_repo_config(
        &self,
        agent_id: &str,
        requested_repo_id: Option<&str>,
    ) -> Result<Option<RepoConfig>> {
        let guard = self.state.read().unwrap();
        let Some(repos) = guard.agent_repos.get(agent_id) else {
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
            return Ok(Some(found.clone()));
        }
        Ok(repos.first().cloned())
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

        if self.is_branch_protected(&ctx.agent_id, repo_cfg.as_ref(), branch) {
            bail!(
                "refusing to push directly to protected/watched default branch '{branch}'"
            );
        }

        let requested_remote = args
            .get("remote")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let push_target = match (repo_cfg.as_ref(), requested_remote) {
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
            let _ = self.context.refresh_repo(&ctx.agent_id, &cfg).await;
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
            scm_kind: repo_cfg.scm_kind,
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
impl ToolRouter for HostAndCroftToolRouter {
    fn bind_agent_policy(
        &self,
        agent_id: &str,
        base: Arc<dyn PolicyEvaluator>,
    ) -> Arc<dyn PolicyEvaluator> {
        let Some(manager) = self.mcp_plugins.clone() else {
            return base;
        };
        Arc::new(LivePluginPolicy {
            agent_id: agent_id.to_owned(),
            manager,
            base,
        })
    }

    async fn tool_specs(&self, agent_id: &str, mode: RunMode) -> Result<Vec<ToolSpec>> {
        let guest_specs = self.croft.list_tools(agent_id, mode).await?;
        let mut host_specs = host_tool_specs(mode);

        let mut mcp_specs = Vec::new();
        let mut has_events_capable = false;
        if let Some(ref mgr) = self.mcp_plugins {
            let (configured_opt, ev_plugins_opt) = {
                let guard = self.state.read().unwrap();
                (
                    guard.agent_mcp.get(agent_id).cloned(),
                    guard.agent_event_plugins.get(agent_id).cloned(),
                )
            };
            if let Some(configured) = configured_opt.as_deref() {
                let attachments = mgr.agent_attachments(agent_id, configured);
                for att in &attachments {
                    match mgr
                        .tool_specs_for_agent(std::slice::from_ref(att), mode)
                        .await
                    {
                        Ok(mut plugin_tools) => mcp_specs.append(&mut plugin_tools),
                        Err(err) => {
                            warn!(
                                agent_id = %agent_id,
                                plugin = %att.plugin,
                                error = ?err,
                                "Failed discovering tools from attached host MCP plugin; omitting unavailable plugin tools"
                            );
                        }
                    }
                }
                if mgr.agent_has_events_capable_plugin(&attachments).await {
                    has_events_capable = true;
                }
            }
            if !has_events_capable
                && let Some(ev_plugins) = ev_plugins_opt.as_deref()
            {
                for pid in ev_plugins {
                    if mgr.plugin_supports_events(pid).await {
                        has_events_capable = true;
                        break;
                    }
                }
            }
        }

        if has_events_capable {
            host_specs.push(watch_and_sleep_tool_spec());
        }

        let host_names: HashSet<String> = host_specs.iter().map(|s| s.name.clone()).collect();
        let combined = guest_specs
            .into_iter()
            .filter(|g| !host_names.contains(&g.name))
            .chain(host_specs)
            .chain(mcp_specs.into_iter().filter(|m| !host_names.contains(&m.name)));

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
            "memory.upsert_note"
            | "memory.search"
            | "memory.search_episodes"
            | "memory.upsert"
            | "memory.archive" => {
                let agents = self.state.read().unwrap().agents.clone();
                let budgets: Vec<_> = agents
                    .iter()
                    .map(crate::memory::CoreBudget::from_agent)
                    .collect();
                crate::memory::dispatch(&self.store, ctx, tool_name, args, &budgets).await
            }
            "skills.list" | "skills.activate" | "skills.read_reference" | "skills.propose" => {
                let primary = primary_workspace_dir(&self.workspace_root, &ctx.agent_id);
                let workspace = ctx.readonly_worktree.as_deref().unwrap_or(&primary);
                let native_macos = cfg!(target_os = "macos")
                    && self.state.read().unwrap().agents.iter().any(|agent| {
                        agent.id == ctx.agent_id
                            && agent.croft.kind == feno_protocol::CroftKind::Native
                    });
                crate::skills::dispatch(&self.store, ctx, tool_name, args, workspace, native_macos)
                    .await
            }
            "git.remote.push_branch" => self.exec_git_push_branch(ctx, args).await,
            "scm.open_pull_request" => self.exec_scm_open_pr(ctx, args).await,
            HOST_TOOL_ROUTINES_LIST => exec_routines_list(&self.store, ctx, args).await,
            HOST_TOOL_ROUTINES_SET_CURSOR => exec_routines_set_cursor(&self.store, ctx, args).await,
            HOST_TOOL_ROUTINES_PROPOSE => exec_routines_propose(&self.store, ctx, args).await,
            HOST_TOOL_WATCH_AND_SLEEP => {
                bail!("events.watch_and_sleep must be handled directly by Orchestrator")
            }
            mcp_tool if mcp_tool.starts_with("mcp.") => {
                let mgr = self.mcp_plugins.as_ref().ok_or_else(|| {
                    anyhow!("no host MCP plugin manager configured to dispatch '{tool_name}'")
                })?;
                let configured = self
                    .state
                    .read()
                    .unwrap()
                    .agent_mcp
                    .get(&ctx.agent_id)
                    .cloned()
                    .unwrap_or_default();
                let attachments = mgr.agent_attachments(&ctx.agent_id, &configured);
                let out = mgr
                    .dispatch(&attachments, ctx.mode, tool_name, args)
                    .await?;
                if out.is_error {
                    let err_msg = format!("MCP_TOOL_ERROR ({tool_name}): {}", out.content);
                    self.store
                        .record_tool_receipt(&ctx.run_id, &ctx.call_id, tool_name, &err_msg, true)
                        .await?;
                    bail!("{err_msg}");
                }
                self.store
                    .record_tool_receipt(&ctx.run_id, &ctx.call_id, tool_name, &out.content, false)
                    .await?;
                Ok(out.content)
            }
            _ => {
                let res = self
                    .croft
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
    use feno_protocol::{CroftConfig, CroftKind, NetworkMode, ToolCallResult};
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

    struct MockCroft {
        tools: Vec<ToolSpec>,
    }

    #[async_trait]
    impl CroftManager for MockCroft {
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
            .and(path("/repos/acme/feno/pulls"))
            .and(header("authorization", "Bearer ghp_test_secret"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "number": 42,
                "html_url": "https://github.com/acme/feno/pull/42",
                "state": "open"
            })))
            .mount(&server)
            .await;

        // Unique env var name so parallel tests never race on environment state.
        let env_key = "FENO_TEST_GITHUB_TOKEN_WP5";
        // SAFETY: isolated unique env var used exclusively by this test.
        unsafe {
            std::env::set_var(env_key, "ghp_test_secret");
        }

        let scm = GitHubScmProvider::new(Client::new());
        let out = scm
            .open_pull_request(&PullRequestSpec {
                scm_kind: None,
                repo_remote: "git@github.com:acme/feno.git".into(),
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
        assert_eq!(parsed["html_url"], "https://github.com/acme/feno/pull/42");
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
        git_sync(&seed_dir, &["config", "user.email", "feno@example.com"]);
        git_sync(&seed_dir, &["config", "user.name", "Feno"]);
        std::fs::write(seed_dir.join("README.md"), "# Feno Architecture\n").unwrap();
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
            scm_kind: None,
            scm_token_env: None,
            scm_api_base_url: None,
            webhook_secret_env: None,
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
            croft: CroftConfig {
                kind: CroftKind::Podman,
                oci_runtime: None,
                image: "localhost/feno-croft:latest".into(),
                cpus: 2,
                memory_mb: 2048,
                max_ephemeral_workers: 2,
                network_mode: NetworkMode::None,
                allowed_domains: vec![],
            },
            repos: vec![repo_cfg.clone()],
            mcp: vec![],
            mcp_events: vec![],
            routines: vec![],
            skills: feno_protocol::skills::default_skills(),
            allow_repo_skills: true,
            memory: Default::default(),
            chat: Default::default(),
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
            .upsert_agent("agent-1", "agent-1", CroftKind::Podman, None, None)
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

        let croft = Arc::new(MockCroft {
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
        let router = HostAndCroftToolRouter::new(
            store.clone(),
            context.clone(),
            croft,
            scm.clone(),
            ws_root,
            &[agent_cfg],
        );

        // 1. Readonly tool_specs MUST omit all mutating tools and be sorted alphabetically
        let ro_specs = router.tool_specs("agent-1", RunMode::Readonly).await.unwrap();
        let ro_names: Vec<&str> = ro_specs.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(
            ro_names,
            vec![
                "fs.read_range",
                "git.history",
                "memory.archive",
                "memory.search",
                "memory.search_docs",
                "memory.search_episodes",
                "memory.upsert",
                "routines.list",
                "routines.propose",
                "routines.set_cursor",
                "skills.activate",
                "skills.list",
                "skills.propose",
                "skills.read_reference",
            ]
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
                "memory.archive",
                "memory.search",
                "memory.search_docs",
                "memory.search_episodes",
                "memory.upsert",
                "memory.upsert_note",
                "routines.list",
                "routines.propose",
                "routines.set_cursor",
                "scm.open_pull_request",
                "skills.activate",
                "skills.list",
                "skills.propose",
                "skills.read_reference",
            ]
        );

        // 2. Create feature branch in primary workspace
        git_sync(&primary_ws, &["checkout", "-b", "fix/wal-lock"]);
        git_sync(&primary_ws, &["config", "user.email", "feno@example.com"]);
        git_sync(&primary_ws, &["config", "user.name", "Feno"]);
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

    #[test]
    fn parses_multi_segment_remotes_and_resolves_forge_kinds() {
        let gl_ssh =
            parse_remote_repo_path("ssh://git@gitlab.internal:2222/org/platform/feno.git").unwrap();
        assert_eq!(
            gl_ssh.web_origin.as_deref(),
            Some("https://gitlab.internal")
        );
        assert_eq!(gl_ssh.namespace, "org/platform");
        assert_eq!(gl_ssh.repo, "feno");
        assert_eq!(gl_ssh.full_path, "org/platform/feno");
        assert_eq!(
            percent_encode_project_path(&gl_ssh.full_path),
            "org%2Fplatform%2Ffeno"
        );

        let gl_scp = parse_remote_repo_path("git@gitlab.com:group/sub/deep/repo.git").unwrap();
        assert_eq!(gl_scp.web_origin.as_deref(), Some("https://gitlab.com"));
        assert_eq!(gl_scp.full_path, "group/sub/deep/repo");

        let fg_http = parse_remote_repo_path("http://gitea.lan:3000/acme/widget.git").unwrap();
        assert_eq!(
            fg_http.web_origin.as_deref(),
            Some("http://gitea.lan:3000")
        );
        assert_eq!(fg_http.owner, "acme");
        assert_eq!(fg_http.repo, "widget");

        let base_spec = PullRequestSpec {
            scm_kind: None,
            repo_remote: "https://codeberg.org/acme/feno.git".into(),
            api_base_url: None,
            token_env: None,
            head_branch: "feat/x".into(),
            base_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
            draft: false,
        };
        assert_eq!(resolve_scm_kind(&base_spec), ScmKind::Forgejo);

        let gl_spec = PullRequestSpec {
            repo_remote: "git@gitlab.example.org:org/platform/feno.git".into(),
            ..base_spec.clone()
        };
        assert_eq!(resolve_scm_kind(&gl_spec), ScmKind::Gitlab);

        let explicit_override = PullRequestSpec {
            scm_kind: Some(ScmKind::Forgejo),
            repo_remote: "git@git.company.internal:team/app.git".into(),
            ..base_spec
        };
        assert_eq!(resolve_scm_kind(&explicit_override), ScmKind::Forgejo);
    }

    #[tokio::test]
    async fn multi_forge_scm_provider_creates_forgejo_pr_and_gitlab_subgroup_mr() {
        let forgejo_srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/repos/acme/feno/pulls"))
            .and(header("authorization", "token fg_secret_token"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "number": 19,
                "html_url": "https://codeberg.org/acme/feno/pulls/19",
                "state": "open"
            })))
            .mount(&forgejo_srv)
            .await;

        let fg_env = "FENO_TEST_FORGEJO_TOKEN_V11";
        // SAFETY: isolated unique env var used exclusively by this test.
        unsafe {
            std::env::set_var(fg_env, "fg_secret_token");
        }

        let scm = MultiForgeScmProvider::new(Client::new());
        // Pass bare `forgejo_srv.uri()` (without `/api/v1`) and verify automatic `/api/v1` normalization!
        let fg_out = scm
            .open_pull_request(&PullRequestSpec {
                scm_kind: Some(ScmKind::Forgejo),
                repo_remote: "https://codeberg.org/acme/feno.git".into(),
                api_base_url: Some(forgejo_srv.uri()),
                token_env: Some(fg_env.into()),
                head_branch: "feat/forgejo".into(),
                base_branch: "main".into(),
                title: "Add Forgejo support".into(),
                body: "Implements Forgejo/Gitea PR endpoint.".into(),
                draft: true,
            })
            .await
            .unwrap();
        let fg_parsed: Value = serde_json::from_str(&fg_out).unwrap();
        assert_eq!(fg_parsed["forge"], "forgejo");
        assert_eq!(fg_parsed["number"], 19);
        assert_eq!(
            fg_parsed["html_url"],
            "https://codeberg.org/acme/feno/pulls/19"
        );
        let fg_reqs = forgejo_srv.received_requests().await.unwrap();
        let fg_req_body: Value = serde_json::from_slice(&fg_reqs[0].body).unwrap();
        assert_eq!(fg_req_body["title"], "WIP: Add Forgejo support");
        assert_eq!(fg_req_body["head"], "feat/forgejo");
        assert_eq!(fg_req_body["base"], "main");

        // Now verify GitLab MR creation with a 3-segment subgroup path (`org/platform/feno` -> `org%2Fplatform%2Ffeno`)!
        let gitlab_srv = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(
                "/api/v4/projects/org%2Fplatform%2Ffeno/merge_requests",
            ))
            .and(header("private-token", "glpat-test-token"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "iid": 108,
                "web_url": "https://gitlab.example.com/org/platform/feno/-/merge_requests/108",
                "state": "opened"
            })))
            .mount(&gitlab_srv)
            .await;

        let gl_env = "FENO_TEST_GITLAB_TOKEN_V11";
        // SAFETY: isolated unique env var used exclusively by this test.
        unsafe {
            std::env::set_var(gl_env, "glpat-test-token");
        }

        let gl_out = scm
            .open_pull_request(&PullRequestSpec {
                scm_kind: None, // auto-detected from gitlab remote host
                repo_remote: "ssh://git@gitlab.example.com:2222/org/platform/feno.git".into(),
                api_base_url: Some(format!("{}/api/v4", gitlab_srv.uri())),
                token_env: Some(gl_env.into()),
                head_branch: "feat/gitlab-mr".into(),
                base_branch: "main".into(),
                title: "Support GitLab subgroups".into(),
                body: "URL-encodes full namespace.".into(),
                draft: true,
            })
            .await
            .unwrap();
        let gl_parsed: Value = serde_json::from_str(&gl_out).unwrap();
        assert_eq!(gl_parsed["forge"], "gitlab");
        assert_eq!(gl_parsed["project"], "org/platform/feno");
        assert_eq!(gl_parsed["number"], 108);
        assert_eq!(
            gl_parsed["html_url"],
            "https://gitlab.example.com/org/platform/feno/-/merge_requests/108"
        );
        let gl_reqs = gitlab_srv.received_requests().await.unwrap();
        let gl_req_body: Value = serde_json::from_slice(&gl_reqs[0].body).unwrap();
        assert_eq!(gl_req_body["source_branch"], "feat/gitlab-mr");
        assert_eq!(gl_req_body["target_branch"], "main");
        assert_eq!(gl_req_body["title"], "Draft: Support GitLab subgroups");
        assert_eq!(gl_req_body["description"], "URL-encodes full namespace.");
    }

    #[tokio::test]
    async fn compute_approval_diff_preview_generates_unified_diff_and_truncates_at_16kib() {
        let tmp = TempDir::new().unwrap();
        let ws = tmp.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        git_sync(&ws, &["init", "-b", "main"]);
        git_sync(&ws, &["config", "user.email", "feno@example.com"]);
        git_sync(&ws, &["config", "user.name", "Feno"]);
        std::fs::write(ws.join("lib.rs"), "pub fn old() -> i32 { 1 }\n").unwrap();
        git_sync(&ws, &["add", "."]);
        git_sync(&ws, &["commit", "-m", "initial"]);

        git_sync(&ws, &["checkout", "-b", "feat/diff-preview"]);
        std::fs::write(ws.join("lib.rs"), "pub fn updated() -> i32 { 42 }\n").unwrap();
        git_sync(&ws, &["add", "."]);
        git_sync(&ws, &["commit", "-m", "update fn"]);

        let preview = compute_approval_diff_preview(
            &ws,
            Some("main"),
            "git.remote.push_branch",
            &json!({"branch": "feat/diff-preview"}),
        )
        .await
        .expect("diff preview generated");
        assert!(preview.contains("lib.rs"));
        assert!(preview.contains("-pub fn old() -> i32 { 1 }"));
        assert!(preview.contains("+pub fn updated() -> i32 { 42 }"));

        // Verify >16 KiB UTF-8 multi-byte diff truncates cleanly on a char boundary!
        let large_body = "🦀 line of multi-byte utf8 rust diff output\n".repeat(600);
        std::fs::write(ws.join("big.txt"), &large_body).unwrap();
        git_sync(&ws, &["add", "."]);
        git_sync(&ws, &["commit", "-m", "large commit"]);

        let pr_preview = compute_approval_diff_preview(
            &ws,
            Some("main"),
            "scm.open_pull_request",
            &json!({"head_branch": "feat/diff-preview", "base_branch": "main"}),
        )
        .await
        .expect("truncated diff preview generated");
        assert!(pr_preview.ends_with("[diff preview truncated at 16 KiB]"));
        assert!(pr_preview.len() <= MAX_DIFF_PREVIEW_BYTES + DIFF_TRUNCATION_NOTICE.len());
    }
}
