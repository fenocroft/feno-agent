use crate::ingress::{IngressEngine, IngressError};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use feno_protocol::{AgentConfig, PostEventRequest, RepoConfig};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use subtle::ConstantTimeEq;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebhookForge {
    Github,
    Forgejo,
    Gitea,
    Gitlab,
}

impl WebhookForge {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "github" => Some(Self::Github),
            "forgejo" => Some(Self::Forgejo),
            "gitea" => Some(Self::Gitea),
            "gitlab" => Some(Self::Gitlab),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Github => "github",
            Self::Forgejo => "forgejo",
            Self::Gitea => "gitea",
            Self::Gitlab => "gitlab",
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct WebhookQuery {
    #[serde(default)]
    pub agent_id: Option<String>,
}

#[derive(Clone)]
pub struct WebhookIngressState {
    pub ingress: Arc<IngressEngine>,
    pub daemon_webhook_secret_env: Option<String>,
    pub require_secret: bool,
}

#[derive(Debug)]
enum WebhookHttpError {
    BadRequest(String),
    Unauthorized(String),
    NotFound(String),
    Internal(String),
}

impl IntoResponse for WebhookHttpError {
    fn into_response(self) -> Response {
        let (status, msg) = match self {
            Self::BadRequest(m) => (StatusCode::BAD_REQUEST, m),
            Self::Unauthorized(m) => (StatusCode::UNAUTHORIZED, m),
            Self::NotFound(m) => (StatusCode::NOT_FOUND, m),
            Self::Internal(m) => (StatusCode::INTERNAL_SERVER_ERROR, m),
        };
        (status, Json(json!({ "error": msg }))).into_response()
    }
}

/// Pure-Rust RFC 2104 HMAC-SHA256 implementation over `sha2::Sha256`.
pub fn hmac_sha256(secret: &[u8], body: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if secret.len() > BLOCK_SIZE {
        let hashed_key = Sha256::digest(secret);
        key_block[..32].copy_from_slice(&hashed_key);
    } else {
        key_block[..secret.len()].copy_from_slice(secret);
    }

    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for idx in 0..BLOCK_SIZE {
        ipad[idx] ^= key_block[idx];
        opad[idx] ^= key_block[idx];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(body);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_digest);
    outer.finalize().into()
}

/// Verifies `X-Hub-Signature-256` (or `X-Forgejo-Signature` / `X-Gitea-Signature` hex fallback)
/// against `hmac_sha256(secret, raw_body)` in constant time (`subtle::ConstantTimeEq`).
pub fn verify_hmac_signature_header(
    headers: &HeaderMap,
    forge: WebhookForge,
    secret: &[u8],
    raw_body: &[u8],
) -> bool {
    let raw_sig = header_str(headers, "x-hub-signature-256").or_else(|| match forge {
        WebhookForge::Forgejo | WebhookForge::Gitea => header_str(headers, "x-forgejo-signature")
            .or_else(|| header_str(headers, "x-gitea-signature")),
        _ => None,
    });

    let Some(sig_str) = raw_sig.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };

    let hex_part = sig_str
        .strip_prefix("sha256=")
        .or_else(|| sig_str.strip_prefix("SHA256="))
        .unwrap_or(sig_str)
        .trim();

    let Ok(decoded) = hex::decode(hex_part) else {
        return false;
    };
    if decoded.len() != 32 {
        return false;
    }

    let expected = hmac_sha256(secret, raw_body);
    bool::from(decoded.as_slice().ct_eq(&expected))
}

/// Verifies GitLab's `X-Gitlab-Token` header by comparing fixed-length SHA-256 digests in
/// constant time (`subtle::ConstantTimeEq`), avoiding both prefix and token-length timing leaks.
pub fn verify_gitlab_token_header(headers: &HeaderMap, secret: &[u8]) -> bool {
    let Some(raw_val) = headers.get("x-gitlab-token") else {
        return false;
    };
    let provided = raw_val.as_bytes();
    if provided.is_empty() || secret.is_empty() {
        return false;
    }
    let provided_digest: [u8; 32] = Sha256::digest(provided).into();
    let expected_digest: [u8; 32] = Sha256::digest(secret).into();
    bool::from(provided_digest.ct_eq(&expected_digest))
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Builds the standalone `/v1/webhooks/{forge}` router so it can be merged outside the CLI
/// `Authorization: Bearer <FENOD_CONTROL_TOKEN>` middleware on TCP listeners.
pub fn build_webhook_router(
    ingress: Arc<IngressEngine>,
    daemon_webhook_secret_env_override: Option<String>,
    require_secret: bool,
) -> Router {
    let daemon_webhook_secret_env = daemon_webhook_secret_env_override
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| ingress.daemon_webhook_secret_env());

    let state = Arc::new(WebhookIngressState {
        ingress,
        daemon_webhook_secret_env,
        require_secret,
    });

    Router::new()
        .route("/v1/webhooks/{forge}", post(handle_forge_webhook))
        .with_state(state)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedRepoIdentity {
    pub host: Option<String>,
    pub path: String,
}

/// Normalizes SSH (`git@host:owner/repo.git`, `ssh://git@host:2222/group/sub/repo.git`),
/// HTTP(S) (`https://host/owner/repo(.git)`), or `full_name` (`owner/repo`, `group/sub/repo`)
/// strings into lowercase `(Option<host_without_port>, path_without_dot_git)`.
pub fn normalize_repo_identity(raw: &str) -> Option<NormalizedRepoIdentity> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return None;
    }

    let (host, raw_path) = if let Some(after_scheme) = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .or_else(|| trimmed.strip_prefix("ssh://"))
        .or_else(|| trimmed.strip_prefix("git://"))
    {
        let (authority, rest) = after_scheme.split_once('/')?;
        let host_port = authority.rsplit_once('@').map_or(authority, |(_, h)| h).trim();
        let bare_host = strip_host_port(host_port).to_ascii_lowercase();
        if bare_host.is_empty() {
            return None;
        }
        (Some(bare_host), rest)
    } else if let Some((host_part, colon_path)) = trimmed.split_once(':') {
        if host_part.contains('/') || host_part.is_empty() {
            return None;
        }
        let bare_host = host_part
            .rsplit_once('@')
            .map_or(host_part, |(_, h)| h)
            .trim()
            .to_ascii_lowercase();
        if bare_host.is_empty() {
            return None;
        }
        (Some(bare_host), colon_path.trim_start_matches('/'))
    } else if trimmed.starts_with('/') || trimmed.starts_with("./") || trimmed.starts_with("../") {
        // Local filesystem git bare repo path (e.g. in tests): normalize by trailing segments.
        let without_git = trimmed.strip_suffix(".git").unwrap_or(trimmed);
        let segs: Vec<&str> = without_git
            .split('/')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        let leaf = *segs.last()?;
        return Some(NormalizedRepoIdentity {
            host: None,
            path: leaf.to_ascii_lowercase(),
        });
    } else if trimmed.contains('/') && !trimmed.chars().any(char::is_whitespace) {
        (None, trimmed.trim_start_matches('/'))
    } else {
        return None;
    };

    let without_git = raw_path.strip_suffix(".git").unwrap_or(raw_path);
    let segments: Vec<String> = without_git
        .split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
        .collect();

    if segments.len() < 2 {
        return None;
    }

    Some(NormalizedRepoIdentity {
        host,
        path: segments.join("/"),
    })
}

fn strip_host_port(host_port: &str) -> &str {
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

fn extract_payload_repo_identities(payload: &Value) -> Vec<NormalizedRepoIdentity> {
    let mut candidates = Vec::new();
    let mut push_raw = |opt: Option<&str>| {
        if let Some(raw) = opt
            && let Some(norm) = normalize_repo_identity(raw)
            && !candidates.contains(&norm)
        {
            candidates.push(norm);
        }
    };

    if let Some(repo) = payload.get("repository") {
        for field in [
            "clone_url",
            "ssh_url",
            "html_url",
            "git_url",
            "git_http_url",
            "git_ssh_url",
            "full_name",
            "path_with_namespace",
        ] {
            push_raw(repo.get(field).and_then(Value::as_str));
        }
    }

    if let Some(project) = payload.get("project") {
        for field in [
            "git_http_url",
            "git_ssh_url",
            "http_url",
            "ssh_url",
            "web_url",
            "path_with_namespace",
        ] {
            push_raw(project.get(field).and_then(Value::as_str));
        }
    }

    candidates
}

fn repo_matches_exact_host_and_path(
    repo_cfg: &RepoConfig,
    payload_ids: &[NormalizedRepoIdentity],
) -> bool {
    let Some(cfg_id) = normalize_repo_identity(&repo_cfg.remote) else {
        return false;
    };
    let Some(ref cfg_host) = cfg_id.host else {
        return false;
    };
    payload_ids.iter().any(|pid| {
        pid.host
            .as_deref()
            .is_some_and(|ph| ph == cfg_host && pid.path == cfg_id.path)
    })
}

fn repo_matches_path_fallback(
    repo_cfg: &RepoConfig,
    payload_ids: &[NormalizedRepoIdentity],
) -> bool {
    let Some(cfg_id) = normalize_repo_identity(&repo_cfg.remote) else {
        return false;
    };
    payload_ids.iter().any(|pid| {
        (pid.host.is_none() || cfg_id.host.is_none()) && pid.path == cfg_id.path
    })
}

fn resolve_webhook_target(
    ingress: &IngressEngine,
    explicit_agent_id: Option<&str>,
    payload: &Value,
) -> Option<(AgentConfig, Option<RepoConfig>)> {
    let payload_ids = extract_payload_repo_identities(payload);

    if let Some(agent_id) = explicit_agent_id.map(str::trim).filter(|s| !s.is_empty()) {
        let agent = ingress.agent_config(agent_id)?;
        if let Some(exact) = agent
            .repos
            .iter()
            .find(|r| repo_matches_exact_host_and_path(r, &payload_ids))
            .cloned()
        {
            return Some((agent, Some(exact)));
        }
        if let Some(fallback) = agent
            .repos
            .iter()
            .find(|r| repo_matches_path_fallback(r, &payload_ids))
            .cloned()
        {
            return Some((agent, Some(fallback)));
        }
        if payload_ids.is_empty() || agent.repos.len() == 1 {
            let first = agent.repos.first().cloned();
            return Some((agent, first));
        }
        return Some((agent, None));
    }

    if payload_ids.is_empty() {
        return None;
    }

    // Pass 1: Exact normalized (host, path) match across configured agents.
    for agent in ingress.agent_configs() {
        if let Some(repo) = agent
            .repos
            .iter()
            .find(|r| repo_matches_exact_host_and_path(r, &payload_ids))
            .cloned()
        {
            return Some((agent, Some(repo)));
        }
    }

    // Pass 2: Hostless `full_name` / `path_with_namespace` fallback.
    for agent in ingress.agent_configs() {
        if let Some(repo) = agent
            .repos
            .iter()
            .find(|r| repo_matches_path_fallback(r, &payload_ids))
            .cloned()
        {
            return Some((agent, Some(repo)));
        }
    }

    None
}

fn verify_request_signature(
    state: &WebhookIngressState,
    forge: WebhookForge,
    headers: &HeaderMap,
    raw_body: &[u8],
    matched_repo: Option<&RepoConfig>,
) -> Result<bool, WebhookHttpError> {
    let secret_env = matched_repo
        .and_then(|r| r.webhook_secret_env.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or(state.daemon_webhook_secret_env.as_deref());

    let Some(env_name) = secret_env else {
        if state.require_secret {
            return Err(WebhookHttpError::Unauthorized(
                "webhook signature verification is required on authenticated TCP listener; configure webhook_secret_env".to_string(),
            ));
        }
        return Ok(false);
    };

    let secret = std::env::var(env_name)
        .ok()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            WebhookHttpError::Internal(format!(
                "configured webhook secret environment variable '{env_name}' is not set or empty"
            ))
        })?;

    let valid = match forge {
        WebhookForge::Github | WebhookForge::Forgejo | WebhookForge::Gitea => {
            verify_hmac_signature_header(headers, forge, secret.as_bytes(), raw_body)
        }
        WebhookForge::Gitlab => verify_gitlab_token_header(headers, secret.as_bytes()),
    };

    if !valid {
        return Err(WebhookHttpError::Unauthorized(format!(
            "missing or invalid {} webhook signature",
            forge.as_str()
        )));
    }

    Ok(true)
}

fn is_watched_branch_push(event_type: &str, payload: &Value, repo: &RepoConfig) -> bool {
    if !event_type.eq_ignore_ascii_case("push") && !event_type.eq_ignore_ascii_case("push hook") {
        return false;
    }
    let Some(branch) = payload["ref"]
        .as_str()
        .and_then(|r| r.strip_prefix("refs/heads/"))
    else {
        return false;
    };
    let live_commit = payload["after"].as_str().is_some_and(|sha| {
        matches!(sha.len(), 40 | 64)
            && sha.bytes().all(|byte| byte.is_ascii_hexdigit())
            && sha.bytes().any(|byte| byte != b'0')
    });
    live_commit
        && repo
            .watch_branches
            .iter()
            .any(|watched| watched.trim() == branch)
}

fn extract_event_type(headers: &HeaderMap, forge: WebhookForge, payload: &Value) -> String {
    let primary = match forge {
        WebhookForge::Github => header_str(headers, "x-github-event"),
        WebhookForge::Forgejo => header_str(headers, "x-forgejo-event")
            .or_else(|| header_str(headers, "x-gitea-event"))
            .or_else(|| header_str(headers, "x-github-event")),
        WebhookForge::Gitea => header_str(headers, "x-gitea-event")
            .or_else(|| header_str(headers, "x-forgejo-event"))
            .or_else(|| header_str(headers, "x-github-event")),
        WebhookForge::Gitlab => header_str(headers, "x-gitlab-event"),
    };

    primary
        .or_else(|| header_str(headers, "x-github-event"))
        .or_else(|| header_str(headers, "x-forgejo-event"))
        .or_else(|| header_str(headers, "x-gitea-event"))
        .or_else(|| header_str(headers, "x-gitlab-event"))
        .or_else(|| payload.get("object_kind").and_then(Value::as_str))
        .or_else(|| payload.get("event_name").and_then(Value::as_str))
        .unwrap_or("webhook")
        .trim()
        .to_string()
}

fn extract_delivery_id(headers: &HeaderMap, raw_body: &[u8]) -> String {
    for key in [
        "x-github-delivery",
        "x-forgejo-delivery",
        "x-gitea-delivery",
        "x-gitlab-event-uuid",
    ] {
        if let Some(val) = header_str(headers, key) {
            return val.to_string();
        }
    }
    hex::encode(Sha256::digest(raw_body))
}

fn truncate_str(raw: &str, max_bytes: usize) -> String {
    if raw.len() <= max_bytes {
        return raw.to_string();
    }
    let end = raw.floor_char_boundary(max_bytes);
    format!("{}…", &raw[..end])
}

/// Extracts a concise, structured summary payload from GitHub, Forgejo/Gitea, or GitLab webhook JSON.
pub fn normalize_webhook_payload(
    forge: WebhookForge,
    event_type: &str,
    delivery_id: &str,
    repo_id: Option<&str>,
    payload: &Value,
) -> Value {
    let repo_name = payload
        .pointer("/repository/full_name")
        .or_else(|| payload.pointer("/project/path_with_namespace"))
        .or_else(|| payload.pointer("/repository/name"))
        .and_then(Value::as_str)
        .unwrap_or("unknown");

    let sender = payload
        .pointer("/sender/login")
        .or_else(|| payload.pointer("/user_username"))
        .or_else(|| payload.pointer("/user/username"))
        .or_else(|| payload.pointer("/pusher/name"))
        .and_then(Value::as_str)
        .unwrap_or("unknown");

    let ev_lower = event_type.to_ascii_lowercase();

    let (kind, summary, details) = if ev_lower == "push" || ev_lower == "push hook" {
        let git_ref = payload
            .get("ref")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let after = payload
            .get("after")
            .or_else(|| payload.get("checkout_sha"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let commits_arr = payload
            .get("commits")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let commit_summaries: Vec<Value> = commits_arr
            .iter()
            .take(10)
            .map(|c| {
                let id = c.get("id").and_then(Value::as_str).unwrap_or("");
                let msg = c
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .lines()
                    .next()
                    .unwrap_or("");
                json!({
                    "id": id,
                    "message": truncate_str(msg, 200),
                })
            })
            .collect();
        (
            "push",
            format!(
                "[{}] push to {} on {} ({} commits)",
                forge.as_str(),
                git_ref,
                repo_name,
                commits_arr.len()
            ),
            json!({
                "ref": git_ref,
                "after": after,
                "commit_count": commits_arr.len(),
                "commits": commit_summaries,
            }),
        )
    } else if ev_lower == "issues" || ev_lower == "issue hook" {
        let action = payload
            .get("action")
            .or_else(|| payload.pointer("/object_attributes/action"))
            .and_then(Value::as_str)
            .unwrap_or("updated");
        let issue_obj = payload
            .get("issue")
            .or_else(|| payload.get("object_attributes"))
            .unwrap_or(&Value::Null);
        let number = issue_obj
            .get("number")
            .or_else(|| issue_obj.get("iid"))
            .cloned()
            .unwrap_or(Value::Null);
        let title = issue_obj
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("");
        let body = issue_obj
            .get("body")
            .or_else(|| issue_obj.get("description"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let url = issue_obj
            .get("html_url")
            .or_else(|| issue_obj.get("url"))
            .and_then(Value::as_str)
            .unwrap_or("");
        (
            "issue",
            format!(
                "[{}] issue #{} {} on {}: {}",
                forge.as_str(),
                number,
                action,
                repo_name,
                truncate_str(title, 120)
            ),
            json!({
                "action": action,
                "number": number,
                "title": title,
                "body": truncate_str(body, 4096),
                "url": url,
            }),
        )
    } else if ev_lower.contains("comment") || ev_lower == "note hook" {
        let action = payload
            .get("action")
            .or_else(|| payload.pointer("/object_attributes/action"))
            .and_then(Value::as_str)
            .unwrap_or("created");
        let comment_body = payload
            .pointer("/comment/body")
            .or_else(|| payload.pointer("/object_attributes/note"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let target_title = payload
            .pointer("/issue/title")
            .or_else(|| payload.pointer("/pull_request/title"))
            .or_else(|| payload.pointer("/merge_request/title"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let target_num = payload
            .pointer("/issue/number")
            .or_else(|| payload.pointer("/pull_request/number"))
            .or_else(|| payload.pointer("/merge_request/iid"))
            .or_else(|| payload.pointer("/issue/iid"))
            .cloned()
            .unwrap_or(Value::Null);
        (
            "comment",
            format!(
                "[{}] comment {} on {} #{}: {}",
                forge.as_str(),
                action,
                repo_name,
                target_num,
                truncate_str(comment_body, 120)
            ),
            json!({
                "action": action,
                "target_number": target_num,
                "target_title": target_title,
                "comment_body": truncate_str(comment_body, 4096),
            }),
        )
    } else if ev_lower.contains("pull_request") || ev_lower == "merge request hook" {
        let action = payload
            .get("action")
            .or_else(|| payload.pointer("/object_attributes/action"))
            .and_then(Value::as_str)
            .unwrap_or("updated");
        let pr_obj = payload
            .get("pull_request")
            .or_else(|| payload.get("object_attributes"))
            .unwrap_or(&Value::Null);
        let number = pr_obj
            .get("number")
            .or_else(|| pr_obj.get("iid"))
            .cloned()
            .unwrap_or(Value::Null);
        let title = pr_obj.get("title").and_then(Value::as_str).unwrap_or("");
        let body = pr_obj
            .get("body")
            .or_else(|| pr_obj.get("description"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let head_ref = pr_obj
            .pointer("/head/ref")
            .or_else(|| pr_obj.get("source_branch"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let base_ref = pr_obj
            .pointer("/base/ref")
            .or_else(|| pr_obj.get("target_branch"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let review_state = payload
            .pointer("/review/state")
            .and_then(Value::as_str);
        let review_body = payload
            .pointer("/review/body")
            .and_then(Value::as_str)
            .map(|s| truncate_str(s, 4096));
        (
            "pull_request",
            format!(
                "[{}] PR/MR #{} {} on {} ({} -> {}): {}",
                forge.as_str(),
                number,
                action,
                repo_name,
                head_ref,
                base_ref,
                truncate_str(title, 120)
            ),
            json!({
                "action": action,
                "number": number,
                "title": title,
                "body": truncate_str(body, 4096),
                "head_branch": head_ref,
                "base_branch": base_ref,
                "review_state": review_state,
                "review_body": review_body,
            }),
        )
    } else if ev_lower.contains("workflow")
        || ev_lower.contains("check")
        || ev_lower == "pipeline hook"
        || ev_lower == "build hook"
    {
        let action = payload
            .get("action")
            .or_else(|| payload.pointer("/object_attributes/status"))
            .and_then(Value::as_str)
            .unwrap_or("completed");
        let wf_obj = payload
            .get("workflow_run")
            .or_else(|| payload.get("workflow_job"))
            .or_else(|| payload.get("check_run"))
            .or_else(|| payload.get("object_attributes"))
            .unwrap_or(&Value::Null);
        let name = wf_obj
            .get("name")
            .or_else(|| payload.get("build_name"))
            .and_then(Value::as_str)
            .unwrap_or("pipeline");
        let status = wf_obj
            .get("status")
            .or_else(|| payload.get("build_status"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let conclusion = wf_obj
            .get("conclusion")
            .or_else(|| wf_obj.get("status"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let branch = wf_obj
            .get("head_branch")
            .or_else(|| wf_obj.get("ref"))
            .or_else(|| payload.get("ref"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let url = wf_obj
            .get("html_url")
            .or_else(|| wf_obj.get("url"))
            .and_then(Value::as_str)
            .unwrap_or("");
        (
            "ci_pipeline",
            format!(
                "[{}] CI '{}' {} (conclusion={}) on {} ({})",
                forge.as_str(),
                name,
                action,
                conclusion,
                repo_name,
                branch
            ),
            json!({
                "action": action,
                "name": name,
                "status": status,
                "conclusion": conclusion,
                "branch": branch,
                "url": url,
            }),
        )
    } else {
        let action = payload
            .get("action")
            .and_then(Value::as_str)
            .unwrap_or("received");
        (
            "generic",
            format!(
                "[{}] {} ({}) on {}",
                forge.as_str(),
                event_type,
                action,
                repo_name
            ),
            payload.clone(),
        )
    };

    let mut out = json!({
        "forge": forge.as_str(),
        "event_type": event_type,
        "event_kind": kind,
        "delivery_id": delivery_id,
        "repository": repo_name,
        "sender": sender,
        "summary": summary,
        "details": details,
    });
    if let Some(rid) = repo_id {
        out["repo_id"] = Value::String(rid.to_string());
    }
    out
}

async fn handle_forge_webhook(
    State(state): State<Arc<WebhookIngressState>>,
    Path(raw_forge): Path<String>,
    Query(query): Query<WebhookQuery>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Result<Response, WebhookHttpError> {
    let forge = WebhookForge::parse(&raw_forge).ok_or_else(|| {
        WebhookHttpError::BadRequest(format!(
            "unsupported webhook forge '{raw_forge}'; expected github, forgejo, gitea, or gitlab"
        ))
    })?;

    let payload: Value = serde_json::from_slice(&raw_body).map_err(|err| {
        WebhookHttpError::BadRequest(format!("invalid webhook JSON payload: {err}"))
    })?;

    let event_type = extract_event_type(&headers, forge, &payload);
    let is_ping = event_type.eq_ignore_ascii_case("ping");

    let target = resolve_webhook_target(&state.ingress, query.agent_id.as_deref(), &payload);

    match target {
        Some((agent, matched_repo)) => {
            let verified = verify_request_signature(
                &state,
                forge,
                &headers,
                &raw_body,
                matched_repo.as_ref(),
            )?;
            if is_ping {
                return Ok((StatusCode::OK, Json(json!({ "pong": true }))).into_response());
            }

            let delivery_id = extract_delivery_id(&headers, &raw_body);
            let dedupe_key = format!("webhook:{}:{}:{}", forge.as_str(), agent.id, delivery_id);
            let normalized_payload = normalize_webhook_payload(
                forge,
                &event_type,
                &delivery_id,
                matched_repo.as_ref().map(|r| r.id.as_str()),
                &payload,
            );
            let trusted_origin = verified
                && matched_repo.as_ref().is_some_and(|repo| {
                    is_watched_branch_push(&event_type, &payload, repo)
                        && repo_matches_exact_host_and_path(
                            repo,
                            &extract_payload_repo_identities(&payload),
                        )
                });

            let resp = state
                .ingress
                .ingest_event_with_origin(
                    PostEventRequest {
                        agent_id: agent.id.clone(),
                        source: "webhook".to_string(),
                        dedupe_key: Some(dedupe_key),
                        mode: None,
                        goal: None,
                        payload: normalized_payload,
                    },
                    trusted_origin,
                )
                .await
                .map_err(|err| match err {
                    IngressError::UnknownAgent(id) => {
                        WebhookHttpError::NotFound(format!("unknown agent '{id}'"))
                    }
                    IngressError::Internal(inner) => {
                        WebhookHttpError::Internal(format!("{inner:#}"))
                    }
                })?;

            Ok((StatusCode::ACCEPTED, Json(resp)).into_response())
        }
        None if is_ping && query.agent_id.is_none() => {
            // Allow repository-less `ping` payloads when verified against daemon.webhook_secret_env.
            verify_request_signature(&state, forge, &headers, &raw_body, None)?;
            Ok((StatusCode::OK, Json(json!({ "pong": true }))).into_response())
        }
        None => Err(WebhookHttpError::NotFound(
            "no configured agent/repository matched webhook payload".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_sha256_matches_rfc_4231_test_vectors() {
        // RFC 4231 Test Case 1
        let key1 = [0x0bu8; 20];
        let data1 = b"Hi There";
        assert_eq!(
            hex::encode(hmac_sha256(&key1, data1)),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );

        // RFC 4231 Test Case 2
        let key2 = b"Jefe";
        let data2 = b"what do ya want for nothing?";
        assert_eq!(
            hex::encode(hmac_sha256(key2, data2)),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );

        // RFC 4231 Test Case 6 (Key > 64-byte block size: 131 bytes of 0xaa)
        let key6 = [0xaau8; 131];
        let data6 = b"Test Using Larger Than Block-Size Key - Hash Key First";
        assert_eq!(
            hex::encode(hmac_sha256(&key6, data6)),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }

    #[test]
    fn normalizes_repo_identities_across_ssh_https_and_subgroups() {
        let a = normalize_repo_identity("git@GitHub.com:Acme/Feno.git").unwrap();
        let b = normalize_repo_identity("https://github.com/acme/feno/").unwrap();
        assert_eq!(a, b);
        assert_eq!(a.host.as_deref(), Some("github.com"));
        assert_eq!(a.path, "acme/feno");

        let gl_ssh =
            normalize_repo_identity("ssh://git@gitlab.example.org:2222/Org/Platform/Feno.git")
                .unwrap();
        let gl_https =
            normalize_repo_identity("https://gitlab.example.org/org/platform/feno.git").unwrap();
        assert_eq!(gl_ssh, gl_https);
        assert_eq!(gl_ssh.host.as_deref(), Some("gitlab.example.org"));
        assert_eq!(gl_ssh.path, "org/platform/feno");

        let bare = normalize_repo_identity("Org/Platform/Feno").unwrap();
        assert_eq!(bare.host, None);
        assert_eq!(bare.path, "org/platform/feno");
    }
}
