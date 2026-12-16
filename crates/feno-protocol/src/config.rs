use crate::{canonical::RunMode, paths::PlatformPaths, routines::RoutineSpec};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FenoConfig {
    #[serde(default)]
    pub daemon: DaemonConfig,
    #[serde(default)]
    pub providers: BTreeMap<String, ProviderConfig>,
    #[serde(default)]
    pub models: BTreeMap<String, ModelProfileConfig>,
    #[serde(default)]
    pub mcp_plugins: BTreeMap<String, McpPluginConfig>,
    #[serde(default)]
    pub chat: ChatConfig,
    #[serde(default)]
    pub agents: Vec<AgentConfig>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DaemonConfig {
    #[serde(default = "default_state_db")]
    pub state_db: String,
    #[serde(default = "default_mirror_dir")]
    pub mirror_dir: String,
    #[serde(default = "default_worktree_dir")]
    pub worktree_dir: String,
    #[serde(default = "default_socket_dir")]
    pub socket_dir: String,
    #[serde(default)]
    pub control_unix_socket: String,
    #[serde(default)]
    pub control_tcp_bind: Option<String>,
    #[serde(default)]
    pub control_bearer_token_env: Option<String>,
    #[serde(default)]
    pub webhook_secret_env: Option<String>,
    #[serde(default)]
    pub public_webhook_base_url: Option<String>,
    #[serde(default = "default_routines_dir")]
    pub routines_dir: Option<String>,
}

fn default_routines_dir() -> Option<String> {
    Some(
        PlatformPaths::discover()
            .config_dir
            .join("routines")
            .to_string_lossy()
            .into(),
    )
}

fn default_state_db() -> String {
    PlatformPaths::discover()
        .data_dir
        .join("state.db")
        .to_string_lossy()
        .into()
}

fn default_mirror_dir() -> String {
    PlatformPaths::discover()
        .data_dir
        .join("mirrors")
        .to_string_lossy()
        .into()
}

fn default_worktree_dir() -> String {
    PlatformPaths::discover()
        .data_dir
        .join("worktrees")
        .to_string_lossy()
        .into()
}

fn default_socket_dir() -> String {
    PlatformPaths::discover()
        .socket_dir
        .to_string_lossy()
        .into()
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            state_db: default_state_db(),
            mirror_dir: default_mirror_dir(),
            worktree_dir: default_worktree_dir(),
            socket_dir: default_socket_dir(),
            control_unix_socket: String::new(),
            control_tcp_bind: None,
            control_bearer_token_env: None,
            webhook_secret_env: None,
            public_webhook_base_url: None,
            routines_dir: default_routines_dir(),
        }
    }
}

impl DaemonConfig {
    pub fn control_socket_path(&self) -> PathBuf {
        if !self.control_unix_socket.is_empty() {
            return expand_path(&self.control_unix_socket);
        }
        std::env::var("FENO_SOCKET")
            .ok()
            .filter(|p| !p.is_empty())
            .map_or_else(
                || expand_path(&self.socket_dir).join("control.sock"),
                |p| expand_path(&p),
            )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderProtocol {
    OpenaiChat,
    OpenaiResponses,
    AnthropicMessages,
    Acp,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderConfig {
    pub protocol: ProviderProtocol,
    #[serde(default)]
    pub base_url: String,
    #[serde(default)]
    pub api_key_env: String,
    #[serde(default = "default_max_concurrency")]
    pub max_concurrency: usize,
    #[serde(default)]
    pub extra_headers: BTreeMap<String, String>,
    #[serde(default)]
    pub enable_explicit_cache_breakpoints: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp: Option<crate::acp::AcpProviderConfig>,
}

fn default_max_concurrency() -> usize {
    2
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelProfileConfig {
    pub provider: String,
    pub model: String,
    pub max_context_tokens: i64,
    pub max_output_tokens: u32,
    #[serde(default)]
    pub temperature: f32,
    #[serde(default = "default_compaction_ratio")]
    pub compaction_trigger_ratio: f64,
}

fn default_compaction_ratio() -> f64 {
    0.75
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentConfig {
    pub id: String,
    pub system_prompt_file: String,
    pub gate_model: String,
    pub worker_model: String,
    #[serde(default)]
    pub compactor_model: Option<String>,
    #[serde(default)]
    pub escalation_model: Option<String>,
    #[serde(default = "default_escalation_threshold")]
    pub escalation_failure_threshold: u32,
    #[serde(default = "default_heartbeat_interval")]
    pub heartbeat_interval: String,
    #[serde(default = "default_max_steps_per_wake")]
    pub max_steps_per_wake: usize,
    #[serde(default = "default_lease_ms")]
    pub lease_ms: i64,
    #[serde(default)]
    pub watch_dirs: Vec<String>,
    pub croft: CroftConfig,
    #[serde(default)]
    pub repos: Vec<RepoConfig>,
    #[serde(default)]
    pub mcp: Vec<AgentMcpAttachment>,
    #[serde(default)]
    pub mcp_events: Vec<AgentMcpEventSourceConfig>,
    #[serde(default)]
    pub routines: Vec<RoutineSpec>,
    #[serde(default = "crate::skills::default_skills")]
    pub skills: Vec<String>,
    #[serde(default = "crate::memory::default_true")]
    pub allow_repo_skills: bool,
    #[serde(default)]
    pub memory: crate::memory::MemoryConfig,
    #[serde(default)]
    pub chat: AgentChatRouteConfig,
    pub policy: PolicyConfig,
}

impl AgentConfig {
    pub fn effective_compactor_model(&self) -> &str {
        self.compactor_model
            .as_deref()
            .unwrap_or(&self.worker_model)
    }
}

fn default_escalation_threshold() -> u32 {
    3
}

fn default_heartbeat_interval() -> String {
    "20m".to_string()
}

fn default_max_steps_per_wake() -> usize {
    25
}

fn default_lease_ms() -> i64 {
    180_000
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CroftKind {
    /// Zero-image OS-native process sandbox (`bubblewrap` on Linux; Seatbelt `sandbox-exec` seam on macOS).
    Native,
    Podman,
    Microvm,
    Kvm,
}

impl CroftKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Podman => "podman",
            Self::Microvm => "microvm",
            Self::Kvm => "kvm",
        }
    }

    pub fn default_oci_runtime(&self) -> Option<&'static str> {
        match self {
            Self::Native => None,
            Self::Podman => Some("crun"),
            Self::Microvm => Some("krun"),
            Self::Kvm => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NetworkMode {
    None,
    Allowlist,
    PublicOnly,
    Unrestricted,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CroftConfig {
    pub kind: CroftKind,
    #[serde(default)]
    pub oci_runtime: Option<String>,
    /// Container image for `podman` / `microvm` crofts; optional custom `feno-croft` binary path
    /// override when `kind = "native"` (defaults to auto-discovering `feno-croft`).
    #[serde(default)]
    pub image: String,
    #[serde(default = "default_cpus")]
    pub cpus: u32,
    #[serde(default = "default_memory_mb")]
    pub memory_mb: u32,
    #[serde(default = "default_max_ephemeral_workers")]
    pub max_ephemeral_workers: usize,
    pub network_mode: NetworkMode,
    #[serde(default)]
    pub allowed_domains: Vec<String>,
}

impl CroftConfig {
    pub fn effective_oci_runtime(&self) -> Option<&str> {
        self.oci_runtime
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| self.kind.default_oci_runtime())
    }
}

fn default_cpus() -> u32 {
    2
}

fn default_memory_mb() -> u32 {
    4096
}

fn default_max_ephemeral_workers() -> usize {
    2
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScmKind {
    Github,
    #[serde(alias = "gitea")]
    Forgejo,
    Gitlab,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RepoConfig {
    pub id: String,
    pub remote: String,
    #[serde(default = "default_poll_interval")]
    pub poll_interval: String,
    #[serde(default)]
    pub watch_branches: Vec<String>,
    #[serde(default = "default_repomap_token_budget")]
    pub repomap_token_budget: usize,
    #[serde(default)]
    pub docs_globs: Vec<String>,
    #[serde(default)]
    pub scm_kind: Option<ScmKind>,
    #[serde(default)]
    pub scm_token_env: Option<String>,
    #[serde(default)]
    pub scm_api_base_url: Option<String>,
    #[serde(default)]
    pub webhook_secret_env: Option<String>,
}

fn default_poll_interval() -> String {
    "5m".to_string()
}

fn default_repomap_token_budget() -> usize {
    3072
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PolicyConfig {
    #[serde(default)]
    pub autonomous: Vec<String>,
    #[serde(default)]
    pub require_approval: Vec<String>,
    #[serde(default)]
    pub deny: Vec<String>,
    #[serde(default = "default_approval_ttl_ms")]
    pub approval_ttl_ms: i64,
    #[serde(default)]
    pub notify_webhooks: Vec<String>,
}

fn default_approval_ttl_ms() -> i64 {
    86_400_000
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "snake_case")]
pub enum McpPluginTransportKind {
    Stdio,
    Http,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpPluginConfig {
    pub transport: McpPluginTransportKind,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env_passthrough: Vec<String>,
    #[serde(default)]
    pub env_from_host: BTreeMap<String, String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub bearer_token_env: Option<String>,
    #[serde(default)]
    pub extra_headers: BTreeMap<String, String>,
    /// Optional chat platform slug (`"slack"`, `"discord"`, `"whatsapp"`, etc.). When set, marks
    /// this plugin as a Chat Channel MCP Plugin and pins all inbound actor identities to this slug.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_platform: Option<String>,
    /// When `true` (default), `fenod` live-edits a pinned status card on a coalesced 3s cadence;
    /// when `false` (append-only channels like WhatsApp), `fenod` suppresses intermediate step edits
    /// and delivers milestones only.
    #[serde(default = "default_supports_live_edits", alias = "live_edits")]
    pub supports_live_edits: bool,
    #[serde(default = "default_mcp_startup_timeout_ms")]
    pub startup_timeout_ms: u64,
    #[serde(default = "default_mcp_call_timeout_ms")]
    pub call_timeout_ms: u64,
    #[serde(default = "default_mcp_schema_cache_ttl_sec")]
    pub schema_cache_ttl_sec: u64,
    #[serde(default = "default_mcp_max_output_bytes")]
    pub max_output_bytes: usize,
}

fn default_supports_live_edits() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatConfig {
    #[serde(default = "default_status_edit_interval_ms")]
    pub status_edit_interval_ms: u64,
    #[serde(default = "default_diff_preview_max_chars")]
    pub diff_preview_max_chars: usize,
    #[serde(default)]
    pub rbac: ChatRbacConfig,
}

impl Default for ChatConfig {
    fn default() -> Self {
        Self {
            status_edit_interval_ms: default_status_edit_interval_ms(),
            diff_preview_max_chars: default_diff_preview_max_chars(),
            rbac: ChatRbacConfig::default(),
        }
    }
}

fn default_status_edit_interval_ms() -> u64 {
    3_000
}

fn default_diff_preview_max_chars() -> usize {
    1_800
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatRbacConfig {
    #[serde(default)]
    pub approvers: Vec<String>,
    #[serde(default)]
    pub steerers: Vec<String>,
    #[serde(default)]
    pub viewers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentChatRouteConfig {
    #[serde(default)]
    pub announce_channels: Vec<String>,
    #[serde(default = "default_mention_approvers_on_gate")]
    pub mention_approvers_on_gate: bool,
}

impl Default for AgentChatRouteConfig {
    fn default() -> Self {
        Self {
            announce_channels: Vec::new(),
            mention_approvers_on_gate: default_mention_approvers_on_gate(),
        }
    }
}

fn default_mention_approvers_on_gate() -> bool {
    true
}

fn default_mcp_startup_timeout_ms() -> u64 {
    15_000
}

fn default_mcp_call_timeout_ms() -> u64 {
    30_000
}

fn default_mcp_schema_cache_ttl_sec() -> u64 {
    3_600
}

fn default_mcp_max_output_bytes() -> usize {
    16_384
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentMcpAttachment {
    pub plugin: String,
    #[serde(default)]
    pub readonly_tools: Vec<String>,
    #[serde(default)]
    pub expose_tools: Vec<String>,
    #[serde(default)]
    pub trust_readonly_annotations: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum McpEventDeliveryPreference {
    #[default]
    Auto,
    Push,
    Poll,
    Webhook,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentMcpEventSourceConfig {
    pub plugin: String,
    pub event: String,
    #[serde(default = "default_empty_event_args")]
    pub arguments: Value,
    #[serde(default)]
    pub delivery: McpEventDeliveryPreference,
    #[serde(default = "default_max_replay_age_ms")]
    pub max_replay_age_ms: i64,
    #[serde(default = "default_mcp_event_max_run_mode")]
    pub max_run_mode: RunMode,
    #[serde(default)]
    pub bypass_triage_gate: bool,
}

fn default_empty_event_args() -> Value {
    json!({})
}

fn default_max_replay_age_ms() -> i64 {
    300_000
}

fn default_mcp_event_max_run_mode() -> RunMode {
    RunMode::Readonly
}

/// Expands leading `~/` and `$XDG_RUNTIME_DIR` / `$HOME` tokens in config paths.
pub fn expand_path(raw: &str) -> PathBuf {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("~/") {
        if let Ok(home) = std::env::var("HOME") {
            return PathBuf::from(home).join(rest);
        }
    } else if trimmed == "~"
        && let Ok(home) = std::env::var("HOME")
    {
        return PathBuf::from(home);
    }

    let mut expanded = trimmed.to_string();
    if expanded.contains("$XDG_RUNTIME_DIR") {
        let xdg = std::env::var("XDG_RUNTIME_DIR")
            .ok()
            .filter(|v| !v.is_empty());
        if let Some(xdg) = xdg {
            expanded = expanded.replace("$XDG_RUNTIME_DIR", xdg.trim_end_matches('/'));
        } else {
            let runtime = PlatformPaths::discover().socket_dir;
            expanded = expanded
                .replace("$XDG_RUNTIME_DIR/feno", &runtime.to_string_lossy())
                .replace("$XDG_RUNTIME_DIR", &runtime.to_string_lossy());
        }
    }
    if expanded.contains("$HOME")
        && let Ok(home) = std::env::var("HOME")
    {
        expanded = expanded.replace("$HOME", home.trim_end_matches('/'));
    }
    PathBuf::from(expanded)
}

/// Parses human duration strings like `"500ms"`, `"30s"`, `"20m"`, `"2h"`, `"1d"`.
pub fn parse_duration_str(raw: &str) -> Result<Duration> {
    let s = raw.trim();
    if s.is_empty() {
        bail!("duration string cannot be empty");
    }
    let (num_str, mult_ms) = if let Some(n) = s.strip_suffix("ms") {
        (n, 1_u64)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1_000_u64)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60_000_u64)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3_600_000_u64)
    } else if let Some(n) = s.strip_suffix('d') {
        (n, 86_400_000_u64)
    } else {
        bail!("duration '{s}' must end with one of: ms, s, m, h, d");
    };

    let val: u64 = num_str
        .trim()
        .parse()
        .with_context(|| format!("invalid numeric duration prefix in '{s}'"))?;
    if val == 0 {
        bail!("duration '{s}' must be greater than zero");
    }
    Ok(Duration::from_millis(val.saturating_mul(mult_ms)))
}

impl FenoConfig {
    pub fn from_toml_str(raw: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(raw).context("failed to parse fenod TOML config")?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn load_from_path(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config file {}", path.display()))?;
        Self::from_toml_str(&raw)
    }

    /// Generates a minimal, valid `fenod.toml` with zero providers/models/agents so `fenod`
    /// can start immediately on a fresh install and be configured through the UI or CLI.
    pub fn bootstrap_minimal_toml(paths: &PlatformPaths) -> String {
        let routines_dir = toml::Value::String(
            paths
                .config_dir
                .join("routines")
                .to_string_lossy()
                .into_owned(),
        );
        format!(
            "# FenoCroft daemon configuration (auto-bootstrapped).\n\
             # Configure providers, models, agents, and settings via the FenoCroft UI or edit this file.\n\n\
             [daemon]\n\
             routines_dir = {routines_dir}\n"
        )
    }

    /// Loads `fenod.toml` from `path`, or creates a minimal config and private runtime directories
    /// when `path` does not yet exist. Returns `(config, was_bootstrapped)`.
    pub fn load_or_bootstrap(path: &Path, paths: &PlatformPaths) -> Result<(Self, bool)> {
        if path.exists() {
            return Ok((Self::load_from_path(path)?, false));
        }
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            PlatformPaths::ensure_private_dir(parent)?;
        }
        PlatformPaths::ensure_private_dir(&paths.config_dir.join("prompts"))?;
        PlatformPaths::ensure_private_dir(&paths.config_dir.join("routines"))?;
        let raw = Self::bootstrap_minimal_toml(paths);
        let cfg = Self::from_toml_str(&raw)?;
        #[cfg(unix)]
        {
            use std::{io::Write, os::unix::fs::OpenOptionsExt};
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
                .with_context(|| format!("failed to create {}", path.display()))?;
            file.write_all(raw.as_bytes())?;
            file.sync_all()?;
        }
        #[cfg(not(unix))]
        {
            std::fs::write(path, raw)
                .with_context(|| format!("failed to create {}", path.display()))?;
        }
        Ok((cfg, true))
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(bind) = &self.daemon.control_tcp_bind {
            let trimmed = bind.trim();
            if !trimmed.is_empty() {
                trimmed
                    .parse::<SocketAddr>()
                    .with_context(|| format!("invalid daemon.control_tcp_bind '{trimmed}'"))?;
            }
        }

        if let Some(pub_url) = &self.daemon.public_webhook_base_url {
            let trimmed = pub_url.trim();
            if !trimmed.is_empty()
                && !trimmed.starts_with("http://")
                && !trimmed.starts_with("https://")
            {
                bail!(
                    "daemon.public_webhook_base_url '{trimmed}' must start with http:// or https://"
                );
            }
        }

        let discovered_paths = PlatformPaths::discover();
        for (prov_name, prov) in &self.providers {
            if prov.max_concurrency == 0 {
                bail!("provider '{prov_name}' max_concurrency must be >= 1");
            }
            match prov.protocol {
                ProviderProtocol::OpenaiChat
                | ProviderProtocol::OpenaiResponses
                | ProviderProtocol::AnthropicMessages => {
                    if prov.base_url.trim().is_empty() {
                        bail!("provider '{prov_name}' base_url cannot be empty");
                    }
                    if prov.acp.is_some() {
                        bail!(
                            "provider '{prov_name}' has an [providers.{prov_name}.acp] block but protocol is not 'acp'"
                        );
                    }
                }
                ProviderProtocol::Acp => {
                    let acp = prov.acp.as_ref().ok_or_else(|| {
                        anyhow::anyhow!(
                            "provider '{prov_name}' uses protocol = 'acp' and requires a [providers.{prov_name}.acp] section"
                        )
                    })?;
                    crate::acp::validate_acp_provider(
                        prov_name,
                        &prov.base_url,
                        acp,
                        &discovered_paths,
                    )?;
                }
            }
        }

        for (model_name, model) in &self.models {
            if !self.providers.contains_key(&model.provider) {
                bail!(
                    "model profile '{model_name}' references unknown provider '{}'",
                    model.provider
                );
            }
            if model.model.trim().is_empty() {
                bail!("model profile '{model_name}' model identifier cannot be empty");
            }
            if model.max_context_tokens <= 0 || model.max_output_tokens == 0 {
                bail!("model profile '{model_name}' token limits must be > 0");
            }
            if !(0.1..=0.99).contains(&model.compaction_trigger_ratio) {
                bail!(
                    "model profile '{model_name}' compaction_trigger_ratio must be in [0.1, 0.99]"
                );
            }
        }

        for (plugin_id, plugin) in &self.mcp_plugins {
            let trimmed = plugin_id.trim();
            if trimmed.is_empty()
                || trimmed != plugin_id
                || plugin_id.contains("__")
                || !plugin_id
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            {
                bail!(
                    "mcp_plugins id '{plugin_id}' must match [a-zA-Z0-9_-]+ and must not contain '__'"
                );
            }
            if plugin.startup_timeout_ms == 0 || plugin.call_timeout_ms == 0 {
                bail!("mcp_plugins '{plugin_id}' timeouts must be > 0");
            }
            if plugin.max_output_bytes < 256 {
                bail!("mcp_plugins '{plugin_id}' max_output_bytes must be >= 256");
            }
            if let Some(ref platform) = plugin.chat_platform {
                let slug = platform.trim();
                if slug.is_empty()
                    || slug != platform
                    || !slug
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
                {
                    bail!(
                        "mcp_plugins '{plugin_id}' chat_platform '{platform}' must match [a-zA-Z0-9_-]+"
                    );
                }
            }
            match plugin.transport {
                McpPluginTransportKind::Stdio => {
                    if !plugin
                        .command
                        .as_deref()
                        .is_some_and(|c| !c.trim().is_empty())
                    {
                        bail!(
                            "mcp_plugins '{plugin_id}' transport = 'stdio' requires a non-empty 'command'"
                        );
                    }
                }
                McpPluginTransportKind::Http => {
                    let Some(url) = plugin.url.as_deref().map(str::trim).filter(|u| !u.is_empty())
                    else {
                        bail!(
                            "mcp_plugins '{plugin_id}' transport = 'http' requires a non-empty 'url'"
                        );
                    };
                    if !url.starts_with("http://") && !url.starts_with("https://") {
                        bail!(
                            "mcp_plugins '{plugin_id}' url '{url}' must start with http:// or https://"
                        );
                    }
                }
            }
        }

        let mut seen_agents = HashSet::new();
        let mut seen_routines = HashSet::new();
        for agent in &self.agents {
            if agent.id.trim().is_empty() {
                bail!("agent id cannot be empty");
            }
            if !seen_agents.insert(&agent.id) {
                bail!("duplicate agent id '{}'", agent.id);
            }

            for (field, model_ref) in [
                ("gate_model", Some(agent.gate_model.as_str())),
                ("worker_model", Some(agent.worker_model.as_str())),
                ("compactor_model", agent.compactor_model.as_deref()),
                ("escalation_model", agent.escalation_model.as_deref()),
            ] {
                if let Some(m) = model_ref
                    && !self.models.contains_key(m)
                {
                    bail!(
                        "agent '{}' {} references unknown model profile '{}'",
                        agent.id,
                        field,
                        m
                    );
                }
            }

            parse_duration_str(&agent.heartbeat_interval).with_context(|| {
                format!("agent '{}' has invalid heartbeat_interval", agent.id)
            })?;
            if agent.max_steps_per_wake == 0 {
                bail!("agent '{}' max_steps_per_wake must be >= 1", agent.id);
            }
            if agent.lease_ms <= 0 {
                bail!("agent '{}' lease_ms must be > 0", agent.id);
            }

            if agent.croft.kind == CroftKind::Kvm {
                bail!(
                    "agent '{}' uses croft.kind = 'kvm': standalone full-system kvm backend is reserved for v2; use 'native', 'microvm' (libkrun), or 'podman'",
                    agent.id
                );
            }
            if matches!(agent.croft.kind, CroftKind::Podman | CroftKind::Microvm)
                && agent.croft.image.trim().is_empty()
            {
                bail!("agent '{}' croft.image cannot be empty", agent.id);
            }
            if agent.croft.cpus == 0 || agent.croft.memory_mb == 0 {
                bail!("agent '{}' croft cpus and memory_mb must be > 0", agent.id);
            }
            if agent.croft.max_ephemeral_workers == 0 {
                bail!(
                    "agent '{}' croft.max_ephemeral_workers must be >= 1",
                    agent.id
                );
            }

            if agent.croft.network_mode == NetworkMode::Allowlist {
                if agent.croft.allowed_domains.is_empty() {
                    bail!(
                        "agent '{}' croft.network_mode = 'allowlist' requires non-empty allowed_domains",
                        agent.id
                    );
                }
                for domain in &agent.croft.allowed_domains {
                    let d = domain.trim();
                    if d.is_empty() || d.contains('/') || d.contains(':') {
                        bail!(
                            "agent '{}' has invalid allowed_domain '{domain}' (must be bare hostname)",
                            agent.id
                        );
                    }
                    if d.parse::<IpAddr>().is_ok() {
                        bail!(
                            "agent '{}' allowed_domain '{domain}' cannot be a raw IP literal",
                            agent.id
                        );
                    }
                }
            }

            let mut seen_repos = HashSet::new();
            for repo in &agent.repos {
                if repo.id.trim().is_empty() || !seen_repos.insert(&repo.id) {
                    bail!("agent '{}' has empty or duplicate repo id '{}'", agent.id, repo.id);
                }
                parse_duration_str(&repo.poll_interval).with_context(|| {
                    format!(
                        "agent '{}' repo '{}' has invalid poll_interval",
                        agent.id, repo.id
                    )
                })?;
            }

            let mut seen_mcp = HashSet::new();
            for att in &agent.mcp {
                if !self.mcp_plugins.contains_key(&att.plugin) {
                    bail!(
                        "agent '{}' attaches unknown mcp plugin '{}'",
                        agent.id,
                        att.plugin
                    );
                }
                if !seen_mcp.insert(&att.plugin) {
                    bail!(
                        "agent '{}' attaches duplicate mcp plugin '{}'",
                        agent.id,
                        att.plugin
                    );
                }
            }

            for ev_src in &agent.mcp_events {
                if !self.mcp_plugins.contains_key(&ev_src.plugin) {
                    bail!(
                        "agent '{}' mcp_events references unknown mcp plugin '{}'",
                        agent.id,
                        ev_src.plugin
                    );
                }
                if ev_src.event.trim().is_empty() {
                    bail!(
                        "agent '{}' mcp_events entry for plugin '{}' has empty event name",
                        agent.id,
                        ev_src.plugin
                    );
                }
                if !ev_src.arguments.is_object() {
                    bail!(
                        "agent '{}' mcp_events '{}' arguments must be a JSON/TOML table",
                        agent.id,
                        ev_src.event
                    );
                }
                if ev_src.max_replay_age_ms < 0 {
                    bail!(
                        "agent '{}' mcp_events '{}' max_replay_age_ms must be >= 0",
                        agent.id,
                        ev_src.event
                    );
                }
                if ev_src.delivery == McpEventDeliveryPreference::Webhook {
                    let has_pub = self
                        .daemon
                        .public_webhook_base_url
                        .as_deref()
                        .is_some_and(|u| !u.trim().is_empty());
                    if !has_pub {
                        bail!(
                            "agent '{}' mcp_events '{}' specifies delivery = 'webhook', which requires daemon.public_webhook_base_url",
                            agent.id,
                            ev_src.event
                        );
                    }
                }
            }

            for mut routine in agent.routines.iter().cloned() {
                if routine.agent_id.trim().is_empty() {
                    routine.agent_id = agent.id.clone();
                } else if routine.agent_id != agent.id {
                    bail!(
                        "agent '{}' inline routine '{}' specifies mismatched agent_id '{}'",
                        agent.id,
                        routine.id,
                        routine.agent_id
                    );
                }
                routine.validate().with_context(|| {
                    format!(
                        "agent '{}' has invalid inline routine '{}'",
                        agent.id, routine.id
                    )
                })?;
                if !seen_routines.insert(routine.id.clone()) {
                    bail!("duplicate routine id '{}' in configuration", routine.id);
                }
                for trig in &routine.triggers {
                    if let crate::routines::TriggerSpec::McpEvent { plugin, .. } = trig
                        && !self.mcp_plugins.contains_key(plugin)
                    {
                        bail!(
                            "routine '{}' mcp_event trigger references unknown mcp plugin '{plugin}'",
                            routine.id
                        );
                    }
                }
                if let Some(ref ov) = routine.policy_override
                    && let Some(ref chans) = ov.notify_channels
                {
                    for ch in chans {
                        if let Some((pid, _)) = ch.split_once(':') {
                            let Some(pcfg) = self.mcp_plugins.get(pid) else {
                                bail!(
                                    "routine '{}' notify_channels references unknown mcp plugin '{pid}'",
                                    routine.id
                                );
                            };
                            if pcfg.chat_platform.is_none() {
                                bail!(
                                    "routine '{}' notify_channels references non-chat mcp plugin '{pid}'",
                                    routine.id
                                );
                            }
                        }
                    }
                }
            }

            for route in &agent.chat.announce_channels {
                let Some((plugin_id, chan_id)) = route.split_once(':') else {
                    bail!(
                        "agent '{}' chat.announce_channels entry '{route}' must be formatted as '<plugin_id>:<channel_id>'",
                        agent.id
                    );
                };
                if plugin_id.trim().is_empty() || chan_id.trim().is_empty() {
                    bail!(
                        "agent '{}' chat.announce_channels entry '{route}' has empty plugin_id or channel_id",
                        agent.id
                    );
                }
                let Some(plugin_cfg) = self.mcp_plugins.get(plugin_id) else {
                    bail!(
                        "agent '{}' chat.announce_channels references unknown mcp plugin '{plugin_id}'",
                        agent.id
                    );
                };
                if plugin_cfg.chat_platform.is_none() {
                    bail!(
                        "agent '{}' chat.announce_channels references mcp plugin '{plugin_id}', which is missing 'chat_platform'",
                        agent.id
                    );
                }
            }
        }

        if self.chat.status_edit_interval_ms == 0 {
            bail!("chat.status_edit_interval_ms must be > 0");
        }
        if self.chat.diff_preview_max_chars == 0 {
            bail!("chat.diff_preview_max_chars must be > 0");
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn example_toml_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/fenod.example.toml")
    }

    #[test]
    fn parses_and_roundtrips_example_fenod_toml() {
        let embedded = include_str!("../../../config/fenod.example.toml");
        let cfg_embedded =
            FenoConfig::from_toml_str(embedded).expect("embedded fenod.example.toml valid");
        let cfg = FenoConfig::load_from_path(&example_toml_path()).expect("example config valid");
        assert_eq!(cfg_embedded, cfg);
        assert_eq!(cfg.providers.len(), 3);
        assert_eq!(cfg.models.len(), 2);
        assert_eq!(cfg.agents.len(), 1);
        assert_eq!(cfg.agents[0].id, "core-maintainer");
        assert_eq!(cfg.agents[0].croft.kind, CroftKind::Podman);
        assert_eq!(cfg.agents[0].croft.effective_oci_runtime(), Some("crun"));

        let serialized = toml::to_string(&cfg).expect("serialize back to TOML");
        let reparsed = FenoConfig::from_toml_str(&serialized).expect("re-parse TOML");
        assert_eq!(cfg, reparsed);
    }

    #[test]
    fn microvm_kind_is_valid_and_defaults_to_krun_runtime() {
        let raw = std::fs::read_to_string(example_toml_path()).unwrap();
        let microvm_raw = raw.replace("kind = \"podman\"", "kind = \"microvm\"");
        let cfg = FenoConfig::from_toml_str(&microvm_raw).expect("microvm valid in v1");
        assert_eq!(cfg.agents[0].croft.kind, CroftKind::Microvm);
        assert_eq!(cfg.agents[0].croft.effective_oci_runtime(), Some("krun"));
    }

    #[test]
    fn standalone_kvm_kind_fails_fast_with_v2_guidance() {
        let raw = std::fs::read_to_string(example_toml_path()).unwrap();
        let kvm_raw = raw.replace("kind = \"podman\"", "kind = \"kvm\"");
        let err = FenoConfig::from_toml_str(&kvm_raw).unwrap_err().to_string();
        assert!(err.contains("reserved for v2"), "unexpected error: {err}");
    }

    #[test]
    fn rejects_unknown_model_or_provider_and_empty_allowlist() {
        let raw = std::fs::read_to_string(example_toml_path()).unwrap();

        let bad_model = raw.replace("worker_model = \"local_primary\"", "worker_model = \"ghost\"");
        assert!(FenoConfig::from_toml_str(&bad_model).is_err());

        let bad_provider = raw.replace("provider = \"local_vllm\"", "provider = \"missing_prov\"");
        assert!(FenoConfig::from_toml_str(&bad_provider).is_err());

        let empty_allowlist = {
            let mut cfg = FenoConfig::from_toml_str(&raw).unwrap();
            cfg.agents[0].croft.allowed_domains.clear();
            cfg
        };
        assert!(empty_allowlist.validate().is_err());
    }

    #[test]
    fn allows_non_loopback_tcp_with_runtime_token_configuration() {
        let raw = std::fs::read_to_string(example_toml_path()).unwrap();
        let mut cfg = FenoConfig::from_toml_str(&raw).unwrap();
        cfg.daemon.control_tcp_bind = Some("0.0.0.0:8420".into());
        cfg.daemon.control_bearer_token_env = Some(String::new());
        assert!(cfg.validate().is_ok());
        cfg.daemon.control_tcp_bind = Some("invalid address".into());
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn parses_durations() {
        assert_eq!(parse_duration_str("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(parse_duration_str("20m").unwrap(), Duration::from_secs(1200));
        assert_eq!(parse_duration_str("2h").unwrap(), Duration::from_secs(7200));
        assert!(parse_duration_str("0s").is_err());
        assert!(parse_duration_str("10").is_err());
    }

    #[test]
    fn parses_and_validates_chat_channel_config_and_rejects_non_chat_announce_routes() {
        let mut raw = std::fs::read_to_string(example_toml_path()).unwrap();
        raw.push_str(
            r#"
[mcp_plugins.slack_chat]
transport = "stdio"
command = "node"
args = ["index.js"]
chat_platform = "slack"
supports_live_edits = true

[mcp_plugins.whatsapp_chat]
transport = "stdio"
command = "/usr/local/bin/feno-mcp-whatsapp"
chat_platform = "whatsapp"
supports_live_edits = false

[mcp_plugins.linear_plain]
transport = "stdio"
command = "npx"
args = ["-y", "@linear/mcp-server"]

[chat]
status_edit_interval_ms = 3000
diff_preview_max_chars = 1800

[chat.rbac]
approvers = ["slack:U049XYZ123", "whatsapp:+16035550199"]
steerers = ["slack:U051TEAMMATE"]
viewers = ["*"]
"#,
        );

        let mut cfg = FenoConfig::from_toml_str(&raw).expect("valid WP-8 chat config");
        cfg.agents[0].chat.announce_channels = vec![
            "slack_chat:C06ABC123".into(),
            "whatsapp_chat:+16035550199".into(),
        ];
        cfg.validate().expect("announce_channels referencing chat_platform plugins valid");
        assert!(!cfg.mcp_plugins["whatsapp_chat"].supports_live_edits);
        assert!(cfg.mcp_plugins["slack_chat"].supports_live_edits);

        // Referencing an MCP plugin without `chat_platform` in `announce_channels` must fail validation
        cfg.agents[0]
            .chat
            .announce_channels
            .push("linear_plain:C999".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("missing 'chat_platform'"), "unexpected error: {err}");
    }
}
