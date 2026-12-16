use crate::{config::expand_path, paths::PlatformPaths};
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::{Component, Path, PathBuf},
};

/// Official Agent Client Protocol (ACP) Registry JSON endpoint.
pub const ACP_REGISTRY_URL: &str =
    "https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json";

/// JSON-RPC method used on `feno-croft`'s RPC stream to upgrade a connection into a raw
/// bidirectional stdio pipe attached to a sandboxed ACP agent subprocess.
pub const FENO_ACP_EXEC_METHOD: &str = "feno/acp_exec";

/// Default guest localhost port bridged by `feno-croft --host-bridge` to `fenod`'s per-run
/// Host MCP & Credential-Injecting Upstream Proxy.
pub const GUEST_HOST_BRIDGE_PORT: u16 = 8119;
pub const GUEST_HOST_BRIDGE_URL: &str = "http://127.0.0.1:8119";

/// Default `AF_VSOCK` port for MicroVM host-bridge forwarding.
pub const DEFAULT_VSOCK_HOST_BRIDGE_PORT: u32 = 5052;

/// Default guest TCP port inside `CroftKind::Microvm` (`libkrun` TSI) for host-bridge forwarding.
pub const MICROVM_GUEST_HOST_BRIDGE_PORT: u16 = 15052;

/// Default startup handshake timeout for ACP agents (15 seconds).
pub const DEFAULT_ACP_STARTUP_TIMEOUT_MS: u64 = 15_000;

/// Default prompt turn timeout for ACP agents (30 minutes).
pub const DEFAULT_ACP_PROMPT_TIMEOUT_MS: u64 = 1_800_000;

fn default_acp_startup_timeout_ms() -> u64 {
    DEFAULT_ACP_STARTUP_TIMEOUT_MS
}

fn default_acp_prompt_timeout_ms() -> u64 {
    DEFAULT_ACP_PROMPT_TIMEOUT_MS
}

/// Transport used to connect `fenod` (ACP Client) to an ACP agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "snake_case")]
pub enum AcpTransportKind {
    #[default]
    Stdio,
    Http,
    Websocket,
}

impl AcpTransportKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Stdio => "stdio",
            Self::Http => "http",
            Self::Websocket => "websocket",
        }
    }
}

/// Execution boundary for an ACP provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "snake_case")]
pub enum AcpSandboxMode {
    /// Run the ACP `stdio` subprocess inside the agent's `feno-croft` sandbox (default for `stdio`).
    #[default]
    Croft,
    /// Run the ACP agent on the host (or connect to a remote HTTP/WebSocket ACP server),
    /// while routing `fs/*` & `terminal/*` client callbacks into `feno-croft`.
    Host,
}

impl AcpSandboxMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Croft => "croft",
            Self::Host => "host",
        }
    }
}

/// Opt-in host config/credential directory mount into a croft sandbox for subscription/OAuth ACP CLIs.
///
/// Explicitly bypasses FenoCroft's *Zero Secrets in the Croft* invariant; requires
/// `allow_credentials_in_croft = true` on `AcpProviderConfig`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
pub struct AcpConfigMount {
    /// Host path to mount (e.g. `~/.claude`, `~/.codex`, `~/.gemini`).
    pub host_path: String,
    /// Target path inside the croft (defaults to `/tmp/feno-home/<basename>` when empty).
    #[serde(default)]
    pub guest_path: String,
    /// Defaults to `false` (read-write) so subscription CLIs can persist refreshed OAuth tokens.
    #[serde(default)]
    pub readonly: bool,
}

impl AcpConfigMount {
    /// Resolves the destination path inside the croft guest filesystem.
    pub fn effective_guest_path(&self) -> Result<String> {
        let trimmed = self.guest_path.trim();
        if !trimmed.is_empty() {
            if !trimmed.starts_with('/') || trimmed.contains('\0') {
                bail!(
                    "acp config_mount guest_path '{}' must be an absolute path without NUL",
                    self.guest_path
                );
            }
            if Path::new(trimmed)
                .components()
                .any(|c| matches!(c, Component::ParentDir))
            {
                bail!(
                    "acp config_mount guest_path '{}' must not contain '..'",
                    self.guest_path
                );
            }
            return Ok(trimmed.to_string());
        }

        let expanded = expand_path(self.host_path.trim());
        let name = expanded
            .file_name()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty() && *s != "." && *s != "..")
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "cannot derive guest_path basename from acp config_mount host_path '{}'",
                    self.host_path
                )
            })?;
        Ok(format!("/tmp/feno-home/{name}"))
    }
}

/// Provider-specific configuration block for `protocol = "acp"` (`[providers.<id>.acp]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpProviderConfig {
    #[serde(default)]
    pub transport: AcpTransportKind,
    /// Defaults to `Croft` for `stdio` and `Host` for `http`/`websocket`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<AcpSandboxMode>,
    /// Executable name or path for `transport = "stdio"` (e.g. `"claude-code-acp"`, `"codex-acp"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    /// Host env vars passed through in `sandbox = "host"` stdio mode (after `env_clear()`).
    #[serde(default)]
    pub env_passthrough: Vec<String>,
    /// Explicit env mappings (`child_var = "SECRET_OR_HOST_ENV"`), resolved from `secrets.env` first.
    /// In `sandbox = "croft"`, requires `allow_credentials_in_croft = true`.
    #[serde(default)]
    pub env_from_host: BTreeMap<String, String>,
    /// Explicit operator opt-in acknowledging that mounting `config_mounts` / `env_from_host`
    /// into a croft bypasses FenoCroft's *Zero Secrets in the Croft* invariant.
    #[serde(default)]
    pub allow_credentials_in_croft: bool,
    /// Opt-in agent config/credential directories mounted into the croft (requires `allow_credentials_in_croft = true`).
    #[serde(default)]
    pub config_mounts: Vec<AcpConfigMount>,
    /// Optional additional read-only host mounts (escape hatch beyond automatic toolchain prefix mounting).
    #[serde(default)]
    pub ro_mounts: Vec<String>,
    /// Optional upstream HTTPS base URL for the host credential-injecting reverse proxy (`sandbox = "croft"`).
    /// When set alongside `api_key_env`, the croft receives a dummy placeholder key + localhost proxy URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_url: Option<String>,
    /// HTTP header injected by the credential-injecting proxy (e.g. `"x-api-key"` or `"authorization"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_auth_header: Option<String>,
    /// Optional prefix prepended to the resolved secret in `upstream_auth_header` (e.g. `"Bearer "`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_auth_prefix: Option<String>,
    /// Guest env var pointing the sandboxed ACP agent at the host reverse proxy (e.g. `"ANTHROPIC_BASE_URL"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_env_url_var: Option<String>,
    /// Guest env var holding the dummy placeholder API key (e.g. `"ANTHROPIC_API_KEY"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_env_key_var: Option<String>,
    /// Optional ACP `authenticate` method ID advertised by the agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_method_id: Option<String>,
    /// Whether to expose FenoCroft's policy-gated Host MCP Bridge in `session/new.mcpServers`.
    /// Defaults to `true` for `stdio` (both `croft` and `host`) and `false` for remote `http`/`websocket`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expose_mcp_bridge: Option<bool>,
    /// Extra ACP `session/set_config_option` key/value pairs applied after `session/new`.
    #[serde(default)]
    pub config_options: BTreeMap<String, String>,
    #[serde(default = "default_acp_startup_timeout_ms")]
    pub startup_timeout_ms: u64,
    #[serde(default = "default_acp_prompt_timeout_ms")]
    pub prompt_timeout_ms: u64,
}

impl Default for AcpProviderConfig {
    fn default() -> Self {
        Self {
            transport: AcpTransportKind::Stdio,
            sandbox: None,
            command: None,
            args: Vec::new(),
            env_passthrough: Vec::new(),
            env_from_host: BTreeMap::new(),
            allow_credentials_in_croft: false,
            config_mounts: Vec::new(),
            ro_mounts: Vec::new(),
            upstream_url: None,
            upstream_auth_header: None,
            upstream_auth_prefix: None,
            upstream_env_url_var: None,
            upstream_env_key_var: None,
            auth_method_id: None,
            expose_mcp_bridge: None,
            config_options: BTreeMap::new(),
            startup_timeout_ms: default_acp_startup_timeout_ms(),
            prompt_timeout_ms: default_acp_prompt_timeout_ms(),
        }
    }
}

impl AcpProviderConfig {
    /// Returns the effective sandbox boundary: `Croft` by default for `Stdio`, `Host` for `Http`/`Websocket`.
    pub fn effective_sandbox(&self) -> AcpSandboxMode {
        match self.transport {
            AcpTransportKind::Stdio => self.sandbox.unwrap_or(AcpSandboxMode::Croft),
            AcpTransportKind::Http | AcpTransportKind::Websocket => AcpSandboxMode::Host,
        }
    }

    /// Returns whether FenoCroft's per-run Host MCP Bridge should be passed in `session/new.mcpServers`.
    pub fn effective_expose_mcp_bridge(&self) -> bool {
        self.expose_mcp_bridge
            .unwrap_or(matches!(self.transport, AcpTransportKind::Stdio))
    }

    /// Returns `true` when this ACP provider uses the host credential-injecting upstream LLM proxy.
    pub fn uses_credential_proxy(&self) -> bool {
        self.effective_sandbox() == AcpSandboxMode::Croft
            && self
                .upstream_url
                .as_deref()
                .is_some_and(|u| !u.trim().is_empty())
    }

    /// Returns `true` when this ACP provider mounts credentials or secret env vars into a croft sandbox.
    pub fn has_credentials_in_croft(&self) -> bool {
        self.effective_sandbox() == AcpSandboxMode::Croft
            && self.allow_credentials_in_croft
            && (!self.config_mounts.is_empty() || !self.env_from_host.is_empty())
    }

    /// Concise security posture label for UI badges and `feno doctor`.
    pub fn security_posture(&self) -> &'static str {
        match self.effective_sandbox() {
            AcpSandboxMode::Croft if self.has_credentials_in_croft() => {
                "croft_credentials_bypass"
            }
            AcpSandboxMode::Croft => "croft_zero_secrets",
            AcpSandboxMode::Host => "host_advisory",
        }
    }
}

/// Request payload sent to `feno-croft` on `method = "feno/acp_exec"` to upgrade the stream into
/// a raw bidirectional stdio tunnel for a sandboxed ACP agent subprocess.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FenoAcpExecRequest {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default = "default_acp_guest_cwd")]
    pub cwd: String,
}

fn default_acp_guest_cwd() -> String {
    "/workspace".to_string()
}

/// Ack payload returned by `feno-croft` immediately before upgrading a `feno/acp_exec` stream
/// to raw NDJSON stdio forwarding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FenoAcpExecResponse {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
}

/// Top-level document returned by the official ACP Registry (`registry.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpRegistryDocument {
    pub version: String,
    #[serde(default)]
    pub agents: Vec<AcpRegistryAgent>,
}

/// Single agent entry in the official ACP Registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpRegistryAgent {
    pub id: String,
    pub name: String,
    pub version: String,
    #[serde(default)]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub website: Option<String>,
    #[serde(default)]
    pub authors: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub license_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    #[serde(default)]
    pub distribution: AcpRegistryDistribution,
}

/// Distribution metadata for an ACP Registry agent (`binary`, `npx`, and/or `uvx`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpRegistryDistribution {
    #[serde(default)]
    pub binary: BTreeMap<String, AcpBinaryTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub npx: Option<AcpPackageTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uvx: Option<AcpPackageTarget>,
}

/// Platform-specific prebuilt binary archive target in the ACP Registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpBinaryTarget {
    pub archive: String,
    pub cmd: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
}

/// `npx` or `uvx` package distribution target in the ACP Registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpPackageTarget {
    pub package: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

fn is_safe_segment(seg: &str) -> bool {
    !seg.is_empty()
        && !seg.starts_with('.')
        && seg.len() <= 128
        && seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'+'))
}

/// If `path` is strictly inside a managed ACP adapter install directory
/// (`<data_dir>/acp/<id>/<version>[/...]`), returns `<data_dir>/acp/<id>/<version>`.
///
/// Explicitly returns `None` for `<data_dir>`, `<data_dir>/acp`, `<data_dir>/state.db`,
/// `<data_dir>/acp/registry-cache.json`, or any path containing traversal components.
pub fn managed_acp_root_for(path: &Path, paths: &PlatformPaths) -> Option<PathBuf> {
    let norm = normalize_lexical(path);
    let acp_base = normalize_lexical(&paths.data_dir).join("acp");
    let rel = norm.strip_prefix(&acp_base).ok()?;
    let mut comps = rel.components();
    let id = match comps.next()? {
        Component::Normal(s) => s.to_str()?,
        _ => return None,
    };
    let version = match comps.next()? {
        Component::Normal(s) => s.to_str()?,
        _ => return None,
    };
    if !is_safe_segment(id) || !is_safe_segment(version) {
        return None;
    }
    Some(acp_base.join(id).join(version))
}

/// Returns `true` when `path` is strictly inside a managed ACP adapter directory
/// (`<data_dir>/acp/<id>/<version>[/...]`) safe for read-only croft mounting.
pub fn is_managed_acp_adapter_path(path: &Path, paths: &PlatformPaths) -> bool {
    managed_acp_root_for(path, paths).is_some()
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

fn paths_overlap(a: &Path, b: &Path) -> bool {
    a == b || a.starts_with(b) || b.starts_with(a)
}

fn validate_forbidden_host_path(
    raw: &str,
    field: &str,
    allow_under_home_dotdirs: bool,
    paths: &PlatformPaths,
) -> Result<()> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        bail!("{field} path cannot be empty or contain NUL");
    }
    let expanded = normalize_lexical(&expand_path(trimmed));
    if !expanded.is_absolute() {
        bail!("{field} path '{raw}' must resolve to an absolute path");
    }

    // Never allow mounting root or sensitive kernel/system paths.
    let forbidden_exact: &[&str] = &[
        "/",
        "/proc",
        "/sys",
        "/dev",
        "/etc",
        "/etc/shadow",
        "/etc/gshadow",
        "/var",
        "/run",
    ];
    for f in forbidden_exact {
        let fp = Path::new(f);
        if expanded == fp
            || (matches!(*f, "/proc" | "/sys" | "/etc/shadow" | "/etc/gshadow")
                && expanded.starts_with(fp))
        {
            bail!("{field} path '{raw}' targets a forbidden system path '{f}'");
        }
    }

    // Never allow mounting FenoCroft's own config/data/socket directories (protects state.db and secrets.env),
    // with a narrow read-only exception for managed ACP adapter installs under `<data_dir>/acp/<id>/<version>`.
    let managed_ro_ok = !allow_under_home_dotdirs && is_managed_acp_adapter_path(&expanded, paths);
    for (is_data_dir, feno_dir) in [
        (false, normalize_lexical(&paths.config_dir)),
        (true, normalize_lexical(&paths.data_dir)),
        (false, normalize_lexical(&paths.socket_dir)),
    ] {
        if is_data_dir && managed_ro_ok {
            continue;
        }
        if paths_overlap(&expanded, &feno_dir) {
            bail!(
                "{field} path '{raw}' overlaps FenoCroft runtime directory '{}' (protects state.db and secrets.env)",
                feno_dir.display()
            );
        }
    }

    // Never allow mounting $HOME itself or unrelated credential stores (~/.ssh, ~/.gnupg, ~/.aws, ~/.kube).
    if let Some(home) = home_dir().map(|h| normalize_lexical(&h)) {
        if expanded == home {
            bail!("{field} path '{raw}' cannot mount $HOME directly");
        }
        for sensitive in [".ssh", ".gnupg", ".aws", ".kube", ".netrc", ".git-credentials"] {
            let sp = home.join(sensitive);
            if paths_overlap(&expanded, &sp) {
                bail!("{field} path '{raw}' overlaps forbidden credential path '{}'", sp.display());
            }
        }
        if !allow_under_home_dotdirs {
            for broad in [".local", ".local/share", ".config"] {
                let bp = home.join(broad);
                if expanded == bp {
                    bail!(
                        "{field} path '{raw}' cannot mount broad directory '{}' directly",
                        bp.display()
                    );
                }
            }
        } else {
            for broad in [".local", ".local/share", ".config"] {
                let bp = home.join(broad);
                if expanded == bp {
                    bail!(
                        "{field} path '{raw}' cannot mount broad directory '{}' directly; mount a specific agent subdirectory instead",
                        bp.display()
                    );
                }
            }
        }
    }

    Ok(())
}

/// Validates an optional read-only toolchain mount in `acp.ro_mounts`.
pub fn validate_safe_acp_ro_mount(raw: &str, paths: &PlatformPaths) -> Result<()> {
    validate_forbidden_host_path(raw, "acp.ro_mounts", false, paths)
}

/// Validates an opt-in credential/config mount in `acp.config_mounts`.
pub fn validate_safe_acp_config_mount(mount: &AcpConfigMount, paths: &PlatformPaths) -> Result<()> {
    validate_forbidden_host_path(&mount.host_path, "acp.config_mounts", true, paths)?;
    let guest = mount.effective_guest_path()?;
    if guest == "/" || guest == "/workspace" || guest.starts_with("/run/feno") {
        bail!(
            "acp.config_mounts guest_path '{guest}' conflicts with reserved croft mount points"
        );
    }
    Ok(())
}

/// Validates an `[providers.<name>.acp]` configuration block alongside parent `base_url`.
pub fn validate_acp_provider(
    prov_name: &str,
    base_url: &str,
    acp: &AcpProviderConfig,
    paths: &PlatformPaths,
) -> Result<()> {
    if acp.startup_timeout_ms == 0 || acp.prompt_timeout_ms == 0 {
        bail!("provider '{prov_name}' acp timeouts must be > 0");
    }

    match acp.transport {
        AcpTransportKind::Stdio => {
            if !acp.command.as_deref().is_some_and(|c| !c.trim().is_empty()) {
                bail!("provider '{prov_name}' acp transport = 'stdio' requires a non-empty 'command'");
            }
        }
        AcpTransportKind::Http => {
            if acp.sandbox == Some(AcpSandboxMode::Croft) {
                bail!("provider '{prov_name}' acp transport = 'http' cannot use sandbox = 'croft'");
            }
            let url = base_url.trim();
            if !url.starts_with("http://") && !url.starts_with("https://") {
                bail!(
                    "provider '{prov_name}' acp transport = 'http' requires base_url starting with http:// or https://"
                );
            }
        }
        AcpTransportKind::Websocket => {
            if acp.sandbox == Some(AcpSandboxMode::Croft) {
                bail!(
                    "provider '{prov_name}' acp transport = 'websocket' cannot use sandbox = 'croft'"
                );
            }
            let url = base_url.trim();
            if !url.starts_with("ws://") && !url.starts_with("wss://") {
                bail!(
                    "provider '{prov_name}' acp transport = 'websocket' requires base_url starting with ws:// or wss://"
                );
            }
        }
    }

    let sandbox = acp.effective_sandbox();
    if sandbox == AcpSandboxMode::Croft {
        if !acp.config_mounts.is_empty() && !acp.allow_credentials_in_croft {
            bail!(
                "provider '{prov_name}' configures acp.config_mounts without allow_credentials_in_croft = true \
                 (mounting agent config directories bypasses FenoCroft's Zero Secrets in the Croft policy and requires explicit opt-in)"
            );
        }
        if !acp.env_from_host.is_empty() && !acp.allow_credentials_in_croft {
            bail!(
                "provider '{prov_name}' configures acp.env_from_host in croft mode without allow_credentials_in_croft = true \
                 (use upstream_url credential proxy to keep secrets on the host, or explicitly opt in with allow_credentials_in_croft = true)"
            );
        }
    } else if !acp.config_mounts.is_empty() {
        bail!(
            "provider '{prov_name}' acp.config_mounts is only applicable when sandbox = 'croft'"
        );
    }

    for ro in &acp.ro_mounts {
        validate_safe_acp_ro_mount(ro, paths)?;
    }
    for cm in &acp.config_mounts {
        validate_safe_acp_config_mount(cm, paths)?;
    }

    if let Some(ref upstream) = acp.upstream_url {
        let u = upstream.trim();
        if !u.is_empty() {
            let valid_scheme = u.starts_with("https://")
                || u.starts_with("http://127.0.0.1")
                || u.starts_with("http://localhost")
                || u.starts_with("http://[::1]");
            if !valid_scheme {
                bail!(
                    "provider '{prov_name}' acp.upstream_url '{u}' must use https:// (or loopback http:// for local testing)"
                );
            }
            if !acp
                .upstream_env_url_var
                .as_deref()
                .is_some_and(|v| !v.trim().is_empty())
            {
                bail!(
                    "provider '{prov_name}' acp.upstream_url requires acp.upstream_env_url_var (e.g. 'ANTHROPIC_BASE_URL')"
                );
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_paths() -> PlatformPaths {
        PlatformPaths {
            config_dir: PathBuf::from("/tmp/feno-test-home/.config/feno"),
            data_dir: PathBuf::from("/tmp/feno-test-home/.local/share/feno"),
            socket_dir: PathBuf::from("/tmp/feno-test-home/.cache/feno/sock"),
            share_dir: PathBuf::from("/tmp/feno-test-home/.local/share/feno-shared"),
        }
    }

    #[test]
    fn stdio_defaults_to_croft_and_remote_defaults_to_host() {
        let stdio = AcpProviderConfig {
            transport: AcpTransportKind::Stdio,
            command: Some("claude-code-acp".into()),
            ..Default::default()
        };
        assert_eq!(stdio.effective_sandbox(), AcpSandboxMode::Croft);
        assert!(stdio.effective_expose_mcp_bridge());
        assert_eq!(stdio.security_posture(), "croft_zero_secrets");

        let ws = AcpProviderConfig {
            transport: AcpTransportKind::Websocket,
            ..Default::default()
        };
        assert_eq!(ws.effective_sandbox(), AcpSandboxMode::Host);
        assert!(!ws.effective_expose_mcp_bridge());
        assert_eq!(ws.security_posture(), "host_advisory");
    }

    #[test]
    fn config_mounts_require_explicit_allow_credentials_in_croft() {
        let paths = test_paths();
        let mut cfg = AcpProviderConfig {
            transport: AcpTransportKind::Stdio,
            command: Some("claude-code-acp".into()),
            config_mounts: vec![AcpConfigMount {
                host_path: "/opt/agent-auth/claude".into(),
                guest_path: String::new(),
                readonly: false,
            }],
            ..Default::default()
        };

        let err = validate_acp_provider("claude", "", &cfg, &paths)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("allow_credentials_in_croft"),
            "unexpected error: {err}"
        );

        cfg.allow_credentials_in_croft = true;
        validate_acp_provider("claude", "", &cfg, &paths).expect("explicit opt-in should pass");
        assert!(cfg.has_credentials_in_croft());
        assert_eq!(cfg.security_posture(), "croft_credentials_bypass");
        assert_eq!(
            cfg.config_mounts[0].effective_guest_path().unwrap(),
            "/tmp/feno-home/claude"
        );
    }

    #[test]
    fn rejects_feno_runtime_dirs_and_ssh_mounts() {
        let paths = test_paths();
        let bad_feno = AcpConfigMount {
            host_path: "/tmp/feno-test-home/.local/share/feno".into(),
            guest_path: "/tmp/feno-home/feno".into(),
            readonly: true,
        };
        assert!(validate_safe_acp_config_mount(&bad_feno, &paths).is_err());

        assert!(validate_safe_acp_ro_mount("/proc/self", &paths).is_err());
        assert!(validate_safe_acp_ro_mount("/etc/shadow", &paths).is_err());
        assert!(validate_safe_acp_ro_mount("/opt/nvm/v22", &paths).is_ok());

        // Managed ACP adapters under `<data_dir>/acp/<id>/<version>` are allowed read-only,
        // while `<data_dir>`, `<data_dir>/acp`, `<data_dir>/state.db`, and RW config_mounts stay blocked.
        let managed = "/tmp/feno-test-home/.local/share/feno/acp/claude-acp/0.25.0";
        assert!(validate_safe_acp_ro_mount(managed, &paths).is_ok());
        assert!(validate_safe_acp_ro_mount("/tmp/feno-test-home/.local/share/feno/acp", &paths).is_err());
        assert!(validate_safe_acp_ro_mount("/tmp/feno-test-home/.local/share/feno/state.db", &paths).is_err());
        assert!(validate_safe_acp_ro_mount("/tmp/feno-test-home/.local/share/feno/acp/registry-cache.json", &paths).is_err());
        let managed_rw = AcpConfigMount {
            host_path: managed.into(),
            guest_path: "/tmp/feno-home/acp".into(),
            readonly: false,
        };
        assert!(validate_safe_acp_config_mount(&managed_rw, &paths).is_err());
    }

    #[test]
    fn validates_upstream_proxy_and_remote_transports() {
        let paths = test_paths();
        let mut cfg = AcpProviderConfig {
            transport: AcpTransportKind::Stdio,
            command: Some("claude-code-acp".into()),
            upstream_url: Some("http://api.anthropic.com".into()),
            upstream_env_url_var: Some("ANTHROPIC_BASE_URL".into()),
            ..Default::default()
        };
        assert!(validate_acp_provider("c", "", &cfg, &paths).is_err());

        cfg.upstream_url = Some("https://api.anthropic.com".into());
        assert!(validate_acp_provider("c", "", &cfg, &paths).is_ok());
        assert!(cfg.uses_credential_proxy());

        let ws_cfg = AcpProviderConfig {
            transport: AcpTransportKind::Websocket,
            ..Default::default()
        };
        assert!(validate_acp_provider("r", "https://example.com/acp", &ws_cfg, &paths).is_err());
        assert!(validate_acp_provider("r", "wss://example.com/acp", &ws_cfg, &paths).is_ok());
    }

    #[test]
    fn feno_acp_exec_request_round_trips() {
        let req = FenoAcpExecRequest {
            command: "claude-code-acp".into(),
            args: vec!["--stdio".into()],
            env: BTreeMap::from([("ANTHROPIC_BASE_URL".into(), GUEST_HOST_BRIDGE_URL.into())]),
            cwd: "/workspace".into(),
        };
        let raw = serde_json::to_string(&req).unwrap();
        let parsed: FenoAcpExecRequest = serde_json::from_str(&raw).unwrap();
        assert_eq!(req, parsed);
    }
}
