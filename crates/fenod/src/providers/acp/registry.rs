use anyhow::{Context, Result, anyhow, bail, ensure};
use feno_protocol::{
    ACP_REGISTRY_URL, AcpBinaryTarget, AcpPackageTarget, AcpRegistryAgent, AcpRegistryDistribution,
    AcpRegistryDocument, AcpSandboxMode, AcpTransportKind,
    paths::{PlatformPaths, is_executable_file},
    ui_api::{
        AcpInstallMethod, AcpProviderDto, AcpProviderPresetHint, AcpRegistryEntryDto,
        InstallAcpAgentResponse, ListAcpRegistryResponse,
    },
};
use flate2::read::{DeflateDecoder, GzDecoder};
use reqwest::{Client, StatusCode, Url, header};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::PermissionsExt,
    path::{Component, Path, PathBuf},
    process::Stdio,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{io::AsyncWriteExt, process::Command};
use ulid::Ulid;

const REGISTRY_TTL: Duration = Duration::from_secs(900);
const MAX_REGISTRY_BYTES: usize = 8 * 1024 * 1024;
const MAX_ARCHIVE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_UNPACKED_BYTES: u64 = 512 * 1024 * 1024;
const MAX_UNPACKED_FILES: usize = 10_000;
const INSTALL_META_FILENAME: &str = ".feno-installed.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CachedRegistry {
    #[serde(rename = "_etag", default, skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    fetched_at_ms: i64,
    document: AcpRegistryDocument,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstalledAcpMetadata {
    pub id: String,
    pub version: String,
    pub method: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub installed_at_ms: i64,
}

pub struct LoadedAcpRegistry {
    pub document: AcpRegistryDocument,
    pub source: String,
    pub fetched_at_ms: i64,
    pub refresh_error: Option<String>,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn registry_url() -> (String, bool) {
    if let Ok(override_url) = std::env::var("FENO_ACP_REGISTRY_URL") {
        let trimmed = override_url.trim();
        if !trimmed.is_empty() {
            let allow_local_http = is_loopback_http(trimmed);
            return (trimmed.to_string(), allow_local_http);
        }
    }
    (ACP_REGISTRY_URL.to_string(), false)
}

fn is_loopback_http(url: &str) -> bool {
    Url::parse(url).is_ok_and(|u| {
        u.scheme() == "http"
            && matches!(u.host_str(), Some("127.0.0.1" | "localhost" | "::1"))
    })
}

fn validate_download_url(raw: &str, allow_local_http: bool) -> Result<()> {
    let parsed = Url::parse(raw).with_context(|| format!("invalid URL '{raw}'"))?;
    match parsed.scheme() {
        "https" => Ok(()),
        "http" if allow_local_http && is_loopback_http(raw) => Ok(()),
        other => bail!("ACP registry download URL '{raw}' uses disallowed scheme '{other}'"),
    }
}

fn build_http_client(allow_local_http: bool, timeout_secs: u64) -> Result<Client> {
    let mut builder = Client::builder()
        .timeout(Duration::from_secs(timeout_secs))
        .user_agent(concat!("fenocroft/", env!("CARGO_PKG_VERSION")));
    if !allow_local_http {
        builder = builder.https_only(true);
    } else {
        builder = builder.no_proxy();
    }
    builder.build().context("failed to build HTTP client")
}

fn is_safe_segment(seg: &str) -> bool {
    !seg.is_empty()
        && !seg.starts_with('.')
        && seg.len() <= 128
        && seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'+'))
}

fn validate_registry(doc: &AcpRegistryDocument) -> Result<()> {
    ensure!(!doc.version.trim().is_empty(), "ACP registry missing version");
    let mut seen = HashSet::new();
    for agent in &doc.agents {
        ensure!(
            is_safe_segment(&agent.id),
            "invalid ACP registry agent id {:?}",
            agent.id
        );
        ensure!(
            is_safe_segment(&agent.version),
            "invalid ACP registry agent version {:?} for {}",
            agent.version,
            agent.id
        );
        ensure!(
            seen.insert(agent.id.clone()),
            "duplicate ACP registry agent id '{}'",
            agent.id
        );
    }
    Ok(())
}

fn cache_path(paths: &PlatformPaths) -> PathBuf {
    paths.data_dir.join("acp/registry-cache.json")
}

fn read_cache(path: &Path) -> Result<CachedRegistry> {
    ensure!(
        fs::metadata(path)?.len() <= MAX_REGISTRY_BYTES as u64,
        "ACP registry cache exceeds size limit"
    );
    let cached: CachedRegistry = serde_json::from_slice(&fs::read(path)?)?;
    validate_registry(&cached.document)?;
    Ok(cached)
}

fn write_cache(path: &Path, cached: &CachedRegistry) -> Result<()> {
    let dir = path
        .parent()
        .context("ACP registry cache has no parent directory")?;
    PlatformPaths::ensure_private_dir(dir)?;
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    serde_json::to_writer(&mut tmp, cached)?;
    tmp.flush()?;
    tmp.persist(path)?;
    Ok(())
}

/// Fetches (or serves from TTL/ETag cache) the official ACP Registry document.
pub async fn load_registry(paths: &PlatformPaths, force_refresh: bool) -> Result<LoadedAcpRegistry> {
    let (url, allow_local_http) = registry_url();
    validate_download_url(&url, allow_local_http)?;

    let path = cache_path(paths);
    let cached = read_cache(&path).ok();
    let fresh = fs::metadata(&path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|m| m.elapsed().ok())
        .is_some_and(|age| age < REGISTRY_TTL);

    if !force_refresh
        && fresh
        && let Some(c) = cached
    {
        return Ok(LoadedAcpRegistry {
            document: c.document,
            source: "cache".to_string(),
            fetched_at_ms: c.fetched_at_ms,
            refresh_error: None,
        });
    }

    let client = build_http_client(allow_local_http, 15)?;
    let mut req = client.get(&url);
    let cached_etag = cached.as_ref().and_then(|c| c.etag.as_deref());
    if let Some(etag) = cached_etag {
        req = req.header(header::IF_NONE_MATCH, etag);
    }

    match req.send().await {
        Ok(mut resp) => {
            if resp.status() == StatusCode::NOT_MODIFIED
                && let Some(mut c) = cached
            {
                c.fetched_at_ms = now_ms();
                let _ = write_cache(&path, &c);
                return Ok(LoadedAcpRegistry {
                    document: c.document,
                    source: "cache".to_string(),
                    fetched_at_ms: c.fetched_at_ms,
                    refresh_error: None,
                });
            }
            if resp.status() != StatusCode::OK {
                let err_msg = format!("ACP registry returned HTTP {}", resp.status());
                if let Some(c) = cached {
                    return Ok(LoadedAcpRegistry {
                        document: c.document,
                        source: "stale_cache".to_string(),
                        fetched_at_ms: c.fetched_at_ms,
                        refresh_error: Some(err_msg),
                    });
                }
                bail!("{err_msg}");
            }

            let etag = resp
                .headers()
                .get(header::ETAG)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let mut bytes = Vec::new();
            while let Some(chunk) = resp.chunk().await? {
                ensure!(
                    bytes.len() + chunk.len() <= MAX_REGISTRY_BYTES,
                    "ACP registry response exceeds {} bytes",
                    MAX_REGISTRY_BYTES
                );
                bytes.extend_from_slice(&chunk);
            }
            let doc: AcpRegistryDocument =
                serde_json::from_slice(&bytes).context("invalid ACP registry JSON")?;
            validate_registry(&doc)?;
            let fetched_at_ms = now_ms();
            let next_cache = CachedRegistry {
                etag,
                fetched_at_ms,
                document: doc.clone(),
            };
            let save_err = write_cache(&path, &next_cache)
                .err()
                .map(|e| format!("{e:#}"));
            Ok(LoadedAcpRegistry {
                document: doc,
                source: "remote".to_string(),
                fetched_at_ms,
                refresh_error: save_err,
            })
        }
        Err(err) => {
            let err_msg = format!("could not fetch ACP registry: {err}");
            if let Some(c) = cached {
                return Ok(LoadedAcpRegistry {
                    document: c.document,
                    source: "stale_cache".to_string(),
                    fetched_at_ms: c.fetched_at_ms,
                    refresh_error: Some(err_msg),
                });
            }
            Err(anyhow!("{err_msg}"))
        }
    }
}

/// Selects the best matching prebuilt binary target for the current host OS and architecture.
pub fn host_binary_target(dist: &AcpRegistryDistribution) -> Option<(&'static str, &AcpBinaryTarget)> {
    let candidates: &[&str] = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => &["linux-x86_64", "linux-x86_64-musl"],
        ("linux", "aarch64") => &["linux-aarch64", "linux-aarch64-musl"],
        ("macos", "aarch64") => &["darwin-aarch64", "darwin-x86_64"],
        ("macos", "x86_64") => &["darwin-x86_64"],
        ("windows", "x86_64") => &["windows-x86_64"],
        ("windows", "aarch64") => &["windows-aarch64"],
        _ => &[],
    };
    for key in candidates {
        if let Some(target) = dist.binary.get(*key) {
            return Some((*key, target));
        }
    }
    None
}

/// Lists supported installation methods on this host in priority order (`binary`, `npx`, `uvx`).
pub fn supported_methods(agent: &AcpRegistryAgent) -> Vec<String> {
    let mut out = Vec::new();
    if host_binary_target(&agent.distribution).is_some() {
        out.push("binary".to_string());
    }
    if agent.distribution.npx.is_some() {
        out.push("npx".to_string());
    }
    if agent.distribution.uvx.is_some() {
        out.push("uvx".to_string());
    }
    out
}

/// Curated FenoCroft security/proxy preset hints for well-known ACP Registry agents.
pub fn preset_hint_for(agent_id: &str) -> Option<AcpProviderPresetHint> {
    match agent_id {
        "antigravity-acp" | "antigravity" => Some(AcpProviderPresetHint {
            config_host_path: Some("~/.gemini/antigravity-cli".into()),
            notes: Some(
                "Uses Google Antigravity login (OS keyring in host mode, or opt-in ~/.gemini/antigravity-cli mount with AGY_ACP_FORCE_FILE_STORAGE=1)."
                    .into(),
            ),
            ..Default::default()
        }),
        "claude-acp" => Some(AcpProviderPresetHint {
            api_key_env: Some("ANTHROPIC_API_KEY".into()),
            upstream_url: Some("https://api.anthropic.com".into()),
            upstream_auth_header: Some("x-api-key".into()),
            upstream_auth_prefix: None,
            upstream_env_url_var: Some("ANTHROPIC_BASE_URL".into()),
            upstream_env_key_var: Some("ANTHROPIC_API_KEY".into()),
            config_host_path: Some("~/.claude".into()),
            notes: Some(
                "Supports Zero-Secrets Anthropic API key proxy in feno-croft, or opt-in ~/.claude subscription mount."
                    .into(),
            ),
        }),
        "codex-acp" => Some(AcpProviderPresetHint {
            api_key_env: Some("OPENAI_API_KEY".into()),
            upstream_url: Some("https://api.openai.com/v1".into()),
            upstream_auth_header: Some("authorization".into()),
            upstream_auth_prefix: Some("Bearer ".into()),
            upstream_env_url_var: Some("OPENAI_BASE_URL".into()),
            upstream_env_key_var: Some("OPENAI_API_KEY".into()),
            config_host_path: Some("~/.codex".into()),
            notes: Some(
                "Supports Zero-Secrets OpenAI API key proxy in feno-croft, or opt-in ~/.codex ChatGPT login mount."
                    .into(),
            ),
        }),
        "gemini" => Some(AcpProviderPresetHint {
            api_key_env: Some("GEMINI_API_KEY".into()),
            upstream_url: Some("https://generativelanguage.googleapis.com".into()),
            upstream_auth_header: Some("x-goog-api-key".into()),
            upstream_auth_prefix: None,
            upstream_env_url_var: Some("GOOGLE_GEMINI_BASE_URL".into()),
            upstream_env_key_var: Some("GEMINI_API_KEY".into()),
            config_host_path: Some("~/.gemini".into()),
            notes: Some(
                "Supports Zero-Secrets Gemini API key proxy in feno-croft, or opt-in ~/.gemini Google login mount."
                    .into(),
            ),
        }),
        "opencode" => Some(AcpProviderPresetHint {
            config_host_path: Some("~/.local/share/opencode".into()),
            notes: Some(
                "Runs sandboxed in feno-croft. Opt into mounting ~/.local/share/opencode if using saved OpenCode provider logins."
                    .into(),
            ),
            ..Default::default()
        }),
        "github-copilot-cli" => Some(AcpProviderPresetHint {
            config_host_path: Some("~/.copilot".into()),
            notes: Some(
                "Uses GitHub Copilot credentials; opt into mounting ~/.copilot in croft or select host sandbox mode."
                    .into(),
            ),
            ..Default::default()
        }),
        "goose" => Some(AcpProviderPresetHint {
            config_host_path: Some("~/.config/goose".into()),
            ..Default::default()
        }),
        "cursor" => Some(AcpProviderPresetHint {
            config_host_path: Some("~/.cursor".into()),
            ..Default::default()
        }),
        _ => None,
    }
}

/// Checks if a managed adapter is installed under `<data_dir>/acp/<id>/<version>`.
pub fn find_installed_adapter(
    paths: &PlatformPaths,
    id: &str,
    preferred_version: Option<&str>,
) -> Option<InstalledAcpMetadata> {
    if !is_safe_segment(id) {
        return None;
    }
    let agent_dir = paths.data_dir.join("acp").join(id);
    if !agent_dir.is_dir() {
        return None;
    }

    let load_meta = |ver_dir: &Path| -> Option<InstalledAcpMetadata> {
        let raw = fs::read(ver_dir.join(INSTALL_META_FILENAME)).ok()?;
        let meta: InstalledAcpMetadata = serde_json::from_slice(&raw).ok()?;
        if is_executable_file(Path::new(&meta.command)) {
            Some(meta)
        } else {
            None
        }
    };

    if let Some(ver) = preferred_version
        && is_safe_segment(ver)
        && let Some(meta) = load_meta(&agent_dir.join(ver))
    {
        return Some(meta);
    }

    let mut found: Vec<InstalledAcpMetadata> = fs::read_dir(&agent_dir)
        .ok()?
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.path().is_dir())
        .filter_map(|entry| load_meta(&entry.path()))
        .collect();
    found.sort_by_key(|m| m.installed_at_ms);
    found.pop()
}

/// Strips scope/version suffixes from an npm or PyPI package specifier to derive a candidate binary name.
fn package_bin_candidate(package_spec: &str) -> Option<String> {
    let tail = package_spec.rsplit('/').next().unwrap_or(package_spec);
    let name = tail
        .split(['=', '<', '>', '!', '[', '@'])
        .next()
        .unwrap_or(tail)
        .trim();
    if name.is_empty() {
        None
    } else {
        Some(name.to_string())
    }
}

/// Extracts the default executable name, arguments, and environment variables declared by
/// the registry's distribution for this host (`binary` -> `npx` -> `uvx`).
pub fn default_distribution_invocation(
    agent: &AcpRegistryAgent,
) -> (Option<String>, Vec<String>, BTreeMap<String, String>) {
    if let Some((_, bin)) = host_binary_target(&agent.distribution) {
        let cmd = Path::new(bin.cmd.trim())
            .file_name()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        return (cmd, bin.args.clone(), bin.env.clone());
    }
    if let Some(ref npx) = agent.distribution.npx {
        let cmd = package_bin_candidate(&npx.package).or_else(|| Some(agent.id.clone()));
        return (cmd, npx.args.clone(), npx.env.clone());
    }
    if let Some(ref uvx) = agent.distribution.uvx {
        let cmd = package_bin_candidate(&uvx.package).or_else(|| Some(agent.id.clone()));
        return (cmd, uvx.args.clone(), uvx.env.clone());
    }
    (None, Vec::new(), BTreeMap::new())
}

/// Extra host binary aliases when a CLI's local executable name differs from its registry ID.
fn host_path_aliases(agent_id: &str) -> &'static [&'static str] {
    match agent_id {
        // Prefer `agy` CLI over the Electron desktop `antigravity` binary when both are on PATH.
        "antigravity-acp" | "antigravity" => &["agy", "antigravity"],
        "claude-acp" => &["claude-agent-acp"],
        "github-copilot-cli" => &["copilot"],
        _ => &[],
    }
}

/// Checks if an agent's binary command is already present on host `PATH`.
fn find_on_host_path(agent: &AcpRegistryAgent) -> Option<String> {
    let mut candidate_names: Vec<String> = Vec::new();
    let mut push_unique = |name: String| {
        if !name.is_empty() && !candidate_names.iter().any(|n| n == &name) {
            candidate_names.push(name);
        }
    };
    for alias in host_path_aliases(&agent.id) {
        push_unique((*alias).to_string());
    }
    if let Some((_, bin)) = host_binary_target(&agent.distribution)
        && let Some(name) = Path::new(bin.cmd.trim()).file_name().and_then(|s| s.to_str())
    {
        push_unique(name.to_string());
    }
    if let Some(ref npx) = agent.distribution.npx
        && let Some(name) = package_bin_candidate(&npx.package)
    {
        push_unique(name);
    }
    if let Some(ref uvx) = agent.distribution.uvx
        && let Some(name) = package_bin_candidate(&uvx.package)
    {
        push_unique(name);
    }
    push_unique(agent.id.clone());

    let path_var = std::env::var_os("PATH")?;
    for name in candidate_names {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(&name);
            if is_executable_file(&candidate) {
                return Some(candidate.display().to_string());
            }
        }
    }
    None
}

/// Builds the full UI/CLI listing of the official ACP Registry merged with local install status.
pub async fn list_acp_registry(
    paths: &PlatformPaths,
    force_refresh: bool,
) -> Result<ListAcpRegistryResponse> {
    let loaded = load_registry(paths, force_refresh).await?;
    let mut entries = Vec::with_capacity(loaded.document.agents.len());
    for agent in &loaded.document.agents {
        let installed = find_installed_adapter(paths, &agent.id, Some(&agent.version));
        let on_path = find_on_host_path(agent);
        let (default_command, default_args, default_env) = default_distribution_invocation(agent);
        entries.push(AcpRegistryEntryDto {
            id: agent.id.clone(),
            name: agent.name.clone(),
            version: agent.version.clone(),
            description: agent.description.clone(),
            repository: agent.repository.clone(),
            website: agent.website.clone(),
            license: agent.license.clone(),
            icon: agent.icon.clone(),
            supported_methods: supported_methods(agent),
            installed: installed.is_some(),
            installed_version: installed.as_ref().map(|m| m.version.clone()),
            installed_method: installed.as_ref().map(|m| m.method.clone()),
            installed_command: installed.as_ref().map(|m| m.command.clone()),
            installed_args: installed
                .as_ref()
                .map(|m| m.args.clone())
                .unwrap_or_default(),
            on_path_command: on_path,
            default_command,
            default_args,
            default_env,
            preset_hint: preset_hint_for(&agent.id),
        });
    }
    entries.sort_by_key(|a| a.name.to_lowercase());
    Ok(ListAcpRegistryResponse {
        version: loaded.document.version,
        source: loaded.source,
        fetched_at_ms: loaded.fetched_at_ms,
        refresh_error: loaded.refresh_error,
        agents: entries,
    })
}

fn build_suggested_acp(
    agent_id: &str,
    command: &str,
    args: &[String],
) -> (AcpProviderDto, Option<String>) {
    let hint = preset_hint_for(agent_id);
    let dto = AcpProviderDto {
        transport: AcpTransportKind::Stdio,
        sandbox: AcpSandboxMode::Croft,
        command: Some(command.to_string()),
        args: args.to_vec(),
        env_passthrough: Vec::new(),
        env_from_host: BTreeMap::new(),
        allow_credentials_in_croft: false,
        config_mounts: Vec::new(),
        ro_mounts: Vec::new(),
        upstream_url: hint.as_ref().and_then(|h| h.upstream_url.clone()),
        upstream_auth_header: hint.as_ref().and_then(|h| h.upstream_auth_header.clone()),
        upstream_auth_prefix: hint.as_ref().and_then(|h| h.upstream_auth_prefix.clone()),
        upstream_env_url_var: hint.as_ref().and_then(|h| h.upstream_env_url_var.clone()),
        upstream_env_key_var: hint.as_ref().and_then(|h| h.upstream_env_key_var.clone()),
        auth_method_id: None,
        expose_mcp_bridge: Some(true),
        config_options: BTreeMap::new(),
        security_posture: Some("croft_zero_secrets".to_string()),
    };
    let api_key_env = hint.and_then(|h| h.api_key_env);
    (dto, api_key_env)
}

/// Downloads and installs an ACP Registry adapter into `<data_dir>/acp/<id>/<version>/`.
pub async fn install_acp_agent(
    paths: &PlatformPaths,
    id: &str,
    requested_method: AcpInstallMethod,
) -> Result<InstallAcpAgentResponse> {
    ensure!(is_safe_segment(id), "invalid ACP agent id '{id}'");
    let (_, allow_local_http) = registry_url();
    let loaded = load_registry(paths, false).await?;
    let agent = loaded
        .document
        .agents
        .into_iter()
        .find(|a| a.id == id)
        .ok_or_else(|| anyhow!("ACP registry agent '{id}' not found"))?;
    ensure!(
        is_safe_segment(&agent.version),
        "invalid version '{}' for ACP agent '{id}'",
        agent.version
    );

    let chosen_method = select_install_method(&agent, requested_method)?;
    let agent_parent = paths.data_dir.join("acp").join(&agent.id);
    PlatformPaths::ensure_private_dir(&agent_parent)?;

    let final_dir = agent_parent.join(&agent.version);
    let stage_dir = agent_parent.join(format!(".stage-{}", Ulid::new()));
    fs::create_dir_all(&stage_dir)
        .with_context(|| format!("failed to create staging dir {}", stage_dir.display()))?;

    let install_result: Result<(String, Vec<String>, BTreeMap<String, String>)> = match chosen_method
    {
        "binary" => {
            let (_, target) = host_binary_target(&agent.distribution)
                .ok_or_else(|| anyhow!("no prebuilt binary target for this platform"))?;
            install_binary_into(target, &stage_dir, &final_dir, allow_local_http).await
        }
        "npx" => {
            let target = agent
                .distribution
                .npx
                .as_ref()
                .ok_or_else(|| anyhow!("agent '{}' has no npx distribution", agent.id))?;
            install_npx_into(&agent.id, target, &stage_dir, &final_dir).await
        }
        "uvx" => {
            let target = agent
                .distribution
                .uvx
                .as_ref()
                .ok_or_else(|| anyhow!("agent '{}' has no uvx distribution", agent.id))?;
            install_uvx_into(&agent.id, target, &stage_dir, &final_dir).await
        }
        other => bail!("unsupported install method '{other}'"),
    };

    let (command, args, env) = match install_result {
        Ok(res) => res,
        Err(err) => {
            let _ = fs::remove_dir_all(&stage_dir);
            return Err(err);
        }
    };

    let meta = InstalledAcpMetadata {
        id: agent.id.clone(),
        version: agent.version.clone(),
        method: chosen_method.to_string(),
        command: command.clone(),
        args: args.clone(),
        env: env.clone(),
        installed_at_ms: now_ms(),
    };
    let meta_bytes = serde_json::to_vec_pretty(&meta)?;
    if let Err(err) = fs::write(stage_dir.join(INSTALL_META_FILENAME), meta_bytes) {
        let _ = fs::remove_dir_all(&stage_dir);
        return Err(err.into());
    }

    // Atomically swap into `<data_dir>/acp/<id>/<version>`.
    let backup_dir = if final_dir.exists() {
        let bak = agent_parent.join(format!(".old-{}", Ulid::new()));
        fs::rename(&final_dir, &bak)
            .with_context(|| format!("failed to move old install {}", final_dir.display()))?;
        Some(bak)
    } else {
        None
    };

    if let Err(err) = fs::rename(&stage_dir, &final_dir) {
        let _ = fs::remove_dir_all(&stage_dir);
        if let Some(bak) = backup_dir {
            let _ = fs::rename(bak, &final_dir);
        }
        return Err(err).with_context(|| {
            format!(
                "failed to finalize ACP adapter install into {}",
                final_dir.display()
            )
        });
    }
    if let Some(bak) = backup_dir {
        let _ = fs::remove_dir_all(bak);
    }

    ensure!(
        is_executable_file(Path::new(&command)),
        "installed ACP adapter command '{}' is missing or not executable after finalize",
        command
    );

    let (suggested_acp, suggested_api_key_env) = build_suggested_acp(&agent.id, &command, &args);
    Ok(InstallAcpAgentResponse {
        id: agent.id,
        name: agent.name,
        version: agent.version,
        method: chosen_method.to_string(),
        install_dir: final_dir.display().to_string(),
        command,
        args,
        env,
        suggested_acp,
        suggested_api_key_env,
    })
}

fn select_install_method(
    agent: &AcpRegistryAgent,
    requested: AcpInstallMethod,
) -> Result<&'static str> {
    let has_binary = host_binary_target(&agent.distribution).is_some();
    let has_npx = agent.distribution.npx.is_some();
    let has_uvx = agent.distribution.uvx.is_some();

    match requested {
        AcpInstallMethod::Binary => {
            ensure!(
                has_binary,
                "agent '{}' does not publish a prebuilt binary for {}-{}",
                agent.id,
                std::env::consts::OS,
                std::env::consts::ARCH
            );
            Ok("binary")
        }
        AcpInstallMethod::Npx => {
            ensure!(
                has_npx,
                "agent '{}' does not publish an npx distribution",
                agent.id
            );
            Ok("npx")
        }
        AcpInstallMethod::Uvx => {
            ensure!(
                has_uvx,
                "agent '{}' does not publish a uvx distribution",
                agent.id
            );
            Ok("uvx")
        }
        AcpInstallMethod::Auto => {
            if has_binary {
                Ok("binary")
            } else if has_npx {
                Ok("npx")
            } else if has_uvx {
                Ok("uvx")
            } else {
                bail!(
                    "agent '{}' has no supported distribution for {}-{}",
                    agent.id,
                    std::env::consts::OS,
                    std::env::consts::ARCH
                )
            }
        }
    }
}

fn decode_sha256_hex(raw: &str) -> Result<[u8; 32]> {
    let trimmed = raw.trim();
    let bytes = hex::decode(trimmed).with_context(|| format!("invalid sha256 hex '{trimmed}'"))?;
    let arr: [u8; 32] = bytes
        .try_into()
        .map_err(|_| anyhow!("sha256 must be 64 hex characters"))?;
    Ok(arr)
}

fn clean_relative_cmd(cmd: &str) -> Result<PathBuf> {
    let trimmed = cmd.trim();
    ensure!(!trimmed.is_empty(), "ACP binary target has empty cmd");
    let mut out = PathBuf::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::CurDir => {}
            Component::Normal(seg) => out.push(seg),
            _ => bail!("ACP binary target cmd '{cmd}' must be a safe relative path"),
        }
    }
    ensure!(
        !out.as_os_str().is_empty(),
        "ACP binary target cmd '{cmd}' resolves to empty path"
    );
    Ok(out)
}

async fn install_binary_into(
    target: &AcpBinaryTarget,
    stage_dir: &Path,
    final_dir: &Path,
    allow_local_http: bool,
) -> Result<(String, Vec<String>, BTreeMap<String, String>)> {
    validate_download_url(&target.archive, allow_local_http)?;
    let expected_sha = target
        .sha256
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(decode_sha256_hex)
        .transpose()?;
    let rel_cmd = clean_relative_cmd(&target.cmd)?;

    let client = build_http_client(allow_local_http, 180)?;
    let mut resp = client
        .get(&target.archive)
        .send()
        .await
        .with_context(|| format!("failed to download {}", target.archive))?
        .error_for_status()
        .with_context(|| format!("HTTP error downloading {}", target.archive))?;

    let mut downloaded = tokio::fs::File::from_std(tempfile::tempfile()?);
    let mut size: u64 = 0;
    let mut hasher = Sha256::new();
    while let Some(chunk) = resp.chunk().await? {
        size += chunk.len() as u64;
        ensure!(
            size <= MAX_ARCHIVE_BYTES,
            "ACP adapter archive exceeds maximum size ({MAX_ARCHIVE_BYTES} bytes)"
        );
        hasher.update(&chunk);
        downloaded.write_all(&chunk).await?;
    }
    let actual: [u8; 32] = hasher.finalize().into();
    if let Some(expected) = expected_sha {
        ensure!(
            actual == expected,
            "CHECKSUM_MISMATCH: expected {}, got {}",
            hex::encode(expected),
            hex::encode(actual)
        );
    }
    downloaded.flush().await?;

    let archive_file = downloaded.into_std().await;
    let archive_url = target.archive.clone();
    let stage_owned = stage_dir.to_path_buf();
    let rel_cmd_clone = rel_cmd.clone();
    let resolved_rel = tokio::task::spawn_blocking(move || {
        unpack_archive_or_binary(archive_file, &archive_url, &stage_owned, &rel_cmd_clone)
    })
    .await??;

    let final_cmd = final_dir.join(&resolved_rel);
    Ok((
        final_cmd.display().to_string(),
        target.args.clone(),
        target.env.clone(),
    ))
}

fn sanitize_rel_entry_path(raw: &Path) -> Result<PathBuf> {
    let mut out = PathBuf::new();
    for comp in raw.components() {
        match comp {
            Component::CurDir => {}
            Component::Normal(seg) => out.push(seg),
            _ => bail!("archive entry '{}' contains unsafe path components", raw.display()),
        }
    }
    Ok(out)
}

fn unpack_tar_stream<R: Read>(reader: R, stage_dir: &Path) -> Result<()> {
    let mut archive = tar::Archive::new(reader.take(MAX_UNPACKED_BYTES));
    let mut file_count = 0usize;
    for entry_res in archive.entries()? {
        let mut entry = entry_res?;
        file_count += 1;
        ensure!(
            file_count <= MAX_UNPACKED_FILES,
            "archive exceeds maximum file count ({MAX_UNPACKED_FILES})"
        );
        let rel = sanitize_rel_entry_path(&entry.path()?)?;
        if rel.as_os_str().is_empty() {
            continue;
        }
        let dest = stage_dir.join(&rel);
        let etype = entry.header().entry_type();
        if etype.is_dir() {
            fs::create_dir_all(&dest)?;
        } else if etype.is_file() {
            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent)?;
            }
            let mut out = fs::File::create(&dest)?;
            let copied = io::copy(&mut entry, &mut out)?;
            ensure!(copied == entry.size(), "truncated tar archive entry");
            if let Ok(mode) = entry.header().mode() {
                let perms = mode & 0o777;
                if perms != 0 {
                    let _ = out.set_permissions(fs::Permissions::from_mode(perms));
                }
            }
        } else if etype.is_symlink() {
            // Only permit relative symlinks that stay inside `stage_dir`.
            let link_target = entry
                .link_name()?
                .ok_or_else(|| anyhow!("symlink entry missing target"))?;
            ensure!(
                !link_target.is_absolute(),
                "archive symlink '{}' points to absolute path",
                rel.display()
            );
            let parent_rel = rel.parent().unwrap_or_else(|| Path::new(""));
            let mut depth: isize = parent_rel.components().count() as isize;
            for c in link_target.components() {
                match c {
                    Component::CurDir => {}
                    Component::Normal(_) => depth += 1,
                    Component::ParentDir => {
                        depth -= 1;
                        ensure!(
                            depth >= 0,
                            "archive symlink '{}' escapes extraction directory",
                            rel.display()
                        );
                    }
                    _ => bail!("unsafe symlink target in archive"),
                }
            }
            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent)?;
            }
            std::os::unix::fs::symlink(link_target.as_ref(), &dest)?;
        } else {
            // Ignore PAX headers / extended metadata; reject device nodes / FIFOs.
            ensure!(
                !etype.is_block_special() && !etype.is_character_special() && !etype.is_fifo(),
                "archive contains forbidden special file '{}'",
                rel.display()
            );
        }
    }
    ensure!(
        archive.into_inner().limit() > 0,
        "unpacked ACP adapter archive exceeds maximum size ({MAX_UNPACKED_BYTES} bytes)"
    );
    Ok(())
}

/// Safe, pure-Rust ZIP extractor supporting STORE (0) and DEFLATE (8) entries via `flate2`.
fn unpack_zip_safe(file: &mut fs::File, stage_dir: &Path) -> Result<()> {
    let file_len = file.seek(SeekFrom::End(0))?;
    ensure!(file_len >= 22, "zip archive is truncated");

    // Locate End of Central Directory (EOCD) record (signature 0x06054b50) in the last 66 KiB.
    let search_len = file_len.min(65_557) as usize;
    file.seek(SeekFrom::Start(file_len - search_len as u64))?;
    let mut tail = vec![0u8; search_len];
    file.read_exact(&mut tail)?;

    let eocd_pos = (0..=tail.len().saturating_sub(22))
        .rev()
        .find(|&i| tail[i..i + 4] == [0x50, 0x4b, 0x05, 0x06])
        .ok_or_else(|| anyhow!("invalid zip archive: missing EOCD record"))?;
    let eocd = &tail[eocd_pos..];
    let entry_count = u16::from_le_bytes([eocd[10], eocd[11]]) as usize;
    let cd_size = u32::from_le_bytes([eocd[12], eocd[13], eocd[14], eocd[15]]) as usize;
    let cd_offset = u32::from_le_bytes([eocd[16], eocd[17], eocd[18], eocd[19]]) as u64;

    ensure!(
        entry_count <= MAX_UNPACKED_FILES,
        "zip archive exceeds maximum file count ({MAX_UNPACKED_FILES})"
    );
    ensure!(
        cd_offset.saturating_add(cd_size as u64) <= file_len,
        "zip central directory out of bounds"
    );

    file.seek(SeekFrom::Start(cd_offset))?;
    let mut cd = vec![0u8; cd_size];
    file.read_exact(&mut cd)?;

    let mut pos = 0usize;
    let mut total_unpacked: u64 = 0;

    for _ in 0..entry_count {
        ensure!(
            pos + 46 <= cd.len() && cd[pos..pos + 4] == [0x50, 0x4b, 0x01, 0x02],
            "invalid zip central directory header"
        );
        let method = u16::from_le_bytes([cd[pos + 10], cd[pos + 11]]);
        let comp_size = u32::from_le_bytes([cd[pos + 20], cd[pos + 21], cd[pos + 22], cd[pos + 23]]) as u64;
        let uncomp_size = u32::from_le_bytes([cd[pos + 24], cd[pos + 25], cd[pos + 26], cd[pos + 27]]) as u64;
        let name_len = u16::from_le_bytes([cd[pos + 28], cd[pos + 29]]) as usize;
        let extra_len = u16::from_le_bytes([cd[pos + 30], cd[pos + 31]]) as usize;
        let comment_len = u16::from_le_bytes([cd[pos + 32], cd[pos + 33]]) as usize;
        let ext_attrs = u32::from_le_bytes([cd[pos + 38], cd[pos + 39], cd[pos + 40], cd[pos + 41]]);
        let local_offset = u32::from_le_bytes([cd[pos + 42], cd[pos + 43], cd[pos + 44], cd[pos + 45]]) as u64;

        let name_start = pos + 46;
        let name_end = name_start + name_len;
        ensure!(name_end <= cd.len(), "truncated zip filename");
        let name = std::str::from_utf8(&cd[name_start..name_end])
            .context("non-UTF-8 filename in zip archive")?;
        pos = name_end + extra_len + comment_len;

        // Skip directories and symlinks (Unix S_IFLNK = 0o120000).
        let unix_mode = ext_attrs >> 16;
        if name.ends_with('/') {
            let rel = sanitize_rel_entry_path(Path::new(name))?;
            if !rel.as_os_str().is_empty() {
                fs::create_dir_all(stage_dir.join(rel))?;
            }
            continue;
        }
        if (unix_mode & 0o170000) == 0o120000 {
            continue;
        }

        let rel = sanitize_rel_entry_path(Path::new(name))?;
        if rel.as_os_str().is_empty() {
            continue;
        }

        // Parse local file header to find compressed data offset.
        ensure!(local_offset + 30 <= file_len, "zip local header out of bounds");
        file.seek(SeekFrom::Start(local_offset))?;
        let mut lfh = [0u8; 30];
        file.read_exact(&mut lfh)?;
        ensure!(lfh[0..4] == [0x50, 0x4b, 0x03, 0x04], "invalid zip local header");
        let lfh_name_len = u16::from_le_bytes([lfh[26], lfh[27]]) as u64;
        let lfh_extra_len = u16::from_le_bytes([lfh[28], lfh[29]]) as u64;
        let data_offset = local_offset + 30 + lfh_name_len + lfh_extra_len;
        ensure!(
            data_offset.saturating_add(comp_size) <= file_len,
            "zip entry data out of bounds"
        );
        file.seek(SeekFrom::Start(data_offset))?;

        let dest = stage_dir.join(&rel);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut out = fs::File::create(&dest)?;
        let remaining_budget = MAX_UNPACKED_BYTES.saturating_sub(total_unpacked);
        ensure!(
            uncomp_size <= remaining_budget,
            "unpacked zip archive exceeds maximum size ({MAX_UNPACKED_BYTES} bytes)"
        );

        let copied = match method {
            0 => {
                let mut reader = file.take(comp_size.min(remaining_budget));
                io::copy(&mut reader, &mut out)?
            }
            8 => {
                let compressed = file.take(comp_size);
                let mut decoder = DeflateDecoder::new(compressed).take(remaining_budget + 1);
                let n = io::copy(&mut decoder, &mut out)?;
                ensure!(
                    n <= remaining_budget,
                    "unpacked zip archive exceeds maximum size ({MAX_UNPACKED_BYTES} bytes)"
                );
                n
            }
            other => bail!("unsupported zip compression method {other} for '{name}'"),
        };
        total_unpacked = total_unpacked.saturating_add(copied);

        let perms = unix_mode & 0o777;
        if perms != 0 {
            let _ = out.set_permissions(fs::Permissions::from_mode(perms));
        }
    }

    Ok(())
}

fn unpack_archive_or_binary(
    mut archive: fs::File,
    archive_url: &str,
    stage_dir: &Path,
    rel_cmd: &Path,
) -> Result<PathBuf> {
    archive.rewind()?;
    let mut magic = [0u8; 4];
    let n = archive.read(&mut magic)?;
    archive.rewind()?;

    let lower_url = archive_url.to_ascii_lowercase();
    let is_gzip = (n >= 2 && magic[0] == 0x1f && magic[1] == 0x8b)
        || lower_url.ends_with(".tar.gz")
        || lower_url.ends_with(".tgz");
    let is_zstd = (n >= 4 && magic == [0x28, 0xb5, 0x2f, 0xfd])
        || lower_url.ends_with(".tar.zst")
        || lower_url.ends_with(".tzst");
    let is_zip = (n >= 4 && magic == [0x50, 0x4b, 0x03, 0x04]) || lower_url.ends_with(".zip");

    if is_gzip {
        unpack_tar_stream(GzDecoder::new(archive), stage_dir)?;
    } else if is_zstd {
        unpack_tar_stream(zstd::stream::read::Decoder::new(archive)?, stage_dir)?;
    } else if is_zip {
        unpack_zip_safe(&mut archive, stage_dir)?;
    } else {
        // Treat as raw single-file executable.
        let dest = stage_dir.join(rel_cmd);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut out = fs::File::create(&dest)?;
        io::copy(&mut archive, &mut out)?;
        out.set_permissions(fs::Permissions::from_mode(0o755))?;
    }

    // Locate `rel_cmd` directly in `stage_dir`, or inside a single top-level directory wrapper if the archive had one.
    let direct = stage_dir.join(rel_cmd);
    let resolved_rel = if direct.is_file() {
        rel_cmd.to_path_buf()
    } else if let Some(found) = find_file_in_stage(stage_dir, rel_cmd) {
        found
    } else {
        bail!(
            "extracted archive did not contain expected executable '{}'",
            rel_cmd.display()
        );
    };

    let full_cmd = stage_dir.join(&resolved_rel);
    fs::set_permissions(&full_cmd, fs::Permissions::from_mode(0o755))?;
    Ok(resolved_rel)
}

fn find_file_in_stage(stage_dir: &Path, rel_cmd: &Path) -> Option<PathBuf> {
    // Check one level of wrapper directory (e.g., `<pkg-dir>/<rel_cmd>`).
    if let Ok(entries) = fs::read_dir(stage_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                let candidate = p.join(rel_cmd);
                if candidate.is_file() {
                    return candidate.strip_prefix(stage_dir).ok().map(Path::to_path_buf);
                }
            }
        }
    }
    // Check matching filename anywhere within depth 3.
    let target_name = rel_cmd.file_name()?;
    let mut queue = vec![(stage_dir.to_path_buf(), 0usize)];
    while let Some((dir, depth)) = queue.pop() {
        if depth > 3 {
            continue;
        }
        if let Ok(entries) = fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_file() && p.file_name() == Some(target_name) {
                    return p.strip_prefix(stage_dir).ok().map(Path::to_path_buf);
                } else if p.is_dir() {
                    queue.push((p, depth + 1));
                }
            }
        }
    }
    None
}

fn validate_package_spec(spec: &str, kind: &str) -> Result<String> {
    let trimmed = spec.trim();
    ensure!(
        !trimmed.is_empty()
            && !trimmed.starts_with('-')
            && !trimmed.chars().any(|c| c.is_whitespace() || c == '\0'),
        "invalid {kind} package specifier '{spec}'"
    );
    Ok(trimmed.to_string())
}

fn find_tool_on_path(bin: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let p = dir.join(bin);
        if is_executable_file(&p) {
            return Some(p);
        }
    }
    None
}

async fn run_installer_cmd(mut cmd: Command, label: &str) -> Result<()> {
    let output = tokio::time::timeout(
        Duration::from_secs(180),
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| anyhow!("{label} timed out after 180s"))?
    .with_context(|| format!("failed to spawn {label}"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let detail = if !stderr.trim().is_empty() {
            stderr.trim()
        } else {
            stdout.trim()
        };
        let snippet: String = detail.chars().take(600).collect();
        bail!("{label} failed ({}): {snippet}", output.status);
    }
    Ok(())
}

async fn install_npx_into(
    agent_id: &str,
    target: &AcpPackageTarget,
    stage_dir: &Path,
    final_dir: &Path,
) -> Result<(String, Vec<String>, BTreeMap<String, String>)> {
    let npm = find_tool_on_path("npm").ok_or_else(|| {
        anyhow!(
            "npm was not found on PATH; install Node.js/npm to install npx ACP adapters (or choose a binary distribution if available)"
        )
    })?;
    let package = validate_package_spec(&target.package, "npx")?;

    let mut cmd = Command::new(npm);
    cmd.arg("install")
        .arg("--prefix")
        .arg(stage_dir)
        .args(["--no-audit", "--no-fund", "--loglevel=error", "--"])
        .arg(&package);
    run_installer_cmd(cmd, &format!("npm install {package}")).await?;

    let bin_dir = stage_dir.join("node_modules/.bin");
    ensure!(
        bin_dir.is_dir(),
        "npm install succeeded for '{package}' but produced no node_modules/.bin executables"
    );

    let bin_name = pick_npm_bin(&bin_dir, &package, agent_id)?;
    let final_cmd = final_dir.join("node_modules/.bin").join(bin_name);
    Ok((
        final_cmd.display().to_string(),
        target.args.clone(),
        target.env.clone(),
    ))
}

fn pick_npm_bin(bin_dir: &Path, package_spec: &str, agent_id: &str) -> Result<String> {
    let mut bins: Vec<String> = fs::read_dir(bin_dir)?
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let name = e.file_name().to_str()?.to_string();
            if name.starts_with('.') {
                None
            } else {
                Some(name)
            }
        })
        .collect();
    bins.sort();
    ensure!(!bins.is_empty(), "no executables found in {}", bin_dir.display());
    if bins.len() == 1 {
        return Ok(bins.remove(0));
    }
    // Strip version suffix (`@scope/pkg@1.2.3` -> `pkg`, `pkg@1.2.3` -> `pkg`).
    let pkg_tail = package_spec
        .rsplit('/')
        .next()
        .unwrap_or(package_spec)
        .split('@')
        .next()
        .unwrap_or(package_spec);
    for preferred in [agent_id, pkg_tail] {
        if let Some(found) = bins.iter().find(|b| b.as_str() == preferred) {
            return Ok(found.clone());
        }
    }
    Ok(bins.remove(0))
}

async fn install_uvx_into(
    agent_id: &str,
    target: &AcpPackageTarget,
    stage_dir: &Path,
    final_dir: &Path,
) -> Result<(String, Vec<String>, BTreeMap<String, String>)> {
    let uv = find_tool_on_path("uv").ok_or_else(|| {
        anyhow!(
            "uv was not found on PATH; install uv (https://docs.astral.sh/uv/) to install uvx ACP adapters"
        )
    })?;
    let package = validate_package_spec(&target.package, "uvx")?;
    let venv_dir = stage_dir.join(".venv");

    let mut venv_cmd = Command::new(&uv);
    venv_cmd.arg("venv").arg(&venv_dir);
    run_installer_cmd(venv_cmd, "uv venv").await?;

    let bin_dir = venv_dir.join("bin");
    let before: HashSet<String> = fs::read_dir(&bin_dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter_map(|e| e.file_name().to_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();

    let python = bin_dir.join("python");
    let mut pip_cmd = Command::new(&uv);
    pip_cmd
        .args(["pip", "install", "--python"])
        .arg(&python)
        .arg("--")
        .arg(&package);
    run_installer_cmd(pip_cmd, &format!("uv pip install {package}")).await?;

    let mut added: Vec<String> = fs::read_dir(&bin_dir)?
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let name = e.file_name().to_str()?.to_string();
            if !before.contains(&name) && is_executable_file(&e.path()) {
                Some(name)
            } else {
                None
            }
        })
        .collect();
    added.sort();
    ensure!(
        !added.is_empty(),
        "uv pip install succeeded for '{package}' but produced no new executables in .venv/bin"
    );

    let pkg_name = package
        .split(['=', '<', '>', '!', '[', '@'])
        .next()
        .unwrap_or(&package);
    let chosen = [agent_id, pkg_name]
        .into_iter()
        .find_map(|p| added.iter().find(|a| a.as_str() == p).cloned())
        .unwrap_or_else(|| added.remove(0));

    let final_cmd = final_dir.join(".venv/bin").join(chosen);
    Ok((
        final_cmd.display().to_string(),
        target.args.clone(),
        target.env.clone(),
    ))
}
