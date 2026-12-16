use super::{ApiError, ControlState};
use crate::{
    context::ZeroVectorContextEngine,
    croft::PodmanCroftManager,
    mcp_host::secrets as secret_file,
    orchestrator::load_system_instructions,
    policy::{HostAndCroftToolRouter, host_tool_specs},
    providers::{build_provider_registry_with_secrets, compute_static_prefix_sha},
    store::StateStore,
};
use anyhow::{Context, Result, anyhow, bail};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    routing::{get, post, put},
};
use feno_protocol::{
    AcpProviderConfig, AcpSandboxMode, AcpTransportKind, AgentConfig, CroftKind, DaemonConfig,
    FenoConfig, NetworkMode, ProviderProtocol, RunMode,
    ScmKind, expand_path, parse_duration_str,
    paths::PlatformPaths,
    ui_api::{
        AgentConfigDto, ChatSettingsDto, DaemonConfigResponse, DaemonSettingsDto,
        ListDiscoveredModelsResponse, ModelProfileDto, ProviderModelsDiscoveryDto,
        ProviderSummaryDto, RepoConfigDto, RestartDaemonResponse, TestProviderRequest,
        TestProviderResponse, UiSseEvent, UpdateDaemonSettingsRequest, UpsertAgentRequest,
        UpsertModelProfileRequest, UpsertProviderRequest,
    },
};
use serde::Deserialize;
use std::{
    fs,
    io::Write,
    net::SocketAddr,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path as FsPath, PathBuf},
    sync::{
        Arc, RwLock as StdRwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Mutex as TokioMutex;
use tokio_util::sync::CancellationToken;
use toml_edit::{Array, ArrayOfTables, DocumentMut, Item, Table, value};
use tracing::{info, warn};

pub struct RuntimeConfigManager {
    config_path: PathBuf,
    startup_daemon: DaemonConfig,
    current: StdRwLock<FenoConfig>,
    tcp_listening: AtomicBool,
    context_engine: Option<Arc<ZeroVectorContextEngine>>,
    croft_manager: Option<Arc<PodmanCroftManager>>,
    tool_router: Option<Arc<HostAndCroftToolRouter>>,
    shutdown: Option<CancellationToken>,
    mutation_lock: TokioMutex<()>,
}

impl RuntimeConfigManager {
    pub fn new(config_path: PathBuf, initial: FenoConfig) -> Self {
        let startup_daemon = initial.daemon.clone();
        Self {
            config_path,
            startup_daemon,
            current: StdRwLock::new(initial),
            tcp_listening: AtomicBool::new(false),
            context_engine: None,
            croft_manager: None,
            tool_router: None,
            shutdown: None,
            mutation_lock: TokioMutex::new(()),
        }
    }

    pub fn with_context_engine(mut self, engine: Arc<ZeroVectorContextEngine>) -> Self {
        self.context_engine = Some(engine);
        self
    }

    pub fn with_croft_manager(mut self, manager: Arc<PodmanCroftManager>) -> Self {
        self.croft_manager = Some(manager);
        self
    }

    pub fn with_tool_router(mut self, router: Arc<HostAndCroftToolRouter>) -> Self {
        self.tool_router = Some(router);
        self
    }

    pub fn with_shutdown_token(mut self, token: CancellationToken) -> Self {
        self.shutdown = Some(token);
        self
    }

    pub fn set_tcp_listening(&self, listening: bool) {
        self.tcp_listening.store(listening, Ordering::Relaxed);
    }

    pub fn tcp_listening(&self) -> bool {
        self.tcp_listening.load(Ordering::Relaxed)
    }

    pub fn config_path(&self) -> &FsPath {
        &self.config_path
    }

    pub fn current(&self) -> FenoConfig {
        self.current.read().unwrap().clone()
    }

    pub fn setup_needed(&self) -> bool {
        let cfg = self.current.read().unwrap();
        cfg.providers.is_empty() || cfg.models.is_empty() || cfg.agents.is_empty()
    }

    pub fn restart_required(&self) -> bool {
        let cur = &self.current.read().unwrap().daemon;
        let start = &self.startup_daemon;
        normalize_opt(cur.control_tcp_bind.as_deref())
            != normalize_opt(start.control_tcp_bind.as_deref())
            || cur.control_unix_socket.trim() != start.control_unix_socket.trim()
            || cur.state_db.trim() != start.state_db.trim()
            || cur.mirror_dir.trim() != start.mirror_dir.trim()
            || cur.worktree_dir.trim() != start.worktree_dir.trim()
            || cur.socket_dir.trim() != start.socket_dir.trim()
    }

    pub fn is_supervised(&self) -> bool {
        self.shutdown.is_some() && detect_supervised_runtime()
    }
}

pub(crate) fn detect_supervised_runtime() -> bool {
    #[cfg(target_os = "linux")]
    {
        std::env::var("INVOCATION_ID")
            .ok()
            .is_some_and(|v| !v.trim().is_empty())
            || std::env::var("NOTIFY_SOCKET")
                .ok()
                .is_some_and(|v| !v.trim().is_empty())
    }
    #[cfg(target_os = "macos")]
    {
        std::env::var("LAUNCH_JOB_LABEL")
            .ok()
            .is_some_and(|v| !v.trim().is_empty())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        false
    }
}

#[derive(Debug, Default, Deserialize)]
struct DiscoverModelsQuery {
    #[serde(default)]
    refresh: bool,
}

pub(super) fn routes() -> Router<Arc<ControlState>> {
    Router::new()
        .route("/v1/config", get(handle_get_config))
        .route("/v1/config/daemon", put(handle_update_daemon))
        .route(
            "/v1/config/providers/{id}",
            put(handle_upsert_provider).delete(handle_delete_provider),
        )
        .route(
            "/v1/config/providers/{id}/models",
            get(handle_discover_provider_models),
        )
        .route("/v1/config/providers/test", post(handle_test_provider))
        .route("/v1/models/discover", get(handle_discover_all_models))
        .route(
            "/v1/config/models/{id}",
            put(handle_upsert_model).delete(handle_delete_model),
        )
        .route(
            "/v1/config/agents/{id}",
            put(handle_upsert_agent).delete(handle_delete_agent),
        )
        .route("/v1/config/chat", put(handle_update_chat))
        .route("/v1/daemon/restart", post(handle_restart_daemon))
}

fn require_config_manager(state: &ControlState) -> Result<&Arc<RuntimeConfigManager>, ApiError> {
    state.config_manager.as_ref().ok_or_else(|| {
        ApiError::Unavailable("runtime configuration management is not enabled on this daemon".into())
    })
}

async fn handle_get_config(
    State(state): State<Arc<ControlState>>,
) -> Result<Json<DaemonConfigResponse>, ApiError> {
    let mgr = require_config_manager(&state)?;
    let cfg = mgr.current();
    let resp = build_config_response(&state, mgr, &cfg);
    Ok(Json(resp))
}

async fn handle_update_daemon(
    State(state): State<Arc<ControlState>>,
    Json(req): Json<UpdateDaemonSettingsRequest>,
) -> Result<Json<DaemonConfigResponse>, ApiError> {
    if let Some(bind) = normalize_opt(req.control_tcp_bind.as_deref()) {
        bind.parse::<SocketAddr>()
            .map_err(|_| ApiError::BadRequest(format!("invalid control_tcp_bind '{bind}'")))?;
    }
    if let Some(url) = normalize_opt(req.public_webhook_base_url.as_deref())
        && !url.starts_with("http://")
        && !url.starts_with("https://")
    {
        return Err(ApiError::BadRequest(
            "public_webhook_base_url must start with http:// or https://".into(),
        ));
    }
    if let Some(env_key) = normalize_opt(req.webhook_secret_env.as_deref())
        && !secret_file::valid_key(env_key)
    {
        return Err(ApiError::BadRequest(format!(
            "invalid webhook_secret_env key '{env_key}' (use UPPER_SNAKE_CASE, 3-64 chars)"
        )));
    }

    let mgr = require_config_manager(&state)?;
    let _guard = mgr.mutation_lock.lock().await;
    let config_path = mgr.config_path().to_path_buf();

    let new_cfg = tokio::task::spawn_blocking(move || {
        edit_toml_file(&config_path, |doc, _cur| {
            let daemon = ensure_table(doc.as_table_mut(), "daemon")?;
            set_optional_string(daemon, "control_tcp_bind", req.control_tcp_bind.as_deref());
            set_optional_string(
                daemon,
                "public_webhook_base_url",
                req.public_webhook_base_url.as_deref(),
            );
            set_optional_string(
                daemon,
                "webhook_secret_env",
                req.webhook_secret_env.as_deref(),
            );
            set_optional_string(daemon, "routines_dir", req.routines_dir.as_deref());
            Ok(())
        })
    })
    .await
    .map_err(|err| ApiError::Internal(format!("config edit task failed: {err}")))?
    .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;

    apply_reloaded_config(&state, mgr, new_cfg.clone()).await?;
    Ok(Json(build_config_response(&state, mgr, &new_cfg)))
}

async fn handle_upsert_provider(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    Json(req): Json<UpsertProviderRequest>,
) -> Result<Json<DaemonConfigResponse>, ApiError> {
    validate_identifier(&id, "provider")?;
    let protocol = parse_provider_protocol(&req.protocol)?;
    let base_url = req.base_url.trim().to_string();
    let acp_cfg = if protocol == ProviderProtocol::Acp {
        let dto = req.acp.clone().ok_or_else(|| {
            ApiError::BadRequest(
                "protocol = 'acp' requires an 'acp' configuration object".into(),
            )
        })?;
        let cfg = acp_dto_to_config(dto);
        feno_protocol::validate_acp_provider(
            &id,
            &base_url,
            &cfg,
            state.store.platform_paths(),
        )
        .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;
        Some(cfg)
    } else {
        if !base_url.starts_with("http://") && !base_url.starts_with("https://") {
            return Err(ApiError::BadRequest(
                "provider base_url must start with http:// or https://".into(),
            ));
        }
        None
    };
    let max_concurrency = req.max_concurrency.unwrap_or(2);
    if max_concurrency == 0 {
        return Err(ApiError::BadRequest(
            "max_concurrency must be at least 1".into(),
        ));
    }

    let provided_secret = req
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if let Some(ref secret_val) = provided_secret
        && !secret_file::valid_value(secret_val)
    {
        return Err(ApiError::BadRequest(
            "api_key must be a single line without NUL".into(),
        ));
    }

    let api_key_env = match normalize_opt(req.api_key_env.as_deref()) {
        Some(key) => {
            if !secret_file::valid_key(key) {
                return Err(ApiError::BadRequest(format!(
                    "invalid api_key_env '{key}' (use UPPER_SNAKE_CASE, 3-64 chars)"
                )));
            }
            key.to_string()
        }
        None if provided_secret.is_some() => default_provider_secret_key(&id),
        None => String::new(),
    };

    let mgr = require_config_manager(&state)?;
    let _guard = mgr.mutation_lock.lock().await;

    // Persist write-only API key into secrets.env before updating fenod.toml.
    if let Some(secret_val) = provided_secret {
        let secrets_path = state.store.platform_paths().config_dir.join("secrets.env");
        let secret_key = api_key_env.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let mut file = secret_file::read(&secrets_path)?;
            file.values.insert(secret_key, secret_val);
            secret_file::write(&secrets_path, &file.values)
        })
        .await
        .map_err(|err| ApiError::Internal(format!("secret write task failed: {err}")))?
        .map_err(|err| ApiError::Internal(format!("failed writing provider secret: {err:#}")))?;
    }

    let config_path = mgr.config_path().to_path_buf();
    let provider_id = id.clone();
    let enable_cache = req.enable_explicit_cache_breakpoints.unwrap_or(false);
    let extra_headers = req.extra_headers.unwrap_or_default();

    let new_cfg = tokio::task::spawn_blocking(move || {
        edit_toml_file(&config_path, |doc, _cur| {
            let providers = ensure_table(doc.as_table_mut(), "providers")?;
            let entry = ensure_table(providers, &provider_id)?;
            entry.insert("protocol", value(protocol_as_str(protocol)));
            entry.insert("base_url", value(base_url));
            entry.insert("api_key_env", value(api_key_env));
            entry.insert("max_concurrency", value(max_concurrency as i64));
            entry.insert("enable_explicit_cache_breakpoints", value(enable_cache));
            if extra_headers.is_empty() {
                entry.remove("extra_headers");
            } else {
                let mut hdrs = Table::new();
                for (k, v) in extra_headers {
                    hdrs.insert(&k, value(v));
                }
                entry.insert("extra_headers", Item::Table(hdrs));
            }
            if let Some(acp) = acp_cfg {
                write_acp_provider_table(entry, &acp);
            } else {
                entry.remove("acp");
            }
            Ok(())
        })
    })
    .await
    .map_err(|err| ApiError::Internal(format!("config edit task failed: {err}")))?
    .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;

    apply_reloaded_config(&state, mgr, new_cfg.clone()).await?;
    Ok(Json(build_config_response(&state, mgr, &new_cfg)))
}

async fn handle_delete_provider(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<DaemonConfigResponse>, ApiError> {
    validate_identifier(&id, "provider")?;
    let mgr = require_config_manager(&state)?;
    let _guard = mgr.mutation_lock.lock().await;

    let current = mgr.current();
    if !current.providers.contains_key(&id) {
        return Err(ApiError::NotFound(format!("provider '{id}' not found")));
    }
    let refs: Vec<String> = current
        .models
        .iter()
        .filter(|(_, m)| m.provider == id)
        .map(|(mid, _)| mid.clone())
        .collect();
    if !refs.is_empty() {
        return Err(ApiError::Conflict(format!(
            "provider '{id}' is still referenced by model profile(s): {}",
            refs.join(", ")
        )));
    }

    let config_path = mgr.config_path().to_path_buf();
    let provider_id = id.clone();
    let new_cfg = tokio::task::spawn_blocking(move || {
        edit_toml_file(&config_path, |doc, _cur| {
            if let Some(table) = doc.get_mut("providers").and_then(Item::as_table_mut) {
                table.remove(&provider_id);
            }
            Ok(())
        })
    })
    .await
    .map_err(|err| ApiError::Internal(format!("config edit task failed: {err}")))?
    .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;

    apply_reloaded_config(&state, mgr, new_cfg.clone()).await?;
    Ok(Json(build_config_response(&state, mgr, &new_cfg)))
}

async fn handle_discover_all_models(
    State(state): State<Arc<ControlState>>,
    Query(query): Query<DiscoverModelsQuery>,
) -> Result<Json<ListDiscoveredModelsResponse>, ApiError> {
    let cfg = state.current_config();
    let secrets_path = state.store.platform_paths().config_dir.join("secrets.env");
    let secrets = secret_file::read(&secrets_path)
        .map(|f| f.values)
        .unwrap_or_default();
    let resp = state
        .model_discovery
        .discover_all(&cfg, &secrets, state.store.platform_paths(), query.refresh)
        .await;
    Ok(Json(resp))
}

async fn handle_discover_provider_models(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    Query(query): Query<DiscoverModelsQuery>,
) -> Result<Json<ProviderModelsDiscoveryDto>, ApiError> {
    validate_identifier(&id, "provider")?;
    let cfg = state.current_config();
    let Some(prov) = cfg.providers.get(&id) else {
        return Err(ApiError::NotFound(format!("provider '{id}' not found")));
    };
    let secrets_path = state.store.platform_paths().config_dir.join("secrets.env");
    let secrets = secret_file::read(&secrets_path)
        .map(|f| f.values)
        .unwrap_or_default();
    let resp = state
        .model_discovery
        .discover_provider(
            &id,
            prov,
            &secrets,
            state.store.platform_paths(),
            query.refresh,
        )
        .await;
    Ok(Json(resp))
}

async fn handle_test_provider(
    State(state): State<Arc<ControlState>>,
    Json(req): Json<TestProviderRequest>,
) -> Result<Json<TestProviderResponse>, ApiError> {
    let protocol = parse_provider_protocol(&req.protocol)?;
    let base_url = req.base_url.trim().trim_end_matches('/').to_string();

    let secrets_path = state.store.platform_paths().config_dir.join("secrets.env");
    let secrets = secret_file::read(&secrets_path)
        .map(|f| f.values)
        .unwrap_or_default();

    let current_cfg = state.current_config();
    let saved_prov = req
        .provider_id
        .as_deref()
        .and_then(|pid| current_cfg.providers.get(pid));

    let resolved_key = req
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            req.api_key_env
                .as_deref()
                .and_then(|env_key| secret_file::resolve_value(&secrets, env_key))
        })
        .or_else(|| {
            saved_prov.and_then(|prov| secret_file::resolve_value(&secrets, &prov.api_key_env))
        });

    let extra_headers = req
        .extra_headers
        .clone()
        .or_else(|| saved_prov.map(|p| p.extra_headers.clone()))
        .unwrap_or_default();

    let acp_cfg = if protocol == ProviderProtocol::Acp {
        if let Some(dto) = req.acp.clone() {
            Some(acp_dto_to_config(dto))
        } else if let Some(acp) = saved_prov.and_then(|p| p.acp.clone()) {
            Some(acp)
        } else {
            return Err(ApiError::BadRequest(
                "protocol = 'acp' requires an 'acp' configuration object to test".into(),
            ));
        }
    } else {
        if !base_url.starts_with("http://") && !base_url.starts_with("https://") {
            return Err(ApiError::BadRequest(
                "provider base_url must start with http:// or https://".into(),
            ));
        }
        None
    };

    let probe = crate::providers::discovery::probe_provider_models(
        protocol,
        &base_url,
        resolved_key.as_deref(),
        &extra_headers,
        acp_cfg.as_ref(),
        &secrets,
        state.store.platform_paths(),
    )
    .await;
    Ok(Json(probe))
}

async fn handle_upsert_model(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    Json(req): Json<UpsertModelProfileRequest>,
) -> Result<Json<DaemonConfigResponse>, ApiError> {
    validate_identifier(&id, "model profile")?;
    let provider = req.provider.trim().to_string();
    let model = req.model.trim().to_string();
    if model.is_empty() {
        return Err(ApiError::BadRequest("model identifier cannot be empty".into()));
    }
    let max_context_tokens = req.max_context_tokens.unwrap_or(32_768);
    if max_context_tokens < 1024 {
        return Err(ApiError::BadRequest(
            "max_context_tokens must be at least 1024".into(),
        ));
    }
    let max_output_tokens = req.max_output_tokens.unwrap_or(4096);
    if max_output_tokens < 256 {
        return Err(ApiError::BadRequest(
            "max_output_tokens must be at least 256".into(),
        ));
    }

    let mgr = require_config_manager(&state)?;
    let _guard = mgr.mutation_lock.lock().await;
    if !mgr.current().providers.contains_key(&provider) {
        return Err(ApiError::BadRequest(format!(
            "unknown provider '{provider}'"
        )));
    }

    let config_path = mgr.config_path().to_path_buf();
    let model_id = id.clone();
    let temperature = req.temperature;
    let new_cfg = tokio::task::spawn_blocking(move || {
        edit_toml_file(&config_path, |doc, _cur| {
            let models = ensure_table(doc.as_table_mut(), "models")?;
            let entry = ensure_table(models, &model_id)?;
            entry.insert("provider", value(provider));
            entry.insert("model", value(model));
            entry.insert("max_context_tokens", value(max_context_tokens));
            entry.insert("max_output_tokens", value(i64::from(max_output_tokens)));
            if let Some(temp) = temperature {
                entry.insert("temperature", value(f64::from(temp)));
            } else {
                entry.remove("temperature");
            }
            Ok(())
        })
    })
    .await
    .map_err(|err| ApiError::Internal(format!("config edit task failed: {err}")))?
    .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;

    apply_reloaded_config(&state, mgr, new_cfg.clone()).await?;
    Ok(Json(build_config_response(&state, mgr, &new_cfg)))
}

async fn handle_delete_model(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<DaemonConfigResponse>, ApiError> {
    validate_identifier(&id, "model profile")?;
    let mgr = require_config_manager(&state)?;
    let _guard = mgr.mutation_lock.lock().await;

    let current = mgr.current();
    if !current.models.contains_key(&id) {
        return Err(ApiError::NotFound(format!("model profile '{id}' not found")));
    }
    let refs: Vec<String> = current
        .agents
        .iter()
        .filter(|a| {
            a.gate_model == id
                || a.worker_model == id
                || a.compactor_model.as_deref() == Some(id.as_str())
                || a.escalation_model.as_deref() == Some(id.as_str())
        })
        .map(|a| a.id.clone())
        .collect();
    if !refs.is_empty() {
        return Err(ApiError::Conflict(format!(
            "model profile '{id}' is still referenced by agent(s): {}",
            refs.join(", ")
        )));
    }

    let config_path = mgr.config_path().to_path_buf();
    let model_id = id.clone();
    let new_cfg = tokio::task::spawn_blocking(move || {
        edit_toml_file(&config_path, |doc, _cur| {
            if let Some(table) = doc.get_mut("models").and_then(Item::as_table_mut) {
                table.remove(&model_id);
            }
            Ok(())
        })
    })
    .await
    .map_err(|err| ApiError::Internal(format!("config edit task failed: {err}")))?
    .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;

    apply_reloaded_config(&state, mgr, new_cfg.clone()).await?;
    Ok(Json(build_config_response(&state, mgr, &new_cfg)))
}

async fn handle_upsert_agent(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    Json(req): Json<UpsertAgentRequest>,
) -> Result<Json<DaemonConfigResponse>, ApiError> {
    validate_identifier(&id, "agent")?;
    let croft_kind = parse_croft_kind(&req.croft_kind)?;
    let network_mode = parse_network_mode(&req.network_mode)?;
    let heartbeat = req
        .heartbeat_interval
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("30m")
        .to_string();
    parse_duration_str(&heartbeat)
        .map_err(|err| ApiError::BadRequest(format!("invalid heartbeat_interval: {err:#}")))?;

    for repo in &req.repos {
        validate_identifier(&repo.id, "repository")?;
        if repo.remote.trim().is_empty() {
            return Err(ApiError::BadRequest(format!(
                "repository '{}' remote cannot be empty",
                repo.id
            )));
        }
        if let Some(ref scm) = repo.scm_kind {
            parse_scm_kind(scm)?;
        }
        if let Some(env_key) = normalize_opt(repo.scm_token_env.as_deref())
            && !secret_file::valid_key(env_key)
        {
            return Err(ApiError::BadRequest(format!(
                "invalid scm_token_env '{env_key}' on repo '{}'",
                repo.id
            )));
        }
        if let Some(env_key) = normalize_opt(repo.webhook_secret_env.as_deref())
            && !secret_file::valid_key(env_key)
        {
            return Err(ApiError::BadRequest(format!(
                "invalid webhook_secret_env '{env_key}' on repo '{}'",
                repo.id
            )));
        }
    }

    let mgr = require_config_manager(&state)?;
    let _guard = mgr.mutation_lock.lock().await;
    let current = mgr.current();

    for (label, model_ref) in [
        ("gate_model", Some(req.gate_model.as_str())),
        ("worker_model", Some(req.worker_model.as_str())),
        (
            "compactor_model",
            normalize_opt(req.compactor_model.as_deref()),
        ),
        (
            "escalation_model",
            normalize_opt(req.escalation_model.as_deref()),
        ),
    ] {
        if let Some(m) = model_ref
            && !current.models.contains_key(m)
        {
            return Err(ApiError::BadRequest(format!(
                "{label} references unknown model profile '{m}'"
            )));
        }
    }

    let prompt_file_path = current
        .agents
        .iter()
        .find(|a| a.id == id)
        .map(|a| a.system_prompt_file.clone())
        .filter(|p| !p.trim().is_empty())
        .unwrap_or_else(|| {
            state
                .store
                .platform_paths()
                .config_dir
                .join("prompts")
                .join(format!("{id}.md"))
                .to_string_lossy()
                .into_owned()
        });

    if let Some(prompt_text) = req.system_prompt.clone() {
        let target_path = expand_path(&prompt_file_path);
        tokio::task::spawn_blocking(move || write_private_file(&target_path, &prompt_text))
            .await
            .map_err(|err| ApiError::Internal(format!("prompt write task failed: {err}")))?
            .map_err(|err| ApiError::Internal(format!("failed saving system prompt: {err:#}")))?;
    } else if !expand_path(&prompt_file_path).exists() {
        let target_path = expand_path(&prompt_file_path);
        let default_prompt = format!(
            "# {id}\n\nYou are {id}, a careful background software engineering agent running in fenod.\n\
             Verify assumptions with read/search tools, keep changes minimal and well-tested,\n\
             and respect all house-rule approval boundaries.\n"
        );
        tokio::task::spawn_blocking(move || write_private_file(&target_path, &default_prompt))
            .await
            .map_err(|err| ApiError::Internal(format!("prompt write task failed: {err}")))?
            .map_err(|err| ApiError::Internal(format!("failed saving starter prompt: {err:#}")))?;
    }

    let config_path = mgr.config_path().to_path_buf();
    let agent_id = id.clone();
    let new_cfg = tokio::task::spawn_blocking(move || {
        edit_toml_file(&config_path, |doc, _cur| {
            let agents_arr = match doc.get_mut("agents") {
                Some(Item::ArrayOfTables(arr)) => arr,
                Some(_) => bail!("agents must be an array of tables"),
                None => {
                    doc.insert("agents", Item::ArrayOfTables(ArrayOfTables::new()));
                    doc["agents"]
                        .as_array_of_tables_mut()
                        .ok_or_else(|| anyhow!("failed creating [[agents]] array"))?
                }
            };

            let existing_idx = agents_arr
                .iter()
                .position(|t| t.get("id").and_then(Item::as_str) == Some(agent_id.as_str()));
            let is_new = existing_idx.is_none();
            let table = match existing_idx {
                Some(idx) => agents_arr.get_mut(idx).expect("valid index"),
                None => {
                    let mut t = Table::new();
                    t.insert("id", value(agent_id.as_str()));
                    agents_arr.push(t);
                    agents_arr.iter_mut().last().expect("pushed agent table")
                }
            };

            table.insert("id", value(agent_id.as_str()));
            table.insert("gate_model", value(req.gate_model.trim()));
            table.insert("worker_model", value(req.worker_model.trim()));
            set_optional_string(table, "compactor_model", req.compactor_model.as_deref());
            set_optional_string(table, "escalation_model", req.escalation_model.as_deref());
            table.insert("system_prompt_file", value(prompt_file_path.as_str()));
            table.insert("heartbeat_interval", value(heartbeat.as_str()));
            if let Some(steps) = req.max_steps_per_wake {
                table.insert("max_steps_per_wake", value(steps.max(1) as i64));
            }
            if !req.skills.is_empty() || !is_new {
                let skills = if req.skills.is_empty() && is_new {
                    vec!["*".to_string()]
                } else {
                    req.skills.clone()
                };
                table.insert("skills", Item::Value(string_array(&skills).into()));
            } else {
                table.insert(
                    "skills",
                    Item::Value(string_array(&["*".to_string()]).into()),
                );
            }
            if let Some(allow_repo) = req.allow_repo_skills {
                table.insert("allow_repo_skills", value(allow_repo));
            }

            let croft = ensure_table(table, "croft")?;
            croft.insert("kind", value(croft_kind_as_str(croft_kind)));
            if let Some(img) = normalize_opt(req.croft_image.as_deref()) {
                croft.insert("image", value(img));
            } else if croft_kind != CroftKind::Native && !croft.contains_key("image") {
                croft.insert("image", value("ghcr.io/fenocroft/feno-croft:latest"));
            }
            croft.insert("network_mode", value(network_mode_as_str(network_mode)));
            croft.insert(
                "allowed_domains",
                Item::Value(string_array(&req.allow_domains).into()),
            );
            if let Some(workers) = req.max_ephemeral_workers {
                croft.insert("max_ephemeral_workers", value(workers.max(1) as i64));
            }

            let policy = ensure_table(table, "policy")?;
            let default_auto = vec![
                "fs.read_*".to_string(),
                "fs.list_*".to_string(),
                "search.*".to_string(),
                "git.status".to_string(),
                "git.diff".to_string(),
                "git.log".to_string(),
                "git.history".to_string(),
                "memory.search*".to_string(),
                "skills.list".to_string(),
                "skills.activate".to_string(),
                "skills.read_reference".to_string(),
            ];
            let default_approve = vec![
                "fs.apply_patch".to_string(),
                "fs.write_atomic".to_string(),
                "shell.exec".to_string(),
                "git.remote.push_branch".to_string(),
                "scm.open_pull_request".to_string(),
                "skills.propose".to_string(),
                "routines.propose".to_string(),
            ];
            let autonomous = if is_new
                && req.autonomous_tools.is_empty()
                && req.require_approval_tools.is_empty()
                && req.deny_tools.is_empty()
            {
                &default_auto
            } else {
                &req.autonomous_tools
            };
            let require_approval = if is_new
                && req.autonomous_tools.is_empty()
                && req.require_approval_tools.is_empty()
                && req.deny_tools.is_empty()
            {
                &default_approve
            } else {
                &req.require_approval_tools
            };
            policy.insert("autonomous", Item::Value(string_array(autonomous).into()));
            policy.insert(
                "require_approval",
                Item::Value(string_array(require_approval).into()),
            );
            policy.insert("deny", Item::Value(string_array(&req.deny_tools).into()));

            if req.announce_channels.is_some() || req.mention_approvers_on_gate.is_some() {
                let chat = ensure_table(table, "chat")?;
                if let Some(ref channels) = req.announce_channels {
                    chat.insert(
                        "announce_channels",
                        Item::Value(string_array(channels).into()),
                    );
                }
                if let Some(mention) = req.mention_approvers_on_gate {
                    chat.insert("mention_approvers_on_gate", value(mention));
                }
            }

            if req.repos.is_empty() {
                table.remove("repos");
            } else {
                let mut repos_arr = ArrayOfTables::new();
                for repo in &req.repos {
                    let mut r = Table::new();
                    r.insert("id", value(repo.id.trim()));
                    r.insert("remote", value(repo.remote.trim()));
                    let branches = if repo.watch_branches.is_empty() {
                        vec!["main".to_string()]
                    } else {
                        repo.watch_branches.clone()
                    };
                    r.insert("watch_branches", Item::Value(string_array(&branches).into()));
                    if !repo.docs_globs.is_empty() {
                        r.insert(
                            "docs_globs",
                            Item::Value(string_array(&repo.docs_globs).into()),
                        );
                    }
                    if let Some(ref scm) = repo.scm_kind {
                        let parsed = parse_scm_kind_anyhow(scm)?;
                        r.insert("scm_kind", value(scm_kind_as_str(parsed)));
                    }
                    set_optional_string(&mut r, "scm_api_base_url", repo.scm_api_base_url.as_deref());
                    set_optional_string(&mut r, "scm_token_env", repo.scm_token_env.as_deref());
                    set_optional_string(
                        &mut r,
                        "webhook_secret_env",
                        repo.webhook_secret_env.as_deref(),
                    );
                    repos_arr.push(r);
                }
                table.insert("repos", Item::ArrayOfTables(repos_arr));
            }
            Ok(())
        })
    })
    .await
    .map_err(|err| ApiError::Internal(format!("config edit task failed: {err}")))?
    .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;

    apply_reloaded_config(&state, mgr, new_cfg.clone()).await?;
    Ok(Json(build_config_response(&state, mgr, &new_cfg)))
}

async fn handle_delete_agent(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<DaemonConfigResponse>, ApiError> {
    validate_identifier(&id, "agent")?;
    let mgr = require_config_manager(&state)?;
    let _guard = mgr.mutation_lock.lock().await;

    if !mgr.current().agents.iter().any(|a| a.id == id) {
        return Err(ApiError::NotFound(format!("agent '{id}' not found")));
    }

    let config_path = mgr.config_path().to_path_buf();
    let agent_id = id.clone();
    let new_cfg = tokio::task::spawn_blocking(move || {
        edit_toml_file(&config_path, |doc, _cur| {
            if let Some(arr) = doc.get_mut("agents").and_then(Item::as_array_of_tables_mut) {
                arr.retain(|t| t.get("id").and_then(Item::as_str) != Some(agent_id.as_str()));
            }
            Ok(())
        })
    })
    .await
    .map_err(|err| ApiError::Internal(format!("config edit task failed: {err}")))?
    .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;

    apply_reloaded_config(&state, mgr, new_cfg.clone()).await?;
    Ok(Json(build_config_response(&state, mgr, &new_cfg)))
}

async fn handle_update_chat(
    State(state): State<Arc<ControlState>>,
    Json(req): Json<ChatSettingsDto>,
) -> Result<Json<DaemonConfigResponse>, ApiError> {
    let mgr = require_config_manager(&state)?;
    let _guard = mgr.mutation_lock.lock().await;
    let config_path = mgr.config_path().to_path_buf();

    let new_cfg = tokio::task::spawn_blocking(move || {
        edit_toml_file(&config_path, |doc, _cur| {
            let chat = ensure_table(doc.as_table_mut(), "chat")?;
            chat.insert(
                "status_edit_interval_ms",
                value(req.status_edit_interval_ms.max(250) as i64),
            );
            chat.insert(
                "diff_preview_max_chars",
                value(req.diff_preview_max_chars.max(200) as i64),
            );
            let rbac = ensure_table(chat, "rbac")?;
            rbac.insert("approvers", Item::Value(string_array(&req.approvers).into()));
            rbac.insert("steerers", Item::Value(string_array(&req.steerers).into()));
            rbac.insert("viewers", Item::Value(string_array(&req.viewers).into()));
            Ok(())
        })
    })
    .await
    .map_err(|err| ApiError::Internal(format!("config edit task failed: {err}")))?
    .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;

    apply_reloaded_config(&state, mgr, new_cfg.clone()).await?;
    Ok(Json(build_config_response(&state, mgr, &new_cfg)))
}

async fn handle_restart_daemon(
    State(state): State<Arc<ControlState>>,
) -> Result<Json<RestartDaemonResponse>, ApiError> {
    let mgr = require_config_manager(&state)?;
    if mgr.is_supervised()
        && let Some(shutdown) = mgr.shutdown.clone()
    {
        info!("Supervised daemon restart requested via control API");
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            shutdown.cancel();
        });
        return Ok(Json(RestartDaemonResponse {
            restarting: true,
            supervised: true,
            message: "Daemon is restarting under its service manager; clients will reconnect automatically.".into(),
        }));
    }
    Ok(Json(RestartDaemonResponse {
        restarting: false,
        supervised: false,
        message: "fenod is not running under a supervised service manager. Restart it manually (e.g. `systemctl --user restart fenod`).".into(),
    }))
}

pub(super) async fn apply_reloaded_config(
    state: &ControlState,
    mgr: &RuntimeConfigManager,
    new_cfg: FenoConfig,
) -> Result<(), ApiError> {
    let secrets_path = state.store.platform_paths().config_dir.join("secrets.env");
    let secrets = secret_file::read(&secrets_path)
        .map(|f| f.values)
        .unwrap_or_default();

    let providers = build_provider_registry_with_secrets(
        &new_cfg,
        state.orchestrator.http_client().clone(),
        &secrets,
    )
    .map_err(|err| ApiError::Internal(format!("failed rebuilding provider registry: {err:#}")))?;

    if let Some(ref ctx) = mgr.context_engine {
        ctx.reload_config(&new_cfg.agents);
    }
    if let Some(ref croft) = mgr.croft_manager {
        croft
            .reload_config(&new_cfg)
            .map_err(|err| ApiError::Internal(format!("failed reloading croft manager: {err:#}")))?;
    }
    if let Some(ref router) = mgr.tool_router {
        router.reload_config(&new_cfg.agents);
    }
    state
        .ingress
        .reload_config(&new_cfg, &providers)
        .map_err(|err| ApiError::Internal(format!("failed reloading ingress engine: {err:#}")))?;
    if let Some(ref re) = state.routines {
        re.reload_config(&new_cfg, &providers)
            .map_err(|err| ApiError::Internal(format!("failed reloading routine engine: {err:#}")))?;
    }
    state
        .orchestrator
        .reload_config(&new_cfg, &providers)
        .map_err(|err| ApiError::Internal(format!("failed reloading orchestrator: {err:#}")))?;
    if let Some(ref chat) = state.chat {
        chat.reload_config(&new_cfg);
    }

    // Ensure SQLite `agents` table contains all configured agents.
    let now_ms = StateStore::now_ms();
    let init_tools = host_tool_specs(RunMode::Mutating);
    for agent in &new_cfg.agents {
        let sys_instructions = load_system_instructions(agent);
        let init_prefix_sha = compute_static_prefix_sha(&sys_instructions, "", &init_tools);
        let hb_dur = parse_duration_str(&agent.heartbeat_interval).unwrap_or(Duration::from_secs(1800));
        let next_hb = now_ms + hb_dur.as_millis() as i64;
        if let Err(err) = state
            .store
            .upsert_agent(
                &agent.id,
                &agent.id,
                agent.croft.kind,
                Some(&init_prefix_sha),
                Some(next_hb),
            )
            .await
        {
            warn!(agent_id = %agent.id, error = ?err, "Failed upserting agent in SQLite during live reload");
        }
    }

    *mgr.current.write().unwrap() = new_cfg.clone();
    state.model_discovery.invalidate_all();
    state.refresh_token_budgets(&new_cfg);

    let restart_required = mgr.restart_required();
    let _ = state
        .store
        .append_ui_event(None, None, UiSseEvent::ConfigUpdated { restart_required })
        .await;

    info!(
        providers = new_cfg.providers.len(),
        models = new_cfg.models.len(),
        agents = new_cfg.agents.len(),
        restart_required,
        "Live-reloaded fenod configuration"
    );
    Ok(())
}

pub(crate) async fn reload_after_secret_change(state: &ControlState) {
    state.model_discovery.invalidate_all();
    let Some(mgr) = state.config_manager.as_ref() else {
        return;
    };
    let _guard = mgr.mutation_lock.lock().await;
    let cfg = mgr.current();
    if let Err(err) = apply_reloaded_config(state, mgr, cfg).await {
        warn!(error = ?err, "Failed reloading provider registry after secret change");
    }
}

fn build_config_response(
    state: &ControlState,
    mgr: &RuntimeConfigManager,
    cfg: &FenoConfig,
) -> DaemonConfigResponse {
    let secrets_path = state.store.platform_paths().config_dir.join("secrets.env");
    let secrets = secret_file::read(&secrets_path)
        .map(|f| f.values)
        .unwrap_or_default();

    let daemon = DaemonSettingsDto {
        config_path: mgr.config_path().display().to_string(),
        control_unix_socket: cfg.daemon.control_socket_path().display().to_string(),
        control_tcp_bind: cfg.daemon.control_tcp_bind.clone(),
        control_bearer_token_env: cfg.daemon.control_bearer_token_env.clone(),
        webhook_secret_env: cfg.daemon.webhook_secret_env.clone(),
        public_webhook_base_url: cfg.daemon.public_webhook_base_url.clone(),
        routines_dir: cfg.daemon.routines_dir.clone(),
        state_db: cfg.daemon.state_db.clone(),
        mirror_dir: cfg.daemon.mirror_dir.clone(),
        worktree_dir: cfg.daemon.worktree_dir.clone(),
        socket_dir: cfg.daemon.socket_dir.clone(),
    };

    let providers = cfg
        .providers
        .iter()
        .map(|(id, p)| ProviderSummaryDto {
            id: id.clone(),
            protocol: protocol_as_str(p.protocol).to_string(),
            base_url: p.base_url.clone(),
            api_key_env: p.api_key_env.clone(),
            api_key_configured: if p.api_key_env.trim().is_empty() {
                false
            } else {
                secret_file::resolve_value(&secrets, &p.api_key_env).is_some()
            },
            max_concurrency: p.max_concurrency,
            enable_explicit_cache_breakpoints: p.enable_explicit_cache_breakpoints,
            extra_headers: p.extra_headers.clone(),
            acp: p.acp.as_ref().map(acp_config_to_dto),
        })
        .collect();

    let models = cfg
        .models
        .iter()
        .map(|(id, m)| ModelProfileDto {
            id: id.clone(),
            provider: m.provider.clone(),
            model: m.model.clone(),
            max_context_tokens: m.max_context_tokens,
            max_output_tokens: m.max_output_tokens,
            temperature: Some(m.temperature),
        })
        .collect();

    let agents = cfg.agents.iter().map(agent_to_dto).collect();

    let chat = ChatSettingsDto {
        status_edit_interval_ms: cfg.chat.status_edit_interval_ms,
        diff_preview_max_chars: cfg.chat.diff_preview_max_chars,
        approvers: cfg.chat.rbac.approvers.clone(),
        steerers: cfg.chat.rbac.steerers.clone(),
        viewers: cfg.chat.rbac.viewers.clone(),
    };

    DaemonConfigResponse {
        daemon,
        providers,
        models,
        agents,
        chat,
        setup_needed: mgr.setup_needed(),
        restart_required: mgr.restart_required(),
        supervised: mgr.is_supervised(),
    }
}

fn agent_to_dto(a: &AgentConfig) -> AgentConfigDto {
    let prompt_path = expand_path(&a.system_prompt_file);
    let system_prompt = fs::read_to_string(&prompt_path).unwrap_or_default();
    AgentConfigDto {
        id: a.id.clone(),
        gate_model: a.gate_model.clone(),
        worker_model: a.worker_model.clone(),
        compactor_model: a.compactor_model.clone(),
        escalation_model: a.escalation_model.clone(),
        system_prompt_file: a.system_prompt_file.clone(),
        system_prompt,
        croft_kind: croft_kind_as_str(a.croft.kind).to_string(),
        croft_image: a.croft.image.clone(),
        network_mode: network_mode_as_str(a.croft.network_mode).to_string(),
        allow_domains: a.croft.allowed_domains.clone(),
        max_ephemeral_workers: a.croft.max_ephemeral_workers,
        heartbeat_interval: a.heartbeat_interval.clone(),
        max_steps_per_wake: a.max_steps_per_wake,
        skills: a.skills.clone(),
        allow_repo_skills: a.allow_repo_skills,
        autonomous_tools: a.policy.autonomous.clone(),
        require_approval_tools: a.policy.require_approval.clone(),
        deny_tools: a.policy.deny.clone(),
        repos: a
            .repos
            .iter()
            .map(|r| RepoConfigDto {
                id: r.id.clone(),
                remote: r.remote.clone(),
                watch_branches: r.watch_branches.clone(),
                docs_globs: r.docs_globs.clone(),
                scm_kind: r.scm_kind.map(|k| scm_kind_as_str(k).to_string()),
                scm_api_base_url: r.scm_api_base_url.clone(),
                scm_token_env: r.scm_token_env.clone(),
                webhook_secret_env: r.webhook_secret_env.clone(),
            })
            .collect(),
        mcp_plugins: a.mcp.iter().map(|m| m.plugin.clone()).collect(),
        announce_channels: a.chat.announce_channels.clone(),
        mention_approvers_on_gate: a.chat.mention_approvers_on_gate,
    }
}

pub(crate) fn edit_toml_file(
    path: &FsPath,
    f: impl FnOnce(&mut DocumentMut, &FenoConfig) -> Result<()>,
) -> Result<FenoConfig> {
    let canonical = path
        .canonicalize()
        .with_context(|| format!("could not locate {}", path.display()))?;
    let lock = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(canonical.with_extension("toml.lock"))?;
    lock.lock()?;
    let raw = fs::read_to_string(&canonical)?;
    let current = FenoConfig::from_toml_str(&raw)?;
    let mut doc = raw.parse::<DocumentMut>()?;
    f(&mut doc, &current)?;
    let edited = doc.to_string();
    let config =
        FenoConfig::from_toml_str(&edited).context("edited daemon configuration is invalid")?;
    if edited != raw {
        let dir = canonical
            .parent()
            .context("config has no parent directory")?;
        let mut temp = tempfile::NamedTempFile::new_in(dir)?;
        temp.as_file()
            .set_permissions(fs::metadata(&canonical)?.permissions())?;
        temp.write_all(edited.as_bytes())?;
        temp.as_file().sync_all()?;
        temp.persist(&canonical)?;
    }
    Ok(config)
}

fn write_private_file(path: &FsPath, content: &str) -> Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| anyhow!("file has no parent directory"))?;
    PlatformPaths::ensure_private_dir(dir)?;
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    temp.as_file()
        .set_permissions(fs::Permissions::from_mode(0o600))?;
    temp.write_all(content.as_bytes())?;
    temp.as_file().sync_all()?;
    temp.persist(path).map_err(|err| err.error)?;
    Ok(())
}

fn ensure_table<'a>(parent: &'a mut Table, key: &str) -> Result<&'a mut Table> {
    if !parent.contains_key(key) {
        parent.insert(key, Item::Table(Table::new()));
    }
    parent
        .get_mut(key)
        .and_then(Item::as_table_mut)
        .ok_or_else(|| anyhow!("'{key}' must be a TOML table"))
}

fn set_optional_string(table: &mut Table, key: &str, raw: Option<&str>) {
    match normalize_opt(raw) {
        Some(v) => {
            table.insert(key, value(v));
        }
        None => {
            table.remove(key);
        }
    }
}

fn string_array(items: &[String]) -> Array {
    let mut arr = Array::new();
    for item in items {
        let trimmed = item.trim();
        if !trimmed.is_empty() {
            arr.push(trimmed);
        }
    }
    arr
}

fn normalize_opt(raw: Option<&str>) -> Option<&str> {
    raw.map(str::trim).filter(|s| !s.is_empty())
}

fn validate_identifier(id: &str, kind: &str) -> Result<(), ApiError> {
    let valid = !id.is_empty()
        && id.len() <= 64
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && !id.contains("..");
    if !valid {
        return Err(ApiError::BadRequest(format!(
            "invalid {kind} identifier '{id}' (use 1-64 letters, digits, '.', '-', '_')"
        )));
    }
    Ok(())
}

fn default_provider_secret_key(provider_id: &str) -> String {
    let mut out = String::from("FENO_PROVIDER_");
    for ch in provider_id.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_uppercase());
        } else {
            out.push('_');
        }
    }
    out.push_str("_API_KEY");
    out.truncate(64);
    out
}

fn parse_provider_protocol(raw: &str) -> Result<ProviderProtocol, ApiError> {
    match raw.trim() {
        "openai_chat" => Ok(ProviderProtocol::OpenaiChat),
        "openai_responses" => Ok(ProviderProtocol::OpenaiResponses),
        "anthropic_messages" => Ok(ProviderProtocol::AnthropicMessages),
        "acp" => Ok(ProviderProtocol::Acp),
        other => Err(ApiError::BadRequest(format!(
            "unknown provider protocol '{other}' (expected openai_chat, openai_responses, anthropic_messages, or acp)"
        ))),
    }
}

fn protocol_as_str(protocol: ProviderProtocol) -> &'static str {
    match protocol {
        ProviderProtocol::OpenaiChat => "openai_chat",
        ProviderProtocol::OpenaiResponses => "openai_responses",
        ProviderProtocol::AnthropicMessages => "anthropic_messages",
        ProviderProtocol::Acp => "acp",
    }
}

fn acp_config_to_dto(acp: &AcpProviderConfig) -> feno_protocol::ui_api::AcpProviderDto {
    feno_protocol::ui_api::AcpProviderDto {
        transport: acp.transport,
        sandbox: acp.effective_sandbox(),
        command: acp.command.clone(),
        args: acp.args.clone(),
        env_passthrough: acp.env_passthrough.clone(),
        env_from_host: acp.env_from_host.clone(),
        allow_credentials_in_croft: acp.allow_credentials_in_croft,
        config_mounts: acp.config_mounts.clone(),
        ro_mounts: acp.ro_mounts.clone(),
        upstream_url: acp.upstream_url.clone(),
        upstream_auth_header: acp.upstream_auth_header.clone(),
        upstream_auth_prefix: acp.upstream_auth_prefix.clone(),
        upstream_env_url_var: acp.upstream_env_url_var.clone(),
        upstream_env_key_var: acp.upstream_env_key_var.clone(),
        auth_method_id: acp.auth_method_id.clone(),
        expose_mcp_bridge: acp.expose_mcp_bridge,
        config_options: acp.config_options.clone(),
        security_posture: Some(acp.security_posture().to_string()),
    }
}

fn acp_dto_to_config(dto: feno_protocol::ui_api::AcpProviderDto) -> AcpProviderConfig {
    let sandbox = match dto.transport {
        AcpTransportKind::Stdio => Some(dto.sandbox),
        AcpTransportKind::Http | AcpTransportKind::Websocket => Some(AcpSandboxMode::Host),
    };
    AcpProviderConfig {
        transport: dto.transport,
        sandbox,
        command: dto
            .command
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
        args: dto
            .args
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        env_passthrough: dto
            .env_passthrough
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        env_from_host: dto.env_from_host,
        allow_credentials_in_croft: dto.allow_credentials_in_croft,
        config_mounts: dto.config_mounts,
        ro_mounts: dto
            .ro_mounts
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        upstream_url: dto
            .upstream_url
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
        upstream_auth_header: dto
            .upstream_auth_header
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
        upstream_auth_prefix: dto.upstream_auth_prefix,
        upstream_env_url_var: dto
            .upstream_env_url_var
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
        upstream_env_key_var: dto
            .upstream_env_key_var
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
        auth_method_id: dto
            .auth_method_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
        expose_mcp_bridge: dto.expose_mcp_bridge,
        config_options: dto.config_options,
        ..Default::default()
    }
}

fn write_acp_provider_table(entry: &mut Table, acp: &AcpProviderConfig) {
    let mut t = Table::new();
    t.insert("transport", value(acp.transport.as_str()));
    t.insert("sandbox", value(acp.effective_sandbox().as_str()));
    set_optional_string(&mut t, "command", acp.command.as_deref());
    if !acp.args.is_empty() {
        t.insert("args", value(string_array(&acp.args)));
    }
    if !acp.env_passthrough.is_empty() {
        t.insert("env_passthrough", value(string_array(&acp.env_passthrough)));
    }
    if !acp.env_from_host.is_empty() {
        let mut env_tbl = Table::new();
        for (k, v) in &acp.env_from_host {
            env_tbl.insert(k, value(v.as_str()));
        }
        t.insert("env_from_host", Item::Table(env_tbl));
    }
    if acp.allow_credentials_in_croft {
        t.insert("allow_credentials_in_croft", value(true));
    }
    if !acp.config_mounts.is_empty() {
        let mut mounts = toml_edit::ArrayOfTables::new();
        for m in &acp.config_mounts {
            let mut mt = Table::new();
            mt.insert("host_path", value(m.host_path.as_str()));
            if !m.guest_path.trim().is_empty() {
                mt.insert("guest_path", value(m.guest_path.trim()));
            }
            mt.insert("readonly", value(m.readonly));
            mounts.push(mt);
        }
        t.insert("config_mounts", Item::ArrayOfTables(mounts));
    }
    if !acp.ro_mounts.is_empty() {
        t.insert("ro_mounts", value(string_array(&acp.ro_mounts)));
    }
    set_optional_string(&mut t, "upstream_url", acp.upstream_url.as_deref());
    set_optional_string(
        &mut t,
        "upstream_auth_header",
        acp.upstream_auth_header.as_deref(),
    );
    if let Some(ref prefix) = acp.upstream_auth_prefix {
        t.insert("upstream_auth_prefix", value(prefix.as_str()));
    }
    set_optional_string(
        &mut t,
        "upstream_env_url_var",
        acp.upstream_env_url_var.as_deref(),
    );
    set_optional_string(
        &mut t,
        "upstream_env_key_var",
        acp.upstream_env_key_var.as_deref(),
    );
    set_optional_string(&mut t, "auth_method_id", acp.auth_method_id.as_deref());
    if let Some(expose) = acp.expose_mcp_bridge {
        t.insert("expose_mcp_bridge", value(expose));
    }
    if !acp.config_options.is_empty() {
        let mut opts = Table::new();
        for (k, v) in &acp.config_options {
            opts.insert(k, value(v.as_str()));
        }
        t.insert("config_options", Item::Table(opts));
    }
    entry.insert("acp", Item::Table(t));
}

fn parse_croft_kind(raw: &str) -> Result<CroftKind, ApiError> {
    match raw.trim() {
        "native" => Ok(CroftKind::Native),
        "podman" => Ok(CroftKind::Podman),
        "microvm" => Ok(CroftKind::Microvm),
        other => Err(ApiError::BadRequest(format!(
            "unsupported croft kind '{other}' (expected native, podman, or microvm)"
        ))),
    }
}

fn croft_kind_as_str(kind: CroftKind) -> &'static str {
    match kind {
        CroftKind::Native => "native",
        CroftKind::Podman => "podman",
        CroftKind::Microvm => "microvm",
        CroftKind::Kvm => "kvm",
    }
}

fn parse_network_mode(raw: &str) -> Result<NetworkMode, ApiError> {
    match raw.trim() {
        "none" => Ok(NetworkMode::None),
        "allowlist" => Ok(NetworkMode::Allowlist),
        "public_only" => Ok(NetworkMode::PublicOnly),
        "unrestricted" => Ok(NetworkMode::Unrestricted),
        other => Err(ApiError::BadRequest(format!(
            "unsupported network_mode '{other}' (expected none, allowlist, public_only, or unrestricted)"
        ))),
    }
}

fn network_mode_as_str(mode: NetworkMode) -> &'static str {
    match mode {
        NetworkMode::None => "none",
        NetworkMode::Allowlist => "allowlist",
        NetworkMode::PublicOnly => "public_only",
        NetworkMode::Unrestricted => "unrestricted",
    }
}

fn parse_scm_kind(raw: &str) -> Result<ScmKind, ApiError> {
    parse_scm_kind_anyhow(raw).map_err(|err| ApiError::BadRequest(format!("{err:#}")))
}

fn parse_scm_kind_anyhow(raw: &str) -> Result<ScmKind> {
    match raw.trim() {
        "github" => Ok(ScmKind::Github),
        "forgejo" => Ok(ScmKind::Forgejo),
        "gitlab" => Ok(ScmKind::Gitlab),
        other => bail!("unsupported scm_kind '{other}' (expected github, forgejo, or gitlab)"),
    }
}

fn scm_kind_as_str(kind: ScmKind) -> &'static str {
    match kind {
        ScmKind::Github => "github",
        ScmKind::Forgejo => "forgejo",
        ScmKind::Gitlab => "gitlab",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use crate::{
        control::{ControlState, build_transport_router, auth::Transport},
        ingress::IngressEngine,
        orchestrator::Orchestrator,
        policy::MultiForgeScmProvider,
    };
    use axum::body::Body;
    use http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use serde_json::json;
    use std::collections::HashMap;
    use tokio::sync::Notify;
    use tower::ServiceExt;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, method, path},
    };

    async fn make_bootstrapped_router(tmp: &FsPath) -> (Router, PathBuf, PathBuf) {
        let paths = PlatformPaths {
            config_dir: tmp.join("config"),
            data_dir: tmp.join("data"),
            socket_dir: tmp.join("run"),
            share_dir: tmp.join("share"),
        };
        fs::create_dir_all(&paths.data_dir).unwrap();
        let config_path = paths.config_file();
        let (cfg, bootstrapped) = FenoConfig::load_or_bootstrap(&config_path, &paths).unwrap();
        assert!(bootstrapped);
        assert!(cfg.providers.is_empty());
        assert!(cfg.agents.is_empty());

        let store = StateStore::open(&paths.data_dir.join("state.db"))
            .await
            .unwrap()
            .with_platform_paths(paths.clone());
        let client = reqwest::Client::new();
        let providers = HashMap::new();
        let wake = Arc::new(Notify::new());
        let ctx_engine = Arc::new(ZeroVectorContextEngine::from_config(store.clone(), &cfg));
        let croft_mgr = Arc::new(PodmanCroftManager::from_config(&cfg).unwrap());
        let scm: Arc<dyn crate::ScmProvider> = Arc::new(MultiForgeScmProvider::new(client.clone()));
        let router_impl = Arc::new(HostAndCroftToolRouter::from_config(
            store.clone(),
            ctx_engine.clone(),
            croft_mgr.clone(),
            scm,
            &cfg,
        ));
        let ingress = Arc::new(
            IngressEngine::from_config(store.clone(), &cfg, &providers, Arc::clone(&wake)).unwrap(),
        );
        let orch = Arc::new(
            Orchestrator::from_config(
                store.clone(),
                &cfg,
                &providers,
                ctx_engine.clone(),
                croft_mgr.clone(),
                router_impl.clone(),
                client,
                wake,
            )
            .unwrap(),
        );
        let mgr = Arc::new(
            RuntimeConfigManager::new(config_path.clone(), cfg.clone())
                .with_context_engine(ctx_engine)
                .with_croft_manager(croft_mgr.clone())
                .with_tool_router(router_impl),
        );
        let state = Arc::new(
            ControlState::new(store, ingress, orch, croft_mgr)
                .with_config_manager(mgr)
                .with_token_budgets(&cfg),
        );
        let app = build_transport_router(state, Transport::Local, None);
        let secrets_path = paths.config_dir.join("secrets.env");
        (app, config_path, secrets_path)
    }

    async fn send_json(app: &Router, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
        let mut builder = Request::builder().method(method).uri(uri);
        let req = if let Some(b) = body {
            builder = builder.header("content-type", "application/json");
            builder.body(Body::from(b.to_string())).unwrap()
        } else {
            builder.body(Body::empty()).unwrap()
        };
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let val = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
        (status, val)
    }

    #[tokio::test]
    async fn live_config_crud_and_hot_reload_from_empty_bootstrap() {
        let tmp = tempfile::tempdir().unwrap();
        let (app, config_path, secrets_path) = make_bootstrapped_router(tmp.path()).await;

        let (st, info) = send_json(&app, "GET", "/v1/daemon/info", None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(info["setup_needed"], true);
        assert_eq!(info["restart_required"], false);

        // 1. Add provider with write-only api_key
        let (st, cfg) = send_json(
            &app,
            "PUT",
            "/v1/config/providers/openai",
            Some(json!({
                "protocol": "openai_chat",
                "base_url": "https://api.openai.com/v1",
                "api_key_env": "OPENAI_API_KEY",
                "api_key": "sk-test-secret-value-1234",
                "max_concurrency": 3
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "provider upsert failed: {cfg}");
        assert_eq!(cfg["providers"][0]["api_key_configured"], true);
        // Secret must NEVER be persisted in fenod.toml!
        let toml_raw = fs::read_to_string(&config_path).unwrap();
        assert!(!toml_raw.contains("sk-test-secret-value-1234"));
        let secrets_raw = fs::read_to_string(&secrets_path).unwrap();
        assert!(secrets_raw.contains("OPENAI_API_KEY=sk-test-secret-value-1234"));

        // 2. Add model profile
        let (st, cfg) = send_json(
            &app,
            "PUT",
            "/v1/config/models/default",
            Some(json!({
                "provider": "openai",
                "model": "gpt-4.1-mini",
                "max_context_tokens": 65536
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "model upsert failed: {cfg}");
        assert_eq!(cfg["models"][0]["id"], "default");

        // Deleting referenced provider must fail with 409 Conflict
        let (st, _) = send_json(&app, "DELETE", "/v1/config/providers/openai", None).await;
        assert_eq!(st, StatusCode::CONFLICT);

        // 3. Add agent with repo and custom system prompt
        let (st, cfg) = send_json(
            &app,
            "PUT",
            "/v1/config/agents/workstation",
            Some(json!({
                "gate_model": "default",
                "worker_model": "default",
                "system_prompt": "# Workstation\nBe concise.\n",
                "croft_kind": "native",
                "network_mode": "allowlist",
                "allow_domains": ["crates.io"],
                "skills": ["*"],
                "autonomous_tools": ["fs.read_*"],
                "require_approval_tools": ["shell.exec"],
                "deny_tools": [],
                "repos": [{
                    "id": "demo",
                    "remote": "https://github.com/fenocroft/feno-agent.git",
                    "watch_branches": ["main"]
                }]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "agent upsert failed: {cfg}");
        assert_eq!(cfg["setup_needed"], false);
        assert_eq!(cfg["restart_required"], false);

        // Live-reloaded agent is immediately visible via /v1/agents & /v1/daemon/info!
        let (st, agents) = send_json(&app, "GET", "/v1/agents", None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(agents["agents"][0]["id"], "workstation");
        assert_eq!(agents["agents"][0]["repos"][0]["id"], "demo");

        // Deleting referenced model must fail with 409 Conflict
        let (st, _) = send_json(&app, "DELETE", "/v1/config/models/default", None).await;
        assert_eq!(st, StatusCode::CONFLICT);

        // 4. Updating control_tcp_bind marks restart_required = true
        let (st, cfg) = send_json(
            &app,
            "PUT",
            "/v1/config/daemon",
            Some(json!({
                "control_tcp_bind": "127.0.0.1:9470"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(cfg["restart_required"], true);

        // 5. Doctor endpoint works
        let (st, doc) = send_json(&app, "GET", "/v1/doctor", None).await;
        assert_eq!(st, StatusCode::OK);
        assert!(doc["checks"].as_array().is_some_and(|c| !c.is_empty()));
        assert!(doc["recommended_croft_kind"].as_str().is_some());
    }

    #[tokio::test]
    async fn test_provider_endpoint_discovers_models_and_handles_auth_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let (app, _, _) = make_bootstrapped_router(tmp.path()).await;

        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .and(header("authorization", "Bearer test-key-ok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    { "id": "qwen3-30b" },
                    { "id": "llama-3.3-70b" }
                ]
            })))
            .mount(&mock)
            .await;

        let (st, res) = send_json(
            &app,
            "POST",
            "/v1/config/providers/test",
            Some(json!({
                "protocol": "openai_chat",
                "base_url": format!("{}/v1", mock.uri()),
                "api_key": "test-key-ok"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(res["reachable"], true);
        assert_eq!(res["models"], json!(["llama-3.3-70b", "qwen3-30b"]));

        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .respond_with(ResponseTemplate::new(401))
            .mount(&mock)
            .await;
        let (st, res) = send_json(
            &app,
            "POST",
            "/v1/config/providers/test",
            Some(json!({
                "protocol": "openai_chat",
                "base_url": format!("{}/v1", mock.uri()),
                "api_key": "wrong-key"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(res["reachable"], false);
        assert_eq!(res["status_code"], 401);
    }

    #[tokio::test]
    async fn discover_endpoints_return_models_availability_and_doctor_warns_on_missing_model() {
        let tmp = tempfile::tempdir().unwrap();
        let (app, _, _) = make_bootstrapped_router(tmp.path()).await;

        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    { "id": "qwen3:30b", "max_model_len": 65536 },
                    { "id": "llama-3.3-70b" }
                ]
            })))
            .mount(&mock)
            .await;

        let (st, _) = send_json(
            &app,
            "PUT",
            "/v1/config/providers/local",
            Some(json!({
                "protocol": "openai_chat",
                "base_url": format!("{}/v1", mock.uri()),
                "max_concurrency": 2
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        let (st, _) = send_json(
            &app,
            "PUT",
            "/v1/config/models/ok_profile",
            Some(json!({
                "provider": "local",
                "model": "qwen3:30b",
                "max_context_tokens": 65536
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        let (st, _) = send_json(
            &app,
            "PUT",
            "/v1/config/models/stale_profile",
            Some(json!({
                "provider": "local",
                "model": "missing-model",
                "max_context_tokens": 32768
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        // Single-provider discovery
        let (st, single) = send_json(&app, "GET", "/v1/config/providers/local/models", None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(single["reachable"], true);
        assert_eq!(single["cached"], false);
        assert_eq!(single["models"].as_array().unwrap().len(), 2);

        // Unknown provider returns 404
        let (st, _) = send_json(&app, "GET", "/v1/config/providers/unknown/models", None).await;
        assert_eq!(st, StatusCode::NOT_FOUND);

        // All-provider discovery hits cache and computes profile_availability
        let (st, all) = send_json(&app, "GET", "/v1/models/discover", None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(all["providers"][0]["cached"], true);
        assert_eq!(all["profile_availability"]["ok_profile"], "available");
        assert_eq!(all["profile_availability"]["stale_profile"], "unavailable");

        // /v1/doctor emits a warn check for `models`
        let (st, doc) = send_json(&app, "GET", "/v1/doctor", None).await;
        assert_eq!(st, StatusCode::OK);
        let models_check = doc["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "models")
            .expect("doctor must include models check");
        assert_eq!(models_check["status"], "warn");
        assert!(
            models_check["detail"]
                .as_str()
                .unwrap()
                .contains("stale_profile")
        );
    }
}
