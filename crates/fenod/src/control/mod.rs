use crate::{
    CroftManager,
    chat::ChatCoordinator,
    ingress::{
        IngressEngine, IngressError,
        mcp_events::McpEventSupervisor,
        webhooks::{build_webhook_router, hmac_sha256},
    },
    orchestrator::{Orchestrator, OrchestratorError},
    routines::{
        RoutineEngine,
        filter::evaluate_filter_predicates,
        template::{
            format_epoch_ms_iso, render_partition_key, render_routine_prompt, render_worktree_ref,
        },
    },
    store::{CreateRoutineRunSpec, RoutineStoreError, StagedRoutineEvent, StateStore},
};
use anyhow::{Context, Result};
use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, Request, State, connect_info::ConnectInfo},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
    serve::IncomingStream,
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use feno_protocol::{
    ApprovalDecisionRequest, ApprovalDecisionResponse, ApprovalDecisionValue, CancelRunResponse,
    CreateRoutineRequest, DaemonConfig, EventOccurrence, FireRoutineRequest, FireRoutineResponse,
    HEADER_MCP_SUBSCRIPTION_ID, HealthResponse, InboundChatNotificationParams,
    ListApprovalsResponse, ListRoutinesQuery, ListRoutinesResponse, ListRunsQuery,
    McpEventDeliveryMode, PostEventRequest, PostEventResponse,
    RoutineDetailResponse, RoutineMutationResponse, RoutineOrigin, RoutineSummaryDto,
    RunEventsQuery, RunStreamEvent, STANDARD_WEBHOOK_TOLERANCE_SECS,
    SteerRequest, SteerResponse, VerifiedInboundChatEvent, WebhookOccurrencePayload,
    decode_standard_webhook_secret,
    ui_api::{AgentTokenBudget, DaemonInfo, UiListRunsResponse, UiRunDetailResponse},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    convert::Infallible,
    net::SocketAddr,
    path::{Path as FsPath, PathBuf},
    sync::Arc,
    time::Instant,
};
use subtle::ConstantTimeEq;
use tokio::{
    net::{TcpListener, UnixListener},
    sync::{broadcast, mpsc, watch},
    task::JoinHandle,
};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

mod acp;
mod auth;
pub mod config;
mod doctor;
mod plugins;
mod runs;
mod sse;
mod static_ui;
mod studios;

pub use config::RuntimeConfigManager;

pub struct ControlState {
    pub store: StateStore,
    pub ingress: Arc<IngressEngine>,
    pub orchestrator: Arc<Orchestrator>,
    pub croft: Arc<dyn CroftManager>,
    pub chat: Option<Arc<ChatCoordinator>>,
    pub mcp_events: Option<Arc<McpEventSupervisor>>,
    pub routines: Option<Arc<RoutineEngine>>,
    pub config_manager: Option<Arc<RuntimeConfigManager>>,
    pub model_discovery: Arc<crate::providers::ModelDiscoveryCache>,
    pub started_at: Instant,
    token_budgets_per_agent: std::sync::RwLock<BTreeMap<String, AgentTokenBudget>>,
    credential_changes: watch::Sender<()>,
}

impl ControlState {
    pub fn new(
        store: StateStore,
        ingress: Arc<IngressEngine>,
        orchestrator: Arc<Orchestrator>,
        croft: Arc<dyn CroftManager>,
    ) -> Self {
        Self {
            store,
            ingress,
            orchestrator,
            croft,
            chat: None,
            mcp_events: None,
            routines: None,
            config_manager: None,
            model_discovery: Arc::new(crate::providers::ModelDiscoveryCache::new()),
            started_at: Instant::now(),
            token_budgets_per_agent: std::sync::RwLock::new(BTreeMap::new()),
            credential_changes: watch::channel(()).0,
        }
    }

    pub fn with_chat_coordinator(mut self, chat: Arc<ChatCoordinator>) -> Self {
        self.chat = Some(chat);
        self
    }

    pub fn with_mcp_event_supervisor(mut self, mcp_events: Arc<McpEventSupervisor>) -> Self {
        self.mcp_events = Some(mcp_events);
        self
    }

    pub fn with_routine_engine(mut self, routines: Arc<RoutineEngine>) -> Self {
        self.routines = Some(routines);
        self
    }

    pub fn with_config_manager(mut self, config_manager: Arc<RuntimeConfigManager>) -> Self {
        self.config_manager = Some(config_manager);
        self
    }

    pub fn current_config(&self) -> feno_protocol::FenoConfig {
        self.config_manager
            .as_ref()
            .map(|m| m.current())
            .unwrap_or_else(|| feno_protocol::FenoConfig {
                daemon: DaemonConfig::default(),
                providers: BTreeMap::new(),
                models: BTreeMap::new(),
                mcp_plugins: BTreeMap::new(),
                chat: feno_protocol::ChatConfig::default(),
                agents: self.ingress.agent_configs().collect(),
            })
    }

    pub fn config_path(&self) -> Option<PathBuf> {
        self.config_manager
            .as_ref()
            .map(|m| m.config_path().to_path_buf())
    }

    pub fn refresh_token_budgets(&self, config: &feno_protocol::FenoConfig) {
        let tool_specs = crate::policy::host_tool_specs(feno_protocol::RunMode::Mutating);
        let schema_tokens =
            serde_json::to_vec(&tool_specs).map_or(0, |tools| tools.len().div_ceil(4));
        let budgets: BTreeMap<String, AgentTokenBudget> = config
            .agents
            .iter()
            .filter_map(|agent| {
                config.models.get(&agent.worker_model).map(|model| {
                    let skill_tokens = skill_view(
                        self,
                        &SkillQuery {
                            agent: Some(agent.id.clone()),
                        },
                    )
                    .map_or(0, |view| crate::skills::catalog(&view.skills).len().div_ceil(4));
                    (
                        agent.id.clone(),
                        AgentTokenBudget {
                            context_window: usize::try_from(model.max_context_tokens).unwrap_or(0),
                            system_tokens: crate::orchestrator::load_system_instructions(agent)
                                .len()
                                .div_ceil(4),
                            skill_tokens,
                            schema_tokens,
                            memory_tokens: agent.memory.max_core_memory_bytes.div_ceil(4),
                        },
                    )
                })
            })
            .collect();
        *self.token_budgets_per_agent.write().unwrap() = budgets;
    }

    pub fn with_token_budgets(self, config: &feno_protocol::FenoConfig) -> Self {
        self.refresh_token_budgets(config);
        self
    }
}

#[derive(Debug)]
enum ApiError {
    BadRequest(String),
    Unauthorized(String),
    Forbidden(String),
    NotFound(String),
    Conflict(String),
    PayloadTooLarge(String),
    Internal(String),
    Unavailable(String),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, message, is_unauth) = match self {
            Self::BadRequest(m) => (StatusCode::BAD_REQUEST, m, false),
            Self::Unauthorized(m) => (StatusCode::UNAUTHORIZED, m, true),
            Self::Forbidden(m) => (StatusCode::FORBIDDEN, m, false),
            Self::NotFound(m) => (StatusCode::NOT_FOUND, m, false),
            Self::Conflict(m) => (StatusCode::CONFLICT, m, false),
            Self::PayloadTooLarge(m) => (StatusCode::PAYLOAD_TOO_LARGE, m, false),
            Self::Internal(m) => (StatusCode::INTERNAL_SERVER_ERROR, m, false),
            Self::Unavailable(m) => (StatusCode::SERVICE_UNAVAILABLE, m, false),
        };

        let mut resp = (status, Json(json!({ "error": message }))).into_response();
        if is_unauth {
            resp.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                header::HeaderValue::from_static("Bearer"),
            );
        }
        resp
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(err: anyhow::Error) -> Self {
        let msg = format!("{err:#}");
        if msg.contains("not found") {
            Self::NotFound(msg)
        } else if msg.contains("already decided") {
            Self::Conflict(msg)
        } else if msg.contains("invalid pagination cursor") {
            Self::BadRequest(msg)
        } else {
            Self::Internal(msg)
        }
    }
}

impl From<RoutineStoreError> for ApiError {
    fn from(err: RoutineStoreError) -> Self {
        match err {
            RoutineStoreError::NotFound(id) => Self::NotFound(format!("routine '{id}' not found")),
            RoutineStoreError::UnknownAgent(agent) => {
                Self::NotFound(format!("unknown agent '{agent}'"))
            }
            RoutineStoreError::AlreadyExists { id } => {
                Self::Conflict(format!("routine '{id}' already exists"))
            }
            s @ RoutineStoreError::StaticRoutineImmutable { .. } => Self::Conflict(s.to_string()),
            s @ RoutineStoreError::PendingApproval(_) => Self::Conflict(s.to_string()),
            RoutineStoreError::Validation(msg) => Self::BadRequest(msg),
            RoutineStoreError::Internal(inner) => Self::from(inner),
        }
    }
}

fn build_cli_control_routes() -> Router<Arc<ControlState>> {
    Router::new()
        .route("/v1/health", get(handle_health))
        .route("/v1/daemon/info", get(handle_daemon_info))
        .route("/v1/events", post(handle_post_event))
        .route("/v1/runs", get(handle_list_runs))
        .route("/v1/runs/{id}", get(handle_get_run))
        .route("/v1/runs/{id}/events", get(handle_stream_run_events))
        .route("/v1/runs/{id}/steer", post(handle_steer_run))
        .route("/v1/runs/{id}/cancel", post(handle_cancel_run))
        .route("/v1/approvals", get(handle_list_approvals))
        .route("/v1/approvals/{id}/decide", post(handle_decide_approval))
        .route(
            "/v1/routines",
            get(handle_list_routines).post(handle_create_routine),
        )
        .route(
            "/v1/routines/{id}",
            get(handle_get_routine).delete(handle_delete_routine),
        )
        .route("/v1/routines/{id}/pause", post(handle_pause_routine))
        .route("/v1/routines/{id}/resume", post(handle_resume_routine))
        .route("/v1/skills", get(handle_list_skills))
        .route("/v1/memory", get(handle_list_memory))
        .route("/v1/memory/search", get(handle_search_memory))
        .route("/v1/memory/history", get(handle_memory_history))
        .route("/v1/memory/{id}/{action}", post(handle_review_memory))
        .merge(acp::routes())
        .merge(auth::routes())
        .merge(config::routes())
        .merge(doctor::routes())
        .merge(sse::routes())
        .merge(studios::routes())
        .merge(plugins::routes())
        .merge(runs::routes())
}

#[derive(Deserialize)]
struct SkillQuery {
    agent: Option<String>,
}

struct SkillView {
    skills: std::collections::BTreeMap<String, crate::skills::Skill>,
    paths: feno_protocol::paths::PlatformPaths,
    workspace: Option<PathBuf>,
    native_macos: bool,
}

fn skill_view(state: &ControlState, query: &SkillQuery) -> Result<SkillView, ApiError> {
    let agent = if let Some(id) = &query.agent {
        Some(
            state
                .ingress
                .agent_config(id)
                .ok_or_else(|| ApiError::NotFound(format!("agent '{id}' not found")))?,
        )
    } else {
        state.ingress.agent_configs().next()
    };
    let workspace = agent
        .as_ref()
        .filter(|agent| agent.allow_repo_skills)
        .map(|agent| state.orchestrator.primary_workspace(&agent.id));
    let paths = state.store.platform_paths().clone();
    let mut skills = crate::skills::discover(&paths, workspace.as_deref());
    if let Some(agent) = agent.as_ref().filter(|_| query.agent.is_some()) {
        crate::skills::filter_skills(&mut skills, agent, None, None)?;
    }
    let native_macos = cfg!(target_os = "macos")
        && agent.as_ref().is_some_and(|agent| agent.croft.kind == feno_protocol::CroftKind::Native);
    Ok(SkillView {
        skills,
        paths,
        workspace,
        native_macos,
    })
}

async fn handle_list_skills(
    State(state): State<Arc<ControlState>>,
    Query(query): Query<SkillQuery>,
) -> Result<Json<Value>, ApiError> {
    let view = skill_view(&state, &query)?;
    Ok(Json(json!(view.skills.values().map(|skill| json!({
        "manifest": skill.manifest, "origin": skill.origin,
        "sandbox_path": skill.sandbox_path(&view.paths, view.native_macos, view.workspace.as_deref()),
    })).collect::<Vec<_>>())))
}

#[derive(Deserialize)]
struct MemoryListQuery {
    scope: Option<String>,
    #[serde(default)]
    pinned: bool,
    #[serde(default)]
    quarantined: bool,
}

fn parse_memory_scope(raw: &str) -> Result<feno_protocol::memory::MemoryScope, ApiError> {
    raw.parse()
        .map_err(|err: &str| ApiError::BadRequest(err.into()))
}

async fn handle_list_memory(
    State(state): State<Arc<ControlState>>,
    Query(query): Query<MemoryListQuery>,
) -> Result<Json<Vec<feno_protocol::memory::MemoryEntry>>, ApiError> {
    let scope = query.scope.as_deref().map(parse_memory_scope).transpose()?;
    Ok(Json(
        state
            .store
            .list_memory(scope.as_ref(), query.pinned, query.quarantined)
            .await?,
    ))
}

#[derive(Deserialize)]
struct MemorySearchQuery {
    query: String,
    limit: Option<usize>,
}

async fn handle_search_memory(
    State(state): State<Arc<ControlState>>,
    Query(query): Query<MemorySearchQuery>,
) -> Result<Json<Vec<feno_protocol::memory::MemoryEntry>>, ApiError> {
    Ok(Json(
        crate::memory::SqliteFtsMemoryIndex(&state.store)
            .search(None, &query.query, None, query.limit.unwrap_or(20))
            .await?,
    ))
}

#[derive(Deserialize)]
struct MemoryHistoryQuery {
    scope: String,
    topic: String,
}

async fn handle_memory_history(
    State(state): State<Arc<ControlState>>,
    Query(query): Query<MemoryHistoryQuery>,
) -> Result<Json<Vec<feno_protocol::memory::MemoryEntry>>, ApiError> {
    let scope = parse_memory_scope(&query.scope)?;
    Ok(Json(
        state.store.memory_history(&scope, &query.topic).await?,
    ))
}

async fn handle_review_memory(
    State(state): State<Arc<ControlState>>,
    Path((id, action)): Path<(String, String)>,
) -> Result<Json<feno_protocol::memory::MemoryEntry>, ApiError> {
    let agents: Vec<_> = state.ingress.agent_configs().collect();
    let budgets: Vec<_> = agents
        .iter()
        .map(crate::memory::CoreBudget::from_agent)
        .collect();
    Ok(Json(
        state
            .store
            .review_memory(&id, &action, &budgets)
            .await
            .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?,
    ))
}

/// Builds an in-process router with local administrator privileges for integration tests.
/// Network listeners must use [`serve_control_plane`] for transport authentication.
pub fn build_control_router(state: Arc<ControlState>) -> Router {
    build_transport_router(state, auth::Transport::Local, None)
}

fn build_transport_router(
    state: Arc<ControlState>,
    transport: auth::Transport,
    daemon_webhook_secret_env: Option<String>,
) -> Router {
    let tcp = matches!(transport, auth::Transport::Tcp { .. });
    let auth_state = Arc::clone(&state);
    let control = build_cli_control_routes()
        .route_layer(middleware::from_fn(move |req: Request, next: Next| {
            auth::authorize(Arc::clone(&auth_state), transport.clone(), req, next)
        }))
        .with_state(Arc::clone(&state));
    let webhooks = build_webhook_router(
        Arc::clone(&state.ingress),
        daemon_webhook_secret_env,
        tcp,
    );
    let chat_routes = build_chat_inbound_router(Arc::clone(&state), tcp);
    let mcp_webhook_routes = build_mcp_webhooks_router(state);
    control
        .merge(webhooks)
        .merge(chat_routes)
        .merge(mcp_webhook_routes)
        .fallback(static_ui::fallback)
}

/// Builds the TCP router with an existing environment-provided administrator credential.
pub fn build_authenticated_control_router(
    state: Arc<ControlState>,
    expected_token: String,
) -> Router {
    build_transport_router(
        state,
        auth::Transport::Tcp {
            legacy_digest: (!expected_token.is_empty()
                && !expected_token.starts_with(auth::TOKEN_MARKER))
            .then(|| Sha256::digest(expected_token.as_bytes()).into()),
        },
        None,
    )
}

/// Constant-time Bearer token check over fixed-size SHA-256 digests so neither token prefix nor
/// token length leaks through response timing.
pub fn verify_bearer_header(headers: &HeaderMap, expected_sha256: &[u8; 32]) -> bool {
    let Some(token) = auth::bearer_token(headers) else {
        return false;
    };
    let candidate_digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    bool::from(candidate_digest.ct_eq(expected_sha256))
}

pub struct ControlPlaneHandles {
    pub unix_socket_path: PathBuf,
    pub tcp_addr: Option<SocketAddr>,
    pub tasks: Vec<JoinHandle<Result<()>>>,
}

#[derive(Clone)]
struct UnixPeer(Option<u32>);

impl axum::extract::connect_info::Connected<IncomingStream<'_, UnixListener>> for UnixPeer {
    fn connect_info(stream: IncomingStream<'_, UnixListener>) -> Self {
        Self(stream.io().peer_cred().ok().map(|cred| cred.uid()))
    }
}

async fn require_local_peer(req: Request, next: Next) -> Response {
    let peer_uid = req
        .extensions()
        .get::<ConnectInfo<UnixPeer>>()
        .and_then(|ConnectInfo(UnixPeer(uid))| *uid);
    if peer_uid != Some(rustix::process::geteuid().as_raw()) {
        return ApiError::Unauthorized("Unix peer UID does not match the daemon UID".to_string())
            .into_response();
    }
    next.run(req).await
}

/// Binds the Unix control socket (`0600`, inside a `0700` parent directory, after removing any
/// stale socket file) and optional Bearer-authenticated TCP listener, serving until `shutdown`.
pub async fn serve_control_plane(
    daemon_cfg: &DaemonConfig,
    state: Arc<ControlState>,
    shutdown: CancellationToken,
) -> Result<ControlPlaneHandles> {
    let unix_socket_path = daemon_cfg.control_socket_path();
    feno_protocol::paths::PlatformPaths::validate_socket_path(&unix_socket_path)?;
    prepare_unix_socket_path(&unix_socket_path)?;

    let tcp_listener = bind_control_tcp(daemon_cfg, &state.store).await?;
    let tcp_addr = tcp_listener
        .as_ref()
        .map(|(listener, _)| listener.local_addr())
        .transpose()?;
    let unix_listener = UnixListener::bind(&unix_socket_path).with_context(|| {
        format!(
            "failed binding control Unix socket at {}",
            unix_socket_path.display()
        )
    })?;
    if let Err(err) = set_unix_socket_0600(&unix_socket_path) {
        let _ = std::fs::remove_file(&unix_socket_path);
        return Err(err);
    }

    info!(
        socket = %unix_socket_path.display(),
        "Control plane listening on Unix socket (0600)"
    );

    let mut tasks = Vec::with_capacity(2);
    let unix_router = build_transport_router(
        Arc::clone(&state),
        auth::Transport::Local,
        daemon_cfg.webhook_secret_env.clone(),
    )
    .layer(middleware::from_fn(require_local_peer));
    let unix_shutdown = shutdown.clone();
    tasks.push(tokio::spawn(async move {
        axum::serve(
            unix_listener,
            unix_router.into_make_service_with_connect_info::<UnixPeer>(),
        )
        .with_graceful_shutdown(unix_shutdown.cancelled_owned())
        .await
        .context("Unix control server exited with error")
    }));

    if let Some(ref mgr) = state.config_manager {
        mgr.set_tcp_listening(tcp_listener.is_some());
    }
    if let Some((tcp_listener, legacy_digest)) = tcp_listener {
        let tcp_router = build_transport_router(
            state,
            auth::Transport::Tcp { legacy_digest },
            daemon_cfg.webhook_secret_env.clone(),
        );
        info!(addr = ?tcp_addr, "Control plane listening on TCP");

        let tcp_shutdown = shutdown.clone();
        tasks.push(tokio::spawn(async move {
            axum::serve(tcp_listener, tcp_router)
                .with_graceful_shutdown(tcp_shutdown.cancelled_owned())
                .await
                .context("TCP control server exited with error")
        }));
    }

    Ok(ControlPlaneHandles {
        unix_socket_path,
        tcp_addr,
        tasks,
    })
}

async fn bind_control_tcp(
    daemon_cfg: &DaemonConfig,
    store: &StateStore,
) -> Result<Option<(TcpListener, Option<[u8; 32]>)>> {
    let Some(raw_bind) = daemon_cfg
        .control_tcp_bind
        .as_deref()
        .map(str::trim)
        .filter(|bind| !bind.is_empty())
    else {
        return Ok(None);
    };
    let addr: SocketAddr = raw_bind
        .parse()
        .with_context(|| format!("invalid daemon.control_tcp_bind '{raw_bind}'"))?;
    let legacy_digest = daemon_cfg
        .control_bearer_token_env
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .and_then(|name| std::env::var(name).ok())
        .filter(|token| {
            let token = token.trim();
            !token.is_empty() && !token.starts_with(auth::TOKEN_MARKER)
        })
        .map(|token| Sha256::digest(token.trim().as_bytes()).into());
    if legacy_digest.is_none() && !auth::has_active_pat(store).await? {
        warn!(
            bind = %addr,
            "TCP control listener is disabled until a token exists; run `feno token create bootstrap --role admin` over the local socket, then restart fenod"
        );
        return Ok(None);
    }
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed binding control TCP listener on {addr}"))?;
    Ok(Some((listener, legacy_digest)))
}

fn prepare_unix_socket_path(sock_path: &FsPath) -> Result<()> {
    if let Some(parent) = sock_path.parent()
        && !parent.as_os_str().is_empty()
    {
        feno_protocol::paths::PlatformPaths::ensure_private_dir(parent).with_context(|| {
            format!(
                "failed creating parent directory for Unix socket {}",
                sock_path.display()
            )
        })?;
    }
    if let Ok(meta) = std::fs::symlink_metadata(sock_path) {
        use std::os::unix::fs::FileTypeExt;
        if meta.file_type().is_socket() {
            match std::os::unix::net::UnixStream::connect(sock_path) {
                Ok(_) => anyhow::bail!("fenod is already listening at {}", sock_path.display()),
                Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => {}
                Err(err) => return Err(err).context("checking existing control socket"),
            }
        }
        std::fs::remove_file(sock_path).with_context(|| {
            format!(
                "failed removing stale Unix control socket {}",
                sock_path.display()
            )
        })?;
    }
    Ok(())
}

fn set_unix_socket_0600(sock_path: &FsPath) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(sock_path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("failed chmod 0600 on {}", sock_path.display()))?;
    }
    Ok(())
}

// ============================================================================
// Endpoint Handlers (`SPEC.md` Section 5.6)
// ============================================================================

async fn handle_health(
    State(state): State<Arc<ControlState>>,
) -> Result<Json<HealthResponse>, ApiError> {
    let wal_ok = state.store.wal_health_check().await.unwrap_or(false);
    let (active_primary_crofts, active_ephemeral_crofts) = state.croft.active_counts();
    let running_runs = state.store.count_running_runs().await.unwrap_or(0);
    let agents = state.store.list_agent_ids().await.unwrap_or_default();

    Ok(Json(HealthResponse {
        status: if wal_ok {
            "ok".to_string()
        } else {
            "degraded".to_string()
        },
        uptime_ms: state.started_at.elapsed().as_millis() as u64,
        wal_ok,
        active_primary_crofts,
        active_ephemeral_crofts,
        running_runs,
        agents,
    }))
}

async fn handle_daemon_info(
    State(state): State<Arc<ControlState>>,
    Extension(caller): Extension<auth::Caller>,
) -> Result<Json<DaemonInfo>, ApiError> {
    let (instance_id, active_runs, pending_approvals): (String, i64, i64) = sqlx::query_as(
        "SELECT instance_id,
            (SELECT count(*) FROM runs WHERE state IN ('QUEUED', 'RUNNING', 'WAITING_APPROVAL', 'SLEEPING')),
            (SELECT count(*) FROM approvals WHERE decision = 'PENDING')
         FROM daemon_identity WHERE singleton = 1",
    )
    .fetch_one(&state.store.reader)
    .await
    .context("reading daemon identity and activity counts")?;
    let mut hostname = [0_u8; 256];
    let hostname = if unsafe { libc::gethostname(hostname.as_mut_ptr().cast(), hostname.len()) } == 0 {
        let end = hostname
            .iter()
            .position(|byte| *byte == 0)
            .unwrap_or(hostname.len());
        String::from_utf8_lossy(&hostname[..end]).into_owned()
    } else {
        "unknown".to_string()
    };
    let (setup_needed, restart_required, control_tcp_bind, tcp_listening, supervised) =
        if let Some(ref mgr) = state.config_manager {
            (
                mgr.setup_needed(),
                mgr.restart_required(),
                mgr.current().daemon.control_tcp_bind,
                mgr.tcp_listening(),
                mgr.is_supervised(),
            )
        } else {
            (
                state.ingress.agent_configs().next().is_none(),
                false,
                None,
                false,
                config::detect_supervised_runtime(),
            )
        };
    Ok(Json(DaemonInfo {
        instance_id,
        hostname,
        version: env!("CARGO_PKG_VERSION").to_string(),
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        uptime_ms: state.started_at.elapsed().as_millis() as u64,
        caller_role: caller.role,
        active_runs_count: active_runs as usize,
        pending_approvals_count: pending_approvals as usize,
        token_budgets_per_agent: state.token_budgets_per_agent.read().unwrap().clone(),
        setup_needed,
        restart_required,
        control_tcp_bind,
        tcp_listening,
        supervised,
    }))
}

async fn handle_post_event(
    State(state): State<Arc<ControlState>>,
    Json(req): Json<PostEventRequest>,
) -> Result<(StatusCode, Json<PostEventResponse>), ApiError> {
    let trusted_origin = req.source.trim() == "cli";
    let resp = state
        .ingress
        .ingest_event_with_origin(req, trusted_origin)
        .await
        .map_err(|err| match err {
            IngressError::UnknownAgent(agent_id) => {
                ApiError::NotFound(format!("unknown agent '{agent_id}'"))
            }
            IngressError::Internal(inner) => ApiError::from(inner),
        })?;

    Ok((StatusCode::ACCEPTED, Json(resp)))
}

async fn handle_list_runs(
    State(state): State<Arc<ControlState>>,
    Query(query): Query<ListRunsQuery>,
) -> Result<Json<UiListRunsResponse>, ApiError> {
    let resp = state.store.list_control_runs(&query).await?;
    Ok(Json(resp))
}

async fn handle_get_run(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<UiRunDetailResponse>, ApiError> {
    let detail = state
        .store
        .get_control_run(&id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("run '{id}' not found")))?;

    let usage = &detail.run.summary;
    let cache_hit_ratio = if usage.prompt_tokens > 0 {
        (usage.cached_tokens as f64 / usage.prompt_tokens as f64).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let pending_approvals = state.store.list_pending_approvals(Some(&id)).await?;

    Ok(Json(UiRunDetailResponse {
        run: detail.run,
        goal: Some(detail.goal),
        parent_thread_run_id: detail.parent_thread_run_id,
        cache_hit_ratio,
        pending_approvals,
    }))
}

async fn handle_stream_run_events(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    Query(query): Query<RunEventsQuery>,
) -> Result<Response, ApiError> {
    let after_seq = query.after_seq.unwrap_or(0);

    // Subscribe to the broadcast bus BEFORE reading historical SQLite state so zero events
    // can slip into the gap between replay and live tailing.
    let mut live_rx = state.orchestrator.subscribe_events();

    let Some(_) = state.store.get_run_summary(&id).await? else {
        return Err(ApiError::NotFound(format!("run '{id}' not found")));
    };

    let historical_steps = state.store.list_steps_after(&id, after_seq).await?;
    let pending_approvals = state.store.list_pending_approvals(Some(&id)).await?;
    let snapshot_run = state
        .store
        .get_run_summary(&id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("run '{id}' not found")))?;

    let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(128);
    let store = state.store.clone();

    tokio::spawn(async move {
        let mut max_replayed_seq = historical_steps
            .iter()
            .map(|s| s.seq)
            .max()
            .unwrap_or(after_seq);
        let mut seen_approvals: HashSet<String> =
            pending_approvals.iter().map(|a| a.id.clone()).collect();

        for step in historical_steps {
            let ev = RunStreamEvent::StepCommitted {
                step,
                prompt_tokens: snapshot_run.prompt_tokens,
                cached_tokens: snapshot_run.cached_tokens,
                completion_tokens: snapshot_run.completion_tokens,
            };
            if !send_sse_event(&tx, &ev).await {
                return;
            }
        }

        for approval in pending_approvals {
            let ev = RunStreamEvent::ApprovalRequested { approval };
            if !send_sse_event(&tx, &ev).await {
                return;
            }
        }

        if is_terminal_run_state(&snapshot_run.state) {
            // Catch up any step committed between `list_steps_after` and `get_run_summary`.
            if let Ok(extra) = store.list_steps_after(&id, max_replayed_seq).await {
                for step in extra {
                    max_replayed_seq = max_replayed_seq.max(step.seq);
                    let ev = RunStreamEvent::StepCommitted {
                        step,
                        prompt_tokens: snapshot_run.prompt_tokens,
                        cached_tokens: snapshot_run.cached_tokens,
                        completion_tokens: snapshot_run.completion_tokens,
                    };
                    if !send_sse_event(&tx, &ev).await {
                        return;
                    }
                }
            }
            let _ = send_sse_event(
                &tx,
                &RunStreamEvent::StateChanged {
                    run_id: id,
                    state: snapshot_run.state,
                    updated_at: snapshot_run.updated_at,
                },
            )
            .await;
            return;
        }

        if matches!(
            snapshot_run.state.as_str(),
            "WAITING_APPROVAL" | "SLEEPING"
        ) && !send_sse_event(
            &tx,
            &RunStreamEvent::StateChanged {
                run_id: id.clone(),
                state: snapshot_run.state.clone(),
                updated_at: snapshot_run.updated_at,
            },
        )
        .await
        {
            return;
        }

        loop {
            tokio::select! {
                biased;
                () = tx.closed() => break,
                recv = live_rx.recv() => {
                    match recv {
                        Ok(ev) if ev.run_id() == id => {
                            match &ev {
                                RunStreamEvent::StepCommitted { step, .. } => {
                                    if step.seq <= max_replayed_seq {
                                        continue;
                                    }
                                    max_replayed_seq = step.seq;
                                    if !send_sse_event(&tx, &ev).await {
                                        break;
                                    }
                                }
                                RunStreamEvent::ModelDelta { step_seq, .. } => {
                                    if *step_seq <= max_replayed_seq {
                                        continue;
                                    }
                                    if !send_sse_event(&tx, &ev).await {
                                        break;
                                    }
                                }
                                RunStreamEvent::ApprovalRequested { approval } => {
                                    if !seen_approvals.insert(approval.id.clone()) {
                                        continue;
                                    }
                                    if !send_sse_event(&tx, &ev).await {
                                        break;
                                    }
                                }
                                RunStreamEvent::SteeringQueued { .. } => {
                                    if !send_sse_event(&tx, &ev).await {
                                        break;
                                    }
                                }
                                RunStreamEvent::StateChanged { state: new_state, .. } => {
                                    let terminal = is_terminal_run_state(new_state);
                                    if terminal
                                        && let Ok(extra) = store.list_steps_after(&id, max_replayed_seq).await
                                    {
                                        let (p_tok, c_tok, out_tok) = store
                                            .get_run_summary(&id)
                                            .await
                                            .ok()
                                            .flatten()
                                            .map(|r| (r.prompt_tokens, r.cached_tokens, r.completion_tokens))
                                            .unwrap_or((0, 0, 0));
                                        for step in extra {
                                            max_replayed_seq = max_replayed_seq.max(step.seq);
                                            let step_ev = RunStreamEvent::StepCommitted {
                                                step,
                                                prompt_tokens: p_tok,
                                                cached_tokens: c_tok,
                                                completion_tokens: out_tok,
                                            };
                                            if !send_sse_event(&tx, &step_ev).await {
                                                return;
                                            }
                                        }
                                    }
                                    if !send_sse_event(&tx, &ev).await || terminal {
                                        break;
                                    }
                                }
                            }
                        }
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            if let Ok(missed) = store.list_steps_after(&id, max_replayed_seq).await {
                                let sum = store.get_run_summary(&id).await.ok().flatten();
                                let (p_tok, c_tok, out_tok) = sum
                                    .as_ref()
                                    .map(|r| (r.prompt_tokens, r.cached_tokens, r.completion_tokens))
                                    .unwrap_or((0, 0, 0));
                                for step in missed {
                                    max_replayed_seq = max_replayed_seq.max(step.seq);
                                    let step_ev = RunStreamEvent::StepCommitted {
                                        step,
                                        prompt_tokens: p_tok,
                                        cached_tokens: c_tok,
                                        completion_tokens: out_tok,
                                    };
                                    if !send_sse_event(&tx, &step_ev).await {
                                        return;
                                    }
                                }
                                if let Some(r) = sum
                                    && is_terminal_run_state(&r.state)
                                {
                                    let _ = send_sse_event(
                                        &tx,
                                        &RunStreamEvent::StateChanged {
                                            run_id: id,
                                            state: r.state,
                                            updated_at: r.updated_at,
                                        },
                                    )
                                    .await;
                                    break;
                                }
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }
    });

    Ok(Sse::new(ReceiverStream::new(rx))
        .keep_alive(KeepAlive::default())
        .into_response())
}

fn is_terminal_run_state(state: &str) -> bool {
    matches!(state, "COMPLETED" | "FAILED" | "CANCELLED")
}

async fn send_sse_event(
    tx: &mpsc::Sender<Result<Event, Infallible>>,
    ev: &RunStreamEvent,
) -> bool {
    let Ok(sse_event) = Event::default().event(ev.event_name()).json_data(ev) else {
        return false;
    };
    tx.send(Ok(sse_event)).await.is_ok()
}

async fn handle_steer_run(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    Json(req): Json<SteerRequest>,
) -> Result<Json<SteerResponse>, ApiError> {
    if req.message.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "steering message cannot be empty".to_string(),
        ));
    }

    let prev = state
        .store
        .get_run_summary(&id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("run '{id}' not found")))?;

    let author = if req.author.trim().is_empty() {
        "cli".to_string()
    } else {
        req.author.trim().to_string()
    };

    let (steering_id, run_state) = state
        .store
        .queue_steering(&id, &author, req.message.trim())
        .await?;

    let now = StateStore::now_ms();
    state
        .orchestrator
        .publish_event(RunStreamEvent::SteeringQueued {
            run_id: id.clone(),
            steering_id: steering_id.clone(),
            author,
            message: req.message.trim().to_string(),
            created_at: now,
        });

    if prev.state == "SLEEPING" && run_state == "QUEUED" {
        state
            .orchestrator
            .publish_event(RunStreamEvent::StateChanged {
                run_id: id,
                state: "QUEUED".to_string(),
                updated_at: now,
            });
    }

    state.orchestrator.notify();

    Ok(Json(SteerResponse {
        steering_id,
        run_state,
    }))
}

async fn handle_cancel_run(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<CancelRunResponse>, ApiError> {
    let resp = state
        .orchestrator
        .cancel_run(&id)
        .await
        .map_err(|err| match err {
            OrchestratorError::RunNotFound(rid) => {
                ApiError::NotFound(format!("run '{rid}' not found"))
            }
            OrchestratorError::Internal(inner) => ApiError::from(inner),
        })?;
    Ok(Json(resp))
}

async fn handle_list_approvals(
    State(state): State<Arc<ControlState>>,
) -> Result<Json<ListApprovalsResponse>, ApiError> {
    let approvals = state.store.list_pending_approvals(None).await?;
    Ok(Json(ListApprovalsResponse { approvals }))
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ApprovalDecisionInput {
    Browser { approved: bool, note: Option<String> },
    Legacy(ApprovalDecisionRequest),
}

async fn handle_decide_approval(
    State(state): State<Arc<ControlState>>,
    Extension(caller): Extension<auth::Caller>,
    Path(id): Path<String>,
    Json(req): Json<ApprovalDecisionInput>,
) -> Result<Json<ApprovalDecisionResponse>, ApiError> {
    let (decision, note, legacy_label) = match req {
        ApprovalDecisionInput::Browser { approved, note } => {
            let decision = if approved {
                ApprovalDecisionValue::Approved
            } else {
                ApprovalDecisionValue::Denied
            };
            (decision, note, None)
        }
        ApprovalDecisionInput::Legacy(req) => (req.decision, req.note, Some(req.decided_by)),
    };
    let decided_by = caller.approval_actor(legacy_label.as_deref());
    let resp = state
        .store
        .record_approval_decision(&id, decision, &decided_by, note.as_deref())
        .await?;

    if let Some(re) = state
        .routines
        .as_ref()
        .cloned()
        .or_else(|| state.ingress.routine_engine())
    {
        re.notify();
    }

    if resp.run_state == "QUEUED" {
        state
            .orchestrator
            .publish_event(RunStreamEvent::StateChanged {
                run_id: resp.run_id.clone(),
                state: "QUEUED".to_string(),
                updated_at: StateStore::now_ms(),
            });
        state.orchestrator.notify();
    }

    Ok(Json(resp))
}

async fn handle_list_routines(
    State(state): State<Arc<ControlState>>,
    Query(query): Query<ListRoutinesQuery>,
) -> Result<Json<ListRoutinesResponse>, ApiError> {
    let resp = state.store.list_routines(&query).await?;
    Ok(Json(resp))
}

async fn handle_create_routine(
    State(state): State<Arc<ControlState>>,
    Json(req): Json<CreateRoutineRequest>,
) -> Result<(StatusCode, Json<RoutineSummaryDto>), ApiError> {
    let created_by = req.created_by.as_deref().unwrap_or("cli");
    let now_ms = StateStore::now_ms();
    let summary = state
        .store
        .create_dynamic_routine(&req.spec, RoutineOrigin::Cli, created_by, None, now_ms)
        .await
        .map_err(ApiError::from)?;

    if let Some(re) = state
        .routines
        .as_ref()
        .cloned()
        .or_else(|| state.ingress.routine_engine())
    {
        re.notify();
    }

    Ok((StatusCode::CREATED, Json(summary)))
}

async fn handle_get_routine(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<RoutineDetailResponse>, ApiError> {
    let detail = state
        .store
        .get_routine_detail(&id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("routine '{id}' not found")))?;
    Ok(Json(detail))
}

async fn handle_pause_routine(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<RoutineMutationResponse>, ApiError> {
    let resp = state
        .store
        .pause_routine(&id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(resp))
}

async fn handle_resume_routine(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<RoutineMutationResponse>, ApiError> {
    let now_ms = StateStore::now_ms();
    let resp = state
        .store
        .resume_routine(&id, now_ms)
        .await
        .map_err(ApiError::from)?;
    if let Some(re) = state
        .routines
        .as_ref()
        .cloned()
        .or_else(|| state.ingress.routine_engine())
    {
        re.notify();
    }
    Ok(Json(resp))
}

async fn handle_fire_routine(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    raw_body: Bytes,
) -> Result<Json<FireRoutineResponse>, ApiError> {
    let req: FireRoutineRequest = if raw_body.iter().all(|b| b.is_ascii_whitespace()) {
        FireRoutineRequest::default()
    } else {
        serde_json::from_slice(&raw_body)
            .map_err(|e| ApiError::BadRequest(format!("invalid FireRoutineRequest JSON: {e}")))?
    };

    let now_ms = StateStore::now_ms();
    if let Some(re) = state
        .routines
        .as_ref()
        .cloned()
        .or_else(|| state.ingress.routine_engine())
    {
        let resp = re
            .fire_routine(&id, &req, now_ms)
            .await
            .map_err(ApiError::from)?;
        return Ok(Json(resp));
    }

    // Fallback when `RoutineEngine` was not attached to `ControlState`:
    let routine = state
        .store
        .get_routine(&id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("routine '{id}' not found")))?;

    let (predicates_matched, events) = match &req.mock_event {
        Some(ev_val) => {
            let matched = evaluate_filter_predicates(ev_val, &routine.filter.predicates);
            let staged = StagedRoutineEvent {
                event_id: format!("manual-{}", ulid::Ulid::new()),
                source_label: "manual_fire".to_string(),
                timestamp: format_epoch_ms_iso(now_ms),
                payload: ev_val.clone(),
                max_run_mode: None,
            };
            (matched, vec![staged])
        }
        None => (true, Vec::new()),
    };

    let partition_key = render_partition_key(&routine, &events, now_ms);
    let mut rendered_prompt = render_routine_prompt(&routine, &events, events.len(), now_ms);
    let mut used_repo_skill = false;
    if !routine.execution.preload_skills.is_empty()
        && let Some(agent) = state.ingress.agent_config(&routine.agent_id)
    {
        let workspace = agent
            .allow_repo_skills
            .then(|| state.orchestrator.primary_workspace(&agent.id));
        let native_macos = cfg!(target_os = "macos")
            && agent.croft.kind == feno_protocol::CroftKind::Native;
        let (tail, untrusted) = crate::skills::render_preloaded_skills_tail(
            state.store.platform_paths(),
            &agent,
            routine.mode,
            workspace.as_deref(),
            native_macos,
            None,
            &routine.execution.preload_skills,
        );
        used_repo_skill = untrusted;
        if !tail.is_empty() {
            if !rendered_prompt.is_empty() {
                rendered_prompt.push_str("\n\n");
            }
            rendered_prompt.push_str(&tail);
        }
    }

    if req.dry_run || !predicates_matched {
        return Ok(Json(FireRoutineResponse {
            routine_id: routine.id,
            dry_run: req.dry_run,
            predicates_matched,
            partition_key,
            rendered_prompt,
            run_id: None,
        }));
    }

    let worktree_ref = render_worktree_ref(&routine, &events, now_ms);
    let goal_summary = format!("Routine '{}': {}", routine.id, routine.name);
    let repo_id = state
        .ingress
        .agent_config(&routine.agent_id)
        .and_then(|a| a.repos.first().map(|r| r.id.clone()));
    let narrowed_tools = routine
        .policy_override
        .as_ref()
        .and_then(|ov| ov.allow_only.as_deref());
    let notify_channels = routine
        .policy_override
        .as_ref()
        .and_then(|ov| ov.notify_channels.as_deref());

    let run_id = state
        .store
        .create_routine_run(&CreateRoutineRunSpec {
            routine_id: &routine.id,
            agent_id: &routine.agent_id,
            trigger_event_id: None,
            mode: routine.mode,
            goal_summary: &goal_summary,
            repo_id: repo_id.as_deref(),
            worktree_ref: worktree_ref.as_deref(),
            initial_user_prompt: &rendered_prompt,
            partition_key: &partition_key,
            trigger_summary: "manual_fire",
            narrowed_tools,
            max_steps: routine.execution.max_steps,
            notify_channels,
            fired_at_ms: now_ms,
            consume_batch: false,
            trusted_origin: !used_repo_skill
                && events.is_empty()
                && matches!(routine.origin, RoutineOrigin::File | RoutineOrigin::Toml),
        })
        .await
        .map_err(|err| match err.downcast::<RoutineStoreError>() {
            Ok(err) => ApiError::from(err),
            Err(err) => ApiError::from(err),
        })?;
    state.orchestrator.notify();

    Ok(Json(FireRoutineResponse {
        routine_id: routine.id,
        dry_run: false,
        predicates_matched: true,
        partition_key,
        rendered_prompt,
        run_id: Some(run_id),
    }))
}

async fn handle_delete_routine(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<RoutineMutationResponse>, ApiError> {
    let resp = state
        .store
        .delete_dynamic_routine(&id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(resp))
}

#[derive(Clone)]
struct ChatInboundRouteState {
    control: Arc<ControlState>,
    require_plugin_token: bool,
}

fn build_chat_inbound_router(state: Arc<ControlState>, require_plugin_token: bool) -> Router {
    Router::new()
        .route("/v1/chat/inbound", post(handle_post_chat_inbound))
        .with_state(ChatInboundRouteState {
            control: state,
            require_plugin_token,
        })
}

async fn handle_post_chat_inbound(
    State(route_state): State<ChatInboundRouteState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Some(ref chat_coord) = route_state.control.chat else {
        return Err(ApiError::NotFound(
            "chat channel coordinator is not enabled".to_string(),
        ));
    };

    let plugin_id = headers
        .get("x-feno-plugin-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ApiError::BadRequest("missing required 'X-Feno-Plugin-Id' header".to_string())
        })?;

    let mcp_plugins = chat_coord.mcp_plugins();
    let Some(plugin_cfg) = mcp_plugins.plugin_config(plugin_id) else {
        return Err(ApiError::NotFound(format!(
            "unknown chat MCP plugin '{plugin_id}'"
        )));
    };
    let Some(ref pinned_platform) = plugin_cfg.chat_platform else {
        return Err(ApiError::BadRequest(format!(
            "MCP plugin '{plugin_id}' is not configured with chat_platform"
        )));
    };

    let provided_tok = headers
        .get("x-feno-plugin-token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if route_state.require_plugin_token || provided_tok.is_some() {
        let Some(expected_tok) = mcp_plugins.plugin_inbound_token(plugin_id) else {
            return Err(ApiError::Unauthorized(
                "plugin inbound token unavailable".to_string(),
            ));
        };
        let Some(candidate) = provided_tok else {
            return Err(ApiError::Unauthorized(
                "missing 'X-Feno-Plugin-Token' header".to_string(),
            ));
        };
        let expected_hash: [u8; 32] = Sha256::digest(expected_tok.as_bytes()).into();
        let candidate_hash: [u8; 32] = Sha256::digest(candidate.as_bytes()).into();
        if !bool::from(candidate_hash.ct_eq(&expected_hash)) {
            return Err(ApiError::Unauthorized(
                "invalid 'X-Feno-Plugin-Token' header".to_string(),
            ));
        }
    }

    let params_val = body.get("params").cloned().unwrap_or(body);
    let raw_params: InboundChatNotificationParams = serde_json::from_value(params_val)
        .map_err(|err| ApiError::BadRequest(format!("invalid inbound chat payload: {err}")))?;

    if let Some(ref claimed) = raw_params.platform
        && claimed.trim() != pinned_platform
    {
        warn!(
            plugin = %plugin_id,
            claimed_platform = %claimed,
            pinned_platform = %pinned_platform,
            "HTTP chat MCP plugin attempted platform spoofing; overriding to pinned chat_platform"
        );
    }

    let verified = VerifiedInboundChatEvent::from_raw(plugin_id, pinned_platform, raw_params);
    chat_coord
        .inbound_sender()
        .send(verified)
        .await
        .map_err(|_| ApiError::Internal("chat inbound channel closed".to_string()))?;

    Ok((StatusCode::ACCEPTED, Json(json!({ "accepted": true }))))
}

// ============================================================================
// SEP-3415 Standard Webhooks Endpoint (`/v1/mcp-webhooks/{sub_id}` — `WP-9`)
// ============================================================================

pub const MAX_MCP_WEBHOOK_BODY_BYTES: usize = 256 * 1024;

#[derive(Debug, Default, Deserialize)]
struct McpWebhookChallengeQuery {
    #[serde(default)]
    challenge: Option<String>,
}

fn build_mcp_webhooks_router(state: Arc<ControlState>) -> Router {
    if state.mcp_events.is_none() {
        return Router::new();
    }
    Router::new()
        .route(
            "/v1/mcp-webhooks/{sub_id}",
            get(handle_get_mcp_webhook).post(handle_post_mcp_webhook),
        )
        // Allow slightly over 256 KiB into our handler so we return a structured JSON 413 error,
        // while still bounding axum memory allocation against multi-megabyte floods.
        .layer(DefaultBodyLimit::max(MAX_MCP_WEBHOOK_BODY_BYTES + 4096))
        .with_state(state)
}

/// Computes a Standard Webhooks `v1,<base64_hmac_sha256>` signature over
/// `"{webhook_id}.{timestamp_secs}.{raw_body}"` using a `whsec_<base64>` secret.
pub fn compute_standard_webhook_signature(
    secret_str: &str,
    webhook_id: &str,
    timestamp_secs: i64,
    raw_body: &[u8],
) -> Result<String> {
    let secret_bytes = decode_standard_webhook_secret(secret_str)?;
    let ts_str = timestamp_secs.to_string();
    let mut signed = Vec::with_capacity(webhook_id.len() + ts_str.len() + raw_body.len() + 2);
    signed.extend_from_slice(webhook_id.as_bytes());
    signed.push(b'.');
    signed.extend_from_slice(ts_str.as_bytes());
    signed.push(b'.');
    signed.extend_from_slice(raw_body);
    let mac = hmac_sha256(&secret_bytes, &signed);
    Ok(format!("v1,{}", BASE64_STANDARD.encode(mac)))
}

fn verify_standard_webhook_headers(
    headers: &HeaderMap,
    secret_str: &str,
    raw_body: &[u8],
) -> Result<(), ApiError> {
    let secret_bytes = decode_standard_webhook_secret(secret_str)
        .map_err(|_| ApiError::Unauthorized("invalid stored webhook secret".to_string()))?;

    let webhook_id = headers
        .get("webhook-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ApiError::Unauthorized("missing 'webhook-id' header".to_string())
        })?;

    let ts_raw = headers
        .get("webhook-timestamp")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ApiError::Unauthorized("missing 'webhook-timestamp' header".to_string())
        })?;

    let ts_secs: i64 = ts_raw.parse().map_err(|_| {
        ApiError::Unauthorized("invalid integer in 'webhook-timestamp' header".to_string())
    })?;

    let now_secs = StateStore::now_ms() / 1_000;
    if (now_secs - ts_secs).abs() > STANDARD_WEBHOOK_TOLERANCE_SECS {
        return Err(ApiError::Unauthorized(
            "webhook-timestamp outside ±300s replay tolerance window".to_string(),
        ));
    }

    let sig_header = headers
        .get("webhook-signature")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ApiError::Unauthorized("missing 'webhook-signature' header".to_string())
        })?;

    let mut signed = Vec::with_capacity(webhook_id.len() + ts_raw.len() + raw_body.len() + 2);
    signed.extend_from_slice(webhook_id.as_bytes());
    signed.push(b'.');
    signed.extend_from_slice(ts_raw.as_bytes());
    signed.push(b'.');
    signed.extend_from_slice(raw_body);
    let expected_mac = hmac_sha256(&secret_bytes, &signed);

    let mut matched = false;
    for token in sig_header.split_whitespace() {
        if let Some(b64_sig) = token.strip_prefix("v1,")
            && let Ok(decoded) = BASE64_STANDARD.decode(b64_sig)
            && decoded.len() == 32
            && bool::from(decoded.as_slice().ct_eq(&expected_mac))
        {
            matched = true;
        }
    }

    if !matched {
        return Err(ApiError::Unauthorized(
            "invalid Standard Webhooks v1 HMAC-SHA256 signature".to_string(),
        ));
    }

    Ok(())
}

async fn handle_get_mcp_webhook(
    State(state): State<Arc<ControlState>>,
    Path(sub_id): Path<String>,
    Query(query): Query<McpWebhookChallengeQuery>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Some(ref sup) = state.mcp_events else {
        return Err(ApiError::NotFound(
            "MCP webhook endpoint is not enabled".to_string(),
        ));
    };
    if sup.public_webhook_base_url().is_none() {
        return Err(ApiError::NotFound(
            "MCP webhook endpoint requires daemon.public_webhook_base_url".to_string(),
        ));
    }

    let sub = state
        .store
        .get_mcp_subscription(&sub_id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("MCP webhook subscription '{sub_id}' not found")))?;

    if sub.status != "ACTIVE" || sub.delivery_mode != McpEventDeliveryMode::Webhook {
        return Err(ApiError::NotFound(format!(
            "MCP webhook subscription '{sub_id}' is not active"
        )));
    }

    let secret = sub.webhook_secret.as_deref().ok_or_else(|| {
        ApiError::Unauthorized("webhook secret not initialized for subscription".to_string())
    })?;

    verify_standard_webhook_headers(&headers, secret, &[])?;

    let challenge = query.challenge.unwrap_or_default();
    Ok((StatusCode::OK, Json(json!({ "challenge": challenge }))))
}

async fn handle_post_mcp_webhook(
    State(state): State<Arc<ControlState>>,
    Path(sub_id): Path<String>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if raw_body.len() > MAX_MCP_WEBHOOK_BODY_BYTES {
        return Err(ApiError::PayloadTooLarge(format!(
            "MCP webhook payload ({} bytes) exceeds 256 KiB cap",
            raw_body.len()
        )));
    }

    let Some(ref sup) = state.mcp_events else {
        return Err(ApiError::NotFound(
            "MCP webhook endpoint is not enabled".to_string(),
        ));
    };
    if sup.public_webhook_base_url().is_none() {
        return Err(ApiError::NotFound(
            "MCP webhook endpoint requires daemon.public_webhook_base_url".to_string(),
        ));
    }

    let sub = state
        .store
        .get_mcp_subscription(&sub_id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("MCP webhook subscription '{sub_id}' not found")))?;

    if sub.status != "ACTIVE" || sub.delivery_mode != McpEventDeliveryMode::Webhook {
        return Err(ApiError::NotFound(format!(
            "MCP webhook subscription '{sub_id}' is not active"
        )));
    }

    let secret = sub.webhook_secret.as_deref().ok_or_else(|| {
        ApiError::Unauthorized("webhook secret not initialized for subscription".to_string())
    })?;

    verify_standard_webhook_headers(&headers, secret, &raw_body)?;

    let body_val: Value = serde_json::from_slice(&raw_body)
        .map_err(|err| ApiError::BadRequest(format!("invalid MCP webhook JSON payload: {err}")))?;

    // Check for synchronous verification challenge (`{"challenge": "..."}`) during `events/subscribe`
    // or TTL renewal (authenticated via the subscription's Standard Webhooks HMAC secret).
    if let Some(challenge) = body_val.get("challenge").and_then(Value::as_str)
        && body_val.get("occurrence").is_none()
        && body_val.get("eventId").is_none()
    {
        return Ok((StatusCode::OK, Json(json!({ "challenge": challenge }))));
    }

    // Event occurrence delivery: enforce `X-MCP-Subscription-Id` matches `sub.remote_sub_id` (`400 Bad Request`).
    let expected_remote_id = sub.remote_sub_id.as_deref().ok_or_else(|| {
        ApiError::BadRequest("webhook subscription registration is not yet finalized".to_string())
    })?;
    let provided_remote_id = headers
        .get(HEADER_MCP_SUBSCRIPTION_ID)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ApiError::BadRequest("missing 'X-MCP-Subscription-Id' header".to_string())
        })?;
    if provided_remote_id != expected_remote_id {
        return Err(ApiError::BadRequest(
            "mismatched 'X-MCP-Subscription-Id' header".to_string(),
        ));
    }

    let (occurrence, truncated): (EventOccurrence, bool) = if body_val.get("occurrence").is_some() {
        let wrapped: WebhookOccurrencePayload = serde_json::from_value(body_val).map_err(|err| {
            ApiError::BadRequest(format!("invalid MCP webhook occurrence wrapper: {err}"))
        })?;
        let occ = wrapped.occurrence.ok_or_else(|| {
            ApiError::BadRequest("MCP webhook payload missing 'occurrence'".to_string())
        })?;
        (occ, wrapped.truncated)
    } else {
        let truncated = body_val
            .get("truncated")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let occ: EventOccurrence = serde_json::from_value(body_val).map_err(|err| {
            ApiError::BadRequest(format!("invalid MCP webhook EventOccurrence JSON: {err}"))
        })?;
        (occ, truncated)
    };

    sup.ingest_occurrence(&sub.id, &occurrence, truncated)
        .await
        .map_err(ApiError::from)?;

    Ok((StatusCode::OK, Json(json!({ "ok": true }))))
}
