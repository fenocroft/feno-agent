use crate::{
    HearthManager,
    chat::ChatCoordinator,
    ingress::{IngressEngine, IngressError, webhooks::build_webhook_router},
    orchestrator::{Orchestrator, OrchestratorError},
    store::StateStore,
};
use anyhow::{Context, Result, bail};
use axum::{
    Json, Router,
    extract::{Path, Query, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use hob_protocol::{
    ApprovalDecisionRequest, ApprovalDecisionResponse, CancelRunResponse, DaemonConfig,
    HealthResponse, InboundChatNotificationParams, ListApprovalsResponse, ListRunsQuery,
    ListRunsResponse, PostEventRequest, PostEventResponse, RunDetailResponse, RunEventsQuery,
    RunStreamEvent, SteerRequest, SteerResponse, VerifiedInboundChatEvent, expand_path,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    convert::Infallible,
    net::SocketAddr,
    path::{Path as FsPath, PathBuf},
    sync::Arc,
    time::Instant,
};
use subtle::ConstantTimeEq;
use tokio::{
    net::{TcpListener, UnixListener},
    sync::{broadcast, mpsc},
    task::JoinHandle,
};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

pub struct ControlState {
    pub store: StateStore,
    pub ingress: Arc<IngressEngine>,
    pub orchestrator: Arc<Orchestrator>,
    pub hearth: Arc<dyn HearthManager>,
    pub chat: Option<Arc<ChatCoordinator>>,
    pub started_at: Instant,
}

impl ControlState {
    pub fn new(
        store: StateStore,
        ingress: Arc<IngressEngine>,
        orchestrator: Arc<Orchestrator>,
        hearth: Arc<dyn HearthManager>,
    ) -> Self {
        Self {
            store,
            ingress,
            orchestrator,
            hearth,
            chat: None,
            started_at: Instant::now(),
        }
    }

    pub fn with_chat_coordinator(mut self, chat: Arc<ChatCoordinator>) -> Self {
        self.chat = Some(chat);
        self
    }
}

#[derive(Debug)]
enum ApiError {
    BadRequest(String),
    Unauthorized(String),
    NotFound(String),
    Conflict(String),
    Internal(String),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, message, is_unauth) = match self {
            Self::BadRequest(m) => (StatusCode::BAD_REQUEST, m, false),
            Self::Unauthorized(m) => (StatusCode::UNAUTHORIZED, m, true),
            Self::NotFound(m) => (StatusCode::NOT_FOUND, m, false),
            Self::Conflict(m) => (StatusCode::CONFLICT, m, false),
            Self::Internal(m) => (StatusCode::INTERNAL_SERVER_ERROR, m, false),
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

fn build_cli_control_routes(state: Arc<ControlState>) -> Router {
    Router::new()
        .route("/v1/health", get(handle_health))
        .route("/v1/events", post(handle_post_event))
        .route("/v1/runs", get(handle_list_runs))
        .route("/v1/runs/{id}", get(handle_get_run))
        .route("/v1/runs/{id}/events", get(handle_stream_run_events))
        .route("/v1/runs/{id}/steer", post(handle_steer_run))
        .route("/v1/runs/{id}/cancel", post(handle_cancel_run))
        .route("/v1/approvals", get(handle_list_approvals))
        .route("/v1/approvals/{id}/decide", post(handle_decide_approval))
        .with_state(state)
}

fn build_control_router_with_webhook_env(
    state: Arc<ControlState>,
    daemon_webhook_secret_env: Option<String>,
) -> Router {
    let webhooks = build_webhook_router(
        Arc::clone(&state.ingress),
        daemon_webhook_secret_env,
        false,
    );
    let chat_routes = build_chat_inbound_router(Arc::clone(&state), false);
    build_cli_control_routes(state)
        .merge(webhooks)
        .merge(chat_routes)
}

/// Builds the unauthenticated `axum::Router` (suitable for `0600` Unix domain socket listeners and
/// in-process tests), including `/v1/webhooks/{forge}` and `/v1/chat/inbound`.
pub fn build_control_router(state: Arc<ControlState>) -> Router {
    build_control_router_with_webhook_env(state, None)
}

fn build_authenticated_control_router_with_webhook_env(
    state: Arc<ControlState>,
    expected_token: String,
    daemon_webhook_secret_env: Option<String>,
) -> Router {
    let expected_digest: [u8; 32] = Sha256::digest(expected_token.as_bytes()).into();
    let authed_cli = build_cli_control_routes(Arc::clone(&state)).layer(middleware::from_fn(
        move |req: Request, next: Next| async move {
            if !verify_bearer_header(req.headers(), &expected_digest) {
                return ApiError::Unauthorized(
                    "missing or invalid Authorization: Bearer token".to_string(),
                )
                .into_response();
            }
            next.run(req).await
        },
    ));
    let webhooks = build_webhook_router(
        Arc::clone(&state.ingress),
        daemon_webhook_secret_env,
        true,
    );
    let chat_routes = build_chat_inbound_router(state, true);
    authed_cli.merge(webhooks).merge(chat_routes)
}

/// Wraps the CLI control endpoints in a constant-time (`subtle::ConstantTimeEq`)
/// `Authorization: Bearer <token>` authentication middleware layer for TCP listeners, while
/// mounting `/v1/webhooks/{forge}` outside Bearer auth so forge HMAC / token headers authenticate
/// webhook deliveries directly.
pub fn build_authenticated_control_router(
    state: Arc<ControlState>,
    expected_token: String,
) -> Router {
    build_authenticated_control_router_with_webhook_env(state, expected_token, None)
}

/// Constant-time Bearer token check over fixed-size SHA-256 digests so neither token prefix nor
/// token length leaks through response timing.
pub fn verify_bearer_header(headers: &HeaderMap, expected_sha256: &[u8; 32]) -> bool {
    let Some(raw_val) = headers.get(header::AUTHORIZATION) else {
        return false;
    };
    let Ok(raw_str) = raw_val.to_str() else {
        return false;
    };
    let Some(token) = raw_str.strip_prefix("Bearer ") else {
        return false;
    };
    let token = token.trim();
    if token.is_empty() {
        return false;
    }
    let candidate_digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    bool::from(candidate_digest.ct_eq(expected_sha256))
}

pub struct ControlPlaneHandles {
    pub unix_socket_path: PathBuf,
    pub tcp_addr: Option<SocketAddr>,
    pub tasks: Vec<JoinHandle<Result<()>>>,
}

/// Binds the Unix control socket (`0600`, inside a `0700` parent directory, after removing any
/// stale socket file) and optional Bearer-authenticated TCP listener, serving until `shutdown`.
pub async fn serve_control_plane(
    daemon_cfg: &DaemonConfig,
    state: Arc<ControlState>,
    shutdown: CancellationToken,
) -> Result<ControlPlaneHandles> {
    let unix_socket_path = expand_path(&daemon_cfg.control_unix_socket);
    prepare_unix_socket_path(&unix_socket_path)?;

    let unix_listener = UnixListener::bind(&unix_socket_path).with_context(|| {
        format!(
            "failed binding control Unix socket at {}",
            unix_socket_path.display()
        )
    })?;
    set_unix_socket_0600(&unix_socket_path)?;

    info!(
        socket = %unix_socket_path.display(),
        "Control plane listening on Unix socket (0600)"
    );

    let mut tasks = Vec::with_capacity(2);
    let unix_router = build_control_router_with_webhook_env(
        Arc::clone(&state),
        daemon_cfg.webhook_secret_env.clone(),
    );
    let unix_shutdown = shutdown.clone();
    tasks.push(tokio::spawn(async move {
        axum::serve(unix_listener, unix_router)
            .with_graceful_shutdown(unix_shutdown.cancelled_owned())
            .await
            .context("Unix control server exited with error")
    }));

    let mut tcp_addr = None;
    if let Some(raw_bind) = daemon_cfg
        .control_tcp_bind
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let requested_addr: SocketAddr = raw_bind
            .parse()
            .with_context(|| format!("invalid daemon.control_tcp_bind '{raw_bind}'"))?;

        let configured_token_env = daemon_cfg
            .control_bearer_token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let resolved_token = configured_token_env.and_then(|env_name| {
            std::env::var(env_name)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        });

        if !requested_addr.ip().is_loopback() && resolved_token.is_none() {
            let env_hint = configured_token_env.unwrap_or("<unset control_bearer_token_env>");
            bail!(
                "refusing to bind non-loopback control_tcp_bind '{requested_addr}' without a non-empty Bearer token in '{env_hint}'"
            );
        }

        let tcp_router = match resolved_token {
            Some(tok) => build_authenticated_control_router_with_webhook_env(
                state,
                tok,
                daemon_cfg.webhook_secret_env.clone(),
            ),
            None => {
                if let Some(env_name) = configured_token_env {
                    warn!(
                        bind = %requested_addr,
                        token_env = %env_name,
                        "Loopback TCP control listener running without Bearer auth because token env var is unset"
                    );
                }
                build_control_router_with_webhook_env(
                    state,
                    daemon_cfg.webhook_secret_env.clone(),
                )
            }
        };

        let tcp_listener = TcpListener::bind(requested_addr)
            .await
            .with_context(|| format!("failed binding control TCP listener on {requested_addr}"))?;
        let bound_addr = tcp_listener.local_addr()?;
        tcp_addr = Some(bound_addr);

        info!(addr = %bound_addr, "Control plane listening on TCP");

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

fn prepare_unix_socket_path(sock_path: &FsPath) -> Result<()> {
    if let Some(parent) = sock_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).with_context(|| {
            format!(
                "failed creating parent directory for Unix socket {}",
                sock_path.display()
            )
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))
                .with_context(|| format!("failed chmod 0700 on {}", parent.display()))?;
        }
    }
    if sock_path.exists() {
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
    let (active_primary_hearths, active_ephemeral_hearths) = state.hearth.active_counts();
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
        active_primary_hearths,
        active_ephemeral_hearths,
        running_runs,
        agents,
    }))
}

async fn handle_post_event(
    State(state): State<Arc<ControlState>>,
    Json(req): Json<PostEventRequest>,
) -> Result<(StatusCode, Json<PostEventResponse>), ApiError> {
    let resp = state
        .ingress
        .ingest_event(req)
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
) -> Result<Json<ListRunsResponse>, ApiError> {
    let resp = state.store.list_runs(&query).await?;
    Ok(Json(resp))
}

async fn handle_get_run(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<RunDetailResponse>, ApiError> {
    let run = state
        .store
        .get_run_summary(&id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("run '{id}' not found")))?;

    let cache_hit_ratio = if run.prompt_tokens > 0 {
        (run.cached_tokens as f64 / run.prompt_tokens as f64).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let pending_approvals = state.store.list_pending_approvals(Some(&id)).await?;

    Ok(Json(RunDetailResponse {
        run,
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

async fn handle_decide_approval(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    Json(req): Json<ApprovalDecisionRequest>,
) -> Result<Json<ApprovalDecisionResponse>, ApiError> {
    let decided_by = if req.decided_by.trim().is_empty() {
        "cli"
    } else {
        req.decided_by.trim()
    };
    let resp = state
        .store
        .record_approval_decision(&id, req.decision, decided_by, req.note.as_deref())
        .await?;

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
        .get("x-hob-plugin-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ApiError::BadRequest("missing required 'X-Hob-Plugin-Id' header".to_string())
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
        .get("x-hob-plugin-token")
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
                "missing 'X-Hob-Plugin-Token' header".to_string(),
            ));
        };
        let expected_hash: [u8; 32] = Sha256::digest(expected_tok.as_bytes()).into();
        let candidate_hash: [u8; 32] = Sha256::digest(candidate.as_bytes()).into();
        if !bool::from(candidate_hash.ct_eq(&expected_hash)) {
            return Err(ApiError::Unauthorized(
                "invalid 'X-Hob-Plugin-Token' header".to_string(),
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
