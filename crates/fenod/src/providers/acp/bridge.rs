use crate::{
    PolicyDecision, PolicyEvaluator, ToolCallContext, ToolRouter,
    policy::fire_notify_webhooks,
    store::StateStore,
};
use anyhow::{Context, Result, anyhow, bail};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path as AxumPath, Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{any, post},
};
use feno_protocol::{
    ApprovalItem, RunMode, RunStreamEvent, ToolSpec,
    ui_api::{ApprovalChange, UiSseEvent},
};
use rand::RngCore;
use reqwest::Client;
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    net::{TcpListener, UnixListener},
    sync::{Notify, broadcast},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

/// Maximum incoming request body size accepted by the per-run Host Bridge (16 MiB).
const MAX_BRIDGE_BODY_BYTES: usize = 16 * 1024 * 1024;

/// Configuration for the optional Credential-Injecting Upstream LLM Reverse Proxy (`/upstream/*`).
#[derive(Debug, Clone)]
pub struct UpstreamProxyConfig {
    pub upstream_base_url: String,
    pub auth_header: String,
    pub auth_prefix: String,
    pub real_secret: String,
}

/// Shared execution context for a run's Host Bridge and ACP callbacks.
#[derive(Clone)]
pub struct AcpBridgeContext {
    pub store: StateStore,
    pub tool_router: Arc<dyn ToolRouter>,
    pub policy: Arc<dyn PolicyEvaluator>,
    pub allowed_tools: Vec<ToolSpec>,
    pub agent_id: String,
    pub run_id: String,
    pub mode: RunMode,
    pub repo_id: Option<String>,
    pub readonly_worktree: Option<PathBuf>,
    pub approval_ttl_ms: i64,
    pub notify_webhooks: Vec<String>,
    pub http_client: Client,
    pub event_bus: broadcast::Sender<RunStreamEvent>,
    pub wake_signal: Arc<Notify>,
    pub user_cancel: CancellationToken,
    pub daemon_shutdown: CancellationToken,
}

struct BridgeState {
    token: String,
    ctx: AcpBridgeContext,
    upstream: Option<UpstreamProxyConfig>,
    upstream_http: Client,
}

/// Live per-run Host Bridge server serving `/mcp` (Host MCP Proxy) and optionally `/upstream/*`
/// (Credential-Injecting LLM Reverse Proxy).
pub struct HostBridgeServer {
    pub bearer_token: String,
    /// Loopback TCP address when bound on host (`sandbox = "host"`).
    pub tcp_addr: Option<SocketAddr>,
    /// Unix socket path when bound for a croft (`sandbox = "croft"`).
    pub unix_socket: Option<PathBuf>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl HostBridgeServer {
    pub async fn start_unix(
        socket_path: PathBuf,
        ctx: AcpBridgeContext,
        upstream: Option<UpstreamProxyConfig>,
    ) -> Result<Self> {
        if let Some(parent) = socket_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if socket_path.exists() {
            let _ = std::fs::remove_file(&socket_path);
        }
        let listener = UnixListener::bind(&socket_path).with_context(|| {
            format!(
                "failed binding ACP host bridge unix socket {}",
                socket_path.display()
            )
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600));
        }

        let bearer_token = generate_ephemeral_token();
        let app = build_router(bearer_token.clone(), ctx, upstream)?;
        let cancel = CancellationToken::new();
        let shutdown_tok = cancel.clone();

        let task = tokio::spawn(async move {
            let server = axum::serve(listener, app).with_graceful_shutdown(async move {
                shutdown_tok.cancelled().await;
            });
            if let Err(err) = server.await {
                debug!(error = %err, "ACP host bridge unix server exited");
            }
        });

        Ok(Self {
            bearer_token,
            tcp_addr: None,
            unix_socket: Some(socket_path),
            cancel,
            task,
        })
    }

    pub async fn start_loopback(
        ctx: AcpBridgeContext,
        upstream: Option<UpstreamProxyConfig>,
    ) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .context("failed binding ACP host bridge loopback TCP socket")?;
        let addr = listener.local_addr()?;

        let bearer_token = generate_ephemeral_token();
        let app = build_router(bearer_token.clone(), ctx, upstream)?;
        let cancel = CancellationToken::new();
        let shutdown_tok = cancel.clone();

        let task = tokio::spawn(async move {
            let server = axum::serve(listener, app).with_graceful_shutdown(async move {
                shutdown_tok.cancelled().await;
            });
            if let Err(err) = server.await {
                debug!(error = %err, "ACP host bridge loopback server exited");
            }
        });

        Ok(Self {
            bearer_token,
            tcp_addr: Some(addr),
            unix_socket: None,
            cancel,
            task,
        })
    }

    pub async fn shutdown(self) {
        self.cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), self.task).await;
        if let Some(ref sock) = self.unix_socket {
            let _ = std::fs::remove_file(sock);
        }
    }
}

fn generate_ephemeral_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    format!("feno-acp-{}", hex::encode(bytes))
}

fn build_router(
    token: String,
    ctx: AcpBridgeContext,
    upstream: Option<UpstreamProxyConfig>,
) -> Result<Router> {
    let upstream_http = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(300))
        .build()
        .context("failed building upstream reverse proxy HTTP client")?;

    let state = Arc::new(BridgeState {
        token,
        ctx,
        upstream,
        upstream_http,
    });

    Ok(Router::new()
        .route("/mcp", post(handle_mcp_post))
        .route("/upstream", any(handle_upstream_root))
        .route("/upstream/{*path}", any(handle_upstream_proxy))
        .with_state(state))
}

fn constant_time_eq(a: &str, b: &str) -> bool {
    a.as_bytes().ct_eq(b.as_bytes()).into()
}

fn verify_bearer_token(headers: &HeaderMap, expected: &str) -> bool {
    let Some(val) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some(token) = val.strip_prefix("Bearer ").map(str::trim) else {
        return false;
    };
    constant_time_eq(token, expected)
}

fn verify_upstream_placeholder_token(headers: &HeaderMap, expected: &str) -> bool {
    if verify_bearer_token(headers, expected) {
        return true;
    }
    for header_name in ["x-api-key", "x-goog-api-key", "api-key"] {
        if let Some(val) = headers.get(header_name).and_then(|v| v.to_str().ok())
            && constant_time_eq(val.trim(), expected)
        {
            return true;
        }
    }
    false
}

/// Parks an approval in SQLite, publishes SSE/ChatOps events, and waits until an operator
/// approves/denies it, the run is cancelled, the daemon shuts down, or the approval expires.
pub async fn await_operator_approval(
    ctx: &AcpBridgeContext,
    step_seq: i64,
    tool_use_id: &str,
    tool_name: &str,
    tool_args: &Value,
    risk_summary: &str,
    diff_preview: Option<&str>,
) -> Result<Option<bool>> {
    // Check if already decided (e.g. crash recovery).
    if let Some((dec, _note)) = ctx
        .store
        .get_approval_decision(&ctx.run_id, step_seq, tool_use_id)
        .await?
    {
        match dec.as_str() {
            "APPROVED" => return Ok(Some(true)),
            "DENIED" | "EXPIRED" => return Ok(Some(false)),
            _ => {}
        }
    }

    let approval: ApprovalItem = ctx
        .store
        .park_for_approval(
            &ctx.run_id,
            step_seq,
            tool_use_id,
            tool_name,
            tool_args,
            risk_summary,
            ctx.approval_ttl_ms,
            diff_preview,
        )
        .await?;

    let _ = ctx.event_bus.send(RunStreamEvent::ApprovalRequested {
        approval: approval.clone(),
    });
    let _ = ctx.event_bus.send(RunStreamEvent::StateChanged {
        run_id: ctx.run_id.clone(),
        state: "WAITING_APPROVAL".to_string(),
        updated_at: StateStore::now_ms(),
    });
    let _ = ctx
        .store
        .append_ui_event(
            Some(&ctx.agent_id),
            Some(&ctx.run_id),
            UiSseEvent::ApprovalCreated(ApprovalChange {
                run_id: ctx.run_id.clone(),
                agent_id: ctx.agent_id.clone(),
                approval: approval.clone(),
            }),
        )
        .await;

    if !ctx.notify_webhooks.is_empty() {
        let http = ctx.http_client.clone();
        let webhooks = ctx.notify_webhooks.clone();
        let payload = json!({
            "event": "approval_requested",
            "run_id": ctx.run_id,
            "agent_id": ctx.agent_id,
            "approval": approval,
        });
        tokio::spawn(async move {
            fire_notify_webhooks(&http, &webhooks, &payload).await;
        });
    }

    loop {
        if let Some((dec, _note)) = ctx
            .store
            .get_approval_decision(&ctx.run_id, step_seq, tool_use_id)
            .await?
        {
            match dec.as_str() {
                "APPROVED" | "DENIED" | "EXPIRED" => {
                    let _ = ctx
                        .store
                        .transition_run_state(&ctx.run_id, "RUNNING")
                        .await;
                    let _ = ctx.event_bus.send(RunStreamEvent::StateChanged {
                        run_id: ctx.run_id.clone(),
                        state: "RUNNING".to_string(),
                        updated_at: StateStore::now_ms(),
                    });
                    return Ok(Some(dec == "APPROVED"));
                }
                _ => {}
            }
        }

        if StateStore::now_ms() >= approval.expires_at {
            let _ = ctx.store.expire_stale_approvals().await;
            return Ok(Some(false));
        }

        let notified = ctx.wake_signal.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        tokio::select! {
            biased;
            () = ctx.user_cancel.cancelled() => return Ok(None),
            () = ctx.daemon_shutdown.cancelled() => bail!("daemon shutting down while waiting for ACP approval"),
            () = &mut notified => {}
            () = tokio::time::sleep(Duration::from_millis(250)) => {}
        }
    }
}

async fn handle_mcp_post(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if !verify_bearer_token(&headers, &state.token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "unauthorized" }))).into_response();
    }

    let id = body.get("id").cloned();
    let method = body
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let params = body.get("params").cloned().unwrap_or_else(|| json!({}));

    // JSON-RPC notifications (no id) get 202 Accepted.
    let Some(id_val) = id else {
        return StatusCode::ACCEPTED.into_response();
    };

    let response = match method {
        "initialize" => json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "result": {
                "protocolVersion": "2025-03-26",
                "capabilities": { "tools": { "listChanged": false } },
                "serverInfo": { "name": "fenocroft-host-bridge", "version": env!("CARGO_PKG_VERSION") }
            }
        }),
        "ping" => json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "result": {}
        }),
        "tools/list" => {
            let tools: Vec<Value> = state
                .ctx
                .allowed_tools
                .iter()
                .map(|t| {
                    json!({
                        "name": t.name,
                        "description": t.description,
                        "inputSchema": t.json_schema,
                    })
                })
                .collect();
            json!({
                "jsonrpc": "2.0",
                "id": id_val,
                "result": { "tools": tools }
            })
        }
        "tools/call" => {
            let tool_name = params
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));

            if !state.ctx.allowed_tools.iter().any(|t| t.name == tool_name) {
                json!({
                    "jsonrpc": "2.0",
                    "id": id_val,
                    "result": {
                        "content": [{ "type": "text", "text": format!("POLICY_DENIED: tool '{tool_name}' is not exposed to this run") }],
                        "isError": true
                    }
                })
            } else {
                match execute_bridged_mcp_tool(&state.ctx, &tool_name, &args).await {
                    Ok((text, is_error)) => json!({
                        "jsonrpc": "2.0",
                        "id": id_val,
                        "result": {
                            "content": [{ "type": "text", "text": text }],
                            "isError": is_error
                        }
                    }),
                    Err(err) => json!({
                        "jsonrpc": "2.0",
                        "id": id_val,
                        "result": {
                            "content": [{ "type": "text", "text": format!("TOOL_EXEC_ERROR: {err:#}") }],
                            "isError": true
                        }
                    }),
                }
            }
        }
        other => json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "error": {
                "code": -32601,
                "message": format!("method not found: {other}")
            }
        }),
    };

    (StatusCode::OK, Json(response)).into_response()
}

async fn execute_bridged_mcp_tool(
    ctx: &AcpBridgeContext,
    tool_name: &str,
    args: &Value,
) -> Result<(String, bool)> {
    let (decision, reason) = ctx.policy.evaluate(ctx.mode, tool_name, args);
    let call_id = format!("acp-mcp-{}", ulid::Ulid::new());

    match decision {
        PolicyDecision::Deny => {
            return Ok((format!("POLICY_DENIED: {reason}"), true));
        }
        PolicyDecision::RequireApproval => {
            let step_seq = ctx
                .store
                .load_active_steps(&ctx.run_id)
                .await
                .ok()
                .and_then(|s| s.last().map(|step| step.seq))
                .unwrap_or(0);
            match await_operator_approval(ctx, step_seq, &call_id, tool_name, args, &reason, None)
                .await?
            {
                Some(true) => {}
                Some(false) => {
                    return Ok((format!("APPROVAL_DENIED: operator denied '{tool_name}'"), true));
                }
                None => {
                    return Ok(("CANCELLED: run cancelled while awaiting approval".into(), true));
                }
            }
        }
        PolicyDecision::Autonomous => {}
    }

    let tool_ctx = ToolCallContext {
        agent_id: ctx.agent_id.clone(),
        run_id: ctx.run_id.clone(),
        mode: ctx.mode,
        repo_id: ctx.repo_id.clone(),
        readonly_worktree: ctx.readonly_worktree.clone(),
        call_id,
        cancel: ctx.user_cancel.clone(),
    };

    let output = ctx.tool_router.dispatch(&tool_ctx, tool_name, args).await?;
    Ok((output, false))
}

async fn handle_upstream_root(state: State<Arc<BridgeState>>, req: Request) -> Response {
    proxy_upstream(state.0, String::new(), req).await
}

async fn handle_upstream_proxy(
    state: State<Arc<BridgeState>>,
    AxumPath(tail): AxumPath<String>,
    req: Request,
) -> Response {
    proxy_upstream(state.0, tail, req).await
}

async fn proxy_upstream(state: Arc<BridgeState>, tail: String, req: Request) -> Response {
    let Some(ref upstream) = state.upstream else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "upstream credential proxy is not enabled for this provider" })),
        )
            .into_response();
    };

    if !verify_upstream_placeholder_token(req.headers(), &state.token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "invalid proxy token" })))
            .into_response();
    }

    let method = req.method().clone();
    let query = req
        .uri()
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let base = upstream.upstream_base_url.trim_end_matches('/');
    let target_url = if tail.is_empty() {
        format!("{base}{query}")
    } else {
        format!("{base}/{}{query}", tail.trim_start_matches('/'))
    };

    let incoming_headers = req.headers().clone();
    let body_bytes = match axum::body::to_bytes(req.into_body(), MAX_BRIDGE_BODY_BYTES).await {
        Ok(b) => b,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("failed reading proxy request body: {err}") })),
            )
                .into_response();
        }
    };

    let Ok(req_method) = reqwest::Method::from_bytes(method.as_str().as_bytes()) else {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    };

    let mut out_req = state.upstream_http.request(req_method, &target_url);

    // Forward safe headers, stripping host/hop-by-hop and guest placeholder auth headers.
    let strip_auth_lower = upstream.auth_header.to_ascii_lowercase();
    for (name, value) in &incoming_headers {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "host"
                | "connection"
                | "keep-alive"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailers"
                | "transfer-encoding"
                | "upgrade"
                | "content-length"
                | "authorization"
                | "x-api-key"
                | "x-goog-api-key"
                | "api-key"
        ) || lower == strip_auth_lower
        {
            continue;
        }
        if let Ok(req_name) = reqwest::header::HeaderName::from_bytes(name.as_str().as_bytes())
            && let Ok(req_val) = reqwest::header::HeaderValue::from_bytes(value.as_bytes())
        {
            out_req = out_req.header(req_name, req_val);
        }
    }

    // Inject the real host secret on the host side only (Zero Secrets in the Croft).
    if !upstream.auth_header.trim().is_empty() && !upstream.real_secret.is_empty() {
        let header_val = format!("{}{}", upstream.auth_prefix, upstream.real_secret);
        if let Ok(h_name) =
            reqwest::header::HeaderName::from_bytes(upstream.auth_header.trim().as_bytes())
            && let Ok(h_val) = reqwest::header::HeaderValue::from_str(&header_val)
        {
            out_req = out_req.header(h_name, h_val);
        }
    }

    if !body_bytes.is_empty() {
        out_req = out_req.body(body_bytes);
    }

    let upstream_resp = match out_req.send().await {
        Ok(r) => r,
        Err(err) => {
            warn!(target_url = %target_url, error = %err, "ACP credential proxy upstream request failed");
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": format!("upstream request failed: {err}") })),
            )
                .into_response();
        }
    };

    let status = StatusCode::from_u16(upstream_resp.status().as_u16())
        .unwrap_or(StatusCode::BAD_GATEWAY);
    let mut resp_headers = HeaderMap::new();
    for (name, value) in upstream_resp.headers() {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "connection" | "transfer-encoding" | "keep-alive"
        ) {
            continue;
        }
        if let Ok(h_name) = HeaderName::from_bytes(name.as_str().as_bytes())
            && let Ok(h_val) = HeaderValue::from_bytes(value.as_bytes())
        {
            resp_headers.insert(h_name, h_val);
        }
    }

    let stream = upstream_resp.bytes_stream();
    let body = Body::from_stream(stream);
    let mut resp = Response::new(body);
    *resp.status_mut() = status;
    *resp.headers_mut() = resp_headers;
    resp
}

/// Filters `all_tools` down to host-side tools appropriate for the Host MCP Bridge in `sandbox = "croft"`,
/// or all allowed tools in `sandbox = "host"`.
pub fn select_bridge_tools(all_tools: &[ToolSpec], croft_sandboxed: bool) -> Vec<ToolSpec> {
    if !croft_sandboxed {
        return all_tools.to_vec();
    }
    all_tools
        .iter()
        .filter(|t| {
            !t.name.starts_with("fs.")
                && !t.name.starts_with("search.")
                && !t.name.starts_with("shell.")
        })
        .cloned()
        .collect()
}

/// Normalizes a path returned by an ACP agent relative to the run's workspace root.
pub fn normalize_workspace_relative_path(raw: &Path, workspace_root: &Path) -> Result<String> {
    let raw_str = raw.to_string_lossy();
    let stripped = if let Some(rel) = raw_str.strip_prefix("/workspace/") {
        PathBuf::from(rel)
    } else if raw_str == "/workspace" {
        PathBuf::from(".")
    } else if raw.is_absolute() {
        raw.strip_prefix(workspace_root)
            .map(Path::to_path_buf)
            .map_err(|_| {
                anyhow!(
                    "path '{}' is outside workspace '{}'",
                    raw.display(),
                    workspace_root.display()
                )
            })?
    } else {
        raw.to_path_buf()
    };

    for comp in stripped.components() {
        if matches!(comp, std::path::Component::ParentDir) {
            bail!("path '{}' must not escape workspace via '..'", raw.display());
        }
    }

    Ok(stripped.to_string_lossy().into_owned())
}
