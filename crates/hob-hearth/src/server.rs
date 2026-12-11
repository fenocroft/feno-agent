use crate::{
    HearthError, HearthResult,
    endpoint::{BoundListener, BoxedStream, Endpoint},
    tools::{HearthContext, guest_tools_list},
    truncate::persist_and_truncate,
};
use hob_protocol::{
    CancelledNotificationParams, DEFAULT_TOOLS_TTL_MS, JSONRPC_INTERNAL_ERROR,
    JSONRPC_INVALID_PARAMS, JSONRPC_INVALID_REQUEST, JSONRPC_METHOD_NOT_FOUND, JSONRPC_PARSE_ERROR,
    JSONRPC_REQUEST_CANCELLED, JsonRpcId, JsonRpcRequest, JsonRpcResponse, PingResult,
    ToolCallParams, ToolCallResult, ToolsListResult,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::Mutex as AsyncMutex,
};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub struct HearthConfig {
    pub workspace_dir: PathBuf,
    pub artifact_dir: PathBuf,
}

/// Tracks cancellation and active OS process group ID for a single in-flight JSON-RPC request.
pub struct ActiveRequest {
    pub cancel: CancellationToken,
    pgid: Mutex<Option<libc::pid_t>>,
}

impl Default for ActiveRequest {
    fn default() -> Self {
        Self::new()
    }
}

impl ActiveRequest {
    pub fn new() -> Self {
        Self {
            cancel: CancellationToken::new(),
            pgid: Mutex::new(None),
        }
    }

    pub fn register_pgid(&self, pgid: libc::pid_t) {
        {
            let mut guard = self.pgid.lock().expect("pgid mutex poisoned");
            *guard = Some(pgid);
        }
        if self.cancel.is_cancelled() && pgid > 0 {
            unsafe {
                let _ = libc::kill(-pgid, libc::SIGTERM);
            }
        }
    }

    pub fn clear_pgid(&self) {
        let mut guard = self.pgid.lock().expect("pgid mutex poisoned");
        *guard = None;
    }

    pub fn current_pgid(&self) -> Option<libc::pid_t> {
        *self.pgid.lock().expect("pgid mutex poisoned")
    }

    pub fn trigger_cancel(self: &Arc<Self>) {
        self.cancel.cancel();
        if let Some(pgid) = self.current_pgid()
            && pgid > 0
        {
            unsafe {
                let _ = libc::kill(-pgid, libc::SIGTERM);
            }
            let req = Arc::clone(self);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                if let Some(still_alive_pgid) = req.current_pgid()
                    && still_alive_pgid == pgid
                {
                    unsafe {
                        let _ = libc::kill(-still_alive_pgid, libc::SIGKILL);
                    }
                }
            });
        }
    }
}

type InFlightMap = HashMap<JsonRpcId, Vec<(u64, Arc<ActiveRequest>)>>;

#[derive(Default)]
struct InFlightRegistry {
    next_token: AtomicU64,
    entries: Mutex<InFlightMap>,
}

impl InFlightRegistry {
    fn register(self: &Arc<Self>, id: JsonRpcId) -> (Arc<ActiveRequest>, InFlightGuard) {
        let seq = self.next_token.fetch_add(1, Ordering::Relaxed);
        let active = Arc::new(ActiveRequest::new());
        {
            let mut map = self.entries.lock().expect("in-flight mutex poisoned");
            map.entry(id.clone())
                .or_default()
                .push((seq, Arc::clone(&active)));
        }
        (
            active,
            InFlightGuard {
                registry: Arc::clone(self),
                id,
                seq,
            },
        )
    }

    fn cancel(&self, id: &JsonRpcId) -> usize {
        let targets: Vec<Arc<ActiveRequest>> = {
            let map = self.entries.lock().expect("in-flight mutex poisoned");
            map.get(id)
                .map(|list| list.iter().map(|(_, req)| Arc::clone(req)).collect())
                .unwrap_or_default()
        };
        let count = targets.len();
        for req in targets {
            req.trigger_cancel();
        }
        count
    }

    fn remove(&self, id: &JsonRpcId, seq: u64) {
        let mut map = self.entries.lock().expect("in-flight mutex poisoned");
        if let Some(list) = map.get_mut(id) {
            list.retain(|(entry_seq, _)| *entry_seq != seq);
            if list.is_empty() {
                map.remove(id);
            }
        }
    }
}

struct InFlightGuard {
    registry: Arc<InFlightRegistry>,
    id: JsonRpcId,
    seq: u64,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.registry.remove(&self.id, self.seq);
    }
}

pub struct HearthServer {
    ctx: Arc<HearthContext>,
    in_flight: Arc<InFlightRegistry>,
}

impl HearthServer {
    pub fn new(config: HearthConfig) -> HearthResult<Arc<Self>> {
        if !config.workspace_dir.exists() {
            std::fs::create_dir_all(&config.workspace_dir)?;
        }
        if !config.artifact_dir.exists() {
            std::fs::create_dir_all(&config.artifact_dir)?;
        }
        let ctx = Arc::new(HearthContext::new(
            config.workspace_dir,
            config.artifact_dir,
        )?);
        Ok(Arc::new(Self {
            ctx,
            in_flight: Arc::new(InFlightRegistry::default()),
        }))
    }

    pub fn context(&self) -> &Arc<HearthContext> {
        &self.ctx
    }

    pub async fn bind_and_serve(
        self: Arc<Self>,
        endpoint: &Endpoint,
        shutdown: CancellationToken,
    ) -> HearthResult<()> {
        let listener = BoundListener::bind(endpoint).await?;
        self.serve_listener(listener, shutdown).await
    }

    pub async fn serve_listener(
        self: Arc<Self>,
        listener: BoundListener,
        shutdown: CancellationToken,
    ) -> HearthResult<()> {
        tracing::info!(
            endpoint = %listener.resolved_endpoint(),
            workspace = %self.ctx.workspace_dir().display(),
            artifact_dir = %self.ctx.artifact_dir().display(),
            "hob-hearth stateless MCP server listening"
        );

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    tracing::info!("shutting down hob-hearth RPC server");
                    break;
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok(stream) => {
                            let srv = Arc::clone(&self);
                            let conn_shutdown = shutdown.clone();
                            tokio::spawn(async move {
                                if let Err(err) = srv.serve_stream(stream, conn_shutdown).await {
                                    tracing::debug!(error = %err, "RPC client connection ended with error");
                                }
                            });
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "failed to accept RPC client connection");
                        }
                    }
                }
            }
        }

        self.ctx.shutdown_all_bg().await;
        Ok(())
    }

    pub async fn serve_stream(
        self: Arc<Self>,
        stream: BoxedStream,
        shutdown: CancellationToken,
    ) -> HearthResult<()> {
        let (reader_half, writer_half) = tokio::io::split(stream);
        let writer = Arc::new(AsyncMutex::new(writer_half));
        let mut lines = BufReader::new(reader_half).lines();
        let mut conn_requests: Vec<Arc<ActiveRequest>> = Vec::new();

        loop {
            let next_line = tokio::select! {
                _ = shutdown.cancelled() => break,
                res = lines.next_line() => res?,
            };

            let Some(line) = next_line else {
                break;
            };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }

            // Prune already-completed request handles from connection vec.
            conn_requests.retain(|r| Arc::strong_count(r) > 1);

            let parsed_val: Value = match serde_json::from_str(trimmed) {
                Ok(v) => v,
                Err(err) => {
                    let resp = JsonRpcResponse::err(
                        JsonRpcId::String(String::new()),
                        JSONRPC_PARSE_ERROR,
                        format!("invalid JSON frame: {err}"),
                    );
                    write_response(&writer, &resp).await?;
                    continue;
                }
            };

            let fallback_id = extract_id_fallback(&parsed_val);
            let req: JsonRpcRequest = match serde_json::from_value(parsed_val) {
                Ok(r) => r,
                Err(err) => {
                    if let Some(id) = fallback_id {
                        let resp = JsonRpcResponse::err(
                            id,
                            JSONRPC_INVALID_REQUEST,
                            format!("malformed JSON-RPC request: {err}"),
                        );
                        write_response(&writer, &resp).await?;
                    }
                    continue;
                }
            };

            if req.jsonrpc != "2.0" {
                if let Some(id) = req.id {
                    let resp = JsonRpcResponse::err(
                        id,
                        JSONRPC_INVALID_REQUEST,
                        "unsupported jsonrpc version; expected '2.0'",
                    );
                    write_response(&writer, &resp).await?;
                }
                continue;
            }

            // Handle notifications (`id == None` or `notifications/cancelled`).
            if req.id.is_none() || req.method == "notifications/cancelled" {
                if req.method == "notifications/cancelled" {
                    match serde_json::from_value::<CancelledNotificationParams>(req.params) {
                        Ok(cancel_params) => {
                            let cancelled = self.in_flight.cancel(&cancel_params.request_id);
                            tracing::info!(
                                request_id = %cancel_params.request_id,
                                reason = ?cancel_params.reason,
                                matched = cancelled,
                                "processed notifications/cancelled"
                            );
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "invalid notifications/cancelled params");
                        }
                    }
                }
                continue;
            }

            let id = req.id.clone().expect("checked is_some");
            let (active, guard) = self.in_flight.register(id.clone());
            conn_requests.push(Arc::clone(&active));

            let srv = Arc::clone(&self);
            let writer_clone = Arc::clone(&writer);
            tokio::spawn(async move {
                let _in_flight_guard = guard;
                let resp = srv.handle_request(id, req.method, req.params, active).await;
                if let Err(err) = write_response(&writer_clone, &resp).await {
                    tracing::debug!(error = %err, "failed writing JSON-RPC response frame");
                }
            });
        }

        // Cancel any still-running foreground requests associated with a disconnected stream.
        for active in conn_requests {
            if Arc::strong_count(&active) > 1 {
                active.trigger_cancel();
            }
        }

        Ok(())
    }

    async fn handle_request(
        &self,
        id: JsonRpcId,
        method: String,
        params: Value,
        active: Arc<ActiveRequest>,
    ) -> JsonRpcResponse {
        match method.as_str() {
            "ping" => JsonRpcResponse::ok(id, &PingResult { ok: true }),
            "tools/list" => {
                let result = ToolsListResult {
                    tools: guest_tools_list(),
                    ttl_ms: DEFAULT_TOOLS_TTL_MS,
                };
                JsonRpcResponse::ok(id, &result)
            }
            "tools/call" => {
                let call_params: ToolCallParams = match serde_json::from_value(params) {
                    Ok(p) => p,
                    Err(err) => {
                        return JsonRpcResponse::err(
                            id,
                            JSONRPC_INVALID_PARAMS,
                            format!("invalid tools/call params: {err}"),
                        );
                    }
                };

                if active.cancel.is_cancelled() {
                    return JsonRpcResponse::err(
                        id,
                        JSONRPC_REQUEST_CANCELLED,
                        "request cancelled before execution",
                    );
                }

                match self
                    .ctx
                    .dispatch_tool(&call_params.name, &call_params.arguments, &active)
                    .await
                {
                    Ok(outcome) => {
                        if active.cancel.is_cancelled() {
                            return JsonRpcResponse::err(
                                id,
                                JSONRPC_REQUEST_CANCELLED,
                                "request cancelled",
                            );
                        }
                        match persist_and_truncate(
                            self.ctx.artifact_dir(),
                            call_params.call_id.as_deref(),
                            &outcome.raw_text,
                            outcome.read_source_path.as_deref(),
                        )
                        .await
                        {
                            Ok(truncated) => {
                                let artifact_str =
                                    Some(truncated.artifact_path.to_string_lossy().into_owned());
                                let res = if outcome.is_error {
                                    ToolCallResult::err_text(truncated.text, artifact_str)
                                } else {
                                    ToolCallResult::ok_text(truncated.text, artifact_str)
                                };
                                JsonRpcResponse::ok(id, &res)
                            }
                            Err(err) => JsonRpcResponse::err(
                                id,
                                JSONRPC_INTERNAL_ERROR,
                                format!("failed writing tool artifact log: {err}"),
                            ),
                        }
                    }
                    Err(HearthError::Cancelled) => {
                        JsonRpcResponse::err(id, JSONRPC_REQUEST_CANCELLED, "request cancelled")
                    }
                    Err(HearthError::InvalidArguments(msg)) => {
                        JsonRpcResponse::err(id, JSONRPC_INVALID_PARAMS, msg)
                    }
                    Err(err) => {
                        let raw_err = err.to_string();
                        let artifact_str = persist_and_truncate(
                            self.ctx.artifact_dir(),
                            call_params.call_id.as_deref(),
                            &raw_err,
                            None,
                        )
                        .await
                        .ok()
                        .map(|t| t.artifact_path.to_string_lossy().into_owned());

                        let res = ToolCallResult::err_text(raw_err, artifact_str);
                        JsonRpcResponse::ok(id, &res)
                    }
                }
            }
            other => JsonRpcResponse::err(
                id,
                JSONRPC_METHOD_NOT_FOUND,
                format!("unknown method '{other}'"),
            ),
        }
    }
}

fn extract_id_fallback(val: &Value) -> Option<JsonRpcId> {
    val.get("id")
        .and_then(|raw_id| serde_json::from_value::<JsonRpcId>(raw_id.clone()).ok())
}

async fn write_response<W: AsyncWriteExt + Unpin>(
    writer: &Arc<AsyncMutex<W>>,
    resp: &JsonRpcResponse,
) -> std::io::Result<()> {
    let mut encoded = serde_json::to_string(resp).expect("JsonRpcResponse serializable");
    encoded.push('\n');
    let mut guard = writer.lock().await;
    guard.write_all(encoded.as_bytes()).await?;
    guard.flush().await
}
