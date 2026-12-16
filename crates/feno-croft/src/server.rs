use crate::{
    CroftError, CroftResult,
    endpoint::{BoundListener, BoxedStream, Endpoint},
    tools::{CroftContext, guest_tools_list},
    truncate::persist_and_truncate,
};
use feno_protocol::{
    CancelledNotificationParams, DEFAULT_TOOLS_TTL_MS, FENO_ACP_EXEC_METHOD, FenoAcpExecRequest,
    FenoAcpExecResponse, JSONRPC_INTERNAL_ERROR, JSONRPC_INVALID_PARAMS, JSONRPC_INVALID_REQUEST,
    JSONRPC_METHOD_NOT_FOUND, JSONRPC_PARSE_ERROR, JSONRPC_REQUEST_CANCELLED, JsonRpcId,
    JsonRpcRequest, JsonRpcResponse, PingResult, ToolCallParams, ToolCallResult, ToolsListResult,
};
use serde::Serialize;
use serde_json::{Value, json};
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
    sync::{Mutex as AsyncMutex, mpsc},
};
use tokio_util::sync::CancellationToken;

const TOOL_OUTPUT_QUEUE: usize = 16;

pub(crate) struct ToolOutput {
    pub stream: &'static str,
    pub text: String,
}

#[derive(Debug, Clone)]
pub struct CroftConfig {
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

pub struct CroftServer {
    ctx: Arc<CroftContext>,
    in_flight: Arc<InFlightRegistry>,
}

impl CroftServer {
    pub fn new(config: CroftConfig) -> CroftResult<Arc<Self>> {
        if !config.workspace_dir.exists() {
            std::fs::create_dir_all(&config.workspace_dir)?;
        }
        if !config.artifact_dir.exists() {
            std::fs::create_dir_all(&config.artifact_dir)?;
        }
        let ctx = Arc::new(CroftContext::new(
            config.workspace_dir,
            config.artifact_dir,
        )?);
        Ok(Arc::new(Self {
            ctx,
            in_flight: Arc::new(InFlightRegistry::default()),
        }))
    }

    pub fn context(&self) -> &Arc<CroftContext> {
        &self.ctx
    }

    pub async fn bind_and_serve(
        self: Arc<Self>,
        endpoint: &Endpoint,
        shutdown: CancellationToken,
    ) -> CroftResult<()> {
        let listener = BoundListener::bind(endpoint).await?;
        self.serve_listener(listener, shutdown).await
    }

    pub async fn serve_listener(
        self: Arc<Self>,
        listener: BoundListener,
        shutdown: CancellationToken,
    ) -> CroftResult<()> {
        tracing::info!(
            endpoint = %listener.resolved_endpoint(),
            workspace = %self.ctx.workspace_dir().display(),
            artifact_dir = %self.ctx.artifact_dir().display(),
            "feno-croft stateless MCP server listening"
        );

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    tracing::info!("shutting down feno-croft RPC server");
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
    ) -> CroftResult<()> {
        let (reader_half, writer_half) = tokio::io::split(stream);
        let writer = Arc::new(AsyncMutex::new(writer_half));
        let mut reader = BufReader::new(reader_half);
        let mut line = String::new();
        let mut conn_requests: Vec<Arc<ActiveRequest>> = Vec::new();

        loop {
            line.clear();
            let n = tokio::select! {
                _ = shutdown.cancelled() => break,
                res = reader.read_line(&mut line) => res?,
            };

            if n == 0 {
                break;
            }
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
                    write_frame(&writer, &resp).await?;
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
                        write_frame(&writer, &resp).await?;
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
                    write_frame(&writer, &resp).await?;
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

            // Dedicated stream-upgrade method for sandboxed ACP stdio tunneling.
            if req.method == FENO_ACP_EXEC_METHOD {
                return self
                    .upgrade_to_acp_stdio(id, req.params, reader, writer, shutdown)
                    .await;
            }

            let (active, guard) = self.in_flight.register(id.clone());
            conn_requests.push(Arc::clone(&active));

            let srv = Arc::clone(&self);
            let writer_clone = Arc::clone(&writer);
            tokio::spawn(async move {
                let _in_flight_guard = guard;
                let wants_output = req.method == "tools/call"
                    && req.params["name"].as_str() == Some("shell.exec")
                    && req.params["_meta"]["feno/toolOutput"].as_bool() == Some(true);
                let (output_tx, output_rx) = wants_output
                    .then(|| mpsc::channel(TOOL_OUTPUT_QUEUE))
                    .unzip();
                let (resp, ()) = tokio::join!(
                    srv.handle_request(id.clone(), req.method, req.params, active, output_tx),
                    forward_tool_output(&writer_clone, &id, output_rx),
                );
                if let Err(err) = write_frame(&writer_clone, &resp).await {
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
        output: Option<mpsc::Sender<ToolOutput>>,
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
                    .dispatch_tool_with_output(
                        &call_params.name,
                        &call_params.arguments,
                        &active,
                        output,
                    )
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
                    Err(CroftError::Cancelled) => {
                        JsonRpcResponse::err(id, JSONRPC_REQUEST_CANCELLED, "request cancelled")
                    }
                    Err(CroftError::InvalidArguments(msg)) => {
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

    async fn upgrade_to_acp_stdio(
        &self,
        id: JsonRpcId,
        params: Value,
        mut reader: BufReader<tokio::io::ReadHalf<BoxedStream>>,
        writer: Arc<AsyncMutex<tokio::io::WriteHalf<BoxedStream>>>,
        shutdown: CancellationToken,
    ) -> CroftResult<()> {
        let req: FenoAcpExecRequest = match serde_json::from_value(params) {
            Ok(parsed) => parsed,
            Err(err) => {
                let resp = JsonRpcResponse::err(
                    id,
                    JSONRPC_INVALID_PARAMS,
                    format!("invalid {FENO_ACP_EXEC_METHOD} params: {err}"),
                );
                let _ = write_frame(&writer, &resp).await;
                return Ok(());
            }
        };

        let command = req.command.trim();
        if command.is_empty() || command.contains('\0') {
            let resp = JsonRpcResponse::err(
                id,
                JSONRPC_INVALID_PARAMS,
                "feno/acp_exec command cannot be empty",
            );
            let _ = write_frame(&writer, &resp).await;
            return Ok(());
        }

        let cwd_path = {
            let trimmed = req.cwd.trim();
            if trimmed.is_empty() || trimmed == "/workspace" || trimmed == "." {
                self.ctx.workspace_dir().to_path_buf()
            } else {
                let candidate = if PathBuf::from(trimmed).is_absolute() {
                    PathBuf::from(trimmed)
                } else {
                    self.ctx.workspace_dir().join(trimmed)
                };
                match std::fs::canonicalize(&candidate) {
                    Ok(canon) if canon.starts_with(self.ctx.workspace_dir()) => canon,
                    _ => {
                        let resp = JsonRpcResponse::err(
                            id,
                            JSONRPC_INVALID_PARAMS,
                            format!("feno/acp_exec cwd '{}' escapes workspace", req.cwd),
                        );
                        let _ = write_frame(&writer, &resp).await;
                        return Ok(());
                    }
                }
            }
        };

        let mut cmd = tokio::process::Command::new(command);
        cmd.args(&req.args)
            .current_dir(&cwd_path)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .process_group(0);

        for (k, v) in &req.env {
            cmd.env(k, v);
        }

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                let resp = JsonRpcResponse::err(
                    id,
                    JSONRPC_INTERNAL_ERROR,
                    format!("failed spawning ACP command '{command}' inside croft: {err}"),
                );
                let _ = write_frame(&writer, &resp).await;
                return Ok(());
            }
        };

        let pid = child.id();
        let pgid = pid.unwrap_or(0) as libc::pid_t;
        let Some(mut child_stdin) = child.stdin.take() else {
            let _ = crate::tools::shell::terminate_pgid_and_reap(&mut child, pgid).await;
            return Ok(());
        };
        let Some(mut child_stdout) = child.stdout.take() else {
            let _ = crate::tools::shell::terminate_pgid_and_reap(&mut child, pgid).await;
            return Ok(());
        };
        let child_stderr = child.stderr.take();

        let ack = JsonRpcResponse::ok(id, &FenoAcpExecResponse { ok: true, pid });
        write_frame(&writer, &ack).await?;

        let stderr_task = child_stderr.map(|stderr| {
            let cmd_label = command.to_string();
            tokio::spawn(async move {
                let mut err_lines = BufReader::new(stderr).lines();
                while let Ok(Some(err_line)) = err_lines.next_line().await {
                    tracing::debug!(acp_command = %cmd_label, line = %err_line, "croft ACP stderr");
                }
            })
        });

        let mut writer_guard = writer.lock().await;
        let to_child = async {
            let res = tokio::io::copy(&mut reader, &mut child_stdin).await;
            let _ = child_stdin.shutdown().await;
            res
        };
        let from_child = async {
            let res = tokio::io::copy(&mut child_stdout, &mut *writer_guard).await;
            let _ = writer_guard.flush().await;
            res
        };

        tokio::select! {
            _ = shutdown.cancelled() => {
                tracing::debug!(acp_command = %command, "shutting down croft ACP tunnel");
            }
            _ = to_child => {}
            _ = from_child => {}
        }

        let _ = crate::tools::shell::terminate_pgid_and_reap(&mut child, pgid).await;
        if let Some(handle) = stderr_task {
            let _ = tokio::time::timeout(Duration::from_millis(200), handle).await;
        }
        Ok(())
    }
}

fn extract_id_fallback(val: &Value) -> Option<JsonRpcId> {
    val.get("id")
        .and_then(|raw_id| serde_json::from_value::<JsonRpcId>(raw_id.clone()).ok())
}

async fn forward_tool_output<W: AsyncWriteExt + Unpin>(
    writer: &Arc<AsyncMutex<W>>,
    id: &JsonRpcId,
    output: Option<mpsc::Receiver<ToolOutput>>,
) {
    let Some(mut output) = output else {
        return;
    };
    while let Some(chunk) = output.recv().await {
        let notification = json!({
            "jsonrpc": "2.0",
            "method": "notifications/feno.tool_output",
            "params": {
                "requestId": id,
                "stream": chunk.stream,
                "text": chunk.text,
            },
        });
        if let Err(err) = write_frame(writer, &notification).await {
            tracing::debug!(error = %err, "failed writing tool output notification");
            break;
        }
    }
}

async fn write_frame<W: AsyncWriteExt + Unpin>(
    writer: &Arc<AsyncMutex<W>>,
    frame: &impl Serialize,
) -> std::io::Result<()> {
    let mut encoded = serde_json::to_string(frame).expect("JSON-RPC frame serializable");
    encoded.push('\n');
    let mut guard = writer.lock().await;
    guard.write_all(encoded.as_bytes()).await?;
    guard.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn foreground_output_is_opt_in_and_arrives_before_shell_exit() {
        let dir = tempfile::tempdir().unwrap();
        let server = CroftServer::new(CroftConfig {
            workspace_dir: dir.path().to_owned(),
            artifact_dir: dir.path().join("artifacts"),
        })
        .unwrap();
        let (client, guest) = tokio::io::duplex(4096);
        let server_task =
            tokio::spawn(server.serve_stream(Box::new(guest), CancellationToken::new()));
        let (reader, mut writer) = tokio::io::split(client);
        let mut lines = BufReader::new(reader).lines();

        let id = JsonRpcId::Number(1);
        let mut request = JsonRpcRequest::new_tools_call(
            id.clone(),
            "shell.exec",
            json!({
                "command": "printf out; printf err >&2; while [ ! -f release ]; do sleep 0.01; done",
                "timeout_ms": 5000,
            }),
            Some("stream".into()),
        );
        request.params["_meta"]["feno/toolOutput"] = json!(true);
        let mut frame = serde_json::to_vec(&request).unwrap();
        frame.push(b'\n');
        writer.write_all(&frame).await.unwrap();

        let mut stdout = String::new();
        let mut stderr = String::new();
        tokio::time::timeout(Duration::from_secs(3), async {
            while stdout.len() < 3 || stderr.len() < 3 {
                let raw: Value =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                assert!(raw.get("id").is_none());
                assert_eq!(raw["method"], "notifications/feno.tool_output");
                assert_eq!(raw["params"]["requestId"], json!(id));
                let text = raw["params"]["text"].as_str().unwrap();
                match raw["params"]["stream"].as_str() {
                    Some("stdout") => stdout.push_str(text),
                    Some("stderr") => stderr.push_str(text),
                    other => panic!("unexpected stream: {other:?}"),
                }
            }
        })
        .await
        .expect("both pipes stream while the process is waiting");
        assert_eq!(stdout, "out");
        assert_eq!(stderr, "err");
        tokio::fs::write(dir.path().join("release"), b"")
            .await
            .unwrap();

        let result = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let streamed: JsonRpcResponse = serde_json::from_str(&result).unwrap();
        let streamed: ToolCallResult = serde_json::from_value(streamed.result.unwrap()).unwrap();
        assert_eq!(streamed.combined_text(), "out\n[stderr]\nerr");

        let request = JsonRpcRequest::new_tools_call(
            JsonRpcId::Number(2),
            "shell.exec",
            json!({
                "command": "printf out; printf err >&2",
                "feno/toolOutput": true,
            }),
            Some("stream".into()),
        );
        let mut frame = serde_json::to_vec(&request).unwrap();
        frame.push(b'\n');
        writer.write_all(&frame).await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let unstreamed: JsonRpcResponse = serde_json::from_str(&result).unwrap();
        assert_eq!(unstreamed.id, JsonRpcId::Number(2));
        let unstreamed: ToolCallResult =
            serde_json::from_value(unstreamed.result.unwrap()).unwrap();
        assert_eq!(streamed, unstreamed);
        writer.shutdown().await.unwrap();
        server_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn acp_exec_upgrades_stream_to_bidirectional_stdio_tunnel() {
        let dir = tempfile::tempdir().unwrap();
        let server = CroftServer::new(CroftConfig {
            workspace_dir: dir.path().to_owned(),
            artifact_dir: dir.path().join("artifacts"),
        })
        .unwrap();
        let (client, peer) = tokio::io::duplex(4096);
        let shutdown = CancellationToken::new();
        let server_task = tokio::spawn(server.serve_stream(Box::new(peer), shutdown.clone()));

        let (reader, mut writer) = tokio::io::split(client);
        let mut lines = BufReader::new(reader).lines();

        let req = json!({
            "jsonrpc": "2.0",
            "id": "acp-1",
            "method": FENO_ACP_EXEC_METHOD,
            "params": {
                "command": "cat",
                "args": [],
                "env": { "FENO_TEST_VAR": "ok" },
                "cwd": "/workspace"
            }
        });
        let mut frame = serde_json::to_vec(&req).unwrap();
        frame.push(b'\n');
        writer.write_all(&frame).await.unwrap();
        writer.flush().await.unwrap();

        let ack_line = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let ack: JsonRpcResponse = serde_json::from_str(&ack_line).unwrap();
        let ack_body: FenoAcpExecResponse = serde_json::from_value(ack.result.unwrap()).unwrap();
        assert!(ack_body.ok);
        assert!(ack_body.pid.is_some());

        let acp_line = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#;
        writer
            .write_all(format!("{acp_line}\n").as_bytes())
            .await
            .unwrap();
        writer.flush().await.unwrap();

        let echoed = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(echoed, acp_line);

        writer.shutdown().await.unwrap();
        server_task.await.unwrap().unwrap();
    }
}
