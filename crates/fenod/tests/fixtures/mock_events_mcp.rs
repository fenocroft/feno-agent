//! Mock SEP-3415 (`io.modelcontextprotocol/events`) server supporting both `stdio` OS subprocess
//! transport (via a `rustc`-compiled pure-`std` stdio<->UnixSocket relay process) and Streamable
//! HTTP (`POST /mcp` JSON + `text/event-stream` SSE), including Standard Webhooks challenge &
//! HMAC-SHA256 outbound delivery.

#![allow(dead_code)]

use anyhow::{Context, Result};
use axum::{
    Router,
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use feno_protocol::{
    EventDescriptor, EventOccurrence, EventsActiveNotificationParams, EventsListResult,
    EventsOccurrenceNotificationParams, EventsPollParams, EventsPollResult, EventsStreamParams,
    EventsSubscribeParams, EventsSubscribeResult, EventsUnsubscribeParams, HEADER_MCP_NAME,
    HEADER_MCP_SUBSCRIPTION_ID, JSONRPC_HEADER_MISMATCH, JSONRPC_INVALID_CURSOR,
    MCP_EVENTS_EXTENSION_ID, METHOD_EVENTS_LIST, METHOD_EVENTS_POLL, METHOD_EVENTS_STREAM,
    METHOD_EVENTS_SUBSCRIBE, METHOD_EVENTS_UNSUBSCRIBE, McpPluginConfig, McpPluginTransportKind,
    NOTIFICATION_EVENTS_ACTIVE, NOTIFICATION_EVENTS_EVENT, WebhookOccurrencePayload,
};
use fenod::{control::compute_standard_webhook_signature, store::StateStore};
use reqwest::Client;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Command as StdCommand,
    sync::{
        Arc, Mutex as StdMutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, UnixListener},
    sync::mpsc,
    task::JoinHandle,
};
use tokio_stream::wrappers::ReceiverStream;

const STDIO_RELAY_SOURCE: &str = r#"
use std::{
    env,
    io::{self, Read, Write},
    net::Shutdown,
    os::unix::net::UnixStream,
    process,
    thread,
};

fn main() {
    let sock_path = env::args().nth(1).unwrap_or_else(|| {
        eprintln!("missing unix socket path argument");
        process::exit(2);
    });
    let mut reader_sock = match UnixStream::connect(&sock_path) {
        Ok(s) => s,
        Err(err) => {
            eprintln!("failed connecting to {}: {}", sock_path, err);
            process::exit(1);
        }
    };
    let mut writer_sock = reader_sock.try_clone().expect("clone unix stream");

    let stdin_to_sock = thread::spawn(move || {
        let mut stdin = io::stdin();
        let mut buf = [0_u8; 8192];
        loop {
            match stdin.read(&mut buf) {
                Ok(0) | Err(_) => {
                    let _ = writer_sock.shutdown(Shutdown::Write);
                    break;
                }
                Ok(n) => {
                    if writer_sock.write_all(&buf[..n]).is_err() || writer_sock.flush().is_err() {
                        break;
                    }
                }
            }
        }
    });

    let mut stdout = io::stdout();
    let mut buf = [0_u8; 8192];
    loop {
        match reader_sock.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if stdout.write_all(&buf[..n]).is_err() || stdout.flush().is_err() {
                    break;
                }
            }
        }
    }
    let _ = reader_sock.shutdown(Shutdown::Both);
    drop(stdin_to_sock);
    process::exit(0);
}
"#;

fn stdio_relay_binary() -> &'static Path {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let out_dir = PathBuf::from("/tmp/opencode");
        std::fs::create_dir_all(&out_dir).expect("create /tmp/opencode");
        let pid = std::process::id();
        let src_path = out_dir.join(format!("mock_events_stdio_relay_{pid}.rs"));
        let bin_path = out_dir.join(format!("mock_events_stdio_relay_{pid}"));
        std::fs::write(&src_path, STDIO_RELAY_SOURCE).expect("write stdio relay source");

        let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
        let out = StdCommand::new(rustc)
            .arg("--edition=2024")
            .arg("-O")
            .arg(&src_path)
            .arg("-o")
            .arg(&bin_path)
            .output()
            .expect("invoke rustc for stdio relay");
        assert!(
            out.status.success(),
            "failed compiling stdio relay:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let _ = std::fs::remove_file(&src_path);
        bin_path
    })
}

#[derive(Debug, Clone)]
pub struct RecordedMcpRequest {
    pub transport: &'static str,
    pub method: String,
    pub params: Value,
    pub mcp_name_header: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RegisteredWebhookSub {
    pub subscription_id: String,
    pub event_name: String,
    pub arguments: Value,
    pub endpoint: String,
    pub secret: String,
    pub ttl_ms: u64,
}

struct ActiveStreamHandle {
    id: u64,
    event_name: String,
    frame_tx: mpsc::UnboundedSender<Value>,
    kill_tx: mpsc::UnboundedSender<()>,
}

struct MockInner {
    advertise_events_extension: bool,
    descriptors: StdMutex<Vec<EventDescriptor>>,
    poll_pages: StdMutex<HashMap<String, VecDeque<EventsPollResult>>>,
    reject_cursors_once: StdMutex<HashSet<String>>,
    webhook_ttl_ms: AtomicU64,
    recorded_requests: StdMutex<Vec<RecordedMcpRequest>>,
    recorded_streams: StdMutex<Vec<EventsStreamParams>>,
    active_streams: StdMutex<Vec<ActiveStreamHandle>>,
    active_stdio_kills: StdMutex<Vec<mpsc::UnboundedSender<()>>>,
    webhook_subs: StdMutex<HashMap<String, RegisteredWebhookSub>>,
    subscribe_calls: StdMutex<Vec<EventsSubscribeParams>>,
    unsubscribed_ids: StdMutex<Vec<String>>,
    next_stream_id: AtomicU64,
    next_sub_seq: AtomicU64,
    http_client: Client,
}

#[derive(Clone)]
pub struct MockEventsMcpServer {
    inner: Arc<MockInner>,
    unix_sock_path: PathBuf,
    http_addr: SocketAddr,
    tasks: Arc<StdMutex<Vec<JoinHandle<()>>>>,
}

impl MockEventsMcpServer {
    pub async fn start(dir: &Path, descriptors: Vec<EventDescriptor>) -> Self {
        Self::start_with_extension_flag(dir, descriptors, true).await
    }

    pub async fn start_with_extension_flag(
        dir: &Path,
        descriptors: Vec<EventDescriptor>,
        advertise_events_extension: bool,
    ) -> Self {
        let inner = Arc::new(MockInner {
            advertise_events_extension,
            descriptors: StdMutex::new(descriptors),
            poll_pages: StdMutex::new(HashMap::new()),
            reject_cursors_once: StdMutex::new(HashSet::new()),
            webhook_ttl_ms: AtomicU64::new(3_600_000),
            recorded_requests: StdMutex::new(Vec::new()),
            recorded_streams: StdMutex::new(Vec::new()),
            active_streams: StdMutex::new(Vec::new()),
            active_stdio_kills: StdMutex::new(Vec::new()),
            webhook_subs: StdMutex::new(HashMap::new()),
            subscribe_calls: StdMutex::new(Vec::new()),
            unsubscribed_ids: StdMutex::new(Vec::new()),
            next_stream_id: AtomicU64::new(1),
            next_sub_seq: AtomicU64::new(1),
            http_client: Client::new(),
        });

        let unix_sock_path = dir.join(format!("mock_events_{}.sock", ulid::Ulid::new()));
        let unix_listener = UnixListener::bind(&unix_sock_path).expect("bind mock events unix sock");

        let tcp_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock events HTTP listener");
        let http_addr = tcp_listener.local_addr().unwrap();

        let mut tasks = Vec::with_capacity(2);

        // 1. Spawn Unix socket listener backing `stdio` relay subprocesses
        {
            let inner_unix = Arc::clone(&inner);
            tasks.push(tokio::spawn(async move {
                while let Ok((stream, _)) = unix_listener.accept().await {
                    let inner_conn = Arc::clone(&inner_unix);
                    tokio::spawn(async move {
                        serve_stdio_relay_connection(inner_conn, stream).await;
                    });
                }
            }));
        }

        // 2. Spawn Streamable HTTP listener (`POST /mcp`)
        {
            let app = Router::new()
                .route("/mcp", post(handle_http_mcp))
                .with_state(Arc::clone(&inner));
            tasks.push(tokio::spawn(async move {
                let _ = axum::serve(tcp_listener, app).await;
            }));
        }

        Self {
            inner,
            unix_sock_path,
            http_addr,
            tasks: Arc::new(StdMutex::new(tasks)),
        }
    }

    pub fn stdio_plugin_config(&self) -> McpPluginConfig {
        McpPluginConfig {
            transport: McpPluginTransportKind::Stdio,
            command: Some(stdio_relay_binary().to_string_lossy().into_owned()),
            args: vec![self.unix_sock_path.to_string_lossy().into_owned()],
            env_passthrough: vec![],
            env_from_host: BTreeMap::new(),
            url: None,
            bearer_token_env: None,
            extra_headers: BTreeMap::new(),
            chat_platform: None,
            supports_live_edits: true,
            startup_timeout_ms: 5_000,
            call_timeout_ms: 5_000,
            schema_cache_ttl_sec: 3_600,
            max_output_bytes: 16_384,
        }
    }

    pub fn http_plugin_config(&self) -> McpPluginConfig {
        McpPluginConfig {
            transport: McpPluginTransportKind::Http,
            command: None,
            args: vec![],
            env_passthrough: vec![],
            env_from_host: BTreeMap::new(),
            url: Some(format!("http://{}/mcp", self.http_addr)),
            bearer_token_env: None,
            extra_headers: BTreeMap::new(),
            chat_platform: None,
            supports_live_edits: true,
            startup_timeout_ms: 5_000,
            call_timeout_ms: 5_000,
            schema_cache_ttl_sec: 3_600,
            max_output_bytes: 16_384,
        }
    }

    pub fn http_url(&self) -> String {
        format!("http://{}/mcp", self.http_addr)
    }

    pub fn set_webhook_ttl_ms(&self, ttl_ms: u64) {
        self.inner.webhook_ttl_ms.store(ttl_ms, Ordering::SeqCst);
    }

    pub fn enqueue_poll_page(&self, event_name: &str, page: EventsPollResult) {
        self.inner
            .poll_pages
            .lock()
            .unwrap()
            .entry(event_name.to_string())
            .or_default()
            .push_back(page);
    }

    pub fn reject_cursor_once(&self, cursor: &str) {
        self.inner
            .reject_cursors_once
            .lock()
            .unwrap()
            .insert(cursor.to_string());
    }

    pub fn active_stream_count(&self) -> usize {
        let mut streams = self.inner.active_streams.lock().unwrap();
        streams.retain(|s| !s.frame_tx.is_closed());
        streams.len()
    }

    pub fn emit_push_occurrence(&self, occurrence: EventOccurrence, truncated: bool) {
        let frame = json!({
            "jsonrpc": "2.0",
            "method": NOTIFICATION_EVENTS_EVENT,
            "params": EventsOccurrenceNotificationParams {
                occurrence: occurrence.clone(),
                truncated,
                subscription_id: None,
            }
        });
        let mut streams = self.inner.active_streams.lock().unwrap();
        streams.retain(|s| !s.frame_tx.is_closed());
        for s in streams.iter() {
            if s.event_name == occurrence.name {
                let _ = s.frame_tx.send(frame.clone());
            }
        }
    }

    pub fn emit_push_active(&self, cursor: &str, event_name: Option<&str>) {
        let frame = json!({
            "jsonrpc": "2.0",
            "method": NOTIFICATION_EVENTS_ACTIVE,
            "params": EventsActiveNotificationParams {
                cursor: cursor.to_string(),
                subscription_id: None,
                name: event_name.map(str::to_string),
            }
        });
        let mut streams = self.inner.active_streams.lock().unwrap();
        streams.retain(|s| !s.frame_tx.is_closed());
        for s in streams.iter() {
            if event_name.is_none_or(|n| s.event_name == n) {
                let _ = s.frame_tx.send(frame.clone());
            }
        }
    }

    pub fn kill_active_streams(&self) {
        let streams: Vec<ActiveStreamHandle> =
            self.inner.active_streams.lock().unwrap().drain(..).collect();
        for s in streams {
            let _ = s.kill_tx.send(());
        }
        let stdio_kills: Vec<mpsc::UnboundedSender<()>> = self
            .inner
            .active_stdio_kills
            .lock()
            .unwrap()
            .drain(..)
            .collect();
        for k in stdio_kills {
            let _ = k.send(());
        }
    }

    pub fn recorded_requests(&self) -> Vec<RecordedMcpRequest> {
        self.inner.recorded_requests.lock().unwrap().clone()
    }

    pub fn recorded_stream_requests(&self) -> Vec<EventsStreamParams> {
        self.inner.recorded_streams.lock().unwrap().clone()
    }

    pub fn subscribe_calls(&self) -> Vec<EventsSubscribeParams> {
        self.inner.subscribe_calls.lock().unwrap().clone()
    }

    pub fn registered_webhooks(&self) -> Vec<RegisteredWebhookSub> {
        self.inner
            .webhook_subs
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect()
    }

    pub fn unsubscribed_ids(&self) -> Vec<String> {
        self.inner.unsubscribed_ids.lock().unwrap().clone()
    }

    pub async fn deliver_webhook_occurrence(
        &self,
        remote_sub_id: &str,
        occurrence: EventOccurrence,
        truncated: bool,
    ) -> Result<reqwest::Response> {
        let sub = self
            .inner
            .webhook_subs
            .lock()
            .unwrap()
            .get(remote_sub_id)
            .cloned()
            .context("unknown remote webhook subscriptionId")?;

        let payload = WebhookOccurrencePayload {
            occurrence: Some(occurrence),
            truncated,
            challenge: None,
        };
        let body = serde_json::to_vec(&payload)?;
        let webhook_id = format!("msg_{}", ulid::Ulid::new());
        let ts_secs = StateStore::now_ms() / 1_000;
        let sig = compute_standard_webhook_signature(&sub.secret, &webhook_id, ts_secs, &body)?;

        let resp = self
            .inner
            .http_client
            .post(&sub.endpoint)
            .header("Content-Type", "application/json")
            .header(HEADER_MCP_SUBSCRIPTION_ID, &sub.subscription_id)
            .header("webhook-id", &webhook_id)
            .header("webhook-timestamp", ts_secs.to_string())
            .header("webhook-signature", &sig)
            .body(body)
            .send()
            .await?;
        Ok(resp)
    }
}

impl Drop for MockEventsMcpServer {
    fn drop(&mut self) {
        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
        let _ = std::fs::remove_file(&self.unix_sock_path);
    }
}

async fn serve_stdio_relay_connection(inner: Arc<MockInner>, stream: tokio::net::UnixStream) {
    let (read_half, mut write_half) = stream.into_split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Value>();
    let (kill_tx, mut kill_rx) = mpsc::unbounded_channel::<()>();

    inner.active_stdio_kills.lock().unwrap().push(kill_tx.clone());

    let writer_task = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            let Ok(mut bytes) = serde_json::to_vec(&frame) else {
                continue;
            };
            bytes.push(b'\n');
            if write_half.write_all(&bytes).await.is_err() || write_half.flush().await.is_err() {
                break;
            }
        }
    });

    let mut reader = BufReader::new(read_half);
    let mut line = String::new();

    loop {
        line.clear();
        tokio::select! {
            biased;
            _ = kill_rx.recv() => {
                break;
            }
            read_res = reader.read_line(&mut line) => {
                match read_res {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let Ok(req) = serde_json::from_str::<Value>(trimmed) else {
                            continue;
                        };
                        handle_rpc_message(&inner, "stdio", None, req, &out_tx, &kill_tx).await;
                    }
                }
            }
        }
    }

    writer_task.abort();
}

async fn handle_http_mcp(
    State(inner): State<Arc<MockInner>>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Response {
    let Ok(req) = serde_json::from_slice::<Value>(&raw_body) else {
        return (StatusCode::BAD_REQUEST, "invalid json").into_response();
    };

    let mcp_name = headers
        .get(HEADER_MCP_NAME)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let req_id = req.get("id").cloned().unwrap_or(Value::Null);
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    inner
        .recorded_requests
        .lock()
        .unwrap()
        .push(RecordedMcpRequest {
            transport: "http",
            method: method.to_string(),
            params: params.clone(),
            mcp_name_header: mcp_name.clone(),
        });

    if method == "notifications/initialized" {
        return StatusCode::ACCEPTED.into_response();
    }

    if matches!(
        method,
        METHOD_EVENTS_POLL
            | METHOD_EVENTS_STREAM
            | METHOD_EVENTS_SUBSCRIBE
            | METHOD_EVENTS_UNSUBSCRIBE
    ) {
        let expected_name = params.get("name").and_then(Value::as_str).unwrap_or("");
        if mcp_name.as_deref() != Some(expected_name) {
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": JSONRPC_HEADER_MISMATCH,
                        "message": format!("Missing or mismatched Mcp-Name header (expected '{expected_name}', got {:?})", mcp_name)
                    }
                }))
                .unwrap(),
            )
                .into_response();
        }
    }

    if method == METHOD_EVENTS_STREAM {
        let Ok(stream_params) = serde_json::from_value::<EventsStreamParams>(params.clone()) else {
            return (StatusCode::BAD_REQUEST, "invalid EventsStreamParams").into_response();
        };
        inner
            .recorded_streams
            .lock()
            .unwrap()
            .push(stream_params.clone());

        if let Some(ref cur) = stream_params.cursor
            && inner.reject_cursors_once.lock().unwrap().remove(cur)
        {
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::to_vec(&json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": JSONRPC_INVALID_CURSOR,
                        "message": format!("Cursor '{cur}' aged out of retention buffer")
                    }
                }))
                .unwrap(),
            )
                .into_response();
        }

        let (frame_tx, mut frame_rx) = mpsc::unbounded_channel::<Value>();
        let (kill_tx, mut kill_rx) = mpsc::unbounded_channel::<()>();
        let stream_id = inner.next_stream_id.fetch_add(1, Ordering::Relaxed);
        inner
            .active_streams
            .lock()
            .unwrap()
            .push(ActiveStreamHandle {
                id: stream_id,
                event_name: stream_params.name.clone(),
                frame_tx,
                kill_tx,
            });

        let (sse_tx, sse_rx) = mpsc::channel::<std::result::Result<Bytes, std::io::Error>>(64);
        tokio::spawn(async move {
            let ack = format!(
                "data: {}\n\n",
                serde_json::to_string(&json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": { "subscriptionId": format!("http_stream_{stream_id}") }
                }))
                .unwrap()
            );
            if sse_tx.send(Ok(Bytes::from(ack))).await.is_err() {
                return;
            }

            loop {
                tokio::select! {
                    biased;
                    () = sse_tx.closed() => break,
                    _ = kill_rx.recv() => break,
                    maybe_frame = frame_rx.recv() => {
                        let Some(frame) = maybe_frame else { break; };
                        let formatted = format!("data: {}\n\n", serde_json::to_string(&frame).unwrap());
                        if sse_tx.send(Ok(Bytes::from(formatted))).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        let body = Body::from_stream(ReceiverStream::new(sse_rx));
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
            .body(body)
            .unwrap();
    }

    let resp_json = process_non_stream_rpc(&inner, method, req_id, params).await;
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::to_vec(&resp_json).unwrap(),
    )
        .into_response()
}

async fn handle_rpc_message(
    inner: &Arc<MockInner>,
    transport: &'static str,
    mcp_name_header: Option<String>,
    req: Value,
    out_tx: &mpsc::UnboundedSender<Value>,
    kill_tx: &mpsc::UnboundedSender<()>,
) {
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    inner
        .recorded_requests
        .lock()
        .unwrap()
        .push(RecordedMcpRequest {
            transport,
            method: method.to_string(),
            params: params.clone(),
            mcp_name_header,
        });

    let Some(req_id) = req.get("id").cloned().filter(|v| !v.is_null()) else {
        return;
    };

    if method == METHOD_EVENTS_STREAM {
        let Ok(stream_params) = serde_json::from_value::<EventsStreamParams>(params) else {
            let _ = out_tx.send(json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": { "code": -32602, "message": "Invalid EventsStreamParams" }
            }));
            return;
        };

        inner
            .recorded_streams
            .lock()
            .unwrap()
            .push(stream_params.clone());

        if let Some(ref cur) = stream_params.cursor
            && inner.reject_cursors_once.lock().unwrap().remove(cur)
        {
            let _ = out_tx.send(json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": JSONRPC_INVALID_CURSOR,
                    "message": format!("Cursor '{cur}' aged out of retention buffer")
                }
            }));
            return;
        }

        let stream_id = inner.next_stream_id.fetch_add(1, Ordering::Relaxed);
        inner
            .active_streams
            .lock()
            .unwrap()
            .push(ActiveStreamHandle {
                id: stream_id,
                event_name: stream_params.name,
                frame_tx: out_tx.clone(),
                kill_tx: kill_tx.clone(),
            });

        let _ = out_tx.send(json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": { "subscriptionId": format!("stdio_stream_{stream_id}") }
        }));
        return;
    }

    let resp = process_non_stream_rpc(inner, method, req_id, params).await;
    let _ = out_tx.send(resp);
}

async fn process_non_stream_rpc(
    inner: &Arc<MockInner>,
    method: &str,
    req_id: Value,
    params: Value,
) -> Value {
    match method {
        "initialize" => {
            let mut caps = json!({ "tools": {} });
            if inner.advertise_events_extension {
                caps["extensions"] = json!({
                    MCP_EVENTS_EXTENSION_ID: {}
                });
            }
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": caps,
                    "serverInfo": {
                        "name": "mock-events-mcp",
                        "version": "0.1.0"
                    }
                }
            })
        }
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [
                    {
                        "name": "get_ci_status",
                        "description": "Fetch latest CI pipeline status",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "branch": { "type": "string" }
                            }
                        },
                        "annotations": { "readOnlyHint": true }
                    }
                ]
            }
        }),
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{ "type": "text", "text": format!("mock_tool_ok:{name}") }],
                    "isError": false
                }
            })
        }
        METHOD_EVENTS_LIST => {
            let events = inner.descriptors.lock().unwrap().clone();
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": EventsListResult {
                    events,
                    next_cursor: None,
                }
            })
        }
        METHOD_EVENTS_POLL => {
            let Ok(poll_params) = serde_json::from_value::<EventsPollParams>(params) else {
                return json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": { "code": -32602, "message": "Invalid EventsPollParams" }
                });
            };

            if let Some(ref cur) = poll_params.cursor
                && inner.reject_cursors_once.lock().unwrap().remove(cur)
            {
                return json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": JSONRPC_INVALID_CURSOR,
                        "message": format!("Cursor '{cur}' aged out")
                    }
                });
            }

            let next_page = inner
                .poll_pages
                .lock()
                .unwrap()
                .get_mut(&poll_params.name)
                .and_then(VecDeque::pop_front)
                .unwrap_or_else(|| EventsPollResult {
                    events: vec![],
                    cursor: poll_params.cursor,
                    has_more: false,
                    next_poll_ms: Some(15_000),
                    truncated: false,
                });

            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": next_page
            })
        }
        METHOD_EVENTS_SUBSCRIBE => {
            let Ok(sub_params) = serde_json::from_value::<EventsSubscribeParams>(params) else {
                return json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": { "code": -32602, "message": "Invalid EventsSubscribeParams" }
                });
            };

            inner
                .subscribe_calls
                .lock()
                .unwrap()
                .push(sub_params.clone());

            // Perform synchronous Standard Webhooks challenge handshake BEFORE returning!
            let challenge_token = format!("chal_{}", ulid::Ulid::new());
            let challenge_body = serde_json::to_vec(&json!({ "challenge": challenge_token })).unwrap();
            let webhook_id = format!("msg_chal_{}", ulid::Ulid::new());
            let ts_secs = StateStore::now_ms() / 1_000;
            let sig = match compute_standard_webhook_signature(
                &sub_params.secret,
                &webhook_id,
                ts_secs,
                &challenge_body,
            ) {
                Ok(s) => s,
                Err(err) => {
                    return json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": { "code": -32603, "message": format!("bad secret: {err}") }
                    });
                }
            };

            let challenge_resp = inner
                .http_client
                .post(&sub_params.endpoint)
                .header("Content-Type", "application/json")
                .header("webhook-id", &webhook_id)
                .header("webhook-timestamp", ts_secs.to_string())
                .header("webhook-signature", &sig)
                .body(challenge_body)
                .send()
                .await;

            match challenge_resp {
                Ok(resp) if resp.status().is_success() => {
                    let body_json: Value = resp.json().await.unwrap_or_default();
                    if body_json.get("challenge").and_then(Value::as_str)
                        != Some(challenge_token.as_str())
                    {
                        return json!({
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {
                                "code": -32001,
                                "message": "Webhook synchronous challenge echo mismatch"
                            }
                        });
                    }
                }
                Ok(resp) => {
                    return json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32001,
                            "message": format!("Webhook synchronous challenge failed with HTTP {}", resp.status())
                        }
                    });
                }
                Err(err) => {
                    return json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32001,
                            "message": format!("Webhook synchronous challenge unreachable: {err}")
                        }
                    });
                }
            }

            let existing_id = inner
                .webhook_subs
                .lock()
                .unwrap()
                .values()
                .find(|s| s.event_name == sub_params.name && s.endpoint == sub_params.endpoint)
                .map(|s| s.subscription_id.clone());

            let remote_sub_id = existing_id.unwrap_or_else(|| {
                let seq = inner.next_sub_seq.fetch_add(1, Ordering::Relaxed);
                format!("rsub_{seq}")
            });
            let ttl_ms = inner.webhook_ttl_ms.load(Ordering::SeqCst);
            inner.webhook_subs.lock().unwrap().insert(
                remote_sub_id.clone(),
                RegisteredWebhookSub {
                    subscription_id: remote_sub_id.clone(),
                    event_name: sub_params.name,
                    arguments: sub_params.arguments,
                    endpoint: sub_params.endpoint,
                    secret: sub_params.secret,
                    ttl_ms,
                },
            );

            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": EventsSubscribeResult {
                    subscription_id: remote_sub_id,
                    ttl_ms: Some(ttl_ms),
                    cursor: None,
                }
            })
        }
        METHOD_EVENTS_UNSUBSCRIBE => {
            let Ok(unsub_params) = serde_json::from_value::<EventsUnsubscribeParams>(params) else {
                return json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": { "code": -32602, "message": "Invalid EventsUnsubscribeParams" }
                });
            };
            inner
                .webhook_subs
                .lock()
                .unwrap()
                .remove(&unsub_params.subscription_id);
            inner
                .unsubscribed_ids
                .lock()
                .unwrap()
                .push(unsub_params.subscription_id);
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": { "ok": true }
            })
        }
        other => json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {
                "code": -32601,
                "message": format!("Method '{other}' not found")
            }
        }),
    }
}
