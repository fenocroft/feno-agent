pub mod native;
pub mod podman;
pub mod proxy;

pub use crate::HearthManager;
pub use native::{
    LINUX_CURATED_RO_DNS_PATHS, LINUX_CURATED_RO_SYSTEM_PATHS, NATIVE_GUEST_HEARTH_BIN,
    NATIVE_GUEST_SAFE_HOME, NATIVE_GUEST_SAFE_PATH, NATIVE_GUEST_SAFE_USER, NativePlatformKind,
    NativeRunSpec, append_linux_curated_ro_mount, build_linux_bwrap_run_spec,
    build_macos_seatbelt_profile, build_macos_seatbelt_run_spec, build_native_run_spec,
    looks_like_container_image_tag, resolve_hob_hearth_binary, spawn_native_sandbox,
    stop_native_child, verify_native_preflight,
};
pub use podman::{
    CommandOutput, CommandRunner, MicrovmIpcMode, MicrovmPreflightConfig, NetnsBridgeSpec,
    NetnsProxyBridgeSpec, PodmanHearthManager, PodmanRunSpec, SystemCommandRunner,
};
pub type NativeHearthManager = PodmanHearthManager;
pub use proxy::{
    ConnectAllowlistProxy, DirectTcpDialer, DnsResolver, MICROVM_GUEST_PROXY_PORT,
    MICROVM_GUEST_RPC_PORT, NetworkPlan, ProxyEndpointSpec, SystemDnsResolver, UpstreamDialer,
    build_network_args, is_domain_allowed, is_globally_routable_ip,
};

use anyhow::{Context, Result, anyhow, bail};
use hob_protocol::{
    JsonRpcId, JsonRpcRequest, JsonRpcResponse, PingResult, ToolCallResult, ToolsListResult,
};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::{
    fmt,
    net::SocketAddr,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    sync::RwLock,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

type BoxedReader = Box<dyn AsyncRead + Unpin + Send>;
type BoxedWriter = Box<dyn AsyncWrite + Unpin + Send>;

/// Host-to-guest RPC endpoint for communicating with `hob-hearth`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HearthEndpoint {
    /// `AF_UNIX` domain socket (used by `HearthKind::Podman` via `/run/hob/rpc.sock`).
    Unix(PathBuf),
    /// `AF_INET` TCP socket (used by `libkrun` TSI loopback inside an isolated container netns or local tests).
    Tcp(SocketAddr),
    /// `AF_VSOCK` Virtio socket (used by Linux `krun` MicroVMs when configured for vsock).
    #[cfg(target_os = "linux")]
    Vsock { cid: u32, port: u32 },
}

impl HearthEndpoint {
    async fn connect(&self) -> Result<(BoxedReader, BoxedWriter)> {
        match self {
            Self::Unix(path) => {
                let stream = UnixStream::connect(path).await.with_context(|| {
                    format!("failed to connect to hearth unix socket {}", path.display())
                })?;
                let (r, w) = stream.into_split();
                Ok((Box::new(r), Box::new(w)))
            }
            Self::Tcp(addr) => {
                let stream = TcpStream::connect(addr)
                    .await
                    .with_context(|| format!("failed to connect to hearth tcp endpoint {addr}"))?;
                let _ = stream.set_nodelay(true);
                let (r, w) = stream.into_split();
                Ok((Box::new(r), Box::new(w)))
            }
            #[cfg(target_os = "linux")]
            Self::Vsock { cid, port } => {
                let addr = tokio_vsock::VsockAddr::new(*cid, *port);
                let stream = tokio_vsock::VsockStream::connect(addr)
                    .await
                    .with_context(|| {
                        format!("failed to connect to hearth vsock cid={cid} port={port}")
                    })?;
                let (r, w) = stream.into_split();
                Ok((Box::new(r), Box::new(w)))
            }
        }
    }
}

impl fmt::Display for HearthEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unix(path) => write!(f, "unix://{}", path.display()),
            Self::Tcp(addr) => write!(f, "tcp://{addr}"),
            #[cfg(target_os = "linux")]
            Self::Vsock { cid, port } => write!(f, "vsock://{cid}:{port}"),
        }
    }
}

#[derive(Debug, Clone)]
struct CachedToolsList {
    result: ToolsListResult,
    expires_at: Instant,
}

/// Stateless MCP (`2026-07-28`) NDJSON client transport talking to `hob-hearth`.
#[derive(Debug)]
pub struct HearthTransport {
    endpoint: HearthEndpoint,
    next_id: AtomicU64,
    tools_cache: RwLock<Option<CachedToolsList>>,
}

impl HearthTransport {
    pub fn new(endpoint: HearthEndpoint) -> Self {
        Self {
            endpoint,
            next_id: AtomicU64::new(1),
            tools_cache: RwLock::new(None),
        }
    }

    pub fn endpoint(&self) -> &HearthEndpoint {
        &self.endpoint
    }

    pub async fn invalidate_tools_cache(&self) {
        *self.tools_cache.write().await = None;
    }

    fn next_request_id(&self, prefix: &str) -> JsonRpcId {
        let seq = self.next_id.fetch_add(1, Ordering::Relaxed);
        JsonRpcId::String(format!("{prefix}-{seq}"))
    }

    /// Verifies `hob-hearth` readiness via stateless MCP `ping`.
    pub async fn ping(&self, timeout: Duration) -> Result<()> {
        let req_id = self.next_request_id("ping");
        let req = JsonRpcRequest::new_ping(req_id);
        let res: PingResult = self.send_simple_rpc(&req, timeout).await?;
        if !res.ok {
            bail!("hearth ping returned ok = false on {}", self.endpoint);
        }
        Ok(())
    }

    /// Queries `tools/list` from `hob-hearth`, honoring the returned `ttlMs` in-memory cache.
    pub async fn list_tools(&self, timeout: Duration) -> Result<ToolsListResult> {
        {
            let guard = self.tools_cache.read().await;
            if let Some(cached) = guard.as_ref()
                && Instant::now() < cached.expires_at
            {
                return Ok(cached.result.clone());
            }
        }

        let req_id = self.next_request_id("tools-list");
        let req = JsonRpcRequest::new_tools_list(req_id);
        let result: ToolsListResult = self.send_simple_rpc(&req, timeout).await?;

        if result.ttl_ms > 0 {
            let expires_at = Instant::now() + Duration::from_millis(result.ttl_ms);
            *self.tools_cache.write().await = Some(CachedToolsList {
                result: result.clone(),
                expires_at,
            });
        }

        Ok(result)
    }

    /// Invokes `tools/call` over NDJSON MCP. If `cancel` triggers or `timeout` elapses while
    /// awaiting the response, emits an MCP `notifications/cancelled` frame on the same connection
    /// before returning an error so `hob-hearth` terminates the spawned process group.
    pub async fn call_tool(
        &self,
        name: &str,
        call_id: &str,
        args: &Value,
        timeout: Duration,
        cancel: CancellationToken,
    ) -> Result<ToolCallResult> {
        if cancel.is_cancelled() {
            bail!("tool call '{name}' ({call_id}) cancelled before dispatch");
        }

        let deadline = Instant::now() + timeout;
        let req_id = self.next_request_id(&format!("tool-{call_id}"));
        let expected_id = req_id.clone();
        let req = JsonRpcRequest::new_tools_call(
            req_id,
            name.to_string(),
            args.clone(),
            Some(call_id.to_string()),
        );

        let (reader_raw, mut writer) = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                bail!("tool call '{name}' ({call_id}) cancelled while connecting");
            }
            () = tokio::time::sleep_until(deadline) => {
                bail!("timed out connecting to hearth {} for tool '{name}'", self.endpoint);
            }
            conn = self.endpoint.connect() => conn?,
        };

        write_ndjson_frame_until(&mut writer, &req, deadline)
            .await
            .with_context(|| format!("failed writing tools/call '{name}' to {}", self.endpoint))?;

        let mut reader = BufReader::new(reader_raw);
        tokio::select! {
            biased;
            () = cancel.cancelled() => {
                send_cancel_notification(&mut writer, expected_id, "cancelled by host").await;
                bail!("tool call '{name}' ({call_id}) cancelled");
            }
            () = tokio::time::sleep_until(deadline) => {
                send_cancel_notification(&mut writer, expected_id, "tool call timed out").await;
                bail!("tool call '{name}' ({call_id}) timed out after {timeout:?}");
            }
            resp = read_matching_response(&mut reader, &expected_id, "tools/call") => {
                let value = resp?;
                let parsed: ToolCallResult = serde_json::from_value(value)
                    .with_context(|| format!("invalid ToolCallResult payload for '{name}'"))?;
                Ok(parsed)
            }
        }
    }

    async fn send_simple_rpc<T: DeserializeOwned>(
        &self,
        req: &JsonRpcRequest,
        timeout: Duration,
    ) -> Result<T> {
        let expected_id = req
            .id
            .clone()
            .ok_or_else(|| anyhow!("JSON-RPC request missing id for method '{}'", req.method))?;
        let deadline = Instant::now() + timeout;

        let (reader_raw, mut writer) = tokio::time::timeout_at(deadline, self.endpoint.connect())
            .await
            .map_err(|_| {
                anyhow!(
                    "timed out connecting to hearth {} for '{}'",
                    self.endpoint,
                    req.method
                )
            })??;

        write_ndjson_frame_until(&mut writer, req, deadline).await?;

        let mut reader = BufReader::new(reader_raw);
        let value = tokio::time::timeout_at(
            deadline,
            read_matching_response(&mut reader, &expected_id, &req.method),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "hearth RPC '{}' timed out after {timeout:?} on {}",
                req.method,
                self.endpoint
            )
        })??;

        serde_json::from_value(value)
            .with_context(|| format!("failed to deserialize '{}' RPC response", req.method))
    }
}

async fn write_ndjson_frame_until<W: AsyncWrite + Unpin>(
    writer: &mut W,
    req: &JsonRpcRequest,
    deadline: Instant,
) -> Result<()> {
    let mut payload = serde_json::to_vec(req).context("failed to serialize JSON-RPC frame")?;
    payload.push(b'\n');

    tokio::time::timeout_at(deadline, async {
        writer.write_all(&payload).await?;
        writer.flush().await?;
        Ok::<(), std::io::Error>(())
    })
    .await
    .map_err(|_| anyhow!("timed out writing JSON-RPC '{}' frame", req.method))?
    .context("I/O error writing JSON-RPC frame")
}

async fn send_cancel_notification<W: AsyncWrite + Unpin>(
    writer: &mut W,
    request_id: JsonRpcId,
    reason: &str,
) {
    let notif = JsonRpcRequest::new_cancel_notification(request_id, Some(reason.to_string()));
    if let Ok(mut payload) = serde_json::to_vec(&notif) {
        payload.push(b'\n');
        let _ = tokio::time::timeout(Duration::from_millis(500), async {
            let _ = writer.write_all(&payload).await;
            let _ = writer.flush().await;
            let _ = writer.shutdown().await;
        })
        .await;
    }
}

async fn read_matching_response<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    expected_id: &JsonRpcId,
    method: &str,
) -> Result<Value> {
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader
            .read_line(&mut line)
            .await
            .with_context(|| format!("I/O error reading JSON-RPC response for '{method}'"))?;
        if n == 0 {
            bail!("hearth closed connection before responding to '{method}' ({expected_id})");
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        // Ignore server-initiated notifications (frames lacking `id`) if any appear on the stream.
        let raw: Value = serde_json::from_str(trimmed)
            .with_context(|| format!("malformed NDJSON frame from hearth during '{method}'"))?;
        if raw.get("id").is_none() || raw.get("id").is_some_and(Value::is_null) {
            continue;
        }

        let resp: JsonRpcResponse = serde_json::from_value(raw)
            .with_context(|| format!("invalid JSON-RPC response envelope for '{method}'"))?;
        if &resp.id != expected_id {
            continue;
        }

        if let Some(err) = resp.error {
            bail!(
                "hearth RPC '{method}' error (code {}): {}",
                err.code,
                err.message
            );
        }

        return resp
            .result
            .ok_or_else(|| anyhow!("hearth RPC '{method}' returned neither result nor error"));
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedNetnsBridgeArgs {
    rpc_unix: PathBuf,
    rpc_tcp: SocketAddr,
    proxy: Option<(SocketAddr, PathBuf)>,
}

fn parse_netns_bridge_args(raw_args: &[String]) -> Result<ParsedNetnsBridgeArgs> {
    let args = if raw_args.first().map(String::as_str) == Some("__netns-bridge") {
        &raw_args[1..]
    } else {
        raw_args
    };

    let mut rpc_unix: Option<PathBuf> = None;
    let mut rpc_tcp: Option<SocketAddr> = None;
    let mut proxy_tcp_listen: Option<SocketAddr> = None;
    let mut proxy_unix: Option<PathBuf> = None;

    let mut idx = 0;
    while idx < args.len() {
        let flag = args[idx].as_str();
        let val = args
            .get(idx + 1)
            .ok_or_else(|| anyhow!("missing value for __netns-bridge flag '{flag}'"))?;
        match flag {
            "--rpc-unix" => rpc_unix = Some(PathBuf::from(val)),
            "--rpc-tcp" => {
                rpc_tcp = Some(
                    val.parse()
                        .with_context(|| format!("invalid --rpc-tcp SocketAddr '{val}'"))?,
                );
            }
            "--proxy-tcp-listen" => {
                proxy_tcp_listen = Some(val.parse().with_context(|| {
                    format!("invalid --proxy-tcp-listen SocketAddr '{val}'")
                })?);
            }
            "--proxy-unix" => proxy_unix = Some(PathBuf::from(val)),
            other => bail!("unknown __netns-bridge flag '{other}'"),
        }
        idx += 2;
    }

    let rpc_unix = rpc_unix.ok_or_else(|| anyhow!("__netns-bridge requires --rpc-unix <PATH>"))?;
    let rpc_tcp =
        rpc_tcp.ok_or_else(|| anyhow!("__netns-bridge requires --rpc-tcp <HOST:PORT>"))?;

    let proxy = match (proxy_tcp_listen, proxy_unix) {
        (Some(listen), Some(unix)) => Some((listen, unix)),
        (None, None) => None,
        _ => bail!(
            "__netns-bridge requires both --proxy-tcp-listen and --proxy-unix when proxy bridging is enabled"
        ),
    };

    Ok(ParsedNetnsBridgeArgs {
        rpc_unix,
        rpc_tcp,
        proxy,
    })
}

/// Runs the cross-namespace IPC bridge inside a `libkrun` (`podman --runtime=krun --network=none`)
/// container user + network namespace (entered via `nsenter -U --preserve-credentials -n -t <pid>`
/// without `-m`, so both host Unix domain sockets and `krun` TSI loopback TCP ports are visible).
pub async fn run_netns_bridge_from_args(args: &[String]) -> Result<()> {
    let shutdown = CancellationToken::new();
    let shutdown_signal = shutdown.clone();
    tokio::spawn(async move {
        wait_for_bridge_shutdown_signal().await;
        shutdown_signal.cancel();
    });
    run_netns_bridge_with_shutdown(args, shutdown).await
}

pub async fn run_netns_bridge_with_shutdown(
    args: &[String],
    shutdown: CancellationToken,
) -> Result<()> {
    run_netns_bridge_inner(args, shutdown, None).await
}

async fn run_netns_bridge_inner(
    args: &[String],
    shutdown: CancellationToken,
    proxy_bound_tx: Option<tokio::sync::oneshot::Sender<Option<SocketAddr>>>,
) -> Result<()> {
    let cfg = parse_netns_bridge_args(args)?;

    if let Some(parent) = cfg.rpc_unix.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed creating rpc-unix parent {}", parent.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }
    if cfg.rpc_unix.exists() {
        let _ = std::fs::remove_file(&cfg.rpc_unix);
    }

    let rpc_listener = UnixListener::bind(&cfg.rpc_unix)
        .with_context(|| format!("failed binding __netns-bridge {}", cfg.rpc_unix.display()))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cfg.rpc_unix, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("failed chmod 0600 on {}", cfg.rpc_unix.display()))?;
    }

    let proxy_task = if let Some((proxy_listen_addr, proxy_unix_path)) = cfg.proxy {
        let proxy_listener = TcpListener::bind(proxy_listen_addr)
            .await
            .with_context(|| {
                format!("failed binding __netns-bridge proxy listener on {proxy_listen_addr}")
            })?;
        let bound_addr = proxy_listener.local_addr()?;
        if let Some(tx) = proxy_bound_tx {
            let _ = tx.send(Some(bound_addr));
        }
        let proxy_shutdown = shutdown.clone();
        Some(tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = proxy_shutdown.cancelled() => break,
                    accepted = proxy_listener.accept() => {
                        match accepted {
                            Ok((mut tcp_stream, _)) => {
                                let _ = tcp_stream.set_nodelay(true);
                                let unix_target = proxy_unix_path.clone();
                                tokio::spawn(async move {
                                    if let Ok(Ok(mut unix_stream)) = tokio::time::timeout(
                                        Duration::from_secs(5),
                                        UnixStream::connect(&unix_target),
                                    )
                                    .await
                                    {
                                        let _ = tokio::io::copy_bidirectional(
                                            &mut tcp_stream,
                                            &mut unix_stream,
                                        )
                                        .await;
                                    }
                                });
                            }
                            Err(_) => {
                                tokio::time::sleep(Duration::from_millis(25)).await;
                            }
                        }
                    }
                }
            }
        }))
    } else {
        if let Some(tx) = proxy_bound_tx {
            let _ = tx.send(None);
        }
        None
    };

    let rpc_tcp_target = cfg.rpc_tcp;
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            accepted = rpc_listener.accept() => {
                match accepted {
                    Ok((mut unix_stream, _)) => {
                        tokio::spawn(async move {
                            if let Ok(Ok(mut tcp_stream)) = tokio::time::timeout(
                                Duration::from_secs(3),
                                TcpStream::connect(rpc_tcp_target),
                            )
                            .await
                            {
                                let _ = tcp_stream.set_nodelay(true);
                                let _ = tokio::io::copy_bidirectional(
                                    &mut unix_stream,
                                    &mut tcp_stream,
                                )
                                .await;
                            }
                        });
                    }
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
        }
    }

    if let Some(task) = proxy_task {
        task.abort();
        let _ = task.await;
    }
    let _ = std::fs::remove_file(&cfg.rpc_unix);
    Ok(())
}

async fn wait_for_bridge_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hob_protocol::{CancelledNotificationParams, McpToolInfo};
    use serde_json::json;
    use std::sync::Arc;
    use tokio::{
        net::{TcpListener, UnixListener},
        sync::{Notify, oneshot},
    };

    #[tokio::test]
    async fn unix_transport_ping_tools_list_ttl_cache_and_call() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("rpc.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();

        let list_hits = Arc::new(AtomicU64::new(0));
        let list_hits_srv = Arc::clone(&list_hits);

        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let list_hits_conn = Arc::clone(&list_hits_srv);
                tokio::spawn(async move {
                    let (r, mut w) = stream.into_split();
                    let mut reader = BufReader::new(r);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let req: JsonRpcRequest = serde_json::from_str(line.trim()).unwrap();
                        line.clear();
                        assert_eq!(
                            req.params
                                .get("_meta")
                                .and_then(|m| m.get("protocolVersion"))
                                .and_then(Value::as_str),
                            Some("2026-07-28")
                        );
                        let id = req.id.unwrap();
                        let resp = match req.method.as_str() {
                            "ping" => JsonRpcResponse::ok(id, &PingResult { ok: true }),
                            "tools/list" => {
                                let count = list_hits_conn.fetch_add(1, Ordering::SeqCst) + 1;
                                JsonRpcResponse::ok(
                                    id,
                                    &ToolsListResult {
                                        tools: vec![McpToolInfo {
                                            name: format!("fs.read_range_{count}"),
                                            description: "read".into(),
                                            input_schema: json!({"type": "object"}),
                                            mutating: false,
                                        }],
                                        ttl_ms: 80,
                                    },
                                )
                            }
                            "tools/call" => JsonRpcResponse::ok(
                                id,
                                &ToolCallResult::ok_text(
                                    "hello from hearth",
                                    Some("/tmp/artifacts/c1.log".into()),
                                ),
                            ),
                            other => JsonRpcResponse::err(id, -32601, format!("unknown {other}")),
                        };
                        let mut out = serde_json::to_vec(&resp).unwrap();
                        out.push(b'\n');
                        w.write_all(&out).await.unwrap();
                        w.flush().await.unwrap();
                    }
                });
            }
        });

        let transport = HearthTransport::new(HearthEndpoint::Unix(sock_path));
        transport.ping(Duration::from_secs(2)).await.unwrap();

        // First tools/list call hits server; immediate second call hits TTL cache.
        let first = transport.list_tools(Duration::from_secs(2)).await.unwrap();
        let second = transport.list_tools(Duration::from_secs(2)).await.unwrap();
        assert_eq!(first, second);
        assert_eq!(list_hits.load(Ordering::SeqCst), 1);

        // Wait for 80ms TTL to expire and verify cache refresh.
        tokio::time::sleep(Duration::from_millis(110)).await;
        let third = transport.list_tools(Duration::from_secs(2)).await.unwrap();
        assert_ne!(first.tools[0].name, third.tools[0].name);
        assert_eq!(list_hits.load(Ordering::SeqCst), 2);

        // Execute tools/call.
        let res = transport
            .call_tool(
                "fs.read_range",
                "c1",
                &json!({"path": "README.md"}),
                Duration::from_secs(2),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(!res.is_error);
        assert_eq!(res.combined_text(), "hello from hearth");

        server.abort();
    }

    #[tokio::test]
    async fn cancellation_token_emits_notifications_cancelled_on_same_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let call_received = Arc::new(Notify::new());
        let call_received_srv = Arc::clone(&call_received);
        let (cancel_tx, cancel_rx) = oneshot::channel::<CancelledNotificationParams>();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (r, _w) = stream.into_split();
            let mut reader = BufReader::new(r);

            let mut line1 = String::new();
            reader.read_line(&mut line1).await.unwrap();
            let req1: JsonRpcRequest = serde_json::from_str(line1.trim()).unwrap();
            assert_eq!(req1.method, "tools/call");
            let req1_id = req1.id.expect("tools/call has id");
            call_received_srv.notify_one();

            let mut line2 = String::new();
            reader.read_line(&mut line2).await.unwrap();
            let notif: JsonRpcRequest = serde_json::from_str(line2.trim()).unwrap();
            assert_eq!(notif.method, "notifications/cancelled");
            assert!(notif.id.is_none());
            let params: CancelledNotificationParams = serde_json::from_value(notif.params).unwrap();
            assert_eq!(params.request_id, req1_id);
            let _ = cancel_tx.send(params);
        });

        let transport = Arc::new(HearthTransport::new(HearthEndpoint::Tcp(addr)));
        let cancel = CancellationToken::new();
        let cancel_trigger = cancel.clone();

        tokio::spawn(async move {
            call_received.notified().await;
            cancel_trigger.cancel();
        });

        let err = transport
            .call_tool(
                "shell.exec",
                "call-99",
                &json!({"cmd": "sleep 60"}),
                Duration::from_secs(5),
                cancel,
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("cancelled"), "unexpected err: {err}");

        let received = tokio::time::timeout(Duration::from_secs(2), cancel_rx)
            .await
            .expect("cancel frame arrived")
            .unwrap();
        assert_eq!(received.reason.as_deref(), Some("cancelled by host"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn timeout_emits_notifications_cancelled_on_same_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (cancel_tx, cancel_rx) = oneshot::channel::<CancelledNotificationParams>();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (r, _w) = stream.into_split();
            let mut reader = BufReader::new(r);

            let mut line1 = String::new();
            reader.read_line(&mut line1).await.unwrap();
            let req1: JsonRpcRequest = serde_json::from_str(line1.trim()).unwrap();
            assert_eq!(req1.method, "tools/call");
            let req1_id = req1.id.unwrap();

            let mut line2 = String::new();
            reader.read_line(&mut line2).await.unwrap();
            let notif: JsonRpcRequest = serde_json::from_str(line2.trim()).unwrap();
            assert_eq!(notif.method, "notifications/cancelled");
            let params: CancelledNotificationParams = serde_json::from_value(notif.params).unwrap();
            assert_eq!(params.request_id, req1_id);
            let _ = cancel_tx.send(params);
        });

        let transport = HearthTransport::new(HearthEndpoint::Tcp(addr));
        let err = transport
            .call_tool(
                "shell.exec",
                "call-timeout",
                &json!({"cmd": "sleep 60"}),
                Duration::from_millis(80),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("timed out"), "unexpected err: {err}");

        let received = tokio::time::timeout(Duration::from_secs(2), cancel_rx)
            .await
            .expect("timeout cancel frame arrived")
            .unwrap();
        assert_eq!(received.reason.as_deref(), Some("tool call timed out"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn netns_bridge_forwards_rpc_unix_to_tcp_and_proxy_tcp_to_unix() {
        use tokio::io::AsyncReadExt;

        let dir = tempfile::tempdir().unwrap();
        let rpc_sock = dir.path().join("rpc.sock");
        let proxy_sock = dir.path().join("proxy.sock");

        // 1. Mock guest TSI RPC TCP listener (`hob-hearth --listen tcp://127.0.0.1:<port>`).
        let guest_rpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let guest_rpc_addr = guest_rpc_listener.local_addr().unwrap();
        let guest_rpc_srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = guest_rpc_listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let (r, mut w) = stream.into_split();
                    let mut reader = BufReader::new(r);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let req: JsonRpcRequest = serde_json::from_str(line.trim()).unwrap();
                        line.clear();
                        let id = req.id.unwrap();
                        let resp = match req.method.as_str() {
                            "ping" => JsonRpcResponse::ok(id, &PingResult { ok: true }),
                            "tools/call" => JsonRpcResponse::ok(
                                id,
                                &ToolCallResult::ok_text("from-microvm-tsi", None),
                            ),
                            other => JsonRpcResponse::err(id, -32601, format!("unknown {other}")),
                        };
                        let mut out = serde_json::to_vec(&resp).unwrap();
                        out.push(b'\n');
                        w.write_all(&out).await.unwrap();
                        w.flush().await.unwrap();
                    }
                });
            }
        });

        // 2. Host `ConnectAllowlistProxy` listening on `proxy.sock`.
        let proxy_cancel = CancellationToken::new();
        let allowlist_proxy = Arc::new(ConnectAllowlistProxy::new(vec!["crates.io".to_string()]));
        let proxy_handle = allowlist_proxy
            .serve_unix(&proxy_sock, proxy_cancel.clone())
            .unwrap();

        // 3. Start `__netns-bridge` binding `--proxy-tcp-listen 127.0.0.1:0` atomically.
        let bridge_cancel = CancellationToken::new();
        let bridge_cancel_run = bridge_cancel.clone();
        let (bound_tx, bound_rx) = oneshot::channel();
        let bridge_args = vec![
            "--rpc-unix".to_string(),
            rpc_sock.display().to_string(),
            "--rpc-tcp".to_string(),
            guest_rpc_addr.to_string(),
            "--proxy-tcp-listen".to_string(),
            "127.0.0.1:0".to_string(),
            "--proxy-unix".to_string(),
            proxy_sock.display().to_string(),
        ];
        let bridge_task = tokio::spawn(async move {
            run_netns_bridge_inner(&bridge_args, bridge_cancel_run, Some(bound_tx))
                .await
                .unwrap();
        });

        let proxy_tcp_addr = bound_rx
            .await
            .expect("bridge bound notification")
            .expect("proxy listener addr");
        let transport = HearthTransport::new(HearthEndpoint::Unix(rpc_sock.clone()));
        transport.ping(Duration::from_secs(2)).await.unwrap();

        let call_res = transport
            .call_tool(
                "shell.exec",
                "c-tsi",
                &json!({"command": "uname -r"}),
                Duration::from_secs(2),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(call_res.combined_text(), "from-microvm-tsi");

        // Verify guest -> TSI `--proxy-tcp-listen` -> host `proxy.sock` rejects unallowed domain with 403!
        let mut guest_proxy_conn = TcpStream::connect(proxy_tcp_addr).await.unwrap();
        guest_proxy_conn
            .write_all(b"CONNECT evil.invalid:443 HTTP/1.1\r\nHost: evil.invalid:443\r\n\r\n")
            .await
            .unwrap();
        guest_proxy_conn.flush().await.unwrap();
        let mut resp_buf = [0_u8; 256];
        let n = guest_proxy_conn.read(&mut resp_buf).await.unwrap();
        let resp_str = String::from_utf8_lossy(&resp_buf[..n]);
        assert!(
            resp_str.starts_with("HTTP/1.1 403"),
            "expected 403 Forbidden across bridge, got: {resp_str}"
        );

        bridge_cancel.cancel();
        bridge_task.await.unwrap();
        assert!(!rpc_sock.exists(), "bridge cleanup must unlink rpc.sock");

        proxy_cancel.cancel();
        proxy_handle.await.unwrap();
        guest_rpc_srv.abort();
    }
}
