pub mod acp_mounts;
pub mod native;
pub mod podman;
pub mod proxy;

pub use crate::CroftManager;
pub use acp_mounts::{
    AcpCroftOptions, AcpToolchainResolution, resolve_acp_config_mounts,
    resolve_acp_toolchain_mounts, resolve_acp_toolchain_mounts_with,
};
pub use native::{
    LINUX_CURATED_RO_DNS_PATHS, LINUX_CURATED_RO_SYSTEM_PATHS, NATIVE_GUEST_CROFT_BIN,
    NATIVE_GUEST_SAFE_HOME, NATIVE_GUEST_SAFE_PATH, NATIVE_GUEST_SAFE_USER, NativePlatformKind,
    NativeRunSpec, append_linux_curated_ro_mount, build_linux_bwrap_run_spec,
    build_macos_seatbelt_profile, build_macos_seatbelt_run_spec, build_native_run_spec,
    looks_like_container_image_tag, resolve_feno_croft_binary, spawn_native_sandbox,
    stop_native_child, verify_native_preflight,
};
pub use podman::{
    CommandOutput, CommandRunner, MicrovmIpcMode, MicrovmPreflightConfig, NetnsBridgeSpec,
    NetnsProxyBridgeSpec, PodmanCroftManager, PodmanRunSpec, SystemCommandRunner,
};
pub type NativeCroftManager = PodmanCroftManager;
pub use proxy::{
    ConnectAllowlistProxy, DirectTcpDialer, DnsResolver, MICROVM_GUEST_PROXY_PORT,
    MICROVM_GUEST_RPC_PORT, NetworkPlan, ProxyEndpointSpec, SystemDnsResolver, UpstreamDialer,
    build_network_args, is_domain_allowed, is_globally_routable_ip,
};

use anyhow::{Context, Result, anyhow, bail};
use feno_protocol::{
    FENO_ACP_EXEC_METHOD, FenoAcpExecRequest, FenoAcpExecResponse, JsonRpcId, JsonRpcRequest,
    JsonRpcResponse, PingResult, ToolCallResult, ToolsListResult,
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{
    fmt,
    future::Future,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    sync::RwLock,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

type BoxedReader = Box<dyn AsyncRead + Unpin + Send>;
type BoxedWriter = Box<dyn AsyncWrite + Unpin + Send>;
type ToolOutputCallback = Arc<dyn Fn(&str, &str) + Send + Sync>;

/// Bidirectional byte stream attached to an ACP agent subprocess running inside `feno-croft`.
pub struct CroftAcpStream {
    pub reader: BoxedReader,
    pub writer: BoxedWriter,
    pub pid: Option<u32>,
}

tokio::task_local! {
    static TOOL_OUTPUT: ToolOutputCallback;
}

/// Subscribe to live foreground shell output from croft calls within this future.
/// The callback receives the stream name (`stdout` or `stderr`) and a UTF-8 chunk.
pub async fn with_tool_output<F: Future>(
    callback: Arc<dyn Fn(&str, &str) + Send + Sync>,
    future: F,
) -> F::Output {
    TOOL_OUTPUT.scope(callback, future).await
}

// Keep guest-controlled live traffic bounded independently of the server's limits.
const MAX_STREAMED_FRAME_BYTES: u64 = 128 * 1024;
const MAX_OUTPUT_CHUNK_BYTES: usize = 3 * (4096 + 3);
const MAX_OUTPUT_BYTES: usize = 512 * 1024;
const MAX_OUTPUT_CHUNKS: usize = 512;

/// Host-to-guest RPC endpoint for communicating with `feno-croft`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CroftEndpoint {
    /// `AF_UNIX` domain socket (used by `CroftKind::Podman` via `/run/feno/rpc.sock`).
    Unix(PathBuf),
    /// `AF_INET` TCP socket (used by `libkrun` TSI loopback inside an isolated container netns or local tests).
    Tcp(SocketAddr),
    /// `AF_VSOCK` Virtio socket (used by Linux `krun` MicroVMs when configured for vsock).
    #[cfg(target_os = "linux")]
    Vsock { cid: u32, port: u32 },
}

impl CroftEndpoint {
    async fn connect(&self) -> Result<(BoxedReader, BoxedWriter)> {
        match self {
            Self::Unix(path) => {
                let stream = UnixStream::connect(path).await.with_context(|| {
                    format!("failed to connect to croft unix socket {}", path.display())
                })?;
                let (r, w) = stream.into_split();
                Ok((Box::new(r), Box::new(w)))
            }
            Self::Tcp(addr) => {
                let stream = TcpStream::connect(addr)
                    .await
                    .with_context(|| format!("failed to connect to croft tcp endpoint {addr}"))?;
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
                        format!("failed to connect to croft vsock cid={cid} port={port}")
                    })?;
                let (r, w) = stream.into_split();
                Ok((Box::new(r), Box::new(w)))
            }
        }
    }
}

impl fmt::Display for CroftEndpoint {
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

/// Stateless MCP (`2026-07-28`) NDJSON client transport talking to `feno-croft`.
#[derive(Debug)]
pub struct CroftTransport {
    endpoint: CroftEndpoint,
    next_id: AtomicU64,
    tools_cache: RwLock<Option<CachedToolsList>>,
}

impl CroftTransport {
    pub fn new(endpoint: CroftEndpoint) -> Self {
        Self {
            endpoint,
            next_id: AtomicU64::new(1),
            tools_cache: RwLock::new(None),
        }
    }

    pub fn endpoint(&self) -> &CroftEndpoint {
        &self.endpoint
    }

    pub async fn invalidate_tools_cache(&self) {
        *self.tools_cache.write().await = None;
    }

    fn next_request_id(&self, prefix: &str) -> JsonRpcId {
        let seq = self.next_id.fetch_add(1, Ordering::Relaxed);
        JsonRpcId::String(format!("{prefix}-{seq}"))
    }

    /// Verifies `feno-croft` readiness via stateless MCP `ping`.
    pub async fn ping(&self, timeout: Duration) -> Result<()> {
        let req_id = self.next_request_id("ping");
        let req = JsonRpcRequest::new_ping(req_id);
        let res: PingResult = self.send_simple_rpc(&req, timeout).await?;
        if !res.ok {
            bail!("croft ping returned ok = false on {}", self.endpoint);
        }
        Ok(())
    }

    /// Queries `tools/list` from `feno-croft`, honoring the returned `ttlMs` in-memory cache.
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
    /// before returning an error so `feno-croft` terminates the spawned process group.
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
        let mut req = JsonRpcRequest::new_tools_call(
            req_id,
            name.to_string(),
            args.clone(),
            Some(call_id.to_string()),
        );
        let output = if name == "shell.exec" {
            TOOL_OUTPUT.try_with(Arc::clone).ok()
        } else {
            None
        };
        if output.is_some() {
            req.params["_meta"]["feno/toolOutput"] = json!(true);
        }

        let (reader_raw, mut writer) = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                bail!("tool call '{name}' ({call_id}) cancelled while connecting");
            }
            () = tokio::time::sleep_until(deadline) => {
                bail!("timed out connecting to croft {} for tool '{name}'", self.endpoint);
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
            resp = read_matching_response(&mut reader, &expected_id, "tools/call", output.as_ref()) => {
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
                    "timed out connecting to croft {} for '{}'",
                    self.endpoint,
                    req.method
                )
            })??;

        write_ndjson_frame_until(&mut writer, req, deadline).await?;

        let mut reader = BufReader::new(reader_raw);
        let value = tokio::time::timeout_at(
            deadline,
            read_matching_response(&mut reader, &expected_id, &req.method, None),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "croft RPC '{}' timed out after {timeout:?} on {}",
                req.method,
                self.endpoint
            )
        })??;

        serde_json::from_value(value)
            .with_context(|| format!("failed to deserialize '{}' RPC response", req.method))
    }

    /// Connects to `feno-croft`, sends a `feno/acp_exec` handshake frame, verifies the ack,
    /// and returns the upgraded raw bidirectional stdio stream to the sandboxed ACP subprocess.
    pub async fn open_acp_stream(
        &self,
        exec_req: &FenoAcpExecRequest,
        timeout: Duration,
    ) -> Result<CroftAcpStream> {
        let deadline = Instant::now() + timeout;
        let req_id = self.next_request_id("acp-exec");
        let expected_id = req_id.clone();
        let req = JsonRpcRequest {
            jsonrpc: "2.0".to_string(),
            id: Some(req_id),
            method: FENO_ACP_EXEC_METHOD.to_string(),
            params: serde_json::to_value(exec_req)
                .context("failed serializing FenoAcpExecRequest")?,
        };

        let (reader_raw, mut writer) = tokio::time::timeout_at(deadline, self.endpoint.connect())
            .await
            .map_err(|_| {
                anyhow!(
                    "timed out connecting to croft {} for '{FENO_ACP_EXEC_METHOD}'",
                    self.endpoint
                )
            })??;

        write_ndjson_frame_until(&mut writer, &req, deadline).await?;

        let mut reader = BufReader::new(reader_raw);
        let value = tokio::time::timeout_at(
            deadline,
            read_matching_response(&mut reader, &expected_id, FENO_ACP_EXEC_METHOD, None),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "croft '{FENO_ACP_EXEC_METHOD}' handshake timed out after {timeout:?} on {}",
                self.endpoint
            )
        })??;

        let ack: FenoAcpExecResponse = serde_json::from_value(value)
            .context("invalid FenoAcpExecResponse from feno-croft")?;
        if !ack.ok {
            bail!("feno-croft rejected {FENO_ACP_EXEC_METHOD} request");
        }

        Ok(CroftAcpStream {
            reader: Box::new(reader),
            writer,
            pid: ack.pid,
        })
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
    output: Option<&ToolOutputCallback>,
) -> Result<Value> {
    let mut line = String::new();
    let expected_output_id = output.map(|_| json!(expected_id));
    let mut output_bytes = 0;
    let mut output_chunks = 0;
    loop {
        line.clear();
        let n = if output.is_some() {
            (&mut *reader)
                .take(MAX_STREAMED_FRAME_BYTES)
                .read_line(&mut line)
                .await
        } else {
            reader.read_line(&mut line).await
        }
        .with_context(|| format!("I/O error reading JSON-RPC response for '{method}'"))?;
        if n == 0 {
            bail!("croft closed connection before responding to '{method}' ({expected_id})");
        }
        if output.is_some() && n as u64 == MAX_STREAMED_FRAME_BYTES && !line.ends_with('\n') {
            bail!("oversized NDJSON frame from croft during '{method}'");
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let raw: Value = serde_json::from_str(trimmed)
            .with_context(|| format!("malformed NDJSON frame from croft during '{method}'"))?;
        if raw.get("id").is_none() {
            let params = &raw["params"];
            if let Some(callback) = output
                && raw["jsonrpc"] == "2.0"
                && raw["method"] == "notifications/feno.tool_output"
                && params.get("requestId") == expected_output_id.as_ref()
                && let Some(stream @ ("stdout" | "stderr")) = params["stream"].as_str()
                && let Some(text) = params["text"].as_str()
                && !text.is_empty()
                && text.len() <= MAX_OUTPUT_CHUNK_BYTES
                && output_bytes + text.len() <= MAX_OUTPUT_BYTES
                && output_chunks < MAX_OUTPUT_CHUNKS
            {
                output_bytes += text.len();
                output_chunks += 1;
                callback(stream, text);
            }
            continue;
        }
        if raw["id"].is_null() {
            continue;
        }

        let resp: JsonRpcResponse = serde_json::from_value(raw)
            .with_context(|| format!("invalid JSON-RPC response envelope for '{method}'"))?;
        if &resp.id != expected_id {
            continue;
        }

        if let Some(err) = resp.error {
            bail!(
                "croft RPC '{method}' error (code {}): {}",
                err.code,
                err.message
            );
        }

        return resp
            .result
            .ok_or_else(|| anyhow!("croft RPC '{method}' returned neither result nor error"));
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
    use feno_protocol::{CancelledNotificationParams, McpToolInfo};
    use tokio::{
        net::{TcpListener, UnixListener},
        sync::{Notify, oneshot},
    };

    #[tokio::test]
    async fn shell_output_requires_scope_and_matches_only_the_active_request() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (output_tx, mut output_rx) = tokio::sync::mpsc::unbounded_channel();

        let server = tokio::spawn(async move {
            for (name, opted_in) in [
                ("shell.exec", true),
                ("fs.read_range", false),
                ("shell.exec", false),
            ] {
                let (stream, _) = listener.accept().await.unwrap();
                let (r, mut w) = stream.into_split();
                let mut lines = BufReader::new(r).lines();
                let request: JsonRpcRequest =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                assert_eq!(request.params["name"], name);
                assert_eq!(
                    request.params["_meta"]["feno/toolOutput"].as_bool(),
                    opted_in.then_some(true)
                );
                let id = request.id.unwrap();
                for (request_id, stream, text) in [
                    (JsonRpcId::Number(0), "stdout", "wrong request"),
                    (id.clone(), "other", "wrong stream"),
                    (id.clone(), "stdout", "out 🦀"),
                    (id.clone(), "stderr", "err"),
                ] {
                    let notification = json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/feno.tool_output",
                        "params": {
                            "requestId": request_id,
                            "stream": stream,
                            "text": text,
                            "run_id": "from guest",
                        },
                    });
                    w.write_all(format!("{notification}\n").as_bytes())
                        .await
                        .unwrap();
                }
                if opted_in {
                    // The server does not finish the call until the callback saw both chunks.
                    assert_eq!(
                        output_rx.recv().await.unwrap(),
                        ("stdout".to_owned(), "out 🦀".to_owned())
                    );
                    assert_eq!(
                        output_rx.recv().await.unwrap(),
                        ("stderr".to_owned(), "err".to_owned())
                    );
                }
                let response = JsonRpcResponse::ok(id, &ToolCallResult::ok_text("final", None));
                w.write_all(format!("{}\n", serde_json::to_string(&response).unwrap()).as_bytes())
                    .await
                    .unwrap();
            }
            assert!(output_rx.try_recv().is_err());
        });

        let transport = CroftTransport::new(CroftEndpoint::Tcp(addr));
        let call = |name| {
            let transport = &transport;
            async move {
                let result = transport
                    .call_tool(
                        name,
                        "call",
                        &json!({}),
                        Duration::from_secs(2),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap();
                assert_eq!(result.combined_text(), "final");
            }
        };
        with_tool_output(
            Arc::new(move |stream, text| {
                output_tx
                    .send((stream.to_owned(), text.to_owned()))
                    .unwrap();
            }),
            async {
                call("shell.exec").await;
                call("fs.read_range").await;
            },
        )
        .await;
        call("shell.exec").await;
        server.await.unwrap();
    }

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
                                    "hello from croft",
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

        let transport = CroftTransport::new(CroftEndpoint::Unix(sock_path));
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
        assert_eq!(res.combined_text(), "hello from croft");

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

        let transport = Arc::new(CroftTransport::new(CroftEndpoint::Tcp(addr)));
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

        let transport = CroftTransport::new(CroftEndpoint::Tcp(addr));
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

        // 1. Mock guest TSI RPC TCP listener (`feno-croft --listen tcp://127.0.0.1:<port>`).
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
        let transport = CroftTransport::new(CroftEndpoint::Unix(rpc_sock.clone()));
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
