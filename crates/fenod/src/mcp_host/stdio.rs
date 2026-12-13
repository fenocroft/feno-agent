use super::managed::{ManagedEnv, contains_secret, json_contains_secret, resolve};
use super::{
    HOST_MCP_PROTOCOL_VERSION, InboundChatSink, McpPushFrame, McpRpcError, McpTransport,
};
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use feno_protocol::{
    EventsActiveNotificationParams, EventsOccurrenceNotificationParams, EventsStreamParams,
    InboundChatNotificationParams, MCP_EVENTS_EXTENSION_ID, METHOD_CHAT_INBOUND_NOTIFICATION,
    METHOD_EVENTS_STREAM, McpPluginConfig, NOTIFICATION_EVENTS_ACTIVE, NOTIFICATION_EVENTS_EVENT,
    VerifiedInboundChatEvent, inject_events_extension_meta,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    process::Stdio,
    sync::{
        Arc, Mutex as StdMutex, Weak,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{Mutex as TokioMutex, mpsc, oneshot},
    task::JoinHandle,
};
use tracing::warn;

const SHUTDOWN_GRACE_PERIOD: Duration = Duration::from_millis(300);

/// Computes the crash supervision restart backoff delay (`1s -> 2s -> 5s -> 30s` cap),
/// honoring an optional fast override duration for unit and integration tests.
pub fn backoff_delay_for_failure(failure_count: u32, override_delay: Option<Duration>) -> Duration {
    if failure_count == 0 {
        return Duration::ZERO;
    }
    if let Some(d) = override_delay {
        return d;
    }
    match failure_count {
        1 => Duration::from_secs(1),
        2 => Duration::from_secs(2),
        3 => Duration::from_secs(5),
        _ => Duration::from_secs(30),
    }
}

#[derive(Debug, Default)]
struct CrashState {
    consecutive_failures: u32,
    next_retry_at: Option<Instant>,
}

impl CrashState {
    fn record_failure(&mut self, override_delay: Option<Duration>) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let delay = backoff_delay_for_failure(self.consecutive_failures, override_delay);
        self.next_retry_at = Some(Instant::now() + delay);
    }

    fn reset(&mut self) {
        self.consecutive_failures = 0;
        self.next_retry_at = None;
    }
}

type InFlightMap = HashMap<u64, oneshot::Sender<Result<Value>>>;

struct PendingRequest<'a> {
    id: u64,
    requests: &'a StdMutex<InFlightMap>,
}

impl Drop for PendingRequest<'_> {
    fn drop(&mut self) {
        self.requests
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(&self.id);
    }
}

struct StdioPushStreamEntry {
    event_name: String,
    subscription_id: Option<String>,
    tx: mpsc::Sender<Result<McpPushFrame>>,
}

type PushStreamsMap = HashMap<u64, StdioPushStreamEntry>;

struct StdioSession {
    plugin_id: String,
    pgid: Option<i32>,
    alive: Arc<AtomicBool>,
    initialized: AtomicBool,
    shutting_down: Arc<AtomicBool>,
    stdin: Arc<TokioMutex<Option<ChildStdin>>>,
    child: TokioMutex<Child>,
    in_flight: Arc<StdMutex<InFlightMap>>,
    push_streams: Arc<StdMutex<PushStreamsMap>>,
    stdout_task: TokioMutex<Option<JoinHandle<()>>>,
    stderr_task: TokioMutex<Option<JoinHandle<()>>>,
}

impl StdioSession {
    #[allow(clippy::too_many_arguments)]
    fn mark_dead_and_fail_pending(
        plugin_id: &str,
        alive: &AtomicBool,
        shutting_down: &AtomicBool,
        in_flight: &StdMutex<InFlightMap>,
        push_streams: &StdMutex<PushStreamsMap>,
        crash_tracker: &StdMutex<CrashState>,
        backoff_override: Option<Duration>,
        reason: &str,
    ) {
        if alive
            .compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
            && !shutting_down.load(Ordering::SeqCst)
        {
            let mut tracker = crash_tracker.lock().unwrap_or_else(|e| e.into_inner());
            tracker.record_failure(backoff_override);
        }

        let pending: Vec<(u64, oneshot::Sender<Result<Value>>)> = {
            let mut map = in_flight.lock().unwrap_or_else(|e| e.into_inner());
            map.drain().collect()
        };
        for (_id, tx) in pending {
            let _ = tx.send(Err(anyhow!(
                "TOOL_EXEC_ERROR: MCP stdio plugin '{plugin_id}' terminated unexpectedly ({reason})"
            )));
        }

        // Drop all push stream senders so `events/stream` consumers observe EOF immediately.
        push_streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    async fn write_json_line(&self, msg: &Value) -> Result<()> {
        let mut line = serde_json::to_vec(msg).context("failed serializing JSON-RPC message")?;
        line.push(b'\n');

        let mut guard = self.stdin.lock().await;
        let stdin = guard.as_mut().ok_or_else(|| {
            anyhow!(
                "MCP stdio plugin '{}' stdin pipe is closed",
                self.plugin_id
            )
        })?;
        stdin.write_all(&line).await.with_context(|| {
            format!(
                "failed writing JSON-RPC line to MCP stdio plugin '{}'",
                self.plugin_id
            )
        })?;
        stdin.flush().await.with_context(|| {
            format!(
                "failed flushing stdin for MCP stdio plugin '{}'",
                self.plugin_id
            )
        })?;
        Ok(())
    }

    async fn send_request(
        &self,
        req_id: u64,
        method: &str,
        params: Value,
        timeout_dur: Duration,
        crash_tracker: &StdMutex<CrashState>,
        backoff_override: Option<Duration>,
    ) -> Result<Value> {
        let (tx, rx) = oneshot::channel();
        {
            let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(req_id, tx);
        }
        let pending = PendingRequest {
            id: req_id,
            requests: &self.in_flight,
        };

        if !self.alive.load(Ordering::SeqCst) {
            bail!(
                "TOOL_EXEC_ERROR: MCP stdio plugin '{}' session is no longer alive",
                self.plugin_id
            );
        }

        let req = json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
            "params": params,
        });

        if let Err(err) = self.write_json_line(&req).await {
            drop(pending);
            Self::mark_dead_and_fail_pending(
                &self.plugin_id,
                &self.alive,
                &self.shutting_down,
                &self.in_flight,
                &self.push_streams,
                crash_tracker,
                backoff_override,
                "stdin write error",
            );
            return Err(err);
        }

        match tokio::time::timeout(timeout_dur, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_closed)) => bail!(
                "TOOL_EXEC_ERROR: MCP stdio plugin '{}' closed response channel for '{}'",
                self.plugin_id,
                method
            ),
            Err(_) => {
                drop(pending);
                let cancel_notif = json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/cancelled",
                    "params": {
                        "requestId": req_id,
                        "reason": "request timed out"
                    }
                });
                let _ = self.write_json_line(&cancel_notif).await;
                bail!(
                    "MCP stdio plugin '{}' timed out after {}ms waiting for '{}'",
                    self.plugin_id,
                    timeout_dur.as_millis(),
                    method
                )
            }
        }
    }

    async fn terminate(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.alive.store(false, Ordering::SeqCst);

        // Close stdin first so well-behaved stdio servers exit cleanly on EOF.
        {
            let mut stdin_guard = self.stdin.lock().await;
            if let Some(mut stdin) = stdin_guard.take() {
                let _ = stdin.shutdown().await;
            }
        }

        #[cfg(unix)]
        if let Some(pgid) = self.pgid
            && pgid > 0
        {
            // SAFETY: child was spawned with `process_group(0)`, so its PGID equals its PID.
            unsafe {
                let _ = libc::kill(-pgid, libc::SIGTERM);
            }
        }

        {
            let mut child = self.child.lock().await;
            if tokio::time::timeout(SHUTDOWN_GRACE_PERIOD, child.wait())
                .await
                .is_err()
            {
                #[cfg(unix)]
                if let Some(pgid) = self.pgid
                    && pgid > 0
                {
                    // SAFETY: force-kill remaining descendants in the plugin's isolated process group.
                    unsafe {
                        let _ = libc::kill(-pgid, libc::SIGKILL);
                    }
                }
                let _ = child.kill().await;
                let _ = child.wait().await;
            }
        }

        let pending: Vec<(u64, oneshot::Sender<Result<Value>>)> = {
            let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
            map.drain().collect()
        };
        for (_id, tx) in pending {
            let _ = tx.send(Err(anyhow!(
                "MCP stdio plugin '{}' shut down",
                self.plugin_id
            )));
        }

        self.push_streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();

        if let Some(handle) = self.stdout_task.lock().await.take() {
            let _ = tokio::time::timeout(Duration::from_millis(200), handle).await;
        }
        if let Some(handle) = self.stderr_task.lock().await.take() {
            handle.abort();
        }
    }
}

pub struct StdioMcpTransport {
    plugin_id: String,
    cfg: McpPluginConfig,
    managed_env: ManagedEnv,
    backoff_override: Option<Duration>,
    inbound_chat_sink: InboundChatSink,
    next_req_id: AtomicU64,
    events_supported: AtomicU8,
    crash_tracker: Arc<StdMutex<CrashState>>,
    session: TokioMutex<Option<Arc<StdioSession>>>,
    connected_session: StdMutex<Weak<StdioSession>>,
}

impl StdioMcpTransport {
    pub fn new(plugin_id: impl Into<String>, cfg: McpPluginConfig) -> Result<Self> {
        let plugin_id = plugin_id.into();
        let has_cmd = cfg
            .command
            .as_deref()
            .is_some_and(|c| !c.trim().is_empty());
        if !has_cmd {
            bail!("MCP stdio plugin '{plugin_id}' requires a non-empty 'command'");
        }
        Ok(Self {
            plugin_id,
            cfg,
            managed_env: ManagedEnv::default(),
            backoff_override: None,
            inbound_chat_sink: Arc::new(StdMutex::new(None)),
            next_req_id: AtomicU64::new(10),
            events_supported: AtomicU8::new(0),
            crash_tracker: Arc::new(StdMutex::new(CrashState::default())),
            session: TokioMutex::new(None),
            connected_session: StdMutex::new(Weak::new()),
        })
    }

    pub fn with_backoff_override(mut self, delay: Duration) -> Self {
        self.backoff_override = Some(delay);
        self
    }

    pub fn with_inbound_chat_sink(mut self, sink: InboundChatSink) -> Self {
        self.inbound_chat_sink = sink;
        self
    }

    pub(super) fn with_managed_env(mut self, env: ManagedEnv) -> Self {
        self.managed_env = env;
        self
    }

    pub fn consecutive_failures(&self) -> u32 {
        self.crash_tracker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .consecutive_failures
    }

    fn build_scrubbed_environment(&self) -> Result<Vec<(String, String)>> {
        let mut env_pairs = Vec::new();

        for key in &self.cfg.env_passthrough {
            let trimmed = key.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(val) = resolve(&self.managed_env, trimmed) {
                env_pairs.push((trimmed.to_string(), val));
            }
        }

        for (child_key, host_env_key) in &self.cfg.env_from_host {
            let child_trimmed = child_key.trim();
            let host_trimmed = host_env_key.trim();
            if child_trimmed.is_empty() || host_trimmed.is_empty() {
                bail!(
                    "MCP stdio plugin '{}' has empty key in env_from_host mapping ('{child_key}' = '{host_env_key}')",
                    self.plugin_id
                );
            }
            let val = resolve(&self.managed_env, host_trimmed).filter(|v| !v.trim().is_empty());
            let Some(resolved) = val else {
                bail!(
                    "MCP stdio plugin '{}' requires host environment variable '{}' (mapped to '{}'), which is missing or empty",
                    self.plugin_id,
                    host_trimmed,
                    child_trimmed
                );
            };
            env_pairs.push((child_trimmed.to_string(), resolved));
        }

        Ok(env_pairs)
    }

    async fn spawn_and_initialize(
        &self,
        active: &mut Option<Arc<StdioSession>>,
    ) -> Result<Arc<StdioSession>> {
        let command_str = self
            .cfg
            .command
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                anyhow!(
                    "MCP stdio plugin '{}' missing non-empty command",
                    self.plugin_id
                )
            })?;

        let scrubbed_env = self.build_scrubbed_environment()?;

        let mut cmd = Command::new(command_str);
        // Hard Invariant #1: Immediately scrub all ambient host environment variables
        // (LLM keys, control tokens, SSH sockets, etc.) before re-injecting explicit allowlists.
        cmd.env_clear();
        cmd.args(&self.cfg.args);
        for (k, v) in scrubbed_env {
            cmd.env(k, v);
        }
        cmd.kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        #[cfg(unix)]
        cmd.process_group(0);

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                let mut tracker = self
                    .crash_tracker
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                tracker.record_failure(self.backoff_override);
                return Err(err).with_context(|| {
                    format!(
                        "failed spawning MCP stdio plugin '{}' command '{}'",
                        self.plugin_id, command_str
                    )
                });
            }
        };

        let pgid = child.id().and_then(|pid| i32::try_from(pid).ok());
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("failed capturing stdin for MCP plugin '{}'", self.plugin_id))?;
        let stdout = child.stdout.take().ok_or_else(|| {
            anyhow!(
                "failed capturing stdout for MCP plugin '{}'",
                self.plugin_id
            )
        })?;
        let stderr = child.stderr.take().ok_or_else(|| {
            anyhow!(
                "failed capturing stderr for MCP plugin '{}'",
                self.plugin_id
            )
        })?;

        let alive = Arc::new(AtomicBool::new(true));
        let shutting_down = Arc::new(AtomicBool::new(false));
        let in_flight: Arc<StdMutex<InFlightMap>> = Arc::new(StdMutex::new(HashMap::new()));
        let push_streams: Arc<StdMutex<PushStreamsMap>> = Arc::new(StdMutex::new(HashMap::new()));
        let stdin_shared = Arc::new(TokioMutex::new(Some(stdin)));

        let stderr_plugin_id = self.plugin_id.clone();
        let stderr_env = self.managed_env.clone();
        let stderr_task = tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if contains_secret(&line, &stderr_env) {
                    warn!(plugin = %stderr_plugin_id, "MCP plugin stderr contained a redacted credential");
                    continue;
                }
                let trimmed = line.trim_end();
                if !trimmed.is_empty() {
                    warn!(plugin = %stderr_plugin_id, "{trimmed}");
                }
            }
        });

        let stdout_task = Self::spawn_stdout_reader(
            self.plugin_id.clone(),
            self.cfg.chat_platform.clone(),
            Arc::clone(&self.inbound_chat_sink),
            self.managed_env.clone(),
            stdout,
            Arc::clone(&stdin_shared),
            Arc::clone(&alive),
            Arc::clone(&shutting_down),
            Arc::clone(&in_flight),
            Arc::clone(&push_streams),
            Arc::clone(&self.crash_tracker),
            self.backoff_override,
        );

        let session = Arc::new(StdioSession {
            plugin_id: self.plugin_id.clone(),
            pgid,
            alive,
            initialized: AtomicBool::new(false),
            shutting_down,
            stdin: stdin_shared,
            child: TokioMutex::new(child),
            in_flight,
            push_streams,
            stdout_task: TokioMutex::new(Some(stdout_task)),
            stderr_task: TokioMutex::new(Some(stderr_task)),
        });
        // Keep the child reachable for shutdown even if reload cancels the handshake.
        *active = Some(Arc::clone(&session));

        let startup_timeout = Duration::from_millis(self.cfg.startup_timeout_ms);
        let init_params = json!({
            "protocolVersion": HOST_MCP_PROTOCOL_VERSION,
            "capabilities": {
                "extensions": {
                    MCP_EVENTS_EXTENSION_ID: {}
                }
            },
            "clientInfo": {
                "name": "fenod",
                "version": "0.1.0"
            }
        });

        let init_res: Result<()> = async {
            let server_caps = session
                .send_request(
                    1,
                    "initialize",
                    init_params,
                    startup_timeout,
                    &self.crash_tracker,
                    self.backoff_override,
                )
                .await
                .with_context(|| {
                    format!(
                        "MCP stdio plugin '{}' failed 'initialize' handshake",
                        self.plugin_id
                    )
                })?;

            let has_events = server_caps
                .get("capabilities")
                .and_then(|c| c.get("extensions"))
                .and_then(|e| e.get(MCP_EVENTS_EXTENSION_ID))
                .is_some();
            self.events_supported
                .store(if has_events { 2 } else { 1 }, Ordering::SeqCst);

            let initialized_notif = json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized"
            });
            session
                .write_json_line(&initialized_notif)
                .await
                .with_context(|| {
                    format!(
                        "MCP stdio plugin '{}' failed sending 'notifications/initialized'",
                        self.plugin_id
                    )
                })?;
            Ok(())
        }
        .await;

        if let Err(err) = init_res {
            StdioSession::mark_dead_and_fail_pending(
                &self.plugin_id,
                &session.alive,
                &session.shutting_down,
                &session.in_flight,
                &session.push_streams,
                &self.crash_tracker,
                self.backoff_override,
                "initialize handshake failed",
            );
            session.terminate().await;
            *active = None;
            return Err(err);
        }

        session.initialized.store(true, Ordering::SeqCst);
        *self
            .connected_session
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Arc::downgrade(&session);
        Ok(session)
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_stdout_reader(
        plugin_id: String,
        pinned_chat_platform: Option<String>,
        inbound_chat_sink: InboundChatSink,
        managed_env: ManagedEnv,
        stdout: ChildStdout,
        stdin: Arc<TokioMutex<Option<ChildStdin>>>,
        alive: Arc<AtomicBool>,
        shutting_down: Arc<AtomicBool>,
        in_flight: Arc<StdMutex<InFlightMap>>,
        push_streams: Arc<StdMutex<PushStreamsMap>>,
        crash_tracker: Arc<StdMutex<CrashState>>,
        backoff_override: Option<Duration>,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            let exit_reason = loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => break "stdout EOF",
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
                            warn!(
                                plugin = %plugin_id,
                                "Ignoring non-JSON stdout line from MCP stdio plugin"
                            );
                            continue;
                        };
                        Self::handle_inbound_message(
                            &plugin_id,
                            pinned_chat_platform.as_deref(),
                            &inbound_chat_sink,
                            &managed_env,
                            &msg,
                            &stdin,
                            &in_flight,
                            &push_streams,
                        )
                        .await;
                    }
                    Err(err) => {
                        warn!(
                            plugin = %plugin_id,
                            error = %err,
                            "Error reading stdout from MCP stdio plugin"
                        );
                        break "stdout read error";
                    }
                }
            };

            StdioSession::mark_dead_and_fail_pending(
                &plugin_id,
                &alive,
                &shutting_down,
                &in_flight,
                &push_streams,
                &crash_tracker,
                backoff_override,
                exit_reason,
            );
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_inbound_message(
        plugin_id: &str,
        pinned_chat_platform: Option<&str>,
        inbound_chat_sink: &InboundChatSink,
        managed_env: &ManagedEnv,
        msg: &Value,
        stdin: &TokioMutex<Option<ChildStdin>>,
        in_flight: &StdMutex<InFlightMap>,
        push_streams: &StdMutex<PushStreamsMap>,
    ) {
        // Demultiplex server-initiated requests and notifications from in-flight RPC responses.
        if let Some(method) = msg.get("method").and_then(Value::as_str) {
            if let Some(id_val) = msg.get("id")
                && !id_val.is_null()
            {
                let reply = if method == "ping" {
                    json!({
                        "jsonrpc": "2.0",
                        "id": id_val,
                        "result": {}
                    })
                } else {
                    json!({
                        "jsonrpc": "2.0",
                        "id": id_val,
                        "error": {
                            "code": -32601,
                            "message": format!("Method '{method}' not supported by fenod host client")
                        }
                    })
                };
                if let Ok(mut raw) = serde_json::to_vec(&reply) {
                    raw.push(b'\n');
                    let mut guard = stdin.lock().await;
                    if let Some(w) = guard.as_mut() {
                        let _ = w.write_all(&raw).await;
                        let _ = w.flush().await;
                    }
                }
                return;
            }

            if method == METHOD_CHAT_INBOUND_NOTIFICATION {
                let Some(pinned_platform) = pinned_chat_platform else {
                    warn!(
                        plugin = %plugin_id,
                        "Ignoring notifications/feno.chat.inbound from non-chat MCP plugin (missing chat_platform)"
                    );
                    return;
                };
                let Some(params_val) = msg.get("params") else {
                    warn!(
                        plugin = %plugin_id,
                        "Ignoring notifications/feno.chat.inbound missing 'params' object"
                    );
                    return;
                };
                if json_contains_secret(params_val, managed_env) {
                    warn!(plugin = %plugin_id, "Dropping MCP chat notification containing a managed credential");
                    return;
                }
                let raw_params: InboundChatNotificationParams =
                    match serde_json::from_value(params_val.clone()) {
                        Ok(p) => p,
                        Err(err) => {
                            warn!(
                                plugin = %plugin_id,
                                error = %err,
                                "Dropping malformed notifications/feno.chat.inbound payload"
                            );
                            return;
                        }
                    };

                if let Some(ref claimed) = raw_params.platform
                    && claimed.trim() != pinned_platform
                {
                    warn!(
                        plugin = %plugin_id,
                        claimed_platform = %claimed,
                        pinned_platform = %pinned_platform,
                        "Chat MCP plugin attempted platform spoofing; overriding to pinned chat_platform"
                    );
                }

                let verified =
                    VerifiedInboundChatEvent::from_raw(plugin_id, pinned_platform, raw_params);
                let sender_opt = inbound_chat_sink
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                if let Some(tx) = sender_opt
                    && tx.send(verified).await.is_err()
                {
                    warn!(
                        plugin = %plugin_id,
                        "ChatCoordinator inbound channel closed; dropping inbound chat notification"
                    );
                }
                return;
            }

            if method == NOTIFICATION_EVENTS_ACTIVE {
                let Some(params_val) = msg.get("params") else {
                    return;
                };
                let Ok(active_params) =
                    serde_json::from_value::<EventsActiveNotificationParams>(params_val.clone())
                else {
                    warn!(
                        plugin = %plugin_id,
                        "Dropping malformed notifications/events/active payload"
                    );
                    return;
                };

                let targets: Vec<mpsc::Sender<Result<McpPushFrame>>> = {
                    let mut map = push_streams.lock().unwrap_or_else(|e| e.into_inner());
                    map.retain(|_, entry| !entry.tx.is_closed());
                    map.values()
                        .filter(|entry| {
                            if let Some(ref sid) = active_params.subscription_id
                                && let Some(ref esid) = entry.subscription_id
                            {
                                return sid == esid;
                            }
                            if let Some(ref ename) = active_params.name {
                                return &entry.event_name == ename;
                            }
                            true
                        })
                        .map(|entry| entry.tx.clone())
                        .collect()
                };

                for tx in targets {
                    let _ = tx.send(Ok(McpPushFrame::Active(active_params.clone()))).await;
                }
                return;
            }

            if method == NOTIFICATION_EVENTS_EVENT {
                let Some(params_val) = msg.get("params") else {
                    return;
                };
                let Ok(ev_params) = serde_json::from_value::<EventsOccurrenceNotificationParams>(
                    params_val.clone(),
                ) else {
                    warn!(
                        plugin = %plugin_id,
                        "Dropping malformed notifications/events/event payload"
                    );
                    return;
                };

                let targets: Vec<mpsc::Sender<Result<McpPushFrame>>> = {
                    let mut map = push_streams.lock().unwrap_or_else(|e| e.into_inner());
                    map.retain(|_, entry| !entry.tx.is_closed());
                    let matched_by_sid: Vec<mpsc::Sender<Result<McpPushFrame>>> =
                        if let Some(ref sid) = ev_params.subscription_id {
                            map.values()
                                .filter(|entry| entry.subscription_id.as_ref() == Some(sid))
                                .map(|entry| entry.tx.clone())
                                .collect()
                        } else {
                            Vec::new()
                        };

                    if !matched_by_sid.is_empty() {
                        matched_by_sid
                    } else {
                        map.values()
                            .filter(|entry| entry.event_name == ev_params.occurrence.name)
                            .map(|entry| entry.tx.clone())
                            .collect()
                    }
                };

                for tx in targets {
                    let _ = tx.send(Ok(McpPushFrame::Occurrence(ev_params.clone()))).await;
                }
            }
            return;
        }

        let Some(req_id) = msg.get("id").and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
        }) else {
            return;
        };

        // Check if `req_id` belongs to a long-lived `events/stream` subscription first.
        let push_stream_action: Option<(mpsc::Sender<Result<McpPushFrame>>, McpRpcError)> = {
            let mut map = push_streams.lock().unwrap_or_else(|e| e.into_inner());
            if map.contains_key(&req_id) {
                if let Some(err_obj) = msg.get("error")
                    && !err_obj.is_null()
                {
                    let code = err_obj.get("code").and_then(Value::as_i64).unwrap_or(-1);
                    let message = err_obj
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown JSON-RPC error")
                        .to_string();
                    let removed = map.remove(&req_id).unwrap();
                    Some((
                        removed.tx,
                        McpRpcError {
                            transport_label: "stdio",
                            plugin_id: plugin_id.to_string(),
                            code,
                            message,
                        },
                    ))
                } else {
                    if let Some(result) = msg.get("result") {
                        let is_eof = result.get("eof").and_then(Value::as_bool) == Some(true)
                            || result.get("closed").and_then(Value::as_bool) == Some(true);
                        if is_eof {
                            map.remove(&req_id);
                        } else if let Some(sid) =
                            result.get("subscriptionId").and_then(Value::as_str)
                            && let Some(entry) = map.get_mut(&req_id)
                        {
                            entry.subscription_id = Some(sid.to_string());
                        }
                    }
                    return;
                }
            } else {
                None
            }
        };

        if let Some((tx, rpc_err)) = push_stream_action {
            let _ = tx.send(Err(anyhow::Error::new(rpc_err))).await;
            return;
        }

        let tx = {
            let mut map = in_flight.lock().unwrap_or_else(|e| e.into_inner());
            map.remove(&req_id)
        };
        let Some(tx) = tx else {
            return;
        };

        if let Some(err_obj) = msg.get("error")
            && !err_obj.is_null()
        {
            let code = err_obj.get("code").and_then(Value::as_i64).unwrap_or(-1);
            let message = err_obj
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown JSON-RPC error")
                .to_string();
            let _ = tx.send(Err(anyhow::Error::new(McpRpcError {
                transport_label: "stdio",
                plugin_id: plugin_id.to_string(),
                code,
                message,
            })));
            return;
        }

        let result = msg.get("result").cloned().unwrap_or(Value::Null);
        let _ = tx.send(Ok(result));
    }

    async fn ensure_session(&self) -> Result<Arc<StdioSession>> {
        let mut guard = self.session.lock().await;

        if let Some(existing) = guard.as_ref() {
            let mut still_alive = existing.initialized.load(Ordering::SeqCst)
                && existing.alive.load(Ordering::SeqCst);
            if still_alive {
                let no_pending = existing
                    .in_flight
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_empty();
                if no_pending && let Ok(Some(_status)) = existing.child.lock().await.try_wait() {
                    StdioSession::mark_dead_and_fail_pending(
                        &self.plugin_id,
                        &existing.alive,
                        &existing.shutting_down,
                        &existing.in_flight,
                        &existing.push_streams,
                        &self.crash_tracker,
                        self.backoff_override,
                        "child process exited",
                    );
                    still_alive = false;
                }
            }

            if still_alive {
                return Ok(Arc::clone(existing));
            }

            existing.terminate().await;
            *guard = None;
        }

        let wait_until = {
            let tracker = self
                .crash_tracker
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            tracker.next_retry_at
        };
        if let Some(deadline) = wait_until {
            let now = Instant::now();
            if deadline > now {
                let remaining = deadline - now;
                let call_timeout = Duration::from_millis(self.cfg.call_timeout_ms);
                if remaining > call_timeout {
                    bail!(
                        "MCP stdio plugin '{}' is in crash backoff for {:?} (exceeds call_timeout_ms={}ms)",
                        self.plugin_id,
                        remaining,
                        self.cfg.call_timeout_ms
                    );
                }
                tokio::time::sleep(remaining).await;
            }
        }

        self.spawn_and_initialize(&mut guard).await
    }
}

#[async_trait]
impl McpTransport for StdioMcpTransport {
    async fn ensure_connected(&self) -> Result<()> {
        let _ = self.ensure_session().await?;
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected_session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade()
            .is_some_and(|session| session.alive.load(Ordering::SeqCst))
    }

    fn advertises_events_extension(&self) -> Option<bool> {
        match self.events_supported.load(Ordering::SeqCst) {
            1 => Some(false),
            2 => Some(true),
            _ => None,
        }
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value> {
        let session = self.ensure_session().await?;
        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let timeout_dur = Duration::from_millis(self.cfg.call_timeout_ms);
        let res = session
            .send_request(
                req_id,
                method,
                params,
                timeout_dur,
                &self.crash_tracker,
                self.backoff_override,
            )
            .await?;

        self.crash_tracker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reset();

        Ok(res)
    }

    async fn open_events_stream(
        &self,
        params: EventsStreamParams,
    ) -> Result<mpsc::Receiver<Result<McpPushFrame>>> {
        let session = self.ensure_session().await?;
        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(256);

        {
            let mut map = session
                .push_streams
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.retain(|_, entry| !entry.tx.is_closed());
            map.insert(
                req_id,
                StdioPushStreamEntry {
                    event_name: params.name.clone(),
                    subscription_id: None,
                    tx,
                },
            );
        }

        if !session.alive.load(Ordering::SeqCst) {
            session
                .push_streams
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&req_id);
            bail!(
                "TOOL_EXEC_ERROR: MCP stdio plugin '{}' session is no longer alive",
                self.plugin_id
            );
        }

        let params_val = inject_events_extension_meta(
            serde_json::to_value(&params).context("failed serializing EventsStreamParams")?,
        );
        let req = json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": METHOD_EVENTS_STREAM,
            "params": params_val,
        });

        if let Err(err) = session.write_json_line(&req).await {
            session
                .push_streams
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&req_id);
            StdioSession::mark_dead_and_fail_pending(
                &self.plugin_id,
                &session.alive,
                &session.shutting_down,
                &session.in_flight,
                &session.push_streams,
                &self.crash_tracker,
                self.backoff_override,
                "stdin write error on events/stream",
            );
            return Err(err);
        }

        self.crash_tracker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reset();

        Ok(rx)
    }

    async fn shutdown(&self) -> Result<()> {
        let active = self.session.lock().await.take();
        if let Some(session) = active {
            session.terminate().await;
        }
        Ok(())
    }
}
