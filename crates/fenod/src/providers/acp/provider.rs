use super::{
    bridge::{AcpBridgeContext, HostBridgeServer, UpstreamProxyConfig, select_bridge_tools},
    callbacks::AcpCallbackHandler,
    transport::{
        build_remote_http_ws_transport, open_croft_stdio_transport, spawn_host_stdio_transport,
    },
};
use crate::{
    CroftManager, ModelProvider, StreamDeltaCallback,
    croft::{AcpCroftOptions, resolve_acp_config_mounts, resolve_acp_toolchain_mounts},
    mcp_host::secrets as secret_file,
    store::StateStore,
};
use agent_client_protocol::{
    Agent, Client, ConnectTo,
    schema::ProtocolVersion,
    v1::{
        ConnectionTo,
        schema::{
            AuthenticateRequest, CancelNotification, ClientCapabilities,
            ContentBlock as AcpContentBlock, CreateTerminalRequest, FileSystemCapabilities,
            HttpHeader, Implementation, InitializeRequest, KillTerminalRequest, McpServer,
            McpServerHttp, NewSessionRequest, PermissionOptionKind, PromptRequest,
            ReadTextFileRequest, ReleaseTerminalRequest, RequestPermissionOutcome,
            RequestPermissionRequest, RequestPermissionResponse, SelectedPermissionOutcome,
            SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory,
            SessionConfigOptionValue, SessionConfigSelectOptions, SessionNotification,
            SessionUpdate, SetSessionConfigOptionRequest, StopReason as AcpStopReason,
            TerminalOutputRequest, TextContent, WaitForTerminalExitRequest, WriteTextFileRequest,
        },
    },
};
use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use feno_protocol::{
    AcpProviderConfig, AcpSandboxMode, AcpTransportKind, CanonicalTurn, ContentBlock,
    ContextPayload, DeltaKind, FenoAcpExecRequest, GUEST_HOST_BRIDGE_URL, ModelOutput, Role,
    RunMode, RunStreamEvent, StopReason, TokenUsage,
    paths::PlatformPaths,
    ui_api::{
        AcpAgentProbeInfo, DiscoveredModelDto, TestProviderResponse, UiDeltaKind, UiSseEvent,
    },
};
use reqwest::Client as HttpClient;
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

const UI_DELTA_CADENCE: Duration = Duration::from_millis(50);

/// Provider implementing both lightweight text-only `ModelProvider` calls (for `gate_model`,
/// `compactor_model`, and `memory::consolidate`) and full ACP-native worker sessions.
#[derive(Debug, Clone)]
pub struct AcpProvider {
    pub acp: AcpProviderConfig,
    pub base_url: String,
    pub api_key: Option<String>,
    pub secrets: BTreeMap<String, String>,
    pub extra_headers: BTreeMap<String, String>,
    pub model_id: String,
    pub max_context_tokens: i64,
    pub http_client: HttpClient,
}

impl AcpProvider {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        acp: AcpProviderConfig,
        base_url: impl Into<String>,
        api_key: Option<String>,
        secrets: BTreeMap<String, String>,
        extra_headers: BTreeMap<String, String>,
        model_id: impl Into<String>,
        max_context_tokens: i64,
        http_client: HttpClient,
    ) -> Self {
        Self {
            acp,
            base_url: base_url.into(),
            api_key,
            secrets,
            extra_headers,
            model_id: model_id.into(),
            max_context_tokens,
            http_client,
        }
    }

    /// Executes a complete ACP-native worker run (supporting `croft` sandboxed stdio, `host` stdio,
    /// and remote Streamable HTTP / WebSocket transports), streaming updates into FenoCroft's
    /// durable SQLite `run_steps` and SSE event bus.
    pub async fn run_worker_session(
        &self,
        bridge_ctx: AcpBridgeContext,
        croft: Arc<dyn CroftManager>,
        workspace_dir: PathBuf,
        initial_prompt: String,
        socket_dir: PathBuf,
    ) -> Result<()> {
        let sandbox = self.acp.effective_sandbox();
        let startup_timeout = Duration::from_millis(self.acp.startup_timeout_ms);
        let prompt_timeout = Duration::from_millis(self.acp.prompt_timeout_ms);

        match (self.acp.transport, sandbox) {
            (AcpTransportKind::Stdio, AcpSandboxMode::Croft) => {
                let paths = bridge_ctx.store.platform_paths();
                let raw_cmd = self
                    .acp
                    .command
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("ACP stdio provider missing command"))?;
                let toolchain =
                    resolve_acp_toolchain_mounts(raw_cmd, &self.acp.ro_mounts, paths)?;
                let config_mounts = resolve_acp_config_mounts(
                    &self.acp.config_mounts,
                    self.acp.allow_credentials_in_croft,
                    paths,
                )?;

                let upstream_cfg = self.build_upstream_proxy_config();
                let bridge_tools = select_bridge_tools(&bridge_ctx.allowed_tools, true);
                let mut host_bridge_ctx = bridge_ctx.clone();
                host_bridge_ctx.allowed_tools = bridge_tools;

                let needs_bridge = self.acp.effective_expose_mcp_bridge() || upstream_cfg.is_some();
                let (bridge_server, bridge_sock_path) = if needs_bridge {
                    std::fs::create_dir_all(&socket_dir)?;
                    let sock = socket_dir.join(format!("acp-bridge-{}.sock", bridge_ctx.run_id));
                    let srv = HostBridgeServer::start_unix(
                        sock.clone(),
                        host_bridge_ctx,
                        upstream_cfg.clone(),
                    )
                    .await?;
                    (Some(srv), Some(sock))
                } else {
                    (None, None)
                };

                let mut guest_env = BTreeMap::new();
                if let (Some(srv), Some(_up)) = (&bridge_server, &upstream_cfg) {
                    if let Some(url_var) = self
                        .acp
                        .upstream_env_url_var
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        guest_env.insert(
                            url_var.to_string(),
                            format!("{GUEST_HOST_BRIDGE_URL}/upstream"),
                        );
                    }
                    if let Some(key_var) = self
                        .acp
                        .upstream_env_key_var
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        guest_env.insert(key_var.to_string(), srv.bearer_token.clone());
                    }
                }
                if self.acp.allow_credentials_in_croft {
                    for (child_k, host_or_secret) in &self.acp.env_from_host {
                        if let Some(val) =
                            secret_file::resolve_value(&self.secrets, host_or_secret)
                        {
                            guest_env.insert(child_k.clone(), val);
                        }
                    }
                }

                let exec_req = FenoAcpExecRequest {
                    command: toolchain.resolved_command,
                    args: self.acp.args.clone(),
                    env: guest_env,
                    cwd: "/workspace".to_string(),
                };
                let croft_opts = AcpCroftOptions {
                    ro_mounts: toolchain.ro_mounts,
                    config_mounts,
                    extra_path_dirs: toolchain.extra_path_dirs,
                    host_bridge_socket: bridge_sock_path,
                };

                let transport_res = open_croft_stdio_transport(
                    croft.as_ref(),
                    &bridge_ctx.agent_id,
                    &bridge_ctx.run_id,
                    bridge_ctx.mode,
                    bridge_ctx.readonly_worktree.as_deref(),
                    &exec_req,
                    &croft_opts,
                    startup_timeout,
                )
                .await;

                let transport = match transport_res {
                    Ok(t) => t,
                    Err(err) => {
                        if let Some(srv) = bridge_server {
                            srv.shutdown().await;
                        }
                        return Err(err);
                    }
                };

                let mcp_spec = if self.acp.effective_expose_mcp_bridge() {
                    bridge_server.as_ref().map(|srv| {
                        build_mcp_bridge_spec(
                            &format!("{GUEST_HOST_BRIDGE_URL}/mcp"),
                            &srv.bearer_token,
                        )
                    })
                } else {
                    None
                };

                let callbacks = AcpCallbackHandler::new(
                    bridge_ctx.clone(),
                    Arc::clone(&croft),
                    workspace_dir.clone(),
                );
                let run_res = self
                    .drive_worker_connection(
                        transport,
                        callbacks.clone(),
                        PathBuf::from("/workspace"),
                        mcp_spec,
                        initial_prompt,
                        false, // In croft mode, agent runs directly inside /workspace sandbox
                        startup_timeout,
                        prompt_timeout,
                    )
                    .await;

                callbacks.release_all_terminals().await;
                if let Some(srv) = bridge_server {
                    srv.shutdown().await;
                }
                run_res
            }
            (AcpTransportKind::Stdio, AcpSandboxMode::Host) => {
                let bridge_server = if self.acp.effective_expose_mcp_bridge() {
                    let mut host_ctx = bridge_ctx.clone();
                    host_ctx.allowed_tools = select_bridge_tools(&bridge_ctx.allowed_tools, false);
                    Some(HostBridgeServer::start_loopback(host_ctx, None).await?)
                } else {
                    None
                };

                let mut effective_acp = self.acp.clone();
                if let (Some(key_var), Some(key_val)) =
                    (self.acp.upstream_env_key_var.as_deref(), self.api_key.as_deref())
                    && !key_var.trim().is_empty()
                    && !key_val.is_empty()
                    && !effective_acp.env_from_host.contains_key(key_var)
                {
                    effective_acp
                        .env_from_host
                        .insert(key_var.to_string(), key_var.to_string());
                }
                let mut effective_secrets = self.secrets.clone();
                if let (Some(key_var), Some(key_val)) =
                    (self.acp.upstream_env_key_var.as_deref(), self.api_key.as_deref())
                {
                    effective_secrets
                        .entry(key_var.to_string())
                        .or_insert_with(|| key_val.to_string());
                }

                let (transport, child_guard) =
                    match spawn_host_stdio_transport(&effective_acp, &workspace_dir, &effective_secrets) {
                        Ok(pair) => pair,
                        Err(err) => {
                            if let Some(srv) = bridge_server {
                                srv.shutdown().await;
                            }
                            return Err(err);
                        }
                    };

                let mcp_spec = bridge_server.as_ref().and_then(|srv| {
                    srv.tcp_addr.map(|addr| {
                        build_mcp_bridge_spec(&format!("http://{addr}/mcp"), &srv.bearer_token)
                    })
                });

                let callbacks = AcpCallbackHandler::new(
                    bridge_ctx.clone(),
                    Arc::clone(&croft),
                    workspace_dir.clone(),
                );
                let run_res = self
                    .drive_worker_connection(
                        transport,
                        callbacks.clone(),
                        workspace_dir,
                        mcp_spec,
                        initial_prompt,
                        true, // Host mode: advertise croft-backed fs/* and terminal/* capabilities
                        startup_timeout,
                        prompt_timeout,
                    )
                    .await;

                callbacks.release_all_terminals().await;
                child_guard.terminate().await;
                if let Some(srv) = bridge_server {
                    srv.shutdown().await;
                }
                run_res
            }
            (AcpTransportKind::Http | AcpTransportKind::Websocket, _) => {
                let transport = build_remote_http_ws_transport(
                    &self.base_url,
                    self.api_key.as_deref(),
                    &self.extra_headers,
                    startup_timeout,
                )?;
                let callbacks = AcpCallbackHandler::new(
                    bridge_ctx.clone(),
                    Arc::clone(&croft),
                    workspace_dir.clone(),
                );
                let run_res = self
                    .drive_worker_connection(
                        transport,
                        callbacks.clone(),
                        workspace_dir,
                        None,
                        initial_prompt,
                        true,
                        startup_timeout,
                        prompt_timeout,
                    )
                    .await;
                callbacks.release_all_terminals().await;
                run_res
            }
        }
    }

    fn build_upstream_proxy_config(&self) -> Option<UpstreamProxyConfig> {
        if !self.acp.uses_credential_proxy() {
            return None;
        }
        let upstream_base_url = self.acp.upstream_url.as_deref()?.trim().to_string();
        let auth_header = self
            .acp
            .upstream_auth_header
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("authorization")
            .to_string();
        let auth_prefix = self
            .acp
            .upstream_auth_prefix
            .clone()
            .unwrap_or_else(|| {
                if auth_header.eq_ignore_ascii_case("authorization") {
                    "Bearer ".to_string()
                } else {
                    String::new()
                }
            });
        Some(UpstreamProxyConfig {
            upstream_base_url,
            auth_header,
            auth_prefix,
            real_secret: self.api_key.clone().unwrap_or_default(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn drive_worker_connection<T>(
        &self,
        transport: T,
        callbacks: AcpCallbackHandler,
        session_cwd: PathBuf,
        mcp_bridge: Option<McpServer>,
        initial_prompt: String,
        advertise_fs_and_terminal: bool,
        startup_timeout: Duration,
        prompt_timeout: Duration,
    ) -> Result<()>
    where
        T: ConnectTo<Client> + 'static,
    {
        let (update_tx, mut update_rx) = mpsc::unbounded_channel::<SessionUpdate>();

        let cb_perm = callbacks.clone();
        let cb_read = callbacks.clone();
        let cb_write = callbacks.clone();
        let cb_term_create = callbacks.clone();
        let cb_term_out = callbacks.clone();
        let cb_term_wait = callbacks.clone();
        let cb_term_kill = callbacks.clone();
        let cb_term_rel = callbacks.clone();

        let model_id = self.model_id.clone();
        let auth_method_id = self.acp.auth_method_id.clone();
        let extra_config_options = self.acp.config_options.clone();
        let bridge_ctx = callbacks.bridge.clone();

        let connect_result = Client
            .v1()
            .name("fenocroft")
            .on_receive_notification(
                async move |notif: SessionNotification, _cx| {
                    let _ = update_tx.send(notif.update);
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .on_receive_request(
                async move |req: RequestPermissionRequest, responder, cx| {
                    let cb = cb_perm.clone();
                    cx.spawn(async move {
                        let resp = cb.handle_request_permission(req).await;
                        let _ = responder.respond(resp);
                        Ok(())
                    })?;
                    Ok(())
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: ReadTextFileRequest, responder, cx| {
                    let cb = cb_read.clone();
                    cx.spawn(async move {
                        match cb.handle_read_text_file(req).await {
                            Ok(resp) => {
                                let _ = responder.respond(resp);
                            }
                            Err(err) => {
                                let _ = responder.respond_with_error(err);
                            }
                        }
                        Ok(())
                    })?;
                    Ok(())
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: WriteTextFileRequest, responder, cx| {
                    let cb = cb_write.clone();
                    cx.spawn(async move {
                        match cb.handle_write_text_file(req).await {
                            Ok(resp) => {
                                let _ = responder.respond(resp);
                            }
                            Err(err) => {
                                let _ = responder.respond_with_error(err);
                            }
                        }
                        Ok(())
                    })?;
                    Ok(())
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: CreateTerminalRequest, responder, cx| {
                    let cb = cb_term_create.clone();
                    cx.spawn(async move {
                        match cb.handle_create_terminal(req).await {
                            Ok(resp) => {
                                let _ = responder.respond(resp);
                            }
                            Err(err) => {
                                let _ = responder.respond_with_error(err);
                            }
                        }
                        Ok(())
                    })?;
                    Ok(())
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: TerminalOutputRequest, responder, cx| {
                    let cb = cb_term_out.clone();
                    cx.spawn(async move {
                        match cb.handle_terminal_output(req).await {
                            Ok(resp) => {
                                let _ = responder.respond(resp);
                            }
                            Err(err) => {
                                let _ = responder.respond_with_error(err);
                            }
                        }
                        Ok(())
                    })?;
                    Ok(())
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: WaitForTerminalExitRequest, responder, cx| {
                    let cb = cb_term_wait.clone();
                    cx.spawn(async move {
                        match cb.handle_wait_for_terminal_exit(req).await {
                            Ok(resp) => {
                                let _ = responder.respond(resp);
                            }
                            Err(err) => {
                                let _ = responder.respond_with_error(err);
                            }
                        }
                        Ok(())
                    })?;
                    Ok(())
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: KillTerminalRequest, responder, cx| {
                    let cb = cb_term_kill.clone();
                    cx.spawn(async move {
                        match cb.handle_kill_terminal(req).await {
                            Ok(resp) => {
                                let _ = responder.respond(resp);
                            }
                            Err(err) => {
                                let _ = responder.respond_with_error(err);
                            }
                        }
                        Ok(())
                    })?;
                    Ok(())
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async move |req: ReleaseTerminalRequest, responder, cx| {
                    let cb = cb_term_rel.clone();
                    cx.spawn(async move {
                        match cb.handle_release_terminal(req).await {
                            Ok(resp) => {
                                let _ = responder.respond(resp);
                            }
                            Err(err) => {
                                let _ = responder.respond_with_error(err);
                            }
                        }
                        Ok(())
                    })?;
                    Ok(())
                },
                agent_client_protocol::on_receive_request!(),
            )
            .connect_with(transport, |connection: ConnectionTo<Agent>| async move {
                let mut caps = ClientCapabilities::default();
                if advertise_fs_and_terminal {
                    caps = caps
                        .fs(FileSystemCapabilities::new()
                            .read_text_file(true)
                            .write_text_file(bridge_ctx.mode == RunMode::Mutating))
                        .terminal(true);
                }

                let init_req = InitializeRequest::new(ProtocolVersion::V1)
                    .client_capabilities(caps)
                    .client_info(Implementation::new("fenocroft", env!("CARGO_PKG_VERSION")));

                let init_resp = tokio::time::timeout(
                    startup_timeout,
                    connection.send_request(init_req).block_task(),
                )
                .await
                .map_err(|_| {
                    agent_client_protocol::Error::internal_error()
                        .data("ACP initialize timed out")
                })??;

                info!(
                    run_id = %bridge_ctx.run_id,
                    agent = ?init_resp.agent_info.as_ref().map(|i| i.name.as_str()),
                    "ACP session initialized"
                );

                if let Some(ref method_id) = auth_method_id
                    && !method_id.trim().is_empty()
                {
                    let _ = tokio::time::timeout(
                        startup_timeout,
                        connection
                            .send_request(AuthenticateRequest::new(method_id.trim().to_string()))
                            .block_task(),
                    )
                    .await
                    .map_err(|_| {
                        agent_client_protocol::Error::internal_error()
                            .data("ACP authenticate timed out")
                    })??;
                }

                let mut new_sess_req = NewSessionRequest::new(session_cwd);
                if let Some(mcp) = mcp_bridge {
                    new_sess_req = new_sess_req.mcp_servers(vec![mcp]);
                }
                let sess_resp = tokio::time::timeout(
                    startup_timeout,
                    connection.send_request(new_sess_req).block_task(),
                )
                .await
                .map_err(|_| {
                    agent_client_protocol::Error::internal_error()
                        .data("ACP session/new timed out")
                })??;
                let session_id = sess_resp.session_id.clone();

                // Apply requested model via `session/set_config_option` when advertised.
                if let Some(model_opt_id) = find_model_config_option_id(
                    sess_resp.config_options.as_deref().unwrap_or(&[]),
                ) && !model_id.trim().is_empty()
                    && model_id.trim() != "default"
                {
                    let req = SetSessionConfigOptionRequest::new(
                        session_id.clone(),
                        model_opt_id,
                        SessionConfigOptionValue::value_id(model_id.clone()),
                    );
                    if let Err(err) = connection.send_request(req).block_task().await {
                        warn!(
                            run_id = %bridge_ctx.run_id,
                            model = %model_id,
                            error = %err,
                            "ACP agent rejected model config option; continuing with agent default"
                        );
                    }
                }

                for (cfg_k, cfg_v) in &extra_config_options {
                    let req = SetSessionConfigOptionRequest::new(
                        session_id.clone(),
                        cfg_k.clone(),
                        SessionConfigOptionValue::value_id(cfg_v.clone()),
                    );
                    if let Err(err) = connection.send_request(req).block_task().await {
                        warn!(
                            run_id = %bridge_ctx.run_id,
                            config_id = %cfg_k,
                            error = %err,
                            "ACP agent rejected config_option"
                        );
                    }
                }

                // Execute initial prompt + any follow-up steering turns on this live ACP session.
                let mut current_prompt = initial_prompt;
                let mut turn_idx: usize = 0;

                loop {
                    let active_steps = bridge_ctx
                        .store
                        .load_active_steps(&bridge_ctx.run_id)
                        .await
                        .unwrap_or_default();
                    let expected_seq = active_steps.iter().map(|s| s.seq).max().unwrap_or(0) + 1;
                    let _ = bridge_ctx
                        .store
                        .append_ui_event(
                            Some(&bridge_ctx.agent_id),
                            Some(&bridge_ctx.run_id),
                            UiSseEvent::RunStepStarted {
                                agent_id: bridge_ctx.agent_id.clone(),
                                run_id: bridge_ctx.run_id.clone(),
                                step_seq: expected_seq,
                                kind: "MODEL_TURN".into(),
                                created_at: StateStore::now_ms(),
                            },
                        )
                        .await;

                    let t0 = Instant::now();
                    let prompt_req = PromptRequest::new(
                        session_id.clone(),
                        vec![AcpContentBlock::Text(TextContent::new(current_prompt))],
                    );
                    let prompt_fut = connection.send_request(prompt_req).block_task();
                    tokio::pin!(prompt_fut);

                    let mut acc = AcpTurnAccumulator::default();
                    let mut ticks = tokio::time::interval_at(
                        tokio::time::Instant::now() + UI_DELTA_CADENCE,
                        UI_DELTA_CADENCE,
                    );
                    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    let deadline = tokio::time::Instant::now() + prompt_timeout;

                    let stop_reason = loop {
                        tokio::select! {
                            biased;
                            () = bridge_ctx.user_cancel.cancelled() => {
                                let _ = connection.send_notification(CancelNotification::new(session_id.clone()));
                                let _ = tokio::time::timeout(Duration::from_secs(2), &mut prompt_fut).await;
                                return Ok(());
                            }
                            () = bridge_ctx.daemon_shutdown.cancelled() => {
                                let _ = connection.send_notification(CancelNotification::new(session_id.clone()));
                                return Err(agent_client_protocol::Error::internal_error().data("daemon shutting down during ACP prompt"));
                            }
                            () = tokio::time::sleep_until(deadline) => {
                                let _ = connection.send_notification(CancelNotification::new(session_id.clone()));
                                return Err(agent_client_protocol::Error::internal_error().data("ACP prompt timed out"));
                            }
                            Some(update) = update_rx.recv() => {
                                acc.ingest(update, &bridge_ctx, expected_seq);
                            }
                            res = &mut prompt_fut => {
                                let resp = res?;
                                // Drain any buffered updates emitted right before PromptResponse.
                                while let Ok(update) = update_rx.try_recv() {
                                    acc.ingest(update, &bridge_ctx, expected_seq);
                                }
                                break resp.stop_reason;
                            }
                            _ = ticks.tick() => {
                                acc.flush_ui_delta(&bridge_ctx, expected_seq).await;
                            }
                        }
                    };

                    acc.flush_ui_delta(&bridge_ctx, expected_seq).await;

                    let blocks = acc.into_canonical_blocks();
                    let assistant_turn = CanonicalTurn {
                        role: Role::Assistant,
                        blocks: if blocks.is_empty() {
                            vec![ContentBlock::Text {
                                text: format!("[ACP turn finished: {stop_reason:?}]"),
                            }]
                        } else {
                            blocks
                        },
                    };

                    let idem_key = format!("acp:{}:{}:{}", bridge_ctx.run_id, expected_seq, turn_idx);
                    if let Ok(step) = bridge_ctx
                        .store
                        .append_step_with_steering(
                            &bridge_ctx.run_id,
                            "MODEL_TURN",
                            &idem_key,
                            Some(&model_id),
                            assistant_turn,
                            Some(&TokenUsage::default()),
                            t0.elapsed().as_millis() as i64,
                            false,
                        )
                        .await
                    {
                        let (pt, ct, ot) = match bridge_ctx
                            .store
                            .get_run_summary(&bridge_ctx.run_id)
                            .await
                        {
                            Ok(Some(s)) => (s.prompt_tokens, s.cached_tokens, s.completion_tokens),
                            _ => (0, 0, 0),
                        };
                        let _ = bridge_ctx.event_bus.send(RunStreamEvent::StepCommitted {
                            step,
                            prompt_tokens: pt,
                            cached_tokens: ct,
                            completion_tokens: ot,
                        });
                    }

                    if matches!(stop_reason, AcpStopReason::Cancelled)
                        || bridge_ctx.user_cancel.is_cancelled()
                    {
                        break;
                    }

                    // Check if operator steering arrived while the ACP agent was working.
                    match bridge_ctx
                        .store
                        .drain_pending_steering_as_step(&bridge_ctx.run_id)
                        .await
                    {
                        Ok(Some(steer_step)) => {
                            let steer_text = steer_step
                                .turn
                                .blocks
                                .iter()
                                .filter_map(|b| match b {
                                    ContentBlock::Text { text } => Some(text.as_str()),
                                    _ => None,
                                })
                                .collect::<Vec<_>>()
                                .join("\n");
                            let (pt, ct, ot) = match bridge_ctx
                                .store
                                .get_run_summary(&bridge_ctx.run_id)
                                .await
                            {
                                Ok(Some(s)) => {
                                    (s.prompt_tokens, s.cached_tokens, s.completion_tokens)
                                }
                                _ => (0, 0, 0),
                            };
                            let _ = bridge_ctx.event_bus.send(RunStreamEvent::StepCommitted {
                                step: steer_step,
                                prompt_tokens: pt,
                                cached_tokens: ct,
                                completion_tokens: ot,
                            });
                            if steer_text.trim().is_empty() {
                                break;
                            }
                            current_prompt = steer_text;
                            turn_idx += 1;
                        }
                        _ => break,
                    }
                }

                Ok(())
            })
            .await;

        connect_result.map_err(|e| anyhow!("ACP session failed: {e}"))
    }

    /// Lightweight text-only single-turn completion used when an ACP model profile is assigned
    /// to `gate_model`, `compactor_model`, or `memory::consolidate`.
    async fn complete_text_only(
        &self,
        payload: &ContextPayload,
        on_delta: Option<StreamDeltaCallback>,
    ) -> Result<ModelOutput> {
        let prompt_text = render_context_payload_as_prompt(payload);
        let startup_timeout = Duration::from_millis(self.acp.startup_timeout_ms);
        let prompt_timeout = Duration::from_millis(self.acp.prompt_timeout_ms.min(120_000));
        let model_id = self.model_id.clone();

        match self.acp.transport {
            AcpTransportKind::Stdio => {
                let tmp = tempfile::tempdir().context("failed creating scratch dir for ACP text-only turn")?;
                let mut eff = self.acp.clone();
                let mut eff_secrets = self.secrets.clone();
                if let (Some(key_var), Some(key_val)) =
                    (self.acp.upstream_env_key_var.as_deref(), self.api_key.as_deref())
                    && !key_var.trim().is_empty()
                    && !key_val.is_empty()
                {
                    eff.env_from_host
                        .entry(key_var.to_string())
                        .or_insert_with(|| key_var.to_string());
                    eff_secrets
                        .entry(key_var.to_string())
                        .or_insert_with(|| key_val.to_string());
                }
                let (transport, guard) =
                    spawn_host_stdio_transport(&eff, tmp.path(), &eff_secrets)?;
                let res = drive_text_only_connection(
                    transport,
                    tmp.path().to_path_buf(),
                    prompt_text,
                    model_id,
                    self.acp.auth_method_id.clone(),
                    on_delta,
                    startup_timeout,
                    prompt_timeout,
                )
                .await;
                guard.terminate().await;
                res
            }
            AcpTransportKind::Http | AcpTransportKind::Websocket => {
                let transport = build_remote_http_ws_transport(
                    &self.base_url,
                    self.api_key.as_deref(),
                    &self.extra_headers,
                    startup_timeout,
                )?;
                drive_text_only_connection(
                    transport,
                    PathBuf::from("/tmp"),
                    prompt_text,
                    model_id,
                    self.acp.auth_method_id.clone(),
                    on_delta,
                    startup_timeout,
                    prompt_timeout,
                )
                .await
            }
        }
    }
}

#[async_trait]
impl ModelProvider for AcpProvider {
    fn model_id(&self) -> &str {
        &self.model_id
    }

    fn max_context_tokens(&self) -> i64 {
        self.max_context_tokens
    }

    fn as_acp_provider(&self) -> Option<&AcpProvider> {
        Some(self)
    }

    async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        self.complete_text_only(payload, None).await
    }

    async fn complete_streaming(
        &self,
        payload: &ContextPayload,
        on_delta: Option<StreamDeltaCallback>,
    ) -> Result<ModelOutput> {
        self.complete_text_only(payload, on_delta).await
    }
}

#[allow(clippy::too_many_arguments)]
async fn drive_text_only_connection<T>(
    transport: T,
    cwd: PathBuf,
    prompt_text: String,
    model_id: String,
    auth_method_id: Option<String>,
    on_delta: Option<StreamDeltaCallback>,
    startup_timeout: Duration,
    prompt_timeout: Duration,
) -> Result<ModelOutput>
where
    T: ConnectTo<Client> + 'static,
{
    let text_buf = Arc::new(StdMutex::new(String::new()));
    let thought_buf = Arc::new(StdMutex::new(String::new()));
    let text_cb = Arc::clone(&text_buf);
    let thought_cb = Arc::clone(&thought_buf);
    let delta_cb = on_delta.clone();

    let stop_reason = Arc::new(StdMutex::new(StopReason::EndTurn));
    let stop_cb = Arc::clone(&stop_reason);
    let model_opt_val = model_id.clone();

    Client
        .v1()
        .name("fenocroft-gate")
        .on_receive_notification(
            async move |notif: SessionNotification, _cx| {
                match notif.update {
                    SessionUpdate::AgentMessageChunk(chunk) => {
                        if let AcpContentBlock::Text(t) = chunk.content
                            && !t.text.is_empty()
                        {
                            text_cb
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .push_str(&t.text);
                            if let Some(ref cb) = delta_cb {
                                cb(DeltaKind::Text, &t.text);
                            }
                        }
                    }
                    SessionUpdate::AgentThoughtChunk(chunk) => {
                        if let AcpContentBlock::Text(t) = chunk.content
                            && !t.text.is_empty()
                        {
                            thought_cb
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .push_str(&t.text);
                            if let Some(ref cb) = delta_cb {
                                cb(DeltaKind::Reasoning, &t.text);
                            }
                        }
                    }
                    _ => {}
                }
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            async move |req: RequestPermissionRequest, responder, _cx| {
                // Deny all tool permissions in text-only gate/compactor/memory sessions.
                let reject_id = [
                    PermissionOptionKind::RejectOnce,
                    PermissionOptionKind::RejectAlways,
                ]
                .iter()
                .find_map(|kind| {
                    req.options
                        .iter()
                        .find(|opt| opt.kind == *kind)
                        .map(|opt| opt.option_id.clone())
                });
                let resp = match reject_id {
                    Some(id) => RequestPermissionResponse::new(RequestPermissionOutcome::Selected(
                        SelectedPermissionOutcome::new(id),
                    )),
                    None => RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled),
                };
                responder.respond(resp)
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_with(transport, |connection: ConnectionTo<Agent>| async move {
            let init_req = InitializeRequest::new(ProtocolVersion::V1)
                .client_capabilities(ClientCapabilities::default())
                .client_info(Implementation::new("fenocroft", env!("CARGO_PKG_VERSION")));
            tokio::time::timeout(
                startup_timeout,
                connection.send_request(init_req).block_task(),
            )
            .await
            .map_err(|_| {
                agent_client_protocol::Error::internal_error().data("ACP initialize timed out")
            })??;

            if let Some(ref method_id) = auth_method_id
                && !method_id.trim().is_empty()
            {
                let _ = tokio::time::timeout(
                    startup_timeout,
                    connection
                        .send_request(AuthenticateRequest::new(method_id.trim().to_string()))
                        .block_task(),
                )
                .await
                .map_err(|_| {
                    agent_client_protocol::Error::internal_error()
                        .data("ACP authenticate timed out")
                })??;
            }

            let sess_resp = tokio::time::timeout(
                startup_timeout,
                connection
                    .send_request(NewSessionRequest::new(cwd))
                    .block_task(),
            )
            .await
            .map_err(|_| {
                agent_client_protocol::Error::internal_error().data("ACP session/new timed out")
            })??;

            if let Some(model_opt_id) = find_model_config_option_id(
                sess_resp.config_options.as_deref().unwrap_or(&[]),
            ) && !model_opt_val.trim().is_empty()
                && model_opt_val.trim() != "default"
            {
                let _ = connection
                    .send_request(SetSessionConfigOptionRequest::new(
                        sess_resp.session_id.clone(),
                        model_opt_id,
                        SessionConfigOptionValue::value_id(model_opt_val),
                    ))
                    .block_task()
                    .await;
            }

            let prompt_resp = tokio::time::timeout(
                prompt_timeout,
                connection
                    .send_request(PromptRequest::new(
                        sess_resp.session_id,
                        vec![AcpContentBlock::Text(TextContent::new(prompt_text))],
                    ))
                    .block_task(),
            )
            .await
            .map_err(|_| {
                agent_client_protocol::Error::internal_error().data("ACP prompt timed out")
            })??;

            let mapped_stop = match prompt_resp.stop_reason {
                AcpStopReason::MaxTokens => StopReason::MaxTokens,
                _ => StopReason::EndTurn,
            };
            *stop_cb.lock().unwrap_or_else(|e| e.into_inner()) = mapped_stop;
            Ok(())
        })
        .await
        .map_err(|e| anyhow!("ACP text-only completion failed: {e}"))?;

    let mut blocks = Vec::new();
    let reasoning = thought_buf.lock().unwrap_or_else(|e| e.into_inner()).clone();
    if !reasoning.is_empty() {
        blocks.push(ContentBlock::Reasoning {
            text: reasoning,
            signature: None,
        });
    }
    let text = text_buf.lock().unwrap_or_else(|e| e.into_inner()).clone();
    if !text.is_empty() {
        blocks.push(ContentBlock::Text { text });
    }

    Ok(ModelOutput {
        blocks,
        stop_reason: *stop_reason.lock().unwrap_or_else(|e| e.into_inner()),
        usage: TokenUsage::default(),
        model_id,
    })
}

/// Probes an ACP provider (`initialize` + optional `session/new` model discovery) for
/// `POST /v1/config/providers/test` and `GET /v1/models/discover`.
pub async fn probe_acp_provider(
    base_url: &str,
    api_key: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    acp: &AcpProviderConfig,
    secrets: &BTreeMap<String, String>,
    paths: &PlatformPaths,
) -> TestProviderResponse {
    let started = Instant::now();
    let probe_timeout = Duration::from_secs(12);
    let security_posture = acp.security_posture().to_string();

    let resolved_toolchain_mounts = if acp.transport == AcpTransportKind::Stdio
        && acp.effective_sandbox() == AcpSandboxMode::Croft
        && let Some(cmd) = acp.command.as_deref()
    {
        match resolve_acp_toolchain_mounts(cmd, &acp.ro_mounts, paths) {
            Ok(res) => res
                .ro_mounts
                .into_iter()
                .map(|(p, _)| p.display().to_string())
                .collect(),
            Err(err) => {
                return TestProviderResponse {
                    reachable: false,
                    status_code: None,
                    latency_ms: started.elapsed().as_millis() as u64,
                    models: Vec::new(),
                    discovered_models: Vec::new(),
                    message: format!("ACP toolchain/mount validation failed: {err:#}"),
                    acp_agent: None,
                };
            }
        }
    } else {
        Vec::new()
    };

    let probe_res = match acp.transport {
        AcpTransportKind::Stdio => {
            let tmp = match tempfile::tempdir() {
                Ok(t) => t,
                Err(err) => {
                    return TestProviderResponse {
                        reachable: false,
                        status_code: None,
                        latency_ms: started.elapsed().as_millis() as u64,
                        models: Vec::new(),
                        discovered_models: Vec::new(),
                        message: format!("Could not create temp probe directory: {err}"),
                        acp_agent: None,
                    };
                }
            };
            let tmp_cwd = tmp.path().join("workspace");
            let _ = std::fs::create_dir_all(&tmp_cwd);
            let (eff_acp, eff_secrets) = prepare_stdio_probe_env(acp, api_key, secrets);
            let (transport, guard) = match spawn_host_stdio_transport(&eff_acp, &tmp_cwd, &eff_secrets) {
                Ok(pair) => pair,
                Err(err) => {
                    return TestProviderResponse {
                        reachable: false,
                        status_code: None,
                        latency_ms: started.elapsed().as_millis() as u64,
                        models: Vec::new(),
                        discovered_models: Vec::new(),
                        message: format!("Could not spawn ACP command: {err:#}"),
                        acp_agent: None,
                    };
                }
            };
            let r = run_acp_probe_connection(
                transport,
                tmp_cwd,
                acp.auth_method_id.clone(),
                probe_timeout,
            )
            .await;
            guard.terminate().await;
            r
        }
        AcpTransportKind::Http | AcpTransportKind::Websocket => {
            match build_remote_http_ws_transport(base_url, api_key, extra_headers, probe_timeout) {
                Ok(transport) => {
                    run_acp_probe_connection(
                        transport,
                        PathBuf::from("/tmp"),
                        acp.auth_method_id.clone(),
                        probe_timeout,
                    )
                    .await
                }
                Err(err) => Err(err),
            }
        }
    };

    let latency_ms = started.elapsed().as_millis() as u64;
    match probe_res {
        Ok((agent_name, agent_version, auth_methods, discovered_models, discovery_note)) => {
            let discovered_models =
                crate::providers::discovery::normalize_discovered_models(discovered_models);
            let models: Vec<String> = discovered_models.iter().map(|m| m.id.clone()).collect();
            let mut summary = format!("Connected to ACP agent '{agent_name}'");
            if let Some(ref v) = agent_version {
                summary.push_str(&format!(" v{v}"));
            }
            summary.push_str(&format!(" ({latency_ms}ms)"));
            if !models.is_empty() {
                summary.push_str(&format!(" — discovered {} model(s)", models.len()));
            } else if let Some(ref note) = discovery_note {
                summary.push_str(&format!(" — model discovery unavailable ({note})"));
            }
            if !resolved_toolchain_mounts.is_empty() {
                summary.push_str(&format!(
                    "; auto-mounts: {}",
                    resolved_toolchain_mounts.join(", ")
                ));
            }
            TestProviderResponse {
                reachable: true,
                status_code: Some(200),
                latency_ms,
                models,
                discovered_models,
                message: summary,
                acp_agent: Some(AcpAgentProbeInfo {
                    name: agent_name,
                    version: agent_version,
                    auth_methods,
                    resolved_toolchain_mounts,
                    security_posture,
                }),
            }
        }
        Err(err) => TestProviderResponse {
            reachable: false,
            status_code: None,
            latency_ms,
            models: Vec::new(),
            discovered_models: Vec::new(),
            message: format!("ACP connection probe failed ({latency_ms}ms): {err:#}"),
            acp_agent: None,
        },
    }
}

fn prepare_stdio_probe_env(
    acp: &AcpProviderConfig,
    api_key: Option<&str>,
    secrets: &BTreeMap<String, String>,
) -> (AcpProviderConfig, BTreeMap<String, String>) {
    let mut eff = acp.clone();
    let mut eff_secrets = secrets.clone();

    if let (Some(key_var), Some(key_val)) = (acp.upstream_env_key_var.as_deref(), api_key)
        && !key_var.trim().is_empty()
        && !key_val.is_empty()
    {
        eff.env_from_host
            .entry(key_var.to_string())
            .or_insert_with(|| key_var.to_string());
        eff_secrets
            .entry(key_var.to_string())
            .or_insert_with(|| key_val.to_string());
    }

    // For host-mode or opt-in credential-mounted subscription CLIs, include HOME and
    // XDG_CONFIG_HOME alongside PATH when env_passthrough is empty so the adapter can
    // locate its local login state during host-side model discovery. Host mode also passes
    // D-Bus/runtime session vars so keyring-backed CLIs (like Antigravity) can authenticate.
    if eff.env_passthrough.is_empty()
        && (acp.effective_sandbox() == AcpSandboxMode::Host || acp.has_credentials_in_croft())
    {
        eff.env_passthrough = vec![
            "PATH".to_string(),
            "HOME".to_string(),
            "XDG_CONFIG_HOME".to_string(),
        ];
        if acp.effective_sandbox() == AcpSandboxMode::Host {
            eff.env_passthrough.push("XDG_RUNTIME_DIR".to_string());
            eff.env_passthrough
                .push("DBUS_SESSION_BUS_ADDRESS".to_string());
        }
    }

    (eff, eff_secrets)
}

async fn run_acp_probe_connection<T>(
    transport: T,
    cwd: PathBuf,
    auth_method_id: Option<String>,
    timeout: Duration,
) -> Result<(
    String,
    Option<String>,
    Vec<String>,
    Vec<DiscoveredModelDto>,
    Option<String>,
)>
where
    T: ConnectTo<Client> + 'static,
{
    let result_slot = Arc::new(StdMutex::new(None));
    let out_slot = Arc::clone(&result_slot);

    Client
        .v1()
        .name("fenocroft-probe")
        .connect_with(transport, |connection: ConnectionTo<Agent>| async move {
            let init_req = InitializeRequest::new(ProtocolVersion::V1)
                .client_capabilities(ClientCapabilities::default())
                .client_info(Implementation::new("fenocroft", env!("CARGO_PKG_VERSION")));
            let init_resp = tokio::time::timeout(
                timeout,
                connection.send_request(init_req).block_task(),
            )
            .await
            .map_err(|_| {
                agent_client_protocol::Error::internal_error().data("ACP initialize timed out")
            })??;

            let agent_name = init_resp
                .agent_info
                .as_ref()
                .map(|i| i.name.clone())
                .unwrap_or_else(|| "acp-agent".to_string());
            let agent_version = init_resp
                .agent_info
                .as_ref()
                .map(|i| i.version.clone())
                .filter(|v| !v.is_empty());
            let auth_methods: Vec<String> = init_resp
                .auth_methods
                .iter()
                .map(|m| m.id().0.to_string())
                .collect();

            if let Some(ref mid) = auth_method_id
                && !mid.trim().is_empty()
            {
                let _ = tokio::time::timeout(
                    Duration::from_secs(3),
                    connection
                        .send_request(AuthenticateRequest::new(mid.trim().to_string()))
                        .block_task(),
                )
                .await;
            }

            // Best-effort `session/new` to discover selectable models from `config_options`.
            let (models, discovery_note) = match tokio::time::timeout(
                Duration::from_secs(10),
                connection
                    .send_request(NewSessionRequest::new(cwd))
                    .block_task(),
            )
            .await
            {
                Ok(Ok(sess)) => (
                    extract_models_from_config_options(
                        sess.config_options.as_deref().unwrap_or(&[]),
                    ),
                    None,
                ),
                Ok(Err(err)) => (Vec::new(), Some(err.to_string())),
                Err(_) => (Vec::new(), Some("session/new timed out".to_string())),
            };

            *out_slot.lock().unwrap_or_else(|e| e.into_inner()) = Some((
                agent_name,
                agent_version,
                auth_methods,
                models,
                discovery_note,
            ));
            Ok(())
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    result_slot
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .ok_or_else(|| anyhow!("ACP probe completed without initialize response"))
}

fn build_mcp_bridge_spec(url: &str, bearer_token: &str) -> McpServer {
    McpServer::Http(
        McpServerHttp::new("fenocroft", url)
            .headers(vec![HttpHeader::new("Authorization", format!("Bearer {bearer_token}"))]),
    )
}

fn find_model_config_option_id(
    options: &[SessionConfigOption],
) -> Option<agent_client_protocol::v1::schema::SessionConfigId> {
    options
        .iter()
        .find(|opt| {
            matches!(opt.category, Some(SessionConfigOptionCategory::Model))
                || opt.id.0.eq_ignore_ascii_case("model")
        })
        .map(|opt| opt.id.clone())
}

fn extract_models_from_config_options(options: &[SessionConfigOption]) -> Vec<DiscoveredModelDto> {
    let mut models = Vec::new();
    for opt in options {
        let is_model = matches!(opt.category, Some(SessionConfigOptionCategory::Model))
            || opt.id.0.eq_ignore_ascii_case("model");
        if !is_model {
            continue;
        }
        if let SessionConfigKind::Select(select) = &opt.kind {
            let current = select.current_value.0.as_ref();
            match &select.options {
                SessionConfigSelectOptions::Ungrouped(items) => {
                    for item in items {
                        let id = item.value.0.to_string();
                        let display_name = (!item.name.trim().is_empty() && item.name.trim() != id)
                            .then(|| item.name.trim().to_string());
                        models.push(DiscoveredModelDto {
                            is_default: id == current,
                            id,
                            display_name,
                            description: item
                                .description
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string),
                            owned_by: None,
                            context_window: None,
                            max_output_tokens: None,
                        });
                    }
                }
                SessionConfigSelectOptions::Grouped(groups) => {
                    for g in groups {
                        let group_name = (!g.name.trim().is_empty()).then(|| g.name.trim().to_string());
                        for item in &g.options {
                            let id = item.value.0.to_string();
                            let display_name =
                                (!item.name.trim().is_empty() && item.name.trim() != id)
                                    .then(|| item.name.trim().to_string());
                            models.push(DiscoveredModelDto {
                                is_default: id == current,
                                id,
                                display_name,
                                description: item
                                    .description
                                    .as_deref()
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_string),
                                owned_by: group_name.clone(),
                                context_window: None,
                                max_output_tokens: None,
                            });
                        }
                    }
                }
                _ => {}
            }
        }
    }
    models
}

fn render_context_payload_as_prompt(payload: &ContextPayload) -> String {
    let mut out = String::new();
    if !payload.system_instructions.trim().is_empty() {
        out.push_str("# System Instructions\n");
        out.push_str(payload.system_instructions.trim());
        out.push_str("\n\n");
    }
    if !payload.repo_map.trim().is_empty() {
        out.push_str("# Repository Map\n");
        out.push_str(payload.repo_map.trim());
        out.push_str("\n\n");
    }
    if !payload.active_goal_and_notes.trim().is_empty() {
        out.push_str("# Active Goal & Notes\n");
        out.push_str(payload.active_goal_and_notes.trim());
        out.push_str("\n\n");
    }
    for turn in &payload.turns {
        let role = match turn.role {
            Role::User => "User",
            Role::Assistant => "Assistant",
        };
        let mut turn_text = String::new();
        for block in &turn.blocks {
            match block {
                ContentBlock::Text { text } if !text.is_empty() => {
                    if !turn_text.is_empty() {
                        turn_text.push('\n');
                    }
                    turn_text.push_str(text);
                }
                ContentBlock::ToolResult { content, .. } if !content.is_empty() => {
                    if !turn_text.is_empty() {
                        turn_text.push('\n');
                    }
                    turn_text.push_str(content);
                }
                _ => {}
            }
        }
        if !turn_text.is_empty() {
            out.push_str(&format!("## {role}\n{turn_text}\n\n"));
        }
    }
    out.trim().to_string()
}

#[derive(Default)]
struct AcpTurnAccumulator {
    reasoning: String,
    text: String,
    tool_summaries: Vec<String>,
    pending_ui: Option<(UiDeltaKind, String)>,
}

impl AcpTurnAccumulator {
    fn ingest(&mut self, update: SessionUpdate, ctx: &AcpBridgeContext, step_seq: i64) {
        match update {
            SessionUpdate::AgentThoughtChunk(chunk) => {
                if let AcpContentBlock::Text(t) = chunk.content
                    && !t.text.is_empty()
                {
                    self.reasoning.push_str(&t.text);
                    self.push_delta(ctx, step_seq, DeltaKind::Reasoning, &t.text);
                }
            }
            SessionUpdate::AgentMessageChunk(chunk) => {
                if let AcpContentBlock::Text(t) = chunk.content
                    && !t.text.is_empty()
                {
                    self.text.push_str(&t.text);
                    self.push_delta(ctx, step_seq, DeltaKind::Text, &t.text);
                }
            }
            SessionUpdate::ToolCall(tc) => {
                let label = format!("{} ({:?})", tc.title, tc.kind);
                self.tool_summaries.push(format!("[ACP tool] {label}"));
                self.push_delta(ctx, step_seq, DeltaKind::ToolCall, &label);
            }
            SessionUpdate::ToolCallUpdate(update) => {
                if let Some(title) = update.fields.title.as_deref()
                    && !title.is_empty()
                {
                    let status = update
                        .fields
                        .status
                        .map(|s| format!(" [{s:?}]"))
                        .unwrap_or_default();
                    let label = format!("{title}{status}");
                    self.push_delta(ctx, step_seq, DeltaKind::ToolCall, &label);
                }
            }
            other => {
                debug!(run_id = %ctx.run_id, update = ?other, "ignoring non-delta ACP session update");
            }
        }
    }

    fn push_delta(&mut self, ctx: &AcpBridgeContext, step_seq: i64, kind: DeltaKind, text: &str) {
        let _ = ctx.event_bus.send(RunStreamEvent::ModelDelta {
            run_id: ctx.run_id.clone(),
            step_seq,
            kind,
            delta: text.to_string(),
        });
        let ui_kind: UiDeltaKind = kind.into();
        match &mut self.pending_ui {
            Some((k, buf)) if *k == ui_kind => buf.push_str(text),
            slot => {
                *slot = Some((ui_kind, text.to_string()));
            }
        }
    }

    async fn flush_ui_delta(&mut self, ctx: &AcpBridgeContext, step_seq: i64) {
        if let Some((kind, delta)) = self.pending_ui.take() {
            let _ = ctx
                .store
                .append_ui_event(
                    Some(&ctx.agent_id),
                    Some(&ctx.run_id),
                    UiSseEvent::RunStepDelta {
                        agent_id: ctx.agent_id.clone(),
                        run_id: ctx.run_id.clone(),
                        step_seq,
                        kind,
                        delta,
                    },
                )
                .await;
        }
    }

    fn into_canonical_blocks(self) -> Vec<ContentBlock> {
        let mut blocks = Vec::new();
        if !self.reasoning.is_empty() {
            blocks.push(ContentBlock::Reasoning {
                text: self.reasoning,
                signature: None,
            });
        }
        let mut combined = String::new();
        if !self.tool_summaries.is_empty() {
            combined.push_str(&self.tool_summaries.join("\n"));
            if !self.text.is_empty() {
                combined.push_str("\n\n");
            }
        }
        combined.push_str(&self.text);
        if !combined.is_empty() {
            blocks.push(ContentBlock::Text { text: combined });
        }
        blocks
    }
}

/// Helper for assembling the initial worker prompt sent to an ACP agent session.
pub fn build_acp_initial_prompt(
    system_instructions: &str,
    repo_map: &str,
    active_goal_and_notes: &str,
    prior_turns: &[CanonicalTurn],
) -> String {
    let mut payload = ContextPayload {
        system_instructions: system_instructions.to_string(),
        repo_map: repo_map.to_string(),
        active_goal_and_notes: active_goal_and_notes.to_string(),
        tools: Vec::new(),
        turns: prior_turns.to_vec(),
        max_output_tokens: 0,
        temperature: 0.0,
        prompt_cache_key: None,
    };
    if payload.turns.is_empty() {
        payload.turns.push(CanonicalTurn::user_text(
            "Proceed with the active goal described above.",
        ));
    }
    let _ = json!({}); // keep serde_json import clean if needed
    render_context_payload_as_prompt(&payload)
}
