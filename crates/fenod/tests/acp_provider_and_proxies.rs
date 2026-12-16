use agent_client_protocol::{
    Agent, Client,
    schema::ProtocolVersion,
    v1::{
        ConnectionTo,
        schema::{
            AgentCapabilities, ContentBlock as AcpContentBlock, ContentChunk, Implementation,
            InitializeRequest, InitializeResponse, NewSessionRequest, NewSessionResponse,
            PermissionOption, PermissionOptionKind, PromptRequest, PromptResponse,
            RequestPermissionOutcome, RequestPermissionRequest, SessionConfigOption,
            SessionConfigOptionCategory, SessionConfigSelectOption, SessionNotification,
            SessionUpdate, StopReason as AcpStopReason, TextContent, ToolCallUpdate,
            ToolCallUpdateFields, ToolKind,
        },
    },
};
use agent_client_protocol_http::AcpHttpServer;
use anyhow::Result;
use async_trait::async_trait;
use feno_protocol::{
    AcpConfigMount, AcpProviderConfig, AcpSandboxMode, AcpTransportKind, AgentConfig,
    ApprovalDecisionValue, CanonicalTurn, ContentBlock, ContextPayload, CroftConfig, CroftKind,
    DeltaKind, FenoConfig, ModelProfileConfig, NetworkMode, PolicyConfig, ProviderConfig,
    ProviderProtocol, RunMode, ToolCallResult, ToolSpec,
};
use fenod::{
    ContextProvider, CroftManager, DocSearchHit, ModelProvider, RepoSnapshotInfo, ToolCallContext,
    ToolRouter,
    orchestrator::Orchestrator,
    policy::GlobPolicyEvaluator,
    providers::{
        acp::{AcpBridgeContext, AcpProvider, HostBridgeServer, UpstreamProxyConfig},
        build_provider_registry_with_secrets, probe_acp_provider,
    },
    store::StateStore,
};
use reqwest::Client as HttpClient;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Notify, broadcast},
};
use tokio_util::sync::CancellationToken;
use wiremock::{
    Mock, MockServer, Request, ResponseTemplate,
    matchers::{header, method, path},
};

/// Spins up an official `AcpHttpServer` serving both Streamable HTTP+SSE and WebSocket at `/acp`.
async fn spawn_mock_acp_http_server(
    request_permission_on_prompt: bool,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let server = AcpHttpServer::new(move || {
            let ask_perm = request_permission_on_prompt;
            Agent
                .v1()
                .name("mock-acp-agent")
                .on_receive_request(
                    async move |_req: InitializeRequest, responder, _cx| {
                        let resp = InitializeResponse::new(ProtocolVersion::V1)
                            .agent_capabilities(AgentCapabilities::new())
                            .agent_info(Implementation::new("mock-acp-agent", "1.2.3"));
                        responder.respond(resp)
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: NewSessionRequest, responder, _cx| {
                        let model_opt = SessionConfigOption::select(
                            "model",
                            "Model",
                            "claude-sonnet-4-5",
                            vec![
                                SessionConfigSelectOption::new(
                                    "claude-sonnet-4-5",
                                    "Claude Sonnet 4.5",
                                ),
                                SessionConfigSelectOption::new(
                                    "claude-opus-4-5",
                                    "Claude Opus 4.5",
                                ),
                            ],
                        )
                        .category(SessionConfigOptionCategory::Model);

                        let resp = NewSessionResponse::new("sess-mock-1")
                            .config_options(vec![model_opt]);
                        responder.respond(resp)
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |req: PromptRequest, responder, cx: ConnectionTo<Client>| {
                        let sid = req.session_id.clone();
                        let prompt_text = req
                            .prompt
                            .iter()
                            .filter_map(|b| match b {
                                AcpContentBlock::Text(t) => Some(t.text.as_str()),
                                _ => None,
                            })
                            .collect::<Vec<_>>()
                            .join("\n");

                        let _ = cx.send_notification(SessionNotification::new(
                            sid.clone(),
                            SessionUpdate::AgentThoughtChunk(ContentChunk::new(
                                AcpContentBlock::Text(TextContent::new("Planning edit...")),
                            )),
                        ));

                        if ask_perm {
                            let cx_task = cx.clone();
                            cx.spawn(async move {
                                let perm_req = RequestPermissionRequest::new(
                                    sid.clone(),
                                    ToolCallUpdate::new(
                                        "tc-edit-1",
                                        ToolCallUpdateFields::new()
                                            .title("Edit src/main.rs")
                                            .kind(ToolKind::Edit)
                                            .raw_input(json!({ "path": "src/main.rs" })),
                                    ),
                                    vec![
                                        PermissionOption::new(
                                            "opt-allow",
                                            "Allow once",
                                            PermissionOptionKind::AllowOnce,
                                        ),
                                        PermissionOption::new(
                                            "opt-reject",
                                            "Reject once",
                                            PermissionOptionKind::RejectOnce,
                                        ),
                                    ],
                                );
                                let perm_resp = cx_task
                                    .send_request(perm_req)
                                    .block_task()
                                    .await?;

                                let reply = match perm_resp.outcome {
                                    RequestPermissionOutcome::Selected(sel)
                                        if sel.option_id.0.as_ref() == "opt-allow" =>
                                    {
                                        "Approved and applied change."
                                    }
                                    _ => "Permission denied.",
                                };

                                let _ = cx_task.send_notification(SessionNotification::new(
                                    sid,
                                    SessionUpdate::AgentMessageChunk(ContentChunk::new(
                                        AcpContentBlock::Text(TextContent::new(reply)),
                                    )),
                                ));
                                responder.respond(PromptResponse::new(AcpStopReason::EndTurn))
                            })?;
                            return Ok(());
                        }

                        let reply = format!("ACP reply to: {}", prompt_text.lines().last().unwrap_or(""));
                        let _ = cx.send_notification(SessionNotification::new(
                            sid,
                            SessionUpdate::AgentMessageChunk(ContentChunk::new(
                                AcpContentBlock::Text(TextContent::new(reply)),
                            )),
                        ));
                        responder.respond(PromptResponse::new(AcpStopReason::EndTurn))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
        });

    let router = server.into_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (addr, handle)
}

#[tokio::test]
async fn acp_http_and_websocket_transport_probe_and_text_completion() {
    let (addr, _server_handle) = spawn_mock_acp_http_server(false).await;
    let paths = feno_protocol::paths::PlatformPaths::discover();

    for (transport, url) in [
        (AcpTransportKind::Http, format!("http://{addr}/acp")),
        (AcpTransportKind::Websocket, format!("ws://{addr}/acp")),
    ] {
        let acp_cfg = AcpProviderConfig {
            transport,
            sandbox: Some(AcpSandboxMode::Host),
            ..Default::default()
        };

        // 1. Live probe discovers agent info and models from session config_options.
        let probe = probe_acp_provider(
            &url,
            None,
            &BTreeMap::new(),
            &acp_cfg,
            &BTreeMap::new(),
            &paths,
        )
        .await;
        assert!(probe.reachable, "probe failed for {url}: {}", probe.message);
        assert_eq!(
            probe.models,
            vec!["claude-sonnet-4-5", "claude-opus-4-5"]
        );
        let info = probe.acp_agent.expect("acp_agent metadata");
        assert_eq!(info.name, "mock-acp-agent");
        assert_eq!(info.version.as_deref(), Some("1.2.3"));
        assert_eq!(info.security_posture, "host_advisory");

        // 2. ModelProvider text-only completion (used by gate_model / compactor / memory).
        let provider = AcpProvider::new(
            acp_cfg,
            url.clone(),
            None,
            BTreeMap::new(),
            BTreeMap::new(),
            "claude-sonnet-4-5",
            200_000,
            HttpClient::new(),
        );
        let deltas = Arc::new(StdMutex::new(Vec::<(DeltaKind, String)>::new()));
        let deltas_cb = Arc::clone(&deltas);
        let cb: fenod::StreamDeltaCallback = Arc::new(move |kind, chunk| {
            deltas_cb
                .lock()
                .unwrap()
                .push((kind, chunk.to_string()));
        });

        let payload = ContextPayload {
            system_instructions: "You are a triage gate.".into(),
            repo_map: String::new(),
            active_goal_and_notes: String::new(),
            tools: Vec::new(),
            turns: vec![CanonicalTurn::user_text("Should we wake?")],
            max_output_tokens: 256,
            temperature: 0.0,
            prompt_cache_key: None,
        };
        let out = provider
            .complete_streaming(&payload, Some(cb))
            .await
            .expect("ACP complete_streaming should succeed");
        assert!(
            out.blocks
                .iter()
                .any(|b| matches!(b, ContentBlock::Reasoning { text, .. } if text.contains("Planning")))
        );
        assert!(
            out.blocks
                .iter()
                .any(|b| matches!(b, ContentBlock::Text { text } if text.contains("Should we wake?")))
        );
        let captured = deltas.lock().unwrap();
        assert!(captured.iter().any(|(k, _)| *k == DeltaKind::Reasoning));
        assert!(captured.iter().any(|(k, _)| *k == DeltaKind::Text));
    }
}

struct StubToolRouter {
    called_denied: Arc<AtomicBool>,
}

#[async_trait]
impl ToolRouter for StubToolRouter {
    async fn tool_specs(&self, _agent_id: &str, _mode: RunMode) -> Result<Vec<ToolSpec>> {
        Ok(vec![
            ToolSpec {
                name: "memory.search".into(),
                description: "Search memory".into(),
                json_schema: json!({"type": "object"}),
            },
            ToolSpec {
                name: "git.remote.push".into(),
                description: "Push remote".into(),
                json_schema: json!({"type": "object"}),
            },
        ])
    }

    async fn dispatch(
        &self,
        _ctx: &ToolCallContext,
        tool_name: &str,
        _args: &Value,
    ) -> Result<String> {
        if tool_name == "git.remote.push" {
            self.called_denied.store(true, Ordering::SeqCst);
        }
        Ok(format!("dispatched:{tool_name}"))
    }
}

#[tokio::test]
async fn host_bridge_mcp_policy_and_credential_injecting_upstream_proxy() {
    // 1. Mock upstream Anthropic endpoint verifying host secret injection (Zero Secrets in Croft).
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .and(header("x-api-key", "sk-real-host-secret"))
        .respond_with(|req: &Request| {
            // Confirm guest placeholder token was stripped and not forwarded.
            let auth_hdr = req.headers.get("authorization");
            assert!(auth_hdr.is_none(), "guest Authorization header must be stripped");
            ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "injected": "host" }))
        })
        .mount(&upstream)
        .await;

    let tmp = tempfile::tempdir().unwrap();
    let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
    let called_denied = Arc::new(AtomicBool::new(false));
    let router: Arc<dyn ToolRouter> = Arc::new(StubToolRouter {
        called_denied: Arc::clone(&called_denied),
    });
    let policy = Arc::new(
        GlobPolicyEvaluator::from_config(&PolicyConfig {
            autonomous: vec!["memory.*".into()],
            require_approval: vec![],
            deny: vec!["git.remote.*".into()],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        })
        .unwrap(),
    );
    let allowed_tools = router.tool_specs("a1", RunMode::Mutating).await.unwrap();
    let (event_bus, _) = broadcast::channel(64);

    let ctx = AcpBridgeContext {
        store,
        tool_router: router,
        policy,
        allowed_tools,
        agent_id: "a1".into(),
        run_id: "run-bridge-1".into(),
        mode: RunMode::Mutating,
        repo_id: None,
        readonly_worktree: None,
        approval_ttl_ms: 60_000,
        notify_webhooks: vec![],
        http_client: HttpClient::new(),
        event_bus,
        wake_signal: Arc::new(Notify::new()),
        user_cancel: CancellationToken::new(),
        daemon_shutdown: CancellationToken::new(),
    };

    let bridge = HostBridgeServer::start_loopback(
        ctx,
        Some(UpstreamProxyConfig {
            upstream_base_url: upstream.uri(),
            auth_header: "x-api-key".into(),
            auth_prefix: String::new(),
            real_secret: "sk-real-host-secret".into(),
        }),
    )
    .await
    .unwrap();
    let addr = bridge.tcp_addr.unwrap();
    let http = HttpClient::new();

    // Reject unauthenticated proxy call.
    let unauth = http
        .post(format!("http://{addr}/upstream/v1/messages"))
        .header("x-api-key", "wrong-token")
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);

    // Valid guest placeholder token -> host strips it and injects `sk-real-host-secret`.
    let proxied = http
        .post(format!("http://{addr}/upstream/v1/messages"))
        .header("x-api-key", &bridge.bearer_token)
        .json(&json!({ "model": "claude-sonnet-4-5" }))
        .send()
        .await
        .unwrap();
    assert_eq!(proxied.status(), 200);
    let body: Value = proxied.json().await.unwrap();
    assert_eq!(body["injected"], "host");

    // Host MCP Bridge `/mcp` tools/call: autonomous tool succeeds.
    let mcp_ok: Value = http
        .post(format!("http://{addr}/mcp"))
        .bearer_auth(&bridge.bearer_token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "memory.search", "arguments": {} }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mcp_ok["result"]["isError"], false);
    assert_eq!(
        mcp_ok["result"]["content"][0]["text"],
        "dispatched:memory.search"
    );

    // Denied tool must be rejected by PolicyEvaluator without calling ToolRouter.
    let mcp_denied: Value = http
        .post(format!("http://{addr}/mcp"))
        .bearer_auth(&bridge.bearer_token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "git.remote.push", "arguments": {} }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mcp_denied["result"]["isError"], true);
    assert!(
        mcp_denied["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("POLICY_DENIED")
    );
    assert!(!called_denied.load(Ordering::SeqCst));

    bridge.shutdown().await;
}

struct NoopContext;

#[async_trait]
impl ContextProvider for NoopContext {
    async fn refresh_repo(
        &self,
        _agent_id: &str,
        _repo: &feno_protocol::RepoConfig,
    ) -> Result<Option<RepoSnapshotInfo>> {
        Ok(None)
    }
    async fn current_repomap(&self, _agent_id: &str) -> Result<String> {
        Ok(String::new())
    }
    async fn checkout_readonly_worktree(
        &self,
        _repo_id: &str,
        _run_id: &str,
    ) -> Result<(PathBuf, String)> {
        anyhow::bail!("unused")
    }
    async fn cleanup_readonly_worktree(&self, _repo_id: &str, _worktree_path: &Path) -> Result<()> {
        Ok(())
    }
    async fn ensure_primary_workspace(
        &self,
        _agent_id: &str,
        _workspace_dir: &Path,
    ) -> Result<Option<String>> {
        Ok(None)
    }
    async fn search_docs(
        &self,
        _agent_id: &str,
        _repo_id: Option<&str>,
        _query: &str,
        _limit: usize,
    ) -> Result<Vec<DocSearchHit>> {
        Ok(Vec::new())
    }
}

struct NoopCroft;

#[async_trait]
impl CroftManager for NoopCroft {
    async fn list_tools(&self, _agent_id: &str, _mode: RunMode) -> Result<Vec<ToolSpec>> {
        Ok(Vec::new())
    }
    async fn call_tool(
        &self,
        _agent_id: &str,
        _run_id: &str,
        _mode: RunMode,
        _readonly_worktree: Option<&Path>,
        _tool_name: &str,
        _call_id: &str,
        _args: &Value,
        _cancel: CancellationToken,
    ) -> Result<ToolCallResult> {
        anyhow::bail!("unused")
    }
    async fn release_run(&self, _agent_id: &str, _run_id: &str, _mode: RunMode) -> Result<()> {
        Ok(())
    }
    fn active_counts(&self) -> (usize, usize) {
        (0, 0)
    }
}

#[tokio::test]
async fn orchestrator_acp_worker_run_gates_permission_through_sqlite_approvals() {
    let (addr, _server_handle) = spawn_mock_acp_http_server(true).await;

    let tmp = tempfile::tempdir().unwrap();
    let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();

    let cfg = FenoConfig {
        daemon: feno_protocol::DaemonConfig {
            state_db: tmp.path().join("state.db").display().to_string(),
            mirror_dir: tmp.path().join("mirrors").display().to_string(),
            worktree_dir: tmp.path().join("worktrees").display().to_string(),
            socket_dir: tmp.path().join("sockets").display().to_string(),
            routines_dir: None,
            ..Default::default()
        },
        providers: BTreeMap::from([(
            "acp_ws".into(),
            ProviderConfig {
                protocol: ProviderProtocol::Acp,
                base_url: format!("ws://{addr}/acp"),
                api_key_env: String::new(),
                max_concurrency: 2,
                extra_headers: BTreeMap::new(),
                enable_explicit_cache_breakpoints: false,
                acp: Some(AcpProviderConfig {
                    transport: AcpTransportKind::Websocket,
                    sandbox: Some(AcpSandboxMode::Host),
                    ..Default::default()
                }),
            },
        )]),
        models: BTreeMap::from([(
            "acp_primary".into(),
            ModelProfileConfig {
                provider: "acp_ws".into(),
                model: "claude-sonnet-4-5".into(),
                max_context_tokens: 200_000,
                max_output_tokens: 4096,
                temperature: 0.0,
                compaction_trigger_ratio: 0.75,
            },
        )]),
        mcp_plugins: BTreeMap::new(),
        chat: Default::default(),
        agents: vec![AgentConfig {
            id: "acp-worker".into(),
            system_prompt_file: tmp.path().join("prompt.md").display().to_string(),
            gate_model: "acp_primary".into(),
            worker_model: "acp_primary".into(),
            compactor_model: None,
            escalation_model: None,
            escalation_failure_threshold: 3,
            heartbeat_interval: "20m".into(),
            max_steps_per_wake: 5,
            lease_ms: 30_000,
            watch_dirs: vec![],
            croft: CroftConfig {
                kind: CroftKind::Native,
                oci_runtime: None,
                image: String::new(),
                cpus: 2,
                memory_mb: 1024,
                max_ephemeral_workers: 1,
                network_mode: NetworkMode::None,
                allowed_domains: vec![],
            },
            repos: vec![],
            mcp: vec![],
            mcp_events: vec![],
            routines: vec![],
            skills: vec![],
            allow_repo_skills: false,
            memory: Default::default(),
            chat: Default::default(),
            policy: PolicyConfig {
                autonomous: vec!["fs.read_range".into()],
                require_approval: vec!["fs.apply_patch".into()],
                deny: vec![],
                approval_ttl_ms: 60_000,
                notify_webhooks: vec![],
            },
        }],
    };
    cfg.validate().expect("ACP config valid");
    store
        .upsert_agent("acp-worker", "acp-worker", CroftKind::Native, None, None)
        .await
        .unwrap();

    let providers =
        build_provider_registry_with_secrets(&cfg, HttpClient::new(), &BTreeMap::new()).unwrap();
    let wake = Arc::new(Notify::new());
    let router: Arc<dyn ToolRouter> = Arc::new(StubToolRouter {
        called_denied: Arc::new(AtomicBool::new(false)),
    });
    let orchestrator = Arc::new(
        Orchestrator::from_config(
            store.clone(),
            &cfg,
            &providers,
            Arc::new(NoopContext),
            Arc::new(NoopCroft),
            router,
            HttpClient::new(),
            Arc::clone(&wake),
        )
        .unwrap(),
    );

    let run_id = store
        .create_run_with_initial_turn(
            "acp-worker",
            None,
            RunMode::Mutating,
            "Edit src/main.rs via ACP",
            None,
            "Please edit src/main.rs",
        )
        .await
        .unwrap();

    let shutdown = CancellationToken::new();
    let orch_handle = tokio::spawn(Arc::clone(&orchestrator).serve(shutdown.clone()));
    orchestrator.notify();

    // Wait for the ACP permission request to park the run in WAITING_APPROVAL.
    let approval_id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let pending = store.list_pending_approvals(Some(&run_id)).await.unwrap();
            if let Some(item) = pending.into_iter().find(|a| a.run_id == run_id) {
                assert_eq!(item.tool_name, "fs.apply_patch");
                break item.id;
            }
            if let Some(sum) = store.get_run_summary(&run_id).await.unwrap()
                && matches!(sum.state.as_str(), "FAILED" | "COMPLETED" | "CANCELLED")
            {
                let steps = store.load_active_steps(&run_id).await.unwrap();
                panic!("run exited early before approval: {sum:?} steps={steps:?}");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("timed out waiting for approval");
    });

    // Approve via SQLite store and wake the orchestrator.
    store
        .record_approval_decision(
            &approval_id,
            ApprovalDecisionValue::Approved,
            "test-operator",
            Some("LGTM"),
        )
        .await
        .unwrap();
    orchestrator.notify();

    // Wait for run to transition to COMPLETED and verify persisted assistant step.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let summary = store.get_run_summary(&run_id).await.unwrap().unwrap();
            if summary.state == "COMPLETED" {
                break;
            }
            assert_ne!(
                summary.state, "FAILED",
                "run failed unexpectedly: {summary:?}",
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("ACP run should complete after operator approval");

    let steps = store.load_active_steps(&run_id).await.unwrap();
    assert!(steps.iter().any(|s| {
        s.turn.blocks.iter().any(|b| {
            matches!(b, ContentBlock::Text { text } if text.contains("Approved and applied change."))
        })
    }));

    shutdown.cancel();
    let _ = orch_handle.await;

    // Also verify config_mounts policy-bypass validation on full FenoConfig TOML round-trip.
    let mut cfg_with_bypass = cfg;
    cfg_with_bypass.providers.insert(
        "claude_sub".into(),
        ProviderConfig {
            protocol: ProviderProtocol::Acp,
            base_url: String::new(),
            api_key_env: String::new(),
            max_concurrency: 2,
            extra_headers: BTreeMap::new(),
            enable_explicit_cache_breakpoints: false,
            acp: Some(AcpProviderConfig {
                transport: AcpTransportKind::Stdio,
                sandbox: Some(AcpSandboxMode::Croft),
                command: Some("claude-code-acp".into()),
                allow_credentials_in_croft: true,
                config_mounts: vec![AcpConfigMount {
                    host_path: "/opt/claude-sub-config".into(),
                    guest_path: "/tmp/feno-home/.claude".into(),
                    readonly: false,
                }],
                ..Default::default()
            }),
        },
    );
    let toml_str = toml::to_string(&cfg_with_bypass).unwrap();
    let reparsed = FenoConfig::from_toml_str(&toml_str).unwrap();
    assert_eq!(
        reparsed.providers["claude_sub"]
            .acp
            .as_ref()
            .unwrap()
            .security_posture(),
        "croft_credentials_bypass"
    );
}

/// Live E2E test against a locally installed `opencode` binary (`opencode acp`).
/// Run explicitly with:
/// `cargo test -p fenod --test acp_provider_and_proxies live_opencode_acp -- --ignored --nocapture`
#[tokio::test]
#[ignore = "requires local opencode binary and bwrap on host"]
async fn live_opencode_acp_probe_and_croft_sandbox_handshake() {
    let paths = feno_protocol::paths::PlatformPaths::discover();
    let acp_cfg = AcpProviderConfig {
        transport: AcpTransportKind::Stdio,
        sandbox: Some(AcpSandboxMode::Croft),
        command: Some("opencode".into()),
        args: vec!["acp".into()],
        env_passthrough: vec!["PATH".into(), "HOME".into(), "XDG_CONFIG_HOME".into(), "XDG_DATA_HOME".into()],
        ..Default::default()
    };

    // 1. Verify safe parent toolchain auto-mounter resolves `opencode` and its parent prefix.
    let res = fenod::croft::resolve_acp_toolchain_mounts("opencode", &[], &paths).unwrap();
    println!("Resolved opencode command: {}", res.resolved_command);
    println!("Auto-mounted toolchain prefixes: {:?}", res.ro_mounts);
    println!("Extra guest PATH dirs: {:?}", res.extra_path_dirs);
    assert!(
        !res.ro_mounts.is_empty(),
        "expected opencode parent toolchain prefix to be auto-mounted"
    );

    // 2. Run live ACP `initialize` + model discovery probe against `opencode acp`.
    let probe = probe_acp_provider(
        "",
        None,
        &BTreeMap::new(),
        &acp_cfg,
        &BTreeMap::new(),
        &paths,
    )
    .await;
    println!("Live opencode probe result: {probe:#?}");
    assert!(probe.reachable, "opencode acp probe failed: {}", probe.message);
    let info = probe.acp_agent.expect("opencode agent_info present");
    assert!(!info.name.is_empty());

    // 3. Also test launching `opencode acp` INSIDE a real `bwrap` `feno-croft` sandbox over `feno/acp_exec`!
    let tmp = tempfile::tempdir().unwrap();
    let cfg = FenoConfig {
        daemon: feno_protocol::DaemonConfig {
            state_db: tmp.path().join("state.db").display().to_string(),
            mirror_dir: tmp.path().join("mirrors").display().to_string(),
            worktree_dir: tmp.path().join("worktrees").display().to_string(),
            socket_dir: tmp.path().join("sockets").display().to_string(),
            routines_dir: None,
            ..Default::default()
        },
        providers: BTreeMap::new(),
        models: BTreeMap::new(),
        mcp_plugins: BTreeMap::new(),
        chat: Default::default(),
        agents: vec![AgentConfig {
            id: "opencode-croft-test".into(),
            system_prompt_file: tmp.path().join("prompt.md").display().to_string(),
            gate_model: "unused".into(),
            worker_model: "unused".into(),
            compactor_model: None,
            escalation_model: None,
            escalation_failure_threshold: 3,
            heartbeat_interval: "20m".into(),
            max_steps_per_wake: 5,
            lease_ms: 30_000,
            watch_dirs: vec![],
            croft: CroftConfig {
                kind: CroftKind::Native,
                oci_runtime: None,
                image: String::new(),
                cpus: 2,
                memory_mb: 1024,
                max_ephemeral_workers: 1,
                network_mode: NetworkMode::None,
                allowed_domains: vec![],
            },
            repos: vec![],
            mcp: vec![],
            mcp_events: vec![],
            routines: vec![],
            skills: vec![],
            allow_repo_skills: false,
            memory: Default::default(),
            chat: Default::default(),
            policy: PolicyConfig {
                autonomous: vec!["fs.read_range".into()],
                require_approval: vec![],
                deny: vec![],
                approval_ttl_ms: 60_000,
                notify_webhooks: vec![],
            },
        }],
    };
    let croft_mgr = fenod::croft::PodmanCroftManager::from_config(&cfg).unwrap();
    let exec_req = feno_protocol::FenoAcpExecRequest {
        command: res.resolved_command.clone(),
        args: vec!["acp".into()],
        env: BTreeMap::new(),
        cwd: "/workspace".into(),
    };
    let croft_opts = fenod::croft::AcpCroftOptions {
        ro_mounts: res.ro_mounts.clone(),
        config_mounts: vec![],
        extra_path_dirs: res.extra_path_dirs.clone(),
        host_bridge_socket: None,
    };
    let transport = fenod::providers::acp::transport::open_croft_stdio_transport(
        &croft_mgr,
        "opencode-croft-test",
        "run-live-1",
        RunMode::Readonly,
        None,
        &exec_req,
        &croft_opts,
        Duration::from_secs(15),
    )
    .await
    .expect("opening sandboxed opencode ACP stream inside bwrap croft should succeed");

    let agent_name_slot = Arc::new(StdMutex::new(String::new()));
    let slot_cb = Arc::clone(&agent_name_slot);
    Client
        .v1()
        .name("fenocroft-live-test")
        .connect_with(transport, |conn: ConnectionTo<Agent>| async move {
            let init = tokio::time::timeout(
                Duration::from_secs(15),
                conn.send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task(),
            )
            .await
            .map_err(|_| agent_client_protocol::Error::internal_error().data("timeout"))??;
            let name = init
                .agent_info
                .as_ref()
                .map(|i| format!("{} {}", i.name, i.version))
                .unwrap_or_else(|| "unknown".into());
            *slot_cb.lock().unwrap() = name;
            Ok(())
        })
        .await
        .expect("ACP initialize inside bwrap croft should succeed");

    let reported = agent_name_slot.lock().unwrap().clone();
    println!("Sandboxed bwrap croft ACP initialize succeeded: {reported}");
    assert!(!reported.is_empty());

    let _ = croft_mgr
        .release_run("opencode-croft-test", "run-live-1", RunMode::Readonly)
        .await;
}
