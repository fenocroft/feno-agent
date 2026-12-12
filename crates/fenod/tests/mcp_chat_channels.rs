use anyhow::Result;
use async_trait::async_trait;
use axum::body::Body;
use feno_protocol::{
    AgentChatRouteConfig, AgentConfig, AgentMcpAttachment, CanonicalTurn, ChatConfig,
    ChatRbacConfig, ContentBlock, ContextPayload, CroftConfig, CroftKind, McpPluginConfig,
    McpPluginTransportKind, ModelOutput, ModelProfileConfig, NetworkMode, PolicyConfig, RepoConfig,
    Role, RunMode, RunStepDto, RunStreamEvent, StopReason, TokenUsage, ToolCallResult, ToolSpec,
    canonicalize_tool_specs, run_short_code,
};
use fenod::{
    ContextProvider, DocSearchHit, CroftManager, ModelProvider, PolicyEvaluator, PullRequestSpec,
    RepoSnapshotInfo, ScmProvider, ToolRouter,
    chat::ChatCoordinator,
    control::{ControlState, build_authenticated_control_router},
    ingress::IngressEngine,
    mcp_host::{McpPluginManager, McpTransport, StdioMcpTransport},
    orchestrator::{AgentOrchestratorProfile, Orchestrator},
    policy::{GlobPolicyEvaluator, HostAndCroftToolRouter},
    store::{ChatThreadBinding, StateStore},
};
use http::{Request, StatusCode};
use reqwest::Client;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    io::Write as _,
    os::unix::net::UnixStream as StdUnixStream,
    path::{Path, PathBuf},
    process::Command as StdCommand,
    sync::{Arc, Mutex as StdMutex, OnceLock},
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

// ============================================================================
// Compile & Drive `crates/fenod/tests/fixtures/mock_chat_mcp.rs`
// ============================================================================

fn mock_chat_mcp_binary() -> &'static Path {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let fixture_src = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/mock_chat_mcp.rs");
        assert!(
            fixture_src.exists(),
            "missing fixture source at {}",
            fixture_src.display()
        );

        let out_dir = PathBuf::from("/tmp/opencode");
        std::fs::create_dir_all(&out_dir).expect("create /tmp/opencode");
        let out_bin = out_dir.join(format!("mock_chat_mcp_bin_{}", std::process::id()));

        let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
        let out = StdCommand::new(rustc)
            .arg("--edition=2024")
            .arg("-O")
            .arg(&fixture_src)
            .arg("-o")
            .arg(&out_bin)
            .output()
            .expect("failed invoking rustc to compile mock_chat_mcp.rs");
        assert!(
            out.status.success(),
            "failed compiling mock_chat_mcp.rs:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
        out_bin
    })
}

struct MockChatInstance {
    plugin_cfg: McpPluginConfig,
    log_file: PathBuf,
    control_sock: PathBuf,
    ready_file: PathBuf,
}

impl MockChatInstance {
    fn new(
        dir: &Path,
        name: &str,
        chat_platform: Option<&str>,
        supports_live_edits: bool,
    ) -> Self {
        let log_file = dir.join(format!("{name}_calls.jsonl"));
        let control_sock = dir.join(format!("{name}_ctrl.sock"));
        let ready_file = dir.join(format!("{name}.ready"));

        let plugin_cfg = McpPluginConfig {
            transport: McpPluginTransportKind::Stdio,
            command: Some(mock_chat_mcp_binary().to_string_lossy().into_owned()),
            args: vec![
                "--log-file".into(),
                log_file.to_string_lossy().into_owned(),
                "--control-sock".into(),
                control_sock.to_string_lossy().into_owned(),
                "--ready-file".into(),
                ready_file.to_string_lossy().into_owned(),
            ],
            env_passthrough: vec![],
            env_from_host: BTreeMap::new(),
            url: None,
            bearer_token_env: None,
            extra_headers: BTreeMap::new(),
            chat_platform: chat_platform.map(str::to_string),
            supports_live_edits,
            startup_timeout_ms: 5_000,
            call_timeout_ms: 5_000,
            schema_cache_ttl_sec: 3_600,
            max_output_bytes: 16_384,
        };

        Self {
            plugin_cfg,
            log_file,
            control_sock,
            ready_file,
        }
    }

    async fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !self.ready_file.exists() || !self.control_sock.exists() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for mock_chat_mcp ready file {}",
                self.ready_file.display()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn send_control_line(&self, line: &str) {
        let mut stream = StdUnixStream::connect(&self.control_sock)
            .expect("connect to mock_chat_mcp control socket");
        writeln!(stream, "{line}").expect("write control line");
        stream.flush().expect("flush control line");
    }

    fn emit_inbound_notification(&self, params: &Value) {
        let frame = json!({
            "jsonrpc": "2.0",
            "method": "notifications/feno.chat.inbound",
            "params": params,
        });
        let raw = serde_json::to_string(&frame).unwrap();
        self.send_control_line(&format!("EMIT:{raw}"));
    }

    fn release_hold(&self) {
        self.send_control_line("RELEASE_HOLD");
    }

    fn recorded_requests(&self) -> Vec<Value> {
        let Ok(raw) = std::fs::read_to_string(&self.log_file) else {
            return Vec::new();
        };
        raw.lines()
            .filter(|l| !l.trim().is_empty())
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .collect()
    }

    fn recorded_tool_calls(&self, tool_name: &str) -> Vec<Value> {
        self.recorded_requests()
            .into_iter()
            .filter(|req| {
                req.get("method").and_then(Value::as_str) == Some("tools/call")
                    && req["params"].get("name").and_then(Value::as_str) == Some(tool_name)
            })
            .collect()
    }
}

// ============================================================================
// Shared Test Stubs (`CroftManager`, `ContextProvider`, `ModelProvider`)
// ============================================================================

struct GatedCroft {
    enter_notify: Option<Arc<Notify>>,
    release_notify: Option<Arc<Notify>>,
}

impl GatedCroft {
    fn immediate() -> Self {
        Self {
            enter_notify: None,
            release_notify: None,
        }
    }

    fn gated(enter: Arc<Notify>, release: Arc<Notify>) -> Self {
        Self {
            enter_notify: Some(enter),
            release_notify: Some(release),
        }
    }
}

#[async_trait]
impl CroftManager for GatedCroft {
    async fn list_tools(&self, _agent_id: &str, mode: RunMode) -> Result<Vec<ToolSpec>> {
        let mut specs = vec![ToolSpec {
            name: "fs.read_range".into(),
            description: "Read file lines".into(),
            json_schema: json!({"type": "object", "properties": {"path": {"type": "string"}}}),
        }];
        if mode == RunMode::Mutating {
            specs.push(ToolSpec {
                name: "fs.apply_patch".into(),
                description: "Apply file patch".into(),
                json_schema: json!({"type": "object"}),
            });
        }
        Ok(canonicalize_tool_specs(specs))
    }

    async fn call_tool(
        &self,
        _agent_id: &str,
        _run_id: &str,
        _mode: RunMode,
        _readonly_worktree: Option<&Path>,
        tool_name: &str,
        _call_id: &str,
        _args: &Value,
        _cancel: CancellationToken,
    ) -> Result<ToolCallResult> {
        if let Some(ref enter) = self.enter_notify {
            enter.notify_waiters();
        }
        if let Some(ref release) = self.release_notify {
            release.notified().await;
        }
        Ok(ToolCallResult::ok_text(format!("guest_ok:{tool_name}"), None))
    }

    async fn release_run(&self, _agent_id: &str, _run_id: &str, _mode: RunMode) -> Result<()> {
        Ok(())
    }

    fn active_counts(&self) -> (usize, usize) {
        (0, 0)
    }
}

struct StubContext;

#[async_trait]
impl ContextProvider for StubContext {
    async fn refresh_repo(
        &self,
        _agent_id: &str,
        _repo: &RepoConfig,
    ) -> Result<Option<RepoSnapshotInfo>> {
        Ok(None)
    }

    async fn current_repomap(&self, _agent_id: &str) -> Result<String> {
        Ok("src/chat/mod.rs:\n  1: pub struct ChatCoordinator".into())
    }

    async fn checkout_readonly_worktree(
        &self,
        _repo_id: &str,
        run_id: &str,
    ) -> Result<(PathBuf, String)> {
        let p = PathBuf::from("/tmp/opencode").join(format!("wp8-wt-{run_id}"));
        std::fs::create_dir_all(&p)?;
        Ok((p, "deadbeef".into()))
    }

    async fn cleanup_readonly_worktree(&self, _repo_id: &str, worktree_path: &Path) -> Result<()> {
        let _ = std::fs::remove_dir_all(worktree_path);
        Ok(())
    }

    async fn ensure_primary_workspace(
        &self,
        _agent_id: &str,
        workspace_dir: &Path,
    ) -> Result<Option<String>> {
        std::fs::create_dir_all(workspace_dir)?;
        Ok(Some("cafebabe".into()))
    }

    async fn search_docs(
        &self,
        _agent_id: &str,
        _repo_id: Option<&str>,
        _query: &str,
        _limit: usize,
    ) -> Result<Vec<DocSearchHit>> {
        Ok(vec![])
    }
}

struct NoopScm;

#[async_trait]
impl ScmProvider for NoopScm {
    async fn open_pull_request(&self, _spec: &PullRequestSpec) -> Result<String> {
        Ok("{}".into())
    }
}

type ScriptedHandler = Box<dyn Fn(&ContextPayload) -> Result<ModelOutput> + Send + Sync>;

struct ScriptedModel {
    id: String,
    script: StdMutex<VecDeque<ScriptedHandler>>,
    seen_payloads: StdMutex<Vec<ContextPayload>>,
}

impl ScriptedModel {
    fn new(id: &str) -> Self {
        Self {
            id: id.to_string(),
            script: StdMutex::new(VecDeque::new()),
            seen_payloads: StdMutex::new(Vec::new()),
        }
    }

    fn push_output(&self, out: ModelOutput) {
        self.script
            .lock()
            .unwrap()
            .push_back(Box::new(move |_| Ok(out.clone())));
    }

    fn payloads(&self) -> Vec<ContextPayload> {
        self.seen_payloads.lock().unwrap().clone()
    }
}

#[async_trait]
impl ModelProvider for ScriptedModel {
    fn model_id(&self) -> &str {
        &self.id
    }

    fn max_context_tokens(&self) -> i64 {
        128_000
    }

    async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        self.seen_payloads.lock().unwrap().push(payload.clone());
        if let Some(handler) = self.script.lock().unwrap().pop_front() {
            return handler(payload);
        }
        Ok(ModelOutput {
            model_id: self.id.clone(),
            blocks: vec![ContentBlock::Text {
                text: "Completed task.".into(),
            }],
            stop_reason: StopReason::EndTurn,
            usage: TokenUsage {
                prompt_tokens: 200,
                cached_tokens: 180,
                completion_tokens: 20,
            },
        })
    }
}

fn sample_agent_config(id: &str, announce_channels: Vec<String>) -> AgentConfig {
    AgentConfig {
        id: id.to_string(),
        system_prompt_file: "/tmp/nonexistent-wp8-prompt.md".into(),
        gate_model: "worker".into(),
        worker_model: "worker".into(),
        compactor_model: Some("worker".into()),
        escalation_model: None,
        escalation_failure_threshold: 3,
        heartbeat_interval: "20m".into(),
        max_steps_per_wake: 25,
        lease_ms: 60_000,
        watch_dirs: vec![],
        croft: CroftConfig {
            kind: CroftKind::Native,
            oci_runtime: None,
            image: String::new(),
            cpus: 2,
            memory_mb: 1024,
            max_ephemeral_workers: 2,
            network_mode: NetworkMode::None,
            allowed_domains: vec![],
        },
        repos: vec![],
        mcp: vec![],
        mcp_events: vec![],
        routines: vec![],
        skills: feno_protocol::skills::default_skills(),
        allow_repo_skills: true,
        memory: Default::default(),
        chat: AgentChatRouteConfig {
            announce_channels,
            mention_approvers_on_gate: true,
        },
        policy: PolicyConfig {
            autonomous: vec!["fs.*".into()],
            require_approval: vec!["git.remote.push_branch".into()],
            deny: vec!["git.remote.force_push".into()],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    }
}

fn default_model_profile() -> ModelProfileConfig {
    ModelProfileConfig {
        provider: "local".into(),
        model: "worker".into(),
        max_context_tokens: 128_000,
        max_output_tokens: 2048,
        temperature: 0.0,
        compaction_trigger_ratio: 0.75,
    }
}

// ============================================================================
// 1. Tool Visibility Isolation (`feno_chat_tools_hidden_from_llm_test`)
// ============================================================================

#[tokio::test]
async fn feno_chat_tools_hidden_from_llm_test() {
    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let mock = MockChatInstance::new(tmp.path(), "mock_chat", Some("slack"), true);

    let mut plugins = BTreeMap::new();
    plugins.insert("mock_chat".to_string(), mock.plugin_cfg.clone());
    let mgr = McpPluginManager::from_configs(&plugins, Client::new()).unwrap();

    // Raw discovery sees all 5 tools from `mock_chat_mcp`
    let raw_tools = mgr.discover_tools("mock_chat").await.unwrap();
    let raw_names: Vec<&str> = raw_tools.iter().map(|t| t.name.as_str()).collect();
    assert!(raw_names.contains(&"feno_chat.upsert_status"));
    assert!(raw_names.contains(&"feno_chat.prompt_approval"));
    assert!(raw_names.contains(&"feno_chat.finish_run"));
    assert!(raw_names.contains(&"feno_chat.ack_input"));
    assert!(raw_names.contains(&"read_channel_history"));

    let attachments = vec![AgentMcpAttachment {
        plugin: "mock_chat".into(),
        readonly_tools: vec!["*".into()],
        expose_tools: vec!["*".into()],
        trust_readonly_annotations: true,
    }];

    for mode in [RunMode::Mutating, RunMode::Readonly] {
        let specs = mgr.tool_specs_for_agent(&attachments, mode).await.unwrap();
        let names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["mcp.mock_chat.read_channel_history"],
            "mode={mode}: reserved feno_chat.* tools must NEVER leak into LLM tool specs"
        );
        assert!(!names.iter().any(|n| n.contains("feno_chat.")));
    }

    // Even if an LLM hallucinates or is prompt-injected to invoke a reserved `feno_chat.*` tool,
    // `McpPluginManager::dispatch` must reject it before touching the transport.
    let err = mgr
        .dispatch(
            &attachments,
            RunMode::Mutating,
            "mcp.mock_chat.feno_chat.prompt_approval",
            &json!({}),
        )
        .await
        .expect_err("LLM dispatch of reserved feno_chat.* tool must be blocked")
        .to_string();
    assert!(err.contains("reserved orchestrator-only"));

    mgr.shutdown().await;
}

// ============================================================================
// 2. Full-Duplex Stdio Demux (`stdio_inbound_notification_while_call_inflight_test`)
// ============================================================================

#[tokio::test]
async fn stdio_inbound_notification_while_call_inflight_test() {
    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let mock = MockChatInstance::new(tmp.path(), "demux_chat", Some("discord"), true);

    let (inbound_tx, mut inbound_rx) = mpsc::channel(16);
    let sink = Arc::new(StdMutex::new(Some(inbound_tx)));
    let transport = Arc::new(
        StdioMcpTransport::new("demux_chat", mock.plugin_cfg.clone())
            .unwrap()
            .with_inbound_chat_sink(sink),
    );

    transport.ensure_connected().await.unwrap();
    mock.wait_ready().await;

    // Hold a `tools/call` open in flight on `mock_chat_mcp`
    let transport_call = Arc::clone(&transport);
    let rpc_handle = tokio::spawn(async move {
        transport_call
            .request(
                "tools/call",
                json!({
                    "name": "read_channel_history",
                    "arguments": { "hold_until_release": true }
                }),
            )
            .await
    });

    // Wait until `mock_chat_mcp` logs receipt of the in-flight `read_channel_history` request
    let deadline = Instant::now() + Duration::from_secs(3);
    while mock.recorded_tool_calls("read_channel_history").is_empty() {
        assert!(Instant::now() < deadline, "timed out waiting for in-flight tools/call");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !rpc_handle.is_finished(),
        "read_channel_history must remain held open while inbound notifications stream"
    );

    // Use one control connection so the fixture writes all three frames in order:
    // the fixture handles separate connections on different threads.
    let mut control = StdUnixStream::connect(&mock.control_sock).unwrap();
    for idx in 1..=3 {
        let frame = json!({
            "jsonrpc": "2.0",
            "method": "notifications/feno.chat.inbound",
            "params": {
                "actor_id": format!("1849000{idx}"),
                "channel_id": "chan-99",
                "thread_id": "thr-active",
                "source_msg_id": format!("msg-{idx}"),
                "reply_to_msg_id": null,
                "action": {
                    "kind": "thread_message",
                    "text": format!("inbound message #{idx}")
                }
            }
        });
        writeln!(control, "EMIT:{frame}").unwrap();
    }
    drop(control);

    // All 3 inbound events must arrive on `inbound_rx` while `rpc_handle` is STILL in flight!
    for idx in 1..=3 {
        let ev = tokio::time::timeout(Duration::from_secs(3), inbound_rx.recv())
            .await
            .expect("timed out receiving demuxed inbound chat event")
            .expect("inbound channel open");
        assert_eq!(ev.plugin_id, "demux_chat");
        assert_eq!(ev.platform, "discord");
        assert_eq!(ev.actor_id, format!("1849000{idx}"));
        assert_eq!(ev.source_msg_id, format!("msg-{idx}"));
    }
    assert!(
        !rpc_handle.is_finished(),
        "in-flight tools/call must still be waiting prior to RELEASE_HOLD"
    );

    // Release the held RPC call and verify clean JSON-RPC completion without frame corruption
    mock.release_hold();
    let rpc_res = tokio::time::timeout(Duration::from_secs(3), rpc_handle)
        .await
        .expect("rpc call resolved")
        .unwrap()
        .unwrap();
    assert_eq!(rpc_res["content"][0]["text"], "channel_history:ok");

    transport.shutdown().await.unwrap();
}

// ============================================================================
// 3. Platform Anti-Spoofing & RBAC Enforcement (`rbac_and_platform_pinning_test`)
// ============================================================================

#[tokio::test]
async fn rbac_and_platform_pinning_test() {
    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    // Configured as `chat_platform = "whatsapp"`!
    let mock = MockChatInstance::new(tmp.path(), "wa_spoof", Some("whatsapp"), false);

    let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
    store
        .upsert_agent("core-maintainer", "core-maintainer", CroftKind::Native, None, None)
        .await
        .unwrap();

    let run_id = store
        .create_run_with_initial_turn(
            "core-maintainer",
            None,
            RunMode::Mutating,
            "Sensitive push",
            None,
            "Push branch",
        )
        .await
        .unwrap();
    let step = store
        .append_step_with_steering(
            &run_id,
            "MODEL_TURN",
            &format!("model:{run_id}:2:0"),
            Some("worker"),
            CanonicalTurn {
                role: Role::Assistant,
                blocks: vec![ContentBlock::ToolUse {
                    id: "call_push_1".into(),
                    name: "git.remote.push_branch".into(),
                    input: json!({"branch": "fix/auth"}),
                }],
            },
            None,
            5,
            false,
        )
        .await
        .unwrap();
    let approval = store
        .park_for_approval(
            &run_id,
            step.seq,
            "call_push_1",
            "git.remote.push_branch",
            &json!({"branch": "fix/auth"}),
            "Push fix/auth",
            60_000,
            None,
        )
        .await
        .unwrap();

    let mut plugins = BTreeMap::new();
    plugins.insert("wa_spoof".to_string(), mock.plugin_cfg.clone());
    let mcp_mgr = Arc::new(McpPluginManager::from_configs(&plugins, Client::new()).unwrap());

    let agent_cfg = sample_agent_config("core-maintainer", vec![]);
    let model: Arc<dyn ModelProvider> = Arc::new(ScriptedModel::new("worker"));
    let mut gates = HashMap::new();
    gates.insert("core-maintainer".to_string(), Arc::clone(&model));
    let wake = Arc::new(Notify::new());
    let ingress = Arc::new(
        IngressEngine::new(store.clone(), std::slice::from_ref(&agent_cfg), gates, Arc::clone(&wake))
            .unwrap(),
    );
    let croft: Arc<dyn CroftManager> = Arc::new(GatedCroft::immediate());
    let ctx: Arc<dyn ContextProvider> = Arc::new(StubContext);
    let router: Arc<dyn ToolRouter> = Arc::new(
        HostAndCroftToolRouter::new(
            store.clone(),
            Arc::clone(&ctx),
            Arc::clone(&croft),
            Arc::new(NoopScm),
            tmp.path().join("ws"),
            std::slice::from_ref(&agent_cfg),
        )
        .with_mcp_plugins(Arc::clone(&mcp_mgr)),
    );
    let policy: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap());
    let orchestrator = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg.clone(),
            system_instructions: "sys".into(),
            worker_model: Arc::clone(&model),
            worker_profile: default_model_profile(),
            compactor_model: model,
            compactor_profile: default_model_profile(),
            escalation_model: None,
            escalation_profile: None,
            policy,
        }],
        ctx,
        croft,
        router,
        tmp.path().join("ws"),
        Client::new(),
        wake,
    ));

    // Only `slack:U049ADMIN` is an approver — `whatsapp:U049ADMIN` is NOT!
    let chat_cfg = ChatConfig {
        status_edit_interval_ms: 3_000,
        diff_preview_max_chars: 1_800,
        rbac: ChatRbacConfig {
            approvers: vec!["slack:U049ADMIN".into()],
            steerers: vec![],
            viewers: vec!["*".into()],
        },
    };
    let coordinator = ChatCoordinator::new(
        store.clone(),
        ingress,
        orchestrator,
        Arc::clone(&mcp_mgr),
        chat_cfg,
        &[agent_cfg],
    );

    let shutdown = CancellationToken::new();
    let handles = coordinator.spawn(shutdown.clone());
    mock.wait_ready().await;

    // Compromised WhatsApp plugin attempts to spoof `"platform": "slack", "actor_id": "U049ADMIN"`!
    mock.emit_inbound_notification(&json!({
        "platform": "slack",
        "actor_id": "U049ADMIN",
        "channel_id": "+16035550199",
        "thread_id": null,
        "source_msg_id": "wamid-spoof-99",
        "reply_to_msg_id": null,
        "action": {
            "kind": "approval_decision",
            "approval_id": approval.id,
            "approved": true,
            "note": "spoofed approval"
        }
    }));

    // Wait for `feno_chat.ack_input(..., "no_entry")`
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let acks = mock.recorded_tool_calls("feno_chat.ack_input");
        if !acks.is_empty() {
            assert_eq!(acks[0]["params"]["arguments"]["message_id"], "wamid-spoof-99");
            assert_eq!(acks[0]["params"]["arguments"]["reaction"], "no_entry");
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting for no_entry ack");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Verify `approvals` row is untouched (`PENDING`) and run remains `WAITING_APPROVAL`!
    let pending = store.list_pending_approvals(Some(&run_id)).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, approval.id);
    assert_eq!(pending[0].decision, "PENDING");
    let run_sum = store.get_run_summary(&run_id).await.unwrap().unwrap();
    assert_eq!(run_sum.state, "WAITING_APPROVAL");

    shutdown.cancel();
    for h in handles {
        let _ = h.await;
    }
    mcp_mgr.shutdown().await;
}

// ============================================================================
// 4. Coalescing Rate-Limit Test (`status_edit_coalescing_test`)
// ============================================================================

#[tokio::test]
async fn status_edit_coalescing_test() {
    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let live_mock = MockChatInstance::new(tmp.path(), "slack_live", Some("slack"), true);
    let quiet_mock = MockChatInstance::new(tmp.path(), "wa_quiet", Some("whatsapp"), false);

    let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
    store
        .upsert_agent("core-maintainer", "core-maintainer", CroftKind::Native, None, None)
        .await
        .unwrap();
    let run_id = store
        .create_run_with_initial_turn(
            "core-maintainer",
            None,
            RunMode::Mutating,
            "Coalesce rapid tool steps",
            None,
            "Run checks",
        )
        .await
        .unwrap();
    // Claim run so state == RUNNING (and drain initial RUN_STARTED outbox before the 15-step burst
    // or test the 15 rapid step events directly on the bound channels!)
    let _claimed = store
        .claim_next_run_for_agent("core-maintainer", 2, 60_000)
        .await
        .unwrap()
        .unwrap();
    // Mark initial RUN_STARTED delivered so this test specifically measures the 15-step burst!
    for rec in store.list_due_outbox(StateStore::now_ms(), 10).await.unwrap() {
        store.mark_outbox_delivered(rec.id).await.unwrap();
    }

    let short_code = run_short_code(&run_id);
    store
        .upsert_chat_thread_binding(&ChatThreadBinding {
            run_id: run_id.clone(),
            short_code: short_code.clone(),
            plugin_id: "slack_live".into(),
            platform: "slack".into(),
            channel_id: "C06LIVE".into(),
            thread_id: "thr-existing".into(),
            status_msg_id: Some("msg-existing".into()),
            created_by_actor: None,
            updated_at: StateStore::now_ms(),
        })
        .await
        .unwrap();
    store
        .upsert_chat_thread_binding(&ChatThreadBinding {
            run_id: run_id.clone(),
            short_code,
            plugin_id: "wa_quiet".into(),
            platform: "whatsapp".into(),
            channel_id: "+16035550199".into(),
            thread_id: String::new(),
            status_msg_id: None,
            created_by_actor: None,
            updated_at: StateStore::now_ms(),
        })
        .await
        .unwrap();

    let mut plugins = BTreeMap::new();
    plugins.insert("slack_live".to_string(), live_mock.plugin_cfg.clone());
    plugins.insert("wa_quiet".to_string(), quiet_mock.plugin_cfg.clone());
    let mcp_mgr = Arc::new(McpPluginManager::from_configs(&plugins, Client::new()).unwrap());

    let agent_cfg = sample_agent_config("core-maintainer", vec![]);
    let model: Arc<dyn ModelProvider> = Arc::new(ScriptedModel::new("worker"));
    let mut gates = HashMap::new();
    gates.insert("core-maintainer".to_string(), Arc::clone(&model));
    let wake = Arc::new(Notify::new());
    let ingress = Arc::new(
        IngressEngine::new(store.clone(), std::slice::from_ref(&agent_cfg), gates, Arc::clone(&wake))
            .unwrap(),
    );
    let croft: Arc<dyn CroftManager> = Arc::new(GatedCroft::immediate());
    let ctx: Arc<dyn ContextProvider> = Arc::new(StubContext);
    let router: Arc<dyn ToolRouter> = Arc::new(
        HostAndCroftToolRouter::new(
            store.clone(),
            Arc::clone(&ctx),
            Arc::clone(&croft),
            Arc::new(NoopScm),
            tmp.path().join("ws"),
            std::slice::from_ref(&agent_cfg),
        )
        .with_mcp_plugins(Arc::clone(&mcp_mgr)),
    );
    let policy: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap());
    let orchestrator = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg.clone(),
            system_instructions: "sys".into(),
            worker_model: Arc::clone(&model),
            worker_profile: default_model_profile(),
            compactor_model: model,
            compactor_profile: default_model_profile(),
            escalation_model: None,
            escalation_profile: None,
            policy,
        }],
        ctx,
        croft,
        router,
        tmp.path().join("ws"),
        Client::new(),
        wake,
    ));

    let chat_cfg = ChatConfig {
        status_edit_interval_ms: 450,
        diff_preview_max_chars: 1_800,
        rbac: ChatRbacConfig::default(),
    };
    let coordinator = ChatCoordinator::new(
        store.clone(),
        ingress,
        Arc::clone(&orchestrator),
        Arc::clone(&mcp_mgr),
        chat_cfg,
        &[agent_cfg],
    );

    let shutdown = CancellationToken::new();
    let handles = coordinator.spawn(shutdown.clone());
    live_mock.wait_ready().await;
    quiet_mock.wait_ready().await;
    // Allow outbound subscriber loop to attach to `orchestrator.subscribe_events()`
    tokio::time::sleep(Duration::from_millis(25)).await;

    // Emit 15 rapid step events inside < 400 ms!
    let burst_start = Instant::now();
    for seq in 2..=16 {
        orchestrator.publish_event(RunStreamEvent::StepCommitted {
            step: RunStepDto {
                run_id: run_id.clone(),
                seq,
                kind: "MODEL_TURN".into(),
                model_id: Some("worker".into()),
                turn: CanonicalTurn {
                    role: Role::Assistant,
                    blocks: vec![ContentBlock::ToolUse {
                        id: format!("call_{seq}"),
                        name: "fs.read_range".into(),
                        input: json!({"path": format!("src/file_{seq}.rs")}),
                    }],
                },
                duration_ms: Some(3),
                created_at: StateStore::now_ms(),
            },
            prompt_tokens: 1_000,
            cached_tokens: 920,
            completion_tokens: 20,
        });
        tokio::time::sleep(Duration::from_millis(8)).await;
    }
    assert!(
        burst_start.elapsed() < Duration::from_millis(400),
        "15 step events must be emitted within 400ms, took {:?}",
        burst_start.elapsed()
    );

    // Wait past the 450ms coalescing interval so any trailing flush completes
    tokio::time::sleep(Duration::from_millis(600)).await;

    let live_upserts = live_mock.recorded_tool_calls("feno_chat.upsert_status");
    let quiet_upserts = quiet_mock.recorded_tool_calls("feno_chat.upsert_status");

    assert!(
        !live_upserts.is_empty() && live_upserts.len() <= 2,
        "live-edit plugin must receive at most 2 upsert_status calls (initial + trailing flush), got {}",
        live_upserts.len()
    );
    let last_upsert = live_upserts.last().unwrap();
    assert_eq!(last_upsert["params"]["arguments"]["step_current"], 16);
    assert_eq!(last_upsert["params"]["arguments"]["cache_hit_pct"], 92);

    assert_eq!(
        quiet_upserts.len(),
        0,
        "supports_live_edits=false plugin must receive 0 intermediate step calls"
    );

    shutdown.cancel();
    for h in handles {
        let _ = h.await;
    }
    mcp_mgr.shutdown().await;
}

// ============================================================================
// 5. Interactive + Text-Fallback Approval Round-Trip (`chat_approval_and_denial_note_test`)
// ============================================================================

#[tokio::test]
async fn chat_approval_and_denial_note_test() {
    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let wa_mock = MockChatInstance::new(tmp.path(), "whatsapp_chat", Some("whatsapp"), false);

    let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
    store
        .upsert_agent("core-maintainer", "core-maintainer", CroftKind::Native, None, None)
        .await
        .unwrap();

    let mut plugins = BTreeMap::new();
    plugins.insert("whatsapp_chat".to_string(), wa_mock.plugin_cfg.clone());
    let mcp_mgr = Arc::new(McpPluginManager::from_configs(&plugins, Client::new()).unwrap());

    let agent_cfg = sample_agent_config(
        "core-maintainer",
        vec!["whatsapp_chat:+16035550199".into()],
    );

    let model = Arc::new(ScriptedModel::new("worker"));
    // Turn 1: Assistant requests approval-gated `git.remote.push_branch`
    model.push_output(ModelOutput {
        model_id: "worker".into(),
        blocks: vec![ContentBlock::ToolUse {
            id: "call_push_gate_1".into(),
            name: "git.remote.push_branch".into(),
            input: json!({"branch": "fix/proxy-ipv6-ula"}),
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage {
            prompt_tokens: 300,
            cached_tokens: 240,
            completion_tokens: 25,
        },
    });
    // Turn 2: After WhatsApp operator denies with `"squash commits first"`, model finishes cleanly
    model.push_output(ModelOutput {
        model_id: "worker".into(),
        blocks: vec![ContentBlock::Text {
            text: "Understood—will squash commits before pushing.".into(),
        }],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage {
            prompt_tokens: 360,
            cached_tokens: 300,
            completion_tokens: 18,
        },
    });

    let model_dyn: Arc<dyn ModelProvider> = model.clone();
    let mut gates = HashMap::new();
    gates.insert("core-maintainer".to_string(), Arc::clone(&model_dyn));
    let wake = Arc::new(Notify::new());
    let ingress = Arc::new(
        IngressEngine::new(store.clone(), std::slice::from_ref(&agent_cfg), gates, Arc::clone(&wake))
            .unwrap(),
    );
    let croft: Arc<dyn CroftManager> = Arc::new(GatedCroft::immediate());
    let ctx: Arc<dyn ContextProvider> = Arc::new(StubContext);
    let router: Arc<dyn ToolRouter> = Arc::new(
        HostAndCroftToolRouter::new(
            store.clone(),
            Arc::clone(&ctx),
            Arc::clone(&croft),
            Arc::new(NoopScm),
            tmp.path().join("ws"),
            std::slice::from_ref(&agent_cfg),
        )
        .with_mcp_plugins(Arc::clone(&mcp_mgr)),
    );
    let policy: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap());
    let orchestrator = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg.clone(),
            system_instructions: "sys".into(),
            worker_model: Arc::clone(&model_dyn),
            worker_profile: default_model_profile(),
            compactor_model: model_dyn,
            compactor_profile: default_model_profile(),
            escalation_model: None,
            escalation_profile: None,
            policy,
        }],
        ctx,
        croft,
        router,
        tmp.path().join("ws"),
        Client::new(),
        Arc::clone(&wake),
    ));

    let chat_cfg = ChatConfig {
        status_edit_interval_ms: 3_000,
        diff_preview_max_chars: 1_800,
        rbac: ChatRbacConfig {
            approvers: vec!["whatsapp:+16035550199".into()],
            steerers: vec![],
            viewers: vec!["*".into()],
        },
    };
    let coordinator = ChatCoordinator::new(
        store.clone(),
        ingress,
        Arc::clone(&orchestrator),
        Arc::clone(&mcp_mgr),
        chat_cfg,
        &[agent_cfg],
    );

    let shutdown = CancellationToken::new();
    let chat_handles = coordinator.spawn(shutdown.clone());
    let orch_handle = tokio::spawn(Arc::clone(&orchestrator).serve(shutdown.clone()));
    wa_mock.wait_ready().await;

    let run_id = store
        .create_run_with_initial_turn(
            "core-maintainer",
            None,
            RunMode::Mutating,
            "Push IPv6 ULA fix",
            None,
            "Push branch fix/proxy-ipv6-ula",
        )
        .await
        .unwrap();
    let short_code = run_short_code(&run_id);
    orchestrator.notify();

    // 1. Wait until `feno_chat.prompt_approval` fires via `notification_outbox`
    let prompt_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let prompts = wa_mock.recorded_tool_calls("feno_chat.prompt_approval");
        if !prompts.is_empty() {
            assert_eq!(prompts[0]["params"]["arguments"]["short_code"], short_code);
            assert_eq!(
                prompts[0]["params"]["arguments"]["tool_name"],
                "git.remote.push_branch"
            );
            assert_eq!(
                prompts[0]["params"]["arguments"]["mention_actor_ids"],
                json!(["+16035550199"])
            );
            break;
        }
        assert!(
            Instant::now() < prompt_deadline,
            "timed out waiting for feno_chat.prompt_approval"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 2. Simulate WhatsApp text-fallback reply: `"#<short_code> deny: squash commits first"`
    wa_mock.emit_inbound_notification(&json!({
        "actor_id": "+16035550199",
        "channel_id": "+16035550199",
        "thread_id": null,
        "source_msg_id": "wamid-reply-deny-1",
        "reply_to_msg_id": "approval-msg-1",
        "action": {
            "kind": "thread_message",
            "text": format!("#{short_code} deny: squash commits first")
        }
    }));

    // 3. Wait for run to resume (`QUEUED -> RUNNING -> COMPLETED`)
    let finish_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let sum = store.get_run_summary(&run_id).await.unwrap().unwrap();
        if sum.state == "COMPLETED" && !wa_mock.recorded_tool_calls("feno_chat.finish_run").is_empty()
        {
            break;
        }
        assert!(
            Instant::now() < finish_deadline,
            "timed out waiting for COMPLETED + finish_run; state={}",
            sum.state
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let (decision, decision_note) = store
        .get_approval_decision(&run_id, 2, "call_push_gate_1")
        .await
        .unwrap()
        .expect("approval decision recorded");
    assert_eq!(decision, "DENIED");
    assert_eq!(decision_note.as_deref(), Some("squash commits first"));

    // Verify Turn 2 model payload received `USER_DENIED_ACTION: squash commits first`!
    let payloads = model.payloads();
    assert_eq!(payloads.len(), 2);
    let turn2_json = serde_json::to_string(&payloads[1].turns).unwrap();
    assert!(
        turn2_json.contains("USER_DENIED_ACTION: squash commits first"),
        "Turn 2 prompt missing USER_DENIED_ACTION note: {turn2_json}"
    );

    shutdown.cancel();
    let _ = orch_handle.await;
    for h in chat_handles {
        let _ = h.await;
    }
    mcp_mgr.shutdown().await;
}

// ============================================================================
// 6. Live Thread Steering & Reaction Lifecycle (`thread_steering_reaction_test`)
// ============================================================================

#[tokio::test]
async fn thread_steering_reaction_test() {
    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let slack_mock = MockChatInstance::new(tmp.path(), "slack_chat", Some("slack"), true);

    let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
    store
        .upsert_agent("core-maintainer", "core-maintainer", CroftKind::Native, None, None)
        .await
        .unwrap();

    let mut plugins = BTreeMap::new();
    plugins.insert("slack_chat".to_string(), slack_mock.plugin_cfg.clone());
    let mcp_mgr = Arc::new(McpPluginManager::from_configs(&plugins, Client::new()).unwrap());

    let agent_cfg = sample_agent_config(
        "core-maintainer",
        vec!["slack_chat:C06ABC123".into()],
    );

    let model = Arc::new(ScriptedModel::new("worker"));
    // Turn 1: Invoke `fs.read_range` (held open until steering arrives in the active thread!)
    model.push_output(ModelOutput {
        model_id: "worker".into(),
        blocks: vec![ContentBlock::ToolUse {
            id: "call_read_1".into(),
            name: "fs.read_range".into(),
            input: json!({"path": "crates/fenod/src/croft/proxy.rs"}),
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage {
            prompt_tokens: 250,
            cached_tokens: 200,
            completion_tokens: 20,
        },
    });
    // Turn 2: Sees `[USER STEERING ...]` in the TOOL_RESULT turn and completes!
    model.push_output(ModelOutput {
        model_id: "worker".into(),
        blocks: vec![ContentBlock::Text {
            text: "Used std::net::Ipv6Addr methods directly as requested.".into(),
        }],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage {
            prompt_tokens: 310,
            cached_tokens: 250,
            completion_tokens: 18,
        },
    });

    let tool_entered = Arc::new(Notify::new());
    let tool_release = Arc::new(Notify::new());
    let croft: Arc<dyn CroftManager> = Arc::new(GatedCroft::gated(
        Arc::clone(&tool_entered),
        Arc::clone(&tool_release),
    ));

    let model_dyn: Arc<dyn ModelProvider> = model.clone();
    let mut gates = HashMap::new();
    gates.insert("core-maintainer".to_string(), Arc::clone(&model_dyn));
    let wake = Arc::new(Notify::new());
    let ingress = Arc::new(
        IngressEngine::new(store.clone(), std::slice::from_ref(&agent_cfg), gates, Arc::clone(&wake))
            .unwrap(),
    );
    let ctx: Arc<dyn ContextProvider> = Arc::new(StubContext);
    let router: Arc<dyn ToolRouter> = Arc::new(
        HostAndCroftToolRouter::new(
            store.clone(),
            Arc::clone(&ctx),
            Arc::clone(&croft),
            Arc::new(NoopScm),
            tmp.path().join("ws"),
            std::slice::from_ref(&agent_cfg),
        )
        .with_mcp_plugins(Arc::clone(&mcp_mgr)),
    );
    let policy: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap());
    let orchestrator = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg.clone(),
            system_instructions: "sys".into(),
            worker_model: Arc::clone(&model_dyn),
            worker_profile: default_model_profile(),
            compactor_model: model_dyn,
            compactor_profile: default_model_profile(),
            escalation_model: None,
            escalation_profile: None,
            policy,
        }],
        ctx,
        croft,
        router,
        tmp.path().join("ws"),
        Client::new(),
        Arc::clone(&wake),
    ));

    let chat_cfg = ChatConfig {
        status_edit_interval_ms: 3_000,
        diff_preview_max_chars: 1_800,
        rbac: ChatRbacConfig {
            approvers: vec!["slack:U049XYZ123".into()],
            steerers: vec![],
            viewers: vec!["*".into()],
        },
    };
    let coordinator = ChatCoordinator::new(
        store.clone(),
        ingress,
        Arc::clone(&orchestrator),
        Arc::clone(&mcp_mgr),
        chat_cfg,
        &[agent_cfg],
    );

    let shutdown = CancellationToken::new();
    let chat_handles = coordinator.spawn(shutdown.clone());
    let orch_handle = tokio::spawn(Arc::clone(&orchestrator).serve(shutdown.clone()));
    slack_mock.wait_ready().await;

    let entered_waiter = tool_entered.notified();
    let run_id = store
        .create_run_with_initial_turn(
            "core-maintainer",
            None,
            RunMode::Mutating,
            "Audit IPv6 checks",
            None,
            "Inspect croft/proxy.rs",
        )
        .await
        .unwrap();
    orchestrator.notify();

    // Wait until `fs.read_range` is executing AND `RUN_STARTED` bound the Slack `thread_id`
    tokio::time::timeout(Duration::from_secs(5), entered_waiter)
        .await
        .expect("tool execution started");

    let bound_thread_id = {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let bindings = store.list_chat_bindings_for_run(&run_id).await.unwrap();
            if let Some(b) = bindings.first()
                && !b.thread_id.is_empty()
            {
                break b.thread_id.clone();
            }
            assert!(Instant::now() < deadline, "timed out waiting for bound Slack thread_id");
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    };

    // Emit live `thread_message` inside the active run's `thread_id`!
    let steer_text = "Don't add a new crate—use std::net::Ipv6Addr methods directly.";
    slack_mock.emit_inbound_notification(&json!({
        "actor_id": "U049XYZ123",
        "channel_id": "C06ABC123",
        "thread_id": bound_thread_id,
        "source_msg_id": "1733948199.002100",
        "reply_to_msg_id": null,
        "action": {
            "kind": "thread_message",
            "text": steer_text
        }
    }));

    // 1. Verify `feno_chat.ack_input(..., "eyes")` fires immediately while tool is still running!
    let eyes_deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let acks = slack_mock.recorded_tool_calls("feno_chat.ack_input");
        if acks.iter().any(|a| {
            a["params"]["arguments"]["message_id"] == "1733948199.002100"
                && a["params"]["arguments"]["reaction"] == "eyes"
        }) {
            break;
        }
        assert!(Instant::now() < eyes_deadline, "timed out waiting for 'eyes' reaction ack");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // 2. Release `fs.read_range` so `TOOL_RESULT` drains `run_steering` and commits `STEERING_CONSUMED`!
    tool_release.notify_waiters();

    let check_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let sum = store.get_run_summary(&run_id).await.unwrap().unwrap();
        let acks = slack_mock.recorded_tool_calls("feno_chat.ack_input");
        let has_checkmark = acks.iter().any(|a| {
            a["params"]["arguments"]["message_id"] == "1733948199.002100"
                && a["params"]["arguments"]["reaction"] == "white_check_mark"
        });
        if sum.state == "COMPLETED" && has_checkmark {
            break;
        }
        assert!(
            Instant::now() < check_deadline,
            "timed out waiting for COMPLETED + 'white_check_mark' ack; state={}, acks={acks:?}",
            sum.state
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Verify Turn 2 prompt included `[USER STEERING ...]: Don't add a new crate...`
    let payloads = model.payloads();
    assert_eq!(payloads.len(), 2);
    let turn2_blob = serde_json::to_string(&payloads[1].turns).unwrap();
    assert!(
        turn2_blob.contains("[USER STEERING") && turn2_blob.contains(steer_text),
        "Turn 2 prompt missing drained steering text: {turn2_blob}"
    );

    shutdown.cancel();
    let _ = orch_handle.await;
    for h in chat_handles {
        let _ = h.await;
    }
    mcp_mgr.shutdown().await;
}

// ============================================================================
// 7. HTTP `POST /v1/chat/inbound` Per-Plugin Token & Platform Pinning Test
// ============================================================================

#[tokio::test]
async fn http_chat_inbound_endpoint_and_token_auth_test() {
    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
    store
        .upsert_agent("core-maintainer", "core-maintainer", CroftKind::Native, None, None)
        .await
        .unwrap();

    let http_chat_cfg = McpPluginConfig {
        transport: McpPluginTransportKind::Http,
        command: None,
        args: vec![],
        env_passthrough: vec![],
        env_from_host: BTreeMap::new(),
        url: Some("http://127.0.0.1:9/mcp".into()),
        bearer_token_env: None,
        extra_headers: BTreeMap::new(),
        chat_platform: Some("matrix".into()),
        supports_live_edits: true,
        startup_timeout_ms: 2_000,
        call_timeout_ms: 2_000,
        schema_cache_ttl_sec: 3_600,
        max_output_bytes: 16_384,
    };

    let mut plugins = BTreeMap::new();
    plugins.insert("matrix_http".to_string(), http_chat_cfg);
    let mcp_mgr = Arc::new(McpPluginManager::from_configs(&plugins, Client::new()).unwrap());
    let plugin_tok = mcp_mgr.plugin_inbound_token("matrix_http").unwrap();

    let agent_cfg = sample_agent_config("core-maintainer", vec![]);
    let model: Arc<dyn ModelProvider> = Arc::new(ScriptedModel::new("worker"));
    let mut gates = HashMap::new();
    gates.insert("core-maintainer".to_string(), Arc::clone(&model));
    let wake = Arc::new(Notify::new());
    let ingress = Arc::new(
        IngressEngine::new(store.clone(), std::slice::from_ref(&agent_cfg), gates, Arc::clone(&wake))
            .unwrap(),
    );
    let croft: Arc<dyn CroftManager> = Arc::new(GatedCroft::immediate());
    let ctx: Arc<dyn ContextProvider> = Arc::new(StubContext);
    let router: Arc<dyn ToolRouter> = Arc::new(
        HostAndCroftToolRouter::new(
            store.clone(),
            Arc::clone(&ctx),
            Arc::clone(&croft),
            Arc::new(NoopScm),
            tmp.path().join("ws"),
            std::slice::from_ref(&agent_cfg),
        )
        .with_mcp_plugins(Arc::clone(&mcp_mgr)),
    );
    let policy: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap());
    let orchestrator = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg.clone(),
            system_instructions: "sys".into(),
            worker_model: Arc::clone(&model),
            worker_profile: default_model_profile(),
            compactor_model: model,
            compactor_profile: default_model_profile(),
            escalation_model: None,
            escalation_profile: None,
            policy,
        }],
        ctx,
        croft.clone(),
        router,
        tmp.path().join("ws"),
        Client::new(),
        wake,
    ));

    let chat_cfg = ChatConfig {
        status_edit_interval_ms: 3_000,
        diff_preview_max_chars: 1_800,
        rbac: ChatRbacConfig {
            approvers: vec!["matrix:@alice:homelab.local".into()],
            steerers: vec![],
            viewers: vec![],
        },
    };
    let coordinator = ChatCoordinator::new(
        store.clone(),
        Arc::clone(&ingress),
        Arc::clone(&orchestrator),
        Arc::clone(&mcp_mgr),
        chat_cfg,
        std::slice::from_ref(&agent_cfg),
    );
    let shutdown = CancellationToken::new();
    let handles = coordinator.spawn(shutdown.clone());

    let control_state = Arc::new(
        ControlState::new(store.clone(), ingress, orchestrator, croft)
            .with_chat_coordinator(Arc::clone(&coordinator)),
    );
    let app = build_authenticated_control_router(control_state, "global-cli-admin-token".into());

    let payload = json!({
        "jsonrpc": "2.0",
        "method": "notifications/feno.chat.inbound",
        "params": {
            "platform": "slack",
            "actor_id": "@alice:homelab.local",
            "channel_id": "!ops:homelab.local",
            "thread_id": null,
            "source_msg_id": "$ev1",
            "reply_to_msg_id": null,
            "action": {
                "kind": "trigger",
                "agent_id": "core-maintainer",
                "mode": "readonly",
                "prompt": "Explain proxy DNS checks"
            }
        }
    });

    // 1. Missing/wrong `X-Feno-Plugin-Token` on TCP router -> 401 Unauthorized
    let unauth_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/inbound")
                .header("content-type", "application/json")
                .header("x-feno-plugin-id", "matrix_http")
                .header("x-feno-plugin-token", "wrong-token")
                .body(Body::from(serde_json::to_vec(&payload).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);

    // 2. Valid per-plugin `X-Feno-Plugin-Token` -> 202 Accepted, overrides spoofed "slack" to "matrix",
    // matches `matrix:@alice:homelab.local`, and creates the run bound to `(!ops:homelab.local)`!
    let ok_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/inbound")
                .header("content-type", "application/json")
                .header("x-feno-plugin-id", "matrix_http")
                .header("x-feno-plugin-token", plugin_tok)
                .body(Body::from(serde_json::to_vec(&payload).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::ACCEPTED);

    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let runs = store
            .list_runs(&feno_protocol::ListRunsQuery::default())
            .await
            .unwrap()
            .runs;
        if let Some(r) = runs.first() {
            let bindings = store.list_chat_bindings_for_run(&r.id).await.unwrap();
            assert_eq!(bindings.len(), 1);
            assert_eq!(bindings[0].platform, "matrix");
            assert_eq!(bindings[0].channel_id, "!ops:homelab.local");
            assert_eq!(
                bindings[0].created_by_actor.as_deref(),
                Some("matrix:@alice:homelab.local")
            );
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting for HTTP chat-triggered run");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    shutdown.cancel();
    for h in handles {
        let _ = h.await;
    }
}
