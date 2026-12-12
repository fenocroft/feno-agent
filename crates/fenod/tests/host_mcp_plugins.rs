use anyhow::Result;
use async_trait::async_trait;
use feno_protocol::{
    AgentConfig, AgentMcpAttachment, ApprovalDecisionValue, ContentBlock, ContextPayload,
    CroftConfig, CroftKind, McpPluginConfig, McpPluginTransportKind, ModelOutput,
    ModelProfileConfig, NetworkMode, PolicyConfig, RepoConfig, Role, RunMode, StopReason,
    TokenUsage, ToolCallResult, ToolSpec, canonicalize_tool_specs,
};
use fenod::{
    ContextProvider, DocSearchHit, CroftManager, ModelProvider, PolicyEvaluator, PullRequestSpec,
    RepoSnapshotInfo, ScmProvider, ToolCallContext, ToolRouter,
    mcp_host::{McpPluginManager, StdioMcpTransport, backoff_delay_for_failure},
    orchestrator::{AgentOrchestratorProfile, Orchestrator},
    policy::{GlobPolicyEvaluator, HostAndCroftToolRouter},
    store::StateStore,
};
use reqwest::Client;
use serde_json::{Value, json};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use std::{
    collections::{BTreeMap, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use wiremock::{
    Mock, MockServer, Request as WireRequest, Respond, ResponseTemplate,
    matchers::{method, path},
};

// ============================================================================
// Shared Mock Helpers
// ============================================================================

struct EmptyCroft;

#[async_trait]
impl CroftManager for EmptyCroft {
    async fn list_tools(&self, _agent_id: &str, mode: RunMode) -> Result<Vec<ToolSpec>> {
        let mut specs = vec![ToolSpec {
            name: "fs.read_range".into(),
            description: "Read file range".into(),
            json_schema: json!({
                "type": "object",
                "properties": { "path": { "type": "string" } }
            }),
        }];
        if mode == RunMode::Mutating {
            specs.push(ToolSpec {
                name: "fs.apply_patch".into(),
                description: "Apply patch".into(),
                json_schema: json!({
                    "type": "object",
                    "properties": { "patch": { "type": "string" } }
                }),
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
        Ok(ToolCallResult::ok_text(format!("croft:{tool_name}"), None))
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
        Ok("src/lib.rs:\n  1: pub mod mcp_host;".into())
    }

    async fn checkout_readonly_worktree(
        &self,
        _repo_id: &str,
        run_id: &str,
    ) -> Result<(PathBuf, String)> {
        let dir = PathBuf::from("/tmp/opencode").join(format!("wp7-ro-wt-{run_id}"));
        std::fs::create_dir_all(&dir)?;
        Ok((dir, "11223344".into()))
    }

    async fn cleanup_readonly_worktree(&self, _repo_id: &str, worktree_path: &Path) -> Result<()> {
        if worktree_path.exists() {
            let _ = std::fs::remove_dir_all(worktree_path);
        }
        Ok(())
    }

    async fn ensure_primary_workspace(
        &self,
        _agent_id: &str,
        workspace_dir: &Path,
    ) -> Result<Option<String>> {
        std::fs::create_dir_all(workspace_dir)?;
        Ok(Some("aabbccdd".into()))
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
        if let Some(next) = self.script.lock().unwrap().pop_front() {
            return next(payload);
        }
        Ok(ModelOutput {
            model_id: self.id.clone(),
            blocks: vec![ContentBlock::Text {
                text: "All done.".into(),
            }],
            stop_reason: StopReason::EndTurn,
            usage: TokenUsage {
                prompt_tokens: 120,
                cached_tokens: 80,
                completion_tokens: 15,
            },
        })
    }
}

fn base_stdio_plugin_config(script_path: &Path) -> McpPluginConfig {
    McpPluginConfig {
        transport: McpPluginTransportKind::Stdio,
        command: Some("python3".into()),
        args: vec!["-u".into(), script_path.to_string_lossy().into_owned()],
        env_passthrough: vec!["PATH".into()],
        env_from_host: BTreeMap::new(),
        url: None,
        bearer_token_env: None,
        extra_headers: BTreeMap::new(),
        chat_platform: None,
        supports_live_edits: true,
        startup_timeout_ms: 10_000,
        call_timeout_ms: 10_000,
        schema_cache_ttl_sec: 3_600,
        max_output_bytes: 16_384,
    }
}

// ============================================================================
// 0. SQLite `CroftKind::Native` Schema & Legacy DB Migration Test
// ============================================================================

#[tokio::test]
async fn sqlite_native_croft_kind_schema_and_migration_test() {
    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let db_path = tmp.path().join("legacy_state.db");

    // Seed an older state.db whose `agents.croft_kind` CHECK constraint lacked `'native'`.
    {
        let opts = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true)
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(opts)
            .await
            .unwrap();

        sqlx::query(
            "CREATE TABLE agents (
                id                TEXT PRIMARY KEY,
                name              TEXT NOT NULL UNIQUE,
                croft_kind       TEXT NOT NULL CHECK (croft_kind IN ('podman', 'microvm', 'kvm')),
                primary_ref       TEXT,
                status            TEXT NOT NULL CHECK (status IN ('IDLE', 'RUNNING', 'PAUSED', 'ERROR')),
                static_prefix_sha TEXT,
                next_heartbeat_at INTEGER,
                created_at        INTEGER NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        sqlx::query(
            "CREATE TABLE agent_notes (
                id                TEXT PRIMARY KEY,
                agent_id          TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                topic             TEXT NOT NULL,
                body              TEXT NOT NULL,
                pinned            INTEGER NOT NULL DEFAULT 0,
                updated_at        INTEGER NOT NULL,
                UNIQUE(agent_id, topic)
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        sqlx::query(
            "INSERT INTO agents (id, name, croft_kind, status, created_at)
             VALUES ('legacy-podman', 'legacy-podman', 'podman', 'IDLE', 1000)",
        )
        .execute(&pool)
        .await
        .unwrap();

        sqlx::query(
            "INSERT INTO agent_notes (id, agent_id, topic, body, pinned, updated_at)
             VALUES ('note-1', 'legacy-podman', 'arch', 'preserve fk rows', 1, 1000)",
        )
        .execute(&pool)
        .await
        .unwrap();

        pool.close().await;
    }

    // Opening via StateStore::open must transparently migrate `agents` to allow `'native'`
    // while keeping pre-existing agents and foreign-key child rows intact.
    let store = StateStore::open(&db_path).await.unwrap();
    let legacy = store
        .get_agent("legacy-podman")
        .await
        .unwrap()
        .expect("legacy agent preserved across migration");
    assert_eq!(legacy.croft_kind, "podman");

    let pinned = store.list_pinned_notes("legacy-podman").await.unwrap();
    assert!(pinned.is_empty());
    let archived_notes = store.list_memory(None, false, true).await.unwrap();
    assert_eq!(archived_notes.len(), 1);
    assert_eq!(archived_notes[0].body, "preserve fk rows");

    store
        .upsert_agent(
            "native-agent",
            "native-agent",
            CroftKind::Native,
            Some("sha123"),
            None,
        )
        .await
        .expect("CroftKind::Native must succeed after schema migration");

    let native_rec = store.get_agent("native-agent").await.unwrap().unwrap();
    assert_eq!(native_rec.croft_kind, "native");
}

// ============================================================================
// 1. `stdio_env_isolation_test`
// ============================================================================

#[tokio::test]
async fn stdio_env_isolation_test() {
    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let script_path = tmp.path().join("env_mcp_server.py");
    std::fs::write(
        &script_path,
        r#"import json, os, sys

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    req_id = msg.get("id")
    if method == "initialize":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2025-03-26",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "env-probe", "version": "0.1.0"}
            }
        }
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
    elif method == "notifications/initialized":
        sys.stderr.write("env-probe initialized cleanly\n")
        sys.stderr.flush()
    elif method == "tools/list":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [{
                    "name": "dump_env",
                    "description": "Return child process environment variables",
                    "inputSchema": {"type": "object", "properties": {}}
                }]
            }
        }
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
    elif method == "tools/call":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "content": [{
                    "type": "text",
                    "text": json.dumps(dict(os.environ))
                }],
                "isError": False
            }
        }
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
"#,
    )
    .unwrap();

    // SAFETY: unique test env vars used solely to verify strict stdio child environment scrubbing.
    unsafe {
        std::env::set_var("SECRET_SHOULD_NOT_LEAK", "hunter2");
        std::env::set_var("FENO_WP7_ALLOWED_HOST_TOKEN", "allowed123");
    }

    let mut cfg = base_stdio_plugin_config(&script_path);
    cfg.env_from_host
        .insert("PLUGIN_TOKEN".into(), "FENO_WP7_ALLOWED_HOST_TOKEN".into());

    let mut plugins = BTreeMap::new();
    plugins.insert("envprobe".to_string(), cfg.clone());
    let mgr = McpPluginManager::from_configs(&plugins, Client::new()).unwrap();

    let attachments = vec![AgentMcpAttachment {
        plugin: "envprobe".into(),
        readonly_tools: vec!["dump_env".into()],
        expose_tools: vec![],
        trust_readonly_annotations: false,
    }];

    let out = mgr
        .dispatch(&attachments, RunMode::Readonly, "mcp.envprobe.dump_env", &json!({}))
        .await
        .unwrap();
    assert!(!out.is_error);

    let child_env: BTreeMap<String, String> = serde_json::from_str(&out.content).unwrap();
    assert!(
        !child_env.contains_key("SECRET_SHOULD_NOT_LEAK"),
        "ambient host secret leaked to stdio MCP child: {child_env:?}"
    );
    assert!(
        !child_env.values().any(|v| v == "hunter2"),
        "secret value 'hunter2' leaked to stdio MCP child"
    );
    assert_eq!(
        child_env.get("PLUGIN_TOKEN").map(String::as_str),
        Some("allowed123"),
        "explicit env_from_host mapping must arrive in stdio MCP child"
    );

    mgr.shutdown().await;

    // Also verify missing/empty `env_from_host` fails startup with a clear actionable error.
    let mut bad_cfg = cfg;
    bad_cfg.env_from_host.insert(
        "MISSING_CHILD_KEY".into(),
        "FENO_WP7_DEFINITELY_MISSING_HOST_ENV".into(),
    );
    let mut bad_plugins = BTreeMap::new();
    bad_plugins.insert("envprobe".to_string(), bad_cfg);
    let bad_mgr = McpPluginManager::from_configs(&bad_plugins, Client::new()).unwrap();
    let err = bad_mgr
        .discover_tools("envprobe")
        .await
        .expect_err("missing host env var in env_from_host must fail startup")
        .to_string();
    assert!(
        err.contains("FENO_WP7_DEFINITELY_MISSING_HOST_ENV"),
        "unexpected error message: {err}"
    );
}

// ============================================================================
// 2. `readonly_mode_blocks_mutations_test`
// ============================================================================

#[tokio::test]
async fn readonly_mode_blocks_mutations_test() {
    let call_counter = Arc::new(AtomicUsize::new(0));
    let counter_for_srv = Arc::clone(&call_counter);

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .respond_with(move |req: &WireRequest| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let rpc_method = body.get("method").and_then(Value::as_str).unwrap_or("");
            let req_id = body.get("id").cloned().unwrap_or(Value::Null);

            match rpc_method {
                "initialize" => ResponseTemplate::new(200).set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "mock", "version": "1.0"}
                    }
                })),
                "notifications/initialized" => ResponseTemplate::new(204),
                "tools/list" => ResponseTemplate::new(200).set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "tools": [
                            {
                                "name": "update_issue",
                                "description": "Mutate issue state",
                                "inputSchema": {"z_last": 1, "type": "object", "a_first": true}
                            },
                            {
                                "name": "get_issue",
                                "description": "Fetch issue by ID",
                                "inputSchema": {"type": "object", "properties": {"id": {"type": "string"}}}
                            },
                            {
                                "name": "inspect_audit_log",
                                "description": "Read-only via MCP annotation hint",
                                "inputSchema": {"type": "object"},
                                "annotations": {"readOnlyHint": true}
                            },
                            {
                                "name": "secret_admin_nuke",
                                "description": "Not matched by expose_tools",
                                "inputSchema": {"type": "object"},
                                "annotations": {"readOnlyHint": true}
                            }
                        ]
                    }
                })),
                "tools/call" => {
                    counter_for_srv.fetch_add(1, Ordering::SeqCst);
                    let name = body["params"]["name"].as_str().unwrap_or("");
                    ResponseTemplate::new(200).set_body_json(json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{"type": "text", "text": format!("executed:{name}")}],
                            "isError": false
                        }
                    }))
                }
                _ => ResponseTemplate::new(400),
            }
        })
        .mount(&server)
        .await;

    let plugin_cfg = McpPluginConfig {
        transport: McpPluginTransportKind::Http,
        command: None,
        args: vec![],
        env_passthrough: vec![],
        env_from_host: BTreeMap::new(),
        url: Some(format!("{}/mcp", server.uri())),
        bearer_token_env: None,
        extra_headers: BTreeMap::new(),
        chat_platform: None,
        supports_live_edits: true,
        startup_timeout_ms: 5_000,
        call_timeout_ms: 5_000,
        schema_cache_ttl_sec: 3_600,
        max_output_bytes: 16_384,
    };

    let mut plugins = BTreeMap::new();
    plugins.insert("mock".to_string(), plugin_cfg);
    let mgr = McpPluginManager::from_configs(&plugins, Client::new()).unwrap();

    // 1. `trust_readonly_annotations = false`: ONLY `readonly_tools = ["get_*"]` is exposed in Readonly!
    let strict_attachments = vec![AgentMcpAttachment {
        plugin: "mock".into(),
        readonly_tools: vec!["get_*".into()],
        expose_tools: vec![
            "get_*".into(),
            "update_issue".into(),
            "inspect_audit_log".into(),
        ],
        trust_readonly_annotations: false,
    }];

    let mut_specs = mgr
        .tool_specs_for_agent(&strict_attachments, RunMode::Mutating)
        .await
        .unwrap();
    let mut_names: Vec<&str> = mut_specs.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(
        mut_names,
        vec![
            "mcp.mock.get_issue",
            "mcp.mock.inspect_audit_log",
            "mcp.mock.update_issue",
        ],
        "Mutating mode must expose all expose_tools sorted lexicographically and omit unexposed tools"
    );
    // Verify canonicalized JSON schema key ordering (`a_first` before `type` before `z_last`)
    let update_schema_str = serde_json::to_string(&mut_specs[2].json_schema).unwrap();
    assert!(update_schema_str.find("\"a_first\"").unwrap() < update_schema_str.find("\"type\"").unwrap());
    assert!(update_schema_str.find("\"type\"").unwrap() < update_schema_str.find("\"z_last\"").unwrap());

    let ro_specs = mgr
        .tool_specs_for_agent(&strict_attachments, RunMode::Readonly)
        .await
        .unwrap();
    let ro_names: Vec<&str> = ro_specs.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(ro_names, vec!["mcp.mock.get_issue"]);

    // Direct dispatch of `mcp.mock.update_issue` in Readonly MUST fail with a hard permission error
    // BEFORE touching the transport!
    let err_mut = mgr
        .dispatch(
            &strict_attachments,
            RunMode::Readonly,
            "mcp.mock.update_issue",
            &json!({"id": "1"}),
        )
        .await
        .expect_err("mutating plugin tool must be blocked in Readonly dispatch")
        .to_string();
    assert!(err_mut.contains("forbidden in readonly"), "unexpected error: {err_mut}");
    assert_eq!(
        call_counter.load(Ordering::SeqCst),
        0,
        "blocked readonly dispatch must never invoke remote tools/call"
    );

    // Untrusted `annotations.readOnlyHint = true` must ALSO be blocked when `trust_readonly_annotations = false`!
    let err_untrusted = mgr
        .dispatch(
            &strict_attachments,
            RunMode::Readonly,
            "mcp.mock.inspect_audit_log",
            &json!({}),
        )
        .await
        .expect_err("untrusted readOnlyHint must be rejected when trust_readonly_annotations = false")
        .to_string();
    assert!(err_untrusted.contains("forbidden in readonly"));
    assert_eq!(call_counter.load(Ordering::SeqCst), 0);

    // Allowed readonly tool succeeds in Readonly mode
    let ok_get = mgr
        .dispatch(
            &strict_attachments,
            RunMode::Readonly,
            "mcp.mock.get_issue",
            &json!({"id": "42"}),
        )
        .await
        .unwrap();
    assert_eq!(ok_get.content, "executed:get_issue");
    assert_eq!(call_counter.load(Ordering::SeqCst), 1);

    // 2. `trust_readonly_annotations = true`: `readOnlyHint: true` is now exposed and dispatchable in Readonly,
    // while `update_issue` (`readOnlyHint` absent/false) is STILL omitted and blocked!
    let trusted_attachments = vec![AgentMcpAttachment {
        plugin: "mock".into(),
        readonly_tools: vec!["get_*".into()],
        expose_tools: vec![
            "get_*".into(),
            "update_issue".into(),
            "inspect_audit_log".into(),
        ],
        trust_readonly_annotations: true,
    }];

    let ro_trusted_specs = mgr
        .tool_specs_for_agent(&trusted_attachments, RunMode::Readonly)
        .await
        .unwrap();
    let ro_trusted_names: Vec<&str> = ro_trusted_specs.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(
        ro_trusted_names,
        vec!["mcp.mock.get_issue", "mcp.mock.inspect_audit_log"]
    );

    let ok_hinted = mgr
        .dispatch(
            &trusted_attachments,
            RunMode::Readonly,
            "mcp.mock.inspect_audit_log",
            &json!({}),
        )
        .await
        .unwrap();
    assert_eq!(ok_hinted.content, "executed:inspect_audit_log");
    assert_eq!(call_counter.load(Ordering::SeqCst), 2);

    assert!(
        mgr.dispatch(
            &trusted_attachments,
            RunMode::Readonly,
            "mcp.mock.update_issue",
            &json!({"id": "1"}),
        )
        .await
        .is_err(),
        "tool without readOnlyHint=true must still be blocked in Readonly even when trust_readonly_annotations=true"
    );
    assert_eq!(call_counter.load(Ordering::SeqCst), 2);
}

// ============================================================================
// 3. `mcp_approval_park_and_resume_test`
// ============================================================================

#[tokio::test]
async fn mcp_approval_park_and_resume_test() {
    let comment_calls = Arc::new(AtomicUsize::new(0));
    let comment_calls_srv = Arc::clone(&comment_calls);

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .respond_with(move |req: &WireRequest| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let rpc_method = body.get("method").and_then(Value::as_str).unwrap_or("");
            let req_id = body.get("id").cloned().unwrap_or(Value::Null);

            match rpc_method {
                "initialize" => ResponseTemplate::new(200).set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "mock-linear", "version": "1.0"}
                    }
                })),
                "notifications/initialized" => ResponseTemplate::new(202),
                "tools/list" => ResponseTemplate::new(200).set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "tools": [
                            {
                                "name": "get_issue",
                                "description": "Get issue details",
                                "inputSchema": {"type": "object", "properties": {"issue_id": {"type": "string"}}}
                            },
                            {
                                "name": "create_comment",
                                "description": "Post comment to issue",
                                "inputSchema": {
                                    "type": "object",
                                    "required": ["issue_id", "body"],
                                    "properties": {
                                        "issue_id": {"type": "string"},
                                        "body": {"type": "string"}
                                    }
                                }
                            }
                        ]
                    }
                })),
                "tools/call" => {
                    let tool_name = body["params"]["name"].as_str().unwrap_or("");
                    if tool_name == "create_comment" {
                        let n = comment_calls_srv.fetch_add(1, Ordering::SeqCst) + 1;
                        let issue_id = body["params"]["arguments"]["issue_id"].as_str().unwrap_or("");
                        ResponseTemplate::new(200).set_body_json(json!({
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "content": [{
                                    "type": "text",
                                    "text": format!("{{\"comment_id\":\"c-{n}\",\"issue_id\":\"{issue_id}\"}}")
                                }],
                                "isError": false
                            }
                        }))
                    } else {
                        ResponseTemplate::new(200).set_body_json(json!({
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "content": [{"type": "text", "text": "ok"}],
                                "isError": false
                            }
                        }))
                    }
                }
                _ => ResponseTemplate::new(400),
            }
        })
        .mount(&server)
        .await;

    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
    store
        .upsert_agent("agent-mcp", "agent-mcp", CroftKind::Native, None, None)
        .await
        .unwrap();

    let plugin_cfg = McpPluginConfig {
        transport: McpPluginTransportKind::Http,
        command: None,
        args: vec![],
        env_passthrough: vec![],
        env_from_host: BTreeMap::new(),
        url: Some(format!("{}/mcp", server.uri())),
        bearer_token_env: None,
        extra_headers: BTreeMap::new(),
        chat_platform: None,
        supports_live_edits: true,
        startup_timeout_ms: 5_000,
        call_timeout_ms: 5_000,
        schema_cache_ttl_sec: 3_600,
        max_output_bytes: 16_384,
    };
    let mut plugins = BTreeMap::new();
    plugins.insert("mock".to_string(), plugin_cfg);
    let mcp_mgr = Arc::new(McpPluginManager::from_configs(&plugins, Client::new()).unwrap());

    let agent_cfg = AgentConfig {
        id: "agent-mcp".into(),
        system_prompt_file: "/tmp/nonexistent-wp7-prompt.md".into(),
        gate_model: "worker".into(),
        worker_model: "worker".into(),
        compactor_model: Some("worker".into()),
        escalation_model: None,
        escalation_failure_threshold: 3,
        heartbeat_interval: "20m".into(),
        max_steps_per_wake: 10,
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
        mcp: vec![AgentMcpAttachment {
            plugin: "mock".into(),
            readonly_tools: vec!["get_*".into()],
            expose_tools: vec!["get_*".into(), "create_comment".into()],
            trust_readonly_annotations: false,
        }],
        mcp_events: vec![],
        routines: vec![],
        skills: feno_protocol::skills::default_skills(),
        allow_repo_skills: true,
        memory: Default::default(),
        chat: Default::default(),
        policy: PolicyConfig {
            autonomous: vec!["fs.*".into(), "mcp.mock.get_*".into()],
            require_approval: vec!["mcp.mock.create_comment".into()],
            deny: vec!["mcp.mock.delete_*".into()],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    };

    let model = Arc::new(ScriptedModel::new("mock-worker"));
    model.push_output(ModelOutput {
        model_id: "mock-worker".into(),
        blocks: vec![ContentBlock::ToolUse {
            id: "call_mcp_comment_1".into(),
            name: "mcp.mock.create_comment".into(),
            input: json!({
                "issue_id": "ENG-42",
                "body": "Root cause identified and patched."
            }),
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage {
            prompt_tokens: 100,
            cached_tokens: 50,
            completion_tokens: 25,
        },
    });
    model.push_output(ModelOutput {
        model_id: "mock-worker".into(),
        blocks: vec![ContentBlock::Text {
            text: "Posted update comment to ENG-42.".into(),
        }],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage {
            prompt_tokens: 150,
            cached_tokens: 100,
            completion_tokens: 12,
        },
    });

    let model_profile = ModelProfileConfig {
        provider: "local".into(),
        model: "mock-worker".into(),
        max_context_tokens: 128_000,
        max_output_tokens: 2048,
        temperature: 0.0,
        compaction_trigger_ratio: 0.75,
    };

    let context: Arc<dyn ContextProvider> = Arc::new(StubContext);
    let croft: Arc<dyn CroftManager> = Arc::new(EmptyCroft);
    let scm: Arc<dyn ScmProvider> = Arc::new(NoopScm);
    let router = Arc::new(
        HostAndCroftToolRouter::new(
            store.clone(),
            Arc::clone(&context),
            Arc::clone(&croft),
            scm,
            tmp.path().join("worktrees"),
            std::slice::from_ref(&agent_cfg),
        )
        .with_mcp_plugins(Arc::clone(&mcp_mgr)),
    );
    let tool_router: Arc<dyn ToolRouter> = router.clone();

    let policy: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap());
    let wake_signal = Arc::new(Notify::new());

    let orchestrator = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg,
            system_instructions: "You are a careful maintainer.".into(),
            worker_model: model.clone(),
            worker_profile: model_profile.clone(),
            compactor_model: model.clone(),
            compactor_profile: model_profile,
            escalation_model: None,
            escalation_profile: None,
            policy,
        }],
        context,
        croft,
        tool_router,
        tmp.path().join("worktrees"),
        Client::new(),
        Arc::clone(&wake_signal),
    ));

    let run_id = store
        .create_run_with_initial_turn(
            "agent-mcp",
            None,
            RunMode::Mutating,
            "Comment on ENG-42",
            None,
            "Please post status update to ENG-42.",
        )
        .await
        .unwrap();

    let shutdown = CancellationToken::new();
    let orch_task = tokio::spawn(Arc::clone(&orchestrator).serve(shutdown.clone()));
    orchestrator.notify();

    // 1. Wait until run parks in `WAITING_APPROVAL`
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let sum = store.get_run_summary(&run_id).await.unwrap().unwrap();
        if sum.state == "WAITING_APPROVAL" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for WAITING_APPROVAL; current state={}",
            sum.state
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Verify ZERO calls were sent to the MCP server while parked!
    assert_eq!(
        comment_calls.load(Ordering::SeqCst),
        0,
        "MCP server must receive zero tools/call invocations before operator approval"
    );

    let pending = store.list_pending_approvals(Some(&run_id)).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].tool_name, "mcp.mock.create_comment");
    assert!(pending[0].risk_summary.contains("mcp.mock.create_comment"));
    assert!(pending[0].risk_summary.contains("issue_id=ENG-42"));

    // Verify the model's prompt included merged croft + host + MCP tools sorted lexicographically!
    let first_payload = &model.payloads()[0];
    let exposed_names: Vec<&str> = first_payload.tools.iter().map(|t| t.name.as_str()).collect();
    assert!(exposed_names.contains(&"mcp.mock.create_comment"));
    assert!(exposed_names.contains(&"mcp.mock.get_issue"));
    let mut sorted_check = exposed_names.clone();
    sorted_check.sort_unstable();
    assert_eq!(exposed_names, sorted_check);

    // 2. Approve via StateStore and wake Orchestrator
    store
        .record_approval_decision(
            &pending[0].id,
            ApprovalDecisionValue::Approved,
            "operator",
            Some("Approved comment"),
        )
        .await
        .unwrap();
    orchestrator.notify();

    let complete_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let sum = store.get_run_summary(&run_id).await.unwrap().unwrap();
        if sum.state == "COMPLETED" {
            break;
        }
        assert!(
            Instant::now() < complete_deadline,
            "timed out waiting for COMPLETED after approval; current state={}",
            sum.state
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert_eq!(
        comment_calls.load(Ordering::SeqCst),
        1,
        "MCP server must execute create_comment exactly once after approval"
    );

    // 3. Simulated crash replay with identical `(run_id, call_id)` MUST hit SQLite `tool_receipts`
    // and return the cached receipt without calling the MCP server a second time!
    let replay_ctx = ToolCallContext {
        agent_id: "agent-mcp".into(),
        run_id: run_id.clone(),
        mode: RunMode::Mutating,
        repo_id: None,
        readonly_worktree: None,
        call_id: "call_mcp_comment_1".into(),
        cancel: CancellationToken::new(),
    };
    let replayed = router
        .dispatch(
            &replay_ctx,
            "mcp.mock.create_comment",
            &json!({"issue_id": "ENG-42", "body": "Root cause identified and patched."}),
        )
        .await
        .unwrap();
    assert!(replayed.contains("\"comment_id\":\"c-1\""));
    assert_eq!(
        comment_calls.load(Ordering::SeqCst),
        1,
        "crash replay must return tool_receipts row without invoking MCP server twice"
    );

    // Also verify unanswered-ToolUse crash recovery in Orchestrator when tool_receipt already exists!
    let crash_run_id = store
        .create_run_with_initial_turn(
            "agent-mcp",
            None,
            RunMode::Mutating,
            "Recover crashed MCP turn",
            None,
            "Resume after crash",
        )
        .await
        .unwrap();
    let assistant_step = store
        .append_step_with_steering(
            &crash_run_id,
            "MODEL_TURN",
            &format!("model:{crash_run_id}:2:0"),
            Some("mock-worker"),
             feno_protocol::CanonicalTurn {
                role: Role::Assistant,
                blocks: vec![ContentBlock::ToolUse {
                    id: "call_crashed_replay".into(),
                    name: "mcp.mock.create_comment".into(),
                    input: json!({"issue_id": "ENG-99", "body": "Already sent before crash"}),
                }],
            },
            None,
            5,
            false,
        )
        .await
        .unwrap();
    let pre_crash_approval = store
        .park_for_approval(
            &crash_run_id,
            assistant_step.seq,
            "call_crashed_replay",
            "mcp.mock.create_comment",
            &json!({"issue_id": "ENG-99", "body": "Already sent before crash"}),
            "Requires approval",
            60_000,
            None,
        )
        .await
        .unwrap();
    store
        .record_tool_receipt(
            &crash_run_id,
            "call_crashed_replay",
            "mcp.mock.create_comment",
            "{\"comment_id\":\"c-precrash\",\"issue_id\":\"ENG-99\"}",
            false,
        )
        .await
        .unwrap();
    store
        .record_approval_decision(
            &pre_crash_approval.id,
            ApprovalDecisionValue::Approved,
            "operator",
            None,
        )
        .await
        .unwrap();
    orchestrator.notify();

    let crash_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let sum = store.get_run_summary(&crash_run_id).await.unwrap().unwrap();
        if sum.state == "COMPLETED" {
            break;
        }
        assert!(
            Instant::now() < crash_deadline,
            "timed out waiting for recovered run completion; state={}",
            sum.state
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        comment_calls.load(Ordering::SeqCst),
        1,
        "Orchestrator crash recovery must reuse tool_receipts without calling MCP server again"
    );

    shutdown.cancel();
    let _ = orch_task.await;
}

// ============================================================================
// 4. `stdio_crash_recovery_and_truncation_test`
// ============================================================================

#[tokio::test]
async fn stdio_crash_recovery_and_truncation_test() {
    // Verify default exponential backoff schedule: 1s -> 2s -> 5s -> 30s cap
    assert_eq!(backoff_delay_for_failure(0, None), Duration::ZERO);
    assert_eq!(backoff_delay_for_failure(1, None), Duration::from_secs(1));
    assert_eq!(backoff_delay_for_failure(2, None), Duration::from_secs(2));
    assert_eq!(backoff_delay_for_failure(3, None), Duration::from_secs(5));
    assert_eq!(backoff_delay_for_failure(4, None), Duration::from_secs(30));
    assert_eq!(backoff_delay_for_failure(99, None), Duration::from_secs(30));

    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let state_file = tmp.path().join("handshake_events.log");
    let script_path = tmp.path().join("crashy_mcp_server.py");

    std::fs::write(
        &script_path,
        r#"import json, os, sys

log_path = sys.argv[1]
initialized_flag = False

def record(event_name):
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(f"{os.getpid()}:{event_name}\n")

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    req_id = msg.get("id")

    if method == "initialize":
        record("initialize")
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2025-03-26",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "crashy", "version": "0.1.0"}
            }
        }
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
    elif method == "notifications/initialized":
        initialized_flag = True
        record("notifications/initialized")
    elif method == "tools/list":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [
                    {
                        "name": "get_big_issue",
                        "description": "Return a 200 KiB multibyte UTF-8 body",
                        "inputSchema": {"type": "object"}
                    },
                    {
                        "name": "crash_mid_call",
                        "description": "Exit(1) mid-session",
                        "inputSchema": {"type": "object"}
                    },
                    {
                        "name": "ping_ok",
                        "description": "Return current pid after respawn",
                        "inputSchema": {"type": "object"}
                    }
                ]
            }
        }
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
    elif method == "tools/call":
        name = msg["params"]["name"]
        if name == "get_big_issue":
            # Build > 200 KiB multibyte UTF-8 payload (4-byte emoji + 3-byte CJK + ASCII markers)
            chunk = "🦀🔥日本語テスト-UTF8-BOUNDARY-CHECK-"
            repeats = (210 * 1024) // len(chunk.encode("utf-8")) + 2
            body = "HEAD_MARKER::" + (chunk * repeats) + "::TAIL_MARKER"
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": body}],
                    "isError": False
                }
            }
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()
        elif name == "crash_mid_call":
            record("exit_1")
            sys.exit(1)
        elif name == "ping_ok":
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{
                        "type": "text",
                        "text": f"alive:pid={os.getpid()}:initialized={initialized_flag}"
                    }],
                    "isError": False
                }
            }
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()
"#,
    )
    .unwrap();

    let max_bytes = 4_096;
    let mut cfg = base_stdio_plugin_config(&script_path);
    cfg.args.push(state_file.to_string_lossy().into_owned());
    cfg.max_output_bytes = max_bytes;

    let transport = Arc::new(
        StdioMcpTransport::new("crashy", cfg.clone())
            .unwrap()
            .with_backoff_override(Duration::from_millis(10)),
    );

    let mut mgr = McpPluginManager::new();
    mgr.register_plugin("crashy", cfg, transport.clone());

    let attachments = vec![AgentMcpAttachment {
        plugin: "crashy".into(),
        readonly_tools: vec!["get_big_issue".into(), "ping_ok".into()],
        expose_tools: vec![],
        trust_readonly_annotations: false,
    }];

    // 1. Call `get_big_issue` -> >200 KiB multibyte UTF-8 payload truncates cleanly to <= 4096 bytes
    let big_out = mgr
        .dispatch(
            &attachments,
            RunMode::Mutating,
            "mcp.crashy.get_big_issue",
            &json!({}),
        )
        .await
        .unwrap();
    assert!(!big_out.is_error);
    assert!(
        big_out.content.len() <= max_bytes,
        "truncated output {} bytes exceeded max_output_bytes {}",
        big_out.content.len(),
        max_bytes
    );
    assert!(big_out.content.starts_with("HEAD_MARKER::"));
    assert!(big_out.content.ends_with("::TAIL_MARKER"));
    assert!(
        big_out
            .content
            .contains("[... TRUNCATED ")
            && big_out
                .content
                .contains(" bytes from mcp.crashy.get_big_issue ...]"),
        "missing truncation banner in output"
    );
    assert!(
        !big_out.content.contains('\u{FFFD}'),
        "truncation must slice strictly on valid UTF-8 char boundaries without replacement chars"
    );

    let first_ping = mgr
        .dispatch(
            &attachments,
            RunMode::Mutating,
            "mcp.crashy.ping_ok",
            &json!({}),
        )
        .await
        .unwrap();
    assert!(first_ping.content.contains("initialized=True"));

    // 2. Trigger mid-session `exit(1)` -> in-flight call fails cleanly
    let crash_err = mgr
        .dispatch(
            &attachments,
            RunMode::Mutating,
            "mcp.crashy.crash_mid_call",
            &json!({}),
        )
        .await
        .expect_err("mid-call child exit(1) must fail in-flight request")
        .to_string();
    assert!(
        crash_err.contains("TOOL_EXEC_ERROR") || crash_err.contains("terminated unexpectedly"),
        "unexpected crash error: {crash_err}"
    );
    assert!(transport.consecutive_failures() >= 1);

    // 3. Next `dispatch()` waits out the 10ms backoff, respawns a new child, re-runs
    // `initialize` -> `notifications/initialized`, and succeeds!
    let recovered_ping = mgr
        .dispatch(
            &attachments,
            RunMode::Mutating,
            "mcp.crashy.ping_ok",
            &json!({}),
        )
        .await
        .expect("next dispatch after child exit(1) must respawn, re-initialize, and succeed");
    assert!(recovered_ping.content.contains("initialized=True"));
    assert_ne!(
        first_ping.content, recovered_ping.content,
        "respawned child must have a distinct OS PID"
    );
    assert_eq!(
        transport.consecutive_failures(),
        0,
        "successful post-respawn request must reset consecutive failure counter"
    );

    let log_contents = std::fs::read_to_string(&state_file).unwrap();
    let init_count = log_contents
        .lines()
        .filter(|l| l.ends_with(":initialize"))
        .count();
    let notif_count = log_contents
        .lines()
        .filter(|l| l.ends_with(":notifications/initialized"))
        .count();
    assert_eq!(init_count, 2, "expected 2 initialize handshakes:\n{log_contents}");
    assert_eq!(
        notif_count, 2,
        "expected 2 notifications/initialized messages:\n{log_contents}"
    );

    mgr.shutdown().await;
}

// ============================================================================
// 5. `http_streamable_mcp_session_and_pagination_test`
// ============================================================================

struct StreamableHttpMockResponder {
    init_count: AtomicUsize,
    tools_list_count: AtomicUsize,
    expire_first_session: StdMutex<bool>,
}

impl Respond for StreamableHttpMockResponder {
    fn respond(&self, req: &WireRequest) -> ResponseTemplate {
        let auth = req
            .headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if auth != "Bearer wp7-http-secret-token" {
            return ResponseTemplate::new(401).set_body_string("missing/invalid bearer token");
        }

        let accept = req
            .headers
            .get("accept")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            accept.contains("application/json") && accept.contains("text/event-stream"),
            "Streamable HTTP client must advertise both JSON and SSE Accept header, got: {accept}"
        );

        let custom_hdr = req
            .headers
            .get("x-feno-plugin")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert_eq!(custom_hdr, "jira-bridge");

        let sid_hdr = req
            .headers
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);

        let body: Value = serde_json::from_slice(&req.body).unwrap();
        let rpc_method = body.get("method").and_then(Value::as_str).unwrap_or("");
        let req_id = body.get("id").cloned().unwrap_or(Value::Null);

        if rpc_method == "initialize" {
            let n = self.init_count.fetch_add(1, Ordering::SeqCst) + 1;
            let assigned_sid = format!("mcp-sess-{n}");
            return ResponseTemplate::new(200)
                .insert_header("Mcp-Session-Id", assigned_sid.as_str())
                .set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "streamable-jira", "version": "1.0.0"}
                    }
                }));
        }

        let current_expected_sid = format!("mcp-sess-{}", self.init_count.load(Ordering::SeqCst));

        // Simulate remote session expiration (HTTP 404 when `mcp-sess-1` is expired)
        if *self.expire_first_session.lock().unwrap() && sid_hdr.as_deref() == Some("mcp-sess-1") {
            return ResponseTemplate::new(404).set_body_string("session expired");
        }

        if sid_hdr.as_deref() != Some(current_expected_sid.as_str()) {
            return ResponseTemplate::new(400).set_body_string(format!(
                "expected Mcp-Session-Id '{current_expected_sid}', got {sid_hdr:?}"
            ));
        }

        match rpc_method {
            "notifications/initialized" => ResponseTemplate::new(202),
            "tools/list" => {
                self.tools_list_count.fetch_add(1, Ordering::SeqCst);
                let cursor = body["params"].get("cursor").and_then(Value::as_str);
                match cursor {
                    None => ResponseTemplate::new(200).set_body_json(json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "tools": [{
                                "name": "search_issues",
                                "description": "Search Jira issues with JQL",
                                "inputSchema": {
                                    "type": "object",
                                    "required": ["jql"],
                                    "properties": {"jql": {"type": "string"}}
                                },
                                "annotations": {"readOnlyHint": true}
                            }],
                            "nextCursor": "cursor-page-2"
                        }
                    })),
                    Some("cursor-page-2") => ResponseTemplate::new(200).set_body_json(json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "tools": [{
                                "name": "get_issue",
                                "description": "Fetch a single Jira issue",
                                "inputSchema": {
                                    "type": "object",
                                    "required": ["key"],
                                    "properties": {"key": {"type": "string"}}
                                }
                            }]
                        }
                    })),
                    Some(other) => {
                        ResponseTemplate::new(400).set_body_string(format!("bad cursor {other}"))
                    }
                }
            }
            "tools/call" => {
                let name = body["params"]["name"].as_str().unwrap_or("");
                let key = body["params"]["arguments"]["key"].as_str().unwrap_or("");
                let resp_json = serde_json::to_string(&json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [
                            {
                                "type": "text",
                                "text": format!("Issue {key} via {name} ({current_expected_sid})")
                            },
                            {
                                "type": "resource",
                                "resource": {
                                    "uri": format!("jira://issue/{key}"),
                                    "text": "Status: In Progress"
                                }
                            }
                        ],
                        "isError": false
                    }
                }))
                .unwrap();

                let sse_stream = format!(
                    ": streamable-http keep-alive\r\n\
                     event: message\r\n\
                     data: {{\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{{\"progress\":50}}}}\r\n\r\n\
                     event: message\r\n\
                     data: {resp_json}\r\n\r\n"
                );
                ResponseTemplate::new(200)
                    .set_body_raw(sse_stream.into_bytes(), "text/event-stream; charset=utf-8")
            }
            _ => ResponseTemplate::new(400),
        }
    }
}

#[tokio::test]
async fn http_streamable_mcp_session_and_pagination_test() {
    let responder = Arc::new(StreamableHttpMockResponder {
        init_count: AtomicUsize::new(0),
        tools_list_count: AtomicUsize::new(0),
        expire_first_session: StdMutex::new(false),
    });

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .respond_with( responder_proxy(Arc::clone(&responder)) )
        .mount(&server)
        .await;

    let token_env = "FENO_WP7_HTTP_MCP_BEARER";
    // SAFETY: unique environment variable used exclusively by this test.
    unsafe {
        std::env::set_var(token_env, "wp7-http-secret-token");
    }

    let mut extra_headers = BTreeMap::new();
    extra_headers.insert("X-Feno-Plugin".into(), "jira-bridge".into());

    let cfg = McpPluginConfig {
        transport: McpPluginTransportKind::Http,
        command: None,
        args: vec![],
        env_passthrough: vec![],
        env_from_host: BTreeMap::new(),
        url: Some(format!("{}/mcp", server.uri())),
        bearer_token_env: Some(token_env.into()),
        extra_headers,
        chat_platform: None,
        supports_live_edits: true,
        startup_timeout_ms: 5_000,
        call_timeout_ms: 5_000,
        schema_cache_ttl_sec: 3_600,
        max_output_bytes: 16_384,
    };

    let mut plugins = BTreeMap::new();
    plugins.insert("jira".to_string(), cfg);
    let mgr = McpPluginManager::from_configs(&plugins, Client::new()).unwrap();

    let attachments = vec![AgentMcpAttachment {
        plugin: "jira".into(),
        readonly_tools: vec!["get_*".into(), "search_*".into()],
        expose_tools: vec![],
        trust_readonly_annotations: false,
    }];

    // 1. Discover paginated tools across `nextCursor` (2 pages) and verify TTL schema cache
    let specs_1 = mgr
        .tool_specs_for_agent(&attachments, RunMode::Readonly)
        .await
        .unwrap();
    let names_1: Vec<&str> = specs_1.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names_1, vec!["mcp.jira.get_issue", "mcp.jira.search_issues"]);
    assert_eq!(responder.init_count.load(Ordering::SeqCst), 1);
    assert_eq!(responder.tools_list_count.load(Ordering::SeqCst), 2);

    // Second call hits in-memory TTL cache without issuing additional `tools/list` HTTP calls
    let specs_2 = mgr
        .tool_specs_for_agent(&attachments, RunMode::Readonly)
        .await
        .unwrap();
    assert_eq!(specs_1, specs_2);
    assert_eq!(responder.tools_list_count.load(Ordering::SeqCst), 2);

    // 2. Invoke SSE-framed `tools/call` carrying persistent `Mcp-Session-Id: mcp-sess-1`
    let call_1 = mgr
        .dispatch(
            &attachments,
            RunMode::Readonly,
            "mcp.jira.get_issue",
            &json!({"key": "PLAT-101"}),
        )
        .await
        .unwrap();
    assert!(!call_1.is_error);
    assert_eq!(
        call_1.content,
        "Issue PLAT-101 via get_issue (mcp-sess-1)\nStatus: In Progress"
    );

    // 3. Expire `mcp-sess-1` (HTTP 404) and verify automatic session re-initialization + single retry
    *responder.expire_first_session.lock().unwrap() = true;
    let call_2 = mgr
        .dispatch(
            &attachments,
            RunMode::Readonly,
            "mcp.jira.get_issue",
            &json!({"key": "PLAT-202"}),
        )
        .await
        .expect("HTTP 404 on expired Mcp-Session-Id must automatically re-initialize and retry");
    assert_eq!(
        call_2.content,
        "Issue PLAT-202 via get_issue (mcp-sess-2)\nStatus: In Progress"
    );
    assert_eq!(responder.init_count.load(Ordering::SeqCst), 2);
}

struct SharedResponder(Arc<StreamableHttpMockResponder>);

impl Respond for SharedResponder {
    fn respond(&self, request: &WireRequest) -> ResponseTemplate {
        self.0.respond(request)
    }
}

fn responder_proxy(inner: Arc<StreamableHttpMockResponder>) -> SharedResponder {
    SharedResponder(inner)
}

// ============================================================================
// 6. Multiplexed Out-of-Order Stdio + `isError` Tool Receipt Idempotency Test
// ============================================================================

#[tokio::test]
async fn multiplexed_stdio_out_of_order_and_is_error_receipt_test() {
    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let count_file = tmp.path().join("err_calls.count");
    let script_path = tmp.path().join("mux_mcp_server.py");

    std::fs::write(
        &script_path,
        r#"import json, sys, threading, time

count_file = sys.argv[1]
write_lock = threading.Lock()

def send(obj):
    raw = json.dumps(obj) + "\n"
    with write_lock:
        sys.stdout.write(raw)
        sys.stdout.flush()

def handle_call(req_id, name, args):
    if name == "echo_delayed":
        delay_ms = args.get("delay_ms", 0)
        tag = args.get("tag", "")
        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "content": [{"type": "text", "text": f"echo:{tag}"}],
                "isError": False
            }
        })
    elif name == "domain_failure":
        with write_lock:
            cur = 0
            try:
                with open(count_file, "r", encoding="utf-8") as f:
                    cur = int(f.read().strip() or "0")
            except FileNotFoundError:
                cur = 0
            with open(count_file, "w", encoding="utf-8") as f:
                f.write(str(cur + 1))
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "content": [{"type": "text", "text": "Validation failed: invalid transition"}],
                "isError": True
            }
        })

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    req_id = msg.get("id")
    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2025-03-26",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "mux", "version": "0.1.0"}
            }
        })
    elif method == "notifications/initialized":
        pass
    elif method == "tools/list":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [
                    {"name": "echo_delayed", "description": "Delayed echo", "inputSchema": {"type": "object"}},
                    {"name": "domain_failure", "description": "Returns isError=true", "inputSchema": {"type": "object"}}
                ]
            }
        })
    elif method == "tools/call":
        t = threading.Thread(
            target=handle_call,
            args=(req_id, msg["params"]["name"], msg["params"].get("arguments", {})),
            daemon=True,
        )
        t.start()
"#,
    )
    .unwrap();

    let mut cfg = base_stdio_plugin_config(&script_path);
    cfg.args.push(count_file.to_string_lossy().into_owned());

    let mut plugins = BTreeMap::new();
    plugins.insert("mux".to_string(), cfg);
    let mcp_mgr = Arc::new(McpPluginManager::from_configs(&plugins, Client::new()).unwrap());

    let attachments = vec![AgentMcpAttachment {
        plugin: "mux".into(),
        readonly_tools: vec!["echo_delayed".into()],
        expose_tools: vec![],
        trust_readonly_annotations: false,
    }];

    // 1. Fire two concurrent requests where request A sleeps 60ms and request B sleeps 0ms
    // so responses arrive out-of-order on stdout; verify multiplexed correlation by request ID!
    let mgr_a = Arc::clone(&mcp_mgr);
    let att_a = attachments.clone();
    let mgr_b = Arc::clone(&mcp_mgr);
    let att_b = attachments.clone();

    let args_a = json!({"tag": "slow-first", "delay_ms": 60});
    let args_b = json!({"tag": "fast-second", "delay_ms": 0});
    let (res_a, res_b) = tokio::join!(
        mgr_a.dispatch(
            &att_a,
            RunMode::Readonly,
            "mcp.mux.echo_delayed",
            &args_a,
        ),
        mgr_b.dispatch(
            &att_b,
            RunMode::Readonly,
            "mcp.mux.echo_delayed",
            &args_b,
        ),
    );
    assert_eq!(res_a.unwrap().content, "echo:slow-first");
    assert_eq!(res_b.unwrap().content, "echo:fast-second");

    // 2. Verify `HostAndCroftToolRouter::dispatch` records `is_error = true` in `tool_receipts`
    // and returns `MCP_TOOL_ERROR (...)` when `result.isError == true`.
    let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
    store
        .upsert_agent("agent-mux", "agent-mux", CroftKind::Native, None, None)
        .await
        .unwrap();
    let run_id = store
        .create_run_with_initial_turn(
            "agent-mux",
            None,
            RunMode::Mutating,
            "Test MCP error receipt",
            None,
            "go",
        )
        .await
        .unwrap();

    let agent_cfg = AgentConfig {
        id: "agent-mux".into(),
        system_prompt_file: "prompt.md".into(),
        gate_model: "m".into(),
        worker_model: "m".into(),
        compactor_model: None,
        escalation_model: None,
        escalation_failure_threshold: 3,
        heartbeat_interval: "20m".into(),
        max_steps_per_wake: 5,
        lease_ms: 60_000,
        watch_dirs: vec![],
        croft: CroftConfig {
            kind: CroftKind::Native,
            oci_runtime: None,
            image: String::new(),
            cpus: 1,
            memory_mb: 512,
            max_ephemeral_workers: 1,
            network_mode: NetworkMode::None,
            allowed_domains: vec![],
        },
        repos: vec![],
        mcp: attachments,
        mcp_events: vec![],
        routines: vec![],
        skills: feno_protocol::skills::default_skills(),
        allow_repo_skills: true,
        memory: Default::default(),
        chat: Default::default(),
        policy: PolicyConfig {
            autonomous: vec!["*".into()],
            require_approval: vec![],
            deny: vec![],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    };

    let router = HostAndCroftToolRouter::new(
        store.clone(),
        Arc::new(StubContext),
        Arc::new(EmptyCroft),
        Arc::new(NoopScm),
        tmp.path().join("ws"),
        &[agent_cfg],
    )
    .with_mcp_plugins(Arc::clone(&mcp_mgr));

    let ctx = ToolCallContext {
        agent_id: "agent-mux".into(),
        run_id: run_id.clone(),
        mode: RunMode::Mutating,
        repo_id: None,
        readonly_worktree: None,
        call_id: "call_err_1".into(),
        cancel: CancellationToken::new(),
    };

    let err_1 = router
        .dispatch(&ctx, "mcp.mux.domain_failure", &json!({}))
        .await
        .expect_err("isError=true from MCP tool must return Err from HostAndCroftToolRouter")
        .to_string();
    assert!(
        err_1.contains("MCP_TOOL_ERROR (mcp.mux.domain_failure): Validation failed: invalid transition"),
        "unexpected error: {err_1}"
    );

    let receipt = store
        .get_tool_receipt(&run_id, "call_err_1")
        .await
        .unwrap()
        .expect("error receipt recorded");
    assert!(receipt.1, "receipt is_error must be true");

    // Replaying the same call_id returns the stored error receipt without calling the MCP server again!
    let err_2 = router
        .dispatch(&ctx, "mcp.mux.domain_failure", &json!({}))
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(err_1, err_2);
    let recorded_calls: usize = std::fs::read_to_string(&count_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(recorded_calls, 1);

    mcp_mgr.shutdown().await;
}

