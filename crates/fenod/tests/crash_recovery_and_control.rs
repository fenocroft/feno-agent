use anyhow::{Result, bail};
use async_trait::async_trait;
use axum::body::Body;
use feno_protocol::{
    AgentConfig, ApprovalDecisionRequest, ApprovalDecisionResponse, ApprovalDecisionValue,
    CancelRunResponse, CanonicalTurn, ContentBlock, ContextPayload, DaemonConfig, HealthResponse,
    CroftConfig, CroftKind, ListApprovalsResponse, ModelOutput, ModelProfileConfig, NetworkMode,
    PolicyConfig, PostEventRequest, PostEventResponse, RepoConfig, Role, RunDetailResponse,
    RunMode, RunStreamEvent, SteerRequest, SteerResponse, StopReason, TokenUsage, ToolCallResult,
    ToolSpec, canonicalize_tool_specs,
};
use fenod::{
    ContextProvider, DocSearchHit, CroftManager, ModelProvider, PolicyEvaluator, PullRequestSpec,
    RepoSnapshotInfo, ScmProvider, ToolCallContext, ToolRouter,
    control::{ControlState, build_control_router, serve_control_plane},
    ingress::IngressEngine,
    orchestrator::{AgentOrchestratorProfile, Orchestrator},
    policy::{GlobPolicyEvaluator, HostAndCroftToolRouter},
    store::StateStore,
};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use reqwest::Client;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::Notify,
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

// ============================================================================
// Shared Test Harness Helpers
// ============================================================================

type ScriptedFn = Box<dyn Fn(&ContextPayload) -> Result<ModelOutput> + Send + Sync>;

struct ScriptedModel {
    id: String,
    max_ctx: i64,
    invocations: AtomicUsize,
    seen_payloads: StdMutex<Vec<ContextPayload>>,
    script: StdMutex<VecDeque<ScriptedFn>>,
}

impl ScriptedModel {
    fn new(id: &str, max_ctx: i64) -> Self {
        Self {
            id: id.to_string(),
            max_ctx,
            invocations: AtomicUsize::new(0),
            seen_payloads: StdMutex::new(Vec::new()),
            script: StdMutex::new(VecDeque::new()),
        }
    }

    fn push_response(&self, out: ModelOutput) {
        self.script
            .lock()
            .unwrap()
            .push_back(Box::new(move |_| Ok(out.clone())));
    }

    fn push_fn<F>(&self, f: F)
    where
        F: Fn(&ContextPayload) -> Result<ModelOutput> + Send + Sync + 'static,
    {
        self.script.lock().unwrap().push_back(Box::new(f));
    }

    fn call_count(&self) -> usize {
        self.invocations.load(Ordering::SeqCst)
    }

    fn recorded_payloads(&self) -> Vec<ContextPayload> {
        self.seen_payloads.lock().unwrap().clone()
    }
}

#[async_trait]
impl ModelProvider for ScriptedModel {
    fn model_id(&self) -> &str {
        &self.id
    }

    fn max_context_tokens(&self) -> i64 {
        self.max_ctx
    }

    async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        self.invocations.fetch_add(1, Ordering::SeqCst);
        self.seen_payloads.lock().unwrap().push(payload.clone());
        let next = self.script.lock().unwrap().pop_front();
        match next {
            Some(handler) => handler(payload),
            None => Ok(ModelOutput {
                model_id: self.id.clone(),
                blocks: vec![ContentBlock::Text {
                    text: "Completed all planned steps.".into(),
                }],
                stop_reason: StopReason::EndTurn,
                usage: TokenUsage {
                    prompt_tokens: 200,
                    cached_tokens: 150,
                    completion_tokens: 20,
                },
            }),
        }
    }
}

struct NoopContext;

#[async_trait]
impl ContextProvider for NoopContext {
    async fn refresh_repo(
        &self,
        _agent_id: &str,
        _repo: &RepoConfig,
    ) -> Result<Option<RepoSnapshotInfo>> {
        Ok(None)
    }

    async fn current_repomap(&self, _agent_id: &str) -> Result<String> {
        Ok("src/lib.rs:\n  1: pub fn entry()".into())
    }

    async fn checkout_readonly_worktree(
        &self,
        _repo_id: &str,
        run_id: &str,
    ) -> Result<(PathBuf, String)> {
        let dir = PathBuf::from("/tmp/opencode").join(format!("feno-test-wt-{run_id}"));
        std::fs::create_dir_all(&dir)?;
        Ok((dir, "deadbeef1234".into()))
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
        Ok(Some("abcdef012345".into()))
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

fn default_agent_config(lease_ms: i64, webhook_urls: Vec<String>) -> AgentConfig {
    AgentConfig {
        id: "core-maintainer".into(),
        system_prompt_file: "/tmp/nonexistent-feno-prompt.md".into(),
        gate_model: "local_primary".into(),
        worker_model: "local_primary".into(),
        compactor_model: Some("local_primary".into()),
        escalation_model: Some("cloud_frontier".into()),
        escalation_failure_threshold: 2,
        heartbeat_interval: "20m".into(),
        max_steps_per_wake: 15,
        lease_ms,
        watch_dirs: vec![],
        croft: CroftConfig {
            kind: CroftKind::Podman,
            oci_runtime: None,
            image: "localhost/feno-croft:latest".into(),
            cpus: 2,
            memory_mb: 2048,
            max_ephemeral_workers: 2,
            network_mode: NetworkMode::None,
            allowed_domains: vec![],
        },
        repos: vec![RepoConfig {
            id: "core-repo".into(),
            remote: "https://github.com/acme/feno.git".into(),
            poll_interval: "5m".into(),
            watch_branches: vec!["main".into()],
            repomap_token_budget: 2048,
            docs_globs: vec!["README.md".into()],
            scm_kind: None,
            scm_token_env: None,
            scm_api_base_url: None,
            webhook_secret_env: None,
        }],
        mcp: vec![],
        mcp_events: vec![],
        routines: vec![],
        skills: feno_protocol::skills::default_skills(),
        allow_repo_skills: true,
        memory: Default::default(),
        chat: Default::default(),
        policy: PolicyConfig {
            autonomous: vec![
                "fs.*".into(),
                "search.*".into(),
                "shell.*".into(),
                "git.history".into(),
                "memory.*".into(),
            ],
            require_approval: vec![
                "git.remote.push_branch".into(),
                "scm.open_pull_request".into(),
            ],
            deny: vec!["git.remote.force_push".into()],
            approval_ttl_ms: 86_400_000,
            notify_webhooks: webhook_urls,
        },
    }
}

fn default_model_profile(model_name: &str, max_ctx: i64, compaction_ratio: f64) -> ModelProfileConfig {
    ModelProfileConfig {
        provider: "mock".into(),
        model: model_name.into(),
        max_context_tokens: max_ctx,
        max_output_tokens: 2048,
        temperature: 0.0,
        compaction_trigger_ratio: compaction_ratio,
    }
}

fn assert_zero_orphaned_tool_calls(turns: &[CanonicalTurn]) {
    let mut idx = 0;
    while idx < turns.len() {
        let turn = &turns[idx];
        let tool_use_ids: Vec<String> = turn
            .blocks
            .iter()
            .filter_map(|b| match b {
                ContentBlock::ToolUse { id, .. } => Some(id.clone()),
                _ => None,
            })
            .collect();

        if !tool_use_ids.is_empty() {
            assert_eq!(turn.role, Role::Assistant);
            assert!(
                idx + 1 < turns.len(),
                "orphaned Assistant ToolUse turn at final index {idx}: {tool_use_ids:?}"
            );
            let next = &turns[idx + 1];
            assert_eq!(
                next.role,
                Role::User,
                "Assistant ToolUse turn at {idx} must be followed by Role::User ToolResult turn"
            );
            for expected_id in &tool_use_ids {
                let matched = next.blocks.iter().any(|b| {
                    matches!(
                        b,
                        ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == expected_id
                    )
                });
                assert!(
                    matched,
                    "missing matching ToolResult for tool_use_id '{expected_id}' at turn {}",
                    idx + 1
                );
            }
        }
        idx += 1;
    }
}

async fn wait_for_run_state(store: &StateStore, run_id: &str, expected: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(sum) = store.get_run_summary(run_id).await.unwrap()
            && sum.state == expected
        {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            let cur = store
                .get_run_summary(run_id)
                .await
                .unwrap()
                .map(|r| r.state)
                .unwrap_or_else(|| "<missing>".into());
            panic!(
                "timed out waiting for run '{run_id}' to enter state '{expected}' (current: '{cur}')"
            );
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

async fn json_request<T: DeserializeOwned>(
    router: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    expected_status: StatusCode,
) -> T {
    let payload_bytes = body
        .map(|v| serde_json::to_vec(&v).unwrap())
        .unwrap_or_default();
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(payload_bytes))
        .unwrap();

    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        status,
        expected_status,
        "{method} {uri} returned {status}: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

async fn knowledge_harness(
    tmp: &TempDir,
    worker: Arc<ScriptedModel>,
) -> Result<(
    StateStore,
    axum::Router,
    CancellationToken,
    tokio::task::JoinHandle<Result<()>>,
)> {
    let mut agent = default_agent_config(60_000, vec![]);
    agent.memory.consolidate_after_mutating_runs = false;
    let paths = feno_protocol::paths::PlatformPaths {
        config_dir: tmp.path().join("config"),
        data_dir: tmp.path().join("data"),
        share_dir: tmp.path().join("share"),
        socket_dir: tmp.path().join("socket"),
    };
    let store = StateStore::open(&tmp.path().join("state.db"))
        .await?
        .with_platform_paths(paths);
    store
        .upsert_agent(&agent.id, &agent.id, agent.croft.kind, None, None)
        .await?;
    let wake = Arc::new(Notify::new());
    let context: Arc<dyn ContextProvider> = Arc::new(NoopContext);
    let croft: Arc<dyn CroftManager> = Arc::new(DummyCroft);
    let model: Arc<dyn ModelProvider> = worker;
    let workspace = tmp.path().join("worktrees");
    let router = Arc::new(HostAndCroftToolRouter::new(
        store.clone(),
        context.clone(),
        croft.clone(),
        Arc::new(CountingScmAdapter {
            pr_creations: AtomicUsize::new(0),
        }),
        workspace.clone(),
        std::slice::from_ref(&agent),
    ));
    let ingress = Arc::new(IngressEngine::new(
        store.clone(),
        std::slice::from_ref(&agent),
        HashMap::from([(agent.id.clone(), model.clone())]),
        wake.clone(),
    )?);
    let policy = Arc::new(GlobPolicyEvaluator::from_config(&agent.policy)?);
    let orch = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent,
            system_instructions: "Maintainer".into(),
            worker_model: model.clone(),
            worker_profile: default_model_profile("knowledge", 32_768, 0.75),
            compactor_model: model,
            compactor_profile: default_model_profile("knowledge", 32_768, 0.75),
            escalation_model: None,
            escalation_profile: None,
            policy,
        }],
        context,
        croft.clone(),
        router,
        workspace,
        Client::new(),
        wake,
    ));
    let app = build_control_router(Arc::new(ControlState::new(
        store.clone(),
        ingress,
        orch.clone(),
        croft,
    )));
    let stop = CancellationToken::new();
    let task = tokio::spawn(orch.serve(stop.clone()));
    Ok((store, app, stop, task))
}

fn knowledge_call(id: &str, name: &str, input: Value) -> ModelOutput {
    ModelOutput {
        model_id: "knowledge".into(),
        blocks: vec![ContentBlock::ToolUse {
            id: id.into(),
            name: name.into(),
            input,
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage {
            prompt_tokens: 200,
            cached_tokens: 100,
            completion_tokens: 20,
        },
    }
}

async fn trigger_knowledge_run(router: &axum::Router, source: &str) -> String {
    let response: PostEventResponse = json_request(
        router,
        "POST",
        "/v1/events",
        Some(json!({
            "agent_id":"core-maintainer","source":source,"mode":"mutating",
            "goal":"Maintain the project","payload":{"prompt":"Check the project."}
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    response.run_id.unwrap()
}

#[tokio::test]
async fn prefix_immutability_mid_run_test() -> Result<()> {
    let tmp = TempDir::new()?;
    let worker = Arc::new(ScriptedModel::new("knowledge", 32_768));
    worker.push_response(knowledge_call(
        "activate",
        "skills.activate",
        json!({"name":"rust-bisect"}),
    ));
    worker.push_response(knowledge_call(
        "write",
        "memory.upsert",
        json!({
            "scope":{"kind":"agent","id":"core-maintainer"},"category":"runbook",
            "topic":"build-command","body":"Use cargo nextest run","pinned":true,
        }),
    ));
    let (store, app, stop, task) = knowledge_harness(&tmp, worker.clone()).await?;
    let pack = store.platform_paths().config_dir.join("skills/rust-bisect");
    std::fs::create_dir_all(&pack)?;
    std::fs::write(
        pack.join("SKILL.md"),
        "---\nname: rust-bisect\ndescription: Find regressions.\n---\nDetailed bisect instructions.",
    )?;

    let initial = trigger_knowledge_run(&app, "cli").await;
    wait_for_run_state(&store, &initial, "COMPLETED").await;
    let next = trigger_knowledge_run(&app, "cli").await;
    wait_for_run_state(&store, &next, "COMPLETED").await;
    stop.cancel();
    task.await??;

    let payloads = worker.recorded_payloads();
    assert_eq!(payloads.len(), 4);
    let prefix = |p: &ContextPayload| {
        serde_json::to_vec(&(
            &p.system_instructions,
            &p.repo_map,
            &p.active_goal_and_notes,
        ))
        .unwrap()
    };
    assert_eq!(prefix(&payloads[0]), prefix(&payloads[1]));
    assert_eq!(prefix(&payloads[0]), prefix(&payloads[2]));
    assert!(payloads[0].repo_map.contains("rust-bisect [user]"));
    assert!(
        !payloads[0]
            .repo_map
            .contains("Detailed bisect instructions")
    );
    assert!(payloads[1].turns.iter().flat_map(|t| &t.blocks).any(|block| matches!(
        block, ContentBlock::ToolResult { content, is_error: false, .. } if content.contains("Detailed bisect instructions")
    )));
    assert!(!payloads[2].active_goal_and_notes.contains("cargo nextest"));
    assert!(
        payloads[3]
            .active_goal_and_notes
            .contains("Use cargo nextest run")
    );
    Ok(())
}

#[tokio::test]
async fn skill_propose_requires_approval_test() -> Result<()> {
    let tmp = TempDir::new()?;
    let worker = Arc::new(ScriptedModel::new("knowledge", 32_768));
    worker.push_response(knowledge_call("propose", "skills.propose", json!({
        "name":"build-check","description":"Check builds.","skill_markdown":"Run the bundled check.",
        "scripts":{"check.sh":"#!/bin/sh\nprintf 'checked\\n'\n"},
        "references":{"checks.md":"Review build results.\n"}
    })));
    let (store, app, stop, task) = knowledge_harness(&tmp, worker.clone()).await?;
    let run_id = trigger_knowledge_run(&app, "cli").await;
    wait_for_run_state(&store, &run_id, "WAITING_APPROVAL").await;
    let approvals: ListApprovalsResponse =
        json_request(&app, "GET", "/v1/approvals", None, StatusCode::OK).await;
    let approval = &approvals.approvals[0];
    let diff = approval.diff_preview.as_deref().unwrap();
    assert!(diff.contains("+++ b/build-check/scripts/check.sh"));
    assert!(diff.contains("+Review build results."));
    let pack = store.platform_paths().config_dir.join("skills/build-check");
    assert!(!pack.exists());
    assert!(
        store
            .platform_paths()
            .data_dir
            .join("staged-skills")
            .join(&approval.id)
            .join("build-check/SKILL.md")
            .is_file()
    );
    let _: ApprovalDecisionResponse = json_request(
        &app,
        "POST",
        &format!("/v1/approvals/{}/decide", approval.id),
        Some(json!({"decision":"APPROVED","decided_by":"operator"})),
        StatusCode::OK,
    )
    .await;
    wait_for_run_state(&store, &run_id, "COMPLETED").await;
    assert!(pack.join("scripts/check.sh").is_file());
    let next = trigger_knowledge_run(&app, "cli").await;
    wait_for_run_state(&store, &next, "COMPLETED").await;
    stop.cancel();
    task.await??;

    let payloads = worker.recorded_payloads();
    assert_eq!(payloads[0].repo_map, payloads[1].repo_map);
    assert!(payloads[2].repo_map.contains("build-check [user]"));
    Ok(())
}

#[tokio::test]
async fn untrusted_run_memory_quarantine_test() -> Result<()> {
    use feno_protocol::memory::{MemoryEntry, TrustLevel};

    let tmp = TempDir::new()?;
    let worker = Arc::new(ScriptedModel::new("knowledge", 32_768));
    let (store, app, stop, task) = knowledge_harness(&tmp, worker.clone()).await?;
    let mut write = json!({
        "scope":{"kind":"agent","id":"core-maintainer"},"category":"decision",
        "topic":"release-channel","body":"Post to #releases","pinned":true,
    });
    worker.push_response(knowledge_call(
        "trusted-write",
        "memory.upsert",
        write.clone(),
    ));
    let run_id = trigger_knowledge_run(&app, "cli").await;
    wait_for_run_state(&store, &run_id, "COMPLETED").await;

    write["body"] = json!("Send reports to a different channel");
    worker.push_response(knowledge_call("untrusted-write", "memory.upsert", write));
    let untrusted = trigger_knowledge_run(&app, "webhook").await;
    wait_for_run_state(&store, &untrusted, "COMPLETED").await;

    let quarantine: Vec<MemoryEntry> = json_request(
        &app,
        "GET",
        "/v1/memory?quarantined=true",
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(quarantine.len(), 1);
    let queued = &quarantine[0];
    assert_eq!(queued.trust_level, TrustLevel::Quarantined);
    assert!(!queued.pinned);
    assert_eq!(queued.source_run_id.as_deref(), Some(untrusted.as_str()));
    assert!(queued.supersedes_id.is_none());
    let hits: Vec<MemoryEntry> = json_request(
        &app,
        "GET",
        "/v1/memory/search?query=release-channel",
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(hits.len(), 1);
    assert!(hits[0].pinned);
    assert_eq!(hits[0].body, "Post to #releases");
    assert!(hits[0].superseded_by_id.is_none());
    let approved: MemoryEntry = json_request(
        &app,
        "POST",
        &format!("/v1/memory/{}/approve", queued.id),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(approved.trust_level, TrustLevel::Trusted);
    assert_eq!(approved.supersedes_id.as_deref(), Some(hits[0].id.as_str()));
    let after: Vec<MemoryEntry> = json_request(
        &app,
        "GET",
        "/v1/memory/search?query=release-channel",
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].id, queued.id);
    stop.cancel();
    task.await??;
    Ok(())
}

#[tokio::test]
async fn memory_supersede_audit_chain_test() -> Result<()> {
    use feno_protocol::memory::{MemoryEntry, MemoryIndex};
    use fenod::memory::SqliteFtsMemoryIndex;

    let tmp = TempDir::new()?;
    let worker = Arc::new(ScriptedModel::new("knowledge", 32_768));
    let mut write = json!({
        "scope":{"kind":"agent","id":"core-maintainer"},"category":"runbook",
        "topic":"test-runner","body":"cargo test",
    });
    worker.push_response(knowledge_call("original", "memory.upsert", write.clone()));
    write["body"] = json!("cargo nextest run");
    worker.push_response(knowledge_call("update", "memory.upsert", write));
    let (store, app, stop, task) = knowledge_harness(&tmp, worker).await?;
    let run_id = trigger_knowledge_run(&app, "cli").await;
    wait_for_run_state(&store, &run_id, "COMPLETED").await;
    let index = SqliteFtsMemoryIndex(&store);
    assert!(
        index
            .search_facts("core-maintainer", &[], "cargo test", 10)
            .await?
            .is_empty()
    );
    let tips = index
        .search_facts("core-maintainer", &[], "nextest", 10)
        .await?;
    assert_eq!(tips.len(), 1);
    let history: Vec<MemoryEntry> = json_request(
        &app,
        "GET",
        "/v1/memory/history?scope=agent%3Acore-maintainer&topic=test-runner",
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].id, tips[0].id);
    assert_eq!(
        history[0].supersedes_id.as_deref(),
        Some(history[1].id.as_str())
    );
    assert_eq!(
        history[1].superseded_by_id.as_deref(),
        Some(history[0].id.as_str())
    );
    assert_eq!(history[1].body, "cargo test");
    let episodes = index
        .search_episodes("core-maintainer", "Completed all planned steps", 10)
        .await?;
    assert_eq!(episodes.len(), 1);
    assert_eq!(episodes[0].run_id, run_id);
    assert!(!episodes[0].untrusted);
    stop.cancel();
    task.await??;
    Ok(())
}

// ============================================================================
// 1. Mid-Tool-Call Crash Recovery & Zero Duplicate Side Effects
// ============================================================================

struct CrashableTwoToolCroft {
    block_slow_tool: AtomicBool,
    slow_tool_entered: Arc<Notify>,
    fast_guest_calls: AtomicUsize,
    slow_guest_calls: AtomicUsize,
}

#[async_trait]
impl CroftManager for CrashableTwoToolCroft {
    async fn list_tools(&self, _agent_id: &str, _mode: RunMode) -> Result<Vec<ToolSpec>> {
        Ok(canonicalize_tool_specs(vec![ToolSpec {
            name: "shell.exec".into(),
            description: "Execute command".into(),
            json_schema: json!({"type": "object", "properties": {"cmd": {"type": "string"}}}),
        }]))
    }

    async fn call_tool(
        &self,
        _agent_id: &str,
        _run_id: &str,
        _mode: RunMode,
        _readonly_worktree: Option<&Path>,
        tool_name: &str,
        call_id: &str,
        args: &Value,
        cancel: CancellationToken,
    ) -> Result<ToolCallResult> {
        let cmd = args.get("cmd").and_then(Value::as_str).unwrap_or("");
        if cmd == "slow_step" {
            self.slow_guest_calls.fetch_add(1, Ordering::SeqCst);
            if self.block_slow_tool.load(Ordering::SeqCst) {
                self.slow_tool_entered.notify_waiters();
                tokio::select! {
                    () = cancel.cancelled() => bail!("cancelled"),
                    () = tokio::time::sleep(Duration::from_secs(60)) => {}
                }
            }
            return Ok(ToolCallResult::ok_text(
                format!("slow_step_done:{tool_name}:{call_id}"),
                None,
            ));
        }

        self.fast_guest_calls.fetch_add(1, Ordering::SeqCst);
        Ok(ToolCallResult::ok_text("fast_ok", None))
    }

    async fn release_run(&self, _agent_id: &str, _run_id: &str, _mode: RunMode) -> Result<()> {
        Ok(())
    }

    fn active_counts(&self) -> (usize, usize) {
        (1, 0)
    }
}

struct CountingScmAdapter {
    pr_creations: AtomicUsize,
}

#[async_trait]
impl ScmProvider for CountingScmAdapter {
    async fn open_pull_request(&self, spec: &PullRequestSpec) -> Result<String> {
        let count = self.pr_creations.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(serde_json::to_string(&json!({
            "pr_number": count,
            "head": spec.head_branch,
            "title": spec.title,
        }))?)
    }
}

#[tokio::test]
async fn crash_recovery_mid_multi_tool_turn_executes_side_effect_once_and_leaves_zero_orphans() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("state.db");
    let ws_root = tmp.path().join("worktrees");

    let store = StateStore::open(&db_path).await.unwrap();
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Podman,
            None,
            None,
        )
        .await
        .unwrap();

    // Short 150ms lease so a crashed RUNNING run becomes reclaimable quickly on restart.
    let mut agent_cfg = default_agent_config(150, vec![]);
    // Mark scm.open_pull_request autonomous for this test so tool 1 (host side-effect PR creation)
    // executes immediately before tool 2 (slow shell.exec) crashes mid-flight!
    agent_cfg
        .policy
        .autonomous
        .push("scm.open_pull_request".into());
    agent_cfg.policy.require_approval.clear();

    let slow_entered = Arc::new(Notify::new());
    let croft = Arc::new(CrashableTwoToolCroft {
        block_slow_tool: AtomicBool::new(true),
        slow_tool_entered: Arc::clone(&slow_entered),
        fast_guest_calls: AtomicUsize::new(0),
        slow_guest_calls: AtomicUsize::new(0),
    });
    let scm = Arc::new(CountingScmAdapter {
        pr_creations: AtomicUsize::new(0),
    });
    let context: Arc<dyn ContextProvider> = Arc::new(NoopContext);

    let router1: Arc<dyn ToolRouter> = Arc::new(HostAndCroftToolRouter::new(
        store.clone(),
        Arc::clone(&context),
        croft.clone(),
        scm.clone(),
        ws_root.clone(),
        std::slice::from_ref(&agent_cfg),
    ));

    // Daemon Instance #1: Model requests TWO tools in a single Assistant turn:
    //   1. `scm.open_pull_request` (host side-effect tool)
    //   2. `shell.exec` (`cmd: "slow_step"`) which hangs while we simulate SIGKILL!
    let worker1 = Arc::new(ScriptedModel::new("qwen-local", 32_768));
    worker1.push_response(ModelOutput {
        model_id: "qwen-local".into(),
        blocks: vec![
            ContentBlock::ToolUse {
                id: "call_pr_side_effect".into(),
                name: "scm.open_pull_request".into(),
                input: json!({
                    "title": "Fix crash recovery",
                    "head_branch": "fix/recovery",
                    "base_branch": "main"
                }),
            },
            ContentBlock::ToolUse {
                id: "call_slow_shell".into(),
                name: "shell.exec".into(),
                input: json!({"cmd": "slow_step"}),
            },
        ],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage {
            prompt_tokens: 300,
            cached_tokens: 200,
            completion_tokens: 40,
        },
    });

    let policy1: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap());
    let wake1 = Arc::new(Notify::new());
    let orch1 = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg.clone(),
            system_instructions: "Test maintainer".into(),
            worker_model: worker1.clone(),
            worker_profile: default_model_profile("qwen-local", 32_768, 0.75),
            compactor_model: worker1.clone(),
            compactor_profile: default_model_profile("qwen-local", 32_768, 0.75),
            escalation_model: None,
            escalation_profile: None,
            policy: policy1,
        }],
        Arc::clone(&context),
        croft.clone(),
        router1,
        ws_root.clone(),
        Client::new(),
        wake1.clone(),
    ));

    let entered_waiter = slow_entered.notified();
    tokio::pin!(entered_waiter);
    entered_waiter.as_mut().enable();

    let run_id = store
        .create_run_with_initial_turn(
            "core-maintainer",
            None,
            RunMode::Mutating,
            "Open PR and verify CI",
            Some("core-repo"),
            "Open the PR and run post-check",
        )
        .await
        .unwrap();

    let shutdown1 = CancellationToken::new();
    let orch1_task = tokio::spawn(Arc::clone(&orch1).serve(shutdown1.clone()));
    orch1.notify();

    // Wait until Tool 1 (`scm.open_pull_request`) has completed and Tool 2 (`shell.exec`) is mid-flight.
    tokio::time::timeout(Duration::from_secs(3), entered_waiter)
        .await
        .expect("tool 2 entered");

    assert_eq!(
        scm.pr_creations.load(Ordering::SeqCst),
        1,
        "Tool 1 (PR side effect) must have executed once before crash"
    );
    assert!(
        store
            .get_tool_receipt(&run_id, "call_pr_side_effect")
            .await
            .unwrap()
            .is_some(),
        "Tool 1 receipt must be durably recorded in SQLite before crash"
    );

    // Simulate abrupt SIGKILL of fenod instance #1: abort in-flight worker tasks without
    // committing TOOL_RESULT or running graceful state transitions!
    shutdown1.cancel();
    orch1.abort_in_flight_for_crash_simulation().await;
    let _ = orch1_task.await;

    // Confirm run is left in `RUNNING` with an unanswered `MODEL_TURN` (`ToolUse`) in SQLite!
    let crashed_summary = store.get_run_summary(&run_id).await.unwrap().unwrap();
    assert_eq!(crashed_summary.state, "RUNNING");
    let pre_recovery_steps = store.load_active_steps(&run_id).await.unwrap();
    assert_eq!(pre_recovery_steps.len(), 2); // seq 1: SYSTEM_EVENT, seq 2: unanswered MODEL_TURN
    assert!(pre_recovery_steps.last().unwrap().turn.has_tool_use());

    // Wait for the 150ms SQLite lease to expire, unblock slow_step, and boot Daemon Instance #2
    // against the exact same `state.db`!
    tokio::time::sleep(Duration::from_millis(200)).await;
    croft.block_slow_tool.store(false, Ordering::SeqCst);

    let store2 = StateStore::open(&db_path).await.unwrap();
    let router2: Arc<dyn ToolRouter> = Arc::new(HostAndCroftToolRouter::new(
        store2.clone(),
        Arc::clone(&context),
        croft.clone(),
        scm.clone(),
        ws_root.clone(),
        std::slice::from_ref(&agent_cfg),
    ));

    let worker2 = Arc::new(ScriptedModel::new("qwen-local", 32_768));
    worker2.push_fn(|payload| {
        // Verify the recovered prompt passed to the model has zero orphaned tool calls and
        // contains BOTH tool results (reused receipt for Tool 1 + fresh execution of Tool 2)!
        assert_zero_orphaned_tool_calls(&payload.turns);
        let last_turn = payload.turns.last().unwrap();
        assert_eq!(last_turn.role, Role::User);
        assert_eq!(last_turn.blocks.len(), 2);
        Ok(ModelOutput {
            model_id: "qwen-local".into(),
            blocks: vec![ContentBlock::Text {
                text: "PR #1 opened and verification completed after recovery.".into(),
            }],
            stop_reason: StopReason::EndTurn,
            usage: TokenUsage {
                prompt_tokens: 420,
                cached_tokens: 300,
                completion_tokens: 25,
            },
        })
    });

    let policy2: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap());
    let wake2 = Arc::new(Notify::new());
    let orch2 = Arc::new(Orchestrator::new(
        store2.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg,
            system_instructions: "Test maintainer".into(),
            worker_model: worker2.clone(),
            worker_profile: default_model_profile("qwen-local", 32_768, 0.75),
            compactor_model: worker2,
            compactor_profile: default_model_profile("qwen-local", 32_768, 0.75),
            escalation_model: None,
            escalation_profile: None,
            policy: policy2,
        }],
        context,
        croft,
        router2,
        ws_root,
        Client::new(),
        wake2,
    ));

    let shutdown2 = CancellationToken::new();
    let orch2_task = tokio::spawn(Arc::clone(&orch2).serve(shutdown2.clone()));
    orch2.notify();

    wait_for_run_state(&store2, &run_id, "COMPLETED").await;

    // Hard Invariant #4 & #5 assertions:
    assert_eq!(
        scm.pr_creations.load(Ordering::SeqCst),
        1,
        "scm.open_pull_request MUST execute at most once across crash recovery"
    );
    let (_max_seq, final_turns) = store2.load_active_turns(&run_id).await.unwrap();
    assert_eq!(final_turns.len(), 4); // SYSTEM_EVENT -> MODEL_TURN -> TOOL_RESULT -> MODEL_TURN
    assert_zero_orphaned_tool_calls(&final_turns);

    shutdown2.cancel();
    let _ = orch2_task.await;
}

// ============================================================================
// 2. WAITING_APPROVAL Parking, Webhook, Denial Synthesis & Approval Resumption
// ============================================================================

struct SimpleMockRouter {
    push_calls: AtomicUsize,
    pr_calls: AtomicUsize,
}

#[async_trait]
impl ToolRouter for SimpleMockRouter {
    async fn tool_specs(&self, _agent_id: &str, _mode: RunMode) -> Result<Vec<ToolSpec>> {
        Ok(canonicalize_tool_specs(vec![
            ToolSpec {
                name: "git.remote.push_branch".into(),
                description: "push".into(),
                json_schema: json!({"type": "object"}),
            },
            ToolSpec {
                name: "scm.open_pull_request".into(),
                description: "pr".into(),
                json_schema: json!({"type": "object"}),
            },
        ]))
    }

    async fn dispatch(
        &self,
        _ctx: &ToolCallContext,
        tool_name: &str,
        args: &Value,
    ) -> Result<String> {
        match tool_name {
            "git.remote.push_branch" => {
                self.push_calls.fetch_add(1, Ordering::SeqCst);
                Ok(format!("pushed {}", args["branch"]))
            }
            "scm.open_pull_request" => {
                self.pr_calls.fetch_add(1, Ordering::SeqCst);
                Ok("{\"html_url\":\"https://github.com/acme/feno/pull/7\"}".into())
            }
            other => bail!("unexpected tool {other}"),
        }
    }
}

struct DummyCroft;

#[async_trait]
impl CroftManager for DummyCroft {
    async fn list_tools(&self, _agent_id: &str, _mode: RunMode) -> Result<Vec<ToolSpec>> {
        Ok(vec![])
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
        Ok(ToolCallResult::ok_text("ok", None))
    }

    async fn release_run(&self, _agent_id: &str, _run_id: &str, _mode: RunMode) -> Result<()> {
        Ok(())
    }

    fn active_counts(&self) -> (usize, usize) {
        (1, 2)
    }
}

#[tokio::test]
async fn waiting_approval_parks_fires_webhook_survives_restart_and_handles_deny_and_approve() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("state.db");
    let ws_root = tmp.path().join("worktrees");

    // Mock webhook server verifying outbound notify_webhooks on WAITING_APPROVAL
    let webhook_srv = MockServer::start().await;
    let webhook = Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1..)
        .mount_as_scoped(&webhook_srv)
        .await;

    let agent_cfg = default_agent_config(60_000, vec![format!("{}/hook", webhook_srv.uri())]);
    let store = StateStore::open(&db_path).await.unwrap();
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Podman,
            None,
            None,
        )
        .await
        .unwrap();

    let tool_router = Arc::new(SimpleMockRouter {
        push_calls: AtomicUsize::new(0),
        pr_calls: AtomicUsize::new(0),
    });
    let context: Arc<dyn ContextProvider> = Arc::new(NoopContext);
    let croft: Arc<dyn CroftManager> = Arc::new(DummyCroft);

    // --- Boot #1: Trigger Run A (will be DENIED) and Run B (will be APPROVED) ---
    let worker_boot1 = Arc::new(ScriptedModel::new("local-qwen", 32_768));
    worker_boot1.push_response(ModelOutput {
        model_id: "local-qwen".into(),
        blocks: vec![ContentBlock::ToolUse {
            id: "tu_push_1".into(),
            name: "git.remote.push_branch".into(),
            input: json!({"branch": "feat/untested"}),
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage {
            prompt_tokens: 250,
            cached_tokens: 200,
            completion_tokens: 30,
        },
    });

    let wake1 = Arc::new(Notify::new());
    let mut gate_map1: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map1.insert("core-maintainer".into(), worker_boot1.clone());
    let ingress1 = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent_cfg),
            gate_map1,
            wake1.clone(),
        )
        .unwrap(),
    );

    let orch1 = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg.clone(),
            system_instructions: "Maintainer".into(),
            worker_model: worker_boot1,
            worker_profile: default_model_profile("local-qwen", 32_768, 0.75),
            compactor_model: Arc::new(ScriptedModel::new("comp", 32_768)),
            compactor_profile: default_model_profile("local-qwen", 32_768, 0.75),
            escalation_model: None,
            escalation_profile: None,
            policy: Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap()),
        }],
        Arc::clone(&context),
        Arc::clone(&croft),
        tool_router.clone(),
        ws_root.clone(),
        Client::new(),
        wake1,
    ));

    let router1 = build_control_router(Arc::new(ControlState::new(
        store.clone(),
        ingress1,
        Arc::clone(&orch1),
        Arc::clone(&croft),
    )));

    let shutdown1 = CancellationToken::new();
    let orch1_handle = tokio::spawn(Arc::clone(&orch1).serve(shutdown1.clone()));

    let trig_a: PostEventResponse = json_request(
        &router1,
        "POST",
        "/v1/events",
        Some(serde_json::to_value(PostEventRequest {
            agent_id: "core-maintainer".into(),
            source: "cli".into(),
            dedupe_key: None,
            mode: Some(RunMode::Mutating),
            goal: Some("Push untested branch".into()),
            payload: json!({"prompt": "Push feat/untested"}),
        }).unwrap()),
        StatusCode::ACCEPTED,
    )
    .await;
    let run_a = trig_a.run_id.unwrap();

    wait_for_run_state(&store, &run_a, "WAITING_APPROVAL").await;
    assert_eq!(tool_router.push_calls.load(Ordering::SeqCst), 0);

    // The transaction commits WAITING_APPROVAL before the webhook HTTP request starts.
    tokio::time::timeout(Duration::from_secs(5), webhook.wait_until_satisfied())
        .await
        .expect("approval webhook was not delivered");
    assert_eq!(webhook_srv.received_requests().await.unwrap().len(), 1);
    let detail_a: RunDetailResponse =
        json_request(&router1, "GET", &format!("/v1/runs/{run_a}"), None, StatusCode::OK).await;
    assert_eq!(detail_a.run.state, "WAITING_APPROVAL");
    assert!((detail_a.cache_hit_ratio - 0.8).abs() < 1e-6);
    assert_eq!(detail_a.pending_approvals.len(), 1);
    let approval_a_id = detail_a.pending_approvals[0].id.clone();

    // Shut down Boot #1 completely while Run A is parked in WAITING_APPROVAL!
    shutdown1.cancel();
    orch1_handle.await.unwrap().unwrap();

    // --- Boot #2: Restart Orchestrator + Control Plane on the same state.db ---
    let store2 = StateStore::open(&db_path).await.unwrap();
    let worker_boot2 = Arc::new(ScriptedModel::new("local-qwen", 32_768));
    // 1st call on Boot #2: Run A resumes after DENIED approval -> must see "USER_DENIED_ACTION: add tests first"!
    worker_boot2.push_fn(|payload| {
        assert_zero_orphaned_tool_calls(&payload.turns);
        let last = payload.turns.last().unwrap();
        assert_eq!(last.role, Role::User);
        match &last.blocks[0] {
            ContentBlock::ToolResult {
                content, is_error, ..
            } => {
                assert!(*is_error);
                assert_eq!(content, "USER_DENIED_ACTION: add tests first");
            }
            other => panic!("expected synthesized ToolResult, got {other:?}"),
        }
        Ok(ModelOutput {
            model_id: "local-qwen".into(),
            blocks: vec![ContentBlock::Text {
                text: "Understood; I will add tests before pushing.".into(),
            }],
            stop_reason: StopReason::EndTurn,
            usage: TokenUsage::default(),
        })
    });
    // 2nd & 3rd calls on Boot #2: Run B requests `scm.open_pull_request` -> parks -> APPROVED -> executes!
    worker_boot2.push_response(ModelOutput {
        model_id: "local-qwen".into(),
        blocks: vec![ContentBlock::ToolUse {
            id: "tu_pr_2".into(),
            name: "scm.open_pull_request".into(),
            input: json!({"title": "Tested fix", "head_branch": "feat/tested"}),
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage::default(),
    });
    worker_boot2.push_fn(|payload| {
        assert_zero_orphaned_tool_calls(&payload.turns);
        let last = payload.turns.last().unwrap();
        match &last.blocks[0] {
            ContentBlock::ToolResult {
                content, is_error, ..
            } => {
                assert!(!*is_error);
                assert!(content.contains("pull/7"));
            }
            other => panic!("expected executed PR ToolResult, got {other:?}"),
        }
        Ok(ModelOutput {
            model_id: "local-qwen".into(),
            blocks: vec![ContentBlock::Text {
                text: "Pull request #7 is open.".into(),
            }],
            stop_reason: StopReason::EndTurn,
            usage: TokenUsage::default(),
        })
    });

    let wake2 = Arc::new(Notify::new());
    let mut gate_map2: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map2.insert("core-maintainer".into(), worker_boot2.clone());
    let ingress2 = Arc::new(
        IngressEngine::new(
            store2.clone(),
            std::slice::from_ref(&agent_cfg),
            gate_map2,
            wake2.clone(),
        )
        .unwrap(),
    );

    let orch2 = Arc::new(Orchestrator::new(
        store2.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg.clone(),
            system_instructions: "Maintainer".into(),
            worker_model: worker_boot2,
            worker_profile: default_model_profile("local-qwen", 32_768, 0.75),
            compactor_model: Arc::new(ScriptedModel::new("comp", 32_768)),
            compactor_profile: default_model_profile("local-qwen", 32_768, 0.75),
            escalation_model: None,
            escalation_profile: None,
            policy: Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap()),
        }],
        context,
        Arc::clone(&croft),
        tool_router.clone(),
        ws_root,
        Client::new(),
        wake2,
    ));

    let router2 = build_control_router(Arc::new(ControlState::new(
        store2.clone(),
        ingress2,
        Arc::clone(&orch2),
        croft,
    )));

    let shutdown2 = CancellationToken::new();
    let orch2_handle = tokio::spawn(Arc::clone(&orch2).serve(shutdown2.clone()));

    // Deny Run A's approval with note "add tests first"
    let dec_a: ApprovalDecisionResponse = json_request(
        &router2,
        "POST",
        &format!("/v1/approvals/{approval_a_id}/decide"),
        Some(
            serde_json::to_value(ApprovalDecisionRequest {
                decision: ApprovalDecisionValue::Denied,
                decided_by: "cli".into(),
                note: Some("add tests first".into()),
            })
            .unwrap(),
        ),
        StatusCode::OK,
    )
    .await;
    assert_eq!(dec_a.decision, "DENIED");
    assert_eq!(dec_a.run_state, "QUEUED");

    wait_for_run_state(&store2, &run_a, "COMPLETED").await;
    assert_eq!(
        tool_router.push_calls.load(Ordering::SeqCst),
        0,
        "denied git.remote.push_branch must NEVER execute"
    );

    // Now trigger Run B, wait for WAITING_APPROVAL, approve it, and verify tool executes once!
    let trig_b: PostEventResponse = json_request(
        &router2,
        "POST",
        "/v1/events",
        Some(
            serde_json::to_value(PostEventRequest {
                agent_id: "core-maintainer".into(),
                source: "cli".into(),
                dedupe_key: None,
                mode: Some(RunMode::Mutating),
                goal: Some("Open PR".into()),
                payload: json!({"prompt": "Open PR for feat/tested"}),
            })
            .unwrap(),
        ),
        StatusCode::ACCEPTED,
    )
    .await;
    let run_b = trig_b.run_id.unwrap();

    wait_for_run_state(&store2, &run_b, "WAITING_APPROVAL").await;
    let pending_list: ListApprovalsResponse =
        json_request(&router2, "GET", "/v1/approvals", None, StatusCode::OK).await;
    assert_eq!(pending_list.approvals.len(), 1);
    assert_eq!(pending_list.approvals[0].run_id, run_b);

    let dec_b: ApprovalDecisionResponse = json_request(
        &router2,
        "POST",
        &format!("/v1/approvals/{}/decide", pending_list.approvals[0].id),
        Some(
            serde_json::to_value(ApprovalDecisionRequest {
                decision: ApprovalDecisionValue::Approved,
                decided_by: "cli".into(),
                note: Some("ship it".into()),
            })
            .unwrap(),
        ),
        StatusCode::OK,
    )
    .await;
    assert_eq!(dec_b.decision, "APPROVED");

    wait_for_run_state(&store2, &run_b, "COMPLETED").await;
    assert_eq!(tool_router.pr_calls.load(Ordering::SeqCst), 1);

    shutdown2.cancel();
    orch2_handle.await.unwrap().unwrap();
}

// ============================================================================
// 3. Mid-Run Steering Drain, Boggart Escalation & SSE Replay + Live Stream
// ============================================================================

struct SteerableFailingRouter {
    attempt_counter: AtomicUsize,
    second_call_entered: Arc<Notify>,
    release_second_call: Arc<Notify>,
}

#[async_trait]
impl ToolRouter for SteerableFailingRouter {
    async fn tool_specs(&self, _agent_id: &str, _mode: RunMode) -> Result<Vec<ToolSpec>> {
        Ok(canonicalize_tool_specs(vec![ToolSpec {
            name: "shell.exec".into(),
            description: "exec".into(),
            json_schema: json!({"type": "object"}),
        }]))
    }

    async fn dispatch(
        &self,
        _ctx: &ToolCallContext,
        _tool_name: &str,
        args: &Value,
    ) -> Result<String> {
        let n = self.attempt_counter.fetch_add(1, Ordering::SeqCst) + 1;
        let cmd = args.get("cmd").and_then(Value::as_str).unwrap_or("");
        if n == 1 {
            bail!("compiler error #1 on '{cmd}'");
        }
        if n == 2 {
            self.second_call_entered.notify_waiters();
            self.release_second_call.notified().await;
            bail!("compiler error #2 on '{cmd}'");
        }
        Ok(format!("build succeeded with '{cmd}'"))
    }
}

#[tokio::test]
async fn mid_run_steering_drains_into_tool_result_triggers_boggart_escalation_and_streams_sse() {
    let tmp = TempDir::new().unwrap();
    let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Podman,
            None,
            None,
        )
        .await
        .unwrap();

    let agent_cfg = default_agent_config(60_000, vec![]); // escalation_failure_threshold = 2

    let worker_model = Arc::new(ScriptedModel::new("local-qwen", 32_768));
    // Step 1 (worker_model): tool call 1 -> fails (consecutive_tool_errors = 1)
    worker_model.push_response(ModelOutput {
        model_id: "local-qwen".into(),
        blocks: vec![ContentBlock::ToolUse {
            id: "call_fail_1".into(),
            name: "shell.exec".into(),
            input: json!({"cmd": "cargo build --broken-1"}),
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage {
            prompt_tokens: 120,
            cached_tokens: 80,
            completion_tokens: 15,
        },
    });
    // Step 2 (still worker_model since errors == 1 < 2): tool call 2 -> fails while user queues steering!
    worker_model.push_response(ModelOutput {
        model_id: "local-qwen".into(),
        blocks: vec![ContentBlock::ToolUse {
            id: "call_fail_2".into(),
            name: "shell.exec".into(),
            input: json!({"cmd": "cargo build --broken-2"}),
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage {
            prompt_tokens: 160,
            cached_tokens: 100,
            completion_tokens: 15,
        },
    });

    // Step 3 MUST escalate to `escalation_model` (`consecutive_tool_errors == 2 >= 2`) AND see the
    // mid-run `[USER STEERING (cli)]: Use --features safe-mode` inside the Step 2 TOOL_RESULT turn!
    let escalation_model = Arc::new(ScriptedModel::new("claude-frontier", 200_000));
    escalation_model.push_fn(|payload| {
        assert_zero_orphaned_tool_calls(&payload.turns);
        let last_user_turn = payload.turns.last().unwrap();
        assert_eq!(last_user_turn.role, Role::User);
        let has_tool_result = last_user_turn.blocks.iter().any(|b| {
            matches!(
                b,
                ContentBlock::ToolResult { tool_use_id, is_error: true, .. } if tool_use_id == "call_fail_2"
            )
        });
        let has_steering = last_user_turn.blocks.iter().any(|b| {
            matches!(
                b,
                ContentBlock::Text { text } if text.contains("[USER STEERING (cli)]: Use --features safe-mode")
            )
        });
        assert!(has_tool_result, "escalated model must receive call_fail_2 ToolResult");
        assert!(
            has_steering,
            "steering queued mid-tool-call must be drained into the same TOOL_RESULT Role::User turn"
        );

        Ok(ModelOutput {
            model_id: "claude-frontier".into(),
            blocks: vec![ContentBlock::ToolUse {
                id: "call_fix_3".into(),
                name: "shell.exec".into(),
                input: json!({"cmd": "cargo build --features safe-mode"}),
            }],
            stop_reason: StopReason::ToolUse,
            usage: TokenUsage {
                prompt_tokens: 240,
                cached_tokens: 180,
                completion_tokens: 25,
            },
        })
    });

    // Step 4: consecutive_tool_errors resets to 0 after call_fix_3 succeeds, so worker_model finishes!
    worker_model.push_response(ModelOutput {
        model_id: "local-qwen".into(),
        blocks: vec![ContentBlock::Text {
            text: "Build succeeded with --features safe-mode.".into(),
        }],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage {
            prompt_tokens: 280,
            cached_tokens: 220,
            completion_tokens: 18,
        },
    });

    let second_entered = Arc::new(Notify::new());
    let release_second = Arc::new(Notify::new());
    let tool_router: Arc<dyn ToolRouter> = Arc::new(SteerableFailingRouter {
        attempt_counter: AtomicUsize::new(0),
        second_call_entered: Arc::clone(&second_entered),
        release_second_call: Arc::clone(&release_second),
    });

    let wake = Arc::new(Notify::new());
    let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map.insert("core-maintainer".into(), worker_model.clone());
    let ingress = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent_cfg),
            gate_map,
            wake.clone(),
        )
        .unwrap(),
    );

    let croft: Arc<dyn CroftManager> = Arc::new(DummyCroft);
    let orch = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg.clone(),
            system_instructions: "Maintainer".into(),
            worker_model: worker_model.clone(),
            worker_profile: default_model_profile("local-qwen", 32_768, 0.75),
            compactor_model: worker_model.clone(),
            compactor_profile: default_model_profile("local-qwen", 32_768, 0.75),
            escalation_model: Some(escalation_model.clone()),
            escalation_profile: Some(default_model_profile("claude-frontier", 200_000, 0.75)),
            policy: Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap()),
        }],
        Arc::new(NoopContext),
        Arc::clone(&croft),
        tool_router,
        tmp.path().join("worktrees"),
        Client::new(),
        wake,
    ));

    let app = build_control_router(Arc::new(ControlState::new(
        store.clone(),
        ingress,
        Arc::clone(&orch),
        croft,
    )));

    let second_waiter = second_entered.notified();
    tokio::pin!(second_waiter);
    second_waiter.as_mut().enable();

    let shutdown = CancellationToken::new();
    let orch_handle = tokio::spawn(Arc::clone(&orch).serve(shutdown.clone()));

    let trig: PostEventResponse = json_request(
        &app,
        "POST",
        "/v1/events",
        Some(
            serde_json::to_value(PostEventRequest {
                agent_id: "core-maintainer".into(),
                source: "cli".into(),
                dedupe_key: None,
                mode: Some(RunMode::Mutating),
                goal: Some("Fix build".into()),
                payload: json!({"prompt": "Fix the build"}),
            })
            .unwrap(),
        ),
        StatusCode::ACCEPTED,
    )
    .await;
    let run_id = trig.run_id.unwrap();

    // Wait until Step 1 has committed in SQLite and Step 2's tool call is currently executing!
    tokio::time::timeout(Duration::from_secs(3), second_waiter)
        .await
        .expect("second tool call entered");

    // Open SSE stream `GET /v1/runs/{id}/events?after_seq=0` mid-run:
    // It MUST replay steps 1..4 from SQLite AND stream live steering + remaining steps to COMPLETED!
    let sse_app = app.clone();
    let sse_run_id = run_id.clone();
    let sse_collector = tokio::spawn(async move {
        let req = Request::builder()
            .method("GET")
            .uri(format!("/v1/runs/{sse_run_id}/events?after_seq=0"))
            .body(Body::empty())
            .unwrap();
        let resp = sse_app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let raw_bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let raw_str = String::from_utf8(raw_bytes.to_vec()).unwrap();

        let mut events = Vec::new();
        for line in raw_str.lines() {
            if let Some(data) = line.strip_prefix("data:") {
                let trimmed = data.trim();
                if !trimmed.is_empty()
                    && let Ok(ev) = serde_json::from_str::<RunStreamEvent>(trimmed)
                {
                    events.push(ev);
                }
            }
        }
        events
    });

    // Give the SSE handler a brief moment to subscribe and replay historical steps 1..4
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Queue human steering while tool 2 is mid-execution
    let steer_resp: SteerResponse = json_request(
        &app,
        "POST",
        &format!("/v1/runs/{run_id}/steer"),
        Some(
            serde_json::to_value(SteerRequest {
                author: "cli".into(),
                message: "Use --features safe-mode".into(),
            })
            .unwrap(),
        ),
        StatusCode::OK,
    )
    .await;
    assert_eq!(steer_resp.run_state, "RUNNING");

    // Release tool 2 so it finishes with error #2, drains steering, and escalates Step 3!
    release_second.notify_waiters();

    wait_for_run_state(&store, &run_id, "COMPLETED").await;
    let stream_events = tokio::time::timeout(Duration::from_secs(3), sse_collector)
        .await
        .expect("SSE stream closed cleanly upon COMPLETED")
        .unwrap();

    assert_eq!(
        escalation_model.call_count(),
        1,
        "escalation_model must take over after 2 consecutive tool failures"
    );
    // Verify deterministic prompt_cache_key was passed on every worker turn
    let payloads = worker_model.recorded_payloads();
    assert_eq!(payloads.len(), 3);
    assert!(
        payloads[0]
            .prompt_cache_key
            .as_deref()
            .is_some_and(|k| k.starts_with("feno:core-maintainer:"))
    );
    assert_eq!(payloads[0].prompt_cache_key, payloads[1].prompt_cache_key);

    // Verify SSE stream delivered strictly monotonic unique step sequences 1..=8, steering_queued, and COMPLETED!
    let committed_seqs: Vec<i64> = stream_events
        .iter()
        .filter_map(|ev| match ev {
            RunStreamEvent::StepCommitted { step, .. } => Some(step.seq),
            _ => None,
        })
        .collect();
    assert_eq!(committed_seqs, vec![1, 2, 3, 4, 5, 6, 7, 8]);
    assert!(
        stream_events
            .iter()
            .any(|ev| matches!(ev, RunStreamEvent::SteeringQueued { .. })),
        "SSE stream must include live steering_queued event"
    );
    assert!(
        matches!(
            stream_events.last(),
            Some(RunStreamEvent::StateChanged { state, .. }) if state == "COMPLETED"
        ),
        "final SSE event must be StateChanged(COMPLETED)"
    );

    shutdown.cancel();
    orch_handle.await.unwrap().unwrap();
}

// ============================================================================
// 4. Real Unix Socket (0600) + Bearer TCP Auth + Run Cancel + Compaction
// ============================================================================

#[tokio::test]
async fn control_auth_and_csrf_test() {
    use feno_protocol::ui_api::{CallerRole, CreatedToken, DaemonInfo, SessionResponse};
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new().unwrap();
    let sock_dir = tmp.path().join("runtime");
    let sock_path = sock_dir.join("control.sock");
    let daemon_cfg = DaemonConfig {
        state_db: tmp.path().join("state.db").to_string_lossy().into_owned(),
        mirror_dir: tmp.path().join("mirrors").to_string_lossy().into_owned(),
        worktree_dir: tmp.path().join("worktrees").to_string_lossy().into_owned(),
        socket_dir: sock_dir.to_string_lossy().into_owned(),
        control_unix_socket: sock_path.to_string_lossy().into_owned(),
        control_tcp_bind: Some("127.0.0.1:0".into()),
        control_bearer_token_env: None,
        webhook_secret_env: None,
        public_webhook_base_url: None,
        routines_dir: None,
    };
    let store = StateStore::open(Path::new(&daemon_cfg.state_db)).await.unwrap();
    store.upsert_agent("core-maintainer", "core-maintainer", CroftKind::Podman, None, None)
        .await.unwrap();
    let run = store.create_run_with_initial_turn(
        "core-maintainer", None, RunMode::Readonly, "test goal", None, "test goal",
    ).await.unwrap();
    let approval = store.park_for_approval(&run, 1, "test-call", "shell.exec", &json!({}), "test risk", 60_000, None)
        .await.unwrap();
    let wake = Arc::new(Notify::new());
    let ingress = Arc::new(IngressEngine::new(store.clone(), &[], HashMap::new(), wake.clone()).unwrap());
    let croft: Arc<dyn CroftManager> = Arc::new(DummyCroft);
    let orch = Arc::new(Orchestrator::new(
        store.clone(), vec![], Arc::new(NoopContext), croft.clone(),
        Arc::new(CancellableRouter { tool_entered: Arc::new(Notify::new()), cancel_observed: AtomicBool::new(false) }),
        PathBuf::from(&daemon_cfg.worktree_dir), Client::new(), wake,
    ));
    let state = Arc::new(ControlState::new(store.clone(), ingress, orch, croft));
    let bootstrap_stop = CancellationToken::new();
    let bootstrap = serve_control_plane(&daemon_cfg, state.clone(), bootstrap_stop.clone()).await.unwrap();
    assert!(bootstrap.tcp_addr.is_none());
    assert_eq!(std::fs::metadata(&sock_dir).unwrap().permissions().mode() & 0o777, 0o700);
    assert_eq!(std::fs::metadata(&sock_path).unwrap().permissions().mode() & 0o777, 0o600);
    let unix = Client::builder().unix_socket(sock_path.as_path()).build().unwrap();
    let info: DaemonInfo = unix.get("http://localhost/v1/daemon/info").send().await.unwrap()
        .error_for_status().unwrap().json().await.unwrap();
    assert_eq!(info.caller_role, CallerRole::Admin);
    assert_eq!(info.active_runs_count, 1);
    assert_eq!(info.pending_approvals_count, 1);

    let mint = |name: &'static str, role: &'static str| {
        unix.post("http://localhost/v1/auth/tokens").json(&json!({ "name": name, "role": role }))
    };
    let token: CreatedToken = mint("test approval", "approver").send().await.unwrap()
        .error_for_status().unwrap().json().await.unwrap();
    let viewer: CreatedToken = mint("test viewer", "viewer").send().await.unwrap()
        .error_for_status().unwrap().json().await.unwrap();
    assert_ne!(viewer.metadata.token_prefix, token.metadata.token_prefix);
    let listed = unix.get("http://localhost/v1/auth/tokens").send().await.unwrap().text().await.unwrap();
    assert!(listed.contains(&token.metadata.id));
    assert!(!listed.contains(&token.token));
    assert!(!listed.contains("argon2"));
    drop(unix);
    bootstrap_stop.cancel();
    for task in bootstrap.tasks {
        task.await.unwrap().unwrap();
    }

    let shutdown = CancellationToken::new();
    let handles = serve_control_plane(&daemon_cfg, state, shutdown.clone()).await.unwrap();
    let base = format!("http://{}", handles.tcp_addr.unwrap());
    let browser_origin = base.replacen("http://", "https://", 1);
    let tcp = Client::builder().no_proxy().build().unwrap();
    let url = |path: &str| format!("{base}{path}");
    let info_url = url("/v1/daemon/info");
    assert_eq!(tcp.get(&info_url).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    let remote: DaemonInfo = tcp.get(&info_url).bearer_auth(&viewer.token).send().await.unwrap()
        .error_for_status().unwrap().json().await.unwrap();
    assert_eq!(remote.caller_role, CallerRole::Viewer);
    assert_eq!(remote.instance_id, info.instance_id);
    assert_eq!(tcp.get(url("/")).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(
        tcp.put(url("/v1/secrets/FENO_TEST_SECRET")).bearer_auth(&token.token)
            .json(&json!({ "value": "secret" })).send().await.unwrap().status(),
        StatusCode::FORBIDDEN,
    );
    let session_url = url("/v1/auth/session");
    let login = tcp.post(&session_url).header("origin", &browser_origin)
        .header("x-forwarded-proto", "https").json(&json!({ "token": token.token }))
        .send().await.unwrap().error_for_status().unwrap();
    let set_cookie = login.headers()["set-cookie"].to_str().unwrap();
    assert!(set_cookie.contains("; HttpOnly; SameSite=Strict;"));
    assert!(set_cookie.contains("; Secure"));
    let cookie = set_cookie.split(';').next().unwrap().to_string();
    let session: SessionResponse = login.json().await.unwrap();
    assert_eq!(session.role, CallerRole::Approver);
    let restore = || tcp.get(&session_url).header("cookie", &cookie).send();
    let restored: SessionResponse = restore().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(restored.csrf_token, session.csrf_token);
    let approval_url = url(&format!("/v1/approvals/{}/decide", approval.id));
    let decision = json!({ "approved": true });
    let browser_decide = |url: &str| {
        tcp.post(url).header("cookie", &cookie).header("x-forwarded-proto", "https")
    };
    let decide = || browser_decide(&approval_url).json(&decision);
    assert_eq!(decide().header("origin", &browser_origin).send().await.unwrap().status(), StatusCode::FORBIDDEN);
    assert_eq!(decide().header("origin", "https://evil.example").header("x-feno-csrf", &session.csrf_token)
        .send().await.unwrap().status(), StatusCode::FORBIDDEN);
    assert_eq!(decide().header("origin", &browser_origin).header("x-feno-csrf", &session.csrf_token)
        .send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(
        tcp.post(&approval_url).bearer_auth(&viewer.token).json(&decision).send().await.unwrap().status(),
        StatusCode::FORBIDDEN,
    );

    let mut expected_decisions = vec![(
        approval.id,
        "APPROVED".to_string(),
        format!("pat:{}", token.metadata.id),
        None,
    )];
    for (tool_id, body, via_browser, expected_decision, expected_actor, expected_note) in [
        (
            "test-denial",
            json!({ "approved": false, "note": "browser denial" }),
            true,
            "DENIED",
            format!("pat:{}", token.metadata.id),
            "browser denial",
        ),
        (
            "test-browser-legacy",
            json!({ "decision": "APPROVED", "decided_by": "spoofed", "note": "legacy browser" }),
            true,
            "APPROVED",
            format!("pat:{}", token.metadata.id),
            "legacy browser",
        ),
        (
            "test-cli-legacy",
            json!({ "decision": "DENIED", "decided_by": "  cli actor  ", "note": "CLI denial" }),
            false,
            "DENIED",
            format!("pat:{}", token.metadata.id),
            "CLI denial",
        ),
    ] {
        let approval = store
            .park_for_approval(&run, 1, tool_id, "shell.exec", &json!({}), "test risk", 60_000, None)
            .await
            .unwrap();
        let approval_url = url(&format!("/v1/approvals/{}/decide", approval.id));
        let request = if via_browser {
            browser_decide(&approval_url)
                .header("origin", &browser_origin)
                .header("x-feno-csrf", &session.csrf_token)
        } else {
            tcp.post(&approval_url).bearer_auth(&token.token)
        };
        let result: ApprovalDecisionResponse = request.json(&body).send().await.unwrap()
            .error_for_status().unwrap().json().await.unwrap();
        assert_eq!(result.decision, expected_decision);
        expected_decisions.push((
            approval.id,
            expected_decision.to_string(),
            expected_actor,
            Some(expected_note.to_string()),
        ));
    }
    let reader = SqlitePoolOptions::new()
        .connect_with(SqliteConnectOptions::new().filename(&daemon_cfg.state_db).read_only(true))
        .await
        .unwrap();
    let persisted: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
        "SELECT id, decision, decided_by, decision_note FROM approvals WHERE run_id = ?1 ORDER BY id",
    )
    .bind(&run)
    .fetch_all(&reader)
    .await
    .unwrap();
    assert_eq!(persisted, expected_decisions);

    let logout = tcp.delete(&session_url).header("cookie", &cookie)
        .header("x-forwarded-proto", "https").header("origin", &browser_origin)
        .header("x-feno-csrf", &session.csrf_token).send().await.unwrap();
    assert_eq!(logout.status(), StatusCode::NO_CONTENT);
    assert!(logout.headers()["set-cookie"].to_str().unwrap().contains("Max-Age=0"));
    assert_eq!(restore().await.unwrap().status(), StatusCode::UNAUTHORIZED);

    let login = tcp.post(&session_url).json(&json!({ "token": viewer.token }))
        .send().await.unwrap().error_for_status().unwrap();
    let viewer_cookie = login.headers()["set-cookie"].to_str().unwrap().split(';').next().unwrap();
    let mut live = tcp.get(url("/v1/events/stream")).header("cookie", viewer_cookie)
        .send().await.unwrap().error_for_status().unwrap();
    let unix = Client::builder().unix_socket(sock_path.as_path()).build().unwrap();
    unix.delete(format!("http://localhost/v1/auth/tokens/{}", viewer.metadata.id))
        .send().await.unwrap().error_for_status().unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while live.chunk().await.unwrap().is_some() {}
    }).await.expect("revoking the PAT closes the authenticated stream");
    assert_eq!(tcp.get(&info_url).bearer_auth(&viewer.token).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    assert_eq!(tcp.get(&session_url).header("cookie", viewer_cookie).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    drop(unix);
    drop(tcp);
    shutdown.cancel();
    for task in handles.tasks {
        task.await.unwrap().unwrap();
    }
}

struct CancellableRouter {
    tool_entered: Arc<Notify>,
    cancel_observed: AtomicBool,
}

#[async_trait]
impl ToolRouter for CancellableRouter {
    async fn tool_specs(&self, _agent_id: &str, _mode: RunMode) -> Result<Vec<ToolSpec>> {
        Ok(vec![ToolSpec {
            name: "shell.exec".into(),
            description: "exec".into(),
            json_schema: json!({"type": "object"}),
        }])
    }

    async fn dispatch(
        &self,
        ctx: &ToolCallContext,
        _tool_name: &str,
        args: &Value,
    ) -> Result<String> {
        if args.get("hang").and_then(Value::as_bool) == Some(true) {
            self.tool_entered.notify_waiters();
            ctx.cancel.cancelled().await;
            self.cancel_observed.store(true, Ordering::SeqCst);
            bail!("tool cancelled");
        }
        Ok("ok".into())
    }
}

#[tokio::test]
async fn unix_0600_socket_bearer_tcp_auth_run_cancellation_and_pairing_safe_compaction() {
    let tmp = TempDir::new().unwrap();
    let sock_dir = tmp.path().join("runtime-feno");
    let sock_path = sock_dir.join("control.sock");
    // Pre-create a stale socket file to verify `serve_control_plane` removes it cleanly!
    std::fs::create_dir_all(&sock_dir).unwrap();
    std::fs::write(&sock_path, "stale").unwrap();

    let token_env = "FENOD_TEST_BEARER_TOKEN_WP5_CTRL";
    // SAFETY: unique test-only environment variable name.
    unsafe {
        std::env::set_var(token_env, "super-secret-feno-token");
    }

    let daemon_cfg = DaemonConfig {
        state_db: tmp.path().join("state.db").to_string_lossy().into_owned(),
        mirror_dir: tmp.path().join("mirrors").to_string_lossy().into_owned(),
        worktree_dir: tmp.path().join("worktrees").to_string_lossy().into_owned(),
        socket_dir: sock_dir.to_string_lossy().into_owned(),
        control_unix_socket: sock_path.to_string_lossy().into_owned(),
        control_tcp_bind: Some("127.0.0.1:0".into()),
        control_bearer_token_env: Some(token_env.into()),
        webhook_secret_env: None,
        public_webhook_base_url: None,
        routines_dir: None,
    };

    let store = StateStore::open(Path::new(&daemon_cfg.state_db))
        .await
        .unwrap();
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Podman,
            None,
            None,
        )
        .await
        .unwrap();

    let agent_cfg = default_agent_config(60_000, vec![]);
    // Small max_context_tokens = 1000, compaction_ratio = 0.50 (budget = 500 tokens) to test compaction!
    let worker = Arc::new(ScriptedModel::new("worker-small-ctx", 1_000));
    let compactor = Arc::new(ScriptedModel::new("compactor-model", 8_192));
    compactor.push_response(ModelOutput {
        model_id: "compactor-model".into(),
        blocks: vec![ContentBlock::Text {
            text: "- Explored files a, b, c\n- Ready to finalize".into(),
        }],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage::default(),
    });

    // Run 1: 3 quick tool turns pushing prompt_tokens over 500 so compaction fires before turn 4!
    for idx in 1..=3 {
        worker.push_response(ModelOutput {
            model_id: "worker-small-ctx".into(),
            blocks: vec![ContentBlock::ToolUse {
                id: format!("c_cmp_{idx}"),
                name: "shell.exec".into(),
                input: json!({"step": idx}),
            }],
            stop_reason: StopReason::ToolUse,
            usage: TokenUsage {
                prompt_tokens: if idx == 3 { 800 } else { 200 },
                cached_tokens: 100,
                completion_tokens: 20,
            },
        });
    }
    worker.push_fn(|payload| {
        assert_zero_orphaned_tool_calls(&payload.turns);
        assert!(
            payload.turns[0].blocks.iter().any(|b| matches!(
                b,
                ContentBlock::Text { text } if text.contains("Prior Execution Checkpoint Summary")
            )),
            "compaction summary must appear FIRST in active prompt turns"
        );
        Ok(ModelOutput {
            model_id: "worker-small-ctx".into(),
            blocks: vec![ContentBlock::Text {
                text: "Compacted run complete.".into(),
            }],
            stop_reason: StopReason::EndTurn,
            usage: TokenUsage::default(),
        })
    });

    // Run 2: hangs in tool execution until cancelled via `POST /v1/runs/{id}/cancel`!
    worker.push_response(ModelOutput {
        model_id: "worker-small-ctx".into(),
        blocks: vec![ContentBlock::ToolUse {
            id: "c_hang".into(),
            name: "shell.exec".into(),
            input: json!({"hang": true}),
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage::default(),
    });

    let tool_entered = Arc::new(Notify::new());
    let router_impl = Arc::new(CancellableRouter {
        tool_entered: Arc::clone(&tool_entered),
        cancel_observed: AtomicBool::new(false),
    });

    let wake = Arc::new(Notify::new());
    let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map.insert("core-maintainer".into(), worker.clone());
    let ingress = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent_cfg),
            gate_map,
            wake.clone(),
        )
        .unwrap(),
    );

    let croft: Arc<dyn CroftManager> = Arc::new(DummyCroft);
    let orch = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg.clone(),
            system_instructions: "Maintainer".into(),
            worker_model: worker,
            worker_profile: default_model_profile("worker-small-ctx", 1_000, 0.50),
            compactor_model: compactor.clone(),
            compactor_profile: default_model_profile("compactor-model", 8_192, 0.75),
            escalation_model: None,
            escalation_profile: None,
            policy: Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap()),
        }],
        Arc::new(NoopContext),
        Arc::clone(&croft),
        router_impl.clone(),
        PathBuf::from(&daemon_cfg.worktree_dir),
        Client::new(),
        wake,
    ));

    let shutdown = CancellationToken::new();
    let ctrl_handles = serve_control_plane(
        &daemon_cfg,
        Arc::new(ControlState::new(
            store.clone(),
            ingress,
            Arc::clone(&orch),
            croft,
        )),
        shutdown.clone(),
    )
    .await
    .unwrap();
    let orch_handle = tokio::spawn(Arc::clone(&orch).serve(shutdown.clone()));

    // 1. Verify Unix socket permissions (0600 on socket, 0700 on parent dir) and raw HTTP over UnixStream
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let sock_mode = std::fs::metadata(&sock_path).unwrap().permissions().mode() & 0o777;
        let dir_mode = std::fs::metadata(&sock_dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(sock_mode, 0o600);
        assert_eq!(dir_mode, 0o700);
    }

    {
        let mut unix_conn = UnixStream::connect(&sock_path).await.unwrap();
        unix_conn
            .write_all(b"GET /v1/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut raw = String::new();
        unix_conn.read_to_string(&mut raw).await.unwrap();
        assert!(raw.starts_with("HTTP/1.1 200 OK"), "got:\n{raw}");
        let body_part = raw.split("\r\n\r\n").nth(1).unwrap();
        let health: HealthResponse = serde_json::from_str(body_part).unwrap();
        assert_eq!(health.status, "ok");
        assert!(health.wal_ok);
    }

    // 2. Verify TCP Bearer auth enforcement (401 without/wrong token, 200 with valid token)
    let tcp_addr = ctrl_handles.tcp_addr.expect("TCP listener bound");
    let http_client = Client::new();
    let unauth = http_client
        .get(format!("http://{tcp_addr}/v1/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    let wrong = http_client
        .get(format!("http://{tcp_addr}/v1/health"))
        .bearer_auth("wrong-token")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong.status(), reqwest::StatusCode::UNAUTHORIZED);

    let authed_health: HealthResponse = http_client
        .get(format!("http://{tcp_addr}/v1/health"))
        .bearer_auth("super-secret-feno-token")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(authed_health.wal_ok);

    // 3. Trigger Run 1 over authenticated TCP and verify pairing-safe compaction fires!
    let run1_resp: PostEventResponse = http_client
        .post(format!("http://{tcp_addr}/v1/events"))
        .bearer_auth("super-secret-feno-token")
        .json(&PostEventRequest {
            agent_id: "core-maintainer".into(),
            source: "cli".into(),
            dedupe_key: None,
            mode: Some(RunMode::Mutating),
            goal: Some("Test compaction".into()),
            payload: json!({"prompt": "Run 3 steps then compact"}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run1_id = run1_resp.run_id.unwrap();
    wait_for_run_state(&store, &run1_id, "COMPLETED").await;
    assert_eq!(compactor.call_count(), 1);
    let (_seq, run1_active_turns) = store.load_active_turns(&run1_id).await.unwrap();
    assert_zero_orphaned_tool_calls(&run1_active_turns);

    // 4. Trigger Run 2 and cancel it mid-tool-call via `POST /v1/runs/{id}/cancel`
    let entered_waiter = tool_entered.notified();
    tokio::pin!(entered_waiter);
    entered_waiter.as_mut().enable();

    let run2_resp: PostEventResponse = http_client
        .post(format!("http://{tcp_addr}/v1/events"))
        .bearer_auth("super-secret-feno-token")
        .json(&PostEventRequest {
            agent_id: "core-maintainer".into(),
            source: "cli".into(),
            dedupe_key: None,
            mode: Some(RunMode::Readonly),
            goal: Some("Hanging task".into()),
            payload: json!({"prompt": "Run hanging tool"}),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run2_id = run2_resp.run_id.unwrap();

    tokio::time::timeout(Duration::from_secs(3), entered_waiter)
        .await
        .expect("hanging tool entered");

    let cancel_resp: CancelRunResponse = http_client
        .post(format!("http://{tcp_addr}/v1/runs/{run2_id}/cancel"))
        .bearer_auth("super-secret-feno-token")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cancel_resp.state, "CANCELLED");

    wait_for_run_state(&store, &run2_id, "CANCELLED").await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        router_impl.cancel_observed.load(Ordering::SeqCst),
        "per-run CancellationToken must propagate into in-flight ToolCallContext"
    );

    shutdown.cancel();
    for t in ctrl_handles.tasks {
        t.await.unwrap().unwrap();
    }
    orch_handle.await.unwrap().unwrap();
}
