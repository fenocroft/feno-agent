use anyhow::Result;
use async_trait::async_trait;
use axum::body::Body;
use feno_protocol::{
    AgentConfig, ContentBlock, ContextPayload, DaemonConfig, DeltaKind, CroftConfig, CroftKind,
    ListApprovalsResponse, ListRunsResponse, ModelOutput, ModelProfileConfig, NetworkMode,
    PolicyConfig, PostEventRequest, PostEventResponse, RepoConfig, RunDetailResponse, RunMode,
    RunStreamEvent, ScmKind, StopReason, TokenUsage, ToolCallResult, ToolSpec,
    canonicalize_tool_specs,
};
use fenod::{
    ContextProvider, DocSearchHit, CroftManager, ModelProvider, PolicyEvaluator, PullRequestSpec,
    RepoSnapshotInfo, ScmProvider, StreamDeltaCallback, ToolCallContext, ToolRouter,
    control::{ControlState, build_control_router, serve_control_plane},
    ingress::{IngressEngine, webhooks::hmac_sha256},
    orchestrator::{AgentOrchestratorProfile, Orchestrator},
    policy::{
        GlobPolicyEvaluator, HostAndCroftToolRouter, MultiForgeScmProvider, primary_workspace_dir,
    },
    store::StateStore,
};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use reqwest::Client;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    process::Command as StdCommand,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path},
};

fn git_sync(dir: &Path, args: &[&str]) {
    let out = StdCommand::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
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
        (1, 0)
    }
}

struct ExistingWorkspaceContext;

#[async_trait]
impl ContextProvider for ExistingWorkspaceContext {
    async fn refresh_repo(
        &self,
        _agent_id: &str,
        _repo: &RepoConfig,
    ) -> Result<Option<RepoSnapshotInfo>> {
        Ok(None)
    }

    async fn current_repomap(&self, _agent_id: &str) -> Result<String> {
        Ok("src/lib.rs:\n  1: pub fn boot()".into())
    }

    async fn checkout_readonly_worktree(
        &self,
        _repo_id: &str,
        run_id: &str,
    ) -> Result<(PathBuf, String)> {
        let dir = PathBuf::from("/tmp/opencode").join(format!("v11-ro-{run_id}"));
        std::fs::create_dir_all(&dir)?;
        Ok((dir, "deadbeef".into()))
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
        Ok(Some("1234567890abcdef".into()))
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

async fn wait_for_run_state(store: &StateStore, run_id: &str, expected: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(sum) = store.get_run_summary(run_id).await.unwrap()
            && sum.state == expected
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for run '{run_id}' state '{expected}'"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

fn test_model_profile(name: &str) -> ModelProfileConfig {
    ModelProfileConfig {
        provider: "mock".into(),
        model: name.into(),
        max_context_tokens: 32_768,
        max_output_tokens: 2048,
        temperature: 0.0,
        compaction_trigger_ratio: 0.75,
    }
}

// ============================================================================
// 1. Real Git Diff Preview on WAITING_APPROVAL (REST + SSE + Legacy DB Upgrade)
// ============================================================================

struct PushBranchModel;

#[async_trait]
impl ModelProvider for PushBranchModel {
    fn model_id(&self) -> &str {
        "qwen-diff"
    }

    fn max_context_tokens(&self) -> i64 {
        32_768
    }

    async fn complete(&self, _payload: &ContextPayload) -> Result<ModelOutput> {
        Ok(ModelOutput {
            model_id: "qwen-diff".into(),
            blocks: vec![ContentBlock::ToolUse {
                id: "call_push_diff".into(),
                name: "git.remote.push_branch".into(),
                input: json!({"branch": "feat/live-diff"}),
            }],
            stop_reason: StopReason::ToolUse,
            usage: TokenUsage {
                prompt_tokens: 150,
                cached_tokens: 100,
                completion_tokens: 25,
            },
        })
    }
}

#[tokio::test]
async fn pending_approval_populates_real_git_diff_preview_in_rest_and_sse_and_upgrades_legacy_db() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("legacy_state.db");

    // Pre-seed a legacy `approvals` table WITHOUT `diff_preview` to verify `StateStore::open`
    // upgrades pre-existing databases automatically via `ALTER TABLE approvals ADD COLUMN diff_preview TEXT`!
    {
        use sqlx::sqlite::SqlitePoolOptions;
        let legacy_pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite://{}?mode=rwc", db_path.display()))
            .await
            .unwrap();
        sqlx::raw_sql(
            "CREATE TABLE agents (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL UNIQUE,
                croft_kind TEXT NOT NULL,
                primary_ref TEXT,
                status TEXT NOT NULL,
                static_prefix_sha TEXT,
                next_heartbeat_at INTEGER,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE events (
                id TEXT PRIMARY KEY,
                agent_id TEXT NOT NULL REFERENCES agents(id),
                source TEXT NOT NULL,
                dedupe_key TEXT NOT NULL UNIQUE,
                payload_json TEXT NOT NULL,
                triage_status TEXT NOT NULL,
                inferred_mode TEXT,
                triage_reason TEXT,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE runs (
                id TEXT PRIMARY KEY,
                agent_id TEXT NOT NULL REFERENCES agents(id),
                trigger_event_id TEXT REFERENCES events(id),
                mode TEXT NOT NULL,
                state TEXT NOT NULL,
                goal_summary TEXT NOT NULL,
                repo_id TEXT,
                worktree_branch TEXT,
                worktree_head_sha TEXT,
                step_count INTEGER NOT NULL DEFAULT 0,
                prompt_tokens INTEGER NOT NULL DEFAULT 0,
                last_prompt_tokens INTEGER NOT NULL DEFAULT 0,
                cached_tokens INTEGER NOT NULL DEFAULT 0,
                completion_tokens INTEGER NOT NULL DEFAULT 0,
                lease_expires_at INTEGER,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE run_steps (
                run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
                seq INTEGER NOT NULL,
                kind TEXT NOT NULL,
                idempotency_key TEXT NOT NULL UNIQUE,
                model_id TEXT,
                content_json TEXT NOT NULL,
                compacted_by_seq INTEGER,
                duration_ms INTEGER,
                created_at INTEGER NOT NULL,
                PRIMARY KEY (run_id, seq)
            );
            CREATE TABLE approvals (
                id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
                step_seq INTEGER NOT NULL,
                tool_use_id TEXT NOT NULL,
                tool_name TEXT NOT NULL,
                tool_args_json TEXT NOT NULL,
                risk_summary TEXT NOT NULL,
                decision TEXT NOT NULL DEFAULT 'PENDING',
                decision_note TEXT,
                decided_by TEXT,
                decided_at INTEGER,
                expires_at INTEGER NOT NULL,
                FOREIGN KEY (run_id, step_seq) REFERENCES run_steps(run_id, seq)
            );",
        )
        .execute(&legacy_pool)
        .await
        .unwrap();
        legacy_pool.close().await;
    }

    let store = StateStore::open(&db_path).await.unwrap();
    store
        .upsert_agent("diff-agent", "diff-agent", CroftKind::Podman, None, None)
        .await
        .unwrap();

    // Seed a real git workspace with `origin/main` and a feature branch `feat/live-diff`.
    let origin_bare = tmp.path().join("origin.git");
    std::fs::create_dir_all(&origin_bare).unwrap();
    git_sync(&origin_bare, &["init", "--bare", "-b", "main"]);

    let ws_root = tmp.path().join("worktrees");
    let primary_ws = primary_workspace_dir(&ws_root, "diff-agent");
    std::fs::create_dir_all(primary_ws.join("src")).unwrap();
    git_sync(&primary_ws, &["init", "-b", "main"]);
    git_sync(&primary_ws, &["config", "user.email", "feno@example.local"]);
    git_sync(&primary_ws, &["config", "user.name", "Feno"]);
    std::fs::write(
        primary_ws.join("src/lib.rs"),
        "pub fn compute() -> u32 {\n    1\n}\n",
    )
    .unwrap();
    git_sync(&primary_ws, &["add", "."]);
    git_sync(&primary_ws, &["commit", "-m", "initial main"]);
    git_sync(
        &primary_ws,
        &["remote", "add", "origin", origin_bare.to_str().unwrap()],
    );
    git_sync(&primary_ws, &["push", "-u", "origin", "main"]);

    git_sync(&primary_ws, &["checkout", "-b", "feat/live-diff"]);
    std::fs::write(
        primary_ws.join("src/lib.rs"),
        "pub fn compute() -> u32 {\n    42\n}\n",
    )
    .unwrap();
    git_sync(&primary_ws, &["add", "."]);
    git_sync(&primary_ws, &["commit", "-m", "return 42"]);

    let agent_cfg = AgentConfig {
        id: "diff-agent".into(),
        system_prompt_file: "/tmp/nonexistent-prompt.md".into(),
        gate_model: "local".into(),
        worker_model: "local".into(),
        compactor_model: None,
        escalation_model: None,
        escalation_failure_threshold: 3,
        heartbeat_interval: "20m".into(),
        max_steps_per_wake: 10,
        lease_ms: 60_000,
        watch_dirs: vec![],
        croft: CroftConfig {
            kind: CroftKind::Podman,
            oci_runtime: None,
            image: "localhost/feno-croft:latest".into(),
            cpus: 2,
            memory_mb: 1024,
            max_ephemeral_workers: 2,
            network_mode: NetworkMode::None,
            allowed_domains: vec![],
        },
        repos: vec![RepoConfig {
            id: "core".into(),
            remote: origin_bare.to_string_lossy().into_owned(),
            poll_interval: "5m".into(),
            watch_branches: vec!["main".into()],
            repomap_token_budget: 1024,
            docs_globs: vec![],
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
            autonomous: vec!["fs.*".into()],
            require_approval: vec!["git.remote.push_branch".into()],
            deny: vec![],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    };

    let model: Arc<dyn ModelProvider> = Arc::new(PushBranchModel);
    let context: Arc<dyn ContextProvider> = Arc::new(ExistingWorkspaceContext);
    let croft: Arc<dyn CroftManager> = Arc::new(DummyCroft);
    let scm: Arc<dyn ScmProvider> = Arc::new(MultiForgeScmProvider::default());
    let tool_router: Arc<dyn ToolRouter> = Arc::new(HostAndCroftToolRouter::new(
        store.clone(),
        Arc::clone(&context),
        Arc::clone(&croft),
        scm,
        ws_root.clone(),
        std::slice::from_ref(&agent_cfg),
    ));

    let wake = Arc::new(Notify::new());
    let mut gates = HashMap::new();
    gates.insert("diff-agent".to_string(), Arc::clone(&model));
    let ingress = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent_cfg),
            gates,
            Arc::clone(&wake),
        )
        .unwrap(),
    );

    let policy: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap());
    let orch = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg,
            system_instructions: "Maintainer".into(),
            worker_model: Arc::clone(&model),
            worker_profile: test_model_profile("qwen-diff"),
            compactor_model: Arc::clone(&model),
            compactor_profile: test_model_profile("qwen-diff"),
            escalation_model: None,
            escalation_profile: None,
            policy,
        }],
        context,
        Arc::clone(&croft),
        tool_router,
        ws_root,
        Client::new(),
        wake,
    ));

    let mut live_bus = orch.subscribe_events();
    let app = build_control_router(Arc::new(ControlState::new(
        store.clone(),
        ingress,
        Arc::clone(&orch),
        croft,
    )));

    let shutdown = CancellationToken::new();
    let orch_task = tokio::spawn(Arc::clone(&orch).serve(shutdown.clone()));

    // Trigger mutating run
    let trig_req = Request::builder()
        .method("POST")
        .uri("/v1/events")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::to_vec(&PostEventRequest {
                agent_id: "diff-agent".into(),
                source: "cli".into(),
                dedupe_key: None,
                mode: Some(RunMode::Mutating),
                goal: Some("Push branch".into()),
                payload: json!({"prompt": "Push feat/live-diff"}),
            })
            .unwrap(),
        ))
        .unwrap();
    let trig_resp = app.clone().oneshot(trig_req).await.unwrap();
    assert_eq!(trig_resp.status(), StatusCode::ACCEPTED);
    let trig_body: PostEventResponse = serde_json::from_slice(
        &trig_resp.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    let run_id = trig_body.run_id.unwrap();

    wait_for_run_state(&store, &run_id, "WAITING_APPROVAL").await;

    // 1. Verify live `ApprovalRequested` event on broadcast bus contains unified git diff!
    let mut bus_diff: Option<String> = None;
    while let Ok(ev) = live_bus.try_recv() {
        if let RunStreamEvent::ApprovalRequested { approval } = ev
            && approval.run_id == run_id
        {
            bus_diff = approval.diff_preview;
            break;
        }
    }
    let live_diff_str = bus_diff.expect("ApprovalRequested SSE event must carry diff_preview");
    assert!(live_diff_str.contains("src/lib.rs"), "diff:\n{live_diff_str}");
    assert!(live_diff_str.contains("-    1"), "diff:\n{live_diff_str}");
    assert!(live_diff_str.contains("+    42"), "diff:\n{live_diff_str}");

    // 2. Verify `GET /v1/approvals` returns the persisted `diff_preview`!
    let app_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/approvals")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(app_resp.status(), StatusCode::OK);
    let approvals_dto: ListApprovalsResponse = serde_json::from_slice(
        &app_resp.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    assert_eq!(approvals_dto.approvals.len(), 1);
    assert_eq!(
        approvals_dto.approvals[0].diff_preview.as_deref(),
        Some(live_diff_str.as_str())
    );

    // 3. Verify `GET /v1/runs/{id}` also returns `diff_preview` on `pending_approvals`!
    let run_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/v1/runs/{run_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let detail_dto: RunDetailResponse = serde_json::from_slice(
        &run_resp.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    assert_eq!(
        detail_dto.pending_approvals[0].diff_preview.as_deref(),
        Some(live_diff_str.as_str())
    );

    shutdown.cancel();
    orch_task.await.unwrap().unwrap();
}

// ============================================================================
// 2. Orchestrator Live Token Delta Streaming over SSE (`/v1/runs/{id}/events`)
// ============================================================================

struct LiveStreamingModel {
    entered: Arc<Notify>,
    proceed: Arc<Notify>,
}

#[async_trait]
impl ModelProvider for LiveStreamingModel {
    fn model_id(&self) -> &str {
        "claude-streaming"
    }

    fn max_context_tokens(&self) -> i64 {
        200_000
    }

    async fn complete(&self, _payload: &ContextPayload) -> Result<ModelOutput> {
        unreachable!("Orchestrator must invoke complete_streaming rather than bare complete")
    }

    async fn complete_streaming(
        &self,
        _payload: &ContextPayload,
        on_delta: Option<StreamDeltaCallback>,
    ) -> Result<ModelOutput> {
        self.entered.notify_waiters();
        self.proceed.notified().await;

        let cb = on_delta.expect("Orchestrator must pass Some(StreamDeltaCallback)");
        cb(DeltaKind::Reasoning, "Inspecting module graph... ");
        cb(DeltaKind::Text, "Hello ");
        cb(DeltaKind::Text, "streaming world!");

        Ok(ModelOutput {
            model_id: "claude-streaming".into(),
            blocks: vec![
                ContentBlock::Reasoning {
                    text: "Inspecting module graph... ".into(),
                    signature: None,
                },
                ContentBlock::Text {
                    text: "Hello streaming world!".into(),
                },
            ],
            stop_reason: StopReason::EndTurn,
            usage: TokenUsage {
                prompt_tokens: 180,
                cached_tokens: 120,
                completion_tokens: 16,
            },
        })
    }
}

struct EmptyToolRouter;

#[async_trait]
impl ToolRouter for EmptyToolRouter {
    async fn tool_specs(&self, _agent_id: &str, _mode: RunMode) -> Result<Vec<ToolSpec>> {
        Ok(canonicalize_tool_specs(vec![]))
    }

    async fn dispatch(
        &self,
        _ctx: &ToolCallContext,
        _tool_name: &str,
        _args: &Value,
    ) -> Result<String> {
        Ok("ok".into())
    }
}

#[tokio::test]
async fn orchestrator_broadcasts_live_model_deltas_over_sse_prior_to_step_committed() {
    let tmp = TempDir::new().unwrap();
    let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
    store
        .upsert_agent("stream-agent", "stream-agent", CroftKind::Podman, None, None)
        .await
        .unwrap();

    let agent_cfg = AgentConfig {
        id: "stream-agent".into(),
        system_prompt_file: "/tmp/nonexistent-prompt.md".into(),
        gate_model: "stream".into(),
        worker_model: "stream".into(),
        compactor_model: None,
        escalation_model: None,
        escalation_failure_threshold: 3,
        heartbeat_interval: "20m".into(),
        max_steps_per_wake: 10,
        lease_ms: 60_000,
        watch_dirs: vec![],
        croft: CroftConfig {
            kind: CroftKind::Podman,
            oci_runtime: None,
            image: "localhost/feno-croft:latest".into(),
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
        chat: Default::default(),
        policy: PolicyConfig {
            autonomous: vec!["*".into()],
            require_approval: vec![],
            deny: vec![],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    };

    let entered = Arc::new(Notify::new());
    let proceed = Arc::new(Notify::new());
    let model: Arc<dyn ModelProvider> = Arc::new(LiveStreamingModel {
        entered: Arc::clone(&entered),
        proceed: Arc::clone(&proceed),
    });

    let entered_waiter = entered.notified();
    tokio::pin!(entered_waiter);
    entered_waiter.as_mut().enable();

    let wake = Arc::new(Notify::new());
    let mut gates = HashMap::new();
    gates.insert("stream-agent".to_string(), Arc::clone(&model));
    let ingress = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent_cfg),
            gates,
            Arc::clone(&wake),
        )
        .unwrap(),
    );

    let croft: Arc<dyn CroftManager> = Arc::new(DummyCroft);
    let policy: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap());
    let orch = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg,
            system_instructions: "Streamer".into(),
            worker_model: Arc::clone(&model),
            worker_profile: test_model_profile("claude-streaming"),
            compactor_model: Arc::clone(&model),
            compactor_profile: test_model_profile("claude-streaming"),
            escalation_model: None,
            escalation_profile: None,
            policy,
        }],
        Arc::new(ExistingWorkspaceContext),
        Arc::clone(&croft),
        Arc::new(EmptyToolRouter),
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

    let run_id = store
        .create_run_with_initial_turn(
            "stream-agent",
            None,
            RunMode::Readonly,
            "Stream greeting",
            None,
            "Say hello",
        )
        .await
        .unwrap();

    let shutdown = CancellationToken::new();
    let orch_task = tokio::spawn(Arc::clone(&orch).serve(shutdown.clone()));
    orch.notify();

    // Wait until `complete_streaming` is actively in flight, then connect SSE client!
    tokio::time::timeout(Duration::from_secs(3), entered_waiter)
        .await
        .expect("entered complete_streaming");

    let sse_app = app.clone();
    let sse_run = run_id.clone();
    let sse_task = tokio::spawn(async move {
        let resp = sse_app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/v1/runs/{sse_run}/events?after_seq=0"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let text = String::from_utf8(bytes.to_vec()).unwrap();

        let mut events = Vec::new();
        for line in text.lines() {
            if let Some(raw_data) = line.strip_prefix("data:") {
                let trimmed = raw_data.trim();
                if !trimmed.is_empty()
                    && let Ok(ev) = serde_json::from_str::<RunStreamEvent>(trimmed)
                {
                    events.push(ev);
                }
            }
        }
        events
    });

    // Allow SSE subscriber to attach before releasing token stream
    tokio::time::sleep(Duration::from_millis(40)).await;
    proceed.notify_waiters();

    wait_for_run_state(&store, &run_id, "COMPLETED").await;
    let events = tokio::time::timeout(Duration::from_secs(3), sse_task)
        .await
        .expect("SSE stream finished")
        .unwrap();

    // Locate indices of `ModelDelta(step_seq=2)` and `StepCommitted(seq=2)`:
    let delta_indices: Vec<(usize, DeltaKind, String)> = events
        .iter()
        .enumerate()
        .filter_map(|(idx, ev)| match ev {
            RunStreamEvent::ModelDelta {
                step_seq: 2,
                kind,
                delta,
                ..
            } => Some((idx, *kind, delta.clone())),
            _ => None,
        })
        .collect();

    let step2_commit_idx = events
        .iter()
        .position(|ev| matches!(ev, RunStreamEvent::StepCommitted { step, .. } if step.seq == 2))
        .expect("StepCommitted(seq=2) present");

    assert_eq!(delta_indices.len(), 3, "got events: {events:?}");
    assert_eq!(
        delta_indices[0].1,
        DeltaKind::Reasoning
    );
    assert_eq!(delta_indices[0].2, "Inspecting module graph... ");
    assert_eq!(delta_indices[1].1, DeltaKind::Text);
    assert_eq!(delta_indices[1].2, "Hello ");
    assert_eq!(delta_indices[2].1, DeltaKind::Text);
    assert_eq!(delta_indices[2].2, "streaming world!");

    for (delta_idx, _, _) in &delta_indices {
        assert!(
            *delta_idx < step2_commit_idx,
            "ModelDelta at index {delta_idx} must arrive BEFORE StepCommitted(seq=2) at index {step2_commit_idx}"
        );
    }

    shutdown.cancel();
    orch_task.await.unwrap().unwrap();
}

// ============================================================================
// 3. Multi-Forge SCM Provider (GitHub, Forgejo/Gitea, GitLab Subgroup)
// ============================================================================

#[tokio::test]
async fn multi_forge_scm_provider_handles_github_forgejo_gitea_fallback_and_gitlab_subgroups() {
    let scm = MultiForgeScmProvider::new(Client::new());

    // 1. GitHub
    let gh_srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/repos/acme/feno/pulls"))
        .and(header("authorization", "Bearer gh_tok_v11"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "number": 7,
            "html_url": "https://github.com/acme/feno/pull/7",
            "state": "open"
        })))
        .mount(&gh_srv)
        .await;
    let gh_env = "FENO_V11_GH_TOK";
    // SAFETY: unique test env var.
    unsafe {
        std::env::set_var(gh_env, "gh_tok_v11");
    }
    let gh_res: Value = serde_json::from_str(
        &scm.open_pull_request(&PullRequestSpec {
            scm_kind: Some(ScmKind::Github),
            repo_remote: "git@github.com:acme/feno.git".into(),
            api_base_url: Some(gh_srv.uri()),
            token_env: Some(gh_env.into()),
            head_branch: "fix/a".into(),
            base_branch: "main".into(),
            title: "GH PR".into(),
            body: "Body".into(),
            draft: false,
        })
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(gh_res["number"], 7);

    // 2. Forgejo / Gitea
    let fg_srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v1/repos/forge-org/daemon/pulls"))
        .and(header("authorization", "token gitea_tok_v11"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "number": 33,
            "html_url": "https://gitea.example.local/forge-org/daemon/pulls/33",
            "state": "open"
        })))
        .mount(&fg_srv)
        .await;
    let fg_env = "FENO_V11_GITEA_TOK";
    // SAFETY: unique test env var.
    unsafe {
        std::env::set_var(fg_env, "gitea_tok_v11");
    }
    let fg_res: Value = serde_json::from_str(
        &scm.open_pull_request(&PullRequestSpec {
            scm_kind: None, // auto-resolved from "gitea" in remote URL
            repo_remote: "https://gitea.example.local/forge-org/daemon.git".into(),
            api_base_url: Some(fg_srv.uri()), // bare host without `/api/v1` normalized automatically
            token_env: Some(fg_env.into()),
            head_branch: "feat/webhook".into(),
            base_branch: "main".into(),
            title: "Forgejo PR".into(),
            body: "Forgejo body".into(),
            draft: false,
        })
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(fg_res["forge"], "forgejo");
    assert_eq!(fg_res["number"], 33);

    // 3. GitLab multi-segment subgroup (`org/platform/feno` -> `org%2Fplatform%2Ffeno`)
    let gl_srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v4/projects/org%2Fplatform%2Ffeno/merge_requests"))
        .and(header("private-token", "gl_tok_v11"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "iid": 512,
            "web_url": "https://gitlab.example.local/org/platform/feno/-/merge_requests/512",
            "state": "opened"
        })))
        .mount(&gl_srv)
        .await;
    let gl_env = "FENO_V11_GITLAB_TOK";
    // SAFETY: unique test env var.
    unsafe {
        std::env::set_var(gl_env, "gl_tok_v11");
    }
    let gl_res: Value = serde_json::from_str(
        &scm.open_pull_request(&PullRequestSpec {
            scm_kind: Some(ScmKind::Gitlab),
            repo_remote: "git@gitlab.example.local:org/platform/feno.git".into(),
            api_base_url: Some(gl_srv.uri()), // bare host without `/api/v4` normalized automatically
            token_env: Some(gl_env.into()),
            head_branch: "feat/mr".into(),
            base_branch: "main".into(),
            title: "GitLab Subgroup MR".into(),
            body: "MR description".into(),
            draft: false,
        })
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(gl_res["forge"], "gitlab");
    assert_eq!(gl_res["project"], "org/platform/feno");
    assert_eq!(gl_res["number"], 512);
}

// ============================================================================
// 4. Signed Forge Webhook Ingress (`POST /v1/webhooks/{github|forgejo|gitlab}`)
//    on Real TCP Listener Outside CLI Bearer Auth
// ============================================================================

struct AlwaysWakeTriageModel {
    triage_calls: AtomicUsize,
}

#[async_trait]
impl ModelProvider for AlwaysWakeTriageModel {
    fn model_id(&self) -> &str {
        "triage-gate"
    }

    fn max_context_tokens(&self) -> i64 {
        32_768
    }

    async fn complete(&self, _payload: &ContextPayload) -> Result<ModelOutput> {
        let n = self.triage_calls.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(ModelOutput {
            model_id: "triage-gate".into(),
            blocks: vec![ContentBlock::Text {
                text: serde_json::to_string(&json!({
                    "wake": true,
                    "mode": "readonly",
                    "goal": format!("Investigate webhook delivery #{n}"),
                    "reason": "signed forge webhook event"
                }))?,
            }],
            stop_reason: StopReason::EndTurn,
            usage: TokenUsage::default(),
        })
    }
}

#[tokio::test]
async fn signed_webhooks_verify_hmac_and_gitlab_tokens_dedupe_deliveries_and_bypass_cli_bearer_on_tcp() {
    let tmp = TempDir::new_in("/tmp/opencode").unwrap();
    let sock_dir = tmp.path().join("sock");
    let sock_path = sock_dir.join("control.sock");

    let cli_bearer_env = "FENOD_TEST_CLI_BEARER_V11";
    let daemon_wh_env = "FENOD_TEST_DAEMON_WEBHOOK_SECRET_V11";
    let forgejo_wh_env = "FENOD_TEST_FORGEJO_REPO_SECRET_V11";
    let gitlab_wh_env = "FENOD_TEST_GITLAB_REPO_SECRET_V11";

    // SAFETY: unique isolated test-only env vars.
    unsafe {
        std::env::set_var(cli_bearer_env, "cli-control-bearer-secret-999");
        std::env::set_var(daemon_wh_env, "github-daemon-hmac-secret");
        std::env::set_var(forgejo_wh_env, "forgejo-repo-hmac-secret");
        std::env::set_var(gitlab_wh_env, "gitlab-repo-shared-token");
    }

    let daemon_cfg = DaemonConfig {
        state_db: tmp.path().join("state.db").to_string_lossy().into_owned(),
        mirror_dir: tmp.path().join("mirrors").to_string_lossy().into_owned(),
        worktree_dir: tmp.path().join("worktrees").to_string_lossy().into_owned(),
        socket_dir: sock_dir.to_string_lossy().into_owned(),
        control_unix_socket: sock_path.to_string_lossy().into_owned(),
        control_tcp_bind: Some("127.0.0.1:0".into()),
        control_bearer_token_env: Some(cli_bearer_env.into()),
        webhook_secret_env: Some(daemon_wh_env.into()),
        public_webhook_base_url: None,
        routines_dir: None,
    };

    let store = StateStore::open(Path::new(&daemon_cfg.state_db))
        .await
        .unwrap();
    store
        .upsert_agent(
            "forge-maintainer",
            "forge-maintainer",
            CroftKind::Podman,
            None,
            None,
        )
        .await
        .unwrap();

    let agent_cfg = AgentConfig {
        id: "forge-maintainer".into(),
        system_prompt_file: "/tmp/nonexistent-prompt.md".into(),
        gate_model: "gate".into(),
        worker_model: "gate".into(),
        compactor_model: None,
        escalation_model: None,
        escalation_failure_threshold: 3,
        heartbeat_interval: "20m".into(),
        max_steps_per_wake: 5,
        lease_ms: 60_000,
        watch_dirs: vec![],
        croft: CroftConfig {
            kind: CroftKind::Podman,
            oci_runtime: None,
            image: "localhost/feno-croft:latest".into(),
            cpus: 2,
            memory_mb: 1024,
            max_ephemeral_workers: 2,
            network_mode: NetworkMode::None,
            allowed_domains: vec![],
        },
        repos: vec![
            RepoConfig {
                id: "gh-feno".into(),
                remote: "git@github.com:Acme/Feno.git".into(), // mixed case SSH remote
                poll_interval: "5m".into(),
                watch_branches: vec!["main".into()],
                repomap_token_budget: 1024,
                docs_globs: vec![],
                scm_kind: Some(ScmKind::Github),
                scm_token_env: None,
                scm_api_base_url: None,
                webhook_secret_env: None, // inherits `daemon.webhook_secret_env`!
            },
            RepoConfig {
                id: "fg-feno".into(),
                remote: "https://codeberg.org/acme/forge-app.git".into(),
                poll_interval: "5m".into(),
                watch_branches: vec!["main".into()],
                repomap_token_budget: 1024,
                docs_globs: vec![],
                scm_kind: Some(ScmKind::Forgejo),
                scm_token_env: None,
                scm_api_base_url: None,
                webhook_secret_env: Some(forgejo_wh_env.into()),
            },
            RepoConfig {
                id: "gl-feno".into(),
                remote: "ssh://git@gitlab.example.org:2222/org/platform/feno.git".into(),
                poll_interval: "5m".into(),
                watch_branches: vec!["main".into()],
                repomap_token_budget: 1024,
                docs_globs: vec![],
                scm_kind: Some(ScmKind::Gitlab),
                scm_token_env: None,
                scm_api_base_url: None,
                webhook_secret_env: Some(gitlab_wh_env.into()),
            },
        ],
        mcp: vec![],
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

    let triage_model = Arc::new(AlwaysWakeTriageModel {
        triage_calls: AtomicUsize::new(0),
    });
    let model_dyn: Arc<dyn ModelProvider> = triage_model.clone();
    let mut gates = HashMap::new();
    gates.insert("forge-maintainer".to_string(), Arc::clone(&model_dyn));

    let wake = Arc::new(Notify::new());
    let ingress = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent_cfg),
            gates,
            Arc::clone(&wake),
        )
        .unwrap()
        .with_daemon_webhook_secret_env(daemon_cfg.webhook_secret_env.clone()),
    );

    let croft: Arc<dyn CroftManager> = Arc::new(DummyCroft);
    let policy: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_cfg.policy).unwrap());
    let orch = Arc::new(Orchestrator::new(
        store.clone(),
        vec![AgentOrchestratorProfile {
            agent: agent_cfg,
            system_instructions: "Forge Maintainer".into(),
            worker_model: Arc::clone(&model_dyn),
            worker_profile: test_model_profile("triage-gate"),
            compactor_model: Arc::clone(&model_dyn),
            compactor_profile: test_model_profile("triage-gate"),
            escalation_model: None,
            escalation_profile: None,
            policy,
        }],
        Arc::new(ExistingWorkspaceContext),
        Arc::clone(&croft),
        Arc::new(EmptyToolRouter),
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
    let tcp_addr = ctrl_handles.tcp_addr.expect("TCP listener bound");
    let client = Client::new();

    // A. Verify `/v1/runs` on TCP STILL enforces `Authorization: Bearer <FENOD_CONTROL_TOKEN>`!
    let runs_unauth = client
        .get(format!("http://{tcp_addr}/v1/runs"))
        .send()
        .await
        .unwrap();
    assert_eq!(runs_unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    // B. GitHub `ping` event WITHOUT Bearer token, WITH valid `X-Hub-Signature-256` -> 200 OK {"pong": true}
    let ping_bytes = serde_json::to_vec(&json!({
        "zen": "Speak like a human.",
        "repository": {
            "clone_url": "https://github.com/acme/feno.git",
            "full_name": "acme/feno"
        }
    }))
    .unwrap();
    let ping_sig = format!(
        "sha256={}",
        hex::encode(hmac_sha256(b"github-daemon-hmac-secret", &ping_bytes))
    );
    let ping_resp = client
        .post(format!("http://{tcp_addr}/v1/webhooks/github"))
        .header("content-type", "application/json")
        .header("X-GitHub-Event", "ping")
        .header("X-GitHub-Delivery", "gh-ping-1")
        .header("X-Hub-Signature-256", &ping_sig)
        .body(ping_bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(ping_resp.status(), reqwest::StatusCode::OK);
    let ping_json: Value = ping_resp.json().await.unwrap();
    assert_eq!(ping_json["pong"], true);
    assert_eq!(
        triage_model.triage_calls.load(Ordering::SeqCst),
        0,
        "ping webhook must never wake or triage an agent"
    );

    // C. GitHub `issues` webhook: tampered signature -> 401 Unauthorized; valid signature -> 202 Accepted + Run + Dedupe!
    let gh_issue_bytes = serde_json::to_vec(&json!({
        "action": "opened",
        "issue": {
            "number": 42,
            "title": "Crash in WAL checkpoint",
            "body": "Steps to reproduce...",
            "html_url": "https://github.com/acme/feno/issues/42"
        },
        "repository": {
            "clone_url": "https://github.com/acme/feno.git",
            "full_name": "acme/feno"
        },
        "sender": { "login": "octocat" }
    }))
    .unwrap();

    // Tampered signature -> 401
    let bad_gh = client
        .post(format!("http://{tcp_addr}/v1/webhooks/github"))
        .header("content-type", "application/json")
        .header("X-GitHub-Event", "issues")
        .header("X-GitHub-Delivery", "gh-deliv-42")
        .header(
            "X-Hub-Signature-256",
            "sha256=0000000000000000000000000000000000000000000000000000000000000000",
        )
        .body(gh_issue_bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(bad_gh.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Valid signature -> 202 Accepted (NO Authorization: Bearer header!)
    let gh_sig = format!(
        "sha256={}",
        hex::encode(hmac_sha256(b"github-daemon-hmac-secret", &gh_issue_bytes))
    );
    let ok_gh = client
        .post(format!("http://{tcp_addr}/v1/webhooks/github"))
        .header("content-type", "application/json")
        .header("X-GitHub-Event", "issues")
        .header("X-GitHub-Delivery", "gh-deliv-42")
        .header("X-Hub-Signature-256", &gh_sig)
        .body(gh_issue_bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(ok_gh.status(), reqwest::StatusCode::ACCEPTED);
    let gh_accepted: PostEventResponse = ok_gh.json().await.unwrap();
    assert!(!gh_accepted.deduplicated);
    let gh_run_id = gh_accepted.run_id.expect("triaged webhook queued run");
    let gh_run = store.get_run_summary(&gh_run_id).await.unwrap().unwrap();
    assert_eq!(gh_run.repo_id.as_deref(), Some("gh-feno"));

    // Replay exact same delivery ID -> deduplicated (`202 Accepted`, `deduplicated: true`, `run_id: None`)!
    let dup_gh: PostEventResponse = client
        .post(format!("http://{tcp_addr}/v1/webhooks/github"))
        .header("content-type", "application/json")
        .header("X-GitHub-Event", "issues")
        .header("X-GitHub-Delivery", "gh-deliv-42")
        .header("X-Hub-Signature-256", &gh_sig)
        .body(gh_issue_bytes)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(dup_gh.deduplicated);
    assert!(dup_gh.run_id.is_none());

    // D. Forgejo `push` webhook with repo-specific `webhook_secret_env` (`X-Forgejo-Signature` raw hex)
    let fg_push_bytes = serde_json::to_vec(&json!({
        "ref": "refs/heads/main",
        "after": "abcdef123456",
        "commits": [{ "id": "abcdef123456", "message": "fix: handle empty diff" }],
        "repository": {
            "clone_url": "https://codeberg.org/acme/forge-app.git",
            "full_name": "acme/forge-app"
        },
        "sender": { "login": "forgeuser" }
    }))
    .unwrap();
    let fg_sig_hex = hex::encode(hmac_sha256(b"forgejo-repo-hmac-secret", &fg_push_bytes));
    // Signing with daemon secret instead of repo secret MUST fail 401!
    let wrong_secret_fg = client
        .post(format!("http://{tcp_addr}/v1/webhooks/forgejo"))
        .header("content-type", "application/json")
        .header("X-Forgejo-Event", "push")
        .header("X-Forgejo-Delivery", "fg-deliv-1")
        .header(
            "X-Forgejo-Signature",
            hex::encode(hmac_sha256(b"github-daemon-hmac-secret", &fg_push_bytes)),
        )
        .body(fg_push_bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_secret_fg.status(), reqwest::StatusCode::UNAUTHORIZED);

    let ok_fg = client
        .post(format!("http://{tcp_addr}/v1/webhooks/forgejo"))
        .header("content-type", "application/json")
        .header("X-Forgejo-Event", "push")
        .header("X-Forgejo-Delivery", "fg-deliv-1")
        .header("X-Forgejo-Signature", &fg_sig_hex)
        .body(fg_push_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(ok_fg.status(), reqwest::StatusCode::ACCEPTED);
    let fg_accepted: PostEventResponse = ok_fg.json().await.unwrap();
    assert!(!fg_accepted.deduplicated);
    let fg_run = store
        .get_run_summary(&fg_accepted.run_id.unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fg_run.repo_id.as_deref(), Some("fg-feno"));

    // E. GitLab `Pipeline Hook` webhook on multi-segment subgroup `org/platform/feno` (`X-Gitlab-Token`)
    let gl_pipe_bytes = serde_json::to_vec(&json!({
        "object_kind": "pipeline",
        "object_attributes": {
            "id": 991,
            "ref": "main",
            "status": "failed"
        },
        "project": {
            "git_http_url": "https://gitlab.example.org/org/platform/feno.git",
            "path_with_namespace": "org/platform/feno"
        },
        "user": { "username": "ci-bot" }
    }))
    .unwrap();

    let bad_gl = client
        .post(format!("http://{tcp_addr}/v1/webhooks/gitlab"))
        .header("content-type", "application/json")
        .header("X-Gitlab-Event", "Pipeline Hook")
        .header("X-Gitlab-Event-UUID", "gl-uuid-991")
        .header("X-Gitlab-Token", "wrong-gitlab-token")
        .body(gl_pipe_bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(bad_gl.status(), reqwest::StatusCode::UNAUTHORIZED);

    let ok_gl = client
        .post(format!("http://{tcp_addr}/v1/webhooks/gitlab"))
        .header("content-type", "application/json")
        .header("X-Gitlab-Event", "Pipeline Hook")
        .header("X-Gitlab-Event-UUID", "gl-uuid-991")
        .header("X-Gitlab-Token", "gitlab-repo-shared-token")
        .body(gl_pipe_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(ok_gl.status(), reqwest::StatusCode::ACCEPTED);
    let gl_accepted: PostEventResponse = ok_gl.json().await.unwrap();
    assert!(!gl_accepted.deduplicated);
    let gl_run = store
        .get_run_summary(&gl_accepted.run_id.unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(gl_run.repo_id.as_deref(), Some("gl-feno"));

    // F. Unknown repository returns 404 Not Found
    let unknown_repo_bytes = serde_json::to_vec(&json!({
        "repository": {
            "clone_url": "https://github.com/stranger/unknown.git",
            "full_name": "stranger/unknown"
        }
    }))
    .unwrap();
    let not_found_resp = client
        .post(format!("http://{tcp_addr}/v1/webhooks/github"))
        .header("content-type", "application/json")
        .header("X-GitHub-Event", "push")
        .body(unknown_repo_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(not_found_resp.status(), reqwest::StatusCode::NOT_FOUND);

    // G. Authenticated CLI `GET /v1/runs` with Bearer token lists all 3 webhook-created runs!
    let runs_authed: ListRunsResponse = client
        .get(format!("http://{tcp_addr}/v1/runs"))
        .bearer_auth("cli-control-bearer-secret-999")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(runs_authed.runs.len(), 3);

    shutdown.cancel();
    for task in ctrl_handles.tasks {
        task.await.unwrap().unwrap();
    }
}
