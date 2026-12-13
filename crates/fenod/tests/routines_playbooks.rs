use anyhow::{Result, bail};
use async_trait::async_trait;
use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
};
use chrono::TimeZone;
use feno_protocol::{
    AgentConfig, ApprovalDecisionRequest, ApprovalDecisionValue, ConcurrencyMode, ContentBlock,
    ContextPayload, CreateRoutineRequest, CroftConfig, CroftKind, ExecutionPolicy, FilterSpec,
    FireRoutineRequest, FireRoutineResponse, ListApprovalsResponse, ListRoutinesResponse,
    MisfirePolicy, ModelOutput, ModelProfileConfig, NetworkMode, PolicyConfig, PostEventRequest,
    Role, RoutineDetailResponse, RoutineMutationResponse, RoutineOrigin, RoutinePolicyOverride,
    RoutineSpec, RoutineStatus, RoutineSummaryDto, RunMode, StopReason, TokenUsage, ToolCallResult,
    ToolSpec, TriggerSpec, canonicalize_tool_specs,
};
use fenod::{
    ContextProvider, CroftManager, DocSearchHit, ModelProvider, PolicyDecision, PolicyEvaluator,
    PullRequestSpec, RepoSnapshotInfo, ScmProvider,
    control::{ControlState, build_control_router},
    ingress::IngressEngine,
    orchestrator::{AgentOrchestratorProfile, Orchestrator},
    policy::{GlobPolicyEvaluator, HostAndCroftToolRouter, NarrowedPolicyEvaluator},
    routines::{RoutineEngine, RoutineEngineOptions},
    store::StateStore,
};
use http_body_util::BodyExt;
use reqwest::Client;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

// ============================================================================
// Test Harness Stubs & Helpers
// ============================================================================

struct CountingGateModel {
    calls: AtomicUsize,
    wake: bool,
}

impl CountingGateModel {
    fn new(wake: bool) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            wake,
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ModelProvider for CountingGateModel {
    fn model_id(&self) -> &str {
        "gate-mock"
    }

    fn max_context_tokens(&self) -> i64 {
        16_384
    }

    async fn complete(&self, _payload: &ContextPayload) -> Result<ModelOutput> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let body = if self.wake {
            r#"{"wake":true,"mode":"readonly","goal":"ad-hoc triage","reason":"wake"}"#
        } else {
            r#"{"wake":false,"mode":"readonly","goal":"","reason":"drop"}"#
        };
        Ok(ModelOutput {
            model_id: "gate-mock".into(),
            blocks: vec![ContentBlock::Text { text: body.into() }],
            stop_reason: StopReason::EndTurn,
            usage: TokenUsage::default(),
        })
    }
}

enum ScriptedStep {
    Ok(ModelOutput),
    Err(String),
}

struct ScriptedWorkerModel {
    steps: Mutex<VecDeque<ScriptedStep>>,
    seen_payloads: Mutex<Vec<ContextPayload>>,
    calls: AtomicUsize,
}

impl ScriptedWorkerModel {
    fn new() -> Self {
        Self {
            steps: Mutex::new(VecDeque::new()),
            seen_payloads: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        }
    }

    fn push_text(&self, text: &str) {
        self.steps
            .lock()
            .unwrap()
            .push_back(ScriptedStep::Ok(ModelOutput {
                model_id: "worker-mock".into(),
                blocks: vec![ContentBlock::Text {
                    text: text.to_string(),
                }],
                stop_reason: StopReason::EndTurn,
                usage: TokenUsage {
                    prompt_tokens: 120,
                    cached_tokens: 80,
                    completion_tokens: 20,
                },
            }));
    }

    fn push_tool_use(&self, call_id: &str, tool_name: &str, input: Value) {
        self.steps
            .lock()
            .unwrap()
            .push_back(ScriptedStep::Ok(ModelOutput {
                model_id: "worker-mock".into(),
                blocks: vec![ContentBlock::ToolUse {
                    id: call_id.to_string(),
                    name: tool_name.to_string(),
                    input,
                }],
                stop_reason: StopReason::ToolUse,
                usage: TokenUsage {
                    prompt_tokens: 140,
                    cached_tokens: 90,
                    completion_tokens: 30,
                },
            }));
    }

    fn push_error(&self, msg: &str) {
        self.steps
            .lock()
            .unwrap()
            .push_back(ScriptedStep::Err(msg.to_string()));
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn payloads(&self) -> Vec<ContextPayload> {
        self.seen_payloads.lock().unwrap().clone()
    }
}

#[async_trait]
impl ModelProvider for ScriptedWorkerModel {
    fn model_id(&self) -> &str {
        "worker-mock"
    }

    fn max_context_tokens(&self) -> i64 {
        65_536
    }

    async fn complete(&self, payload: &ContextPayload) -> Result<ModelOutput> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.seen_payloads.lock().unwrap().push(payload.clone());
        let next = self.steps.lock().unwrap().pop_front();
        match next {
            Some(ScriptedStep::Ok(out)) => Ok(out),
            Some(ScriptedStep::Err(err)) => bail!("{err}"),
            None => Ok(ModelOutput {
                model_id: "worker-mock".into(),
                blocks: vec![ContentBlock::Text {
                    text: "Done.".into(),
                }],
                stop_reason: StopReason::EndTurn,
                usage: TokenUsage {
                    prompt_tokens: 100,
                    cached_tokens: 50,
                    completion_tokens: 10,
                },
            }),
        }
    }
}

struct StubContextProvider;

#[async_trait]
impl ContextProvider for StubContextProvider {
    async fn refresh_repo(
        &self,
        _agent_id: &str,
        _repo: &feno_protocol::RepoConfig,
    ) -> Result<Option<RepoSnapshotInfo>> {
        Ok(None)
    }

    async fn current_repomap(&self, _agent_id: &str) -> Result<String> {
        Ok("# Repository Map\nsrc/lib.rs:1 pub mod routines;".to_string())
    }

    async fn checkout_readonly_worktree(
        &self,
        _repo_id: &str,
        run_id: &str,
    ) -> Result<(PathBuf, String)> {
        Ok((
            PathBuf::from(format!("/tmp/opencode/mock-wt-{run_id}")),
            "head-default".into(),
        ))
    }

    async fn cleanup_readonly_worktree(&self, _repo_id: &str, _worktree_path: &Path) -> Result<()> {
        Ok(())
    }

    async fn ensure_primary_workspace(
        &self,
        _agent_id: &str,
        workspace_dir: &Path,
    ) -> Result<Option<String>> {
        let _ = std::fs::create_dir_all(workspace_dir);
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

struct ControllableCroft {
    entered_notify: Arc<Notify>,
    release_notify: Arc<Notify>,
    block_next_call: Mutex<bool>,
    cancelled_calls: AtomicUsize,
}

impl ControllableCroft {
    fn new() -> Self {
        Self {
            entered_notify: Arc::new(Notify::new()),
            release_notify: Arc::new(Notify::new()),
            block_next_call: Mutex::new(false),
            cancelled_calls: AtomicUsize::new(0),
        }
    }

    fn arm_blocking_call(&self) {
        *self.block_next_call.lock().unwrap() = true;
    }
}

#[async_trait]
impl CroftManager for ControllableCroft {
    async fn list_tools(&self, _agent_id: &str, mode: RunMode) -> Result<Vec<ToolSpec>> {
        let mut specs = vec![
            ToolSpec {
                name: "fs.read_range".into(),
                description: "Read file range".into(),
                json_schema: json!({"type": "object"}),
            },
            ToolSpec {
                name: "shell.exec".into(),
                description: "Execute command".into(),
                json_schema: json!({"type": "object"}),
            },
        ];
        if mode == RunMode::Mutating {
            specs.push(ToolSpec {
                name: "fs.apply_patch".into(),
                description: "Apply patch".into(),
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
        cancel: CancellationToken,
    ) -> Result<ToolCallResult> {
        let should_block = {
            let mut guard = self.block_next_call.lock().unwrap();
            let b = *guard;
            *guard = false;
            b
        };

        if should_block {
            self.entered_notify.notify_waiters();
            tokio::select! {
                () = cancel.cancelled() => {
                    self.cancelled_calls.fetch_add(1, Ordering::SeqCst);
                    bail!("guest tool '{tool_name}' cancelled via CancellationToken");
                }
                () = self.release_notify.notified() => {}
            }
        }

        Ok(ToolCallResult::ok_text(format!("ok:{tool_name}"), None))
    }

    async fn release_run(&self, _agent_id: &str, _run_id: &str, _mode: RunMode) -> Result<()> {
        Ok(())
    }

    fn active_counts(&self) -> (usize, usize) {
        (0, 0)
    }
}

struct NoopScm;

#[async_trait]
impl ScmProvider for NoopScm {
    async fn open_pull_request(&self, _spec: &PullRequestSpec) -> Result<String> {
        Ok(r#"{"number":1}"#.to_string())
    }
}

fn build_agent_config(agent_id: &str, policy: PolicyConfig) -> AgentConfig {
    AgentConfig {
        id: agent_id.to_string(),
        system_prompt_file: "/tmp/opencode/nonexistent-system-prompt.md".into(),
        gate_model: "local".into(),
        worker_model: "local".into(),
        compactor_model: None,
        escalation_model: None,
        escalation_failure_threshold: 3,
        heartbeat_interval: "20m".into(),
        max_steps_per_wake: 15,
        lease_ms: 60_000,
        watch_dirs: vec![],
        croft: CroftConfig {
            kind: CroftKind::Native,
            oci_runtime: None,
            image: String::new(),
            cpus: 2,
            memory_mb: 1024,
            max_ephemeral_workers: 4,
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
        policy,
    }
}

fn default_model_profile() -> ModelProfileConfig {
    ModelProfileConfig {
        provider: "local".into(),
        model: "worker-mock".into(),
        max_context_tokens: 65_536,
        max_output_tokens: 1024,
        temperature: 0.0,
        compaction_trigger_ratio: 0.75,
    }
}

fn build_orchestrator(
    store: StateStore,
    agent: &AgentConfig,
    worker: Arc<dyn ModelProvider>,
    context: Arc<dyn ContextProvider>,
    croft: Arc<dyn CroftManager>,
    worktree_dir: PathBuf,
    wake_signal: Arc<Notify>,
) -> Arc<Orchestrator> {
    let tool_router = Arc::new(HostAndCroftToolRouter::new(
        store.clone(),
        Arc::clone(&context),
        Arc::clone(&croft),
        Arc::new(NoopScm),
        worktree_dir.clone(),
        std::slice::from_ref(agent),
    ));
    let policy: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent.policy).unwrap());
    let profile = AgentOrchestratorProfile {
        agent: agent.clone(),
        system_instructions: "You are a test engineering agent.".into(),
        worker_model: Arc::clone(&worker),
        worker_profile: default_model_profile(),
        compactor_model: worker,
        compactor_profile: default_model_profile(),
        escalation_model: None,
        escalation_profile: None,
        policy,
    };

    Arc::new(Orchestrator::new(
        store,
        vec![profile],
        context,
        croft,
        tool_router,
        worktree_dir,
        Client::new(),
        wake_signal,
    ))
}

async fn send_json_request<T: DeserializeOwned>(
    router: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, T) {
    let req_body = match body {
        Some(v) => Body::from(serde_json::to_vec(&v).unwrap()),
        None => Body::empty(),
    };
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(req_body)
        .unwrap();
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let parsed: T = serde_json::from_slice(&bytes).unwrap_or_else(|e| {
        panic!(
            "failed decoding JSON from {uri} (status {status}): {e}; body={}",
            String::from_utf8_lossy(&bytes)
        )
    });
    (status, parsed)
}

async fn wait_until<F, Fut>(timeout: Duration, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if check().await {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out after {:?} waiting for condition",
            timeout
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

// ============================================================================
// 1. Cron DST & Offline Misfire Test (`cron_misfire_and_dst_test`)
// ============================================================================

#[tokio::test]
async fn cron_misfire_and_dst_test() {
    let store = StateStore::open_in_memory_or_temp().await.unwrap();
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Native,
            None,
            None,
        )
        .await
        .unwrap();

    let agent = build_agent_config(
        "core-maintainer",
        PolicyConfig {
            autonomous: vec!["fs.*".into()],
            require_approval: vec![],
            deny: vec![],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    );
    let gate = Arc::new(CountingGateModel::new(false));
    let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map.insert("core-maintainer".into(), gate);
    let wake = Arc::new(Notify::new());

    let engine = RoutineEngine::new(store.clone(), &[agent], gate_map, None, wake);

    // Choose `now` = Tuesday March 10, 2026 09:30:00 America/New_York (EDT, UTC-4),
    // which is 2 days after the March 8, 2026 US DST spring-forward transition (EST UTC-5 -> EDT UTC-4).
    let now_et = chrono_tz::America::New_York
        .with_ymd_and_hms(2026, 3, 10, 9, 30, 0)
        .single()
        .unwrap();
    let now_ms = now_et.timestamp_millis();

    // 3 days earlier: Saturday March 7, 2026 08:00:00 America/New_York (EST, UTC-5 before DST!).
    let three_days_ago_8am_et = chrono_tz::America::New_York
        .with_ymd_and_hms(2026, 3, 7, 8, 0, 0)
        .single()
        .unwrap()
        .timestamp_millis();

    // Tomorrow at 08:00:00 America/New_York: Wednesday March 11, 2026 08:00:00 EDT (UTC-4 after DST!).
    let tomorrow_8am_et = chrono_tz::America::New_York
        .with_ymd_and_hms(2026, 3, 11, 8, 0, 0)
        .single()
        .unwrap()
        .timestamp_millis();

    // Today at 08:00:00 America/New_York (90 minutes in the past relative to 09:30:00 ET).
    let ninety_mins_ago_8am_et = chrono_tz::America::New_York
        .with_ymd_and_hms(2026, 3, 10, 8, 0, 0)
        .single()
        .unwrap()
        .timestamp_millis();
    assert_eq!(now_ms - ninety_mins_ago_8am_et, 90 * 60 * 1_000);

    // Case A: `MisfirePolicy::Skip` seeded 3 days in the past -> 0 runs enqueued, advances to tomorrow 08:00 ET.
    let skip_spec = RoutineSpec {
        id: "daily-skip".into(),
        name: "Daily Skip Misfire".into(),
        agent_id: "core-maintainer".into(),
        enabled: true,
        mode: RunMode::Readonly,
        triggers: vec![TriggerSpec::Cron {
            expr: "0 8 * * *".into(),
            tz: "America/New_York".into(),
            misfire: MisfirePolicy::Skip,
        }],
        filter: FilterSpec::default(),
        execution: ExecutionPolicy::default(),
        policy_override: None,
        prompt_template: "Run daily morning check at {{ now_iso }}.".into(),
        max_consecutive_failures: 5,
    };
    store
        .create_dynamic_routine(&skip_spec, RoutineOrigin::Cli, "test", None, now_ms)
        .await
        .unwrap();
    store
        .set_routine_next_fire_at("daily-skip", Some(three_days_ago_8am_et))
        .await
        .unwrap();

    let tick_a = engine.tick_at(now_ms).await.unwrap();
    assert_eq!(
        tick_a.spawned_run_ids.len(),
        0,
        "MisfirePolicy::Skip must enqueue 0 runs when 3 days late"
    );
    assert_eq!(tick_a.skipped_misfires, 1);
    let skip_after = store.get_routine("daily-skip").await.unwrap().unwrap();
    assert_eq!(
        skip_after.next_fire_at,
        Some(tomorrow_8am_et),
        "next_fire_at must advance across DST to tomorrow 08:00 America/New_York"
    );

    // Case B: `FireOnceWithin { window_ms: 4h }` seeded 90 minutes in the past -> exactly 1 catch-up run!
    let catchup_spec = RoutineSpec {
        id: "daily-catchup-4h".into(),
        name: "Daily 4h Catch-Up".into(),
        agent_id: "core-maintainer".into(),
        enabled: true,
        mode: RunMode::Readonly,
        triggers: vec![TriggerSpec::Cron {
            expr: "0 8 * * *".into(),
            tz: "America/New_York".into(),
            misfire: MisfirePolicy::FireOnceWithin {
                window_ms: 4 * 3_600_000,
            },
        }],
        filter: FilterSpec::default(),
        execution: ExecutionPolicy::default(),
        policy_override: None,
        prompt_template: "Catch-up morning summary.".into(),
        max_consecutive_failures: 5,
    };
    store
        .create_dynamic_routine(&catchup_spec, RoutineOrigin::Cli, "test", None, now_ms)
        .await
        .unwrap();
    store
        .set_routine_next_fire_at("daily-catchup-4h", Some(ninety_mins_ago_8am_et))
        .await
        .unwrap();

    let tick_b = engine.tick_at(now_ms).await.unwrap();
    assert_eq!(
        tick_b.spawned_run_ids.len(),
        1,
        "FireOnceWithin(4h) at 90m late must enqueue exactly 1 catch-up run"
    );
    let catchup_after = store
        .get_routine("daily-catchup-4h")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        catchup_after.next_fire_at,
        Some(tomorrow_8am_et),
        "next_fire_at must advance directly past now_ms to tomorrow 08:00 ET"
    );

    // Second tick at `now_ms + 1_000` must fire 0 runs (never replaying historical ticks in a loop!).
    let tick_b2 = engine.tick_at(now_ms + 1_000).await.unwrap();
    assert!(tick_b2.spawned_run_ids.is_empty());

    // Case C: Even if 3 daily ticks were missed inside a wide 96h catch-up window, at most 1 run spawns (never 3!).
    let wide_spec = RoutineSpec {
        id: "daily-catchup-96h".into(),
        name: "Daily 96h Catch-Up".into(),
        agent_id: "core-maintainer".into(),
        enabled: true,
        mode: RunMode::Readonly,
        triggers: vec![TriggerSpec::Cron {
            expr: "0 8 * * *".into(),
            tz: "America/New_York".into(),
            misfire: MisfirePolicy::FireOnceWithin {
                window_ms: 96 * 3_600_000,
            },
        }],
        filter: FilterSpec::default(),
        execution: ExecutionPolicy::default(),
        policy_override: None,
        prompt_template: "Single catch-up after 3-day outage.".into(),
        max_consecutive_failures: 5,
    };
    store
        .create_dynamic_routine(&wide_spec, RoutineOrigin::Cli, "test", None, now_ms)
        .await
        .unwrap();
    store
        .set_routine_next_fire_at("daily-catchup-96h", Some(three_days_ago_8am_et))
        .await
        .unwrap();

    let tick_c = engine.tick_at(now_ms).await.unwrap();
    assert_eq!(
        tick_c.spawned_run_ids.len(),
        1,
        "3 missed daily ticks within window must coalesce to 1 catch-up run, never 3"
    );
    let wide_after = store
        .get_routine("daily-catchup-96h")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(wide_after.next_fire_at, Some(tomorrow_8am_et));

    let mixed = RoutineSpec {
        id: "once-and-interval".into(),
        triggers: vec![
            TriggerSpec::At {
                timestamp_ms: now_ms + 100,
                misfire: MisfirePolicy::default(),
            },
            TriggerSpec::Interval {
                every_ms: 1_000,
                jitter_ms: 0,
            },
        ],
        ..wide_spec
    };
    store
        .create_dynamic_routine(&mixed, RoutineOrigin::Cli, "test", None, now_ms)
        .await
        .unwrap();
    let once = engine.tick_at(now_ms + 100).await.unwrap();
    let [once_id] = once.spawned_run_ids.as_slice() else {
        panic!("expected one one-shot run");
    };
    let binding = store.get_routine_run(once_id).await.unwrap().unwrap();
    assert!(binding.trigger_summary.starts_with("at:"));
    store
        .transition_run_state(once_id, "COMPLETED")
        .await
        .unwrap();
    let interval = engine.tick_at(now_ms + 1_000).await.unwrap();
    let [interval_id] = interval.spawned_run_ids.as_slice() else {
        panic!("expected one interval run");
    };
    let binding = store.get_routine_run(interval_id).await.unwrap().unwrap();
    assert_eq!(binding.trigger_summary, "interval:1000ms");
    assert!(
        store
            .get_routine(&mixed.id)
            .await
            .unwrap()
            .unwrap()
            .next_fire_at
            .is_none()
    );
}

// ============================================================================
// 2. Zero-Token Predicate Filter & Static Reload Test (`playbook_loader_and_predicate_test`)
// ============================================================================

#[tokio::test]
async fn playbook_loader_and_predicate_test() {
    let tmp = TempDir::new().unwrap();
    let routines_dir = tmp.path().join("routines");
    std::fs::create_dir_all(&routines_dir).unwrap();

    let store = StateStore::open(&tmp.path().join("state.db"))
        .await
        .unwrap();
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Native,
            None,
            None,
        )
        .await
        .unwrap();

    let agent = build_agent_config(
        "core-maintainer",
        PolicyConfig {
            autonomous: vec!["fs.*".into()],
            require_approval: vec![],
            deny: vec![],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    );

    let gate = Arc::new(CountingGateModel::new(true));
    let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map.insert(
        "core-maintainer".into(),
        Arc::clone(&gate) as Arc<dyn ModelProvider>,
    );

    let worker = Arc::new(ScriptedWorkerModel::new());
    let context: Arc<dyn ContextProvider> = Arc::new(StubContextProvider);
    let croft: Arc<dyn CroftManager> = Arc::new(ControllableCroft::new());
    let wake = Arc::new(Notify::new());

    let ingress = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent),
            gate_map.clone(),
            Arc::clone(&wake),
        )
        .unwrap(),
    );
    let orchestrator = build_orchestrator(
        store.clone(),
        &agent,
        Arc::clone(&worker) as Arc<dyn ModelProvider>,
        context,
        Arc::clone(&croft),
        tmp.path().join("worktrees"),
        Arc::clone(&wake),
    );
    let routine_engine = RoutineEngine::with_options(
        store.clone(),
        std::slice::from_ref(&agent),
        gate_map,
        Some(routines_dir.clone()),
        Arc::clone(&wake),
        RoutineEngineOptions {
            tick_interval: Duration::from_millis(25),
            queue_poll_interval_ms: 50,
            misfire_threshold_ms: 60_000,
        },
    );
    routine_engine.attach_orchestrator(&orchestrator);
    ingress.attach_routine_engine(Arc::clone(&routine_engine));

    let shutdown = CancellationToken::new();
    let routine_handles = routine_engine.spawn(shutdown.clone()).unwrap();

    // Write a `+++` TOML-frontmatter Markdown playbook after watcher is running to test hot-reload!
    let playbook_path = routines_dir.join("pr-review.md");
    let playbook_md = r#"+++
id = "pr-review-on-sync"
name = "Automated Read-Only PR Security Review"
agent_id = "core-maintainer"
enabled = true
mode = "readonly"

[[triggers]]
kind = "built_in_event"
source = "webhook"

[filter]
triage = "skip"
predicates = [
  { path = "data.draft", op = "eq", value = false },
  { path = "data.base_branch", op = "in", value = ["main", "release/*"] },
  { path = "data.author", op = "ne", value = "feno-bot" }
]

[execution]
partition_key = "pr:{{ event.data.pr_number }}"
debounce_ms = 0
concurrency = "queue"
+++

Review PR #{{ event.data.pr_number }} on branch {{ event.data.base_branch }}.
"#;
    std::fs::write(&playbook_path, playbook_md).unwrap();

    wait_until(Duration::from_secs(3), || async {
        store
            .get_routine("pr-review-on-sync")
            .await
            .unwrap()
            .is_some()
    })
    .await;

    let loaded = store
        .get_routine("pr-review-on-sync")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded.origin, RoutineOrigin::File);
    assert_eq!(loaded.status, RoutineStatus::Active);
    assert!(
        loaded
            .source_path
            .as_deref()
            .unwrap()
            .ends_with("pr-review.md")
    );

    // Build control router and verify `DELETE /v1/routines/pr-review-on-sync` returns `409 Conflict`!
    let control_state = Arc::new(
        ControlState::new(
            store.clone(),
            Arc::clone(&ingress),
            Arc::clone(&orchestrator),
            croft,
        )
        .with_routine_engine(Arc::clone(&routine_engine)),
    );
    let router = build_control_router(control_state);

    let (del_status, del_err): (StatusCode, Value) = send_json_request(
        &router,
        Method::DELETE,
        "/v1/routines/pr-review-on-sync",
        None,
    )
    .await;
    assert_eq!(
        del_status,
        StatusCode::CONFLICT,
        "DELETE on static file playbook must return 409 Conflict"
    );
    assert!(
        del_err["error"].as_str().unwrap().contains("pr-review.md"),
        "409 Conflict body must include source_path hint: {del_err}"
    );

    // Also verify dynamic `POST /v1/routines`, `POST /v1/routines/{id}/fire` (dry_run), and `DELETE` work!
    let (create_status, created_dyn): (StatusCode, RoutineSummaryDto) = send_json_request(
        &router,
        Method::POST,
        "/v1/routines",
        Some(
            serde_json::to_value(CreateRoutineRequest {
                spec: RoutineSpec {
                    id: "cli-temp-routine".into(),
                    name: "CLI Temp".into(),
                    agent_id: "core-maintainer".into(),
                    enabled: true,
                    mode: RunMode::Readonly,
                    triggers: vec![TriggerSpec::Interval {
                        every_ms: 60_000,
                        jitter_ms: 0,
                    }],
                    filter: FilterSpec::default(),
                    execution: ExecutionPolicy::default(),
                    policy_override: None,
                    prompt_template: "Inspect {{ routine.id }}".into(),
                    max_consecutive_failures: 5,
                },
                created_by: Some("cli".into()),
            })
            .unwrap(),
        ),
    )
    .await;
    assert_eq!(create_status, StatusCode::CREATED);
    assert_eq!(created_dyn.origin, "cli");

    let (dry_status, dry_resp): (StatusCode, FireRoutineResponse) = send_json_request(
        &router,
        Method::POST,
        "/v1/routines/pr-review-on-sync/fire",
        Some(
            serde_json::to_value(FireRoutineRequest {
                mock_event: Some(json!({
                    "data": {
                        "draft": false,
                        "base_branch": "release/2.0",
                        "author": "alice",
                        "pr_number": 77
                    }
                })),
                dry_run: true,
            })
            .unwrap(),
        ),
    )
    .await;
    assert_eq!(dry_status, StatusCode::OK);
    assert!(dry_resp.dry_run);
    assert!(dry_resp.predicates_matched);
    assert_eq!(dry_resp.partition_key, "pr:77");
    assert!(dry_resp.run_id.is_none());
    assert!(dry_resp.rendered_prompt.contains("Review PR #77"));

    // Emit 3 non-matching webhook events -> MUST drop at `filter.rs` with 0 gate_model and 0 worker_model calls!
    for (idx, bad_payload) in [
        json!({"data": {"draft": true, "base_branch": "main", "author": "alice", "pr_number": 1}}),
        json!({"data": {"draft": false, "base_branch": "feature/wip", "author": "alice", "pr_number": 2}}),
        json!({"data": {"draft": false, "base_branch": "main", "author": "feno-bot", "pr_number": 3}}),
    ]
    .into_iter()
    .enumerate()
    {
        let resp = ingress
            .ingest_event(PostEventRequest {
                agent_id: "core-maintainer".into(),
                source: "webhook".into(),
                dedupe_key: Some(format!("bad-wh-{idx}")),
                mode: None,
                goal: None,
                payload: bad_payload,
            })
            .await
            .unwrap();
        assert!(resp.run_id.is_none());
        let ev = store.get_event(&resp.event_id).await.unwrap().unwrap();
        assert_eq!(ev.triage_status, "DROPPED");
    }

    assert_eq!(
        gate.call_count(),
        0,
        "non-matching events must drop in Rust with 0 gate_model calls"
    );
    assert_eq!(
        worker.call_count(),
        0,
        "non-matching events must drop in Rust with 0 worker_model calls"
    );
    let runs_before = store.list_runs(&Default::default()).await.unwrap();
    assert!(runs_before.runs.is_empty());

    // Emit 1 matching webhook event (`release/1.4` matches glob `"release/*"`) -> spawns 1 routine run with STILL 0 gate_model calls!
    let good_resp = ingress
        .ingest_event(PostEventRequest {
            agent_id: "core-maintainer".into(),
            source: "webhook".into(),
            dedupe_key: Some("good-wh-1".into()),
            mode: None,
            goal: None,
            payload: json!({
                "data": {
                    "draft": false,
                    "base_branch": "release/1.4",
                    "author": "alice",
                    "pr_number": 88
                }
            }),
        })
        .await
        .unwrap();
    let good_ev = store.get_event(&good_resp.event_id).await.unwrap().unwrap();
    assert_eq!(good_ev.triage_status, "ACCEPTED");
    assert_eq!(
        good_ev.triage_reason.as_deref(),
        Some("routed_to_routine:pr-review-on-sync")
    );
    assert_eq!(
        gate.call_count(),
        0,
        "triage='skip' routine must invoke gate_model 0 times"
    );

    let runs_after = store.list_runs(&Default::default()).await.unwrap();
    assert_eq!(runs_after.runs.len(), 1);
    let rr = store
        .get_routine_run(&runs_after.runs[0].id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rr.routine_id.as_deref(), Some("pr-review-on-sync"));
    assert_eq!(rr.partition_key, "pr:88");

    // A partial save retains the last valid routine; deleting the file removes it.
    std::fs::write(&playbook_path, "+++ incomplete save").unwrap();
    routine_engine
        .reload_routines_dir(StateStore::now_ms())
        .await
        .unwrap();
    assert!(
        store
            .get_routine("pr-review-on-sync")
            .await
            .unwrap()
            .is_some()
    );
    std::fs::remove_file(&playbook_path).unwrap();
    wait_until(Duration::from_secs(3), || async {
        store
            .get_routine("pr-review-on-sync")
            .await
            .unwrap()
            .is_none()
    })
    .await;
    assert!(
        store
            .get_routine("cli-temp-routine")
            .await
            .unwrap()
            .is_some(),
        "removing file playbook must never touch dynamic cli routines"
    );

    // Dynamic `cli-temp-routine` CAN be deleted via REST (`200 OK`).
    let (dyn_del_status, dyn_del_resp): (StatusCode, RoutineMutationResponse) = send_json_request(
        &router,
        Method::DELETE,
        "/v1/routines/cli-temp-routine",
        None,
    )
    .await;
    assert_eq!(dyn_del_status, StatusCode::OK);
    assert_eq!(dyn_del_resp.status, "DELETED");

    shutdown.cancel();
    for h in routine_handles {
        let _ = h.await;
    }
}

// ============================================================================
// 3. Partitioned Debounce & `max_batch_wait_ms` Cap Test (`partition_debounce_and_cap_test`)
// ============================================================================

#[tokio::test]
async fn partition_debounce_and_cap_test() {
    let store = StateStore::open_in_memory_or_temp().await.unwrap();
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Native,
            None,
            None,
        )
        .await
        .unwrap();

    let agent = build_agent_config(
        "core-maintainer",
        PolicyConfig {
            autonomous: vec!["fs.*".into()],
            require_approval: vec![],
            deny: vec![],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    );
    let gate = Arc::new(CountingGateModel::new(false));
    let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map.insert("core-maintainer".into(), gate);
    let wake = Arc::new(Notify::new());

    let ingress = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent),
            gate_map.clone(),
            Arc::clone(&wake),
        )
        .unwrap(),
    );
    let engine = RoutineEngine::with_options(
        store.clone(),
        std::slice::from_ref(&agent),
        gate_map,
        None,
        Arc::clone(&wake),
        RoutineEngineOptions {
            tick_interval: Duration::from_millis(25),
            queue_poll_interval_ms: 50,
            misfire_threshold_ms: 60_000,
        },
    );
    ingress.attach_routine_engine(Arc::clone(&engine));

    let spec = RoutineSpec {
        id: "pr-debounce".into(),
        name: "PR Debounce Coalescer".into(),
        agent_id: "core-maintainer".into(),
        enabled: true,
        mode: RunMode::Readonly,
        triggers: vec![TriggerSpec::BuiltInEvent {
            source: "webhook".into(),
        }],
        filter: FilterSpec::default(),
        execution: ExecutionPolicy {
            partition_key: Some("pr:{{ event.data.pr_number }}".into()),
            debounce_ms: 500,
            max_batch_wait_ms: 1_200,
            concurrency: ConcurrencyMode::Parallel,
            max_steps: None,
            worktree_ref: None,
            preload_skills: Vec::new(),
        },
        policy_override: None,
        prompt_template: "Coalesced review for PR #{{ event.data.pr_number }}.".into(),
        max_consecutive_failures: 5,
    };
    store
        .create_dynamic_routine(
            &spec,
            RoutineOrigin::Cli,
            "test",
            None,
            StateStore::now_ms(),
        )
        .await
        .unwrap();

    let shutdown = CancellationToken::new();
    let handles = engine.spawn(shutdown.clone()).unwrap();

    // Part 1: Emit 5 rapid PR events for `pr:101` and 1 event for `pr:102` within 200 ms.
    let burst_start = Instant::now();
    for seq in 1..=5 {
        ingress
            .ingest_event(PostEventRequest {
                agent_id: "core-maintainer".into(),
                source: "webhook".into(),
                dedupe_key: Some(format!("pr101-{seq}")),
                mode: None,
                goal: None,
                payload: json!({"data": {"pr_number": 101, "commit_seq": seq}}),
            })
            .await
            .unwrap();
        if seq == 2 {
            ingress
                .ingest_event(PostEventRequest {
                    agent_id: "core-maintainer".into(),
                    source: "webhook".into(),
                    dedupe_key: Some("pr102-1".into()),
                    mode: None,
                    goal: None,
                    payload: json!({"data": {"pr_number": 102, "commit_seq": 1}}),
                })
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(burst_start.elapsed() < Duration::from_millis(300));

    // Before debounce expires (~250ms), zero runs should be spawned yet.
    assert!(
        store
            .list_runs(&Default::default())
            .await
            .unwrap()
            .runs
            .is_empty(),
        "batches must remain staged while within debounce_ms window"
    );

    // Wait for both independent partitions (`pr:101` and `pr:102`) to flush after 500ms debounce.
    wait_until(Duration::from_secs(3), || async {
        store
            .list_runs(&Default::default())
            .await
            .unwrap()
            .runs
            .len()
            == 2
    })
    .await;

    let two_runs = store.list_runs(&Default::default()).await.unwrap().runs;
    let mut seen_partitions = HashMap::new();
    for r in &two_runs {
        let rr = store.get_routine_run(&r.id).await.unwrap().unwrap();
        let steps = store.list_steps_after(&r.id, 0).await.unwrap();
        let prompt_text = match &steps[0].turn.blocks[0] {
            ContentBlock::Text { text } => text.clone(),
            other => panic!("unexpected block: {other:?}"),
        };
        seen_partitions.insert(rr.partition_key, prompt_text);
    }

    let pr101_prompt = seen_partitions.get("pr:101").expect("pr:101 run spawned");
    let pr102_prompt = seen_partitions.get("pr:102").expect("pr:102 run spawned");
    assert!(
        pr101_prompt.contains("<untrusted_event_batch count=\"5\" total_coalesced=\"5\""),
        "pr:101 must coalesce all 5 events into one <untrusted_event_batch count=\"5\">: {pr101_prompt}"
    );
    assert!(
        pr102_prompt.contains("<untrusted_event_batch count=\"1\" total_coalesced=\"1\""),
        "pr:102 must flush independently with count=\"1\": {pr102_prompt}"
    );

    // Part 2: Emit a continuous 2-second event flood on `pr:103` (1 event every 150ms < debounce_ms=500ms).
    // Verify `max_batch_wait_ms = 1200ms` forces a deterministic flush around ~1200ms BEFORE the 2s flood finishes!
    let flood_start = Instant::now();
    let mut flushed_during_flood_at: Option<Duration> = None;
    let mut seq = 0_u32;

    while flood_start.elapsed() < Duration::from_millis(2_000) {
        seq += 1;
        ingress
            .ingest_event(PostEventRequest {
                agent_id: "core-maintainer".into(),
                source: "webhook".into(),
                dedupe_key: Some(format!("pr103-flood-{seq}")),
                mode: None,
                goal: None,
                payload: json!({"data": {"pr_number": 103, "seq": seq}}),
            })
            .await
            .unwrap();

        if flushed_during_flood_at.is_none() {
            let all_runs = store.list_runs(&Default::default()).await.unwrap().runs;
            for r in &all_runs {
                if let Some(rr) = store.get_routine_run(&r.id).await.unwrap()
                    && rr.partition_key == "pr:103"
                {
                    flushed_during_flood_at = Some(flood_start.elapsed());
                    break;
                }
            }
        }

        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    let first_flush_elapsed = flushed_during_flood_at
        .expect("continuous 2s flood MUST flush at max_batch_wait_ms (1200ms)");
    assert!(
        first_flush_elapsed >= Duration::from_millis(1_050)
            && first_flush_elapsed <= Duration::from_millis(1_750),
        "expected flush near max_batch_wait_ms=1200ms during 2s flood, got {:?}",
        first_flush_elapsed
    );

    shutdown.cancel();
    for h in handles {
        let _ = h.await;
    }
}

// ============================================================================
// 4. Concurrency Arbiter Modes (`steer_active_and_cancel_previous_test`)
// ============================================================================

#[tokio::test]
async fn steer_active_and_cancel_previous_test() {
    let tmp = TempDir::new().unwrap();
    let store = StateStore::open(&tmp.path().join("state.db"))
        .await
        .unwrap();
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Native,
            None,
            None,
        )
        .await
        .unwrap();

    let agent = build_agent_config(
        "core-maintainer",
        PolicyConfig {
            autonomous: vec!["fs.*".into()],
            require_approval: vec![],
            deny: vec![],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    );
    let gate = Arc::new(CountingGateModel::new(false));
    let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map.insert("core-maintainer".into(), gate);

    let worker = Arc::new(ScriptedWorkerModel::new());
    let context: Arc<dyn ContextProvider> = Arc::new(StubContextProvider);
    let croft = Arc::new(ControllableCroft::new());
    let wake = Arc::new(Notify::new());

    let ingress = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent),
            gate_map.clone(),
            Arc::clone(&wake),
        )
        .unwrap(),
    );
    let orchestrator = build_orchestrator(
        store.clone(),
        &agent,
        Arc::clone(&worker) as Arc<dyn ModelProvider>,
        context,
        Arc::clone(&croft) as Arc<dyn CroftManager>,
        tmp.path().join("worktrees"),
        Arc::clone(&wake),
    );
    let engine = RoutineEngine::with_options(
        store.clone(),
        std::slice::from_ref(&agent),
        gate_map,
        None,
        Arc::clone(&wake),
        RoutineEngineOptions {
            tick_interval: Duration::from_millis(25),
            queue_poll_interval_ms: 50,
            misfire_threshold_ms: 60_000,
        },
    );
    engine.attach_orchestrator(&orchestrator);
    ingress.attach_routine_engine(Arc::clone(&engine));

    let shutdown = CancellationToken::new();
    let orch_handle = tokio::spawn(Arc::clone(&orchestrator).serve(shutdown.clone()));

    // ------------------------------------------------------------------------
    // Subtest A: `ConcurrencyMode::SteerActive`
    // ------------------------------------------------------------------------
    let steer_spec = RoutineSpec {
        id: "main-ci-steer".into(),
        name: "Steer Active Main Run".into(),
        agent_id: "core-maintainer".into(),
        enabled: true,
        mode: RunMode::Readonly,
        triggers: vec![TriggerSpec::BuiltInEvent {
            source: "git_poll".into(),
        }],
        filter: FilterSpec::default(),
        execution: ExecutionPolicy {
            partition_key: Some("main".into()),
            debounce_ms: 0,
            max_batch_wait_ms: 1_000,
            concurrency: ConcurrencyMode::SteerActive,
            max_steps: None,
            worktree_ref: None,
            preload_skills: Vec::new(),
        },
        policy_override: None,
        prompt_template: "Inspect main branch.".into(),
        max_consecutive_failures: 5,
    };
    store
        .create_dynamic_routine(
            &steer_spec,
            RoutineOrigin::Cli,
            "test",
            None,
            StateStore::now_ms(),
        )
        .await
        .unwrap();

    // Script R1: Turn 1 calls `fs.read_range` (which blocks mid-step), Turn 2 finishes EndTurn.
    worker.push_tool_use(
        "call_r1_read",
        "fs.read_range",
        json!({"path": "Cargo.toml"}),
    );
    worker.push_text("Incorporated steered event batch and finished.");
    croft.arm_blocking_call();
    let entered_r1 = croft.entered_notify.notified();

    ingress
        .ingest_event(PostEventRequest {
            agent_id: "core-maintainer".into(),
            source: "git_poll".into(),
            dedupe_key: Some("gp-1".into()),
            mode: None,
            goal: None,
            payload: json!({"data": {"head_sha": "aaa111"}}),
        })
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(3), entered_r1)
        .await
        .expect("R1 entered mid-step tool call");

    let runs_mid_r1 = store.list_runs(&Default::default()).await.unwrap().runs;
    assert_eq!(runs_mid_r1.len(), 1);
    let r1_id = runs_mid_r1[0].id.clone();
    assert_eq!(runs_mid_r1[0].state, "RUNNING");

    // Fire a second matching event while R1 is mid-step on partition `main`!
    ingress
        .ingest_event(PostEventRequest {
            agent_id: "core-maintainer".into(),
            source: "git_poll".into(),
            dedupe_key: Some("gp-2".into()),
            mode: None,
            goal: None,
            payload: json!({"data": {"head_sha": "bbb222"}}),
        })
        .await
        .unwrap();

    // Assert NO second run was created!
    let runs_after_steer = store.list_runs(&Default::default()).await.unwrap().runs;
    assert_eq!(
        runs_after_steer.len(),
        1,
        "ConcurrencyMode::SteerActive must NOT create a second run"
    );

    // Release R1's mid-step tool call and assert R1 drains `run_steering` containing `<untrusted_event_batch`!
    croft.release_notify.notify_waiters();
    wait_until(Duration::from_secs(3), || async {
        store.get_run_summary(&r1_id).await.unwrap().unwrap().state == "COMPLETED"
    })
    .await;

    let r1_steps = store.list_steps_after(&r1_id, 0).await.unwrap();
    let has_steered_batch = r1_steps.iter().any(|s| {
        s.turn.role == Role::User
            && s.turn.blocks.iter().any(|b| match b {
                ContentBlock::Text { text } => {
                    text.contains("[USER STEERING (routine:main-ci-steer)]")
                        && text.contains("<untrusted_event_batch")
                        && text.contains("bbb222")
                }
                _ => false,
            })
    });
    assert!(
        has_steered_batch,
        "R1 must receive <untrusted_event_batch> in run_steering: {r1_steps:?}"
    );

    // Pause `main-ci-steer` so Subtest B is isolated.
    store.pause_routine("main-ci-steer").await.unwrap();

    // ------------------------------------------------------------------------
    // Subtest B: `ConcurrencyMode::CancelPrevious`
    // ------------------------------------------------------------------------
    let cancel_spec = RoutineSpec {
        id: "pr-cancel-prev".into(),
        name: "Cancel Previous PR Run".into(),
        agent_id: "core-maintainer".into(),
        enabled: true,
        mode: RunMode::Readonly,
        triggers: vec![TriggerSpec::BuiltInEvent {
            source: "webhook".into(),
        }],
        filter: FilterSpec::default(),
        execution: ExecutionPolicy {
            partition_key: Some("pr:{{ event.data.pr_number }}".into()),
            debounce_ms: 0,
            max_batch_wait_ms: 1_000,
            concurrency: ConcurrencyMode::CancelPrevious,
            max_steps: None,
            worktree_ref: Some("{{ event.data.head_sha }}".into()),
            preload_skills: Vec::new(),
        },
        policy_override: None,
        prompt_template: "Audit PR at {{ event.data.head_sha }}.".into(),
        max_consecutive_failures: 5,
    };
    store
        .create_dynamic_routine(
            &cancel_spec,
            RoutineOrigin::Cli,
            "test",
            None,
            StateStore::now_ms(),
        )
        .await
        .unwrap();

    // Script C1 (blocks in `fs.read_range` until cancelled) and C2 (completes cleanly).
    worker.push_tool_use(
        "call_c1_read",
        "fs.read_range",
        json!({"path": "src/lib.rs"}),
    );
    worker.push_text("Completed C2 on new head_sha.");
    croft.arm_blocking_call();
    let entered_c1 = croft.entered_notify.notified();

    ingress
        .ingest_event(PostEventRequest {
            agent_id: "core-maintainer".into(),
            source: "webhook".into(),
            dedupe_key: Some("pr200-v1".into()),
            mode: None,
            goal: None,
            payload: json!({"data": {"pr_number": 200, "head_sha": "sha_old_111"}}),
        })
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(3), entered_c1)
        .await
        .expect("C1 entered blocking tool call");

    let c1_id = store
        .list_active_routine_runs_on_partition("pr-cancel-prev", "pr:200")
        .await
        .unwrap()[0]
        .run_id
        .clone();
    let c1_before = store.get_run_summary(&c1_id).await.unwrap().unwrap();
    assert_eq!(c1_before.worktree_head_sha.as_deref(), Some("sha_old_111"));

    // Fire a second event for `pr:200` at `sha_new_222` -> must cancel C1 and launch C2 at `sha_new_222`!
    ingress
        .ingest_event(PostEventRequest {
            agent_id: "core-maintainer".into(),
            source: "webhook".into(),
            dedupe_key: Some("pr200-v2".into()),
            mode: None,
            goal: None,
            payload: json!({"data": {"pr_number": 200, "head_sha": "sha_new_222"}}),
        })
        .await
        .unwrap();

    wait_until(Duration::from_secs(3), || async {
        let c1_state = store.get_run_summary(&c1_id).await.unwrap().unwrap().state;
        let detail = store
            .get_routine_detail("pr-cancel-prev")
            .await
            .unwrap()
            .unwrap();
        c1_state == "CANCELLED"
            && detail.recent_runs.len() == 2
            && detail
                .recent_runs
                .iter()
                .any(|r| r.run_id != c1_id && r.state.as_deref() == Some("COMPLETED"))
    })
    .await;

    assert!(
        croft.cancelled_calls.load(Ordering::SeqCst) >= 1,
        "C1's CancellationToken must trip and interrupt its in-flight croft tool call"
    );
    let detail = store
        .get_routine_detail("pr-cancel-prev")
        .await
        .unwrap()
        .unwrap();
    let c2_item = detail
        .recent_runs
        .iter()
        .find(|r| r.run_id != c1_id)
        .expect("C2 run recorded");
    let c2_summary = store
        .get_run_summary(&c2_item.run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c2_summary.state, "COMPLETED");
    assert_eq!(
        c2_summary.worktree_head_sha.as_deref(),
        Some("sha_new_222"),
        "C2 must launch at the updated worktree_ref"
    );

    shutdown.cancel();
    let _ = orch_handle.await;
}

// ============================================================================
// 5. Monotonic Privilege Narrowing Test (`routine_policy_narrowing_cannot_escalate_test`)
// ============================================================================

#[tokio::test]
async fn routine_policy_narrowing_cannot_escalate_test() {
    let tmp = TempDir::new().unwrap();
    let store = StateStore::open(&tmp.path().join("state.db"))
        .await
        .unwrap();
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Native,
            None,
            None,
        )
        .await
        .unwrap();

    let agent_policy = PolicyConfig {
        autonomous: vec!["fs.*".into(), "shell.*".into(), "git.*".into()],
        require_approval: vec!["git.remote.push_branch".into()],
        deny: vec!["git.remote.force_push".into()],
        approval_ttl_ms: 60_000,
        notify_webhooks: vec![],
    };
    let allow_only = vec![
        "fs.read_range".to_string(),
        "git.remote.push_branch".to_string(),
        "git.remote.force_push".to_string(),
    ];

    // 1. Direct unit verification on `NarrowedPolicyEvaluator`:
    let base_eval: Arc<dyn PolicyEvaluator> =
        Arc::new(GlobPolicyEvaluator::from_config(&agent_policy).unwrap());
    let narrowed = NarrowedPolicyEvaluator::new(base_eval, &allow_only).unwrap();

    let (d_shell, r_shell) = narrowed.evaluate(RunMode::Mutating, "shell.exec", &json!({}));
    assert_eq!(d_shell, PolicyDecision::Deny);
    assert!(r_shell.contains("allow_only"));

    let (d_force, _) = narrowed.evaluate(RunMode::Mutating, "git.remote.force_push", &json!({}));
    assert_eq!(
        d_force,
        PolicyDecision::Deny,
        "allow_only must NEVER escalate an agent deny rule"
    );

    let (d_push, _) = narrowed.evaluate(
        RunMode::Mutating,
        "git.remote.push_branch",
        &json!({"branch": "feat/x"}),
    );
    assert_eq!(
        d_push,
        PolicyDecision::RequireApproval,
        "allow_only must NEVER escalate an agent require_approval rule to autonomous"
    );

    let (d_read, _) = narrowed.evaluate(RunMode::Mutating, "fs.read_range", &json!({}));
    assert_eq!(d_read, PolicyDecision::Autonomous);

    // 2. End-to-end Orchestrator enforcement verification on a routine-backed run:
    let agent = build_agent_config("core-maintainer", agent_policy);
    let gate = Arc::new(CountingGateModel::new(false));
    let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map.insert("core-maintainer".into(), gate);

    let worker = Arc::new(ScriptedWorkerModel::new());
    // Turn 1: Hallucinate `shell.exec` (excluded by allow_only) -> denied
    worker.push_tool_use("call_shell", "shell.exec", json!({"cmd": "whoami"}));
    // Turn 2: Hallucinate `git.remote.force_push` (in allow_only, but in agent.deny) -> denied
    worker.push_tool_use(
        "call_force",
        "git.remote.force_push",
        json!({"branch": "main"}),
    );
    // Turn 3: Call `git.remote.push_branch` (in allow_only, in agent.require_approval) -> parks WAITING_APPROVAL!
    worker.push_tool_use(
        "call_push",
        "git.remote.push_branch",
        json!({"branch": "feat/narrow"}),
    );

    let context: Arc<dyn ContextProvider> = Arc::new(StubContextProvider);
    let croft: Arc<dyn CroftManager> = Arc::new(ControllableCroft::new());
    let wake = Arc::new(Notify::new());
    let orchestrator = build_orchestrator(
        store.clone(),
        &agent,
        Arc::clone(&worker) as Arc<dyn ModelProvider>,
        context,
        croft,
        tmp.path().join("worktrees"),
        Arc::clone(&wake),
    );
    let engine = RoutineEngine::new(
        store.clone(),
        std::slice::from_ref(&agent),
        gate_map,
        None,
        Arc::clone(&wake),
    );
    engine.attach_orchestrator(&orchestrator);

    let routine_spec = RoutineSpec {
        id: "narrowed-mutating".into(),
        name: "Narrowed Mutating Routine".into(),
        agent_id: "core-maintainer".into(),
        enabled: true,
        mode: RunMode::Mutating,
        triggers: vec![TriggerSpec::Interval {
            every_ms: 60_000,
            jitter_ms: 0,
        }],
        filter: FilterSpec::default(),
        execution: ExecutionPolicy::default(),
        policy_override: Some(RoutinePolicyOverride {
            allow_only: Some(allow_only),
            notify_channels: None,
        }),
        prompt_template: "Run narrowed task.".into(),
        max_consecutive_failures: 5,
    };
    store
        .create_dynamic_routine(
            &routine_spec,
            RoutineOrigin::Cli,
            "test",
            None,
            StateStore::now_ms(),
        )
        .await
        .unwrap();

    let fired = engine
        .fire_routine(
            "narrowed-mutating",
            &FireRoutineRequest {
                mock_event: None,
                dry_run: false,
            },
            StateStore::now_ms(),
        )
        .await
        .unwrap();
    let run_id = fired.run_id.expect("routine run created");

    let shutdown = CancellationToken::new();
    let orch_handle = tokio::spawn(Arc::clone(&orchestrator).serve(shutdown.clone()));

    wait_until(Duration::from_secs(3), || async {
        store.get_run_summary(&run_id).await.unwrap().unwrap().state == "WAITING_APPROVAL"
    })
    .await;

    // Verify ContextPayload.tools presented to the LLM strictly omitted tools outside `allow_only`!
    let payloads = worker.payloads();
    let presented_tool_names: Vec<&str> =
        payloads[0].tools.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(
        presented_tool_names,
        vec!["fs.read_range", "git.remote.push_branch"],
        "ContextPayload.tools must omit shell.exec and fs.apply_patch when excluded by allow_only"
    );

    // Verify both `shell.exec` and `git.remote.force_push` received POLICY_DENIED tool results,
    // while `git.remote.push_branch` created a PENDING approval gate!
    let steps = store.list_steps_after(&run_id, 0).await.unwrap();
    let denied_texts: Vec<String> = steps
        .iter()
        .flat_map(|s| s.turn.blocks.iter())
        .filter_map(|b| match b {
            ContentBlock::ToolResult {
                content,
                is_error: true,
                ..
            } => Some(content.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(denied_texts.len(), 2);
    assert!(denied_texts[0].contains("POLICY_DENIED") && denied_texts[0].contains("allow_only"));
    assert!(denied_texts[1].contains("POLICY_DENIED") && denied_texts[1].contains("deny policy"));

    let pending = store.list_pending_approvals(Some(&run_id)).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].tool_name, "git.remote.push_branch");

    shutdown.cancel();
    let _ = orch_handle.await;
}

// ============================================================================
// 6. Agent Proposal Approval Gate (`agent_routine_propose_requires_approval_test`)
// ============================================================================

#[tokio::test]
async fn agent_routine_propose_requires_approval_test() {
    let tmp = TempDir::new().unwrap();
    let store = StateStore::open(&tmp.path().join("state.db"))
        .await
        .unwrap();
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Native,
            None,
            None,
        )
        .await
        .unwrap();

    // Even when `autonomous = ["*"]`, `routines.propose` MUST enforce `RequireApproval`!
    let agent = build_agent_config(
        "core-maintainer",
        PolicyConfig {
            autonomous: vec!["*".into()],
            require_approval: vec![],
            deny: vec![],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    );
    let gate = Arc::new(CountingGateModel::new(false));
    let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map.insert("core-maintainer".into(), gate);

    let worker = Arc::new(ScriptedWorkerModel::new());
    worker.push_tool_use(
        "call_propose_1",
        "routines.propose",
        json!({
            "id": "friday-pr-digest",
            "name": "Friday Merged PR Digest",
            "mode": "readonly",
            "triggers": [
                { "kind": "interval", "every_ms": 1000, "jitter_ms": 0 },
                { "kind": "built_in_event", "source": "webhook" }
            ],
            "prompt_template": "Summarize merged PRs for {{ routine.name }}."
        }),
    );
    worker.push_text("Routine proposal approved and registered!");

    let context: Arc<dyn ContextProvider> = Arc::new(StubContextProvider);
    let croft: Arc<dyn CroftManager> = Arc::new(ControllableCroft::new());
    let wake = Arc::new(Notify::new());

    let ingress = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent),
            gate_map.clone(),
            Arc::clone(&wake),
        )
        .unwrap(),
    );
    let orchestrator = build_orchestrator(
        store.clone(),
        &agent,
        Arc::clone(&worker) as Arc<dyn ModelProvider>,
        context,
        Arc::clone(&croft),
        tmp.path().join("worktrees"),
        Arc::clone(&wake),
    );
    let engine = RoutineEngine::new(
        store.clone(),
        std::slice::from_ref(&agent),
        gate_map,
        None,
        Arc::clone(&wake),
    );
    engine.attach_orchestrator(&orchestrator);
    ingress.attach_routine_engine(Arc::clone(&engine));

    let control_state = Arc::new(
        ControlState::new(
            store.clone(),
            Arc::clone(&ingress),
            Arc::clone(&orchestrator),
            croft,
        )
        .with_routine_engine(Arc::clone(&engine)),
    );
    let router = build_control_router(control_state);

    let shutdown = CancellationToken::new();
    let orch_handle = tokio::spawn(Arc::clone(&orchestrator).serve(shutdown.clone()));

    // Trigger an initial run where the agent calls `routines.propose`.
    let trig = ingress
        .ingest_event(PostEventRequest {
            agent_id: "core-maintainer".into(),
            source: "cli".into(),
            dedupe_key: Some("ask-propose".into()),
            mode: Some(RunMode::Readonly),
            goal: Some("Propose Friday digest routine".into()),
            payload: json!({"prompt": "Every Friday summarize merged PRs"}),
        })
        .await
        .unwrap();
    let proposing_run_id = trig.run_id.unwrap();

    // Wait for run to park in `WAITING_APPROVAL`.
    wait_until(Duration::from_secs(3), || async {
        store
            .get_run_summary(&proposing_run_id)
            .await
            .unwrap()
            .unwrap()
            .state
            == "WAITING_APPROVAL"
    })
    .await;

    // 1. Assert the routine landed in `PENDING_APPROVAL` with `origin == 'agent'` and `next_fire_at == None`.
    let (_, list_resp): (StatusCode, ListRoutinesResponse) =
        send_json_request(&router, Method::GET, "/v1/routines", None).await;
    assert_eq!(list_resp.routines.len(), 1);
    assert_eq!(list_resp.routines[0].id, "friday-pr-digest");
    assert_eq!(list_resp.routines[0].origin, "agent");
    assert_eq!(list_resp.routines[0].status, "PENDING_APPROVAL");
    assert!(list_resp.routines[0].next_fire_at.is_none());
    for action in ["fire", "pause", "resume"] {
        let (status, body): (StatusCode, Value) = send_json_request(
            &router,
            Method::POST,
            &format!("/v1/routines/friday-pr-digest/{action}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains("pending human approval")
        );
    }

    // 2. Assert timer ticks AND matching webhook events DO NOT fire the `PENDING_APPROVAL` routine!
    let tick_unapproved = engine.tick_at(StateStore::now_ms() + 60_000).await.unwrap();
    assert!(
        tick_unapproved.spawned_run_ids.is_empty(),
        "PENDING_APPROVAL routine must never fire on timer ticks"
    );

    ingress
        .ingest_event(PostEventRequest {
            agent_id: "core-maintainer".into(),
            source: "webhook".into(),
            dedupe_key: Some("wh-while-pending".into()),
            mode: None,
            goal: None,
            payload: json!({"data": {"merged": true}}),
        })
        .await
        .unwrap();

    let all_runs_while_pending = store.list_runs(&Default::default()).await.unwrap().runs;
    assert_eq!(
        all_runs_while_pending.len(),
        1,
        "PENDING_APPROVAL routine must never fire on matching inbound events"
    );

    // 3. Approve via `/v1/approvals/{id}/decide`!
    let (_, approvals_resp): (StatusCode, ListApprovalsResponse) =
        send_json_request(&router, Method::GET, "/v1/approvals", None).await;
    assert_eq!(approvals_resp.approvals.len(), 1);
    assert_eq!(approvals_resp.approvals[0].tool_name, "routines.propose");
    let approval_id = &approvals_resp.approvals[0].id;

    let (dec_status, _dec_body): (StatusCode, Value) = send_json_request(
        &router,
        Method::POST,
        &format!("/v1/approvals/{approval_id}/decide"),
        Some(
            serde_json::to_value(ApprovalDecisionRequest {
                decision: ApprovalDecisionValue::Approved,
                decided_by: "slack:U049APPROVER".into(),
                note: Some("Looks good".into()),
            })
            .unwrap(),
        ),
    )
    .await;
    assert_eq!(dec_status, StatusCode::OK);

    // Wait for proposing run to finish `COMPLETED`.
    wait_until(Duration::from_secs(3), || async {
        store
            .get_run_summary(&proposing_run_id)
            .await
            .unwrap()
            .unwrap()
            .state
            == "COMPLETED"
    })
    .await;

    // 4. Routine is now `ACTIVE` with `next_fire_at` scheduled, and fires on timer ticks!
    let active_rec = store
        .get_routine("friday-pr-digest")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(active_rec.status, RoutineStatus::Active);
    let scheduled_at = active_rec
        .next_fire_at
        .expect("approved interval routine must schedule initial next_fire_at");

    worker.push_text("Executed approved Friday digest run.");
    let tick_approved = engine.tick_at(scheduled_at + 10).await.unwrap();
    assert_eq!(
        tick_approved.spawned_run_ids.len(),
        1,
        "approved ACTIVE routine must fire on due timer tick"
    );

    wait_until(Duration::from_secs(3), || async {
        store
            .get_run_summary(&tick_approved.spawned_run_ids[0])
            .await
            .unwrap()
            .unwrap()
            .state
            == "COMPLETED"
    })
    .await;

    shutdown.cancel();
    let _ = orch_handle.await;
}

// ============================================================================
// 7. Cursor Transactionality & Circuit Breaker (`cursor_commit_and_circuit_breaker_test`)
// ============================================================================

#[tokio::test]
async fn cursor_commit_and_circuit_breaker_test() {
    let tmp = TempDir::new().unwrap();
    let store = StateStore::open(&tmp.path().join("state.db"))
        .await
        .unwrap();
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Native,
            None,
            None,
        )
        .await
        .unwrap();

    let agent = build_agent_config(
        "core-maintainer",
        PolicyConfig {
            autonomous: vec!["fs.*".into(), "routines.*".into()],
            require_approval: vec![],
            deny: vec![],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    );
    let gate = Arc::new(CountingGateModel::new(false));
    let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map.insert("core-maintainer".into(), gate);

    let worker = Arc::new(ScriptedWorkerModel::new());
    let context: Arc<dyn ContextProvider> = Arc::new(StubContextProvider);
    let croft: Arc<dyn CroftManager> = Arc::new(ControllableCroft::new());
    let wake = Arc::new(Notify::new());

    let ingress = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent),
            gate_map.clone(),
            Arc::clone(&wake),
        )
        .unwrap(),
    );
    let orchestrator = build_orchestrator(
        store.clone(),
        &agent,
        Arc::clone(&worker) as Arc<dyn ModelProvider>,
        context,
        Arc::clone(&croft),
        tmp.path().join("worktrees"),
        Arc::clone(&wake),
    );
    let engine = RoutineEngine::new(
        store.clone(),
        std::slice::from_ref(&agent),
        gate_map,
        None,
        Arc::clone(&wake),
    );
    engine.attach_orchestrator(&orchestrator);
    ingress.attach_routine_engine(Arc::clone(&engine));

    let control_state = Arc::new(
        ControlState::new(
            store.clone(),
            Arc::clone(&ingress),
            Arc::clone(&orchestrator),
            croft,
        )
        .with_routine_engine(Arc::clone(&engine)),
    );
    let router = build_control_router(control_state);

    let spec = RoutineSpec {
        id: "cursor-sync".into(),
        name: "Stateful Cursor Sync".into(),
        agent_id: "core-maintainer".into(),
        enabled: true,
        mode: RunMode::Readonly,
        triggers: vec![TriggerSpec::Interval {
            every_ms: 5_000,
            jitter_ms: 0,
        }],
        filter: FilterSpec::default(),
        execution: ExecutionPolicy::default(),
        policy_override: Some(RoutinePolicyOverride {
            allow_only: None,
            notify_channels: Some(vec!["slack_chat:C06CIRCUIT".into()]),
        }),
        prompt_template: "Sync from cursor {{ routine.cursor }}.".into(),
        max_consecutive_failures: 5,
    };
    store
        .create_dynamic_routine(&spec, RoutineOrigin::Cli, "test", None, 1_000)
        .await
        .unwrap();

    let shutdown = CancellationToken::new();
    let orch_handle = tokio::spawn(Arc::clone(&orchestrator).serve(shutdown.clone()));

    // Run #1: Calls `routines.set_cursor({"sha": "abc"})` and then FAILS on the next model turn!
    worker.push_tool_use(
        "call_cursor_1",
        "routines.set_cursor",
        json!({ "cursor": { "sha": "abc" } }),
    );
    worker.push_error("upstream vLLM 503 Service Unavailable");

    let tick1 = engine.tick_at(10_000).await.unwrap();
    assert_eq!(tick1.spawned_run_ids.len(), 1);
    let run1_id = &tick1.spawned_run_ids[0];

    wait_until(Duration::from_secs(3), || async {
        store.get_run_summary(run1_id).await.unwrap().unwrap().state == "FAILED"
    })
    .await;

    // Verify `proposed_cursor` was staged on `routine_runs`, yet `routines.cursor` remains `None`!
    let rr1 = store.get_routine_run(run1_id).await.unwrap().unwrap();
    assert_eq!(rr1.proposed_cursor, Some(json!({ "sha": "abc" })));
    assert_eq!(
        rr1.notify_channels,
        Some(vec!["slack_chat:C06CIRCUIT".to_string()])
    );

    let after_fail_1 = store.get_routine("cursor-sync").await.unwrap().unwrap();
    assert_eq!(
        after_fail_1.cursor, None,
        "FAILED run must NEVER promote proposed_cursor_json to routines.cursor_json"
    );
    assert_eq!(after_fail_1.consecutive_failures, 1);
    assert_eq!(after_fail_1.status, RoutineStatus::Active);
    assert!(
        after_fail_1.next_fire_at.is_some(),
        "non-tripped interval failure must still schedule retry"
    );

    // Fail 4 more times (`max_consecutive_failures = 5`) -> must trip circuit breaker to `'ERROR'`!
    for attempt in 2..=5 {
        worker.push_error(&format!("simulated failure #{attempt}"));
        let due_at = store
            .get_routine("cursor-sync")
            .await
            .unwrap()
            .unwrap()
            .next_fire_at
            .expect("next_fire_at present before circuit breaker trips");
        let tick_n = engine.tick_at(due_at + 10).await.unwrap();
        assert_eq!(tick_n.spawned_run_ids.len(), 1);
        let rn_id = &tick_n.spawned_run_ids[0];
        wait_until(Duration::from_secs(3), || async {
            store.get_run_summary(rn_id).await.unwrap().unwrap().state == "FAILED"
        })
        .await;
    }

    let tripped = store.get_routine("cursor-sync").await.unwrap().unwrap();
    assert_eq!(
        tripped.status,
        RoutineStatus::Error,
        "5th consecutive failure must trip circuit breaker to ERROR"
    );
    assert_eq!(tripped.consecutive_failures, 5);
    assert_eq!(tripped.cursor, None);
    assert!(
        tripped.next_fire_at.is_none(),
        "ERROR routine must clear next_fire_at to stop burning tokens"
    );

    // Verify circuit-breaker alert landed in `notification_outbox`!
    let outbox = store
        .list_due_outbox(StateStore::now_ms() + 1_000, 64)
        .await
        .unwrap();
    assert!(
        outbox
            .iter()
            .any(|rec| rec.kind == "RUN_FAILED"
                && rec.payload_json.contains("CIRCUIT BREAKER TRIPPED")),
        "circuit breaker transition must enqueue an outbox alert"
    );

    // Further timer ticks while in `ERROR` must schedule 0 runs!
    let tick_errored = engine
        .tick_at(StateStore::now_ms() + 1_000_000)
        .await
        .unwrap();
    assert!(tick_errored.spawned_run_ids.is_empty());

    // Resume via `POST /v1/routines/cursor-sync/resume`!
    let (res_status, res_mut): (StatusCode, RoutineMutationResponse) = send_json_request(
        &router,
        Method::POST,
        "/v1/routines/cursor-sync/resume",
        None,
    )
    .await;
    assert_eq!(res_status, StatusCode::OK);
    assert_eq!(res_mut.status, "ACTIVE");
    let resumed_fire_at = res_mut.next_fire_at.expect("resumed next_fire_at computed");

    // Run #6 succeeds after calling `routines.set_cursor({"sha": "good999"})` -> cursor promotes atomically!
    worker.push_tool_use(
        "call_cursor_good",
        "routines.set_cursor",
        json!({ "cursor": { "sha": "good999" } }),
    );
    worker.push_text("Sync succeeded cleanly.");

    let tick_good = engine.tick_at(resumed_fire_at + 10).await.unwrap();
    assert_eq!(tick_good.spawned_run_ids.len(), 1);
    let good_run_id = &tick_good.spawned_run_ids[0];

    wait_until(Duration::from_secs(3), || async {
        store
            .get_run_summary(good_run_id)
            .await
            .unwrap()
            .unwrap()
            .state
            == "COMPLETED"
    })
    .await;

    let (_, detail_after): (StatusCode, RoutineDetailResponse) =
        send_json_request(&router, Method::GET, "/v1/routines/cursor-sync", None).await;
    assert_eq!(detail_after.summary.status, "ACTIVE");
    assert_eq!(detail_after.summary.consecutive_failures, 0);
    assert_eq!(detail_after.summary.run_count, 1);
    assert_eq!(detail_after.cursor, Some(json!({ "sha": "good999" })));
    assert!(detail_after.summary.last_success_at.is_some());
    assert!(
        detail_after.summary.next_fire_at.unwrap() > resumed_fire_at,
        "completed interval run must schedule next_fire_at = finished_at + every_ms"
    );

    shutdown.cancel();
    let _ = orch_handle.await;
}

// ============================================================================
// WP-21 Done Criterion #4: Routine `preload_skills` Prefix-Cache Preservation
// ============================================================================

#[tokio::test]
async fn routine_preload_skills_prefix_test() {
    let tmp = TempDir::new().unwrap();
    let config_dir = tmp.path().join("config");
    let data_dir = tmp.path().join("data");
    let share_dir = tmp.path().join("share");
    let socket_dir = tmp.path().join("socket");

    // Seed an official skill under System share_dir (`diff-security-audit`).
    let skill_dir = share_dir.join("skills/diff-security-audit");
    std::fs::create_dir_all(&skill_dir).unwrap();
    std::fs::write(
        skill_dir.join("SKILL.md"),
        "---\n\
name: diff-security-audit\n\
version: 0.1.0\n\
category: review\n\
description: Audit git diffs for security sinks and concrete exploit paths.\n\
allowed_modes: [\"readonly\"]\n\
required_tools: []\n\
---\n\n\
1. Run diff-surface-scan.sh on the target diff.\n\
2. Verify concrete attacker-controlled data paths.\n",
    )
    .unwrap();

    let paths = feno_protocol::paths::PlatformPaths {
        config_dir,
        data_dir,
        share_dir,
        socket_dir,
    };
    let store = StateStore::open(&tmp.path().join("state.db"))
        .await
        .unwrap()
        .with_platform_paths(paths);
    store
        .upsert_agent(
            "core-maintainer",
            "core-maintainer",
            CroftKind::Native,
            None,
            None,
        )
        .await
        .unwrap();

    let agent = build_agent_config(
        "core-maintainer",
        PolicyConfig {
            autonomous: vec!["fs.*".into(), "shell.*".into(), "skills.*".into()],
            require_approval: vec![],
            deny: vec![],
            approval_ttl_ms: 60_000,
            notify_webhooks: vec![],
        },
    );

    let gate = Arc::new(CountingGateModel::new(true));
    let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
    gate_map.insert(
        "core-maintainer".into(),
        Arc::clone(&gate) as Arc<dyn ModelProvider>,
    );

    let worker = Arc::new(ScriptedWorkerModel::new());
    worker.push_text("Run 1 completed.");
    worker.push_text("Run 2 completed.");

    let context: Arc<dyn ContextProvider> = Arc::new(StubContextProvider);
    let croft: Arc<dyn CroftManager> = Arc::new(ControllableCroft::new());
    let wake = Arc::new(Notify::new());

    let ingress = Arc::new(
        IngressEngine::new(
            store.clone(),
            std::slice::from_ref(&agent),
            gate_map.clone(),
            Arc::clone(&wake),
        )
        .unwrap(),
    );
    let orchestrator = build_orchestrator(
        store.clone(),
        &agent,
        Arc::clone(&worker) as Arc<dyn ModelProvider>,
        context,
        Arc::clone(&croft),
        tmp.path().join("worktrees"),
        Arc::clone(&wake),
    );
    let routine_engine = RoutineEngine::with_options(
        store.clone(),
        std::slice::from_ref(&agent),
        gate_map,
        None,
        Arc::clone(&wake),
        RoutineEngineOptions {
            tick_interval: Duration::from_millis(25),
            queue_poll_interval_ms: 50,
            misfire_threshold_ms: 60_000,
        },
    );
    routine_engine.attach_orchestrator(&orchestrator);

    let shutdown = CancellationToken::new();
    let orch_handle = tokio::spawn(Arc::clone(&orchestrator).serve(shutdown.clone()));

    let state = Arc::new(
        ControlState::new(store.clone(), ingress, orchestrator, croft)
            .with_routine_engine(Arc::clone(&routine_engine)),
    );
    let router = build_control_router(state);

    // Run 1: Ad-hoc run (no preloaded skill) with the same active goal string as Run 2.
    let shared_goal = "Routine 'sec-audit': Security Audit";
    let (ev_status, ev_resp): (StatusCode, feno_protocol::PostEventResponse) = send_json_request(
        &router,
        Method::POST,
        "/v1/events",
        Some(json!({
            "agent_id": "core-maintainer",
            "source": "cli",
            "mode": "readonly",
            "goal": shared_goal,
            "payload": { "prompt": "Audit the latest PR." }
        })),
    )
    .await;
    assert_eq!(ev_status, StatusCode::ACCEPTED);
    let run1_id = ev_resp.run_id.expect("ad-hoc run spawned");

    wait_until(Duration::from_secs(3), || async {
        store
            .get_run_summary(&run1_id)
            .await
            .unwrap()
            .unwrap()
            .state
            == "COMPLETED"
    })
    .await;

    // Run 2: Routine run with `preload_skills = ["diff-security-audit"]`.
    let routine_spec = RoutineSpec {
        id: "sec-audit".into(),
        name: "Security Audit".into(),
        agent_id: "core-maintainer".into(),
        enabled: true,
        mode: RunMode::Readonly,
        triggers: vec![TriggerSpec::BuiltInEvent {
            source: "cli".into(),
        }],
        filter: FilterSpec::default(),
        execution: ExecutionPolicy {
            preload_skills: vec!["diff-security-audit".into()],
            ..ExecutionPolicy::default()
        },
        policy_override: None,
        prompt_template: "Audit the latest PR.".into(),
        max_consecutive_failures: 5,
    };
    let (create_status, _): (StatusCode, RoutineSummaryDto) = send_json_request(
        &router,
        Method::POST,
        "/v1/routines",
        Some(serde_json::to_value(CreateRoutineRequest {
            spec: routine_spec,
            created_by: Some("test".into()),
        })
        .unwrap()),
    )
    .await;
    assert_eq!(create_status, StatusCode::CREATED);

    let (fire_status, fire_resp): (StatusCode, FireRoutineResponse) = send_json_request(
        &router,
        Method::POST,
        "/v1/routines/sec-audit/fire",
        Some(serde_json::to_value(FireRoutineRequest::default()).unwrap()),
    )
    .await;
    assert_eq!(fire_status, StatusCode::OK);
    let run2_id = fire_resp.run_id.expect("routine run spawned");

    wait_until(Duration::from_secs(3), || async {
        store
            .get_run_summary(&run2_id)
            .await
            .unwrap()
            .unwrap()
            .state
            == "COMPLETED"
    })
    .await;

    let payloads = worker.payloads();
    assert_eq!(payloads.len(), 2);
    let p1 = &payloads[0];
    let p2 = &payloads[1];

    let block_a_1 = format!("{}\n\n# Repository Map\n{}", p1.system_instructions, p1.repo_map);
    let block_a_2 = format!("{}\n\n# Repository Map\n{}", p2.system_instructions, p2.repo_map);
    let block_b_1 = format!("# Active Goal & Notes\n{}", p1.active_goal_and_notes);
    let block_b_2 = format!("# Active Goal & Notes\n{}", p2.active_goal_and_notes);
    assert_eq!(block_a_1.as_bytes(), block_a_2.as_bytes(), "Block A bytes must be 100% identical");
    assert_eq!(block_b_1.as_bytes(), block_b_2.as_bytes(), "Block B bytes must be 100% identical");
    assert_eq!(p1.prompt_cache_key, p2.prompt_cache_key, "prompt_cache_key must match");

    let run2_first_user = match &p2.turns[0].blocks[0] {
        ContentBlock::Text { text } => text.as_str(),
        other => panic!("expected Text block in initial user turn, got {other:?}"),
    };
    assert!(
        run2_first_user.contains("<preloaded_skill name=\"diff-security-audit\""),
        "Run 2 initial user turn must contain preloaded_skill tag; got:\n{run2_first_user}"
    );
    assert!(
        run2_first_user.contains("diff-surface-scan.sh"),
        "Run 2 initial user turn must contain Stage-2 skill instructions"
    );

    shutdown.cancel();
    let _ = orch_handle.await;
}
