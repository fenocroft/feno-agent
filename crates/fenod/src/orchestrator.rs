use crate::{
    ContextProvider, CroftManager, ModelProvider, PolicyDecision, PolicyEvaluator,
    StreamDeltaCallback, ToolCallContext, ToolRouter,
    ingress::mcp_events::McpEventSupervisor,
    policy::{
        GlobPolicyEvaluator, HOST_TOOL_WATCH_AND_SLEEP, NarrowedPolicyEvaluator,
        compute_approval_diff_preview, filter_tool_specs_by_allow_only, fire_notify_webhooks,
        primary_workspace_dir,
    },
    providers::{
        acp::{AcpBridgeContext, AcpProvider, build_acp_initial_prompt},
        compute_static_prefix_sha, format_prompt_cache_key,
    },
    routines::tools::HOST_TOOL_ROUTINES_PROPOSE,
    store::{
        ActiveRun, ActiveStep, StateStore, compute_safe_compaction_split,
        parse_and_validate_proposed_routine,
    },
};
use anyhow::{Context, Result, anyhow, bail};
use feno_protocol::{
    AgentConfig, CancelRunResponse, CanonicalTurn, ContentBlock, ContextPayload,
    FenoConfig, ModelProfileConfig, Role, RunMode, RunStepDto, RunStreamEvent, RunSummary,
    StopReason, expand_path,
    ui_api::{RunDiffFile, RunDiffResponse, RunDiffStatus, UiDeltaKind, UiSseEvent},
};
use reqwest::Client;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    ffi::OsStr,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock},
    time::{Duration, Instant},
};
use thiserror::Error;
use tokio::{
    io::AsyncReadExt,
    process::Command,
    sync::{Mutex, Notify, broadcast},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

const DEFAULT_EVENT_BUS_CAPACITY: usize = 1024;
const UI_DELTA_CADENCE: Duration = Duration::from_millis(50);

type ExtractedToolCall = (String, String, Value);

#[derive(Debug, Error)]
pub enum OrchestratorError {
    #[error("run '{0}' not found")]
    RunNotFound(String),
    #[error("{0:#}")]
    Internal(#[from] anyhow::Error),
}

pub struct AgentOrchestratorProfile {
    pub agent: AgentConfig,
    pub system_instructions: String,
    pub worker_model: Arc<dyn ModelProvider>,
    pub worker_profile: ModelProfileConfig,
    pub compactor_model: Arc<dyn ModelProvider>,
    pub compactor_profile: ModelProfileConfig,
    pub escalation_model: Option<Arc<dyn ModelProvider>>,
    pub escalation_profile: Option<ModelProfileConfig>,
    pub policy: Arc<dyn PolicyEvaluator>,
}

/// Loads `agent.system_prompt_file` from disk, falling back to default instructions if absent.
pub fn load_system_instructions(agent: &AgentConfig) -> String {
    let path = expand_path(&agent.system_prompt_file);
    match std::fs::read_to_string(&path) {
        Ok(contents) if !contents.trim().is_empty() => contents,
        Ok(_) => default_system_instructions(&agent.id),
        Err(_) => default_system_instructions(&agent.id),
    }
}

fn default_system_instructions(agent_id: &str) -> String {
    format!(
        "You are {agent_id}, a careful background software engineering agent running in fenod. \
         Verify assumptions with read/search tools, keep changes minimal and well-tested, \
         and respect all house-rule approval boundaries."
    )
}

struct OrchestratorAgents {
    agents: HashMap<String, Arc<AgentOrchestratorProfile>>,
    agent_order: Vec<String>,
}

pub struct Orchestrator {
    store: StateStore,
    agents: StdRwLock<OrchestratorAgents>,
    context: Arc<dyn ContextProvider>,
    croft: Arc<dyn CroftManager>,
    tool_router: Arc<dyn ToolRouter>,
    mcp_events: Option<Arc<McpEventSupervisor>>,
    workspace_root: PathBuf,
    socket_dir: PathBuf,
    http_client: Client,
    wake_signal: Arc<Notify>,
    event_bus: broadcast::Sender<RunStreamEvent>,
    active_cancellations: Arc<Mutex<HashMap<String, CancellationToken>>>,
    active_workers: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
}

impl Orchestrator {
    pub fn http_client(&self) -> &Client {
        &self.http_client
    }

    pub(crate) fn primary_workspace(&self, agent_id: &str) -> PathBuf {
        primary_workspace_dir(&self.workspace_root, agent_id)
    }

    pub(crate) async fn run_diff(&self, run: &RunSummary) -> Result<RunDiffResponse> {
        if run.mode == "mutating"
            && run.state == "RUNNING"
            && let Some(base) = self.store.run_diff_base(&run.id).await?
                .or_else(|| run.worktree_head_sha.clone())
        {
            let workspace = self.primary_workspace(&run.agent_id);
            return tokio::time::timeout(Duration::from_secs(5), git_run_diff(&workspace, &run.id, &base))
                .await.context("git diff timed out")?;
        }
        Ok(self
            .store
            .run_diff_snapshot(&run.id)
            .await?
            .unwrap_or_else(|| RunDiffResponse {
                run_id: run.id.clone(),
                patch: String::new(),
                files: Vec::new(),
            }))
    }

    async fn capture_run_diff(&self, run_id: &str) {
        let result = async {
            let Some(run) = self.store.get_run_summary(run_id).await? else {
                return Ok(());
            };
            if run.mode == "mutating" && run.state == "RUNNING" && run.worktree_head_sha.is_some() {
                let diff = self.run_diff(&run).await?;
                self.store.save_run_diff(&diff).await?;
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Err(error) = result {
            warn!(%run_id, %error, "Could not snapshot run diff");
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: StateStore,
        profiles: Vec<AgentOrchestratorProfile>,
        context: Arc<dyn ContextProvider>,
        croft: Arc<dyn CroftManager>,
        tool_router: Arc<dyn ToolRouter>,
        workspace_root: PathBuf,
        http_client: Client,
        wake_signal: Arc<Notify>,
    ) -> Self {
        let mut agents = HashMap::with_capacity(profiles.len());
        let mut agent_order = Vec::with_capacity(profiles.len());
        for profile in profiles {
            let id = profile.agent.id.clone();
            agent_order.push(id.clone());
            agents.insert(id, Arc::new(profile));
        }
        let (event_bus, _) = broadcast::channel(DEFAULT_EVENT_BUS_CAPACITY);
        let socket_dir = store.platform_paths().socket_dir.clone();

        Self {
            store,
            agents: StdRwLock::new(OrchestratorAgents {
                agents,
                agent_order,
            }),
            context,
            croft,
            tool_router,
            mcp_events: None,
            workspace_root,
            socket_dir,
            http_client,
            wake_signal,
            event_bus,
            active_cancellations: Arc::new(Mutex::new(HashMap::new())),
            active_workers: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn build_profiles(
        cfg: &FenoConfig,
        providers: &HashMap<String, Arc<dyn ModelProvider>>,
        tool_router: &Arc<dyn ToolRouter>,
    ) -> Result<Vec<AgentOrchestratorProfile>> {
        let mut profiles = Vec::with_capacity(cfg.agents.len());
        for agent in &cfg.agents {
            let worker_model = providers
                .get(&agent.worker_model)
                .cloned()
                .ok_or_else(|| {
                    anyhow!(
                        "agent '{}' worker_model '{}' missing from provider registry",
                        agent.id,
                        agent.worker_model
                    )
                })?;
            let worker_profile = cfg
                .models
                .get(&agent.worker_model)
                .cloned()
                .ok_or_else(|| {
                    anyhow!(
                        "agent '{}' worker_model '{}' missing from config models",
                        agent.id,
                        agent.worker_model
                    )
                })?;

            let comp_name = agent.effective_compactor_model();
            let compactor_model = providers.get(comp_name).cloned().ok_or_else(|| {
                anyhow!(
                    "agent '{}' compactor_model '{}' missing from provider registry",
                    agent.id,
                    comp_name
                )
            })?;
            let compactor_profile = cfg.models.get(comp_name).cloned().ok_or_else(|| {
                anyhow!(
                    "agent '{}' compactor_model '{}' missing from config models",
                    agent.id,
                    comp_name
                )
            })?;

            let (escalation_model, escalation_profile) =
                if let Some(esc_name) = agent.escalation_model.as_deref() {
                    let prov = providers.get(esc_name).cloned().ok_or_else(|| {
                        anyhow!(
                            "agent '{}' escalation_model '{}' missing from provider registry",
                            agent.id,
                            esc_name
                        )
                    })?;
                    let prof = cfg.models.get(esc_name).cloned().ok_or_else(|| {
                        anyhow!(
                            "agent '{}' escalation_model '{}' missing from config models",
                            agent.id,
                            esc_name
                        )
                    })?;
                    (Some(prov), Some(prof))
                } else {
                    (None, None)
                };

            let policy: Arc<dyn PolicyEvaluator> =
                Arc::new(GlobPolicyEvaluator::from_config(&agent.policy)?);
            let policy = tool_router.bind_agent_policy(&agent.id, policy);
            let system_instructions = load_system_instructions(agent);

            profiles.push(AgentOrchestratorProfile {
                agent: agent.clone(),
                system_instructions,
                worker_model,
                worker_profile,
                compactor_model,
                compactor_profile,
                escalation_model,
                escalation_profile,
                policy,
            });
        }
        Ok(profiles)
    }

    pub fn reload_config(
        &self,
        cfg: &FenoConfig,
        providers: &HashMap<String, Arc<dyn ModelProvider>>,
    ) -> Result<()> {
        let profiles = Self::build_profiles(cfg, providers, &self.tool_router)?;
        let mut agents = HashMap::with_capacity(profiles.len());
        let mut agent_order = Vec::with_capacity(profiles.len());
        for profile in profiles {
            let id = profile.agent.id.clone();
            agent_order.push(id.clone());
            agents.insert(id, Arc::new(profile));
        }
        *self.agents.write().unwrap() = OrchestratorAgents {
            agents,
            agent_order,
        };
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_config(
        store: StateStore,
        cfg: &FenoConfig,
        providers: &HashMap<String, Arc<dyn ModelProvider>>,
        context: Arc<dyn ContextProvider>,
        croft: Arc<dyn CroftManager>,
        tool_router: Arc<dyn ToolRouter>,
        http_client: Client,
        wake_signal: Arc<Notify>,
    ) -> Result<Self> {
        let profiles = Self::build_profiles(cfg, providers, &tool_router)?;
        let mut orch = Self::new(
            store,
            profiles,
            context,
            croft,
            tool_router,
            expand_path(&cfg.daemon.worktree_dir),
            http_client,
            wake_signal,
        );
        orch.socket_dir = expand_path(&cfg.daemon.socket_dir);
        Ok(orch)
    }

    pub fn with_mcp_event_supervisor(mut self, sup: Arc<McpEventSupervisor>) -> Self {
        sup.attach_event_bus(self.event_bus.clone());
        self.mcp_events = Some(sup);
        self
    }

    pub fn event_bus_sender(&self) -> broadcast::Sender<RunStreamEvent> {
        self.event_bus.clone()
    }

    pub fn wake_signal(&self) -> Arc<Notify> {
        Arc::clone(&self.wake_signal)
    }

    pub fn notify(&self) {
        self.wake_signal.notify_waiters();
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<RunStreamEvent> {
        self.event_bus.subscribe()
    }

    pub fn publish_event(&self, event: RunStreamEvent) {
        let _ = self.event_bus.send(event);
    }

    fn publish_state_changed(&self, run_id: &str, state: &str) {
        self.publish_event(RunStreamEvent::StateChanged {
            run_id: run_id.to_string(),
            state: state.to_string(),
            updated_at: StateStore::now_ms(),
        });
    }

    async fn publish_step_committed(&self, step: RunStepDto) {
        let (prompt_tokens, cached_tokens, completion_tokens) = match self
            .store
            .get_run_summary(&step.run_id)
            .await
        {
            Ok(Some(sum)) => (sum.prompt_tokens, sum.cached_tokens, sum.completion_tokens),
            _ => (0, 0, 0),
        };
        self.publish_event(RunStreamEvent::StepCommitted {
            step,
            prompt_tokens,
            cached_tokens,
            completion_tokens,
        });
    }

    /// Trips the per-run `CancellationToken` (which propagates MCP `notifications/cancelled` to
    /// `feno-croft` if a guest tool is executing), updates `runs.state = 'CANCELLED'`, and emits
    /// `RunStreamEvent::StateChanged`.
    pub async fn cancel_run(
        &self,
        run_id: &str,
    ) -> std::result::Result<CancelRunResponse, OrchestratorError> {
        let summary = self
            .store
            .get_run_summary(run_id)
            .await?
            .ok_or_else(|| OrchestratorError::RunNotFound(run_id.to_string()))?;

        if let Some(token) = self.active_cancellations.lock().await.get(run_id).cloned() {
            token.cancel();
        }

        let final_state = if matches!(
            summary.state.as_str(),
            "COMPLETED" | "FAILED" | "CANCELLED"
        ) {
            summary.state
        } else {
            self.capture_run_diff(run_id).await;
            self.store.transition_run_state(run_id, "CANCELLED").await?;
            self.publish_state_changed(run_id, "CANCELLED");
            self.wake_signal.notify_waiters();
            "CANCELLED".to_string()
        };

        Ok(CancelRunResponse {
            run_id: run_id.to_string(),
            state: final_state,
        })
    }

    /// Abruptly aborts all in-flight worker tasks without running graceful state transitions,
    /// simulating an unexpected `SIGKILL` daemon crash in integration tests.
    pub async fn abort_in_flight_for_crash_simulation(&self) {
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self.active_workers.lock().await;
            guard.drain().map(|(_, h)| h).collect()
        };
        for handle in &handles {
            handle.abort();
        }
        for handle in handles {
            let _ = handle.await;
        }
        self.active_cancellations.lock().await.clear();
    }

    /// Runs the crash-only multi-agent run scheduler until `shutdown` is cancelled.
    pub async fn serve(self: Arc<Self>, shutdown: CancellationToken) -> Result<()> {
        let mut last_event_prune = Instant::now();
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            if last_event_prune.elapsed() >= Duration::from_secs(60) {
                if let Err(error) = self.store.prune_ui_events().await {
                    warn!(%error, "Could not prune expired UI events");
                }
                last_event_prune = Instant::now();
            }

            // Register wakeup interest BEFORE querying SQLite so signals arriving during claims
            // are never missed.
            let notified = self.wake_signal.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let mut spawned_any = false;
            let ordered_profiles: Vec<(String, Arc<AgentOrchestratorProfile>)> = {
                let guard = self.agents.read().unwrap();
                guard
                    .agent_order
                    .iter()
                    .filter_map(|id| guard.agents.get(id).cloned().map(|p| (id.clone(), p)))
                    .collect()
            };
            for (agent_id, profile) in ordered_profiles {
                if shutdown.is_cancelled() {
                    break;
                }
                let agent_id = &agent_id;

                loop {
                    if shutdown.is_cancelled() {
                        break;
                    }
                    let claimed = self
                        .store
                        .claim_next_run_for_agent(
                            agent_id,
                            profile.agent.croft.max_ephemeral_workers,
                            profile.agent.lease_ms,
                        )
                        .await?;

                    let Some(run) = claimed else {
                        break;
                    };

                    // In-process active-run guard: never double-spawn a run that is still
                    // executing in this process.
                    let user_cancel = {
                        let mut active = self.active_cancellations.lock().await;
                        if active.contains_key(&run.id) {
                            continue;
                        }
                        let tok = CancellationToken::new();
                        active.insert(run.id.clone(), tok.clone());
                        tok
                    };

                    spawned_any = true;
                    let _ = self.store.set_agent_status(&run.agent_id, "RUNNING").await;
                    self.publish_state_changed(&run.id, "RUNNING");

                    info!(
                        run_id = %run.id,
                        agent_id = %run.agent_id,
                        mode = %run.mode,
                        "Orchestrator claimed run"
                    );

                    let orch = Arc::clone(&self);
                    let prof_clone = Arc::clone(&profile);
                    let daemon_shutdown = shutdown.clone();
                    let run_id_key = run.id.clone();

                    let handle = tokio::spawn(async move {
                        orch.run_worker_task(run, prof_clone, user_cancel, daemon_shutdown)
                            .await;
                    });
                    self.active_workers.lock().await.insert(run_id_key, handle);
                }
            }

            if spawned_any {
                continue;
            }

            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = &mut notified => {}
                () = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
        }

        // Wait for spawned worker tasks to wind down cleanly on graceful shutdown.
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self.active_workers.lock().await;
            guard.drain().map(|(_, h)| h).collect()
        };
        for handle in handles {
            let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        }

        Ok(())
    }

    async fn run_worker_task(
        self: Arc<Self>,
        run: ActiveRun,
        profile: Arc<AgentOrchestratorProfile>,
        user_cancel: CancellationToken,
        daemon_shutdown: CancellationToken,
    ) {
        // Background lease heartbeat while this worker task is alive so long LLM or tool calls
        // never lose their lease mid-step, while abrupt crash/abort immediately stops heartbeating.
        let lease_stop = CancellationToken::new();
        let lease_handle = {
            let store = self.store.clone();
            let run_id = run.id.clone();
            let lease_ms = profile.agent.lease_ms;
            let tick_ms = (lease_ms / 3).clamp(50, 30_000) as u64;
            let stop = lease_stop.clone();
            let u_cancel = user_cancel.clone();
            let d_cancel = daemon_shutdown.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(tick_ms));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                // Consume immediate first tick
                ticker.tick().await;
                loop {
                    tokio::select! {
                        biased;
                        () = stop.cancelled() => break,
                        () = u_cancel.cancelled() => break,
                        () = d_cancel.cancelled() => break,
                        _ = ticker.tick() => {
                            let _ = store.renew_lease(&run_id, lease_ms).await;
                        }
                    }
                }
            })
        };

        let repo_id = run
            .repo_id
            .clone()
            .or_else(|| profile.agent.repos.first().map(|r| r.id.clone()));

        let mut readonly_cleanup: Option<(String, PathBuf)> = None;
        let setup_res: Result<Option<PathBuf>> = async {
            let (requested_ref, _) = self.store.interactive_run_options(&run.id).await?;
            match run.mode {
                RunMode::Readonly => {
                    if let Some(ref rid) = repo_id {
                        let (wt_path, mut head_sha) = self
                            .context
                            .checkout_readonly_worktree(rid, &run.id)
                            .await?;
                        readonly_cleanup = Some((rid.clone(), wt_path.clone()));
                        if let Some(requested_ref) =
                            run.worktree_head_sha.as_ref().or(requested_ref.as_ref())
                            && requested_ref != &head_sha
                        {
                            head_sha = checkout_detached_ref(&wt_path, requested_ref).await?;
                        }
                        self.store
                            .set_run_worktree(&run.id, Some("detached"), Some(&head_sha))
                            .await?;
                        Ok(Some(wt_path))
                    } else {
                        Ok(None)
                    }
                }
                RunMode::Mutating => {
                    let ws_dir = primary_workspace_dir(&self.workspace_root, &run.agent_id);
                    if let Some(head_sha) = self
                        .context
                        .ensure_primary_workspace(&run.agent_id, &ws_dir)
                        .await?
                    {
                        if let Some(requested) = requested_ref.as_deref()
                            && requested != "HEAD"
                            && ws_dir.join(".git").exists()
                        {
                            let args = ["symbolic-ref", "--quiet", "--short", "HEAD"].map(OsStr::new);
                            let branch = git_output(&ws_dir, &args, false).await?;
                            anyhow::ensure!(
                                std::str::from_utf8(&branch)?.trim_end() == requested,
                                "primary workspace is not checked out at requested branch '{requested}'"
                            );
                        }
                        let branch = profile
                            .agent
                            .repos
                            .first()
                            .and_then(|r| r.watch_branches.first().map(String::as_str))
                            .unwrap_or("HEAD");
                        self.store
                            .set_run_worktree(&run.id, Some(branch), Some(&head_sha))
                            .await?;
                    }
                    Ok(None)
                }
            }
        }
        .await;

        let exec_res = match setup_res {
            Ok(readonly_wt) => {
                self.execute_run_loop(
                    &run,
                    &profile,
                    repo_id.as_deref(),
                    readonly_wt.as_deref(),
                    &user_cancel,
                    &daemon_shutdown,
                )
                .await
            }
            Err(err) => Err(err),
        };

        lease_stop.cancel();
        let _ = lease_handle.await;

        // Guaranteed sandbox & ephemeral worktree cleanup on all exit paths.
        if let Err(err) = self.croft.release_run(&run.agent_id, &run.id, run.mode).await {
            warn!(
                run_id = %run.id,
                agent_id = %run.agent_id,
                error = ?err,
                "Failed releasing croft resources on run exit"
            );
        }
        if let Some((rid, wt_path)) = readonly_cleanup
            && let Err(err) = self.context.cleanup_readonly_worktree(&rid, &wt_path).await
        {
            warn!(
                run_id = %run.id,
                repo_id = %rid,
                worktree = %wt_path.display(),
                error = ?err,
                "Failed cleaning up readonly worktree on run exit"
            );
        }

        if user_cancel.is_cancelled() {
            if let Ok(Some(sum)) = self.store.get_run_summary(&run.id).await
                && !matches!(sum.state.as_str(), "COMPLETED" | "FAILED" | "CANCELLED")
            {
                self.capture_run_diff(&run.id).await;
                let _ = self.store.transition_run_state(&run.id, "CANCELLED").await;
                self.publish_state_changed(&run.id, "CANCELLED");
            }
        } else if let Err(err) = exec_res {
            if daemon_shutdown.is_cancelled() {
                // Graceful daemon shutdown: re-queue if still RUNNING so next daemon boot resumes immediately.
                if let Ok(Some(sum)) = self.store.get_run_summary(&run.id).await
                    && sum.state == "RUNNING"
                {
                    let _ = self.store.transition_run_state(&run.id, "QUEUED").await;
                }
            } else {
                let err_msg = format!("{err:#}");
                error!(run_id = %run.id, agent_id = %run.agent_id, error = ?err, "Run execution failed");
                self.capture_run_diff(&run.id).await;
                let _ = self.store.fail_run_with_error(&run.id, &err_msg).await;
                self.publish_state_changed(&run.id, "FAILED");
            }
        }

        self.active_cancellations.lock().await.remove(&run.id);
        self.active_workers.lock().await.remove(&run.id);

        if let Ok(running) = self.store.count_running_runs().await
            && running == 0
        {
            let _ = self.store.set_agent_status(&run.agent_id, "IDLE").await;
        }

        self.wake_signal.notify_waiters();
    }

    async fn execute_run_loop(
        &self,
        run: &ActiveRun,
        profile: &AgentOrchestratorProfile,
        repo_id: Option<&str>,
        readonly_worktree: Option<&Path>,
        user_cancel: &CancellationToken,
        daemon_shutdown: &CancellationToken,
    ) -> Result<()> {
        let mut consecutive_tool_errors =
            Self::trailing_consecutive_tool_errors(&self.store, &run.id)
                .await
                .unwrap_or(0);
        let mut last_prompt_tokens = run.last_prompt_tokens;

        let mut allowed_tools = self.tool_router.tool_specs(&run.agent_id, run.mode).await?;
        let mut effective_policy: Arc<dyn PolicyEvaluator> = Arc::clone(&profile.policy);
        let mut effective_max_steps = profile.agent.max_steps_per_wake;

        let routine_run = self.store.get_routine_run(&run.id).await?;
        let has_narrowed_tools = if let Some(ref rr) = routine_run {
            if let Some(r_max_steps) = rr.max_steps {
                // WP-10 Hard Invariant #1: Monotonic narrowing on `max_steps`.
                effective_max_steps = r_max_steps.min(profile.agent.max_steps_per_wake).max(1);
            }
            if let Some(ref allow_only) = rr.narrowed_tools {
                allowed_tools = filter_tool_specs_by_allow_only(allowed_tools, allow_only)?;
                effective_policy = Arc::new(NarrowedPolicyEvaluator::new(
                    Arc::clone(&profile.policy),
                    allow_only,
                )?);
                true
            } else {
                false
            }
        } else {
            false
        };

        let skill_snapshot = if let Some(snapshot) = self.store.skill_snapshot(&run.id).await? {
            snapshot
        } else {
            let workspace = primary_workspace_dir(&self.workspace_root, &run.agent_id);
            let workspace = readonly_worktree
                .or_else(|| (run.mode == RunMode::Mutating).then_some(workspace.as_path()));
            let mut skills = crate::skills::discover(self.store.platform_paths(), workspace);
            crate::skills::filter_skills(
                &mut skills,
                &profile.agent,
                Some(run.mode),
                Some(&allowed_tools),
            )?;
            let mut repo_map = self.context.current_repomap(&run.agent_id).await?;
            repo_map.push_str(&crate::skills::catalog(&skills));
            self.store
                .freeze_skills(
                    &run.id,
                    crate::skills::SkillSnapshot {
                        skills,
                        system_instructions: profile.system_instructions.clone(),
                        repo_map,
                    },
                )
                .await?
        };
        let (_, preload_skills) = self.store.interactive_run_options(&run.id).await?;
        if !preload_skills.is_empty() {
            let key = format!("interactive-preload:{}", run.id);
            if self.store.find_step_by_idempotency(&key).await?.is_none() {
                for slug in &preload_skills {
                    anyhow::ensure!(
                        skill_snapshot.skills.contains_key(slug),
                        "requested skill '{slug}' is unavailable or disallowed for this run"
                    );
                }
                let primary = self.primary_workspace(&run.agent_id);
                let workspace = readonly_worktree
                    .or_else(|| (run.mode == RunMode::Mutating).then_some(primary.as_path()));
                let native_macos = cfg!(target_os = "macos")
                    && profile.agent.croft.kind == feno_protocol::CroftKind::Native;
                let (instructions, _) = crate::skills::render_preloaded_skills_tail(
                    self.store.platform_paths(),
                    &profile.agent,
                    run.mode,
                    workspace,
                    native_macos,
                    Some(&allowed_tools),
                    &preload_skills,
                );
                if !instructions.is_empty() {
                    let step = self
                        .store
                        .append_step_with_steering(
                            &run.id,
                            "SYSTEM_EVENT",
                            &key,
                            None,
                            CanonicalTurn::user_text(instructions),
                            None,
                            0,
                            false,
                        )
                        .await?;
                    self.publish_step_committed(step).await;
                }
            }
        }
        let repos: Vec<_> = profile
            .agent
            .repos
            .iter()
            .map(|repo| repo.id.clone())
            .collect();
        let core = self
            .store
            .freeze_core_memory(
                &run.id,
                &run.agent_id,
                &repos,
                profile.agent.memory.max_core_memory_bytes,
            )
            .await?;
        let active_goal_and_notes = if core.is_empty() {
            run.goal_summary.clone()
        } else {
            format!("## Core Memory\n{core}## Active Goal\n{}", run.goal_summary)
        };
        let static_prefix_sha = compute_static_prefix_sha(
            &skill_snapshot.system_instructions,
            &skill_snapshot.repo_map,
            &allowed_tools,
        );
        if !has_narrowed_tools {
            let _ = self
                .store
                .set_agent_static_prefix_sha(&run.agent_id, &static_prefix_sha)
                .await;
        }
        let prompt_cache_key = Some(format_prompt_cache_key(&run.agent_id, &static_prefix_sha));

        if let Some(acp) = profile.worker_model.as_acp_provider() {
            return self
                .execute_acp_run_loop(
                    run,
                    profile,
                    acp,
                    repo_id,
                    readonly_worktree,
                    &allowed_tools,
                    effective_policy,
                    &skill_snapshot.system_instructions,
                    &skill_snapshot.repo_map,
                    &active_goal_and_notes,
                    user_cancel,
                    daemon_shutdown,
                )
                .await;
        }

        for step_idx in 0..effective_max_steps {
            // ----------------------------------------------------------------
            // Stage 1: Cancellation & Lease Check
            // ----------------------------------------------------------------
            if user_cancel.is_cancelled() {
                self.capture_run_diff(&run.id).await;
                self.store
                    .transition_run_state(&run.id, "CANCELLED")
                    .await?;
                self.publish_state_changed(&run.id, "CANCELLED");
                return Ok(());
            }
            if daemon_shutdown.is_cancelled() {
                bail!("daemon shutting down");
            }
            self.store
                .renew_lease(&run.id, profile.agent.lease_ms)
                .await?;

            let (active_provider, active_model_cfg): (&Arc<dyn ModelProvider>, &ModelProfileConfig) =
                match (&profile.escalation_model, consecutive_tool_errors) {
                    (Some(esc), errs) if errs >= profile.agent.escalation_failure_threshold => {
                        warn!(
                            run_id = %run.id,
                            agent_id = %run.agent_id,
                            consecutive_tool_errors = errs,
                            event = "boggart_escalation",
                            "Escalating turn to escalation_model after repeated tool errors"
                        );
                        (
                            esc,
                            profile
                                .escalation_profile
                                .as_ref()
                                .unwrap_or(&profile.worker_profile),
                        )
                    }
                    _ => (&profile.worker_model, &profile.worker_profile),
                };

            // ----------------------------------------------------------------
            // Stage 2: Pairing-Safe Compaction Check
            // ----------------------------------------------------------------
            let compaction_budget = (active_provider.max_context_tokens() as f64
                * active_model_cfg.compaction_trigger_ratio)
                as i64;
            if last_prompt_tokens > compaction_budget {
                let active_steps = self.store.load_active_steps(&run.id).await?;
                if let Some(split_idx) = compute_safe_compaction_split(&active_steps, 4)
                    && split_idx >= 2
                    && let Some(comp_step) = self
                        .compact_older_context(
                            &run.id,
                            profile,
                            &active_steps,
                            split_idx,
                            user_cancel,
                            daemon_shutdown,
                        )
                        .await?
                {
                    self.publish_step_committed(comp_step).await;
                    last_prompt_tokens = 0;
                }
            }

            // ----------------------------------------------------------------
            // Stage 3: Unanswered ToolUse Recovery or Model Turn
            // ----------------------------------------------------------------
            let mut active_steps = self.store.load_active_steps(&run.id).await?;
            let unanswered = Self::extract_unanswered_tool_calls(&active_steps);

            let (assistant_seq, tool_calls) = if let Some((seq, calls)) = unanswered {
                info!(
                    run_id = %run.id,
                    assistant_seq = seq,
                    tool_count = calls.len(),
                    "Recovering unanswered Assistant ToolUse turn"
                );
                (seq, calls)
            } else {
                // Drain any pending steering queued while SLEEPING before calling the model.
                if let Some(steer_step) =
                    self.store.drain_pending_steering_as_step(&run.id).await?
                {
                    self.publish_step_committed(steer_step).await;
                    active_steps = self.store.load_active_steps(&run.id).await?;
                }

                let turns: Vec<CanonicalTurn> =
                    active_steps.iter().map(|s| s.turn.clone()).collect();
                let max_seq = active_steps.iter().map(|s| s.seq).max().unwrap_or(0);
                let expected_seq = max_seq + 1;
                self.store
                    .append_ui_event(
                        Some(&run.agent_id),
                        Some(&run.id),
                        UiSseEvent::RunStepStarted {
                            agent_id: run.agent_id.clone(),
                            run_id: run.id.clone(),
                            step_seq: expected_seq,
                            kind: "MODEL_TURN".into(),
                            created_at: StateStore::now_ms(),
                        },
                    )
                    .await?;

                let payload = ContextPayload {
                    system_instructions: skill_snapshot.system_instructions.clone(),
                    repo_map: skill_snapshot.repo_map.clone(),
                    active_goal_and_notes: active_goal_and_notes.clone(),
                    tools: allowed_tools.clone(),
                    turns,
                    max_output_tokens: active_model_cfg.max_output_tokens,
                    temperature: active_model_cfg.temperature,
                    prompt_cache_key: prompt_cache_key.clone(),
                };

                let deltas = Arc::new(StdMutex::new(DeltaBuffer::default()));
                let delta_cb: StreamDeltaCallback = {
                    let bus = self.event_bus.clone();
                    let delta_run_id = run.id.clone();
                    let deltas = Arc::clone(&deltas);
                    Arc::new(move |kind, delta: &str| {
                        if !delta.is_empty() {
                            deltas
                                .lock()
                                .unwrap_or_else(|err| err.into_inner())
                                .push(kind.into(), delta);
                            let _ = bus.send(RunStreamEvent::ModelDelta {
                                run_id: delta_run_id.clone(),
                                step_seq: expected_seq,
                                kind,
                                delta: delta.to_string(),
                            });
                        }
                    })
                };

                let t0 = Instant::now();
                let inference = active_provider.complete_streaming(&payload, Some(delta_cb));
                tokio::pin!(inference);
                let mut ticks = tokio::time::interval_at(
                    tokio::time::Instant::now() + UI_DELTA_CADENCE,
                    UI_DELTA_CADENCE,
                );
                ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let output = loop {
                    tokio::select! {
                        biased;
                        () = user_cancel.cancelled() => {
                            self.capture_run_diff(&run.id).await;
                            self.store.transition_run_state(&run.id, "CANCELLED").await?;
                            self.publish_state_changed(&run.id, "CANCELLED");
                            return Ok(());
                        }
                        () = daemon_shutdown.cancelled() => {
                            bail!("daemon shutting down during model inference");
                        }
                        res = &mut inference => break res?,
                        _ = ticks.tick() => {
                            let chunk = deltas.lock().unwrap_or_else(|err| err.into_inner()).pop();
                            if let Some((kind, delta)) = chunk {
                                self.publish_ui_delta(&run.agent_id, &run.id, expected_seq, kind, delta).await;
                            }
                        }
                    }
                };

                last_prompt_tokens = output.usage.prompt_tokens;

                let assistant_turn = CanonicalTurn {
                    role: Role::Assistant,
                    blocks: output.blocks.clone(),
                };
                let model_idem_key = format!("model:{}:{}:{}", run.id, expected_seq, step_idx);
                let model_step = self
                    .store
                    .append_step_with_steering(
                        &run.id,
                        "MODEL_TURN",
                        &model_idem_key,
                        Some(&output.model_id),
                        assistant_turn.clone(),
                        Some(&output.usage),
                        t0.elapsed().as_millis() as i64,
                        false,
                    )
                    .await?;

                let committed_seq = model_step.seq;
                self.publish_step_committed(model_step).await;

                let extracted_calls = Self::extract_tool_calls_from_turn(&assistant_turn);
                if output.stop_reason != StopReason::ToolUse || extracted_calls.is_empty() {
                    self.capture_run_diff(&run.id).await;
                    self.store
                        .transition_run_state(&run.id, "COMPLETED")
                        .await?;
                    self.publish_state_changed(&run.id, "COMPLETED");
                    if run.mode == RunMode::Mutating
                        && profile.agent.memory.consolidate_after_mutating_runs
                    {
                        let (store, run_id, worker, shutdown) = (
                            self.store.clone(),
                            run.id.clone(),
                            Arc::clone(&profile.worker_model),
                            daemon_shutdown.clone(),
                        );
                        tokio::spawn(async move {
                            tokio::select! {
                                () = shutdown.cancelled() => {}
                                result = crate::memory::consolidate(&store, &run_id, worker.as_ref()) => {
                                    if let Err(error) = result {
                                        warn!(%run_id, %error, "Post-run memory consolidation skipped");
                                    }
                                }
                            }
                        });
                    }
                    return Ok(());
                }

                (committed_seq, extracted_calls)
            };

            // ----------------------------------------------------------------
            // Stage 4: Policy & Approval Gate (House Rules)
            // ----------------------------------------------------------------
            let mut should_park_waiting = false;
            for (call_id, tool_name, args) in &tool_calls {
                let (decision, risk_summary) = effective_policy.evaluate(run.mode, tool_name, args);
                if decision == PolicyDecision::RequireApproval {
                    match self
                        .store
                        .get_approval_decision(&run.id, assistant_seq, call_id)
                        .await?
                    {
                        None => {
                            if tool_name == "skills.propose"
                                && crate::skills::SkillPack::proposal(args).is_err()
                            {
                                continue;
                            }
                            if tool_name == HOST_TOOL_ROUTINES_PROPOSE {
                                match parse_and_validate_proposed_routine(&run.agent_id, args) {
                                    Ok(ref spec) => {
                                        if self.store.get_routine(&spec.id).await?.is_some() {
                                            // Defer collision error to Stage 5 tool result instead of parking.
                                            continue;
                                        }
                                    }
                                    Err(_) => {
                                        // Defer validation error to Stage 5 tool result instead of parking.
                                        continue;
                                    }
                                }
                            }

                            let diff_preview = self
                                .compute_run_approval_diff(
                                    run,
                                    profile,
                                    repo_id,
                                    readonly_worktree,
                                    tool_name,
                                    args,
                                )
                                .await;
                            self.capture_run_diff(&run.id).await;
                            let approval = self
                                .store
                                .park_for_approval(
                                    &run.id,
                                    assistant_seq,
                                    call_id,
                                    tool_name,
                                    args,
                                    &risk_summary,
                                    profile.agent.policy.approval_ttl_ms,
                                    diff_preview.as_deref(),
                                )
                                .await?;

                            self.publish_event(RunStreamEvent::ApprovalRequested {
                                approval: approval.clone(),
                            });

                            if !profile.agent.policy.notify_webhooks.is_empty() {
                                let hook_payload = json!({
                                    "event": "approval_requested",
                                    "agent_id": run.agent_id,
                                    "run_id": run.id,
                                    "approval": approval,
                                });
                                fire_notify_webhooks(
                                    &self.http_client,
                                    &profile.agent.policy.notify_webhooks,
                                    &hook_payload,
                                )
                                .await;
                            }
                            should_park_waiting = true;
                        }
                        Some((state, _)) if state == "PENDING" => {
                            self.capture_run_diff(&run.id).await;
                            self.store
                                .transition_run_state(&run.id, "WAITING_APPROVAL")
                                .await?;
                            should_park_waiting = true;
                        }
                        _ => {}
                    }
                }
            }

            if should_park_waiting {
                self.publish_state_changed(&run.id, "WAITING_APPROVAL");
                return Ok(());
            }

            // ----------------------------------------------------------------
            // Stage 5: Tool Execution & Mid-Run Steering Drain
            // ----------------------------------------------------------------
            let tr_idem_key = format!("tool_results:{}:{}", run.id, assistant_seq);
            if self
                .store
                .find_step_by_idempotency(&tr_idem_key)
                .await?
                .is_some()
            {
                continue;
            }

            let t0 = Instant::now();
            let mut result_blocks = Vec::with_capacity(tool_calls.len());
            let mut turn_had_error = false;
            let turn_has_watch = tool_calls
                .iter()
                .any(|(_, name, _)| name == HOST_TOOL_WATCH_AND_SLEEP);
            let mut pending_watch_call: Option<ExtractedToolCall> = None;
            let step_seq = self.store.next_step_seq(&run.id).await?;
            let mut next_tool_delta = tokio::time::Instant::now();
            self.store
                .append_ui_event(
                    Some(&run.agent_id),
                    Some(&run.id),
                    UiSseEvent::RunStepStarted {
                        agent_id: run.agent_id.clone(),
                        run_id: run.id.clone(),
                        step_seq,
                        kind: "TOOL_RESULT".into(),
                        created_at: StateStore::now_ms(),
                    },
                )
                .await?;

            for (call_id, tool_name, args) in tool_calls {
                if user_cancel.is_cancelled() {
                    self.capture_run_diff(&run.id).await;
                    self.store
                        .transition_run_state(&run.id, "CANCELLED")
                        .await?;
                    self.publish_state_changed(&run.id, "CANCELLED");
                    return Ok(());
                }
                if daemon_shutdown.is_cancelled() {
                    bail!("daemon shutting down before tool execution");
                }

                let (decision, reason) = effective_policy.evaluate(run.mode, &tool_name, &args);
                if decision == PolicyDecision::Deny {
                    turn_had_error = true;
                    let msg = format!("POLICY_DENIED: {reason}");
                    if turn_has_watch {
                        self.store
                            .record_tool_receipt(&run.id, &call_id, &tool_name, &msg, true)
                            .await?;
                    }
                    result_blocks.push(ContentBlock::ToolResult {
                        tool_use_id: call_id,
                        content: msg,
                        is_error: true,
                    });
                    continue;
                }

                if decision == PolicyDecision::RequireApproval {
                    match self
                        .store
                        .get_approval_decision(&run.id, assistant_seq, &call_id)
                        .await?
                    {
                        Some((state, _)) if state == "APPROVED" => {}
                        Some((_state, note)) => {
                            turn_had_error = true;
                            let feedback = note
                                .filter(|n| !n.trim().is_empty())
                                .unwrap_or_else(|| "Rejected".to_string());
                            let msg = format!("USER_DENIED_ACTION: {feedback}");
                            if turn_has_watch {
                                self.store
                                    .record_tool_receipt(&run.id, &call_id, &tool_name, &msg, true)
                                    .await?;
                            }
                            result_blocks.push(ContentBlock::ToolResult {
                                tool_use_id: call_id,
                                content: msg,
                                is_error: true,
                            });
                            continue;
                        }
                        None => {
                            if tool_name == "skills.propose"
                                && let Err(err) = crate::skills::SkillPack::proposal(&args)
                            {
                                turn_had_error = true;
                                let msg = format!("TOOL_EXEC_ERROR: {err:#}");
                                if turn_has_watch {
                                    self.store
                                        .record_tool_receipt(
                                            &run.id, &call_id, &tool_name, &msg, true,
                                        )
                                        .await?;
                                }
                                result_blocks.push(ContentBlock::ToolResult {
                                    tool_use_id: call_id,
                                    content: msg,
                                    is_error: true,
                                });
                                continue;
                            }
                            if tool_name == HOST_TOOL_ROUTINES_PROPOSE {
                                let prop_err =
                                    match parse_and_validate_proposed_routine(&run.agent_id, &args)
                                    {
                                        Ok(spec) => {
                                            if self.store.get_routine(&spec.id).await?.is_some() {
                                                Some(format!(
                                                    "routine '{}' already exists",
                                                    spec.id
                                                ))
                                            } else {
                                                None
                                            }
                                        }
                                        Err(e) => Some(format!("{e:#}")),
                                    };
                                if let Some(err_detail) = prop_err {
                                    turn_had_error = true;
                                    let msg = format!("TOOL_EXEC_ERROR: {err_detail}");
                                    if turn_has_watch {
                                        self.store
                                            .record_tool_receipt(
                                                &run.id, &call_id, &tool_name, &msg, true,
                                            )
                                            .await?;
                                    }
                                    result_blocks.push(ContentBlock::ToolResult {
                                        tool_use_id: call_id,
                                        content: msg,
                                        is_error: true,
                                    });
                                    continue;
                                }
                            }

                            // Defensive fallback if approval row disappeared mid-turn
                            let diff_preview = self
                                .compute_run_approval_diff(
                                    run,
                                    profile,
                                    repo_id,
                                    readonly_worktree,
                                    &tool_name,
                                    &args,
                                )
                                .await;
                            self.capture_run_diff(&run.id).await;
                            let approval = self
                                .store
                                .park_for_approval(
                                    &run.id,
                                    assistant_seq,
                                    &call_id,
                                    &tool_name,
                                    &args,
                                    &reason,
                                    profile.agent.policy.approval_ttl_ms,
                                    diff_preview.as_deref(),
                                )
                                .await?;
                            self.publish_event(RunStreamEvent::ApprovalRequested { approval });
                            self.publish_state_changed(&run.id, "WAITING_APPROVAL");
                            return Ok(());
                        }
                    }
                }

                // Hard Invariant #4: Check SQLite tool receipt before dispatching so partial
                // multi-tool turns recovered after a crash never re-execute completed tools!
                if let Some((stored_output, stored_is_error)) =
                    self.store.get_tool_receipt(&run.id, &call_id).await?
                {
                    if stored_is_error {
                        turn_had_error = true;
                    }
                    result_blocks.push(ContentBlock::ToolResult {
                        tool_use_id: call_id,
                        content: stored_output,
                        is_error: stored_is_error,
                    });
                    continue;
                }

                if tool_name == HOST_TOOL_WATCH_AND_SLEEP {
                    if pending_watch_call.is_none() {
                        // Defer watch registration until all sibling tools in this turn have
                        // executed and recorded their receipts.
                        pending_watch_call = Some((call_id, tool_name, args));
                    } else {
                        turn_had_error = true;
                        let dup_err =
                            "TOOL_EXEC_ERROR: only one events.watch_and_sleep call may be active per turn";
                        self.store
                            .record_tool_receipt(&run.id, &call_id, &tool_name, dup_err, true)
                            .await?;
                        result_blocks.push(ContentBlock::ToolResult {
                            tool_use_id: call_id,
                            content: dup_err.to_string(),
                            is_error: true,
                        });
                    }
                    continue;
                }

                let call_cancel = CancellationToken::new();
                let cancel_watcher = {
                    let u = user_cancel.clone();
                    let d = daemon_shutdown.clone();
                    let c = call_cancel.clone();
                    tokio::spawn(async move {
                        tokio::select! {
                            () = u.cancelled() => c.cancel(),
                            () = d.cancelled() => c.cancel(),
                        }
                    })
                };

                let call_ctx = ToolCallContext {
                    agent_id: run.agent_id.clone(),
                    run_id: run.id.clone(),
                    mode: run.mode,
                    repo_id: repo_id.map(str::to_string),
                    readonly_worktree: readonly_worktree.map(Path::to_path_buf),
                    call_id: call_id.clone(),
                    cancel: call_cancel,
                };

                let dispatch_res = self
                    .dispatch_with_ui_output(
                        &call_ctx,
                        &tool_name,
                        &args,
                        step_seq,
                        &mut next_tool_delta,
                    )
                    .await;
                cancel_watcher.abort();

                if user_cancel.is_cancelled() {
                    self.capture_run_diff(&run.id).await;
                    self.store
                        .transition_run_state(&run.id, "CANCELLED")
                        .await?;
                    self.publish_state_changed(&run.id, "CANCELLED");
                    return Ok(());
                }
                if daemon_shutdown.is_cancelled() && dispatch_res.is_err() {
                    bail!("daemon shutting down during tool execution");
                }

                match dispatch_res {
                    Ok(output) => {
                        self.store
                            .record_tool_receipt(&run.id, &call_id, &tool_name, &output, false)
                            .await?;
                        result_blocks.push(ContentBlock::ToolResult {
                            tool_use_id: call_id,
                            content: output,
                            is_error: false,
                        });
                    }
                    Err(err) => {
                        turn_had_error = true;
                        let err_text = format!("TOOL_EXEC_ERROR: {err:#}");
                        self.store
                            .record_tool_receipt(&run.id, &call_id, &tool_name, &err_text, true)
                            .await?;
                        result_blocks.push(ContentBlock::ToolResult {
                            tool_use_id: call_id,
                            content: err_text,
                            is_error: true,
                        });
                    }
                }
            }

            if let Some((watch_call_id, watch_tool_name, watch_args)) = pending_watch_call {
                match self.mcp_events.as_ref() {
                    Some(sup) => {
                        self.capture_run_diff(&run.id).await;
                        match sup
                            .register_run_watch(
                                &run.agent_id,
                                &run.id,
                                run.mode,
                                &watch_call_id,
                                &watch_args,
                            )
                            .await
                        {
                            Ok(_sub_row) => {
                                // `register_run_watch` atomically inserted the ACTIVE one-shot
                                // subscription and transitioned `runs.state = 'SLEEPING'` without
                                // committing `TOOL_RESULT` yet (`WP-9` Section 6.2).
                                self.publish_state_changed(&run.id, "SLEEPING");
                                return Ok(());
                            }
                            Err(err) => {
                                turn_had_error = true;
                                let err_text = format!("TOOL_EXEC_ERROR: {err:#}");
                                self.store
                                    .record_tool_receipt(
                                        &run.id,
                                        &watch_call_id,
                                        &watch_tool_name,
                                        &err_text,
                                        true,
                                    )
                                    .await?;
                                result_blocks.push(ContentBlock::ToolResult {
                                    tool_use_id: watch_call_id,
                                    content: err_text,
                                    is_error: true,
                                });
                            }
                        }
                    }
                    None => {
                        turn_had_error = true;
                        let err_text =
                            "TOOL_EXEC_ERROR: MCP event supervisor is not configured on host";
                        self.store
                            .record_tool_receipt(
                                &run.id,
                                &watch_call_id,
                                &watch_tool_name,
                                err_text,
                                true,
                            )
                            .await?;
                        result_blocks.push(ContentBlock::ToolResult {
                            tool_use_id: watch_call_id,
                            content: err_text.to_string(),
                            is_error: true,
                        });
                    }
                }
            }

            if turn_had_error {
                consecutive_tool_errors += 1;
            } else {
                consecutive_tool_errors = 0;
            }

            let tr_step = self
                .store
                .append_step_with_steering(
                    &run.id,
                    "TOOL_RESULT",
                    &tr_idem_key,
                    None,
                    CanonicalTurn {
                        role: Role::User,
                        blocks: result_blocks,
                    },
                    None,
                    t0.elapsed().as_millis() as i64,
                    true,
                )
                .await?;

            self.publish_step_committed(tr_step).await;
            self.store
                .renew_lease(&run.id, profile.agent.lease_ms)
                .await?;
        }

        // --------------------------------------------------------------------
        // Stage 6: Wake Budget Yield
        // --------------------------------------------------------------------
        self.capture_run_diff(&run.id).await;
        self.store.transition_run_state(&run.id, "SLEEPING").await?;
        self.publish_state_changed(&run.id, "SLEEPING");
        Ok(())
    }

    async fn publish_ui_delta(
        &self,
        agent_id: &str,
        run_id: &str,
        step_seq: i64,
        kind: UiDeltaKind,
        delta: String,
    ) {
        if let Err(error) = self
            .store
            .append_ui_event(
                Some(agent_id),
                Some(run_id),
                UiSseEvent::RunStepDelta {
                    agent_id: agent_id.to_owned(),
                    run_id: run_id.to_owned(),
                    step_seq,
                    kind,
                    delta,
                },
            )
            .await
        {
            warn!(%run_id, %step_seq, %error, "Could not persist a UI preview delta");
        }
    }

    async fn dispatch_with_ui_output(
        &self,
        ctx: &ToolCallContext,
        tool_name: &str,
        args: &Value,
        step_seq: i64,
        next_delta: &mut tokio::time::Instant,
    ) -> Result<String> {
        let deltas = Arc::new(StdMutex::new(DeltaBuffer::default()));
        let callback = {
            let deltas = Arc::clone(&deltas);
            Arc::new(move |kind: &str, text: &str| {
                let kind = match kind {
                    "stdout" => UiDeltaKind::Stdout,
                    "stderr" => UiDeltaKind::Stderr,
                    _ => return,
                };
                deltas
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .push(kind, text);
            })
        };
        let dispatch = crate::croft::with_tool_output(
            callback,
            self.tool_router.dispatch(ctx, tool_name, args),
        );
        tokio::pin!(dispatch);
        let result = loop {
            tokio::select! {
                result = &mut dispatch => break result,
                () = tokio::time::sleep_until(*next_delta) => {
                    let chunk = deltas.lock().unwrap_or_else(|err| err.into_inner()).pop();
                    if let Some((kind, delta)) = chunk {
                        self.publish_ui_delta(&ctx.agent_id, &ctx.run_id, step_seq, kind, delta).await;
                    }
                    *next_delta = tokio::time::Instant::now() + UI_DELTA_CADENCE;
                }
            }
        };
        // Fast calls may finish before the timer gets a turn. Give each stream's
        // remaining chunk a slot in the same cadence before committing the result.
        loop {
            let chunk = deltas.lock().unwrap_or_else(|err| err.into_inner()).pop();
            let Some((kind, delta)) = chunk else {
                break;
            };
            tokio::select! {
                biased;
                () = ctx.cancel.cancelled() => break,
                () = tokio::time::sleep_until(*next_delta) => {}
            }
            self.publish_ui_delta(&ctx.agent_id, &ctx.run_id, step_seq, kind, delta).await;
            *next_delta = tokio::time::Instant::now() + UI_DELTA_CADENCE;
        }
        result
    }

    async fn compute_run_approval_diff(
        &self,
        run: &ActiveRun,
        profile: &AgentOrchestratorProfile,
        repo_id: Option<&str>,
        readonly_worktree: Option<&Path>,
        tool_name: &str,
        args: &Value,
    ) -> Option<String> {
        let ws_dir = if run.mode == RunMode::Readonly
            && let Some(wt) = readonly_worktree
        {
            wt.to_path_buf()
        } else {
            primary_workspace_dir(&self.workspace_root, &run.agent_id)
        };

        let requested_repo_id = args
            .get("repo_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(repo_id);

        let repo_cfg = requested_repo_id
            .and_then(|rid| profile.agent.repos.iter().find(|r| r.id == rid))
            .or_else(|| profile.agent.repos.first());

        let default_branch = repo_cfg.and_then(|r| r.watch_branches.first().map(String::as_str));
        compute_approval_diff_preview(&ws_dir, default_branch, tool_name, args).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_acp_run_loop(
        &self,
        run: &ActiveRun,
        profile: &AgentOrchestratorProfile,
        acp: &AcpProvider,
        repo_id: Option<&str>,
        readonly_worktree: Option<&Path>,
        allowed_tools: &[feno_protocol::ToolSpec],
        effective_policy: Arc<dyn PolicyEvaluator>,
        system_instructions: &str,
        repo_map: &str,
        active_goal_and_notes: &str,
        user_cancel: &CancellationToken,
        daemon_shutdown: &CancellationToken,
    ) -> Result<()> {
        if user_cancel.is_cancelled() {
            self.capture_run_diff(&run.id).await;
            self.store
                .transition_run_state(&run.id, "CANCELLED")
                .await?;
            self.publish_state_changed(&run.id, "CANCELLED");
            return Ok(());
        }
        if daemon_shutdown.is_cancelled() {
            bail!("daemon shutting down");
        }

        let _permit = profile.worker_model.acquire_concurrency_permit().await?;

        if let Some(steer_step) = self.store.drain_pending_steering_as_step(&run.id).await? {
            self.publish_step_committed(steer_step).await;
        }
        let active_steps = self.store.load_active_steps(&run.id).await?;
        let prior_turns: Vec<CanonicalTurn> = active_steps.into_iter().map(|s| s.turn).collect();

        let initial_prompt = build_acp_initial_prompt(
            system_instructions,
            repo_map,
            active_goal_and_notes,
            &prior_turns,
        );

        let primary_ws = self.primary_workspace(&run.agent_id);
        let workspace_dir = match readonly_worktree {
            Some(wt) => wt.to_path_buf(),
            None => {
                std::fs::create_dir_all(&primary_ws)?;
                primary_ws
            }
        };

        let bridge_ctx = AcpBridgeContext {
            store: self.store.clone(),
            tool_router: Arc::clone(&self.tool_router),
            policy: effective_policy,
            allowed_tools: allowed_tools.to_vec(),
            agent_id: run.agent_id.clone(),
            run_id: run.id.clone(),
            mode: run.mode,
            repo_id: repo_id.map(str::to_string),
            readonly_worktree: readonly_worktree.map(Path::to_path_buf),
            approval_ttl_ms: profile.agent.policy.approval_ttl_ms,
            notify_webhooks: profile.agent.policy.notify_webhooks.clone(),
            http_client: self.http_client.clone(),
            event_bus: self.event_bus.clone(),
            wake_signal: Arc::clone(&self.wake_signal),
            user_cancel: user_cancel.clone(),
            daemon_shutdown: daemon_shutdown.clone(),
        };

        let socket_dir = self.socket_dir.clone();

        acp.run_worker_session(
            bridge_ctx,
            Arc::clone(&self.croft),
            workspace_dir,
            initial_prompt,
            socket_dir,
        )
        .await?;

        if user_cancel.is_cancelled() {
            self.capture_run_diff(&run.id).await;
            self.store
                .transition_run_state(&run.id, "CANCELLED")
                .await?;
            self.publish_state_changed(&run.id, "CANCELLED");
            return Ok(());
        }

        self.capture_run_diff(&run.id).await;
        self.store
            .transition_run_state(&run.id, "COMPLETED")
            .await?;
        self.publish_state_changed(&run.id, "COMPLETED");

        if run.mode == RunMode::Mutating && profile.agent.memory.consolidate_after_mutating_runs {
            let (store, run_id, worker, shutdown) = (
                self.store.clone(),
                run.id.clone(),
                Arc::clone(&profile.worker_model),
                daemon_shutdown.clone(),
            );
            tokio::spawn(async move {
                tokio::select! {
                    () = shutdown.cancelled() => {}
                    result = crate::memory::consolidate(&store, &run_id, worker.as_ref()) => {
                        if let Err(error) = result {
                            warn!(%run_id, %error, "Post-run memory consolidation skipped");
                        }
                    }
                }
            });
        }

        Ok(())
    }

    async fn compact_older_context(
        &self,
        run_id: &str,
        profile: &AgentOrchestratorProfile,
        active_steps: &[ActiveStep],
        split_idx: usize,
        user_cancel: &CancellationToken,
        daemon_shutdown: &CancellationToken,
    ) -> Result<Option<RunStepDto>> {
        let Some(cutoff_seq) = active_steps[..split_idx]
            .iter()
            .filter(|s| s.kind != "COMPACTION")
            .map(|s| s.seq)
            .max()
        else {
            return Ok(None);
        };

        let mut summary_turns: Vec<CanonicalTurn> = active_steps[..split_idx]
            .iter()
            .map(|s| s.turn.clone())
            .collect();
        summary_turns.push(CanonicalTurn::user_text(
            "Summarize completed actions, modified file paths, key findings, and remaining blockers into concise technical bullet points.",
        ));

        let payload = ContextPayload {
            system_instructions:
                "You create lossless technical execution checkpoints for an autonomous coding agent."
                    .to_string(),
            repo_map: String::new(),
            active_goal_and_notes: String::new(),
            tools: Vec::new(),
            turns: summary_turns,
            max_output_tokens: profile.compactor_profile.max_output_tokens.min(1024),
            temperature: 0.0,
            prompt_cache_key: None,
        };

        let summary_out = tokio::select! {
            biased;
            () = user_cancel.cancelled() => return Ok(None),
            () = daemon_shutdown.cancelled() => bail!("daemon shutting down during compaction"),
            res = profile.compactor_model.complete(&payload) => res.context("compactor_model failed")?,
        };

        let summary_text = summary_out
            .blocks
            .into_iter()
            .filter_map(|b| match b {
                ContentBlock::Text { text } => Some(text),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");

        let comp_step = self
            .store
            .compact_older_steps(run_id, cutoff_seq, summary_text.trim())
            .await?;
        Ok(Some(comp_step))
    }

    fn extract_unanswered_tool_calls(
        steps: &[ActiveStep],
    ) -> Option<(i64, Vec<ExtractedToolCall>)> {
        let last = steps.last()?;
        if last.turn.role != Role::Assistant {
            return None;
        }
        let calls = Self::extract_tool_calls_from_turn(&last.turn);
        if calls.is_empty() {
            None
        } else {
            Some((last.seq, calls))
        }
    }

    fn extract_tool_calls_from_turn(turn: &CanonicalTurn) -> Vec<ExtractedToolCall> {
        turn.blocks
            .iter()
            .filter_map(|b| match b {
                ContentBlock::ToolUse { id, name, input } => {
                    Some((id.clone(), name.clone(), input.clone()))
                }
                _ => None,
            })
            .collect()
    }

    async fn trailing_consecutive_tool_errors(store: &StateStore, run_id: &str) -> Result<u32> {
        let steps = store.load_active_steps(run_id).await?;
        let mut count = 0_u32;
        for step in steps.iter().rev() {
            if step.kind != "TOOL_RESULT" {
                continue;
            }
            let had_err = step.turn.blocks.iter().any(|b| {
                matches!(
                    b,
                    ContentBlock::ToolResult {
                        is_error: true,
                        ..
                    }
                )
            });
            if had_err {
                count += 1;
            } else {
                break;
            }
        }
        Ok(count)
    }
}

#[derive(Default)]
struct DeltaBuffer {
    chunks: VecDeque<(UiDeltaKind, String)>,
    bytes: usize,
}

impl DeltaBuffer {
    fn push(&mut self, kind: UiDeltaKind, delta: &str) {
        // Full output is in the committed step; cap the transient preview if a provider
        // delivers data faster than the UI cadence can publish it.
        if delta.is_empty() || delta.len() > 256 * 1024 - self.bytes {
            return;
        }
        self.bytes += delta.len();
        if let Some((_, text)) = self.chunks.iter_mut().find(|(pending, _)| *pending == kind) {
            text.push_str(delta);
        } else {
            self.chunks.push_back((kind, delta.to_owned()));
        }
    }

    fn pop(&mut self) -> Option<(UiDeltaKind, String)> {
        let chunk = self.chunks.pop_front()?;
        self.bytes -= chunk.1.len();
        Some(chunk)
    }
}

const MAX_DIFF_BYTES: usize = 4 * 1024 * 1024;

async fn git_output(
    workspace: &Path,
    args: &[&OsStr],
    allow_difference: bool,
) -> Result<Vec<u8>> {
    let mut child = Command::new("git")
        .arg("-C")
        .arg(workspace)
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let mut output = Vec::new();
    let Some(stdout) = child.stdout.take() else {
        bail!("git diff stdout unavailable")
    };
    stdout
        .take((MAX_DIFF_BYTES + 1) as u64)
        .read_to_end(&mut output)
        .await?;
    anyhow::ensure!(
        output.len() <= MAX_DIFF_BYTES,
        "run diff exceeds output limit"
    );
    let status = child.wait().await?;
    anyhow::ensure!(
        status.success() || (allow_difference && status.code() == Some(1)),
        "git command failed"
    );
    Ok(output)
}

async fn git_run_diff(workspace: &Path, run_id: &str, base: &str) -> Result<RunDiffResponse> {
    // A sandbox without a repository has nothing to diff. Never let git walk up
    // from its workspace and accidentally expose a containing repository.
    if !workspace.join(".git").exists() {
        return Ok(RunDiffResponse {
            run_id: run_id.to_owned(),
            patch: String::new(),
            files: Vec::new(),
        });
    }
    anyhow::ensure!(
        matches!(base.len(), 40 | 64) && base.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "run has no valid git base commit"
    );
    let tracked = |format: &'static str| async move {
        let args = [
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-color",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            "--find-renames",
            "-z",
            format,
            base,
            "--",
        ];
        git_output(workspace, &args.map(OsStr::new), false).await
    };
    let untracked_args = ["ls-files", "-z", "--others", "--exclude-standard", "--"].map(OsStr::new);
    let (patch, names, numstat, untracked) = tokio::try_join!(
        tracked("--patch"),
        tracked("--name-status"),
        tracked("--numstat"),
        git_output(workspace, &untracked_args, false),
    )?;
    let mut patch = String::from_utf8_lossy(&patch).into_owned();
    let mut files = parse_diff_files(&names, &numstat)?;

    for path in untracked
        .split(|byte| *byte == 0)
        .filter(|path| !path.is_empty())
    {
        let path_os = OsStr::from_bytes(path);
        let file = workspace.join(path_os);
        let metadata = match tokio::fs::symlink_metadata(&file).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        if !metadata.is_file() && !metadata.is_symlink() {
            continue;
        }
        let args = [
            "diff",
            "--no-index",
            "--no-ext-diff",
            "--no-textconv",
            "--no-color",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            "--",
            "/dev/null",
        ];
        let mut args = args.map(OsStr::new).to_vec();
        args.push(path_os);
        let change = git_output(workspace, &args, true).await?;
        let change = String::from_utf8_lossy(&change);
        anyhow::ensure!(
            patch.len() + change.len() <= MAX_DIFF_BYTES,
            "run diff exceeds output limit"
        );
        let additions = change
            .lines()
            .skip_while(|line| !line.starts_with("@@ "))
            .filter(|line| line.starts_with('+'))
            .count();
        patch.push_str(&change);
        files.push(RunDiffFile {
            path: String::from_utf8_lossy(path).into_owned(),
            old_path: None,
            status: RunDiffStatus::Added,
            additions: additions as u64,
            deletions: 0,
        });
    }
    Ok(RunDiffResponse {
        run_id: run_id.to_owned(),
        patch,
        files,
    })
}

fn parse_diff_files(names: &[u8], numstat: &[u8]) -> Result<Vec<RunDiffFile>> {
    let mut counts = HashMap::new();
    let mut fields = numstat
        .split(|byte| *byte == 0)
        .filter(|field| !field.is_empty());
    while let Some(entry) = fields.next() {
        let mut columns = entry.splitn(3, |byte| *byte == b'\t');
        let additions = columns.next().context("missing diff additions")?;
        let deletions = columns.next().context("missing diff deletions")?;
        let mut path = columns.next().context("missing diff path")?;
        if path.is_empty() {
            fields.next().context("missing old diff path")?;
            path = fields.next().context("missing new diff path")?;
        }
        let count = |value| {
            std::str::from_utf8(value)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
        };
        counts.insert(path, (count(additions), count(deletions)));
    }

    let mut result = Vec::new();
    let mut fields = names
        .split(|byte| *byte == 0)
        .filter(|field| !field.is_empty());
    while let Some(code) = fields.next() {
        let first = fields.next().context("missing diff file name")?;
        let (path, old_path) = if matches!(code[0], b'R' | b'C') {
            (
                fields.next().context("missing renamed diff file name")?,
                Some(first),
            )
        } else {
            (first, None)
        };
        let status = match code[0] {
            b'A' => RunDiffStatus::Added,
            b'M' => RunDiffStatus::Modified,
            b'D' => RunDiffStatus::Deleted,
            b'R' => RunDiffStatus::Renamed,
            b'C' => RunDiffStatus::Copied,
            b'T' => RunDiffStatus::TypeChanged,
            b'U' => RunDiffStatus::Unmerged,
            _ => RunDiffStatus::Unknown,
        };
        let (additions, deletions) = counts.get(path).copied().unwrap_or_default();
        result.push(RunDiffFile {
            path: String::from_utf8_lossy(path).into_owned(),
            old_path: old_path.map(|old| String::from_utf8_lossy(old).into_owned()),
            status,
            additions,
            deletions,
        });
    }
    Ok(result)
}

async fn checkout_detached_ref(wt_path: &Path, requested_ref: &str) -> Result<String> {
    // Some context providers expose a virtual worktree and have no Git metadata.
    if !wt_path.join(".git").exists() {
        return Ok(requested_ref.to_string());
    }

    let rev = tokio::process::Command::new("git")
        .arg("-C")
        .arg(wt_path)
        .args([
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{requested_ref}^{{commit}}"),
        ])
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .output()
        .await?;
    anyhow::ensure!(
        rev.status.success(),
        "could not resolve worktree ref '{requested_ref}'"
    );
    let sha = std::str::from_utf8(&rev.stdout)?.trim();
    let checkout = tokio::process::Command::new("git")
        .arg("-C")
        .arg(wt_path)
        .args(["checkout", "--detach", "--force", sha])
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .status()
        .await?;
    anyhow::ensure!(
        checkout.success(),
        "could not check out routine worktree ref '{requested_ref}'"
    );
    Ok(sha.to_string())
}

#[cfg(test)]
mod ui_tests {
    use super::*;
    use crate::{
        context::ZeroVectorContextEngine,
        croft::{CroftEndpoint, CroftTransport, podman::PodmanCroftManager},
    };
    use feno_protocol::ToolSpec;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::UnixListener,
        sync::oneshot,
    };

    struct ShellRouter(CroftTransport);

    #[async_trait::async_trait]
    impl ToolRouter for ShellRouter {
        async fn tool_specs(&self, _: &str, _: RunMode) -> Result<Vec<ToolSpec>> {
            Ok(Vec::new())
        }

        async fn dispatch(
            &self,
            ctx: &ToolCallContext,
            name: &str,
            args: &Value,
        ) -> Result<String> {
            Ok(self.0.call_tool(name, &ctx.call_id, args, Duration::from_secs(2), ctx.cancel.clone())
                .await?.combined_text())
        }
    }

    #[tokio::test]
    async fn croft_stdout_and_stderr_reach_the_ui_step_stream() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let socket = root.join("stdio.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let (finish, wait_to_finish) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (input, mut output) = stream.into_split();
            let mut input = BufReader::new(input).lines();
            let request: Value = serde_json::from_str(&input.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(request["params"]["_meta"]["feno/toolOutput"], true);
            for (stream, text) in [("stdout", "out"), ("stderr", "err"), ("stdout", "put")] {
                let notification = json!({"jsonrpc": "2.0", "method": "notifications/feno.tool_output",
                    "params": { "requestId": request["id"], "stream": stream, "text": text }});
                output.write_all(format!("{notification}\n").as_bytes()).await.unwrap();
            }
            wait_to_finish.await.unwrap();
            let response = json!({"jsonrpc": "2.0", "id": request["id"], "result": {
                "content": [{"type": "text", "text": "combined final result"}], "isError": false,
            }});
            output.write_all(format!("{response}\n").as_bytes()).await.unwrap();
        });
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        let orchestrator = Orchestrator::new(
            store.clone(), Vec::new(),
            Arc::new(ZeroVectorContextEngine::new(store.clone(), root.clone(), root.clone(), &[])),
            Arc::new(PodmanCroftManager::new(root.clone(), root.clone(), Vec::new()).unwrap()),
            Arc::new(ShellRouter(CroftTransport::new(CroftEndpoint::Unix(socket)))),
            root, Client::new(), Arc::new(Notify::new()),
        );
        let ctx = ToolCallContext {
            agent_id: "agent".into(), run_id: "run".into(), mode: RunMode::Readonly, repo_id: None,
            readonly_worktree: None, call_id: "tool-call".into(), cancel: CancellationToken::new(),
        };
        let mut signal = store.subscribe_ui_events();
        let mut next = tokio::time::Instant::now();
        let execution = orchestrator.dispatch_with_ui_output(&ctx, "shell.exec", &Value::Null, 7, &mut next);
        let first_event = async {
            tokio::time::timeout(Duration::from_secs(2), signal.recv()).await.unwrap().unwrap();
            let page = store.ui_events_page(Some(0)).await.unwrap();
            assert_eq!(page.events[0].event_type, "run.step_delta");
            let data: Value = serde_json::from_str(&page.events[0].payload_json).unwrap();
            assert_eq!(data["kind"], "stdout");
            finish.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(execution, first_event);
        assert_eq!(result.unwrap(), "combined final result");
        server.await.unwrap();

        let page = store.ui_events_page(Some(0)).await.unwrap();
        let mut stdout = String::new();
        let mut stderr = String::new();
        for row in page.events {
            let data: Value = serde_json::from_str(&row.payload_json).unwrap();
            assert_eq!(data["agent_id"], "agent");
            assert_eq!(data["run_id"], "run");
            assert_eq!(data["step_seq"], 7);
            let stream = match data["kind"].as_str().unwrap() {
                "stdout" => &mut stdout,
                "stderr" => &mut stderr,
                other => panic!("unexpected stream: {other}"),
            };
            stream.push_str(data["delta"].as_str().unwrap());
        }
        assert_eq!(stdout, "output");
        assert_eq!(stderr, "err");
    }

    #[test]
    fn output_preview_coalesces_each_stream_under_the_buffer_limit() {
        let mut buffer = DeltaBuffer::default();
        buffer.push(UiDeltaKind::Stdout, "out");
        buffer.push(UiDeltaKind::Stderr, "warning");
        buffer.push(UiDeltaKind::Stdout, "put");
        buffer.push(UiDeltaKind::Stdout, &"z".repeat(256 * 1024));
        assert_eq!(buffer.pop(), Some((UiDeltaKind::Stdout, "output".into())));
        assert_eq!(buffer.pop(), Some((UiDeltaKind::Stderr, "warning".into())));
        assert_eq!(buffer.pop(), None);
    }

    async fn git(workspace: &Path, args: &[&str]) -> String {
        let args = args.iter().map(OsStr::new).collect::<Vec<_>>();
        let output = git_output(workspace, &args, false).await.unwrap();
        String::from_utf8(output).unwrap().trim().to_owned()
    }

    #[tokio::test]
    async fn run_diff_includes_committed_staged_unstaged_and_new_files() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path();
        git(workspace, &["init"]).await;
        tokio::fs::write(workspace.join("tracked.txt"), "first\n")
            .await
            .unwrap();
        tokio::fs::write(workspace.join("old name.txt"), "rename unchanged\n")
            .await
            .unwrap();
        tokio::fs::write(workspace.join(".gitignore"), "*.ignore\n")
            .await
            .unwrap();
        git(workspace, &["add", "."]).await;
        git(
            workspace,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-m",
                "base",
            ],
        )
        .await;
        let base = git(workspace, &["rev-parse", "HEAD"]).await;
        git(workspace, &["mv", "old name.txt", "new name.txt"]).await;
        git(
            workspace,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-m",
                "rename",
            ],
        )
        .await;
        tokio::fs::write(workspace.join("tracked.txt"), "first\nsecond\n")
            .await
            .unwrap();
        git(workspace, &["add", "tracked.txt"]).await;
        tokio::fs::write(workspace.join("tracked.txt"), "first\nsecond\nthird\n")
            .await
            .unwrap();
        tokio::fs::write(workspace.join("new\tfile.txt"), "new line\n")
            .await
            .unwrap();
        tokio::fs::write(workspace.join("secret.ignore"), "ignored")
            .await
            .unwrap();

        let diff = git_run_diff(workspace, "run", &base).await.unwrap();
        assert_eq!(diff.run_id, "run");
        assert!(diff.patch.contains("+third") && diff.patch.contains("+new line"));
        assert!(!diff.patch.contains("secret.ignore"));
        let file = |path| diff.files.iter().find(|file| file.path == path).unwrap();
        assert_eq!(file("tracked.txt").additions, 2);
        assert_eq!(file("new\tfile.txt").status, RunDiffStatus::Added);
        assert_eq!(file("new\tfile.txt").additions, 1);
        assert_eq!(file("new name.txt").status, RunDiffStatus::Renamed);
        assert_eq!(
            file("new name.txt").old_path.as_deref(),
            Some("old name.txt")
        );
    }
}
