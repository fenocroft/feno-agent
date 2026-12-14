pub mod filter;
pub mod loader;
pub mod template;
pub mod tools;

use crate::{
    ModelProvider,
    ingress::parse_triage_verdict,
    orchestrator::Orchestrator,
    routines::{
        filter::evaluate_filter_predicates,
        loader::{spawn_playbook_dir_watcher, sync_routines_dir_once, sync_toml_routines_once},
        template::{
            format_epoch_ms_iso, render_partition_key, render_routine_prompt,
            render_untrusted_event_batch_xml, render_worktree_ref,
        },
    },
    store::{
        CreateRoutineRunSpec, RoutineBatchRecord, RoutineRecord, RoutineStoreError,
        StagedRoutineEvent, StateStore,
    },
};
use anyhow::{Context, Result, anyhow};
use feno_protocol::{
    AgentConfig, CanonicalTurn, ConcurrencyMode, ContentBlock, ContextPayload, FenoConfig,
    FireRoutineRequest, FireRoutineResponse, MisfirePolicy, RoutineOrigin, RoutineStatus, RunMode,
    RunStreamEvent, TriageBehavior, TriggerSpec, clamp_run_mode, compute_next_cron_fire_ms,
    expand_path,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock, Weak},
    time::Duration,
};
use tokio::{
    sync::{Mutex as TokioMutex, Notify},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

const ROUTINE_GATE_SYSTEM_PROMPT: &str = "\
You are the Routine Triage Gate for `fenod`.
Inspect the coalesced event batch for this scheduled/event-driven routine playbook and decide whether the routine should launch a run.
Respond ONLY with a single JSON object matching this exact schema (no markdown fences, no commentary):
{\"wake\": boolean, \"mode\": \"mutating\" | \"readonly\", \"goal\": \"concise 1-sentence goal\", \"reason\": \"short justification\"}";

#[derive(Debug, Clone)]
pub struct RoutineEngineOptions {
    pub tick_interval: Duration,
    pub queue_poll_interval_ms: i64,
    pub misfire_threshold_ms: i64,
}

impl Default for RoutineEngineOptions {
    fn default() -> Self {
        Self {
            tick_interval: Duration::from_millis(1_000),
            queue_poll_interval_ms: 2_000,
            misfire_threshold_ms: 60_000,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct RoutineTickOutcome {
    pub spawned_run_ids: Vec<String>,
    pub steered_run_ids: Vec<String>,
    pub cancelled_run_ids: Vec<String>,
    pub skipped_misfires: usize,
}

struct RoutineAgentsSnapshot {
    agents: HashMap<String, AgentConfig>,
    agent_configs_list: Vec<AgentConfig>,
    gate_models: HashMap<String, Arc<dyn ModelProvider>>,
}

pub struct RoutineEngine {
    store: StateStore,
    snapshot: StdRwLock<RoutineAgentsSnapshot>,
    routines_dir: Option<PathBuf>,
    wake_signal: Arc<Notify>,
    flush_notify: Arc<Notify>,
    flush_lock: TokioMutex<()>,
    orchestrator: StdMutex<Option<Weak<Orchestrator>>>,
    options: RoutineEngineOptions,
}

impl RoutineEngine {
    pub fn new(
        store: StateStore,
        agents: &[AgentConfig],
        gate_models: HashMap<String, Arc<dyn ModelProvider>>,
        routines_dir: Option<PathBuf>,
        wake_signal: Arc<Notify>,
    ) -> Arc<Self> {
        Self::with_options(
            store,
            agents,
            gate_models,
            routines_dir,
            wake_signal,
            RoutineEngineOptions::default(),
        )
    }

    pub fn with_options(
        store: StateStore,
        agents: &[AgentConfig],
        gate_models: HashMap<String, Arc<dyn ModelProvider>>,
        routines_dir: Option<PathBuf>,
        wake_signal: Arc<Notify>,
        options: RoutineEngineOptions,
    ) -> Arc<Self> {
        let mut agent_map = HashMap::with_capacity(agents.len());
        for a in agents {
            agent_map.insert(a.id.clone(), a.clone());
        }
        Arc::new(Self {
            store,
            snapshot: StdRwLock::new(RoutineAgentsSnapshot {
                agents: agent_map,
                agent_configs_list: agents.to_vec(),
                gate_models,
            }),
            routines_dir,
            wake_signal,
            flush_notify: Arc::new(Notify::new()),
            flush_lock: TokioMutex::new(()),
            orchestrator: StdMutex::new(None),
            options,
        })
    }

    pub fn reload_config(
        &self,
        cfg: &FenoConfig,
        providers: &HashMap<String, Arc<dyn ModelProvider>>,
    ) -> Result<()> {
        let mut agent_map = HashMap::with_capacity(cfg.agents.len());
        let mut gate_models = HashMap::with_capacity(cfg.agents.len());
        for agent in &cfg.agents {
            let prov = providers.get(&agent.gate_model).cloned().ok_or_else(|| {
                anyhow!(
                    "agent '{}' gate_model '{}' missing from provider registry",
                    agent.id,
                    agent.gate_model
                )
            })?;
            agent_map.insert(agent.id.clone(), agent.clone());
            gate_models.insert(agent.id.clone(), prov);
        }
        *self.snapshot.write().unwrap() = RoutineAgentsSnapshot {
            agents: agent_map,
            agent_configs_list: cfg.agents.clone(),
            gate_models,
        };
        Ok(())
    }

    pub fn from_config(
        store: StateStore,
        cfg: &FenoConfig,
        providers: &HashMap<String, Arc<dyn ModelProvider>>,
        wake_signal: Arc<Notify>,
    ) -> Result<Arc<Self>> {
        let mut gate_models = HashMap::with_capacity(cfg.agents.len());
        for agent in &cfg.agents {
            let prov = providers.get(&agent.gate_model).cloned().ok_or_else(|| {
                anyhow!(
                    "agent '{}' gate_model '{}' missing from provider registry",
                    agent.id,
                    agent.gate_model
                )
            })?;
            gate_models.insert(agent.id.clone(), prov);
        }
        let routines_dir = cfg
            .daemon
            .routines_dir
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(expand_path);

        Ok(Self::new(
            store,
            &cfg.agents,
            gate_models,
            routines_dir,
            wake_signal,
        ))
    }

    pub fn attach_orchestrator(&self, orchestrator: &Arc<Orchestrator>) {
        *self.orchestrator.lock().unwrap_or_else(|e| e.into_inner()) =
            Some(Arc::downgrade(orchestrator));
    }

    fn orchestrator(&self) -> Option<Arc<Orchestrator>> {
        self.orchestrator
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(Weak::upgrade)
    }

    pub fn routines_dir(&self) -> Option<&Path> {
        self.routines_dir.as_deref()
    }

    pub fn notify(&self) {
        self.flush_notify.notify_waiters();
    }

    fn default_repo_for_agent(&self, agent_id: &str) -> Option<String> {
        self.snapshot
            .read()
            .unwrap()
            .agents
            .get(agent_id)
            .and_then(|a| a.repos.first().map(|r| r.id.clone()))
    }

    fn append_preloaded_skills(
        &self,
        routine: &RoutineRecord,
        effective_mode: RunMode,
        rendered_prompt: &mut String,
    ) -> bool {
        if routine.execution.preload_skills.is_empty() {
            return false;
        }
        let Some(agent) = self.snapshot.read().unwrap().agents.get(&routine.agent_id).cloned() else {
            return false;
        };
        let workspace = self
            .orchestrator()
            .filter(|_| agent.allow_repo_skills)
            .map(|orch| orch.primary_workspace(&agent.id));
        let native_macos = cfg!(target_os = "macos")
            && agent.croft.kind == feno_protocol::CroftKind::Native;
        let (tail, used_repo_skill) = crate::skills::render_preloaded_skills_tail(
            self.store.platform_paths(),
            &agent,
            effective_mode,
            workspace.as_deref(),
            native_macos,
            None,
            &routine.execution.preload_skills,
        );
        if !tail.is_empty() {
            if !rendered_prompt.is_empty() {
                rendered_prompt.push_str("\n\n");
            }
            rendered_prompt.push_str(&tail);
        }
        used_repo_skill
    }

    /// Synchronizes inline `[[agents.routines]]` (`origin = 'toml'`) and `routines_dir` `*.md`
    /// playbooks (`origin = 'file'`) into SQLite.
    pub async fn sync_all_static(&self, now_ms: i64) -> Result<usize> {
        let agent_configs = self.snapshot.read().unwrap().agent_configs_list.clone();
        let mut total = sync_toml_routines_once(&self.store, &agent_configs, now_ms).await?;
        if let Some(ref dir) = self.routines_dir {
            total += sync_routines_dir_once(&self.store, dir, now_ms).await?;
        }
        Ok(total)
    }

    /// Reloads `routines_dir` `*.md` playbooks on demand.
    pub async fn reload_routines_dir(&self, now_ms: i64) -> Result<usize> {
        let Some(ref dir) = self.routines_dir else {
            return Ok(0);
        };
        sync_routines_dir_once(&self.store, dir, now_ms).await
    }

    /// Spawns the time-trigger / batch-flush background task and optional `inotify` playbook directory watcher.
    pub fn spawn(self: &Arc<Self>, shutdown: CancellationToken) -> Result<Vec<JoinHandle<()>>> {
        let mut handles = Vec::with_capacity(2);

        {
            let engine = Arc::clone(self);
            let cancel = shutdown.clone();
            handles.push(tokio::spawn(async move {
                engine.run_scheduler_loop(cancel).await;
            }));
        }

        if let Some(ref dir) = self.routines_dir {
            let watcher_handle = spawn_playbook_dir_watcher(
                self.store.clone(),
                dir.clone(),
                Arc::clone(&self.flush_notify),
                shutdown,
            )?;
            handles.push(watcher_handle);
        }

        Ok(handles)
    }

    async fn run_scheduler_loop(self: Arc<Self>, shutdown: CancellationToken) {
        loop {
            let notified = self.flush_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if shutdown.is_cancelled() {
                break;
            }

            let now_ms = StateStore::now_ms();
            if let Err(err) = self.tick_at(now_ms).await {
                warn!(error = ?err, "RoutineEngine scheduler tick failed");
            }

            let post_tick_now = StateStore::now_ms();
            let sleep_dur = match self.store.next_due_routine_batch_at().await {
                Ok(Some(next_batch_at)) => {
                    let wait_ms = (next_batch_at - post_tick_now).max(1) as u64;
                    Duration::from_millis(wait_ms).min(self.options.tick_interval)
                }
                _ => self.options.tick_interval,
            };

            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = &mut notified => {}
                () = tokio::time::sleep(sleep_dur) => {}
            }
        }
    }

    /// Executes one deterministic scheduler tick at `now_ms`:
    /// 1. Evaluates due `Cron` / `Interval` / `At` routines (`MisfirePolicy::Skip` vs `FireOnceWithin`).
    /// 2. Flushes due coalesced `routine_batches` through the Partition Concurrency Arbiter.
    pub async fn tick_at(&self, now_ms: i64) -> Result<RoutineTickOutcome> {
        let mut outcome = RoutineTickOutcome::default();

        {
            let _guard = self.flush_lock.lock().await;
            let due_routines = self.store.list_due_time_routines(now_ms).await?;
            for routine in due_routines {
                if let Err(err) = self
                    .evaluate_due_time_routine(&routine, now_ms, &mut outcome)
                    .await
                {
                    warn!(routine_id = %routine.id, error = ?err, "Failed evaluating due time routine");
                }
            }
        }

        self.flush_due_batches_at(now_ms, &mut outcome).await?;
        Ok(outcome)
    }

    async fn evaluate_due_time_routine(
        &self,
        routine: &RoutineRecord,
        now_ms: i64,
        outcome: &mut RoutineTickOutcome,
    ) -> Result<()> {
        let Some(due_at) = routine.next_fire_at else {
            return Ok(());
        };
        if due_at > now_ms {
            return Ok(());
        }

        let mut deadlines = routine.trigger_deadlines.clone();
        let mut fired_summaries = Vec::new();
        for (trigger, deadline) in routine.triggers.iter().zip(&mut deadlines) {
            let Some(scheduled_at) = deadline.filter(|at| *at <= now_ms) else {
                continue;
            };
            let (summary, misfire) = match trigger {
                TriggerSpec::Cron { expr, tz, misfire } => {
                    *deadline = compute_next_cron_fire_ms(expr, tz, now_ms)?;
                    (format!("cron:{expr}"), Some(misfire))
                }
                TriggerSpec::At {
                    timestamp_ms,
                    misfire,
                } => {
                    *deadline = None;
                    (format!("at:{timestamp_ms}"), Some(misfire))
                }
                TriggerSpec::Interval { every_ms, .. } => {
                    *deadline = None;
                    (format!("interval:{every_ms}ms"), None)
                }
                TriggerSpec::BuiltInEvent { .. } | TriggerSpec::McpEvent { .. } => continue,
            };
            let lateness = now_ms.saturating_sub(scheduled_at);
            let fires = lateness <= self.options.misfire_threshold_ms
                || match misfire {
                    None => true,
                    Some(MisfirePolicy::Skip) => false,
                    Some(MisfirePolicy::FireOnceWithin { window_ms }) => {
                        lateness as u64 <= *window_ms
                    }
                };
            if fires {
                fired_summaries.push(summary);
            }
        }

        let new_next_fire_at = deadlines.iter().flatten().min().copied();
        let new_status = if new_next_fire_at.is_none()
            && routine
                .triggers
                .iter()
                .all(|t| matches!(t, TriggerSpec::At { .. }))
        {
            RoutineStatus::Completed
        } else {
            RoutineStatus::Active
        };

        let partition = render_partition_key(routine, &[], now_ms);
        let should_fire = !fired_summaries.is_empty();
        let trigger = should_fire.then(|| {
            (
                partition.as_str(),
                StagedRoutineEvent {
                    event_id: format!("sched-{}", ulid::Ulid::new()),
                    source_label: fired_summaries.join(","),
                    timestamp: format_epoch_ms_iso(now_ms),
                    payload: Value::Null,
                    max_run_mode: None,
                },
            )
        });
        self.store
            .stage_routine_schedule(routine, new_status, &deadlines, trigger, now_ms)
            .await?;

        if !should_fire {
            outcome.skipped_misfires += 1;
            info!(
                routine_id = %routine.id,
                due_at,
                now_ms,
                next_fire_at = ?new_next_fire_at,
                "Skipped overdue routine fire per misfire policy and advanced next_fire_at"
            );
        }

        Ok(())
    }

    /// Evaluates an inbound event row against all `ACTIVE` routines attached to `agent_id`.
    /// Returns `Ok(true)` if one or more `ACTIVE` routines matched the event's trigger source
    /// (meaning `RoutineEngine` handled or filtered the event and marked `events.triage_status`,
    /// so `IngressEngine` must NOT run generic `gate_model` triage on it).
    pub async fn on_inbound_event(
        &self,
        event_id: &str,
        agent_id: &str,
        source: &str,
        payload: &Value,
        created_at_ms: i64,
    ) -> Result<bool> {
        let guard = self.flush_lock.lock().await;
        let active_routines = self.store.list_active_routines_for_agent(agent_id).await?;
        if active_routines.is_empty() {
            return Ok(false);
        }

        let trigger_matched: Vec<RoutineRecord> = active_routines
            .into_iter()
            .filter(|r| routine_matches_event_trigger(r, source, payload))
            .collect();

        if trigger_matched.is_empty() {
            return Ok(false);
        }

        let source_label = format_event_source_label(source, payload);
        let timestamp = payload
            .get("timestamp")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format_epoch_ms_iso(created_at_ms));
        let max_run_mode = extract_event_mode_ceiling(source, payload);

        let mut matched = Vec::with_capacity(trigger_matched.len());

        for routine in trigger_matched {
            let staged_ev = StagedRoutineEvent {
                event_id: event_id.to_string(),
                source_label: source_label.clone(),
                timestamp: timestamp.clone(),
                payload: payload.clone(),
                max_run_mode,
            };
            let partition_key = if evaluate_filter_predicates(payload, &routine.filter.predicates) {
                render_partition_key(&routine, std::slice::from_ref(&staged_ev), created_at_ms)
            } else {
                String::new()
            };
            matched.push((routine, partition_key, staged_ev));
        }

        let staged = self
            .store
            .route_routine_event(event_id, matched, created_at_ms)
            .await?;
        drop(guard);
        if staged {
            let mut outcome = RoutineTickOutcome::default();
            self.flush_notify.notify_waiters();
            self.flush_due_batches_at(created_at_ms, &mut outcome)
                .await?;
        }

        Ok(true)
    }

    /// Flushes all `routine_batches` with `fire_after_at <= now_ms` through the Partition Concurrency Arbiter.
    pub async fn flush_due_batches_at(
        &self,
        now_ms: i64,
        outcome: &mut RoutineTickOutcome,
    ) -> Result<()> {
        let _guard = self.flush_lock.lock().await;
        let due_batches = self.store.list_due_routine_batches(now_ms).await?;

        for candidate in due_batches {
            if let Err(err) = self
                .flush_single_batch_locked(
                    &candidate.routine_id,
                    &candidate.partition_key,
                    now_ms,
                    outcome,
                )
                .await
            {
                warn!(
                    routine_id = %candidate.routine_id,
                    partition_key = %candidate.partition_key,
                    error = ?err,
                    "Failed flushing due routine batch"
                );
            }
        }

        Ok(())
    }

    async fn flush_single_batch_locked(
        &self,
        routine_id: &str,
        partition_key: &str,
        now_ms: i64,
        outcome: &mut RoutineTickOutcome,
    ) -> Result<()> {
        let Some(batch) = self
            .store
            .get_routine_batch(routine_id, partition_key)
            .await?
        else {
            return Ok(());
        };
        if batch.fire_after_at > now_ms {
            return Ok(());
        }

        let Some(routine) = self.store.get_routine(routine_id).await? else {
            self.store
                .delete_routine_batch(routine_id, partition_key)
                .await?;
            return Ok(());
        };
        if !matches!(
            routine.status,
            RoutineStatus::Active | RoutineStatus::Completed
        ) {
            self.store
                .delete_routine_batch(routine_id, partition_key)
                .await?;
            return Ok(());
        }

        let active_runs = self
            .store
            .list_active_routine_runs_on_partition(&routine.id, partition_key)
            .await?;

        if !active_runs.is_empty() {
            match routine.execution.concurrency {
                ConcurrencyMode::Queue => {
                    // Leave batch intact so incoming events continue coalescing into this single
                    // waiting batch until the active run finishes!
                    let next_check = now_ms.saturating_add(self.options.queue_poll_interval_ms);
                    self.store
                        .defer_routine_batch(&routine.id, partition_key, next_check)
                        .await?;
                    return Ok(());
                }
                ConcurrencyMode::Forbid => {
                    self.store
                        .delete_routine_batch(&routine.id, partition_key)
                        .await?;
                    info!(
                        routine_id = %routine.id,
                        partition_key = %partition_key,
                        event = "routine_trigger_dropped_forbid",
                        "Dropped routine trigger batch because partition already has an active run"
                    );
                    return Ok(());
                }
                ConcurrencyMode::SteerActive
                | ConcurrencyMode::CancelPrevious
                | ConcurrencyMode::Parallel => {}
            }
        }

        let mut batch = batch;
        let scheduled_only = batch.event_count == batch.events.len() as i64
            && !batch.events.is_empty()
            && batch.events.iter().all(|event| {
                event.event_id.starts_with("sched-")
                    && (event.source_label.starts_with("cron:")
                        || event.source_label.starts_with("interval:"))
            });
        let schedule = batch
            .events
            .iter()
            .rev()
            .find(|e| e.event_id.starts_with("sched-"))
            .map(|e| e.source_label.clone());
        batch.events.retain(|e| !e.event_id.starts_with("sched-"));
        if routine.filter.triage == TriageBehavior::Gate
            && !batch.events.is_empty()
            && !self.evaluate_routine_gate(&routine, &batch).await?
        {
            self.store
                .delete_routine_batch(&routine.id, partition_key)
                .await?;
            info!(
                routine_id = %routine.id,
                partition_key = %partition_key,
                "Routine gate_model dropped coalesced event batch"
            );
            return Ok(());
        }

        let trigger_summary = if let Some(summary) = schedule {
            summary
        } else if batch.events.len() == 1 && batch.event_count == 1 {
            format!("event({})", batch.events[0].source_label)
        } else {
            format!("batch({} events)", batch.event_count)
        };
        let latest_event_id = batch
            .events
            .last()
            .map(|e| e.event_id.as_str())
            .filter(|id| !id.starts_with("manual-"));

        self.dispatch_ready_trigger(
            &routine,
            partition_key,
            &batch.events,
            batch.event_count.max(batch.events.len() as i64) as usize,
            &trigger_summary,
            latest_event_id,
            now_ms,
            outcome,
            true,
            scheduled_only,
        )
        .await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_ready_trigger(
        &self,
        routine: &RoutineRecord,
        partition_key: &str,
        events: &[StagedRoutineEvent],
        total_coalesced: usize,
        trigger_summary: &str,
        trigger_event_id: Option<&str>,
        now_ms: i64,
        outcome: &mut RoutineTickOutcome,
        consume_batch: bool,
        trusted_trigger: bool,
    ) -> Result<Option<String>> {
        let effective_mode = events
            .iter()
            .filter_map(|event| event.max_run_mode)
            .fold(routine.mode, clamp_run_mode);
        let active_runs = self
            .store
            .list_active_routine_runs_on_partition(&routine.id, partition_key)
            .await?;

        if !active_runs.is_empty() {
            match routine.execution.concurrency {
                ConcurrencyMode::Forbid => {
                    if consume_batch {
                        self.store
                            .delete_routine_batch(&routine.id, partition_key)
                            .await?;
                    }
                    info!(
                        routine_id = %routine.id,
                        partition_key = %partition_key,
                        event = "routine_trigger_dropped_forbid",
                        "Dropped routine trigger due to active run on partition"
                    );
                    return Ok(None);
                }
                ConcurrencyMode::Queue => {
                    if consume_batch {
                        self.store
                            .defer_routine_batch(
                                &routine.id,
                                partition_key,
                                now_ms.saturating_add(self.options.queue_poll_interval_ms),
                            )
                            .await?;
                    } else {
                        let event = events
                            .first()
                            .cloned()
                            .unwrap_or_else(|| StagedRoutineEvent {
                                event_id: format!("sched-{}", ulid::Ulid::new()),
                                source_label: trigger_summary.to_string(),
                                timestamp: format_epoch_ms_iso(now_ms),
                                payload: Value::Null,
                                max_run_mode: None,
                            });
                        let defer_ms = self.options.queue_poll_interval_ms.max(0) as u64;
                        self.store
                            .stage_routine_batch_event(
                                &routine.id,
                                partition_key,
                                event,
                                defer_ms,
                                defer_ms.max(routine.execution.max_batch_wait_ms),
                                now_ms,
                            )
                            .await?;
                        self.notify();
                    }
                    return Ok(None);
                }
                ConcurrencyMode::SteerActive
                    if active_runs[0].mode
                        == clamp_run_mode(active_runs[0].mode, effective_mode) =>
                {
                    let target = &active_runs[0];
                    let steer_text = if !events.is_empty() {
                        render_untrusted_event_batch_xml(events, total_coalesced)
                    } else {
                        format!(
                            "Scheduled routine trigger ({trigger_summary}) fired while run is active on partition '{partition_key}'."
                        )
                    };
                    let author = format!("routine:{}", routine.id);
                    let (steering_id, updated_state) = self
                        .store
                        .queue_steering_with_batch(
                            &target.run_id,
                            &author,
                            &steer_text,
                            consume_batch.then_some((&routine.id, partition_key)),
                            !trusted_trigger,
                        )
                        .await?;

                    if let Some(orch) = self.orchestrator() {
                        orch.publish_event(RunStreamEvent::SteeringQueued {
                            run_id: target.run_id.clone(),
                            steering_id,
                            author,
                            message: steer_text,
                            created_at: now_ms,
                        });
                        if target.state == "SLEEPING" && updated_state == "QUEUED" {
                            orch.publish_event(RunStreamEvent::StateChanged {
                                run_id: target.run_id.clone(),
                                state: "QUEUED".to_string(),
                                updated_at: now_ms,
                            });
                        }
                    }
                    self.wake_signal.notify_waiters();
                    outcome.steered_run_ids.push(target.run_id.clone());
                    return Ok(None);
                }
                ConcurrencyMode::SteerActive => {
                    // Wait for an eligible run rather than moving readonly-only
                    // event data into a mutating run.
                    if consume_batch {
                        self.store
                            .defer_routine_batch(
                                &routine.id,
                                partition_key,
                                now_ms.saturating_add(self.options.queue_poll_interval_ms),
                            )
                            .await?;
                    }
                    return Ok(None);
                }
                ConcurrencyMode::CancelPrevious => {
                    for active in &active_runs {
                        if let Some(orch) = self.orchestrator() {
                            let _ = orch.cancel_run(&active.run_id).await;
                        } else {
                            self.store
                                .transition_run_state(&active.run_id, "CANCELLED")
                                .await?;
                        }
                        outcome.cancelled_run_ids.push(active.run_id.clone());
                    }
                }
                ConcurrencyMode::Parallel => {}
            }
        }

        let mut rendered_prompt = render_routine_prompt(routine, events, total_coalesced, now_ms);
        let used_repo_skill = self.append_preloaded_skills(routine, effective_mode, &mut rendered_prompt);
        let worktree_ref = render_worktree_ref(routine, events, now_ms);
        let goal_summary = format!("Routine '{}': {}", routine.id, routine.name);
        let repo_id = self.default_repo_for_agent(&routine.agent_id);
        let narrowed_tools = routine
            .policy_override
            .as_ref()
            .and_then(|ov| ov.allow_only.as_deref());
        let notify_channels = routine
            .policy_override
            .as_ref()
            .and_then(|ov| ov.notify_channels.as_deref());
        let trusted_origin = !used_repo_skill
            && trusted_trigger
            && matches!(routine.origin, RoutineOrigin::File | RoutineOrigin::Toml);

        let run_id = self
            .store
            .create_routine_run(&CreateRoutineRunSpec {
                routine_id: &routine.id,
                agent_id: &routine.agent_id,
                trigger_event_id,
                mode: effective_mode,
                goal_summary: &goal_summary,
                repo_id: repo_id.as_deref(),
                worktree_ref: worktree_ref.as_deref(),
                initial_user_prompt: &rendered_prompt,
                partition_key,
                trigger_summary,
                narrowed_tools,
                max_steps: routine.execution.max_steps,
                notify_channels,
                fired_at_ms: now_ms,
                consume_batch,
                trusted_origin,
            })
            .await?;

        info!(
            routine_id = %routine.id,
            run_id = %run_id,
            agent_id = %routine.agent_id,
            partition_key = %partition_key,
            mode = %effective_mode,
            trigger = %trigger_summary,
            "Spawned routine-backed run"
        );
        self.wake_signal.notify_waiters();
        outcome.spawned_run_ids.push(run_id.clone());
        Ok(Some(run_id))
    }

    async fn evaluate_routine_gate(
        &self,
        routine: &RoutineRecord,
        batch: &RoutineBatchRecord,
    ) -> Result<bool> {
        let Some(gate_model) = self
            .snapshot
            .read()
            .unwrap()
            .gate_models
            .get(&routine.agent_id)
            .cloned()
        else {
            return Ok(true);
        };
        let xml = render_untrusted_event_batch_xml(
            &batch.events,
            batch.event_count.max(batch.events.len() as i64) as usize,
        );
        let mut prompt = format!(
            "Routine ID: {}\nRoutine Name: {}\nPartition: {}\n",
            routine.id, routine.name, batch.partition_key
        );
        if let Some(ref custom) = routine.filter.gate_prompt
            && !custom.trim().is_empty()
        {
            prompt.push_str("Gate Instructions:\n");
            prompt.push_str(custom.trim());
            prompt.push('\n');
        }
        prompt.push_str("Coalesced Event Batch:\n");
        prompt.push_str(&xml);

        let ctx = ContextPayload {
            system_instructions: ROUTINE_GATE_SYSTEM_PROMPT.to_string(),
            repo_map: String::new(),
            active_goal_and_notes: String::new(),
            tools: Vec::new(),
            turns: vec![CanonicalTurn::user_text(prompt)],
            max_output_tokens: 128,
            temperature: 0.0,
            prompt_cache_key: None,
        };

        let out = gate_model
            .complete(&ctx)
            .await
            .with_context(|| format!("gate_model failed on routine '{}'", routine.id))?;
        let text = out
            .blocks
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        let verdict = parse_triage_verdict(&text)?;
        Ok(verdict.wake)
    }

    /// Handles `POST /v1/routines/{id}/fire` (`dry_run` preview or immediate run dispatch).
    pub async fn fire_routine(
        &self,
        routine_id: &str,
        req: &FireRoutineRequest,
        now_ms: i64,
    ) -> std::result::Result<FireRoutineResponse, RoutineStoreError> {
        let _guard = self.flush_lock.lock().await;
        let routine = self
            .store
            .get_routine(routine_id)
            .await?
            .ok_or_else(|| RoutineStoreError::NotFound(routine_id.to_string()))?;
        if !req.dry_run && routine.status == RoutineStatus::PendingApproval {
            return Err(RoutineStoreError::PendingApproval(routine_id.to_string()));
        }

        let (predicates_matched, events) = match &req.mock_event {
            Some(ev_val) => {
                let matched = evaluate_filter_predicates(ev_val, &routine.filter.predicates);
                let staged = StagedRoutineEvent {
                    event_id: format!("manual-{}", ulid::Ulid::new()),
                    source_label: "manual_fire".to_string(),
                    timestamp: format_epoch_ms_iso(now_ms),
                    payload: ev_val.clone(),
                    max_run_mode: None,
                };
                (matched, vec![staged])
            }
            None => (true, Vec::new()),
        };

        let partition_key = render_partition_key(&routine, &events, now_ms);
        let mut rendered_prompt = render_routine_prompt(&routine, &events, events.len(), now_ms);
        self.append_preloaded_skills(&routine, routine.mode, &mut rendered_prompt);

        if req.dry_run || !predicates_matched {
            return Ok(FireRoutineResponse {
                routine_id: routine.id,
                dry_run: req.dry_run,
                predicates_matched,
                partition_key,
                rendered_prompt,
                run_id: None,
            });
        }

        let mut outcome = RoutineTickOutcome::default();
        let run_id = self
            .dispatch_ready_trigger(
                &routine,
                &partition_key,
                &events,
                events.len(),
                "manual_fire",
                None,
                now_ms,
                &mut outcome,
                false,
                events.is_empty(),
            )
            .await?;

        Ok(FireRoutineResponse {
            routine_id: routine.id,
            dry_run: false,
            predicates_matched: true,
            partition_key,
            rendered_prompt,
            run_id,
        })
    }
}

fn extract_mcp_plugin_and_event(payload: &Value) -> Option<(&str, &str)> {
    let plugin = payload
        .get("plugin_id")
        .or_else(|| payload.get("plugin"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let event = payload
        .get("event_name")
        .or_else(|| payload.get("event"))
        .or_else(|| payload.get("name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    Some((plugin, event))
}

fn format_event_source_label(source: &str, payload: &Value) -> String {
    if source.trim() == "mcp_event"
        && let Some((plugin, event)) = extract_mcp_plugin_and_event(payload)
    {
        return format!("mcp_event:{plugin}/{event}");
    }
    source.trim().to_string()
}

fn extract_event_mode_ceiling(source: &str, payload: &Value) -> Option<RunMode> {
    if source.trim() == "mcp_event" {
        let ceiling = payload
            .get("max_run_mode")
            .and_then(|v| serde_json::from_value::<RunMode>(v.clone()).ok())
            .unwrap_or(RunMode::Readonly);
        Some(ceiling)
    } else {
        None
    }
}

pub fn routine_matches_event_trigger(
    routine: &RoutineRecord,
    source: &str,
    payload: &Value,
) -> bool {
    let src_trimmed = source.trim();
    for trig in &routine.triggers {
        match trig {
            TriggerSpec::BuiltInEvent { source: trig_src } => {
                if trig_src.trim() == src_trimmed {
                    return true;
                }
            }
            TriggerSpec::McpEvent { plugin, event } => {
                if src_trimmed == "mcp_event"
                    && let Some((p, e)) = extract_mcp_plugin_and_event(payload)
                    && p == plugin.trim()
                    && e == event.trim()
                {
                    return true;
                }
            }
            TriggerSpec::Cron { .. } | TriggerSpec::Interval { .. } | TriggerSpec::At { .. } => {}
        }
    }
    false
}
