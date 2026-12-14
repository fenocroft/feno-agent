pub mod coalescer;
pub mod rbac;

pub use coalescer::{
    BindingKey, MAX_OUTBOX_RETRIES, StatusCoalescer, StatusSnapshot, compute_cache_hit_pct,
    outbox_retry_delay, summarize_step_active_tool,
};
pub use rbac::{
    ChatRbacEvaluator, ChatRole, ParsedApprovalCommand, extract_short_code_prefix,
    parse_approval_text_command,
};

use crate::{
    ingress::IngressEngine,
    mcp_host::McpPluginManager,
    orchestrator::Orchestrator,
    store::{ChatThreadBinding, OutboxRecord, StateStore},
};
use anyhow::Result;
use feno_protocol::{
    AckInputArgs, AckInputResult, AgentChatRouteConfig, AgentConfig, ApprovalDecisionValue,
    ApprovalItem, ChatConfig, ChatOriginMetadata, FinishRunArgs, FinishRunResult, FenoConfig,
    InboundChatAction, PostEventRequest, PromptApprovalArgs, PromptApprovalResult, RunMode,
    RunStreamEvent, TOOL_ACK_INPUT, TOOL_FINISH_RUN, TOOL_PROMPT_APPROVAL, TOOL_UPSERT_STATUS,
    UpsertStatusResult, VerifiedInboundChatEvent, run_short_code,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    str::FromStr,
    sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Notify, broadcast, mpsc},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

const INBOUND_CHANNEL_CAPACITY: usize = 512;
const OUTBOX_POLL_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug, Clone)]
struct AgentChatProfile {
    route: AgentChatRouteConfig,
    step_budget: usize,
}

struct ChatRuntimeSnapshot {
    chat_cfg: ChatConfig,
    rbac: ChatRbacEvaluator,
    agents: HashMap<String, AgentChatProfile>,
    default_agent_id: Option<String>,
}

impl ChatRuntimeSnapshot {
    fn build(chat_cfg: ChatConfig, agent_configs: &[AgentConfig]) -> Self {
        let mut agents = HashMap::with_capacity(agent_configs.len());
        let default_agent_id = agent_configs.first().map(|a| a.id.clone());
        for a in agent_configs {
            agents.insert(
                a.id.clone(),
                AgentChatProfile {
                    route: a.chat.clone(),
                    step_budget: a.max_steps_per_wake,
                },
            );
        }
        let rbac = ChatRbacEvaluator::from_config(&chat_cfg.rbac);
        Self {
            chat_cfg,
            rbac,
            agents,
            default_agent_id,
        }
    }
}

pub struct ChatCoordinator {
    store: StateStore,
    ingress: Arc<IngressEngine>,
    orchestrator: Arc<Orchestrator>,
    mcp_plugins: Arc<McpPluginManager>,
    snapshot: StdRwLock<ChatRuntimeSnapshot>,
    coalescer: StdMutex<StatusCoalescer>,
    outbox_notify: Arc<Notify>,
    inbound_tx: mpsc::Sender<VerifiedInboundChatEvent>,
    inbound_rx: StdMutex<Option<mpsc::Receiver<VerifiedInboundChatEvent>>>,
}

impl ChatCoordinator {
    pub fn new(
        store: StateStore,
        ingress: Arc<IngressEngine>,
        orchestrator: Arc<Orchestrator>,
        mcp_plugins: Arc<McpPluginManager>,
        chat_cfg: ChatConfig,
        agent_configs: &[AgentConfig],
    ) -> Arc<Self> {
        let (inbound_tx, inbound_rx) = mpsc::channel(INBOUND_CHANNEL_CAPACITY);
        mcp_plugins.attach_chat_inbound_sender(inbound_tx.clone());

        let mut live_edit_plugins = HashMap::new();
        for (plugin_id, pcfg) in mcp_plugins.chat_plugin_configs() {
            live_edit_plugins.insert(plugin_id, pcfg.supports_live_edits);
        }

        let coalescer = StatusCoalescer::new(
            Duration::from_millis(chat_cfg.status_edit_interval_ms.max(1)),
            live_edit_plugins,
        );
        let snapshot = ChatRuntimeSnapshot::build(chat_cfg, agent_configs);

        Arc::new(Self {
            store,
            ingress,
            orchestrator,
            mcp_plugins,
            snapshot: StdRwLock::new(snapshot),
            coalescer: StdMutex::new(coalescer),
            outbox_notify: Arc::new(Notify::new()),
            inbound_tx,
            inbound_rx: StdMutex::new(Some(inbound_rx)),
        })
    }

    pub fn reload_config(&self, cfg: &FenoConfig) {
        *self.snapshot.write().unwrap() =
            ChatRuntimeSnapshot::build(cfg.chat.clone(), &cfg.agents);
    }

    pub fn from_config(
        store: StateStore,
        ingress: Arc<IngressEngine>,
        orchestrator: Arc<Orchestrator>,
        mcp_plugins: Arc<McpPluginManager>,
        cfg: &FenoConfig,
    ) -> Arc<Self> {
        Self::new(
            store,
            ingress,
            orchestrator,
            mcp_plugins,
            cfg.chat.clone(),
            &cfg.agents,
        )
    }

    pub fn inbound_sender(&self) -> mpsc::Sender<VerifiedInboundChatEvent> {
        self.inbound_tx.clone()
    }

    pub fn mcp_plugins(&self) -> &Arc<McpPluginManager> {
        &self.mcp_plugins
    }

    pub fn notify_outbox(&self) {
        self.outbox_notify.notify_one();
    }

    pub fn has_chat_plugins(&self) -> bool {
        !self.mcp_plugins.chat_plugin_configs().is_empty()
    }

    /// Spawns the inbound event router task and the two-speed outbound outbox + step coalescer task.
    pub fn spawn(self: &Arc<Self>, shutdown: CancellationToken) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::with_capacity(2);

        let rx_opt = self
            .inbound_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();

        if let Some(rx) = rx_opt {
            let coord = Arc::clone(self);
            let cancel = shutdown.clone();
            handles.push(tokio::spawn(async move {
                coord.mcp_plugins.start_chat_channels().await;
                coord.run_inbound_loop(rx, cancel).await;
            }));
        }

        {
            let coord = Arc::clone(self);
            let cancel = shutdown;
            handles.push(tokio::spawn(async move {
                coord.run_outbound_loop(cancel).await;
            }));
        }

        handles
    }

    async fn run_inbound_loop(
        &self,
        mut rx: mpsc::Receiver<VerifiedInboundChatEvent>,
        shutdown: CancellationToken,
    ) {
        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                maybe_ev = rx.recv() => {
                    let Some(ev) = maybe_ev else {
                        break;
                    };
                    if let Err(err) = self.handle_inbound_event(ev).await {
                        warn!(error = ?err, "Failed handling inbound chat event");
                    }
                }
            }
        }
    }

    async fn run_outbound_loop(&self, shutdown: CancellationToken) {
        let mut stream_rx = self.orchestrator.subscribe_events();
        let mut poll_ticker = tokio::time::interval(OUTBOX_POLL_INTERVAL);
        poll_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            let next_flush_sleep = {
                let guard = self.coalescer.lock().unwrap_or_else(|e| e.into_inner());
                guard
                    .next_deadline()
                    .map(|dl| dl.saturating_duration_since(Instant::now()))
            };

            let flush_arm = async {
                match next_flush_sleep {
                    Some(dur) => tokio::time::sleep(dur).await,
                    None => std::future::pending::<()>().await,
                }
            };

            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = self.outbox_notify.notified() => {
                    let _ = self.drain_outbox_once().await;
                }
                recv = stream_rx.recv() => {
                    match recv {
                        Ok(ev) => {
                            // Always drain durable outbox rows first (e.g. `RUN_STARTED` before first step,
                            // `APPROVAL_REQUESTED`, `STEERING_CONSUMED`, `RUN_COMPLETED`) so thread bindings
                            // exist before ephemeral step status edits fire.
                            let _ = self.drain_outbox_once().await;
                            if matches!(ev, RunStreamEvent::StepCommitted { .. })
                                && let Err(err) = self.handle_step_stream_event(&ev).await
                            {
                                warn!(error = ?err, "Failed processing live step status update");
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            let _ = self.drain_outbox_once().await;
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
                () = flush_arm => {
                    let _ = self.flush_due_status_edits().await;
                }
                _ = poll_ticker.tick() => {
                    let _ = self.drain_outbox_once().await;
                    let _ = self.flush_due_status_edits().await;
                }
            }
        }
    }

    // ========================================================================
    // Inbound Event Resolution, Platform Pinning & RBAC
    // ========================================================================

    pub async fn handle_inbound_event(&self, ev: VerifiedInboundChatEvent) -> Result<()> {
        let canonical_actor = ev.canonical_actor();

        match &ev.action {
            InboundChatAction::Trigger {
                agent_id,
                mode,
                prompt,
            } => {
                let trimmed_prompt = prompt.trim();
                if trimmed_prompt.is_empty() {
                    return Ok(());
                }

                let role = self
                    .snapshot
                    .read()
                    .unwrap()
                    .rbac
                    .role_for_actor(&canonical_actor);
                let effective_mode = match (role, *mode) {
                    (ChatRole::None | ChatRole::Viewer, _) => {
                        self.deny_with_ack(&ev, "viewer/unlisted actor cannot trigger runs")
                            .await;
                        return Ok(());
                    }
                    (ChatRole::Steerer, Some(RunMode::Mutating)) => {
                        self.deny_with_ack(&ev, "steerer cannot trigger mutating runs")
                            .await;
                        return Ok(());
                    }
                    (ChatRole::Steerer, None | Some(RunMode::Readonly)) => Some(RunMode::Readonly),
                    (ChatRole::Approver, explicit) => explicit,
                };

                let Some(target_agent) =
                    self.resolve_target_agent(agent_id.as_deref(), &ev.plugin_id, &ev.channel_id)
                else {
                    warn!(
                        plugin = %ev.plugin_id,
                        channel = %ev.channel_id,
                        "No configured agent available for chat trigger"
                    );
                    return Ok(());
                };

                let origin = ChatOriginMetadata {
                    plugin_id: ev.plugin_id.clone(),
                    platform: ev.platform.clone(),
                    channel_id: ev.channel_id.clone(),
                    thread_id: ev
                        .thread_id
                        .clone()
                        .unwrap_or_else(|| ev.source_msg_id.clone()),
                    created_by_actor: canonical_actor.clone(),
                };

                let req = PostEventRequest {
                    agent_id: target_agent,
                    source: format!("chat:{}", ev.platform),
                    dedupe_key: Some(format!(
                        "chat:{}:{}:{}",
                        ev.plugin_id, ev.channel_id, ev.source_msg_id
                    )),
                    mode: effective_mode,
                    goal: None,
                    payload: json!({
                        "prompt": trimmed_prompt,
                        "actor": canonical_actor,
                        "channel_id": ev.channel_id,
                        "_feno_chat_origin": origin,
                    }),
                };

                let resp = self
                    .ingress
                    .ingest_event_with_origin(req, role == ChatRole::Approver)
                    .await?;
                if resp.run_id.is_some() {
                    self.send_ack(&ev.plugin_id, &ev.channel_id, &ev.source_msg_id, "eyes")
                        .await;
                    self.notify_outbox();
                }
            }

            InboundChatAction::ApprovalDecision {
                approval_id,
                approved,
                note,
            } => {
                let can_decide = self
                    .snapshot
                    .read()
                    .unwrap()
                    .rbac
                    .can_decide_approval(&canonical_actor);
                if !can_decide {
                    self.deny_with_ack(&ev, "actor is not an authorized approver")
                        .await;
                    return Ok(());
                }
                self.apply_approval_decision(
                    approval_id,
                    *approved,
                    note.as_deref(),
                    &canonical_actor,
                    &ev,
                )
                .await?;
            }

            InboundChatAction::CancelRun { run_id } => {
                let Some(run_sum) = self.store.get_run_summary(run_id).await? else {
                    return Ok(());
                };
                let run_mode = RunMode::from_str(&run_sum.mode).unwrap_or(RunMode::Mutating);
                let owner = self.lookup_run_owner(run_id).await?;

                let can_cancel = self
                    .snapshot
                    .read()
                    .unwrap()
                    .rbac
                    .can_steer_or_cancel(&canonical_actor, run_mode, owner.as_deref());
                if !can_cancel {
                    self.deny_with_ack(&ev, "actor not permitted to cancel run")
                        .await;
                    return Ok(());
                }

                let _ = self.orchestrator.cancel_run(run_id).await;
                self.send_ack(
                    &ev.plugin_id,
                    &ev.channel_id,
                    &ev.source_msg_id,
                    "white_check_mark",
                )
                .await;
                self.notify_outbox();
            }

            InboundChatAction::ThreadMessage { text } => {
                self.handle_inbound_thread_message(&ev, &canonical_actor, text)
                    .await?;
            }
        }

        Ok(())
    }

    async fn handle_inbound_thread_message(
        &self,
        ev: &VerifiedInboundChatEvent,
        canonical_actor: &str,
        raw_text: &str,
    ) -> Result<()> {
        let trimmed = raw_text.trim();
        if trimmed.is_empty() {
            return Ok(());
        }

        // Step 1 & 2 (Section 6.1): Check direct reply to an approval card OR `#XXXX` short-code prefix.
        let mut resolved_run_id: Option<String> = None;
        let mut effective_text = trimmed;

        if let Some((short_code, remainder)) = extract_short_code_prefix(trimmed)
            && let Some(binding) = self
                .store
                .find_chat_binding_by_short_code(
                    Some(&ev.plugin_id),
                    Some(&ev.channel_id),
                    &short_code,
                )
                .await?
        {
            resolved_run_id = Some(binding.run_id);
            effective_text = remainder;
        }

        if let Some(ref reply_msg_id) = ev.reply_to_msg_id
            && let Some((approval_id, approval_run_id)) = self
                .store
                .find_chat_approval_by_message(&ev.plugin_id, &ev.channel_id, reply_msg_id)
                .await?
        {
            if let Some(cmd) = parse_approval_text_command(effective_text) {
                let can_decide = self
                    .snapshot
                    .read()
                    .unwrap()
                    .rbac
                    .can_decide_approval(canonical_actor);
                if !can_decide {
                    self.deny_with_ack(ev, "actor is not an authorized approver")
                        .await;
                    return Ok(());
                }
                self.apply_approval_decision(
                    &approval_id,
                    cmd.approved,
                    cmd.note.as_deref(),
                    canonical_actor,
                    ev,
                )
                .await?;
                return Ok(());
            }
            if resolved_run_id.is_none() {
                resolved_run_id = Some(approval_run_id);
            }
        }

        // Step 3: Thread Binding Lookup (`(plugin_id, channel_id, thread_id)` or `reply_to_msg_id`)
        if resolved_run_id.is_none()
            && let Some(ref tid) = ev.thread_id
            && let Some(binding) = self
                .store
                .find_chat_binding_by_thread(&ev.plugin_id, &ev.channel_id, tid)
                .await?
        {
            resolved_run_id = Some(binding.run_id);
        }

        if resolved_run_id.is_none()
            && let Some(ref reply_id) = ev.reply_to_msg_id
            && let Some(binding) = self
                .store
                .find_chat_binding_by_thread(&ev.plugin_id, &ev.channel_id, reply_id)
                .await?
        {
            resolved_run_id = Some(binding.run_id);
        }

        let Some(run_id) = resolved_run_id else {
            return Ok(());
        };

        let Some(run_sum) = self.store.get_run_summary(&run_id).await? else {
            return Ok(());
        };

        // If the bound run is currently `WAITING_APPROVAL` and text matches approval grammar,
        // apply as an approval decision.
        if run_sum.state == "WAITING_APPROVAL"
            && let Some(cmd) = parse_approval_text_command(effective_text)
        {
            let pending = self.store.list_pending_approvals(Some(&run_id)).await?;
            if let Some(first_approval) = pending.first() {
                let can_decide = self
                    .snapshot
                    .read()
                    .unwrap()
                    .rbac
                    .can_decide_approval(canonical_actor);
                if !can_decide {
                    self.deny_with_ack(ev, "actor is not an authorized approver")
                        .await;
                    return Ok(());
                }
                self.apply_approval_decision(
                    &first_approval.id,
                    cmd.approved,
                    cmd.note.as_deref(),
                    canonical_actor,
                    ev,
                )
                .await?;
                return Ok(());
            }
        }

        // Step 4: Mid-Run Steering Injection
        let run_mode = RunMode::from_str(&run_sum.mode).unwrap_or(RunMode::Mutating);
        let owner = self.lookup_run_owner(&run_id).await?;
        let can_steer = self
            .snapshot
            .read()
            .unwrap()
            .rbac
            .can_steer_or_cancel(canonical_actor, run_mode, owner.as_deref());
        if !can_steer {
            self.deny_with_ack(ev, "actor not permitted to steer run")
                .await;
            return Ok(());
        }

        let (steering_id, updated_state) = self
            .store
            .queue_chat_steering(
                &run_id,
                canonical_actor,
                effective_text,
                &ev.plugin_id,
                &ev.channel_id,
                &ev.source_msg_id,
            )
            .await?;

        self.send_ack(&ev.plugin_id, &ev.channel_id, &ev.source_msg_id, "eyes")
            .await;

        let now = StateStore::now_ms();
        self.orchestrator
            .publish_event(RunStreamEvent::SteeringQueued {
                run_id: run_id.clone(),
                steering_id,
                author: canonical_actor.to_string(),
                message: effective_text.to_string(),
                created_at: now,
            });
        if run_sum.state == "SLEEPING" && updated_state == "QUEUED" {
            self.orchestrator
                .publish_event(RunStreamEvent::StateChanged {
                    run_id,
                    state: "QUEUED".to_string(),
                    updated_at: now,
                });
        }
        self.orchestrator.notify();
        Ok(())
    }

    async fn apply_approval_decision(
        &self,
        approval_id: &str,
        approved: bool,
        note: Option<&str>,
        canonical_actor: &str,
        ev: &VerifiedInboundChatEvent,
    ) -> Result<()> {
        let decision = if approved {
            ApprovalDecisionValue::Approved
        } else {
            ApprovalDecisionValue::Denied
        };
        let resp = self
            .store
            .record_approval_decision(approval_id, decision, canonical_actor, note)
            .await?;

        self.send_ack(
            &ev.plugin_id,
            &ev.channel_id,
            &ev.source_msg_id,
            "white_check_mark",
        )
        .await;

        if resp.run_state == "QUEUED" {
            self.orchestrator
                .publish_event(RunStreamEvent::StateChanged {
                    run_id: resp.run_id,
                    state: "QUEUED".to_string(),
                    updated_at: StateStore::now_ms(),
                });
            self.orchestrator.notify();
        }
        Ok(())
    }

    async fn lookup_run_owner(&self, run_id: &str) -> Result<Option<String>> {
        let bindings = self.store.list_chat_bindings_for_run(run_id).await?;
        Ok(bindings.into_iter().find_map(|b| b.created_by_actor))
    }

    fn resolve_target_agent(
        &self,
        explicit_agent: Option<&str>,
        plugin_id: &str,
        channel_id: &str,
    ) -> Option<String> {
        let guard = self.snapshot.read().unwrap();
        if let Some(id) = explicit_agent.map(str::trim).filter(|s| !s.is_empty())
            && guard.agents.contains_key(id)
        {
            return Some(id.to_string());
        }

        let route_key = format!("{plugin_id}:{channel_id}");
        for (agent_id, prof) in &guard.agents {
            if prof
                .route
                .announce_channels
                .iter()
                .any(|c| c.trim() == route_key)
            {
                return Some(agent_id.clone());
            }
        }

        guard.default_agent_id.clone()
    }

    async fn deny_with_ack(&self, ev: &VerifiedInboundChatEvent, reason: &str) {
        warn!(
            plugin = %ev.plugin_id,
            actor = %ev.canonical_actor(),
            channel = %ev.channel_id,
            reason = %reason,
            "Chat RBAC rejected inbound action"
        );
        self.send_ack(&ev.plugin_id, &ev.channel_id, &ev.source_msg_id, "no_entry")
            .await;
    }

    async fn send_ack(&self, plugin_id: &str, channel_id: &str, message_id: &str, reaction: &str) {
        if message_id.trim().is_empty() {
            return;
        }
        let args = AckInputArgs {
            channel_id: channel_id.to_string(),
            message_id: message_id.to_string(),
            reaction: reaction.to_string(),
        };
        if let Err(err) = self
            .mcp_plugins
            .call_system_tool::<AckInputArgs, AckInputResult>(plugin_id, TOOL_ACK_INPUT, &args)
            .await
        {
            warn!(
                plugin = %plugin_id,
                channel = %channel_id,
                reaction = %reaction,
                error = ?err,
                "Failed sending feno_chat.ack_input"
            );
        }
    }

    // ========================================================================
    // Outbound Outbox Milestones & Coalesced Step Edits
    // ========================================================================

    pub async fn drain_outbox_once(&self) -> Result<usize> {
        let now = StateStore::now_ms();
        let due = self.store.list_due_outbox(now, 64).await?;
        let mut delivered = 0;

        for rec in due {
            match self.deliver_outbox_record(&rec).await {
                Ok(()) => {
                    self.store.mark_outbox_delivered(rec.id).await?;
                    delivered += 1;
                }
                Err(err) => {
                    let next_retry = rec.retry_count + 1;
                    match outbox_retry_delay(next_retry) {
                        Some(delay) => {
                            let next_at = StateStore::now_ms() + delay.as_millis() as i64;
                            warn!(
                                outbox_id = rec.id,
                                run_id = %rec.run_id,
                                kind = %rec.kind,
                                retry = next_retry,
                                error = ?err,
                                "Chat outbox delivery failed; scheduled retry"
                            );
                            self.store
                                .schedule_outbox_retry(rec.id, next_retry, next_at)
                                .await?;
                        }
                        None => {
                            error!(
                                outbox_id = rec.id,
                                run_id = %rec.run_id,
                                kind = %rec.kind,
                                error = ?err,
                                "Chat outbox delivery exceeded max retries; abandoning row"
                            );
                            self.store.mark_outbox_delivered(rec.id).await?;
                        }
                    }
                }
            }
        }

        Ok(delivered)
    }

    async fn deliver_outbox_record(&self, rec: &OutboxRecord) -> Result<()> {
        match rec.kind.as_str() {
            "RUN_STARTED" => self.deliver_run_started(rec).await,
            "APPROVAL_REQUESTED" => self.deliver_approval_requested(rec).await,
            "STEERING_CONSUMED" => self.deliver_steering_consumed(rec).await,
            "RUN_COMPLETED" | "RUN_FAILED" | "RUN_CANCELLED" => {
                self.deliver_run_finished(rec).await
            }
            other => {
                warn!(kind = %other, outbox_id = rec.id, "Unknown notification_outbox kind");
                Ok(())
            }
        }
    }

    async fn ensure_bindings_for_run(
        &self,
        run_id: &str,
        agent_id: &str,
    ) -> Result<Vec<ChatThreadBinding>> {
        let existing = self.store.list_chat_bindings_for_run(run_id).await?;
        if !existing.is_empty() {
            return Ok(existing);
        }

        let Some(prof) = self.snapshot.read().unwrap().agents.get(agent_id).cloned() else {
            return Ok(Vec::new());
        };
        let routine_override_channels = self
            .store
            .get_routine_run(run_id)
            .await?
            .and_then(|rr| rr.notify_channels)
            .filter(|chans| !chans.is_empty());
        let target_channels: &[String] = match routine_override_channels.as_deref() {
            Some(override_chans) => override_chans,
            None => &prof.route.announce_channels,
        };
        if target_channels.is_empty() {
            return Ok(Vec::new());
        }

        let short_code = run_short_code(run_id);
        let now = StateStore::now_ms();
        let mut created = Vec::new();

        for route_entry in target_channels {
            let Some((plugin_id, channel_id)) = route_entry.split_once(':') else {
                continue;
            };
            let plugin_id = plugin_id.trim();
            let channel_id = channel_id.trim();
            let Some(platform) = self
                .mcp_plugins
                .plugin_config(plugin_id)
                .and_then(|c| c.chat_platform.clone())
            else {
                continue;
            };

            let binding = ChatThreadBinding {
                run_id: run_id.to_string(),
                short_code: short_code.clone(),
                plugin_id: plugin_id.to_string(),
                platform,
                channel_id: channel_id.to_string(),
                thread_id: String::new(),
                status_msg_id: None,
                created_by_actor: None,
                updated_at: now,
            };
            self.store.upsert_chat_thread_binding(&binding).await?;
            created.push(binding);
        }

        Ok(created)
    }

    async fn deliver_run_started(&self, rec: &OutboxRecord) -> Result<()> {
        let bindings = self
            .ensure_bindings_for_run(&rec.run_id, &rec.agent_id)
            .await?;
        if bindings.is_empty() {
            return Ok(());
        }

        let payload: Value = serde_json::from_str(&rec.payload_json).unwrap_or_else(|_| json!({}));
        let run_sum = self.store.get_run_summary(&rec.run_id).await?;
        let mode_str = run_sum
            .as_ref()
            .map(|r| r.mode.as_str())
            .or_else(|| payload.get("mode").and_then(Value::as_str))
            .unwrap_or("readonly");
        let mode = RunMode::from_str(mode_str).unwrap_or(RunMode::Readonly);
        let goal = run_sum
            .as_ref()
            .map(|r| r.goal_summary.clone())
            .or_else(|| {
                payload
                    .get("goal")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_default();
        let step_budget = self.agent_step_budget(&rec.agent_id);

        for binding in bindings {
            let live_edits = self.plugin_supports_live_edits(&binding.plugin_id);
            if !live_edits && binding.created_by_actor.is_none() {
                // Append-only channels (e.g. WhatsApp) stay quiet on non-direct runs until milestones.
                continue;
            }

            let snap = StatusSnapshot {
                run_id: rec.run_id.clone(),
                short_code: binding.short_code.clone(),
                agent_id: rec.agent_id.clone(),
                mode,
                state: "RUNNING".to_string(),
                goal: goal.clone(),
                step_current: 1,
                step_budget,
                active_tool: None,
                cache_hit_pct: 0,
                show_cancel_button: true,
            };

            self.send_upsert_status(&binding, snap).await?;
            let key = BindingKey {
                run_id: binding.run_id,
                plugin_id: binding.plugin_id,
                channel_id: binding.channel_id,
            };
            self.coalescer
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .note_sent(key, Instant::now());
        }

        Ok(())
    }

    async fn deliver_approval_requested(&self, rec: &OutboxRecord) -> Result<()> {
        // Flush any dirty status edits prior to posting the approval card.
        let pending_edits = self
            .coalescer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .flush_run_immediate(&rec.run_id, Instant::now());
        for (key, snap) in pending_edits {
            let _ = self.dispatch_coalesced_snapshot(&key, snap).await;
        }

        let bindings = self
            .ensure_bindings_for_run(&rec.run_id, &rec.agent_id)
            .await?;
        if bindings.is_empty() {
            return Ok(());
        }

        let approval: ApprovalItem = serde_json::from_str(&rec.payload_json)?;
        let raw_args_str = serde_json::to_string(&approval.tool_args).unwrap_or_default();
        let tool_args_preview = truncate_chars(&raw_args_str, 500);
        let (diff_max, mention_gate) = {
            let guard = self.snapshot.read().unwrap();
            (
                guard.chat_cfg.diff_preview_max_chars,
                guard
                    .agents
                    .get(&rec.agent_id)
                    .is_none_or(|p| p.route.mention_approvers_on_gate),
            )
        };
        let diff_preview = approval
            .diff_preview
            .as_deref()
            .map(|d| truncate_chars(d, diff_max));

        for mut binding in bindings {
            let mention_actor_ids = if mention_gate {
                self.snapshot
                    .read()
                    .unwrap()
                    .rbac
                    .approver_actor_ids_for_platform(&binding.platform)
            } else {
                Vec::new()
            };

            let args = PromptApprovalArgs {
                channel_id: binding.channel_id.clone(),
                thread_id: non_empty_opt(&binding.thread_id),
                run_id: rec.run_id.clone(),
                short_code: binding.short_code.clone(),
                approval_id: approval.id.clone(),
                agent_id: rec.agent_id.clone(),
                tool_name: approval.tool_name.clone(),
                tool_args_preview: tool_args_preview.clone(),
                risk_summary: approval.risk_summary.clone(),
                diff_preview: diff_preview.clone(),
                mention_actor_ids,
            };

            let res: PromptApprovalResult = self
                .mcp_plugins
                .call_system_tool(&binding.plugin_id, TOOL_PROMPT_APPROVAL, &args)
                .await?;

            self.store
                .record_chat_approval_message(
                    &binding.plugin_id,
                    &binding.channel_id,
                    &res.message_id,
                    &approval.id,
                    &rec.run_id,
                )
                .await?;

            if binding.thread_id.is_empty() && !res.message_id.trim().is_empty() {
                binding.thread_id = res.message_id;
                self.store.upsert_chat_thread_binding(&binding).await?;
            }
        }

        Ok(())
    }

    async fn deliver_steering_consumed(&self, rec: &OutboxRecord) -> Result<()> {
        let payload: Value = serde_json::from_str(&rec.payload_json)?;
        let Some(plugin_id) = payload.get("plugin_id").and_then(Value::as_str) else {
            return Ok(());
        };
        let Some(channel_id) = payload.get("channel_id").and_then(Value::as_str) else {
            return Ok(());
        };
        let Some(message_id) = payload.get("message_id").and_then(Value::as_str) else {
            return Ok(());
        };

        let args = AckInputArgs {
            channel_id: channel_id.to_string(),
            message_id: message_id.to_string(),
            reaction: "white_check_mark".to_string(),
        };
        let _: AckInputResult = self
            .mcp_plugins
            .call_system_tool(plugin_id, TOOL_ACK_INPUT, &args)
            .await?;
        Ok(())
    }

    async fn deliver_run_finished(&self, rec: &OutboxRecord) -> Result<()> {
        self.coalescer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear_run(&rec.run_id);

        let bindings = self
            .ensure_bindings_for_run(&rec.run_id, &rec.agent_id)
            .await?;
        if bindings.is_empty() {
            return Ok(());
        }

        let payload: Value = serde_json::from_str(&rec.payload_json).unwrap_or_else(|_| json!({}));
        let state = payload
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("COMPLETED")
            .to_string();
        let summary_markdown = payload
            .get("summary_markdown")
            .and_then(Value::as_str)
            .unwrap_or("Run finished.")
            .to_string();

        for binding in bindings {
            let args = FinishRunArgs {
                channel_id: binding.channel_id.clone(),
                thread_id: non_empty_opt(&binding.thread_id),
                status_msg_id: binding.status_msg_id.clone(),
                run_id: rec.run_id.clone(),
                short_code: binding.short_code.clone(),
                agent_id: rec.agent_id.clone(),
                state: state.clone(),
                summary_markdown: summary_markdown.clone(),
            };
            let _: FinishRunResult = self
                .mcp_plugins
                .call_system_tool(&binding.plugin_id, TOOL_FINISH_RUN, &args)
                .await?;
        }

        info!(
            run_id = %rec.run_id,
            state = %state,
            "Delivered chat finish_run notifications"
        );
        Ok(())
    }

    pub async fn handle_step_stream_event(&self, event: &RunStreamEvent) -> Result<()> {
        let RunStreamEvent::StepCommitted {
            step,
            prompt_tokens,
            cached_tokens,
            ..
        } = event
        else {
            return Ok(());
        };

        let bindings = self.store.list_chat_bindings_for_run(&step.run_id).await?;
        if bindings.is_empty() {
            return Ok(());
        }

        let Some(run_sum) = self.store.get_run_summary(&step.run_id).await? else {
            return Ok(());
        };
        if matches!(
            run_sum.state.as_str(),
            "COMPLETED" | "FAILED" | "CANCELLED"
        ) {
            return Ok(());
        }

        let mode = RunMode::from_str(&run_sum.mode).unwrap_or(RunMode::Readonly);
        let step_budget = self.agent_step_budget(&run_sum.agent_id);
        let active_tool = summarize_step_active_tool(step);
        let cache_hit_pct = compute_cache_hit_pct(*prompt_tokens, *cached_tokens);
        let now = Instant::now();

        let mut immediate = Vec::new();
        {
            let mut coalescer = self.coalescer.lock().unwrap_or_else(|e| e.into_inner());
            for binding in bindings {
                let snap = StatusSnapshot {
                    run_id: step.run_id.clone(),
                    short_code: binding.short_code.clone(),
                    agent_id: run_sum.agent_id.clone(),
                    mode,
                    state: run_sum.state.clone(),
                    goal: run_sum.goal_summary.clone(),
                    step_current: step.seq,
                    step_budget,
                    active_tool: active_tool.clone(),
                    cache_hit_pct,
                    show_cancel_button: true,
                };
                let key = BindingKey {
                    run_id: binding.run_id.clone(),
                    plugin_id: binding.plugin_id.clone(),
                    channel_id: binding.channel_id.clone(),
                };
                if let Some(to_send) = coalescer.submit_step(key, snap, now) {
                    immediate.push((binding, to_send));
                }
            }
        }

        for (binding, snap) in immediate {
            self.send_upsert_status(&binding, snap).await?;
        }

        Ok(())
    }

    pub async fn flush_due_status_edits(&self) -> Result<usize> {
        let due = self
            .coalescer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take_due_flushes(Instant::now());

        let mut count = 0;
        for (key, snap) in due {
            if self.dispatch_coalesced_snapshot(&key, snap).await.is_ok() {
                count += 1;
            }
        }
        Ok(count)
    }

    async fn dispatch_coalesced_snapshot(
        &self,
        key: &BindingKey,
        snap: StatusSnapshot,
    ) -> Result<()> {
        let bindings = self.store.list_chat_bindings_for_run(&key.run_id).await?;
        let Some(binding) = bindings
            .into_iter()
            .find(|b| b.plugin_id == key.plugin_id && b.channel_id == key.channel_id)
        else {
            return Ok(());
        };
        self.send_upsert_status(&binding, snap).await
    }

    async fn send_upsert_status(
        &self,
        binding: &ChatThreadBinding,
        snap: StatusSnapshot,
    ) -> Result<()> {
        let args = snap.into_upsert_args(
            binding.channel_id.clone(),
            non_empty_opt(&binding.thread_id),
            binding.status_msg_id.clone(),
        );
        let res: UpsertStatusResult = self
            .mcp_plugins
            .call_system_tool(&binding.plugin_id, TOOL_UPSERT_STATUS, &args)
            .await?;

        let updated = ChatThreadBinding {
            thread_id: if res.thread_id.trim().is_empty() {
                binding.thread_id.clone()
            } else {
                res.thread_id
            },
            status_msg_id: if res.status_msg_id.trim().is_empty() {
                binding.status_msg_id.clone()
            } else {
                Some(res.status_msg_id)
            },
            updated_at: StateStore::now_ms(),
            ..binding.clone()
        };
        self.store.upsert_chat_thread_binding(&updated).await?;
        Ok(())
    }

    fn plugin_supports_live_edits(&self, plugin_id: &str) -> bool {
        self.mcp_plugins
            .plugin_config(plugin_id)
            .is_some_and(|c| c.chat_platform.is_some() && c.supports_live_edits)
    }

    fn agent_step_budget(&self, agent_id: &str) -> usize {
        self.snapshot
            .read()
            .unwrap()
            .agents
            .get(agent_id)
            .map(|p| p.step_budget)
            .unwrap_or(25)
    }
}

fn non_empty_opt(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn truncate_chars(raw: &str, max_chars: usize) -> String {
    if raw.chars().count() <= max_chars {
        return raw.to_string();
    }
    let mut out: String = raw.chars().take(max_chars).collect();
    out.push_str("\n... [truncated]");
    out
}
