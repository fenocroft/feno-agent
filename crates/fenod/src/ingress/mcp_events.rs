use crate::{
    ingress::IngressEngine,
    mcp_host::{McpPluginManager, McpPushFrame, is_invalid_cursor_error},
    store::{
        IngestMcpOccurrenceOutcome, McpSubscriptionRow, NewDynamicWatchSubSpec, StateStore,
        UpsertStaticMcpSubSpec,
    },
};
use anyhow::{Context, Result, anyhow, bail};
use feno_protocol::{
    AgentConfig, AgentMcpEventSourceConfig, EventOccurrence, EventsPollParams, EventsStreamParams,
    EventsSubscribeParams, EventsUnsubscribeParams, FenoConfig, McpEventDeliveryMode,
    McpEventDeliveryPreference, RunMode, RunStepDto, RunStreamEvent, canonicalize_json,
    encode_standard_webhook_secret, events_extension_meta, negotiate_delivery_mode,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex as TokioMutex, Notify, broadcast},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

pub const MAX_WATCH_TIMEOUT_MS: u64 = 86_400_000;
const DEFAULT_WATCH_TIMEOUT_MS: u64 = 300_000;
const MAX_CONSECUTIVE_POLL_DRAIN_PAGES: usize = 10;
const POLL_PAGE_LIMIT: u32 = 50;

#[derive(Debug, Clone)]
pub struct McpEventSupervisorOptions {
    pub scheduler_tick_interval: Duration,
    pub push_watchdog_timeout: Duration,
    pub push_reconnect_backoff_override: Option<Duration>,
    pub min_poll_interval_ms: u64,
}

impl Default for McpEventSupervisorOptions {
    fn default() -> Self {
        Self {
            scheduler_tick_interval: Duration::from_millis(500),
            push_watchdog_timeout: Duration::from_secs(120),
            push_reconnect_backoff_override: None,
            min_poll_interval_ms: 1_000,
        }
    }
}

fn push_backoff_delay(failure_count: u32, override_delay: Option<Duration>) -> Duration {
    if failure_count == 0 {
        return Duration::ZERO;
    }
    if let Some(d) = override_delay {
        return d;
    }
    let base_ms: u64 = match failure_count {
        1 => 1_000,
        2 => 2_000,
        3 => 5_000,
        _ => 30_000,
    };
    let jitter_ms: u64 = rand::random_range(0..=150);
    Duration::from_millis(base_ms + jitter_ms)
}

fn compute_static_config_hash(
    agent_id: &str,
    src: &AgentMcpEventSourceConfig,
    canonical_args_json: &str,
    public_webhook_base_url: Option<&str>,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(agent_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(src.plugin.as_bytes());
    hasher.update(b"\0");
    hasher.update(src.event.as_bytes());
    hasher.update(b"\0");
    hasher.update(canonical_args_json.as_bytes());
    hasher.update(b"\0");
    hasher.update(format!("{:?}", src.delivery).as_bytes());
    hasher.update(b"\0");
    hasher.update(src.max_run_mode.as_str().as_bytes());
    hasher.update(b"\0");
    hasher.update(if src.bypass_triage_gate { b"1" } else { b"0" });
    hasher.update(b"\0");
    hasher.update(src.max_replay_age_ms.to_le_bytes());
    hasher.update(b"\0");
    hasher.update(public_webhook_base_url.unwrap_or("").trim().as_bytes());
    hex::encode(hasher.finalize())
}

pub struct McpEventSupervisor {
    store: StateStore,
    ingress: Arc<IngressEngine>,
    mcp_plugins: Arc<McpPluginManager>,
    agents: Vec<AgentConfig>,
    agent_lookup: HashMap<String, AgentConfig>,
    public_webhook_base_url: StdMutex<Option<String>>,
    wake_signal: Arc<Notify>,
    triage_notify: Arc<Notify>,
    poll_notify: Arc<Notify>,
    event_bus: StdMutex<Option<broadcast::Sender<RunStreamEvent>>>,
    options: McpEventSupervisorOptions,
    webhook_reg_lock: TokioMutex<()>,
    active_push_tasks: TokioMutex<HashMap<String, CancellationToken>>,
    background_handles: TokioMutex<Vec<JoinHandle<()>>>,
    loops_started: AtomicBool,
    daemon_shutdown: StdMutex<Option<CancellationToken>>,
}

impl McpEventSupervisor {
    pub fn new(
        store: StateStore,
        ingress: Arc<IngressEngine>,
        mcp_plugins: Arc<McpPluginManager>,
        agents: Vec<AgentConfig>,
        public_webhook_base_url: Option<String>,
        wake_signal: Arc<Notify>,
    ) -> Arc<Self> {
        let mut agent_lookup = HashMap::with_capacity(agents.len());
        for a in &agents {
            agent_lookup.insert(a.id.clone(), a.clone());
        }
        let normalized_pub = public_webhook_base_url
            .map(|u| u.trim().trim_end_matches('/').to_string())
            .filter(|u| !u.is_empty());

        Arc::new(Self {
            store,
            ingress,
            mcp_plugins,
            agents,
            agent_lookup,
            public_webhook_base_url: StdMutex::new(normalized_pub),
            wake_signal,
            triage_notify: Arc::new(Notify::new()),
            poll_notify: Arc::new(Notify::new()),
            event_bus: StdMutex::new(None),
            options: McpEventSupervisorOptions::default(),
            webhook_reg_lock: TokioMutex::new(()),
            active_push_tasks: TokioMutex::new(HashMap::new()),
            background_handles: TokioMutex::new(Vec::new()),
            loops_started: AtomicBool::new(false),
            daemon_shutdown: StdMutex::new(None),
        })
    }

    pub fn from_config(
        store: StateStore,
        ingress: Arc<IngressEngine>,
        mcp_plugins: Arc<McpPluginManager>,
        cfg: &FenoConfig,
        wake_signal: Arc<Notify>,
    ) -> Arc<Self> {
        Self::new(
            store,
            ingress,
            mcp_plugins,
            cfg.agents.clone(),
            cfg.daemon.public_webhook_base_url.clone(),
            wake_signal,
        )
    }

    pub fn with_options(
        store: StateStore,
        ingress: Arc<IngressEngine>,
        mcp_plugins: Arc<McpPluginManager>,
        agents: Vec<AgentConfig>,
        public_webhook_base_url: Option<String>,
        wake_signal: Arc<Notify>,
        options: McpEventSupervisorOptions,
    ) -> Arc<Self> {
        let mut agent_lookup = HashMap::with_capacity(agents.len());
        for a in &agents {
            agent_lookup.insert(a.id.clone(), a.clone());
        }
        let normalized_pub = public_webhook_base_url
            .map(|u| u.trim().trim_end_matches('/').to_string())
            .filter(|u| !u.is_empty());

        Arc::new(Self {
            store,
            ingress,
            mcp_plugins,
            agents,
            agent_lookup,
            public_webhook_base_url: StdMutex::new(normalized_pub),
            wake_signal,
            triage_notify: Arc::new(Notify::new()),
            poll_notify: Arc::new(Notify::new()),
            event_bus: StdMutex::new(None),
            options,
            webhook_reg_lock: TokioMutex::new(()),
            active_push_tasks: TokioMutex::new(HashMap::new()),
            background_handles: TokioMutex::new(Vec::new()),
            loops_started: AtomicBool::new(false),
            daemon_shutdown: StdMutex::new(None),
        })
    }

    pub fn attach_event_bus(&self, tx: broadcast::Sender<RunStreamEvent>) {
        *self.event_bus.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
    }

    pub fn set_public_webhook_base_url(&self, base_url: Option<String>) {
        let normalized = base_url
            .map(|u| u.trim().trim_end_matches('/').to_string())
            .filter(|u| !u.is_empty());
        *self
            .public_webhook_base_url
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = normalized;
    }

    pub fn public_webhook_base_url(&self) -> Option<String> {
        self.public_webhook_base_url
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn store(&self) -> &StateStore {
        &self.store
    }

    /// Returns the total number of spawned background tasks (`0` when `[agents.mcp_events]` is
    /// empty and no dynamic watchers are active — `WP-9` Hard Invariant #1).
    pub async fn active_task_count(&self) -> usize {
        let bg = self.background_handles.lock().await.len();
        let push = self.active_push_tasks.lock().await.len();
        bg + push
    }

    fn has_configured_static_sources(&self) -> bool {
        self.agents.iter().any(|a| !a.mcp_events.is_empty())
    }

    fn default_repo_for_agent(&self, agent_id: &str) -> Option<String> {
        self.agent_lookup
            .get(agent_id)
            .and_then(|a| a.repos.first().map(|r| r.id.clone()))
    }

    /// Reconciles `[[agents.mcp_events]]` entries into `mcp_event_subscriptions`:
    /// - Validates `(plugin, event, arguments)` against `events/list` `inputSchema` (failing fast on invalid filters).
    /// - Negotiates NAT-first delivery mode (`webhook` if `public_webhook_base_url` set & supported, else `push -> poll`).
    /// - Records `status = 'ERROR'` if a plugin only supports `webhook` without `public_webhook_base_url`.
    pub async fn reconcile_static_subscriptions(&self) -> Result<Vec<McpSubscriptionRow>> {
        let pub_url = self.public_webhook_base_url();
        let mut active_hashes = Vec::new();
        let mut pending_specs = Vec::new();

        for agent in &self.agents {
            for src in &agent.mcp_events {
                let canonical_args = canonicalize_json(src.arguments.clone());
                let args_json = serde_json::to_string(&canonical_args)
                    .context("failed serializing MCP event filter arguments")?;
                let config_hash = compute_static_config_hash(
                    &agent.id,
                    src,
                    &args_json,
                    pub_url.as_deref(),
                );
                active_hashes.push(config_hash.clone());
                pending_specs.push((agent.id.clone(), src.clone(), canonical_args, args_json, config_hash));
            }
        }

        let paused = self
            .store
            .pause_stale_static_mcp_subscriptions(&active_hashes)
            .await?;
        for old_sub in paused {
            self.cancel_push_task(&old_sub.id).await;
            if old_sub.delivery_mode == McpEventDeliveryMode::Webhook
                && let Some(ref remote_id) = old_sub.remote_sub_id
            {
                let _ = self
                    .mcp_plugins
                    .events_unsubscribe(
                        &old_sub.plugin_id,
                        &EventsUnsubscribeParams {
                            name: old_sub.event_name,
                            subscription_id: remote_id.clone(),
                            meta: events_extension_meta(),
                        },
                    )
                    .await;
            }
        }

        if pending_specs.is_empty() {
            return Ok(Vec::new());
        }

        let mut reconciled = Vec::with_capacity(pending_specs.len());
        for (agent_id, src, canonical_args, args_json, config_hash) in pending_specs {
            let descriptor = self
                .mcp_plugins
                .validate_event_subscription(&src.plugin, &src.event, &canonical_args)
                .await?;

            match negotiate_delivery_mode(src.delivery, &descriptor.delivery, pub_url.as_deref()) {
                Ok(delivery_mode) => {
                    let row = self
                        .store
                        .upsert_static_mcp_subscription(&UpsertStaticMcpSubSpec {
                            agent_id: &agent_id,
                            plugin_id: &src.plugin,
                            event_name: &src.event,
                            args_json: &args_json,
                            config_hash: &config_hash,
                            delivery_mode,
                            max_run_mode: src.max_run_mode,
                            bypass_triage: src.bypass_triage_gate,
                            max_age_ms: src.max_replay_age_ms,
                        })
                        .await?;
                    reconciled.push(row);
                }
                Err(neg_err) => {
                    let err_msg = format!("{neg_err:#}");
                    error!(
                        agent_id = %agent_id,
                        plugin = %src.plugin,
                        event = %src.event,
                        error = %err_msg,
                        "Failed negotiating MCP event delivery mode; marking subscription ERROR"
                    );
                    let fallback_mode = match src.delivery {
                        McpEventDeliveryPreference::Poll => McpEventDeliveryMode::Poll,
                        McpEventDeliveryPreference::Webhook => McpEventDeliveryMode::Webhook,
                        McpEventDeliveryPreference::Push | McpEventDeliveryPreference::Auto => {
                            McpEventDeliveryMode::Webhook
                        }
                    };
                    let row = self
                        .store
                        .upsert_static_mcp_subscription_error(
                            &agent_id,
                            &src.plugin,
                            &src.event,
                            &args_json,
                            &config_hash,
                            fallback_mode,
                            src.max_run_mode,
                            src.bypass_triage_gate,
                            src.max_replay_age_ms,
                            &err_msg,
                        )
                        .await?;
                    reconciled.push(row);
                }
            }
        }

        Ok(reconciled)
    }

    /// Starts the additive MCP event supervisor.
    ///
    /// **WP-9 Hard Invariant #1:** When `[agents.mcp_events]` is empty across all agents and
    /// zero active subscriptions exist in SQLite, `start` performs zero work and spawns zero tasks.
    pub async fn start(self: &Arc<Self>, shutdown: CancellationToken) -> Result<()> {
        *self
            .daemon_shutdown
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(shutdown);

        let has_static = self.has_configured_static_sources();
        let existing_active = self.store.list_active_mcp_subscriptions(None).await?;

        if !has_static && existing_active.is_empty() {
            return Ok(());
        }

        let _ = self.reconcile_static_subscriptions().await?;
        let active = self.store.list_active_mcp_subscriptions(None).await?;
        if active.is_empty() {
            return Ok(());
        }

        // Activate initial subscriptions BEFORE starting the periodic renewal/poll loop so
        // `activate_subscription` and `renew_due_webhooks` never double-subscribe at t=0.
        for sub in active {
            self.activate_subscription(sub).await;
        }

        self.ensure_background_loops_started().await;

        Ok(())
    }

    async fn ensure_background_loops_started(self: &Arc<Self>) {
        if self
            .loops_started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }

        let shutdown = self
            .daemon_shutdown
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .unwrap_or_default();

        let mut handles = self.background_handles.lock().await;

        // 1. Central Poll + Webhook TTL Renewal + Dynamic Watch Expiry Sweep loop
        {
            let sup = Arc::clone(self);
            let cancel = shutdown.clone();
            handles.push(tokio::spawn(async move {
                sup.run_central_scheduler_loop(cancel).await;
            }));
        }

        // 2. Pending MCP Event Triage worker loop
        {
            let sup = Arc::clone(self);
            let cancel = shutdown;
            handles.push(tokio::spawn(async move {
                sup.run_triage_loop(cancel).await;
            }));
        }
    }

    async fn activate_subscription(self: &Arc<Self>, sub: McpSubscriptionRow) {
        if sub.status != "ACTIVE" {
            return;
        }
        match sub.delivery_mode {
            McpEventDeliveryMode::Push => {
                self.spawn_push_task(sub.id).await;
            }
            McpEventDeliveryMode::Poll => {
                self.poll_notify.notify_waiters();
            }
            McpEventDeliveryMode::Webhook => {
                if let Err(err) = self.ensure_webhook_registered(&sub).await {
                    warn!(
                        sub_id = %sub.id,
                        plugin = %sub.plugin_id,
                        event = %sub.event_name,
                        error = ?err,
                        "Initial webhook events/subscribe failed (will retry on scheduler loop)"
                    );
                    let retry_at = StateStore::now_ms() + 2_000;
                    let _ = self
                        .store
                        .set_mcp_subscription_next_action(
                            &sub.id,
                            Some(retry_at),
                            Some(&format!("{err:#}")),
                        )
                        .await;
                }
            }
        }
    }

    async fn spawn_push_task(self: &Arc<Self>, sub_id: String) {
        let parent_shutdown = self
            .daemon_shutdown
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .unwrap_or_default();

        let sub_cancel = parent_shutdown.child_token();
        {
            let mut guard = self.active_push_tasks.lock().await;
            if guard.contains_key(&sub_id) {
                return;
            }
            guard.insert(sub_id.clone(), sub_cancel.clone());
        }

        let sup = Arc::clone(self);
        let handle = tokio::spawn(async move {
            sup.run_push_subscription_loop(sub_id.clone(), sub_cancel)
                .await;
            sup.active_push_tasks.lock().await.remove(&sub_id);
        });
        self.background_handles.lock().await.push(handle);
    }

    async fn cancel_push_task(&self, sub_id: &str) {
        if let Some(tok) = self.active_push_tasks.lock().await.remove(sub_id) {
            tok.cancel();
        }
    }

    async fn run_push_subscription_loop(
        self: &Arc<Self>,
        sub_id: String,
        sub_cancel: CancellationToken,
    ) {
        let mut failure_count: u32 = 0;

        'outer: loop {
            if sub_cancel.is_cancelled() {
                return;
            }

            let sub = match self.store.get_mcp_subscription(&sub_id).await {
                Ok(Some(s)) if s.status == "ACTIVE" && s.delivery_mode == McpEventDeliveryMode::Push => s,
                _ => return,
            };

            let arguments: Value =
                serde_json::from_str(&sub.args_json).unwrap_or_else(|_| json!({}));
            let stream_params = EventsStreamParams {
                name: sub.event_name.clone(),
                arguments,
                cursor: sub.cursor.clone(),
                max_age_ms: Some(sub.max_age_ms),
                meta: events_extension_meta(),
            };

            let mut rx = match self
                .mcp_plugins
                .events_stream(&sub.plugin_id, &stream_params)
                .await
            {
                Ok(rx) => rx,
                Err(err) => {
                    if is_invalid_cursor_error(&err) {
                        warn!(
                            sub_id = %sub.id,
                            plugin = %sub.plugin_id,
                            cursor = ?sub.cursor,
                            "MCP push server rejected cursor (-32023 InvalidCursor); resetting cursor to NULL"
                        );
                        let _ = self
                            .store
                            .reset_mcp_subscription_cursor_with_warning(
                                &sub.id,
                                sub.cursor.as_deref(),
                                &format!("{err:#}"),
                            )
                            .await;
                        failure_count = 0;
                        continue 'outer;
                    }

                    failure_count = failure_count.saturating_add(1);
                    let delay = push_backoff_delay(
                        failure_count,
                        self.options.push_reconnect_backoff_override,
                    );
                    warn!(
                        sub_id = %sub.id,
                        plugin = %sub.plugin_id,
                        event = %sub.event_name,
                        failure_count,
                        backoff_ms = delay.as_millis(),
                        error = ?err,
                        "Failed opening MCP events/stream; backing off before reconnect"
                    );
                    tokio::select! {
                        biased;
                        () = sub_cancel.cancelled() => return,
                        () = tokio::time::sleep(delay) => continue 'outer,
                    }
                }
            };

            let watchdog = self.options.push_watchdog_timeout;
            loop {
                tokio::select! {
                    biased;
                    () = sub_cancel.cancelled() => return,
                    timed = tokio::time::timeout(watchdog, rx.recv()) => {
                        match timed {
                            Err(_) => {
                                warn!(
                                    sub_id = %sub.id,
                                    plugin = %sub.plugin_id,
                                    watchdog_ms = watchdog.as_millis(),
                                    "MCP push stream dead-connection watchdog expired; reconnecting"
                                );
                                failure_count = failure_count.saturating_add(1);
                                break;
                            }
                            Ok(None) => {
                                debug!(
                                    sub_id = %sub.id,
                                    plugin = %sub.plugin_id,
                                    "MCP push events/stream closed (EOF); reconnecting"
                                );
                                failure_count = failure_count.saturating_add(1);
                                break;
                            }
                            Ok(Some(Err(frame_err))) => {
                                if is_invalid_cursor_error(&frame_err) {
                                    let latest_cursor = self
                                        .store
                                        .get_mcp_subscription(&sub.id)
                                        .await
                                        .ok()
                                        .flatten()
                                        .and_then(|s| s.cursor);
                                    warn!(
                                        sub_id = %sub.id,
                                        plugin = %sub.plugin_id,
                                        cursor = ?latest_cursor,
                                        "MCP push stream returned -32023 InvalidCursor; resetting cursor to NULL and reconnecting immediately"
                                    );
                                    let _ = self
                                        .store
                                        .reset_mcp_subscription_cursor_with_warning(
                                            &sub.id,
                                            latest_cursor.as_deref(),
                                            &format!("{frame_err:#}"),
                                        )
                                        .await;
                                    failure_count = 0;
                                    continue 'outer;
                                }

                                warn!(
                                    sub_id = %sub.id,
                                    plugin = %sub.plugin_id,
                                    error = ?frame_err,
                                    "MCP push events/stream returned error; reconnecting"
                                );
                                failure_count = failure_count.saturating_add(1);
                                break;
                            }
                            Ok(Some(Ok(McpPushFrame::Active(active)))) => {
                                failure_count = 0;
                                if let Err(err) = self
                                    .store
                                    .update_mcp_subscription_cursor(&sub.id, Some(&active.cursor))
                                    .await
                                {
                                    warn!(sub_id = %sub.id, error = ?err, "Failed updating active cursor watermark");
                                }
                            }
                            Ok(Some(Ok(McpPushFrame::Occurrence(ev)))) => {
                                failure_count = 0;
                                match self
                                    .ingest_occurrence(&sub.id, &ev.occurrence, ev.truncated)
                                    .await
                                {
                                    Ok(true) => {
                                        // One-shot dynamic watcher completed!
                                        return;
                                    }
                                    Ok(false) => {}
                                    Err(err) => {
                                        warn!(
                                            sub_id = %sub.id,
                                            error = ?err,
                                            "Failed ingesting MCP push event occurrence"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }

            let delay = push_backoff_delay(
                failure_count,
                self.options.push_reconnect_backoff_override,
            );
            tokio::select! {
                biased;
                () = sub_cancel.cancelled() => return,
                () = tokio::time::sleep(delay) => {}
            }
        }
    }

    async fn run_central_scheduler_loop(self: &Arc<Self>, shutdown: CancellationToken) {
        let mut ticker = tokio::time::interval(self.options.scheduler_tick_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            let notified = self.poll_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if shutdown.is_cancelled() {
                break;
            }

            if let Err(err) = self.sweep_expired_watches().await {
                warn!(error = ?err, "Failed sweeping expired MCP watch_and_sleep subscriptions");
            }
            if let Err(err) = self.poll_due_subscriptions().await {
                warn!(error = ?err, "Failed polling due MCP event subscriptions");
            }
            if let Err(err) = self.renew_due_webhooks().await {
                warn!(error = ?err, "Failed renewing due MCP webhook subscriptions");
            }

            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = &mut notified => {}
                _ = ticker.tick() => {}
            }
        }
    }

    async fn run_triage_loop(&self, shutdown: CancellationToken) {
        loop {
            let notified = self.triage_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if shutdown.is_cancelled() {
                break;
            }

            if let Err(err) = self.ingress.recover_pending_events().await {
                warn!(error = ?err, "MCP event triage worker failed processing pending events");
            }

            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = &mut notified => {}
                () = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
    }

    /// Executes one cycle of the SEP-3415 Poll Driver (`events/poll`), draining up to 10
    /// consecutive `hasMore == true` burst pages immediately before yielding.
    pub async fn poll_due_subscriptions(&self) -> Result<()> {
        let now = StateStore::now_ms();
        let due = self
            .store
            .list_due_mcp_subscriptions(McpEventDeliveryMode::Poll, now)
            .await?;

        for sub in due {
            for _page in 0..MAX_CONSECUTIVE_POLL_DRAIN_PAGES {
                let Some(current) = self.store.get_mcp_subscription(&sub.id).await? else {
                    break;
                };
                if current.status != "ACTIVE" {
                    break;
                }

                let arguments: Value =
                    serde_json::from_str(&current.args_json).unwrap_or_else(|_| json!({}));
                let poll_params = EventsPollParams {
                    name: current.event_name.clone(),
                    arguments,
                    cursor: current.cursor.clone(),
                    max_age_ms: Some(current.max_age_ms),
                    limit: Some(POLL_PAGE_LIMIT),
                    meta: events_extension_meta(),
                };

                match self
                    .mcp_plugins
                    .events_poll(&current.plugin_id, &poll_params)
                    .await
                {
                    Ok(poll_res) => {
                        let completed_at = StateStore::now_ms();
                        let next_action_at = if poll_res.has_more {
                            completed_at
                        } else {
                            let delay_ms = poll_res
                                .next_poll_ms
                                .unwrap_or(30_000)
                                .max(self.options.min_poll_interval_ms);
                            completed_at + (delay_ms as i64)
                        };

                        let effective_cursor = poll_res
                            .cursor
                            .as_deref()
                            .or_else(|| poll_res.events.last().and_then(|e| e.cursor.as_deref()));
                        let default_repo = self.default_repo_for_agent(&current.agent_id);

                        let outcomes = self
                            .store
                            .ingest_mcp_poll_batch(
                                &current.id,
                                &poll_res.events,
                                poll_res.truncated,
                                effective_cursor,
                                next_action_at,
                                default_repo.as_deref(),
                            )
                            .await?;

                        let mut expired_one_shot = false;
                        for outcome in outcomes {
                            if self.post_process_ingest_outcome(outcome).await {
                                expired_one_shot = true;
                            }
                        }

                        if !poll_res.has_more || expired_one_shot {
                            break;
                        }
                    }
                    Err(err) => {
                        if is_invalid_cursor_error(&err) {
                            warn!(
                                sub_id = %current.id,
                                plugin = %current.plugin_id,
                                cursor = ?current.cursor,
                                "events/poll returned -32023 InvalidCursor; resetting cursor to NULL"
                            );
                            let _ = self
                                .store
                                .reset_mcp_subscription_cursor_with_warning(
                                    &current.id,
                                    current.cursor.as_deref(),
                                    &format!("{err:#}"),
                                )
                                .await;
                            let _ = self
                                .store
                                .set_mcp_subscription_next_action(
                                    &current.id,
                                    Some(StateStore::now_ms()),
                                    Some(&format!("{err:#}")),
                                )
                                .await;
                        } else {
                            warn!(
                                sub_id = %current.id,
                                plugin = %current.plugin_id,
                                event = %current.event_name,
                                error = ?err,
                                "events/poll failed; scheduling retry"
                            );
                            let retry_at = StateStore::now_ms()
                                + (self.options.min_poll_interval_ms.max(1_000) as i64);
                            let _ = self
                                .store
                                .set_mcp_subscription_next_action(
                                    &current.id,
                                    Some(retry_at),
                                    Some(&format!("{err:#}")),
                                )
                                .await;
                        }
                        break;
                    }
                }
            }
        }

        Ok(())
    }

    /// Registers or renews any due `delivery_mode = 'webhook'` subscriptions at 80% TTL.
    pub async fn renew_due_webhooks(&self) -> Result<()> {
        let _guard = self.webhook_reg_lock.lock().await;
        let now = StateStore::now_ms();
        let due = self
            .store
            .list_due_mcp_subscriptions(McpEventDeliveryMode::Webhook, now)
            .await?;

        for sub in due {
            let Some(fresh) = self.store.get_mcp_subscription(&sub.id).await? else {
                continue;
            };
            if fresh.status != "ACTIVE"
                || fresh
                    .next_action_at
                    .is_some_and(|next_at| next_at > StateStore::now_ms())
            {
                continue;
            }
            if let Err(err) = self.ensure_webhook_registered_locked(&fresh).await {
                warn!(
                    sub_id = %fresh.id,
                    plugin = %fresh.plugin_id,
                    event = %fresh.event_name,
                    error = ?err,
                    "Webhook events/subscribe renewal failed; scheduling retry"
                );
                let retry_at = StateStore::now_ms() + 2_000;
                let _ = self
                    .store
                    .set_mcp_subscription_next_action(
                        &fresh.id,
                        Some(retry_at),
                        Some(&format!("{err:#}")),
                    )
                    .await;
            }
        }
        Ok(())
    }

    pub async fn ensure_webhook_registered(&self, sub: &McpSubscriptionRow) -> Result<()> {
        let _guard = self.webhook_reg_lock.lock().await;
        self.ensure_webhook_registered_locked(sub).await
    }

    async fn ensure_webhook_registered_locked(&self, sub: &McpSubscriptionRow) -> Result<()> {
        let base_url = self.public_webhook_base_url().ok_or_else(|| {
            anyhow!("Plugin requires webhook delivery; set daemon.public_webhook_base_url")
        })?;
        let endpoint = format!("{}/v1/mcp-webhooks/{}", base_url.trim_end_matches('/'), sub.id);

        let secret = match sub.webhook_secret.as_deref().filter(|s| !s.is_empty()) {
            Some(existing) => existing.to_string(),
            None => {
                let mut raw_key = [0_u8; 32];
                rand::fill(&mut raw_key);
                let encoded = encode_standard_webhook_secret(&raw_key);
                // Persist secret BEFORE invoking `events/subscribe` so synchronous challenge
                // requests arriving while `events/subscribe` is in flight verify immediately.
                self.store
                    .set_mcp_subscription_webhook_secret(&sub.id, &encoded)
                    .await?;
                encoded
            }
        };

        let arguments: Value =
            serde_json::from_str(&sub.args_json).unwrap_or_else(|_| json!({}));
        let sub_res = self
            .mcp_plugins
            .events_subscribe(
                &sub.plugin_id,
                &EventsSubscribeParams {
                    name: sub.event_name.clone(),
                    arguments,
                    endpoint,
                    secret,
                    meta: events_extension_meta(),
                },
            )
            .await?;

        let ttl_ms = sub_res.ttl_ms.unwrap_or(3_600_000).max(50);
        let renew_delay_ms = ((u128::from(ttl_ms) * 4) / 5).max(40) as i64;
        let next_action_at = StateStore::now_ms() + renew_delay_ms;

        self.store
            .set_mcp_subscription_remote_registration(
                &sub.id,
                &sub_res.subscription_id,
                sub_res.cursor.as_deref(),
                Some(next_action_at),
            )
            .await?;

        info!(
            sub_id = %sub.id,
            remote_sub_id = %sub_res.subscription_id,
            plugin = %sub.plugin_id,
            event = %sub.event_name,
            ttl_ms,
            "Registered SEP-3415 Standard Webhooks subscription"
        );
        Ok(())
    }

    /// Sweeps expired `events.watch_and_sleep` subscriptions (`now_ms >= expires_at`), committing
    /// `"WATCH_TIMEOUT_EXPIRED"` `TOOL_RESULT` steps and waking sleeping runs back to `QUEUED`.
    pub async fn sweep_expired_watches(&self) -> Result<usize> {
        let now = StateStore::now_ms();
        let expired = self.store.expire_due_watch_subscriptions(now).await?;
        let count = expired.len();

        for item in expired {
            self.cancel_push_task(&item.subscription.id).await;

            if item.subscription.delivery_mode == McpEventDeliveryMode::Webhook
                && let Some(ref remote_id) = item.subscription.remote_sub_id
            {
                let mgr = Arc::clone(&self.mcp_plugins);
                let pid = item.subscription.plugin_id.clone();
                let ename = item.subscription.event_name.clone();
                let rid = remote_id.clone();
                tokio::spawn(async move {
                    let _ = mgr
                        .events_unsubscribe(
                            &pid,
                            &EventsUnsubscribeParams {
                                name: ename,
                                subscription_id: rid,
                                meta: events_extension_meta(),
                            },
                        )
                        .await;
                });
            }

            if let Some(step) = item.step {
                self.publish_step_committed(step).await;
            }
            if item.woke_run {
                self.publish_state_changed(&item.run_id, "QUEUED");
            }
            self.wake_signal.notify_waiters();
        }

        Ok(count)
    }

    /// Ingests a single SEP-3415 `EventOccurrence` (called by Push Driver and `/v1/mcp-webhooks/{sub_id}`).
    /// Returns `Ok(true)` if `sub_id` was a `one_shot` dynamic watcher that is now complete.
    pub async fn ingest_occurrence(
        &self,
        sub_id: &str,
        occurrence: &EventOccurrence,
        truncated: bool,
    ) -> Result<bool> {
        let sub = self.store.get_mcp_subscription(sub_id).await?;
        let default_repo = sub
            .as_ref()
            .and_then(|s| self.default_repo_for_agent(&s.agent_id));

        let outcome = self
            .store
            .ingest_mcp_occurrence(sub_id, occurrence, truncated, default_repo.as_deref())
            .await?;

        Ok(self.post_process_ingest_outcome(outcome).await)
    }

    async fn post_process_ingest_outcome(&self, outcome: IngestMcpOccurrenceOutcome) -> bool {
        match outcome {
            IngestMcpOccurrenceOutcome::StaticEvent {
                event_id,
                deduplicated,
                bypassed_run_id,
            } => {
                if !deduplicated {
                    if bypassed_run_id.is_some() {
                        self.wake_signal.notify_waiters();
                    } else if self
                        .ingress
                        .try_route_event_to_routines(&event_id)
                        .await
                        .unwrap_or(false)
                    {
                        // Claimed and staged/filtered deterministically by `RoutineEngine`.
                    } else if self.loops_started.load(Ordering::SeqCst) {
                        self.triage_notify.notify_waiters();
                    } else if let Err(err) = self.ingress.triage_event_by_id(&event_id).await {
                        warn!(
                            event_id = %event_id,
                            error = ?err,
                            "Inline triage failed for MCP event occurrence"
                        );
                    }
                }
                false
            }
            IngestMcpOccurrenceOutcome::WokeWatchRun {
                run_id,
                step,
                subscription_expired,
                unsub_info,
            } => {
                if let Some((plugin_id, event_name, remote_sub_id)) = unsub_info {
                    let mgr = Arc::clone(&self.mcp_plugins);
                    tokio::spawn(async move {
                        let _ = mgr
                            .events_unsubscribe(
                                &plugin_id,
                                &EventsUnsubscribeParams {
                                    name: event_name,
                                    subscription_id: remote_sub_id,
                                    meta: events_extension_meta(),
                                },
                            )
                            .await;
                    });
                }

                if let Some(step) = step {
                    self.publish_step_committed(step).await;
                }
                self.publish_state_changed(&run_id, "QUEUED");
                self.wake_signal.notify_waiters();
                subscription_expired
            }
            IngestMcpOccurrenceOutcome::SubscriptionInactive => true,
        }
    }

    /// Validates `(plugin, event, arguments)` for `events.watch_and_sleep`, atomically inserts a
    /// `one_shot = 1` dynamic subscription + transitions `run_id` to `'SLEEPING'`, and activates
    /// the delivery driver (`WP-9` Section 6.2).
    pub async fn register_run_watch(
        self: &Arc<Self>,
        agent_id: &str,
        run_id: &str,
        run_mode: RunMode,
        call_id: &str,
        raw_args: &Value,
    ) -> Result<McpSubscriptionRow> {
        let plugin_id = raw_args
            .get("plugin")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("events.watch_and_sleep requires a non-empty 'plugin' string"))?;

        let event_name = raw_args
            .get("event")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("events.watch_and_sleep requires a non-empty 'event' string"))?;

        if let Some(agent_cfg) = self.agent_lookup.get(agent_id) {
            let attached_via_mcp = agent_cfg.mcp.iter().any(|a| a.plugin == plugin_id);
            let attached_via_events = agent_cfg.mcp_events.iter().any(|e| e.plugin == plugin_id);
            if !attached_via_mcp && !attached_via_events {
                bail!(
                    "MCP plugin '{plugin_id}' is not attached to agent '{agent_id}'"
                );
            }
        }

        let filter_args = match raw_args.get("arguments") {
            Some(v) if !v.is_null() => {
                if !v.is_object() {
                    bail!("events.watch_and_sleep 'arguments' must be a JSON object");
                }
                canonicalize_json(v.clone())
            }
            _ => json!({}),
        };

        let timeout_ms = raw_args
            .get("timeout_ms")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_WATCH_TIMEOUT_MS)
            .clamp(1, MAX_WATCH_TIMEOUT_MS);

        let descriptor = self
            .mcp_plugins
            .validate_event_subscription(plugin_id, event_name, &filter_args)
            .await?;

        let pub_url = self.public_webhook_base_url();
        let delivery_mode = negotiate_delivery_mode(
            McpEventDeliveryPreference::Auto,
            &descriptor.delivery,
            pub_url.as_deref(),
        )?;

        let args_json = serde_json::to_string(&filter_args)
            .context("failed serializing watch_and_sleep filter arguments")?;
        let expires_at = StateStore::now_ms() + (timeout_ms as i64);

        let row = self
            .store
            .insert_watch_subscription_and_sleep_run(&NewDynamicWatchSubSpec {
                agent_id,
                plugin_id,
                event_name,
                args_json: &args_json,
                delivery_mode,
                max_run_mode: run_mode,
                max_age_ms: (timeout_ms as i64).min(300_000),
                wake_run_id: run_id,
                wake_tool_use_id: call_id,
                expires_at,
            })
            .await?;

        self.ensure_background_loops_started().await;
        self.activate_subscription(row.clone()).await;

        info!(
            run_id = %run_id,
            agent_id = %agent_id,
            sub_id = %row.id,
            plugin = %plugin_id,
            event = %event_name,
            delivery = %delivery_mode,
            timeout_ms,
            "Run parked in SLEEPING waiting on one-shot MCP event watcher"
        );

        Ok(row)
    }

    /// Gracefully unsubscribes active webhook subscriptions and awaits spawned background tasks.
    pub async fn shutdown(&self) {
        let push_tokens: Vec<CancellationToken> = self
            .active_push_tasks
            .lock()
            .await
            .drain()
            .map(|(_, t)| t)
            .collect();
        for tok in push_tokens {
            tok.cancel();
        }

        if let Ok(active_webhooks) = self
            .store
            .list_active_mcp_subscriptions(Some(McpEventDeliveryMode::Webhook))
            .await
        {
            for sub in active_webhooks {
                if sub.one_shot
                    && let Some(ref remote_id) = sub.remote_sub_id
                {
                    let _ = self
                        .mcp_plugins
                        .events_unsubscribe(
                            &sub.plugin_id,
                            &EventsUnsubscribeParams {
                                name: sub.event_name,
                                subscription_id: remote_id.clone(),
                                meta: events_extension_meta(),
                            },
                        )
                        .await;
                }
            }
        }

        let handles: Vec<JoinHandle<()>> = self.background_handles.lock().await.drain(..).collect();
        for handle in handles {
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }
    }

    fn publish_state_changed(&self, run_id: &str, state: &str) {
        let sender = self
            .event_bus
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(bus) = sender {
            let _ = bus.send(RunStreamEvent::StateChanged {
                run_id: run_id.to_string(),
                state: state.to_string(),
                updated_at: StateStore::now_ms(),
            });
        }
    }

    async fn publish_step_committed(&self, step: RunStepDto) {
        let sender = self
            .event_bus
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(bus) = sender {
            let (prompt_tokens, cached_tokens, completion_tokens) =
                match self.store.get_run_summary(&step.run_id).await {
                    Ok(Some(sum)) => {
                        (sum.prompt_tokens, sum.cached_tokens, sum.completion_tokens)
                    }
                    _ => (0, 0, 0),
                };
            let _ = bus.send(RunStreamEvent::StepCommitted {
                step,
                prompt_tokens,
                cached_tokens,
                completion_tokens,
            });
        }
    }
}
