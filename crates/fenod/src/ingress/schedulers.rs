use crate::{ContextProvider, ingress::IngressEngine, store::StateStore};
use anyhow::{Context, Result};
use feno_protocol::{
    AgentConfig, FenoConfig, ListRunsQuery, PostEventRequest, RepoConfig, expand_path,
    parse_duration_str,
};
use notify::{Event, EventKind, RecursiveMode, Watcher};
use serde_json::json;
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// Spawns all background ingress schedulers (per-agent heartbeat timers, per-repo git mirror
/// pollers, and optional `inotify` directory watchers), gated by `shutdown`.
pub fn spawn_ingress_schedulers(
    cfg: &FenoConfig,
    store: StateStore,
    context: Arc<dyn ContextProvider>,
    ingress: Arc<IngressEngine>,
    wake_signal: Arc<Notify>,
    shutdown: CancellationToken,
) -> Result<Vec<JoinHandle<()>>> {
    let mut handles = Vec::new();

    for agent in &cfg.agents {
        let hb_interval = parse_duration_str(&agent.heartbeat_interval).with_context(|| {
            format!(
                "invalid heartbeat_interval '{}' for agent '{}'",
                agent.heartbeat_interval, agent.id
            )
        })?;

        // 1. Per-agent heartbeat timer
        {
            let agent_clone = agent.clone();
            let store_clone = store.clone();
            let ingress_clone = Arc::clone(&ingress);
            let wake_clone = Arc::clone(&wake_signal);
            let cancel_clone = shutdown.clone();
            handles.push(tokio::spawn(async move {
                heartbeat_loop(
                    agent_clone,
                    hb_interval,
                    store_clone,
                    ingress_clone,
                    wake_clone,
                    cancel_clone,
                )
                .await;
            }));
        }

        // 2. Per-agent-repo git mirror pollers
        for repo in &agent.repos {
            let poll_interval = parse_duration_str(&repo.poll_interval).with_context(|| {
                format!(
                    "invalid poll_interval '{}' for agent '{}' repo '{}'",
                    repo.poll_interval, agent.id, repo.id
                )
            })?;
            let agent_id = agent.id.clone();
            let repo_clone = repo.clone();
            let store_clone = store.clone();
            let context_clone = Arc::clone(&context);
            let ingress_clone = Arc::clone(&ingress);
            let cancel_clone = shutdown.clone();
            handles.push(tokio::spawn(async move {
                repo_poll_loop(
                    agent_id,
                    repo_clone,
                    poll_interval,
                    store_clone,
                    context_clone,
                    ingress_clone,
                    cancel_clone,
                )
                .await;
            }));
        }

        // 3. Optional inotify filesystem watcher for `agent.watch_dirs`
        if !agent.watch_dirs.is_empty() {
            let agent_id = agent.id.clone();
            let watch_dirs = agent.watch_dirs.clone();
            let ingress_clone = Arc::clone(&ingress);
            let cancel_clone = shutdown.clone();
            handles.push(tokio::spawn(async move {
                inotify_watch_loop(agent_id, watch_dirs, ingress_clone, cancel_clone).await;
            }));
        }
    }

    Ok(handles)
}

/// Executes one heartbeat cycle for `agent`:
/// 1. Expires stale `PENDING` approvals across the store.
/// 2. Wakes any `SLEEPING` runs for `agent.id` back to `QUEUED` and notifies `Orchestrator`.
/// 3. Submits a normalized `heartbeat` event if no run is currently `RUNNING` or `QUEUED` for `agent.id`.
pub async fn execute_heartbeat_tick(
    agent: &AgentConfig,
    interval: Duration,
    store: &StateStore,
    ingress: &IngressEngine,
    wake_signal: &Notify,
) -> Result<()> {
    let now = StateStore::now_ms();
    let interval_ms = (interval.as_millis() as i64).max(1);
    let _ = store
        .set_agent_next_heartbeat(&agent.id, now + interval_ms)
        .await;

    let expired = store.expire_stale_approvals().await?;
    let woken = store.wake_sleeping_runs(&agent.id).await?;
    if expired > 0 || !woken.is_empty() {
        wake_signal.notify_waiters();
    }

    if !woken.is_empty() {
        debug!(
            agent_id = %agent.id,
            woken_count = woken.len(),
            "Heartbeat woke SLEEPING runs; skipping idle heartbeat event"
        );
        return Ok(());
    }

    let running = store
        .list_runs(&ListRunsQuery {
            agent_id: Some(agent.id.clone()),
            state: Some("RUNNING".to_string()),
            limit: Some(1),
            ..Default::default()
        })
        .await?;
    let queued = store
        .list_runs(&ListRunsQuery {
            agent_id: Some(agent.id.clone()),
            state: Some("QUEUED".to_string()),
            limit: Some(1),
            ..Default::default()
        })
        .await?;

    if running.runs.is_empty() && queued.runs.is_empty() {
        let bucket = now / interval_ms;
        let dedupe_key = format!("heartbeat:{}:{bucket}", agent.id);
        let _ = ingress
            .ingest_event(PostEventRequest {
                agent_id: agent.id.clone(),
                source: "heartbeat".to_string(),
                dedupe_key: Some(dedupe_key),
                mode: None,
                goal: None,
                payload: json!({
                    "agent_id": agent.id,
                    "timestamp_ms": now,
                }),
            })
            .await;
    }

    Ok(())
}

async fn heartbeat_loop(
    agent: AgentConfig,
    interval: Duration,
    store: StateStore,
    ingress: Arc<IngressEngine>,
    wake_signal: Arc<Notify>,
    shutdown: CancellationToken,
) {
    let interval_ms = (interval.as_millis() as i64).max(1);
    let _ = store
        .set_agent_next_heartbeat(&agent.id, StateStore::now_ms() + interval_ms)
        .await;

    let mut ticker = tokio::time::interval_at(Instant::now() + interval, interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            _ = ticker.tick() => {
                if let Err(err) = execute_heartbeat_tick(
                    &agent,
                    interval,
                    &store,
                    &ingress,
                    &wake_signal,
                )
                .await
                {
                    warn!(agent_id = %agent.id, error = ?err, "Heartbeat tick failed");
                }
            }
        }
    }
}

/// Polls an attached repository mirror once. When `initial_synced == false`, performs initial
/// indexing without emitting a `git_poll` event; on subsequent polls where `indexed_head_sha`
/// advances, submits a deduplicated `git_poll` event.
pub async fn poll_repo_tick(
    agent_id: &str,
    repo: &RepoConfig,
    initial_synced: &mut bool,
    context: &dyn ContextProvider,
    ingress: &IngressEngine,
) -> Result<Option<String>> {
    let refreshed = context.refresh_repo(agent_id, repo).await?;
    if !*initial_synced {
        *initial_synced = true;
        return Ok(None);
    }

    let Some(snap) = refreshed else {
        return Ok(None);
    };

    let dedupe_key = format!("git:{agent_id}:{}:{}", repo.id, snap.indexed_head_sha);
    let trusted = crate::context::git_mirror::matches_watched_branch(
        &snap.mirror_path,
        &repo.watch_branches,
        &snap.indexed_head_sha,
    )
    .await;
    info!(
        agent_id = %agent_id,
        repo_id = %repo.id,
        head_sha = %snap.indexed_head_sha,
        "Detected advanced repository HEAD; submitting git_poll event"
    );

    let resp = ingress
        .ingest_event_with_origin(
            PostEventRequest {
                agent_id: agent_id.to_string(),
                source: "git_poll".to_string(),
                dedupe_key: Some(dedupe_key),
                mode: None,
                goal: None,
                payload: json!({
                    "repo_id": repo.id,
                    "remote": repo.remote,
                    "head_sha": snap.indexed_head_sha,
                }),
            },
            trusted,
        )
        .await?;

    Ok(Some(resp.event_id))
}

async fn repo_poll_loop(
    agent_id: String,
    repo: RepoConfig,
    interval: Duration,
    store: StateStore,
    context: Arc<dyn ContextProvider>,
    ingress: Arc<IngressEngine>,
    shutdown: CancellationToken,
) {
    let mut initial_synced = store
        .get_repo_snapshot(&repo.id)
        .await
        .ok()
        .flatten()
        .is_some();

    if !initial_synced
        && let Err(err) =
            poll_repo_tick(&agent_id, &repo, &mut initial_synced, context.as_ref(), &ingress).await
    {
        warn!(
            agent_id = %agent_id,
            repo_id = %repo.id,
            error = ?err,
            "Initial repository mirror sync failed (will retry on poll_interval)"
        );
    }

    let mut ticker = tokio::time::interval_at(Instant::now() + interval, interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            _ = ticker.tick() => {
                if let Err(err) = poll_repo_tick(
                    &agent_id,
                    &repo,
                    &mut initial_synced,
                    context.as_ref(),
                    &ingress,
                )
                .await
                {
                    warn!(
                        agent_id = %agent_id,
                        repo_id = %repo.id,
                        error = ?err,
                        "Repository poll tick failed"
                    );
                }
            }
        }
    }
}

fn is_actionable_fs_event(event: &Event) -> bool {
    if !matches!(
        event.kind,
        EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_)
    ) {
        return false;
    }

    event
        .paths
        .iter()
        .any(|p| !is_ignored_watch_path(p))
}

fn is_ignored_watch_path(path: &Path) -> bool {
    path.components().any(|c| {
        let s = c.as_os_str().to_string_lossy();
        s == ".git" || s.ends_with(".swp") || s.ends_with('~')
    })
}

async fn inotify_watch_loop(
    agent_id: String,
    watch_dirs: Vec<String>,
    ingress: Arc<IngressEngine>,
    shutdown: CancellationToken,
) {
    let (tx, mut rx) = mpsc::channel::<notify::Result<Event>>(256);

    let mut watcher = match notify::recommended_watcher(move |res| {
        let _ = tx.try_send(res);
    }) {
        Ok(w) => w,
        Err(err) => {
            warn!(
                agent_id = %agent_id,
                error = ?err,
                "Failed initializing notify RecommendedWatcher"
            );
            return;
        }
    };

    let mut watched_any = false;
    for raw_dir in &watch_dirs {
        let expanded = expand_path(raw_dir);
        if !expanded.exists() {
            warn!(
                agent_id = %agent_id,
                dir = %expanded.display(),
                "Configured watch_dir does not exist; skipping inotify registration"
            );
            continue;
        }
        match watcher.watch(&expanded, RecursiveMode::Recursive) {
            Ok(()) => {
                watched_any = true;
                info!(
                    agent_id = %agent_id,
                    dir = %expanded.display(),
                    "Watching directory via inotify"
                );
            }
            Err(err) => {
                warn!(
                    agent_id = %agent_id,
                    dir = %expanded.display(),
                    error = ?err,
                    "Failed watching directory"
                );
            }
        }
    }

    if !watched_any {
        return;
    }

    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            maybe_ev = rx.recv() => {
                let Some(res) = maybe_ev else {
                    break;
                };
                match res {
                    Ok(event) if is_actionable_fs_event(&event) => {
                        let paths: Vec<String> = event
                            .paths
                            .iter()
                            .filter(|p| !is_ignored_watch_path(p))
                            .map(|p| p.to_string_lossy().into_owned())
                            .collect();
                        if paths.is_empty() {
                            continue;
                        }
                        let primary_path = &paths[0];
                        // 2-second bucket deduplicates rapid multi-event editor saves on the same file.
                        let bucket = StateStore::now_ms() / 2_000;
                        let dedupe_key = format!("inotify:{agent_id}:{primary_path}:{bucket}");
                        if let Err(err) = ingress
                            .ingest_event(PostEventRequest {
                                agent_id: agent_id.clone(),
                                source: "inotify".to_string(),
                                dedupe_key: Some(dedupe_key),
                                mode: None,
                                goal: None,
                                payload: json!({
                                    "kind": format!("{:?}", event.kind),
                                    "paths": paths,
                                }),
                            })
                            .await
                        {
                            warn!(
                                agent_id = %agent_id,
                                error = ?err,
                                "Failed ingesting inotify event"
                            );
                        }
                    }
                    Ok(_) => {}
                    Err(err) => {
                        warn!(agent_id = %agent_id, error = ?err, "inotify watch error");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ModelProvider;
    use async_trait::async_trait;
    use feno_protocol::{
        ContentBlock, ContextPayload, CroftConfig, CroftKind, ModelOutput, NetworkMode,
        PolicyConfig, RunMode, StopReason, TokenUsage,
    };
    use std::collections::HashMap;
    use std::sync::Mutex;

    struct AlwaysWakeGate;

    #[async_trait]
    impl ModelProvider for AlwaysWakeGate {
        fn model_id(&self) -> &str {
            "gate"
        }

        fn max_context_tokens(&self) -> i64 {
            8192
        }

        async fn complete(&self, _payload: &ContextPayload) -> Result<ModelOutput> {
            Ok(ModelOutput {
                model_id: "gate".into(),
                blocks: vec![ContentBlock::Text {
                    text: "{\"wake\":true,\"mode\":\"readonly\",\"goal\":\"check\",\"reason\":\"change\"}".into(),
                }],
                stop_reason: StopReason::EndTurn,
                usage: TokenUsage::default(),
            })
        }
    }

    struct StubContext {
        shas: Mutex<Vec<Option<String>>>,
    }

    #[async_trait]
    impl ContextProvider for StubContext {
        async fn refresh_repo(
            &self,
            _agent_id: &str,
            repo: &RepoConfig,
        ) -> Result<Option<crate::RepoSnapshotInfo>> {
            let next = self.shas.lock().unwrap().pop().flatten();
            Ok(next.map(|sha| crate::RepoSnapshotInfo {
                repo_id: repo.id.clone(),
                remote_url: repo.remote.clone(),
                mirror_path: "/tmp/mirror.git".into(),
                indexed_head_sha: sha,
                repomap_text: String::new(),
            }))
        }

        async fn current_repomap(&self, _agent_id: &str) -> Result<String> {
            Ok(String::new())
        }

        async fn checkout_readonly_worktree(
            &self,
            _repo_id: &str,
            _run_id: &str,
        ) -> Result<(std::path::PathBuf, String)> {
            Ok(("/tmp/wt".into(), "sha".into()))
        }

        async fn cleanup_readonly_worktree(
            &self,
            _repo_id: &str,
            _worktree_path: &Path,
        ) -> Result<()> {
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
        ) -> Result<Vec<crate::DocSearchHit>> {
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn heartbeat_wakes_sleeping_runs_and_repo_poller_emits_only_after_initial_sync() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        store
            .upsert_agent("agent-s", "agent-s", CroftKind::Podman, None, None)
            .await
            .unwrap();

        let repo = RepoConfig {
            id: "r1".into(),
            remote: "https://github.com/acme/r1.git".into(),
            poll_interval: "1m".into(),
            watch_branches: vec!["main".into()],
            repomap_token_budget: 1024,
            docs_globs: vec![],
            scm_kind: None,
            scm_token_env: None,
            scm_api_base_url: None,
            webhook_secret_env: None,
        };
        let agent = AgentConfig {
            id: "agent-s".into(),
            system_prompt_file: "/tmp/none.md".into(),
            gate_model: "g".into(),
            worker_model: "g".into(),
            compactor_model: None,
            escalation_model: None,
            escalation_failure_threshold: 3,
            heartbeat_interval: "5m".into(),
            max_steps_per_wake: 10,
            lease_ms: 60_000,
            watch_dirs: vec![],
            croft: CroftConfig {
                kind: CroftKind::Podman,
                oci_runtime: None,
                image: "localhost/feno-croft:latest".into(),
                cpus: 1,
                memory_mb: 1024,
                max_ephemeral_workers: 2,
                network_mode: NetworkMode::None,
                allowed_domains: vec![],
            },
            repos: vec![repo.clone()],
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

        let mut gate_map: HashMap<String, Arc<dyn ModelProvider>> = HashMap::new();
        gate_map.insert("agent-s".into(), Arc::new(AlwaysWakeGate));
        let wake = Arc::new(Notify::new());
        let ingress =
            IngressEngine::new(store.clone(), std::slice::from_ref(&agent), gate_map, wake.clone())
                .unwrap();

        // Create a SLEEPING run and verify heartbeat wakes it to QUEUED
        let sleeping_id = store
            .create_run_with_initial_turn("agent-s", None, RunMode::Mutating, "sleep", None, "hi")
            .await
            .unwrap();
        store
            .transition_run_state(&sleeping_id, "SLEEPING")
            .await
            .unwrap();

        execute_heartbeat_tick(&agent, Duration::from_secs(300), &store, &ingress, &wake)
            .await
            .unwrap();
        let woken_summary = store.get_run_summary(&sleeping_id).await.unwrap().unwrap();
        assert_eq!(woken_summary.state, "QUEUED");

        // Repo poll: initial sync returns None (no git_poll event); second poll with unchanged None returns None;
        // third poll with advanced SHA emits git_poll event and creates run!
        let ctx = StubContext {
            shas: Mutex::new(vec![Some("sha_2".into()), None, Some("sha_1".into())]),
        };
        let mut synced = false;
        assert!(
            poll_repo_tick("agent-s", &repo, &mut synced, &ctx, &ingress)
                .await
                .unwrap()
                .is_none()
        );
        assert!(synced);
        assert!(
            poll_repo_tick("agent-s", &repo, &mut synced, &ctx, &ingress)
                .await
                .unwrap()
                .is_none()
        );
        let ev_id = poll_repo_tick("agent-s", &repo, &mut synced, &ctx, &ingress)
            .await
            .unwrap()
            .expect("advanced SHA must emit git_poll event");
        let ev = store.get_event(&ev_id).await.unwrap().unwrap();
        assert_eq!(ev.dedupe_key, "git:agent-s:r1:sha_2");
        assert_eq!(ev.triage_status, "ACCEPTED");
    }
}
