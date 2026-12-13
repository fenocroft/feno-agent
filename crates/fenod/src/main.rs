use anyhow::{Context, Result};
use clap::Parser;
use feno_protocol::paths::PlatformPaths;
use feno_protocol::{FenoConfig, RunMode, expand_path, parse_duration_str};
use fenod::{
    ContextProvider, CroftManager, ScmProvider, ToolRouter,
    chat::ChatCoordinator,
    cli::Cli,
    context::ZeroVectorContextEngine,
    control::{ControlState, serve_control_plane},
    croft::PodmanCroftManager,
    ingress::{
        IngressEngine, mcp_events::McpEventSupervisor, schedulers::spawn_ingress_schedulers,
    },
    mcp_host::McpPluginManager,
    orchestrator::{Orchestrator, load_system_instructions},
    policy::{HostAndCroftToolRouter, MultiForgeScmProvider, host_tool_specs},
    providers::{build_provider_registry, compute_static_prefix_sha},
    routines::RoutineEngine,
    store::StateStore,
};
use reqwest::Client;
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    let raw_args: Vec<String> = std::env::args().collect();
    if raw_args.get(1).map(String::as_str) == Some("__netns-bridge") {
        #[cfg(target_os = "linux")]
        unsafe {
            let _ = libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
        }
        return fenod::croft::run_netns_bridge_from_args(&raw_args[2..]).await;
    }

    let cli = Cli::parse();

    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("fenod=info"));
    tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_target(true)
        .init();

    let config_path = cli
        .config
        .map(|p| expand_path(&p.to_string_lossy()))
        .unwrap_or_else(|| PlatformPaths::discover().config_file());
    info!(config = %config_path.display(), "Loading fenod configuration");
    let cfg = FenoConfig::load_from_path(&config_path)?;

    let state_db_path = expand_path(&cfg.daemon.state_db);
    let mirror_dir = expand_path(&cfg.daemon.mirror_dir);
    let worktree_dir = expand_path(&cfg.daemon.worktree_dir);
    let socket_dir = expand_path(&cfg.daemon.socket_dir);

    if let Some(db_parent) = state_db_path.parent()
        && !db_parent.as_os_str().is_empty()
    {
        ensure_dir(db_parent)?;
    }
    ensure_dir(&mirror_dir)?;
    ensure_dir(&worktree_dir)?;
    PlatformPaths::validate_socket_path(&socket_dir.join("e-000000000000/rpc.sock"))?;
    PlatformPaths::ensure_private_dir(&socket_dir)?;

    let store = StateStore::open(&state_db_path).await?;
    let http_client = Client::builder()
        .timeout(Duration::from_secs(300))
        .build()
        .context("failed building HTTP client")?;

    let providers = build_provider_registry(&cfg, http_client.clone())?;
    let context: Arc<dyn ContextProvider> =
        Arc::new(ZeroVectorContextEngine::from_config(store.clone(), &cfg));
    let podman_croft = Arc::new(PodmanCroftManager::from_config(&cfg)?);
    let croft: Arc<dyn CroftManager> = podman_croft.clone();
    let scm: Arc<dyn ScmProvider> = Arc::new(MultiForgeScmProvider::new(http_client.clone()));
    let mcp_plugins = Arc::new(
        McpPluginManager::from_configs(&cfg.mcp_plugins, http_client.clone())?
            .with_control_paths(config_path.clone(), store.platform_paths())?,
    );
    let tool_router: Arc<dyn ToolRouter> = Arc::new(
        HostAndCroftToolRouter::from_config(
            store.clone(),
            Arc::clone(&context),
            Arc::clone(&croft),
            scm,
            &cfg,
        )
        .with_mcp_plugins(Arc::clone(&mcp_plugins)),
    );

    // Register configured agents in SQLite with initial static_prefix_sha & heartbeat schedule.
    let now_ms = StateStore::now_ms();
    for agent in &cfg.agents {
        let sys_instructions = load_system_instructions(agent);
        let repomap = context
            .current_repomap(&agent.id)
            .await
            .unwrap_or_default();
        let init_tools = host_tool_specs(RunMode::Mutating);
        let init_prefix_sha = compute_static_prefix_sha(&sys_instructions, &repomap, &init_tools);
        let hb_dur = parse_duration_str(&agent.heartbeat_interval)?;
        let next_hb = now_ms + hb_dur.as_millis() as i64;

        store
            .upsert_agent(
                &agent.id,
                &agent.id,
                agent.croft.kind,
                Some(&init_prefix_sha),
                Some(next_hb),
            )
            .await?;
    }

    let wake_signal = Arc::new(Notify::new());
    let shutdown = CancellationToken::new();

    let ingress = Arc::new(IngressEngine::from_config(
        store.clone(),
        &cfg,
        &providers,
        Arc::clone(&wake_signal),
    )?);

    let routine_engine =
        RoutineEngine::from_config(store.clone(), &cfg, &providers, Arc::clone(&wake_signal))?;
    if let Err(err) = routine_engine.sync_all_static(StateStore::now_ms()).await {
        warn!(error = ?err, "Failed syncing static routine playbooks on startup");
    }
    ingress.attach_routine_engine(Arc::clone(&routine_engine));

    if let Err(err) = ingress.recover_pending_events().await {
        warn!(error = ?err, "Failed recovering pending triage events on startup");
    }

    let mcp_event_supervisor = McpEventSupervisor::from_config(
        store.clone(),
        Arc::clone(&ingress),
        Arc::clone(&mcp_plugins),
        &cfg,
        Arc::clone(&wake_signal),
    );

    let orchestrator = Arc::new(
        Orchestrator::from_config(
            store.clone(),
            &cfg,
            &providers,
            Arc::clone(&context),
            Arc::clone(&croft),
            tool_router,
            http_client,
            Arc::clone(&wake_signal),
        )?
        .with_mcp_event_supervisor(Arc::clone(&mcp_event_supervisor)),
    );
    routine_engine.attach_orchestrator(&orchestrator);

    let chat_coordinator = ChatCoordinator::from_config(
        store.clone(),
        Arc::clone(&ingress),
        Arc::clone(&orchestrator),
        Arc::clone(&mcp_plugins),
        &cfg,
    );

    let control_state = Arc::new(
        ControlState::new(
            store.clone(),
            Arc::clone(&ingress),
            Arc::clone(&orchestrator),
            Arc::clone(&croft),
        )
        .with_chat_coordinator(Arc::clone(&chat_coordinator))
        .with_mcp_event_supervisor(Arc::clone(&mcp_event_supervisor))
        .with_routine_engine(Arc::clone(&routine_engine))
        .with_token_budgets(&cfg),
    );

    let control_handles =
        serve_control_plane(&cfg.daemon, control_state, shutdown.clone()).await?;
    let chat_handles = chat_coordinator.spawn(shutdown.clone());
    let routine_handles = routine_engine.spawn(shutdown.clone())?;
    let plugin_health = {
        let manager = Arc::clone(&mcp_plugins);
        let store = store.clone();
        let shutdown = shutdown.clone();
        tokio::spawn(async move { manager.watch_health(&store, shutdown).await })
    };
    let scheduler_handles = spawn_ingress_schedulers(
        &cfg,
        store,
        context,
        ingress,
        Arc::clone(&wake_signal),
        shutdown.clone(),
    )?;
    mcp_event_supervisor.start(shutdown.clone()).await?;

    let orchestrator_handle = tokio::spawn(Arc::clone(&orchestrator).serve(shutdown.clone()));
    orchestrator.notify();

    info!(
        agents = cfg.agents.len(),
        unix_socket = %control_handles.unix_socket_path.display(),
        tcp_bind = ?control_handles.tcp_addr,
        "fenod started and ready"
    );

    wait_for_shutdown_signal().await;
    info!("Shutdown signal received; stopping fenod subsystems");

    shutdown.cancel();

    for task in control_handles.tasks {
        match tokio::time::timeout(Duration::from_secs(5), task).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(err))) => warn!(error = ?err, "Control listener returned error on shutdown"),
            Ok(Err(join_err)) => warn!(error = ?join_err, "Control listener task join error"),
            Err(_) => warn!("Timed out waiting for control listener shutdown"),
        }
    }

    for handle in chat_handles {
        let _ = tokio::time::timeout(Duration::from_secs(3), handle).await;
    }

    for handle in routine_handles {
        let _ = tokio::time::timeout(Duration::from_secs(3), handle).await;
    }

    for handle in scheduler_handles {
        let _ = tokio::time::timeout(Duration::from_secs(3), handle).await;
    }

    match tokio::time::timeout(Duration::from_secs(8), orchestrator_handle).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(err))) => warn!(error = ?err, "Orchestrator returned error on shutdown"),
        Ok(Err(join_err)) => warn!(error = ?join_err, "Orchestrator task join error"),
        Err(_) => warn!("Timed out waiting for orchestrator shutdown"),
    }

    mcp_event_supervisor.shutdown().await;
    let _ = tokio::time::timeout(Duration::from_secs(3), plugin_health).await;
    mcp_plugins.shutdown().await;

    if let Err(err) = podman_croft.shutdown().await {
        warn!(error = ?err, "Failed shutting down active crofts cleanly");
    }

    if control_handles.unix_socket_path.exists() {
        let _ = std::fs::remove_file(&control_handles.unix_socket_path);
    }

    info!("fenod stopped cleanly");
    Ok(())
}

fn ensure_dir(path: &Path) -> Result<()> {
    std::fs::create_dir_all(path)
        .with_context(|| format!("failed creating directory {}", path.display()))
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
