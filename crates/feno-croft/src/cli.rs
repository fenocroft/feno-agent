use crate::{Endpoint, CroftConfig, CroftServer, spawn_proxy_bridge};
use anyhow::Context;
use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};
use tokio::signal::unix::{SignalKind, signal};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

/// Unprivileged stateless MCP guest server for `feno` sandboxes.
#[derive(Debug, Clone, Parser)]
#[command(name = "feno-croft", version, about)]
pub struct CliArgs {
    /// Stateless MCP NDJSON RPC listen endpoint (`unix:///path`, `tcp://host:port`, `vsock://port`).
    #[arg(long, default_value = "unix:///run/feno/rpc.sock")]
    pub listen: String,

    /// Optional upstream host CONNECT proxy endpoint (`unix:///path`, `tcp://host:port`, `vsock://[cid:]port`).
    #[arg(long)]
    pub proxy_bridge: Option<String>,

    /// Local guest TCP address bound when `--proxy-bridge` is enabled.
    #[arg(long, default_value = "127.0.0.1:8118")]
    pub proxy_listen: SocketAddr,

    /// Optional upstream FenoCroft host bridge endpoint (`unix:///path`, `tcp://host:port`, `vsock://[cid:]port`)
    /// exposing the per-run Host MCP Bridge and Credential-Injecting Upstream Proxy.
    #[arg(long)]
    pub host_bridge: Option<String>,

    /// Local guest TCP address bound when `--host-bridge` is enabled.
    #[arg(long, default_value = "127.0.0.1:8119")]
    pub host_bridge_listen: SocketAddr,

    /// Workspace root directory inside the croft.
    #[arg(long, default_value = "/workspace")]
    pub workspace: PathBuf,

    /// Directory for full tool stdout/stderr spillover logs.
    #[arg(long, default_value = "/tmp/artifacts")]
    pub artifact_dir: PathBuf,
}

pub fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

pub async fn run_with_cli(args: CliArgs) -> anyhow::Result<()> {
    let listen_endpoint = Endpoint::parse(&args.listen)
        .with_context(|| format!("invalid --listen endpoint '{}'", args.listen))?;

    let proxy_upstream = match args.proxy_bridge.as_deref() {
        Some(raw) => Some(
            Endpoint::parse(raw)
                .with_context(|| format!("invalid --proxy-bridge endpoint '{raw}'"))?,
        ),
        None => None,
    };

    let host_bridge_upstream = match args.host_bridge.as_deref() {
        Some(raw) => Some(
            Endpoint::parse(raw)
                .with_context(|| format!("invalid --host-bridge endpoint '{raw}'"))?,
        ),
        None => None,
    };

    let shutdown = CancellationToken::new();
    spawn_signal_watcher(shutdown.clone());

    let proxy_handle = if let Some(upstream) = proxy_upstream {
        Some(
            spawn_proxy_bridge(args.proxy_listen, upstream, shutdown.clone())
                .await
                .context("failed to bind local --proxy-bridge listener")?,
        )
    } else {
        None
    };

    let host_bridge_handle = if let Some(upstream) = host_bridge_upstream {
        Some(
            spawn_proxy_bridge(args.host_bridge_listen, upstream, shutdown.clone())
                .await
                .context("failed to bind local --host-bridge listener")?,
        )
    } else {
        None
    };

    let server = CroftServer::new(CroftConfig {
        workspace_dir: args.workspace,
        artifact_dir: args.artifact_dir,
    })
    .context("failed initializing CroftServer")?;

    server
        .bind_and_serve(&listen_endpoint, shutdown.clone())
        .await
        .context("feno-croft RPC server exited with error")?;

    shutdown.cancel();
    if let Some(proxy) = proxy_handle {
        let _ = proxy.task.await;
    }
    if let Some(bridge) = host_bridge_handle {
        let _ = bridge.task.await;
    }

    Ok(())
}

fn spawn_signal_watcher(shutdown: CancellationToken) {
    tokio::spawn(async move {
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sigint = signal(SignalKind::interrupt()).ok();

        tokio::select! {
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<Option<()>>().await;
                }
            } => {
                tracing::info!("received SIGTERM; initiating graceful shutdown");
            }
            _ = async {
                if let Some(ref mut s) = sigint {
                    s.recv().await;
                } else {
                    std::future::pending::<Option<()>>().await;
                }
            } => {
                tracing::info!("received SIGINT; initiating graceful shutdown");
            }
        }
        shutdown.cancel();
    });
}
