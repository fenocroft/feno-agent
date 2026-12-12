#![cfg(target_os = "linux")]

use anyhow::{Context, Result, ensure};
use feno_protocol::{FenoConfig, NetworkMode, RunMode};
use fenod::{
    CroftManager,
    croft::{CroftTransport, PodmanCroftManager},
};
use serde_json::Value;
use std::{path::PathBuf, time::Duration};

#[tokio::test]
#[ignore = "requires rootless Podman, a local Alpine image, and FENO_TEST_STATIC_CROFT"]
async fn podman_host_injected_croft_test() -> Result<()> {
    let guest = std::env::var_os("FENO_TEST_STATIC_CROFT")
        .map(PathBuf::from)
        .context("FENO_TEST_STATIC_CROFT must point to a static musl feno-croft")?;
    let config = FenoConfig::from_toml_str(include_str!("../../../config/fenod.example.toml"))?;
    let mut agent = config.agents[0].clone();
    agent.id = format!("injection-{}", std::process::id());
    agent.croft.image = "docker.io/library/alpine:latest".into();
    agent.croft.network_mode = NetworkMode::None;
    let agent_id = agent.id.clone();
    let temp = tempfile::tempdir()?;
    let manager = PodmanCroftManager::new(
        temp.path().join("work"),
        temp.path().join("ipc"),
        vec![agent],
    )?
    .with_guest_binary_path(&guest)?
    .with_startup_timeout(Duration::from_secs(10));
    let spec = manager.build_primary_run_spec(&agent_id)?;
    let check = async {
        let tools = manager.list_tools(&agent_id, RunMode::Mutating).await?;
        ensure!(
            tools.iter().any(|tool| tool.name == "fs.read_range"),
            "guest did not expose filesystem tools"
        );
        let transport = CroftTransport::new(spec.rpc_endpoint);
        transport.ping(Duration::from_secs(2)).await?;

        let inspect = tokio::process::Command::new("podman")
            .args(["inspect", &spec.container_name])
            .output()
            .await?;
        ensure!(inspect.status.success(), "podman inspect failed");
        let info: Value = serde_json::from_slice(&inspect.stdout)?;
        let mounts = info[0]["Mounts"]
            .as_array()
            .context("missing container mounts")?;
        let source = guest.canonicalize()?;
        ensure!(
            mounts.iter().any(|mount| {
                mount["Destination"] == "/run/feno/bin/feno-croft"
                    && mount["RW"] == false
                    && mount["Source"].as_str() == source.to_str()
            }),
            "host guest payload was not mounted read-only"
        );
        Ok(())
    }
    .await;
    let shutdown = manager.shutdown().await;
    check.and(shutdown)
}
