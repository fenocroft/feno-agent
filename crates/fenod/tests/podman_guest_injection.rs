#![cfg(target_os = "linux")]

use anyhow::{Context, Result, ensure};
use feno_protocol::{FenoConfig, NetworkMode, RunMode, paths::PlatformPaths};
use fenod::{
    CroftManager,
    croft::{CroftTransport, PodmanCroftManager},
};
use serde_json::{Value, json};
use std::{os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};
use tokio_util::sync::CancellationToken;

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

#[tokio::test]
#[ignore = "requires rootless Podman, a Debian 12 image, and FENO_TEST_STATIC_CROFT"]
async fn skill_script_executes_in_croft_ro_test() -> Result<()> {
    let guest = std::env::var_os("FENO_TEST_STATIC_CROFT")
        .map(PathBuf::from)
        .context("FENO_TEST_STATIC_CROFT must point to a static musl feno-croft")?;
    let config = FenoConfig::from_toml_str(include_str!("../../../config/fenod.example.toml"))?;
    let mut agent = config.agents[0].clone();
    agent.id = format!("skill-mount-{}", std::process::id());
    agent.croft.image = "docker.io/library/debian:12".into();
    agent.croft.network_mode = NetworkMode::None;
    let agent_id = agent.id.clone();
    let temp = tempfile::tempdir()?;
    let paths = PlatformPaths {
        config_dir: temp.path().join("config"),
        share_dir: temp.path().join("share"),
        data_dir: temp.path().join("data"),
        socket_dir: temp.path().join("ipc"),
    };
    let skill = paths.config_dir.join("skills/build-check");
    std::fs::create_dir_all(skill.join("scripts"))?;
    std::fs::write(
        skill.join("SKILL.md"),
        "+++\nname = \"build-check\"\ndescription = \"Build check\"\n+++\nRun the check.",
    )?;
    let script = skill.join("scripts/check.sh");
    std::fs::write(&script, "#!/bin/sh\nprintf 'inside croft\\n'\n")?;
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))?;
    let manager = PodmanCroftManager::new(
        temp.path().join("work"),
        paths.socket_dir.clone(),
        vec![agent],
    )?
    .with_platform_paths(paths)
    .with_guest_binary_path(&guest)?
    .with_startup_timeout(Duration::from_secs(10));
    let check = async {
        let result = manager.call_tool(&agent_id, "skill-run", RunMode::Mutating, None,
            "shell.exec", "execute", &json!({"command":"/run/feno/skills/build-check/scripts/check.sh"}),
            CancellationToken::new()).await?;
        ensure!(!result.is_error && result.combined_text().contains("inside croft"), "script failed: {result:?}");
        let result = manager.call_tool(&agent_id, "skill-run", RunMode::Mutating, None,
            "shell.exec", "rewrite", &json!({"command":"echo modified >> /run/feno/skills/build-check/scripts/check.sh"}),
            CancellationToken::new()).await?;
        ensure!(result.is_error && result.combined_text().contains("Read-only file system"), "write was not rejected by the read-only mount: {result:?}");
        ensure!(!std::fs::read_to_string(script)?.contains("modified"), "sandbox changed the host skill");
        Ok(())
    }.await;
    let shutdown = manager.shutdown().await;
    check.and(shutdown)
}
