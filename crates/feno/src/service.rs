use anyhow::{Context, Result, ensure};
use clap::Subcommand;
use feno_protocol::{
    FenoConfig,
    paths::{PlatformPaths, is_executable_file},
};
use std::{
    env,
    path::{Path, PathBuf},
};
use tokio::process::Command;

#[derive(Debug, Clone, Subcommand)]
pub enum ServiceAction {
    /// Install the per-user service; optionally enable and start it.
    Install {
        #[arg(long)]
        enable: bool,
    },
    /// Show the per-user service status.
    Status,
}

pub(crate) fn daemon_binary() -> PathBuf {
    env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join("fenod")))
        .filter(|p| is_executable_file(p))
        .or_else(|| {
            env::var_os("PATH").and_then(|path| {
                env::split_paths(&path)
                    .map(|dir| dir.join("fenod"))
                    .find(|p| p.is_absolute() && is_executable_file(p))
            })
        })
        .unwrap_or_else(|| PathBuf::from("/usr/bin/fenod"))
}

pub(crate) fn systemd_unit(bin: &Path, config: &Path) -> String {
    fn quote(path: &Path) -> String {
        let path = path.to_string_lossy().replace('%', "%%").replace('$', "$$");
        if path
            .chars()
            .any(|ch| ch.is_whitespace() || matches!(ch, '\\' | '"' | '\''))
        {
            return format!(
                "\"{}\"",
                path.replace('\\', "\\\\")
                    .replace('"', "\\\"")
                    .replace('\n', "\\n")
                    .replace('\r', "\\r")
            );
        }
        path
    }
    include_str!("../../../config/systemd/fenod.service").replace(
        "ExecStart=/usr/bin/fenod",
        &format!("ExecStart={} --config {}", quote(bin), quote(config)),
    )
}

pub(crate) fn packaged_unit_present() -> bool {
    Path::new("/usr/lib/systemd/user/fenod.service").is_file()
}

pub async fn run(action: &ServiceAction) -> Result<String> {
    match action {
        ServiceAction::Install { enable } => install(*enable).await,
        ServiceAction::Status => status().await,
    }
}

#[cfg(target_os = "linux")]
pub(crate) async fn install(enable: bool) -> Result<String> {
    let paths = PlatformPaths::discover();
    let config_path = paths.config_file();
    let (_, bootstrapped) = FenoConfig::load_or_bootstrap(&config_path, &paths)?;
    let unit = PlatformPaths::systemd_user_dir().join("fenod.service");
    if !packaged_unit_present() && !unit.exists() {
        let bin = daemon_binary();
        ensure!(
            is_executable_file(&bin),
            "cannot locate fenod; install it alongside feno"
        );
        let contents = systemd_unit(&bin, &config_path);
        crate::onboarding::write_scaffold_file(
            &unit,
            &contents,
            false,
            &mut Vec::new(),
            &mut Vec::new(),
        )?;
    }
    checked(Command::new("systemctl").args(["--user", "daemon-reload"])).await?;
    if enable {
        checked(Command::new("systemctl").args(["--user", "enable", "--now", "fenod.service"]))
            .await?;
        if bootstrapped {
            Ok(format!(
                "Bootstrapped {} and started fenod.service",
                config_path.display()
            ))
        } else {
            Ok("fenod.service enabled and started".into())
        }
    } else {
        Ok("fenod.service installed; use `feno service install --enable` to start it".into())
    }
}

#[cfg(target_os = "linux")]
pub(crate) async fn restart() -> Result<String> {
    checked(Command::new("systemctl").args(["--user", "restart", "fenod.service"])).await?;
    Ok("fenod.service restarted".into())
}

#[cfg(target_os = "linux")]
async fn status() -> Result<String> {
    let mut command = Command::new("systemctl");
    command.args(["--user", "--no-pager", "status", "fenod.service"]);
    let output = command
        .output()
        .await
        .context("running systemctl --user status")?;
    // systemctl uses 3 for an inactive unit and 4 for an absent unit.
    match output.status.code() {
        Some(0 | 3 | 4) => Ok(String::from_utf8_lossy(&output.stdout).trim().to_string()
            + String::from_utf8_lossy(&output.stderr).trim()),
        _ => anyhow::bail!("{}", String::from_utf8_lossy(&output.stderr).trim()),
    }
}

#[cfg(target_os = "macos")]
const LABEL: &str = "dev.fenocroft.fenod";

#[cfg(target_os = "macos")]
fn launch_domain() -> String {
    format!("gui/{}", feno_protocol::paths::user_id())
}

#[cfg(target_os = "macos")]
pub(crate) async fn install(enable: bool) -> Result<String> {
    let paths = PlatformPaths::discover();
    let config_path = paths.config_file();
    let _ = FenoConfig::load_or_bootstrap(&config_path, &paths)?;
    let home = env::var_os("HOME").context("HOME is not set")?;
    let path = PathBuf::from(home)
        .join("Library/LaunchAgents")
        .join(format!("{LABEL}.plist"));
    let bin = daemon_binary();
    ensure!(
        is_executable_file(&bin),
        "cannot locate fenod; install it alongside feno"
    );
    fn xml(path: &Path) -> String {
        path.to_string_lossy()
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    }
    let contents = include_str!("../../../packaging/macos/dev.fenocroft.fenod.plist")
        .replace("@FENOD@", &xml(&bin))
        .replace("@CONFIG@", &xml(&config_path));
    crate::onboarding::write_scaffold_file(
        &path,
        &contents,
        false,
        &mut Vec::new(),
        &mut Vec::new(),
    )?;
    if enable {
        let domain = launch_domain();
        let target = format!("{domain}/{LABEL}");
        if !Command::new("launchctl")
            .args(["print", &target])
            .output()
            .await?
            .status
            .success()
        {
            checked(
                Command::new("launchctl")
                    .args(["bootstrap", &domain])
                    .arg(&path),
            )
            .await?;
        }
        Ok(format!("{LABEL} loaded"))
    } else {
        Ok(format!("Installed LaunchAgent at {}", path.display()))
    }
}

#[cfg(target_os = "macos")]
pub(crate) async fn restart() -> Result<String> {
    let target = format!("{}/{LABEL}", launch_domain());
    checked(Command::new("launchctl").args(["kickstart", "-k", &target])).await?;
    Ok(format!("{LABEL} restarted"))
}

#[cfg(target_os = "macos")]
async fn status() -> Result<String> {
    checked(Command::new("launchctl").args(["print", &format!("{}/{LABEL}", launch_domain())]))
        .await
}

async fn checked(command: &mut Command) -> Result<String> {
    let output = command
        .output()
        .await
        .with_context(|| format!("running {command:?}"))?;
    ensure!(
        output.status.success(),
        "{command:?}: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(String::from_utf8_lossy(&output.stdout).trim().into())
}
