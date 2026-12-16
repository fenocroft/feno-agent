use crate::{client::ControlClient, format::format_duration_ms};
use anyhow::{Context, Result};
use feno_protocol::paths::{PlatformPaths, is_executable_file};
use feno_protocol::{
    CroftKind, FenoConfig, McpPluginConfig, McpPluginTransportKind, ProviderConfig, expand_path,
    parse_routine_playbook_markdown,
};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{net::TcpStream, process::Command};

pub const DEFAULT_CROFT_IMAGE: &str = "localhost/feno-croft:latest";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InitReport {
    pub created: Vec<String>,
    pub skipped: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoctorCheck {
    pub name: String,
    /// `"ok"` | `"warn"` | `"fail"`
    pub status: String,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoctorReport {
    pub ok: bool,
    pub checks: Vec<DoctorCheck>,
}

impl DoctorReport {
    pub fn from_checks(checks: Vec<DoctorCheck>) -> Self {
        let ok = !checks.iter().any(|c| c.status == "fail");
        Self { ok, checks }
    }
}

/// Scaffolds starter `fenod.toml`, `prompts/core-maintainer.md`, `routines/`, and (optionally) `fenod.service`.
pub fn run_init(
    config_dir: &Path,
    systemd_dir: &Path,
    skip_systemd: bool,
    force: bool,
) -> Result<InitReport> {
    let resolved_config_dir = expand_path(&config_dir.to_string_lossy());
    let prompts_dir = resolved_config_dir.join("prompts");
    let routines_dir = resolved_config_dir.join("routines");
    let config_path = resolved_config_dir.join("fenod.toml");
    let prompt_path = prompts_dir.join("core-maintainer.md");

    let paths = PlatformPaths::discover();
    let starter_toml = generate_starter_fenod_toml(&paths, &prompt_path, &routines_dir)?;
    // Guarantee the scaffolded configuration parses and passes all invariants before writing.
    FenoConfig::from_toml_str(&starter_toml)
        .context("internal error: generated starter fenod.toml failed validation")?;

    for dir in [
        &prompts_dir,
        &routines_dir,
        &paths.data_dir.join("mirrors"),
        &paths.data_dir.join("worktrees"),
    ] {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .with_context(|| format!("failed creating directory {}", dir.display()))?;
    }

    let starter_prompt = generate_starter_prompt();

    let mut created = Vec::new();
    let mut skipped = Vec::new();

    write_scaffold_file(&config_path, &starter_toml, force, &mut created, &mut skipped)?;
    write_scaffold_file(
        &prompt_path,
        &starter_prompt,
        force,
        &mut created,
        &mut skipped,
    )?;

    if !skip_systemd {
        let resolved_systemd_dir = expand_path(&systemd_dir.to_string_lossy());
        let service_path = resolved_systemd_dir.join("fenod.service");
        let service_unit =
            crate::service::systemd_unit(&crate::service::daemon_binary(), &config_path);
        write_scaffold_file(
            &service_path,
            &service_unit,
            force,
            &mut created,
            &mut skipped,
        )?;
    }

    Ok(InitReport { created, skipped })
}

pub(crate) fn write_scaffold_file(
    path: &Path,
    contents: &str,
    force: bool,
    created: &mut Vec<String>,
    skipped: &mut Vec<String>,
) -> Result<()> {
    let display = path.display().to_string();
    if path.exists() && !force {
        skipped.push(display);
        return Ok(());
    }

    if let Some(parent) = path.parent() {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent)
            .with_context(|| format!("failed creating directory {}", parent.display()))?;
    }

    let mut options = OpenOptions::new();
    options.write(true).mode(0o600);
    if force {
        anyhow::ensure!(
            !path.is_symlink(),
            "refusing to overwrite symbolic link {}",
            path.display()
        );
        options.create(true).truncate(true);
    } else {
        options.create_new(true);
    }
    options
        .open(path)
        .and_then(|mut f| f.write_all(contents.as_bytes()))
        .with_context(|| format!("failed writing {}", path.display()))?;
    created.push(display);
    Ok(())
}

fn toml_quote(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('"');
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn generate_starter_fenod_toml(
    paths: &PlatformPaths,
    prompt_path: &Path,
    routines_dir: &Path,
) -> Result<String> {
    let template_path = paths.share_dir.join("fenod.example.toml");
    let template = match fs::read_to_string(&template_path) {
        Ok(template) => template,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            include_str!("../../../config/fenod.example.toml").to_string()
        }
        Err(err) => {
            return Err(err).with_context(|| format!("reading {}", template_path.display()));
        }
    };
    let mut config = String::new();
    for line in template.lines() {
        if line.trim() == "[daemon]" {
            config.push_str(line);
            config.push_str(&format!(
                "\nroutines_dir = {}",
                toml_quote(&routines_dir.to_string_lossy())
            ));
        } else if line.starts_with("system_prompt_file =") {
            config.push_str(&format!(
                "system_prompt_file = {}",
                toml_quote(&prompt_path.to_string_lossy())
            ));
        } else {
            config.push_str(line);
        }
        config.push('\n');
    }
    Ok(config)
}

fn generate_starter_prompt() -> String {
    r#"# Core Maintainer (`feno` Background Agent)

You are an autonomous software maintainer running inside an isolated `feno-croft` sandbox managed by `fenod`.

## Tools & Execution Boundary
- **Workspace & Search (`feno-croft`):** Use `search.ripgrep`, `search.file_outline`, and `fs.*` tools to inspect files before making edits, and `fs.apply_patch` (in `mutating` runs) for targeted, minimal changes.
- **Verification (`shell.*`):** Run build, test, and lint commands inside the sandbox to verify changes. Large command outputs spill over to `/tmp/artifacts/{call_id}.log`; inspect spillover logs if output is truncated.
- **Host-Gated External Actions (`fenod`):** You have zero direct access to credentials, SSH keys, or tokens inside the sandbox. Upstream mutations (`git.remote.push_branch`, `scm.open_pull_request`) execute on the host according to house-rule policy.

## House-Rule Approvals & Human Steering
- Actions listed in `require_approval` pause the run in `WAITING_APPROVAL` and present a git diff preview to the operator (`feno approvals` / `feno tui`).
- Ensure your working tree and commit state are clean, tested, and easy to review before requesting a gated action.
- If an action returns `USER_DENIED_ACTION`, read the operator's denial note carefully and adjust your approach without retrying the rejected action verbatim.
- Honor `[USER STEERING]` instructions injected mid-run immediately on the next step.

## Verification Expectations
1. Reproduce bugs or confirm baseline behavior before editing code.
2. Keep diffs focused and consistent with surrounding code style and invariants.
3. Run the relevant test suite and static checks before concluding a mutating run or proposing a branch push / pull request.
4. End with a concise summary of findings, changes made, and verification commands executed.
"#
    .to_string()
}

/// Runs preflight checks (`config`, `routines`, `host_tools`, `native_sandbox`, `podman`, `croft_image`,
/// `microvm_krun`, `mcp_plugins`, `providers`, `daemon`) and returns a structured [`DoctorReport`].
pub async fn run_doctor(client: &ControlClient, config_arg: &Path) -> DoctorReport {
    let config_path = expand_path(&config_arg.to_string_lossy());
    let (config_check, loaded_cfg) = check_config(&config_path);
    let routines_check = check_routines(loaded_cfg.as_ref());

    let (
        host_tools_check,
        native_sandbox_check,
        podman_check,
        croft_image_check,
        microvm_check,
        mcp_plugins_check,
        providers_check,
        models_check,
        daemon_check,
        guest_payload_check,
        linger_check,
        pasta_check,
    ) = tokio::join!(
        check_host_tools(),
        check_native_sandbox(loaded_cfg.as_ref()),
        check_podman(loaded_cfg.as_ref()),
        check_croft_images(loaded_cfg.as_ref()),
        check_microvm_krun(loaded_cfg.as_ref()),
        check_mcp_plugins(loaded_cfg.as_ref()),
        check_providers(loaded_cfg.as_ref()),
        check_models(client, loaded_cfg.as_ref()),
        check_daemon(client),
        check_guest_payload(loaded_cfg.as_ref()),
        check_ssh_linger(),
        check_pasta(loaded_cfg.as_ref()),
    );

    DoctorReport::from_checks(vec![
        config_check,
        routines_check,
        host_tools_check,
        native_sandbox_check,
        podman_check,
        croft_image_check,
        microvm_check,
        mcp_plugins_check,
        providers_check,
        models_check,
        daemon_check,
        guest_payload_check,
        linger_check,
        pasta_check,
    ])
}

fn check_config(config_path: &Path) -> (DoctorCheck, Option<FenoConfig>) {
    if !config_path.exists() {
        return (
            DoctorCheck {
                name: "config".to_string(),
                status: "warn".to_string(),
                detail: format!(
                    "{} does not exist yet (run `feno init` to scaffold starter configuration)",
                    config_path.display()
                ),
            },
            None,
        );
    }

    match FenoConfig::load_from_path(config_path) {
        Ok(cfg) => {
            let mut missing_prompts = Vec::new();
            for agent in &cfg.agents {
                let prompt_path = expand_path(&agent.system_prompt_file);
                if !prompt_path.exists() {
                    missing_prompts.push(format!("{} ({})", agent.id, prompt_path.display()));
                }
            }

            if missing_prompts.is_empty() {
                (
                    DoctorCheck {
                        name: "config".to_string(),
                        status: "ok".to_string(),
                        detail: format!(
                            "valid config {} ({} provider(s), {} model(s), {} agent(s))",
                            config_path.display(),
                            cfg.providers.len(),
                            cfg.models.len(),
                            cfg.agents.len(),
                        ),
                    },
                    Some(cfg),
                )
            } else {
                (
                    DoctorCheck {
                        name: "config".to_string(),
                        status: "warn".to_string(),
                        detail: format!(
                            "valid TOML {}, but missing system_prompt_file for: {} (run `feno init` or create prompt file)",
                            config_path.display(),
                            missing_prompts.join(", "),
                        ),
                    },
                    Some(cfg),
                )
            }
        }
        Err(err) => (
            DoctorCheck {
                name: "config".to_string(),
                status: "fail".to_string(),
                detail: format!("invalid config {}: {err:#}", config_path.display()),
            },
            None,
        ),
    }
}

fn check_routines(cfg: Option<&FenoConfig>) -> DoctorCheck {
    let Some(cfg) = cfg else {
        return DoctorCheck {
            name: "routines".to_string(),
            status: "warn".to_string(),
            detail: "skipped routine playbook validation (no valid config loaded)".to_string(),
        };
    };

    let configured_agents: BTreeSet<&str> = cfg.agents.iter().map(|a| a.id.as_str()).collect();
    let mut seen_ids: BTreeSet<String> = BTreeSet::new();
    let mut inline_count = 0usize;
    for agent in &cfg.agents {
        for routine in &agent.routines {
            inline_count += 1;
            seen_ids.insert(routine.id.clone());
        }
    }

    let Some(raw_dir) = cfg
        .daemon
        .routines_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return DoctorCheck {
            name: "routines".to_string(),
            status: "ok".to_string(),
            detail: format!(
                "0 file playbook(s) (daemon.routines_dir disabled), {inline_count} inline TOML routine(s) valid"
            ),
        };
    };

    let dir_path = expand_path(raw_dir);
    if !dir_path.exists() {
        return DoctorCheck {
            name: "routines".to_string(),
            status: "ok".to_string(),
            detail: format!(
                "0 file playbook(s) ({} not created yet), {inline_count} inline TOML routine(s) valid",
                dir_path.display()
            ),
        };
    }

    if !dir_path.is_dir() {
        return DoctorCheck {
            name: "routines".to_string(),
            status: "fail".to_string(),
            detail: format!(
                "daemon.routines_dir {} exists but is not a directory",
                dir_path.display()
            ),
        };
    }

    let entries = match fs::read_dir(&dir_path) {
        Ok(rd) => rd,
        Err(err) => {
            return DoctorCheck {
                name: "routines".to_string(),
                status: "fail".to_string(),
                detail: format!(
                    "failed reading daemon.routines_dir {}: {err}",
                    dir_path.display()
                ),
            };
        }
    };

    let mut md_paths: Vec<PathBuf> = Vec::new();
    let mut errors: Vec<String> = Vec::new();

    for entry_res in entries {
        match entry_res {
            Ok(entry) => {
                let p = entry.path();
                if p.extension().and_then(|e| e.to_str()) == Some("md") && !p.is_dir() {
                    md_paths.push(p);
                }
            }
            Err(err) => errors.push(format!("directory entry error: {err}")),
        }
    }
    md_paths.sort();

    let mut valid_file_count = 0usize;
    for md_path in &md_paths {
        let fname = md_path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| md_path.display().to_string());

        let raw = match fs::read_to_string(md_path) {
            Ok(s) => s,
            Err(err) => {
                errors.push(format!("{fname}: failed reading file: {err}"));
                continue;
            }
        };

        match parse_routine_playbook_markdown(&raw) {
            Ok(spec) => {
                if !configured_agents.contains(spec.agent_id.as_str()) {
                    errors.push(format!(
                        "{fname}: routine '{}' references unknown agent_id '{}'",
                        spec.id, spec.agent_id
                    ));
                    continue;
                }
                if !seen_ids.insert(spec.id.clone()) {
                    errors.push(format!("{fname}: duplicate routine id '{}'", spec.id));
                    continue;
                }
                valid_file_count += 1;
            }
            Err(err) => {
                errors.push(format!("{fname}: {err:#}"));
            }
        }
    }

    if !errors.is_empty() {
        return DoctorCheck {
            name: "routines".to_string(),
            status: "fail".to_string(),
            detail: format!(
                "{} invalid routine playbook(s) in {}: {}",
                errors.len(),
                dir_path.display(),
                errors.join("; ")
            ),
        };
    }

    DoctorCheck {
        name: "routines".to_string(),
        status: "ok".to_string(),
        detail: format!(
            "{valid_file_count} file playbook(s) in {}, {inline_count} inline TOML routine(s) valid",
            dir_path.display()
        ),
    }
}

async fn check_host_tools() -> DoctorCheck {
    let (git_res, rg_res) = tokio::join!(
        command_version_first_line("git", &["--version"]),
        command_version_first_line("rg", &["--version"]),
    );

    match (git_res, rg_res) {
        (Ok(git_ver), Ok(rg_ver)) => DoctorCheck {
            name: "host_tools".to_string(),
            status: "ok".to_string(),
            detail: format!("{git_ver}; {rg_ver}"),
        },
        (git_r, rg_r) => {
            let mut errs = Vec::new();
            if let Err(e) = git_r {
                errs.push(format!("git: {e}"));
            }
            if let Err(e) = rg_r {
                errs.push(format!("rg (ripgrep): {e}"));
            }
            DoctorCheck {
                name: "host_tools".to_string(),
                status: "fail".to_string(),
                detail: format!("missing or broken host tool(s) — {}", errs.join("; ")),
            }
        }
    }
}

fn config_uses_container_croft(cfg: Option<&FenoConfig>) -> bool {
    match cfg {
        None => true,
        Some(c) => c
            .agents
            .iter()
            .any(|a| matches!(a.croft.kind, CroftKind::Podman | CroftKind::Microvm)),
    }
}

fn non_container_optional_reason(cfg: Option<&FenoConfig>) -> &'static str {
    match cfg {
        Some(c)
            if !c.agents.is_empty()
                && c.agents.iter().all(|a| a.croft.kind == CroftKind::Native) =>
        {
            "optional: all configured agents use croft.kind = \"native\""
        }
        _ => "optional: no configured agents use croft.kind = \"podman\" or \"microvm\"",
    }
}

fn find_on_path(program: &str) -> Option<PathBuf> {
    let path_os = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_os) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let candidate = dir.join(program);
        if candidate.exists() && !candidate.is_dir() {
            return Some(candidate);
        }
    }
    None
}

fn discover_feno_croft_bin(cfg: Option<&FenoConfig>) -> Result<Option<PathBuf>, String> {
    if let Some(config) = cfg {
        for agent in &config.agents {
            if agent.croft.kind == CroftKind::Native {
                let path = expand_path(&agent.croft.image);
                if is_executable_file(&path) {
                    return Ok(Some(path));
                }
            }
        }
    }
    if let Ok(raw_env) = std::env::var("FENO_CROFT_BIN") {
        let trimmed = raw_env.trim();
        if !trimmed.is_empty() {
            let expanded = expand_path(trimmed);
            if is_executable_file(&expanded) {
                return Ok(Some(expanded));
            }
            return Err(format!(
                "FENO_CROFT_BIN={} does not exist",
                expanded.display()
            ));
        }
    }

    let exe = std::env::current_exe().ok();
    if let Some(path) = PlatformPaths::native_croft_libexec(exe.as_deref()) {
        return Ok(Some(path));
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(exe_dir) = exe.parent()
    {
        let adjacent = exe_dir.join("feno-croft");
        if adjacent.exists() && !adjacent.is_dir() {
            return Ok(Some(adjacent));
        }
        if exe_dir.file_name().is_some_and(|n| n == "deps")
            && let Some(parent_dir) = exe_dir.parent()
        {
            let parent_adjacent = parent_dir.join("feno-croft");
            if parent_adjacent.exists() && !parent_adjacent.is_dir() {
                return Ok(Some(parent_adjacent));
            }
        }
    }

    if let Some(found) = find_on_path("feno-croft") {
        return Ok(Some(found));
    }

    Ok(None)
}

async fn check_guest_payload(cfg: Option<&FenoConfig>) -> DoctorCheck {
    let name = "croft_guest".to_string();
    if !config_uses_container_croft(cfg) {
        return DoctorCheck {
            name,
            status: "ok".into(),
            detail: "container guest not required".into(),
        };
    }
    let path = match PlatformPaths::guest_binary() {
        Ok(Some(path)) => path,
        Ok(None) => {
            return DoctorCheck {
                name,
                status: "warn".into(),
                detail: "no host guest payload; Podman images must supply feno-croft".into(),
            };
        }
        Err(err) => {
            return DoctorCheck {
                name,
                status: "fail".into(),
                detail: err.to_string(),
            };
        }
    };
    let mut status = "ok";
    let mut detail = path.display().to_string();
    if cfg!(target_os = "linux") {
        let bin = crate::service::daemon_binary();
        let guest_bin = path.to_string_lossy();
        let daemon_bin = bin.to_string_lossy();
        let (guest, daemon) = tokio::join!(
            command_version_first_line(&guest_bin, &["--version"]),
            command_version_first_line(&daemon_bin, &["--version"]),
        );
        if let (Ok(guest), Ok(daemon)) = (guest, daemon) {
            if guest.split_whitespace().last() == daemon.split_whitespace().last() {
                detail.push_str(&format!(" ({guest}, matches {daemon})"));
            } else {
                status = "fail";
                detail.push_str(&format!(" ({guest}, does not match {daemon})"));
            }
        } else {
            status = "warn";
            detail.push_str(" (could not compare guest and daemon versions)");
        }
    }
    DoctorCheck {
        name,
        status: status.into(),
        detail,
    }
}

async fn check_ssh_linger() -> DoctorCheck {
    let name = "ssh_linger".into();
    if !cfg!(target_os = "linux") || std::env::var_os("SSH_CONNECTION").is_none() {
        return DoctorCheck {
            name,
            status: "ok".into(),
            detail: "SSH linger check not applicable".into(),
        };
    }
    let uid = feno_protocol::paths::user_id().to_string();
    let result = command_version_first_line("loginctl", &["show-user", &uid, "-p", "Linger"]).await;
    match result.as_deref() {
        Ok("Linger=yes") => DoctorCheck {
            name,
            status: "ok".into(),
            detail: "user service can survive SSH logout".into(),
        },
        Ok("Linger=no") => DoctorCheck {
            name,
            status: "warn".into(),
            detail: format!("enable persistence with `sudo loginctl enable-linger {uid}`"),
        },
        _ => DoctorCheck {
            name,
            status: "warn".into(),
            detail: "could not query systemd user linger".into(),
        },
    }
}

async fn check_pasta(cfg: Option<&FenoConfig>) -> DoctorCheck {
    let required = cfg.is_some_and(|cfg| {
        cfg.agents
            .iter()
            .any(|agent| agent.croft.network_mode == feno_protocol::NetworkMode::PublicOnly)
    });
    let (status, detail) = if !required {
        ("ok", "no agent uses public_only networking")
    } else if find_on_path("pasta").is_some() {
        ("ok", "pasta is on PATH")
    } else {
        ("fail", "install passt for public_only networking")
    };
    DoctorCheck {
        name: "pasta".into(),
        status: status.into(),
        detail: detail.into(),
    }
}

async fn probe_os_native_sandbox() -> Result<String, String> {
    #[cfg(target_os = "macos")]
    {
        let seatbelt = Path::new("/usr/bin/sandbox-exec");
        if seatbelt.exists() && !seatbelt.is_dir() {
            Ok("/usr/bin/sandbox-exec present".to_string())
        } else {
            Err("/usr/bin/sandbox-exec not found".to_string())
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        command_version_first_line("bwrap", &["--version"])
            .await
            .map_err(|e| format!("bwrap not available ({e})"))
    }
}

async fn check_native_sandbox(cfg: Option<&FenoConfig>) -> DoctorCheck {
    let requires_native = cfg.is_some_and(|c| {
        c.agents
            .iter()
            .any(|a| a.croft.kind == CroftKind::Native)
    });

    let sandbox_res = probe_os_native_sandbox().await;
    let croft_bin_res = discover_feno_croft_bin(cfg);

    match (sandbox_res, croft_bin_res) {
        (Ok(sandbox_ver), Ok(Some(croft_bin))) => DoctorCheck {
            name: "native_sandbox".to_string(),
            status: "ok".to_string(),
            detail: format!("{sandbox_ver}; feno-croft={}", croft_bin.display()),
        },
        (Err(sandbox_err), croft_res) => {
            let mut issues = vec![sandbox_err];
            match croft_res {
                Ok(Some(_)) => {}
                Ok(None) => issues.push(
                    "feno-croft binary not found via FENO_CROFT_BIN, adjacent to exe, or $PATH"
                        .to_string(),
                ),
                Err(env_err) => issues.push(env_err),
            }
            let status = if requires_native { "fail" } else { "warn" };
            let suffix = if requires_native {
                "required by agent with croft.kind = \"native\""
            } else {
                "optional (only needed for croft.kind = \"native\")"
            };
            DoctorCheck {
                name: "native_sandbox".to_string(),
                status: status.to_string(),
                detail: format!("{} ({suffix})", issues.join("; ")),
            }
        }
        (Ok(sandbox_ver), Ok(None)) => {
            let suffix = if requires_native {
                "install `feno-croft` on $PATH or set FENO_CROFT_BIN"
            } else {
                "optional (only needed for croft.kind = \"native\")"
            };
            DoctorCheck {
                name: "native_sandbox".to_string(),
                status: "warn".to_string(),
                detail: format!(
                    "{sandbox_ver}; feno-croft binary not found via FENO_CROFT_BIN, adjacent to exe, or $PATH ({suffix})"
                ),
            }
        }
        (Ok(sandbox_ver), Err(env_err)) => {
            let suffix = if requires_native {
                "set FENO_CROFT_BIN to a valid `feno-croft` binary"
            } else {
                "optional (only needed for croft.kind = \"native\")"
            };
            DoctorCheck {
                name: "native_sandbox".to_string(),
                status: "warn".to_string(),
                detail: format!("{sandbox_ver}; {env_err} ({suffix})"),
            }
        }
    }
}

async fn check_podman(cfg: Option<&FenoConfig>) -> DoctorCheck {
    let uses_container = config_uses_container_croft(cfg);
    match Command::new("podman").arg("info").output().await {
        Ok(out) if out.status.success() => DoctorCheck {
            name: "podman".to_string(),
            status: "ok".to_string(),
            detail: if uses_container {
                "rootless `podman info` succeeded".to_string()
            } else {
                format!(
                    "rootless `podman info` succeeded ({})",
                    non_container_optional_reason(cfg)
                )
            },
        },
        Ok(out) => {
            let stderr = String::from_utf8_lossy(&out.stderr);
            let first = stderr.lines().next().unwrap_or("non-zero exit status").trim();
            let (status, detail) = if uses_container {
                ("fail", format!("`podman info` failed: {first}"))
            } else {
                (
                    "warn",
                    format!(
                        "`podman info` failed: {first} ({})",
                        non_container_optional_reason(cfg)
                    ),
                )
            };
            DoctorCheck {
                name: "podman".to_string(),
                status: status.to_string(),
                detail,
            }
        }
        Err(err) => {
            let (status, detail) = if uses_container {
                ("fail", format!("failed to execute `podman`: {err}"))
            } else {
                (
                    "warn",
                    format!(
                        "failed to execute `podman`: {err} ({})",
                        non_container_optional_reason(cfg)
                    ),
                )
            };
            DoctorCheck {
                name: "podman".to_string(),
                status: status.to_string(),
                detail,
            }
        }
    }
}

async fn check_croft_images(cfg: Option<&FenoConfig>) -> DoctorCheck {
    let uses_container = config_uses_container_croft(cfg);
    let mut images = BTreeSet::new();
    let has_configured_images = if let Some(c) = cfg {
        for agent in &c.agents {
            if matches!(agent.croft.kind, CroftKind::Podman | CroftKind::Microvm) {
                let img = agent.croft.image.trim();
                if !img.is_empty() {
                    images.insert(img.to_string());
                }
            }
        }
        !images.is_empty()
    } else {
        false
    };

    if images.is_empty() {
        images.insert(DEFAULT_CROFT_IMAGE.to_string());
    }

    let mut present = Vec::new();
    let mut missing = Vec::new();

    for img in &images {
        let exists = Command::new("podman")
            .args(["image", "exists", img.as_str()])
            .status()
            .await
            .is_ok_and(|s| s.success());
        if exists {
            present.push(img.clone());
        } else {
            missing.push(img.clone());
        }
    }

    if missing.is_empty() {
        let detail = if uses_container {
            format!("verified image(s): {}", present.join(", "))
        } else {
            format!(
                "verified image(s): {} ({})",
                present.join(", "),
                non_container_optional_reason(cfg)
            )
        };
        DoctorCheck {
            name: "croft_image".to_string(),
            status: "ok".to_string(),
            detail,
        }
    } else if !uses_container {
        DoctorCheck {
            name: "croft_image".to_string(),
            status: "warn".to_string(),
            detail: format!(
                "missing image(s): {} ({})",
                missing.join(", "),
                non_container_optional_reason(cfg)
            ),
        }
    } else {
        let status = if has_configured_images { "fail" } else { "warn" };
        DoctorCheck {
            name: "croft_image".to_string(),
            status: status.to_string(),
            detail: format!(
                "missing image(s): {} (pull the configured image, or build the default image from a source checkout using `podman build -f Containerfile.croft -t localhost/feno-croft:latest .`)",
                missing.join(", ")
            ),
        }
    }
}

async fn check_microvm_krun(cfg: Option<&FenoConfig>) -> DoctorCheck {
    let requires_microvm = cfg.is_some_and(|c| {
        c.agents
            .iter()
            .any(|a| a.croft.kind == CroftKind::Microvm)
    });

    let kvm_rw = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/kvm")
        .is_ok();

    let krun_bin_ok = Command::new("krun")
        .arg("--version")
        .output()
        .await
        .is_ok_and(|o| o.status.success());

    let libkrun_so_ok = [
        "/usr/lib64/libkrun.so.1",
        "/usr/lib/libkrun.so.1",
        "/usr/lib/x86_64-linux-gnu/libkrun.so.1",
        "/usr/lib/aarch64-linux-gnu/libkrun.so.1",
        "/lib64/libkrun.so.1",
        "/lib/libkrun.so.1",
    ]
    .iter()
    .any(|p| Path::new(p).exists());

    let krun_ready = krun_bin_ok || libkrun_so_ok;

    if kvm_rw && krun_ready {
        let runtime_note = match (krun_bin_ok, libkrun_so_ok) {
            (true, true) => "krun + libkrun.so.1 present",
            (true, false) => "krun runtime present",
            (false, true) => "libkrun.so.1 present",
            (false, false) => unreachable!(),
        };
        DoctorCheck {
            name: "microvm_krun".to_string(),
            status: "ok".to_string(),
            detail: format!("/dev/kvm read/write accessible; {runtime_note}"),
        }
    } else {
        let mut issues = Vec::new();
        if !kvm_rw {
            issues.push("/dev/kvm not accessible for read/write");
        }
        if !krun_ready {
            issues.push("krun / libkrun.so.1 not found");
        }
        let status = if requires_microvm { "fail" } else { "warn" };
        let suffix = if requires_microvm {
            "required by agent with croft.kind = \"microvm\""
        } else {
            "optional (only needed for croft.kind = \"microvm\")"
        };
        DoctorCheck {
            name: "microvm_krun".to_string(),
            status: status.to_string(),
            detail: format!("{} ({suffix})", issues.join("; ")),
        }
    }
}

async fn check_mcp_plugins(cfg: Option<&FenoConfig>) -> DoctorCheck {
    let Some(cfg) = cfg else {
        return DoctorCheck {
            name: "mcp_plugins".to_string(),
            status: "ok".to_string(),
            detail: "none configured".to_string(),
        };
    };

    let has_chat_plugins = cfg.mcp_plugins.values().any(|p| {
        p.chat_platform
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
    });
    let announce_channel_count: usize = cfg
        .agents
        .iter()
        .map(|a| a.chat.announce_channels.len())
        .sum();
    let mcp_event_count: usize = cfg.agents.iter().map(|a| a.mcp_events.len()).sum();

    if cfg.mcp_plugins.is_empty()
        && !has_chat_plugins
        && announce_channel_count == 0
        && mcp_event_count == 0
    {
        return DoctorCheck {
            name: "mcp_plugins".to_string(),
            status: "ok".to_string(),
            detail: "none configured".to_string(),
        };
    }

    let futures = cfg
        .mcp_plugins
        .iter()
        .map(|(id, plugin)| probe_single_mcp_plugin(id.as_str(), plugin));
    let results = join_all(futures).await;

    let mut any_warn = false;
    let mut summaries = Vec::with_capacity(results.len() + 2);
    for (is_ok, summary) in results {
        if !is_ok {
            any_warn = true;
        }
        summaries.push(summary);
    }

    if has_chat_plugins || announce_channel_count > 0 {
        let approver_count = cfg
            .chat
            .rbac
            .approvers
            .iter()
            .filter(|a| !a.trim().is_empty())
            .count();
        if approver_count == 0 {
            any_warn = true;
            summaries.push(
                "[chat.rbac] approvers is empty (chat approvals and mutating chat triggers will be denied)"
                    .to_string(),
            );
        } else {
            summaries.push(format!(
                "chat_rbac({approver_count} approver(s), {announce_channel_count} announce_channel(s))"
            ));
        }
    }

    if mcp_event_count > 0 {
        let delivery_note = match cfg
            .daemon
            .public_webhook_base_url
            .as_deref()
            .map(str::trim)
            .filter(|u| !u.is_empty())
        {
            Some(base_url) => format!("public_webhook_base_url={base_url} enabled"),
            None => "NAT-first push/poll mode".to_string(),
        };
        summaries.push(format!(
            "mcp_events={mcp_event_count} subscription(s) ({delivery_note})"
        ));
    }

    DoctorCheck {
        name: "mcp_plugins".to_string(),
        status: if any_warn { "warn" } else { "ok" }.to_string(),
        detail: summaries.join("; "),
    }
}

async fn probe_single_mcp_plugin(id: &str, plugin: &McpPluginConfig) -> (bool, String) {
    let mut notes = Vec::new();
    let mut ok = true;

    if let Some(slug) = plugin
        .chat_platform
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        notes.push(format!("chat={slug}"));
        notes.push(format!("live_edits={}", plugin.supports_live_edits));
    }

    match plugin.transport {
        McpPluginTransportKind::Stdio => {
            let cmd_raw = plugin.command.as_deref().map(str::trim).unwrap_or("");
            if cmd_raw.is_empty() {
                ok = false;
                notes.push("command empty".to_string());
            } else if Path::new(cmd_raw).is_absolute()
                || cmd_raw.starts_with("~/")
                || cmd_raw.contains(std::path::MAIN_SEPARATOR)
            {
                let expanded = expand_path(cmd_raw);
                if expanded.exists() && !expanded.is_dir() {
                    notes.push(format!("cmd={} found", expanded.display()));
                } else {
                    ok = false;
                    notes.push(format!("cmd={} not found", expanded.display()));
                }
            } else if let Some(resolved) = find_on_path(cmd_raw) {
                notes.push(format!("cmd={cmd_raw} ({})", resolved.display()));
            } else {
                ok = false;
                notes.push(format!("cmd={cmd_raw} not found on $PATH"));
            }

            for (child_key, host_env) in &plugin.env_from_host {
                let host_var = host_env.trim();
                if host_var.is_empty() {
                    ok = false;
                    notes.push(format!("{child_key} has empty host env name"));
                } else {
                    let env_set = std::env::var(host_var)
                        .ok()
                        .is_some_and(|v| !v.trim().is_empty());
                    if env_set {
                        notes.push(format!("{child_key}<-${host_var}=set"));
                    } else {
                        ok = false;
                        notes.push(format!("{child_key}<-${host_var} missing"));
                    }
                }
            }

            (ok, format!("{id} (stdio) [{}]", notes.join(", ")))
        }
        McpPluginTransportKind::Http => {
            if let Some(token_env) = plugin
                .bearer_token_env
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let env_set = std::env::var(token_env)
                    .ok()
                    .is_some_and(|v| !v.trim().is_empty());
                if env_set {
                    notes.push(format!("${token_env}=set"));
                } else {
                    ok = false;
                    notes.push(format!("${token_env} missing"));
                }
            }

            let raw_url = plugin.url.as_deref().map(str::trim).unwrap_or("");
            match parse_url_host_port(raw_url) {
                Ok((host, port)) => {
                    let connect_res = tokio::time::timeout(
                        Duration::from_millis(500),
                        TcpStream::connect((host.as_str(), port)),
                    )
                    .await;

                    match connect_res {
                        Ok(Ok(_stream)) => {
                            notes.push(format!("{host}:{port} reachable"));
                        }
                        Ok(Err(err)) => {
                            ok = false;
                            notes.push(format!("{host}:{port} offline ({err})"));
                        }
                        Err(_) => {
                            ok = false;
                            notes.push(format!("{host}:{port} timeout (500ms)"));
                        }
                    }
                }
                Err(err) => {
                    ok = false;
                    notes.push(format!("invalid url '{raw_url}': {err}"));
                }
            }

            (ok, format!("{id} (http) [{}]", notes.join(", ")))
        }
    }
}

async fn check_providers(cfg: Option<&FenoConfig>) -> DoctorCheck {
    let Some(cfg) = cfg else {
        return DoctorCheck {
            name: "providers".to_string(),
            status: "warn".to_string(),
            detail: "skipped provider probes (no valid config loaded)".to_string(),
        };
    };

    if cfg.providers.is_empty() {
        return DoctorCheck {
            name: "providers".to_string(),
            status: "warn".to_string(),
            detail: "no [providers.*] entries configured".to_string(),
        };
    }

    let futures = cfg
        .providers
        .iter()
        .map(|(name, prov)| probe_single_provider(name.as_str(), prov));
    let results = join_all(futures).await;

    let mut any_warn = false;
    let mut summaries = Vec::with_capacity(results.len());
    for (is_ok, summary) in results {
        if !is_ok {
            any_warn = true;
        }
        summaries.push(summary);
    }

    DoctorCheck {
        name: "providers".to_string(),
        status: if any_warn { "warn" } else { "ok" }.to_string(),
        detail: summaries.join("; "),
    }
}

async fn check_models(client: &ControlClient, cfg: Option<&FenoConfig>) -> DoctorCheck {
    let Some(cfg) = cfg else {
        return DoctorCheck {
            name: "models".to_string(),
            status: "warn".to_string(),
            detail: "skipped model verification (no valid config loaded)".to_string(),
        };
    };

    if cfg.models.is_empty() {
        return DoctorCheck {
            name: "models".to_string(),
            status: "warn".to_string(),
            detail: "no [models.*] entries configured".to_string(),
        };
    }

    let discovery = match tokio::time::timeout(
        Duration::from_secs(5),
        client.discover_models(false),
    )
    .await
    {
        Ok(Ok(d)) => d,
        _ => {
            return DoctorCheck {
                name: "models".to_string(),
                status: "ok".to_string(),
                detail: format!(
                    "{} model profile(s) configured (live verification skipped; fenod unreachable or timed out)",
                    cfg.models.len()
                ),
            };
        }
    };

    let mut missing = Vec::new();
    let mut verified = 0usize;
    for (profile_id, profile) in &cfg.models {
        match discovery.profile_availability.get(profile_id) {
            Some(feno_protocol::ui_api::ModelProfileAvailability::Available) => verified += 1,
            Some(feno_protocol::ui_api::ModelProfileAvailability::Unavailable) => {
                let advertised = discovery
                    .providers
                    .iter()
                    .find(|p| p.provider_id == profile.provider)
                    .map_or(0, |p| p.models.len());
                missing.push(format!(
                    "{profile_id}: model '{}' not advertised by provider '{}' ({advertised} model(s) discovered)",
                    profile.model, profile.provider
                ));
            }
            _ => {}
        }
    }

    if !missing.is_empty() {
        return DoctorCheck {
            name: "models".to_string(),
            status: "warn".to_string(),
            detail: missing.join("; "),
        };
    }

    if verified > 0 {
        DoctorCheck {
            name: "models".to_string(),
            status: "ok".to_string(),
            detail: format!(
                "{verified}/{} model profile(s) verified against provider model lists",
                cfg.models.len()
            ),
        }
    } else {
        DoctorCheck {
            name: "models".to_string(),
            status: "ok".to_string(),
            detail: format!(
                "{} model profile(s) configured (provider model lists unavailable for verification)",
                cfg.models.len()
            ),
        }
    }
}

async fn probe_single_provider(name: &str, prov: &ProviderConfig) -> (bool, String) {
    let mut notes = Vec::new();
    let mut ok = true;

    let key_env = prov.api_key_env.trim();
    if !key_env.is_empty() {
        let env_set = std::env::var(key_env)
            .ok()
            .is_some_and(|v| !v.trim().is_empty());
        if env_set {
            notes.push(format!("${key_env}=set"));
        } else {
            ok = false;
            notes.push(format!("${key_env} missing"));
        }
    }

    if prov.protocol == feno_protocol::ProviderProtocol::Acp {
        if let Some(ref acp) = prov.acp {
            match acp.transport {
                feno_protocol::AcpTransportKind::Stdio => {
                    let cmd = acp.command.as_deref().unwrap_or_default().trim();
                    let found = if cmd.contains('/') || cmd.starts_with('~') {
                        expand_path(cmd).is_file()
                    } else {
                        std::env::var_os("PATH").is_some_and(|p| {
                            std::env::split_paths(&p).any(|d| d.join(cmd).is_file())
                        })
                    };
                    if found {
                        notes.push(format!("acp stdio '{cmd}' found ({})", acp.security_posture()));
                    } else {
                        ok = false;
                        notes.push(format!("acp stdio '{cmd}' not found"));
                    }
                    if acp.has_credentials_in_croft() {
                        notes.push("credentials mounted in croft (policy bypass)".to_string());
                    }
                    return (ok, format!("{name} [{}]", notes.join(", ")));
                }
                feno_protocol::AcpTransportKind::Http
                | feno_protocol::AcpTransportKind::Websocket => {}
            }
        }
    }

    match parse_url_host_port(&prov.base_url) {
        Ok((host, port)) => {
            let connect_res = tokio::time::timeout(
                Duration::from_millis(500),
                TcpStream::connect((host.as_str(), port)),
            )
            .await;

            match connect_res {
                Ok(Ok(_stream)) => {
                    notes.push(format!("{host}:{port} reachable"));
                }
                Ok(Err(err)) => {
                    ok = false;
                    notes.push(format!("{host}:{port} offline ({err})"));
                }
                Err(_) => {
                    ok = false;
                    notes.push(format!("{host}:{port} timeout (500ms)"));
                }
            }
        }
        Err(err) => {
            ok = false;
            notes.push(format!("invalid base_url '{}': {err}", prov.base_url));
        }
    }

    (ok, format!("{name} [{}]", notes.join(", ")))
}

pub fn parse_url_host_port(raw_url: &str) -> Result<(String, u16)> {
    let uri: http::Uri = raw_url
        .trim()
        .parse()
        .with_context(|| format!("failed to parse URI '{raw_url}'"))?;
    let scheme = uri.scheme_str().unwrap_or("http");
    let default_port = match scheme {
        "https" | "wss" => 443,
        "http" | "ws" => 80,
        other => anyhow::bail!("unsupported URL scheme '{other}'"),
    };
    let authority = uri
        .authority()
        .ok_or_else(|| anyhow::anyhow!("missing host in '{raw_url}'"))?;
    let raw_host = authority.host().trim_start_matches('[').trim_end_matches(']');
    if raw_host.is_empty() {
        anyhow::bail!("empty host in '{raw_url}'");
    }
    let port = authority.port_u16().unwrap_or(default_port);
    Ok((raw_host.to_string(), port))
}

async fn check_daemon(client: &ControlClient) -> DoctorCheck {
    match client.health().await {
        Ok(h) => {
            let wal_label = if h.wal_ok { "ok" } else { "DEGRADED" };
            let status = if h.wal_ok { "ok" } else { "warn" };
            DoctorCheck {
                name: "daemon".to_string(),
                status: status.to_string(),
                detail: format!(
                    "fenod online (status={}, uptime={}, sqlite_wal={}, running_runs={})",
                    h.status,
                    format_duration_ms(h.uptime_ms),
                    wal_label,
                    h.running_runs,
                ),
            }
        }
        Err(err) => DoctorCheck {
            name: "daemon".to_string(),
            status: "warn".to_string(),
            detail: format!("fenod not running or unreachable ({err})"),
        },
    }
}

async fn command_version_first_line(program: &str, args: &[&str]) -> Result<String> {
    let out = Command::new(program)
        .args(args)
        .output()
        .await
        .with_context(|| format!("failed to spawn `{program}`"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        anyhow::bail!(
            "exited with {}: {}",
            out.status,
            stderr.lines().next().unwrap_or("").trim()
        );
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    Ok(stdout
        .lines()
        .next()
        .unwrap_or(program)
        .trim()
        .to_string())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetupReport {
    pub config_path: String,
    pub bootstrapped: bool,
    pub service_message: Option<String>,
    pub daemon_running: bool,
    pub web_url: Option<String>,
    pub pairing_url: Option<String>,
    pub doctor: DoctorReport,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UiLaunchReport {
    pub web_url: String,
    pub pairing_url: String,
    pub role: String,
    pub restarted: bool,
}

pub async fn run_setup(
    client: &ControlClient,
    enable_service: bool,
    enable_web: bool,
    bind: &str,
    role: feno_protocol::ui_api::CallerRole,
    expires_in: Option<&str>,
) -> Result<SetupReport> {
    let paths = PlatformPaths::discover();
    let config_path = paths.config_file();
    let (_, bootstrapped) = FenoConfig::load_or_bootstrap(&config_path, &paths)?;

    let service_message = if enable_service {
        Some(crate::service::install(true).await?)
    } else {
        None
    };

    let mut daemon_running = wait_for_daemon_health(client, Duration::from_secs(5)).await;
    let mut web_url = None;
    let mut pairing_url = None;

    if enable_web {
        if !daemon_running {
            anyhow::bail!(
                "fenod is not reachable over the local socket; start it first or omit --no-enable"
            );
        }
        let ui = ensure_web_ui_access(client, bind, role, expires_in).await?;
        web_url = Some(ui.web_url);
        pairing_url = Some(ui.pairing_url);
        daemon_running = wait_for_daemon_health(client, Duration::from_secs(5)).await;
    }

    let doctor = run_doctor(client, &config_path).await;
    Ok(SetupReport {
        config_path: config_path.display().to_string(),
        bootstrapped,
        service_message,
        daemon_running,
        web_url,
        pairing_url,
        doctor,
    })
}

pub async fn run_ui(
    client: &ControlClient,
    bind: &str,
    role: feno_protocol::ui_api::CallerRole,
    expires_in: Option<&str>,
    open_browser: bool,
) -> Result<UiLaunchReport> {
    let paths = PlatformPaths::discover();
    let config_path = paths.config_file();
    let _ = FenoConfig::load_or_bootstrap(&config_path, &paths)?;

    if client.health().await.is_err() {
        let _ = crate::service::install(true).await?;
        if !wait_for_daemon_health(client, Duration::from_secs(5)).await {
            anyhow::bail!(
                "started fenod.service, but the local control socket did not respond in time; check `feno service status`"
            );
        }
    }

    let report = ensure_web_ui_access(client, bind, role, expires_in).await?;
    if open_browser {
        open_url_in_browser(&report.pairing_url);
    }
    Ok(report)
}

async fn ensure_web_ui_access(
    client: &ControlClient,
    default_bind: &str,
    role: feno_protocol::ui_api::CallerRole,
    expires_in: Option<&str>,
) -> Result<UiLaunchReport> {
    use feno_protocol::ui_api::{
        CreateTokenRequest, CreatedToken, DaemonConfigResponse, DaemonInfo, RestartDaemonResponse,
        UpdateDaemonSettingsRequest,
    };
    use http::Method;
    use std::time::SystemTime;

    let info: DaemonInfo = client
        .request_json::<(), _>(Method::GET, "/v1/daemon/info", None)
        .await
        .context("failed querying daemon info over local control socket")?;

    let mut effective_bind = info
        .control_tcp_bind
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mut needs_restart = !info.tcp_listening || info.restart_required;
    if effective_bind.is_none() {
        let bind_val = default_bind.trim();
        let _: std::net::SocketAddr = bind_val
            .parse()
            .with_context(|| format!("invalid --bind address '{bind_val}'"))?;
        let current_cfg: DaemonConfigResponse = client
            .request_json::<(), _>(Method::GET, "/v1/config", None)
            .await?;
        let update = UpdateDaemonSettingsRequest {
            control_tcp_bind: Some(bind_val.to_string()),
            public_webhook_base_url: current_cfg.daemon.public_webhook_base_url,
            webhook_secret_env: current_cfg.daemon.webhook_secret_env,
            routines_dir: current_cfg.daemon.routines_dir,
        };
        let updated: DaemonConfigResponse = client
            .request_json(Method::PUT, "/v1/config/daemon", Some(&update))
            .await
            .context("failed updating daemon control_tcp_bind")?;
        effective_bind = updated.daemon.control_tcp_bind;
        needs_restart = true;
    }

    let bind_addr = effective_bind.unwrap_or_else(|| default_bind.to_string());
    let expires_at = expires_in
        .map(|period| -> Result<i64> {
            let expiry = SystemTime::now()
                .checked_add(feno_protocol::parse_duration_str(period)?)
                .context("token expiration is too far in the future")?;
            Ok(i64::try_from(
                expiry.duration_since(SystemTime::UNIX_EPOCH)?.as_millis(),
            )?)
        })
        .transpose()?;

    let token_req = CreateTokenRequest {
        name: "browser-ui".to_string(),
        role,
        expires_at,
    };
    let created: CreatedToken = client
        .request_json(Method::POST, "/v1/auth/tokens", Some(&token_req))
        .await
        .context("failed minting browser access token")?;

    let mut restarted = false;
    if needs_restart {
        let api_restart: Result<RestartDaemonResponse> = client
            .request_json::<(), _>(Method::POST, "/v1/daemon/restart", None)
            .await;
        match api_restart {
            Ok(resp) if resp.restarting => {
                restarted = true;
                tokio::time::sleep(Duration::from_millis(350)).await;
            }
            _ => {
                if crate::service::restart().await.is_ok() {
                    restarted = true;
                }
            }
        }
        if restarted {
            let _ = wait_for_daemon_health(client, Duration::from_secs(6)).await;
        }
    }

    let web_url = format!("http://{bind_addr}/");
    let pairing_url = format!("{web_url}#token={}", created.token);
    let role_str = match role {
        feno_protocol::ui_api::CallerRole::Viewer => "viewer",
        feno_protocol::ui_api::CallerRole::Operator => "operator",
        feno_protocol::ui_api::CallerRole::Approver => "approver",
        feno_protocol::ui_api::CallerRole::Admin => "admin",
    }
    .to_string();

    Ok(UiLaunchReport {
        web_url,
        pairing_url,
        role: role_str,
        restarted,
    })
}

async fn wait_for_daemon_health(client: &ControlClient, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if client.health().await.is_ok() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

fn open_url_in_browser(url: &str) {
    #[cfg(target_os = "macos")]
    let cmd = "open";
    #[cfg(not(target_os = "macos"))]
    let cmd = "xdg-open";
    let _ = std::process::Command::new(cmd)
        .arg(url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
}

pub fn format_setup_report(report: &SetupReport) -> String {
    let mut lines = Vec::new();
    lines.push(if report.bootstrapped {
        format!("Bootstrapped config: {}", report.config_path)
    } else {
        format!("Using existing config: {}", report.config_path)
    });
    if let Some(ref svc) = report.service_message {
        lines.push(format!("Service: {svc}"));
    }
    lines.push(String::new());
    lines.push(crate::format::format_doctor_report(&report.doctor));
    if let Some(ref pairing) = report.pairing_url {
        lines.push(String::new());
        lines.push(format!("Browser UI pairing link (treat as a secret):"));
        lines.push(format!("  {pairing}"));
    } else if report.daemon_running {
        lines.push(String::new());
        lines.push(
            "Next: open feno-desktop to finish setup in the UI, or run `feno ui` for a browser pairing link."
                .to_string(),
        );
    }
    lines.join("\n")
}

pub fn format_ui_report(report: &UiLaunchReport) -> String {
    let mut lines = vec![
        format!("Browser UI: {}", report.web_url),
        format!("Role: {}", report.role),
        String::new(),
        "One-click pairing link (treat as a credential):".to_string(),
        format!("  {}", report.pairing_url),
    ];
    if !report.restarted {
        lines.push(String::new());
        lines.push(
            "If the browser cannot reach the port yet, restart fenod (`systemctl --user restart fenod`)."
                .to_string(),
        );
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_http_https_and_ipv6_base_urls() {
        assert_eq!(
            parse_url_host_port("http://127.0.0.1:8000/v1").unwrap(),
            ("127.0.0.1".into(), 8000)
        );
        assert_eq!(
            parse_url_host_port("https://api.anthropic.com/v1").unwrap(),
            ("api.anthropic.com".into(), 443)
        );
        assert_eq!(
            parse_url_host_port("http://localhost/v1").unwrap(),
            ("localhost".into(), 80)
        );
        assert_eq!(
            parse_url_host_port("http://[::1]:11434/v1").unwrap(),
            ("::1".into(), 11434)
        );
    }
}
