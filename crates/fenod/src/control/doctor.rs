use super::{ApiError, ControlState};
use crate::mcp_host::secrets as secret_file;
use axum::{Json, Router, extract::State, routing::get};
use feno_protocol::{
    AcpSandboxMode, AcpTransportKind, CroftKind, FenoConfig, NetworkMode, ProviderProtocol,
    expand_path, paths::PlatformPaths, routines::parse_routine_playbook_markdown,
    ui_api::{DoctorCheckItem, DoctorCheckStatus, DoctorResponse, ModelProfileAvailability},
};
use std::{
    collections::HashSet,
    net::ToSocketAddrs,
    path::Path,
    process::Command,
    sync::Arc,
    time::Duration,
};

pub(super) fn routes() -> Router<Arc<ControlState>> {
    Router::new().route("/v1/doctor", get(handle_doctor))
}

async fn handle_doctor(
    State(state): State<Arc<ControlState>>,
) -> Result<Json<DoctorResponse>, ApiError> {
    let cfg = state.current_config();
    let cfg_for_models = cfg.clone();
    let config_path = state.config_path();
    let secrets_path = state.store.platform_paths().config_dir.join("secrets.env");
    let secrets_path_for_models = secrets_path.clone();
    let wal_ok = state.store.wal_health_check().await.unwrap_or(false);

    let mut report = tokio::task::spawn_blocking(move || {
        run_daemon_doctor(&cfg, config_path.as_deref(), &secrets_path, wal_ok)
    })
    .await
    .map_err(|err| ApiError::Internal(format!("doctor task failed: {err}")))?;

    let models_check =
        check_models_availability(&state, &cfg_for_models, &secrets_path_for_models).await;
    if let Some(pos) = report.checks.iter().position(|c| c.name == "providers") {
        report.checks.insert(pos + 1, models_check);
    } else {
        report.checks.push(models_check);
    }
    report.ok = report
        .checks
        .iter()
        .all(|c| c.status != DoctorCheckStatus::Fail);

    Ok(Json(report))
}

async fn check_models_availability(
    state: &ControlState,
    cfg: &FenoConfig,
    secrets_path: &Path,
) -> DoctorCheckItem {
    if cfg.models.is_empty() {
        return DoctorCheckItem {
            name: "models".into(),
            status: DoctorCheckStatus::Warn,
            detail: "no model profiles configured yet".into(),
        };
    }

    let secrets = secret_file::read(secrets_path)
        .map(|f| f.values)
        .unwrap_or_default();
    let discovery = match tokio::time::timeout(
        Duration::from_secs(5),
        state
            .model_discovery
            .discover_all(cfg, &secrets, state.store.platform_paths(), false),
    )
    .await
    {
        Ok(d) => d,
        Err(_) => {
            return DoctorCheckItem {
                name: "models".into(),
                status: DoctorCheckStatus::Ok,
                detail: format!(
                    "{} model profile(s) configured (model discovery timed out)",
                    cfg.models.len()
                ),
            };
        }
    };

    let mut missing = Vec::new();
    let mut verified = 0usize;
    for (profile_id, profile) in &cfg.models {
        match discovery.profile_availability.get(profile_id) {
            Some(ModelProfileAvailability::Available) => verified += 1,
            Some(ModelProfileAvailability::Unavailable) => {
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
        return DoctorCheckItem {
            name: "models".into(),
            status: DoctorCheckStatus::Warn,
            detail: missing.join("; "),
        };
    }

    if verified > 0 {
        DoctorCheckItem {
            name: "models".into(),
            status: DoctorCheckStatus::Ok,
            detail: format!(
                "{verified}/{} model profile(s) verified against provider model lists",
                cfg.models.len()
            ),
        }
    } else {
        DoctorCheckItem {
            name: "models".into(),
            status: DoctorCheckStatus::Ok,
            detail: format!(
                "{} model profile(s) configured (provider model lists unavailable for verification)",
                cfg.models.len()
            ),
        }
    }
}

pub(crate) fn run_daemon_doctor(
    cfg: &FenoConfig,
    config_path: Option<&Path>,
    secrets_path: &Path,
    wal_ok: bool,
) -> DoctorResponse {
    let secrets = secret_file::read(secrets_path)
        .map(|f| f.values)
        .unwrap_or_default();

    let mut checks = Vec::new();
    checks.push(check_config(cfg, config_path));
    checks.push(check_daemon_wal(wal_ok));
    checks.push(check_host_tools());

    let native_check = check_native_sandbox(cfg);
    let native_ok = native_check.status == DoctorCheckStatus::Ok;
    checks.push(native_check);

    let podman_check = check_podman(cfg);
    let podman_ok = podman_check.status == DoctorCheckStatus::Ok;
    checks.push(podman_check);

    if cfg.agents.iter().any(|a| a.croft.kind == CroftKind::Podman) {
        checks.push(check_croft_images(cfg));
    }

    let krun_check = check_microvm_krun(cfg);
    let krun_ok = krun_check.status == DoctorCheckStatus::Ok;
    checks.push(krun_check);

    checks.push(check_guest_payload(cfg));
    checks.push(check_pasta(cfg));
    checks.push(check_providers(cfg, &secrets));
    checks.push(check_routines(cfg));

    if let Some(linger) = check_ssh_linger() {
        checks.push(linger);
    }

    let recommended_croft_kind = if native_ok {
        "native"
    } else if podman_ok {
        "podman"
    } else if krun_ok {
        "microvm"
    } else {
        "native"
    }
    .to_string();

    let ok = checks.iter().all(|c| c.status != DoctorCheckStatus::Fail);
    DoctorResponse {
        ok,
        recommended_croft_kind,
        checks,
    }
}

fn check_config(cfg: &FenoConfig, config_path: Option<&Path>) -> DoctorCheckItem {
    let path_display = config_path
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| PlatformPaths::discover().config_file().display().to_string());
    if cfg.providers.is_empty() || cfg.agents.is_empty() {
        return DoctorCheckItem {
            name: "config".into(),
            status: DoctorCheckStatus::Warn,
            detail: format!(
                "{path_display} loaded ({} provider(s), {} agent(s)) — complete setup to add a provider and agent",
                cfg.providers.len(),
                cfg.agents.len()
            ),
        };
    }
    let missing_prompts: Vec<String> = cfg
        .agents
        .iter()
        .filter(|a| !expand_path(&a.system_prompt_file).exists())
        .map(|a| a.id.clone())
        .collect();
    if !missing_prompts.is_empty() {
        return DoctorCheckItem {
            name: "config".into(),
            status: DoctorCheckStatus::Warn,
            detail: format!(
                "missing system_prompt_file for agent(s): {}",
                missing_prompts.join(", ")
            ),
        };
    }
    DoctorCheckItem {
        name: "config".into(),
        status: DoctorCheckStatus::Ok,
        detail: format!(
            "{path_display} ({} provider(s), {} model(s), {} agent(s))",
            cfg.providers.len(),
            cfg.models.len(),
            cfg.agents.len()
        ),
    }
}

fn check_daemon_wal(wal_ok: bool) -> DoctorCheckItem {
    if wal_ok {
        DoctorCheckItem {
            name: "daemon".into(),
            status: DoctorCheckStatus::Ok,
            detail: "fenod running and SQLite WAL healthy".into(),
        }
    } else {
        DoctorCheckItem {
            name: "daemon".into(),
            status: DoctorCheckStatus::Fail,
            detail: "SQLite WAL health check failed".into(),
        }
    }
}

fn check_host_tools() -> DoctorCheckItem {
    let git_ok = run_version("git", &["--version"]);
    let rg_ok = run_version("rg", &["--version"]);
    match (git_ok, rg_ok) {
        (Some(g), Some(r)) => DoctorCheckItem {
            name: "host_tools".into(),
            status: DoctorCheckStatus::Ok,
            detail: format!("{g}; {r}"),
        },
        (g, r) => {
            let mut missing = Vec::new();
            if g.is_none() {
                missing.push("git");
            }
            if r.is_none() {
                missing.push("rg (ripgrep)");
            }
            DoctorCheckItem {
                name: "host_tools".into(),
                status: DoctorCheckStatus::Fail,
                detail: format!("missing required host tools: {}", missing.join(", ")),
            }
        }
    }
}

fn check_native_sandbox(cfg: &FenoConfig) -> DoctorCheckItem {
    let needs_native = cfg.agents.iter().any(|a| a.croft.kind == CroftKind::Native);
    let guest = PlatformPaths::guest_binary().ok().flatten();
    #[cfg(target_os = "macos")]
    let sandbox_tool = Path::new("/usr/bin/sandbox-exec")
        .exists()
        .then(|| "sandbox-exec".to_string());
    #[cfg(not(target_os = "macos"))]
    let sandbox_tool = run_version("bwrap", &["--version"]);

    match (sandbox_tool, guest) {
        (Some(tool), Some(bin)) => DoctorCheckItem {
            name: "native_sandbox".into(),
            status: DoctorCheckStatus::Ok,
            detail: format!("{tool}; feno-croft at {}", bin.display()),
        },
        (tool, bin) => {
            let mut issues = Vec::new();
            if tool.is_none() {
                issues.push(if cfg!(target_os = "macos") {
                    "sandbox-exec not found"
                } else {
                    "bubblewrap (bwrap) not found on PATH"
                });
            }
            if bin.is_none() {
                issues.push("feno-croft binary not found");
            }
            DoctorCheckItem {
                name: "native_sandbox".into(),
                status: if needs_native {
                    DoctorCheckStatus::Fail
                } else {
                    DoctorCheckStatus::Warn
                },
                detail: issues.join("; "),
            }
        }
    }
}

fn check_podman(cfg: &FenoConfig) -> DoctorCheckItem {
    let needs_podman = cfg
        .agents
        .iter()
        .any(|a| matches!(a.croft.kind, CroftKind::Podman | CroftKind::Microvm));
    if let Some(ver) = run_version("podman", &["--version"]) {
        DoctorCheckItem {
            name: "podman".into(),
            status: DoctorCheckStatus::Ok,
            detail: ver,
        }
    } else {
        DoctorCheckItem {
            name: "podman".into(),
            status: if needs_podman {
                DoctorCheckStatus::Fail
            } else {
                DoctorCheckStatus::Warn
            },
            detail: "podman not found (optional if using native bubblewrap crofts)".into(),
        }
    }
}

fn check_croft_images(cfg: &FenoConfig) -> DoctorCheckItem {
    let images: Vec<String> = cfg
        .agents
        .iter()
        .filter(|a| a.croft.kind == CroftKind::Podman)
        .map(|a| a.croft.image.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let missing: Vec<String> = images
        .iter()
        .filter(|img| {
            !Command::new("podman")
                .args(["image", "exists", img])
                .status()
                .is_ok_and(|s| s.success())
        })
        .cloned()
        .collect();
    if missing.is_empty() {
        DoctorCheckItem {
            name: "croft_image".into(),
            status: DoctorCheckStatus::Ok,
            detail: format!("available: {}", images.join(", ")),
        }
    } else {
        DoctorCheckItem {
            name: "croft_image".into(),
            status: DoctorCheckStatus::Fail,
            detail: format!("missing Podman image(s): {}", missing.join(", ")),
        }
    }
}

fn check_microvm_krun(cfg: &FenoConfig) -> DoctorCheckItem {
    let needs_microvm = cfg
        .agents
        .iter()
        .any(|a| a.croft.kind == CroftKind::Microvm);
    let kvm_ok = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/kvm")
        .is_ok();
    let krun_ok = run_version("krun", &["--version"]).is_some();
    if kvm_ok && krun_ok {
        DoctorCheckItem {
            name: "microvm_krun".into(),
            status: DoctorCheckStatus::Ok,
            detail: "/dev/kvm accessible and krun available".into(),
        }
    } else {
        DoctorCheckItem {
            name: "microvm_krun".into(),
            status: if needs_microvm {
                DoctorCheckStatus::Fail
            } else {
                DoctorCheckStatus::Warn
            },
            detail: "KVM / krun unavailable (optional unless using microvm crofts)".into(),
        }
    }
}

fn check_guest_payload(cfg: &FenoConfig) -> DoctorCheckItem {
    let needs_guest = cfg.agents.iter().any(|a| {
        matches!(
            a.croft.kind,
            CroftKind::Native | CroftKind::Podman | CroftKind::Microvm
        )
    });
    match PlatformPaths::guest_binary() {
        Ok(Some(path)) => DoctorCheckItem {
            name: "croft_guest".into(),
            status: DoctorCheckStatus::Ok,
            detail: format!("feno-croft ready at {}", path.display()),
        },
        Ok(None) => DoctorCheckItem {
            name: "croft_guest".into(),
            status: if needs_guest {
                DoctorCheckStatus::Fail
            } else {
                DoctorCheckStatus::Warn
            },
            detail: "feno-croft guest binary not found".into(),
        },
        Err(err) => DoctorCheckItem {
            name: "croft_guest".into(),
            status: DoctorCheckStatus::Fail,
            detail: format!("invalid feno-croft binary: {err:#}"),
        },
    }
}

fn check_pasta(cfg: &FenoConfig) -> DoctorCheckItem {
    let needs_pasta = cfg
        .agents
        .iter()
        .any(|a| a.croft.network_mode == NetworkMode::PublicOnly);
    if let Some(ver) = run_version("pasta", &["--version"]) {
        DoctorCheckItem {
            name: "pasta".into(),
            status: DoctorCheckStatus::Ok,
            detail: ver,
        }
    } else {
        DoctorCheckItem {
            name: "pasta".into(),
            status: if needs_pasta {
                DoctorCheckStatus::Fail
            } else {
                DoctorCheckStatus::Warn
            },
            detail: "pasta not found (only required for public_only network egress)".into(),
        }
    }
}

fn check_providers(
    cfg: &FenoConfig,
    secrets: &std::collections::BTreeMap<String, String>,
) -> DoctorCheckItem {
    if cfg.providers.is_empty() {
        return DoctorCheckItem {
            name: "providers".into(),
            status: DoctorCheckStatus::Warn,
            detail: "no AI model providers configured yet".into(),
        };
    }
    let mut warnings = Vec::new();
    let paths = PlatformPaths::discover();
    for (name, prov) in &cfg.providers {
        if !prov.api_key_env.trim().is_empty()
            && secret_file::resolve_value(secrets, &prov.api_key_env).is_none()
        {
            warnings.push(format!("{name}: missing secret/env {}", prov.api_key_env));
        }

        if prov.protocol == ProviderProtocol::Acp {
            if let Some(ref acp) = prov.acp {
                match acp.transport {
                    AcpTransportKind::Stdio => {
                        let cmd = acp.command.as_deref().unwrap_or_default().trim();
                        if !command_available_on_host(cmd) {
                            warnings.push(format!("{name}: ACP command '{cmd}' not found on PATH"));
                        } else if acp.effective_sandbox() == AcpSandboxMode::Croft
                            && let Err(err) = crate::croft::resolve_acp_toolchain_mounts(
                                cmd,
                                &acp.ro_mounts,
                                &paths,
                            )
                        {
                            warnings.push(format!("{name}: ACP mount error ({err:#})"));
                        }
                        if acp.has_credentials_in_croft() {
                            for m in &acp.config_mounts {
                                let expanded = expand_path(&m.host_path);
                                if !expanded.exists() {
                                    warnings.push(format!(
                                        "{name}: ACP config_mount '{}' does not exist",
                                        expanded.display()
                                    ));
                                }
                            }
                            warnings.push(format!(
                                "{name}: croft · credentials mounted (explicit Zero-Secrets policy bypass)"
                            ));
                            if !acp.uses_credential_proxy() {
                                let attached_none = cfg.agents.iter().any(|a| {
                                    a.croft.network_mode == NetworkMode::None
                                        && [
                                            a.worker_model.as_str(),
                                            a.gate_model.as_str(),
                                        ]
                                        .into_iter()
                                        .any(|m| {
                                            cfg.models
                                                .get(m)
                                                .is_some_and(|mp| mp.provider == *name)
                                        })
                                });
                                if attached_none {
                                    warnings.push(format!(
                                        "{name}: subscription ACP in croft without upstream_url is attached to an agent with network_mode = 'none'"
                                    ));
                                }
                            }
                        }
                    }
                    AcpTransportKind::Http | AcpTransportKind::Websocket => {
                        if let Some(host_port) = extract_host_port(&prov.base_url) {
                            let reachable = host_port
                                .to_socket_addrs()
                                .ok()
                                .and_then(|mut it| it.next())
                                .is_some_and(|addr| {
                                    std::net::TcpStream::connect_timeout(
                                        &addr,
                                        Duration::from_millis(500),
                                    )
                                    .is_ok()
                                });
                            if !reachable {
                                warnings.push(format!("{name}: {host_port} unreachable"));
                            }
                        }
                    }
                }
            }
            continue;
        }

        if let Some(host_port) = extract_host_port(&prov.base_url) {
            let reachable = host_port
                .to_socket_addrs()
                .ok()
                .and_then(|mut it| it.next())
                .is_some_and(|addr| {
                    std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(500)).is_ok()
                });
            if !reachable {
                warnings.push(format!("{name}: {host_port} unreachable"));
            }
        }
    }
    if warnings.is_empty() {
        DoctorCheckItem {
            name: "providers".into(),
            status: DoctorCheckStatus::Ok,
            detail: format!("{} provider(s) reachable and configured", cfg.providers.len()),
        }
    } else {
        DoctorCheckItem {
            name: "providers".into(),
            status: DoctorCheckStatus::Warn,
            detail: warnings.join("; "),
        }
    }
}

fn check_routines(cfg: &FenoConfig) -> DoctorCheckItem {
    let Some(dir_str) = cfg.daemon.routines_dir.as_deref() else {
        return DoctorCheckItem {
            name: "routines".into(),
            status: DoctorCheckStatus::Ok,
            detail: "no routines_dir configured".into(),
        };
    };
    let dir = expand_path(dir_str);
    if !dir.exists() {
        return DoctorCheckItem {
            name: "routines".into(),
            status: DoctorCheckStatus::Ok,
            detail: format!("{} (empty)", dir.display()),
        };
    }
    let mut count = 0usize;
    let mut errors = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("md") {
                continue;
            }
            match std::fs::read_to_string(&path)
                .map_err(anyhow::Error::from)
                .and_then(|raw| parse_routine_playbook_markdown(&raw))
            {
                Ok(_) => count += 1,
                Err(err) => errors.push(format!("{}: {err:#}", path.display())),
            }
        }
    }
    if errors.is_empty() {
        DoctorCheckItem {
            name: "routines".into(),
            status: DoctorCheckStatus::Ok,
            detail: format!("{count} valid playbook file(s) in {}", dir.display()),
        }
    } else {
        DoctorCheckItem {
            name: "routines".into(),
            status: DoctorCheckStatus::Fail,
            detail: errors.join("; "),
        }
    }
}

fn check_ssh_linger() -> Option<DoctorCheckItem> {
    if std::env::var("SSH_CONNECTION").is_err() {
        return None;
    }
    let uid = unsafe { libc::geteuid() }.to_string();
    let out = Command::new("loginctl")
        .args(["show-user", &uid, "-p", "Linger", "--value"])
        .output()
        .ok()?;
    let val = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if val == "yes" {
        Some(DoctorCheckItem {
            name: "ssh_linger".into(),
            status: DoctorCheckStatus::Ok,
            detail: "systemd user lingering enabled".into(),
        })
    } else {
        Some(DoctorCheckItem {
            name: "ssh_linger".into(),
            status: DoctorCheckStatus::Warn,
            detail: "systemd lingering disabled; run `loginctl enable-linger` so fenod stays running after SSH logout".into(),
        })
    }
}

fn run_version(bin: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(bin).args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let first = String::from_utf8_lossy(&out.stdout)
        .lines()
        .next()
        .unwrap_or(bin)
        .trim()
        .to_string();
    Some(if first.is_empty() {
        bin.to_string()
    } else {
        first
    })
}

fn extract_host_port(url: &str) -> Option<String> {
    let parsed = reqwest::Url::parse(url).ok()?;
    let host = parsed.host_str()?;
    let port = parsed.port_or_known_default()?;
    Some(format!("{host}:{port}"))
}

fn command_available_on_host(cmd: &str) -> bool {
    if cmd.is_empty() {
        return false;
    }
    if cmd.contains('/') || cmd.starts_with('~') {
        return expand_path(cmd).is_file();
    }
    std::env::var_os("PATH")
        .is_some_and(|p| std::env::split_paths(&p).any(|dir| dir.join(cmd).is_file()))
}
