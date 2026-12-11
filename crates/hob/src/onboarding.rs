use crate::{client::ControlClient, format::format_duration_ms};
use anyhow::{Context, Result};
use futures_util::future::join_all;
use hob_protocol::{
    HearthKind, HobConfig, McpPluginConfig, McpPluginTransportKind, ProviderConfig, expand_path,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::{self, OpenOptions},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{net::TcpStream, process::Command};

pub const DEFAULT_HEARTH_IMAGE: &str = "localhost/hob-hearth:latest";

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

/// Scaffolds starter `hobd.toml`, `prompts/core-maintainer.md`, and (optionally) `hobd.service`.
pub fn run_init(
    config_dir: &Path,
    systemd_dir: &Path,
    skip_systemd: bool,
    force: bool,
) -> Result<InitReport> {
    let resolved_config_dir = expand_path(&config_dir.to_string_lossy());
    let prompts_dir = resolved_config_dir.join("prompts");
    let config_path = resolved_config_dir.join("hobd.toml");
    let prompt_path = prompts_dir.join("core-maintainer.md");

    let starter_toml = generate_starter_hobd_toml(&prompt_path);
    // Guarantee the scaffolded configuration parses and passes all invariants before writing.
    HobConfig::from_toml_str(&starter_toml)
        .context("internal error: generated starter hobd.toml failed validation")?;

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
        let service_path = resolved_systemd_dir.join("hobd.service");
        let service_unit = generate_systemd_unit(&config_path);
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

fn write_scaffold_file(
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
        fs::create_dir_all(parent)
            .with_context(|| format!("failed creating directory {}", parent.display()))?;
    }

    fs::write(path, contents).with_context(|| format!("failed writing {}", path.display()))?;
    created.push(display);
    Ok(())
}

fn default_runtime_socket_dir_token() -> &'static str {
    match std::env::var("XDG_RUNTIME_DIR") {
        Ok(val) if !val.trim().is_empty() => "$XDG_RUNTIME_DIR/hob",
        _ => "/tmp/opencode/hob",
    }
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

fn generate_starter_hobd_toml(prompt_path: &Path) -> String {
    let socket_dir = default_runtime_socket_dir_token();
    let control_socket = format!("{socket_dir}/control.sock");
    let prompt_quoted = toml_quote(&prompt_path.to_string_lossy());
    let socket_dir_quoted = toml_quote(socket_dir);
    let control_socket_quoted = toml_quote(&control_socket);

    format!(
        r#"[daemon]
state_db = "~/.local/share/hob/state.db"
mirror_dir = "~/.local/share/hob/mirrors"
worktree_dir = "~/.local/share/hob/worktrees"
socket_dir = {socket_dir_quoted}
control_unix_socket = {control_socket_quoted}
# control_tcp_bind = "127.0.0.1:8420"          # Optional; requires control_bearer_token_env if non-loopback
# control_bearer_token_env = "HOBD_CONTROL_TOKEN"
# webhook_secret_env = "HOBD_WEBHOOK_SECRET"   # Optional HMAC/token secret for POST /v1/webhooks/{{github|forgejo|gitea|gitlab}}
# public_webhook_base_url = ""                 # Optional public HTTPS URL for SEP-3415 /v1/mcp-webhooks/* (empty = NAT-first push/poll)

# --- External / Self-Hosted Inference Providers ---
[providers.local_vllm]
protocol = "openai_chat"                     # "openai_chat" | "openai_responses" | "anthropic_messages"
base_url = "http://127.0.0.1:8000/v1"
api_key_env = ""                             # Empty allowed for local endpoints
max_concurrency = 2

[providers.anthropic]
protocol = "anthropic_messages"
base_url = "https://api.anthropic.com/v1"
api_key_env = "ANTHROPIC_API_KEY"
max_concurrency = 4
enable_explicit_cache_breakpoints = true

# --- Named Model Profiles ---
[models.local_primary]
provider = "local_vllm"
model = "Qwen3-30B-A3B"
max_context_tokens = 32768
max_output_tokens = 4096
temperature = 0.0
compaction_trigger_ratio = 0.70

[models.cloud_frontier]
provider = "anthropic"
model = "claude-sonnet-4-5"
max_context_tokens = 200000
max_output_tokens = 8192
temperature = 0.0
compaction_trigger_ratio = 0.75

# --- Agent (Hob) Definitions ---
[[agents]]
id = "core-maintainer"
system_prompt_file = {prompt_quoted}
gate_model = "local_primary"
worker_model = "local_primary"
compactor_model = "local_primary"
escalation_model = "cloud_frontier"
escalation_failure_threshold = 3
heartbeat_interval = "20m"
max_steps_per_wake = 25
lease_ms = 180000

[agents.hearth]
kind = "podman"                              # "native" | "podman" (crun) | "microvm" (libkrun KVM)
image = "localhost/hob-hearth:latest"
cpus = 2
memory_mb = 4096
max_ephemeral_workers = 2
network_mode = "allowlist"                   # "none" | "allowlist" | "public_only" | "unrestricted"
allowed_domains = [
    "crates.io",
    "static.crates.io",
    "index.crates.io",
    "registry.npmjs.org",
    "pypi.org",
    "files.pythonhosted.org",
]

# [[agents.repos]]
# id = "core-repo"
# remote = "git@github.com:org/core-repo.git"
# poll_interval = "5m"
# watch_branches = ["main"]
# repomap_token_budget = 3072
# docs_globs = ["README.md", "docs/**/*.md"]
# scm_kind = "github"                        # "github" | "forgejo" | "gitea" | "gitlab"
# scm_token_env = "GITHUB_TOKEN"

[agents.policy]
autonomous = ["fs.*", "search.*", "shell.*", "git.history", "memory.*"]
require_approval = ["git.remote.push_branch", "scm.open_pull_request"]
deny = ["git.remote.force_push", "scm.merge_pull_request"]
approval_ttl_ms = 86400000
"#
    )
}

fn generate_starter_prompt() -> String {
    r#"# Core Maintainer (`hob` Background Agent)

You are an autonomous software maintainer running inside an isolated `hob-hearth` sandbox managed by `hobd`.

## Tools & Execution Boundary
- **Workspace & Search (`hob-hearth`):** Use `search.ripgrep`, `search.file_outline`, and `fs.*` tools to inspect files before making edits, and `fs.apply_patch` (in `mutating` runs) for targeted, minimal changes.
- **Verification (`shell.*`):** Run build, test, and lint commands inside the sandbox to verify changes. Large command outputs spill over to `/tmp/artifacts/{call_id}.log`; inspect spillover logs if output is truncated.
- **Host-Gated External Actions (`hobd`):** You have zero direct access to credentials, SSH keys, or tokens inside the sandbox. Upstream mutations (`git.remote.push_branch`, `scm.open_pull_request`) execute on the host according to house-rule policy.

## House-Rule Approvals & Human Steering
- Actions listed in `require_approval` pause the run in `WAITING_APPROVAL` and present a git diff preview to the operator (`hob approvals` / `hob tui`).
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

fn generate_systemd_unit(config_path: &Path) -> String {
    let cfg_str = config_path.to_string_lossy();
    let cfg_arg = if cfg_str.chars().any(char::is_whitespace) {
        format!("\"{}\"", cfg_str.replace('\\', "\\\\").replace('"', "\\\""))
    } else {
        cfg_str.into_owned()
    };

    format!(
        r#"[Unit]
Description=hobd Self-Hosted Always-On Agent Daemon
After=network-online.target podman.socket
Wants=network-online.target

[Service]
Type=simple
ExecStart=%h/.cargo/bin/hobd --config {cfg_arg}
Restart=always
RestartSec=3
Environment=RUST_LOG=hobd=info
RuntimeDirectory=hob
RuntimeDirectoryMode=0700
NoNewPrivileges=true

[Install]
WantedBy=default.target
"#
    )
}

/// Runs preflight checks (`config`, `host_tools`, `native_sandbox`, `podman`, `hearth_image`,
/// `microvm_krun`, `mcp_plugins`, `providers`, `daemon`) and returns a structured [`DoctorReport`].
pub async fn run_doctor(client: &ControlClient, config_arg: &Path) -> DoctorReport {
    let config_path = expand_path(&config_arg.to_string_lossy());
    let (config_check, loaded_cfg) = check_config(&config_path);

    let (
        host_tools_check,
        native_sandbox_check,
        podman_check,
        hearth_image_check,
        microvm_check,
        mcp_plugins_check,
        providers_check,
        daemon_check,
    ) = tokio::join!(
        check_host_tools(),
        check_native_sandbox(loaded_cfg.as_ref()),
        check_podman(loaded_cfg.as_ref()),
        check_hearth_images(loaded_cfg.as_ref()),
        check_microvm_krun(loaded_cfg.as_ref()),
        check_mcp_plugins(loaded_cfg.as_ref()),
        check_providers(loaded_cfg.as_ref()),
        check_daemon(client),
    );

    DoctorReport::from_checks(vec![
        config_check,
        host_tools_check,
        native_sandbox_check,
        podman_check,
        hearth_image_check,
        microvm_check,
        mcp_plugins_check,
        providers_check,
        daemon_check,
    ])
}

fn check_config(config_path: &Path) -> (DoctorCheck, Option<HobConfig>) {
    if !config_path.exists() {
        return (
            DoctorCheck {
                name: "config".to_string(),
                status: "warn".to_string(),
                detail: format!(
                    "{} does not exist yet (run `hob init` to scaffold starter configuration)",
                    config_path.display()
                ),
            },
            None,
        );
    }

    match HobConfig::load_from_path(config_path) {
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
                            "valid TOML {}, but missing system_prompt_file for: {} (run `hob init` or create prompt file)",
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

fn config_uses_container_hearth(cfg: Option<&HobConfig>) -> bool {
    match cfg {
        None => true,
        Some(c) => c
            .agents
            .iter()
            .any(|a| matches!(a.hearth.kind, HearthKind::Podman | HearthKind::Microvm)),
    }
}

fn non_container_optional_reason(cfg: Option<&HobConfig>) -> &'static str {
    match cfg {
        Some(c)
            if !c.agents.is_empty()
                && c.agents.iter().all(|a| a.hearth.kind == HearthKind::Native) =>
        {
            "optional: all configured agents use hearth.kind = \"native\""
        }
        _ => "optional: no configured agents use hearth.kind = \"podman\" or \"microvm\"",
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

fn discover_hob_hearth_bin(cfg: Option<&HobConfig>) -> Result<Option<PathBuf>, String> {
    if let Ok(raw_env) = std::env::var("HOB_HEARTH_BIN") {
        let trimmed = raw_env.trim();
        if !trimmed.is_empty() {
            let expanded = expand_path(trimmed);
            if expanded.exists() && !expanded.is_dir() {
                return Ok(Some(expanded));
            }
            return Err(format!(
                "HOB_HEARTH_BIN={} does not exist",
                expanded.display()
            ));
        }
    }

    if let Ok(exe) = std::env::current_exe()
        && let Some(exe_dir) = exe.parent()
    {
        let adjacent = exe_dir.join("hob-hearth");
        if adjacent.exists() && !adjacent.is_dir() {
            return Ok(Some(adjacent));
        }
        if exe_dir.file_name().is_some_and(|n| n == "deps")
            && let Some(parent_dir) = exe_dir.parent()
        {
            let parent_adjacent = parent_dir.join("hob-hearth");
            if parent_adjacent.exists() && !parent_adjacent.is_dir() {
                return Ok(Some(parent_adjacent));
            }
        }
    }

    if let Some(found) = find_on_path("hob-hearth") {
        return Ok(Some(found));
    }

    if let Some(c) = cfg {
        for agent in &c.agents {
            if agent.hearth.kind == HearthKind::Native {
                let custom = agent.hearth.image.trim();
                if !custom.is_empty() && !custom.contains(':') {
                    let expanded = expand_path(custom);
                    if expanded.exists() && !expanded.is_dir() {
                        return Ok(Some(expanded));
                    }
                }
            }
        }
    }

    Ok(None)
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

async fn check_native_sandbox(cfg: Option<&HobConfig>) -> DoctorCheck {
    let requires_native = cfg.is_some_and(|c| {
        c.agents
            .iter()
            .any(|a| a.hearth.kind == HearthKind::Native)
    });

    let sandbox_res = probe_os_native_sandbox().await;
    let hearth_bin_res = discover_hob_hearth_bin(cfg);

    match (sandbox_res, hearth_bin_res) {
        (Ok(sandbox_ver), Ok(Some(hearth_bin))) => DoctorCheck {
            name: "native_sandbox".to_string(),
            status: "ok".to_string(),
            detail: format!("{sandbox_ver}; hob-hearth={}", hearth_bin.display()),
        },
        (Err(sandbox_err), hearth_res) => {
            let mut issues = vec![sandbox_err];
            match hearth_res {
                Ok(Some(_)) => {}
                Ok(None) => issues.push(
                    "hob-hearth binary not found via HOB_HEARTH_BIN, adjacent to exe, or $PATH"
                        .to_string(),
                ),
                Err(env_err) => issues.push(env_err),
            }
            let status = if requires_native { "fail" } else { "warn" };
            let suffix = if requires_native {
                "required by agent with hearth.kind = \"native\""
            } else {
                "optional (only needed for hearth.kind = \"native\")"
            };
            DoctorCheck {
                name: "native_sandbox".to_string(),
                status: status.to_string(),
                detail: format!("{} ({suffix})", issues.join("; ")),
            }
        }
        (Ok(sandbox_ver), Ok(None)) => {
            let suffix = if requires_native {
                "install `hob-hearth` on $PATH or set HOB_HEARTH_BIN"
            } else {
                "optional (only needed for hearth.kind = \"native\")"
            };
            DoctorCheck {
                name: "native_sandbox".to_string(),
                status: "warn".to_string(),
                detail: format!(
                    "{sandbox_ver}; hob-hearth binary not found via HOB_HEARTH_BIN, adjacent to exe, or $PATH ({suffix})"
                ),
            }
        }
        (Ok(sandbox_ver), Err(env_err)) => {
            let suffix = if requires_native {
                "set HOB_HEARTH_BIN to a valid `hob-hearth` binary"
            } else {
                "optional (only needed for hearth.kind = \"native\")"
            };
            DoctorCheck {
                name: "native_sandbox".to_string(),
                status: "warn".to_string(),
                detail: format!("{sandbox_ver}; {env_err} ({suffix})"),
            }
        }
    }
}

async fn check_podman(cfg: Option<&HobConfig>) -> DoctorCheck {
    let uses_container = config_uses_container_hearth(cfg);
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

async fn check_hearth_images(cfg: Option<&HobConfig>) -> DoctorCheck {
    let uses_container = config_uses_container_hearth(cfg);
    let mut images = BTreeSet::new();
    let has_configured_images = if let Some(c) = cfg {
        for agent in &c.agents {
            if matches!(agent.hearth.kind, HearthKind::Podman | HearthKind::Microvm) {
                let img = agent.hearth.image.trim();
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
        images.insert(DEFAULT_HEARTH_IMAGE.to_string());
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
            name: "hearth_image".to_string(),
            status: "ok".to_string(),
            detail,
        }
    } else if !uses_container {
        DoctorCheck {
            name: "hearth_image".to_string(),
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
            name: "hearth_image".to_string(),
            status: status.to_string(),
            detail: format!(
                "missing image(s): {} (build with `podman build -f Containerfile.hearth -t localhost/hob-hearth:latest .`)",
                missing.join(", ")
            ),
        }
    }
}

async fn check_microvm_krun(cfg: Option<&HobConfig>) -> DoctorCheck {
    let requires_microvm = cfg.is_some_and(|c| {
        c.agents
            .iter()
            .any(|a| a.hearth.kind == HearthKind::Microvm)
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
            "required by agent with hearth.kind = \"microvm\""
        } else {
            "optional (only needed for hearth.kind = \"microvm\")"
        };
        DoctorCheck {
            name: "microvm_krun".to_string(),
            status: status.to_string(),
            detail: format!("{} ({suffix})", issues.join("; ")),
        }
    }
}

async fn check_mcp_plugins(cfg: Option<&HobConfig>) -> DoctorCheck {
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

async fn check_providers(cfg: Option<&HobConfig>) -> DoctorCheck {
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
        "https" => 443,
        "http" => 80,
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
                    "hobd online (status={}, uptime={}, sqlite_wal={}, running_runs={})",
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
            detail: format!("hobd not running or unreachable ({err})"),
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
