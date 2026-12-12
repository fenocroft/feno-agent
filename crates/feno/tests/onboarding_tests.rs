use axum::{Json, Router, routing::get};
use feno::{DoctorReport, InitReport, run_from_args};
use feno_protocol::{HealthResponse, CroftKind, FenoConfig};
use std::{fs, path::PathBuf};
use tempfile::TempDir;
use tokio::{
    net::{TcpListener, UnixListener},
    process::Command,
};

async fn mock_health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".into(),
        uptime_ms: 42_000,
        wal_ok: true,
        active_primary_crofts: 1,
        active_ephemeral_crofts: 0,
        running_runs: 0,
        agents: vec!["core-maintainer".into()],
    })
}

#[tokio::test]
async fn feno_init_creates_valid_scaffold_respects_idempotency_and_force() {
    let tmp = TempDir::new().unwrap();
    let cfg_dir = tmp.path().join("config-feno");
    let sys_dir = tmp.path().join("systemd-user");
    let cfg_dir_str = cfg_dir.to_str().unwrap();
    let sys_dir_str = sys_dir.to_str().unwrap();

    // 1. Initial `feno init --json` scaffolds all 3 files cleanly.
    let mut out = Vec::new();
    run_from_args(
        [
            "feno",
            "--json",
            "init",
            "--config-dir",
            cfg_dir_str,
            "--systemd-dir",
            sys_dir_str,
        ],
        &mut out,
    )
    .await
    .unwrap();

    let report: InitReport = serde_json::from_slice(&out).unwrap();
    assert_eq!(report.created.len(), 3);
    assert!(report.skipped.is_empty());

    let toml_path = cfg_dir.join("fenod.toml");
    let prompt_path = cfg_dir.join("prompts").join("core-maintainer.md");
    let routines_dir_path = cfg_dir.join("routines");
    let service_path = sys_dir.join("fenod.service");

    assert!(toml_path.exists());
    assert!(prompt_path.exists());
    assert!(routines_dir_path.is_dir());
    assert!(service_path.exists());

    // Validate generated fenod.toml via FenoConfig::load_from_path.
    let parsed_cfg = FenoConfig::load_from_path(&toml_path).expect("scaffolded fenod.toml must validate");
    assert_eq!(parsed_cfg.agents.len(), 1);
    assert_eq!(
        parsed_cfg.agents[0].system_prompt_file,
        prompt_path.to_string_lossy()
    );
    assert_eq!(
        parsed_cfg.daemon.routines_dir.as_deref(),
        Some(routines_dir_path.to_str().unwrap())
    );

    let prompt_contents = fs::read_to_string(&prompt_path).unwrap();
    assert!(prompt_contents.contains("House-Rule Approvals"));
    assert!(prompt_contents.contains("Verification Expectations"));

    let service_contents = fs::read_to_string(&service_path).unwrap();
    assert!(service_contents.contains(&format!("--config {}", toml_path.display())));

    // 2. Mutate fenod.toml and re-run without `--force` -> all 3 files skipped & mutation preserved.
    let custom_marker = "\n# custom-operator-comment\n";
    let mut modified_toml = fs::read_to_string(&toml_path).unwrap();
    modified_toml.push_str(custom_marker);
    fs::write(&toml_path, &modified_toml).unwrap();

    let mut human_skip_out = Vec::new();
    run_from_args(
        [
            "feno",
            "init",
            "--config-dir",
            cfg_dir_str,
            "--systemd-dir",
            sys_dir_str,
        ],
        &mut human_skip_out,
    )
    .await
    .unwrap();
    let human_skip_text = String::from_utf8(human_skip_out).unwrap();
    assert!(human_skip_text.contains("[SKIPPED]"));
    assert!(human_skip_text.contains("created=0 skipped=3"));
    assert!(fs::read_to_string(&toml_path).unwrap().contains(custom_marker));

    // 3. Re-run with `--force` -> overwrites all 3 files back to starter contents.
    let mut force_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--json",
            "init",
            "--config-dir",
            cfg_dir_str,
            "--systemd-dir",
            sys_dir_str,
            "--force",
        ],
        &mut force_out,
    )
    .await
    .unwrap();
    let force_report: InitReport = serde_json::from_slice(&force_out).unwrap();
    assert_eq!(force_report.created.len(), 3);
    assert!(force_report.skipped.is_empty());
    assert!(!fs::read_to_string(&toml_path).unwrap().contains(custom_marker));

    // 4. Verify `--skip-systemd` in a fresh directory creates only config + prompt (2 files).
    let no_sys_cfg = tmp.path().join("no-systemd-cfg");
    let no_sys_unit = tmp.path().join("no-systemd-unit");
    let mut no_sys_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--json",
            "init",
            "--config-dir",
            no_sys_cfg.to_str().unwrap(),
            "--systemd-dir",
            no_sys_unit.to_str().unwrap(),
            "--skip-systemd",
        ],
        &mut no_sys_out,
    )
    .await
    .unwrap();
    let no_sys_report: InitReport = serde_json::from_slice(&no_sys_out).unwrap();
    assert_eq!(no_sys_report.created.len(), 2);
    assert!(!no_sys_unit.join("fenod.service").exists());
}

#[tokio::test]
async fn feno_doctor_succeeds_against_valid_config_and_mock_daemon_and_fails_on_invalid_toml() {
    let tmp = TempDir::new().unwrap();

    // Start a mock Unix-socket `fenod` health server.
    let sock_path = tmp.path().join("control.sock");
    let sock_str = sock_path.to_str().unwrap();
    let unix_listener = UnixListener::bind(&sock_path).unwrap();
    let app = Router::new().route("/v1/health", get(mock_health));
    let daemon_task = tokio::spawn(async move {
        axum::serve(unix_listener, app).await.unwrap();
    });

    // Start a local TCP listener so the provider reachability probe succeeds in <1ms.
    let provider_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider_port = provider_listener.local_addr().unwrap().port();
    let provider_task = tokio::spawn(async move {
        loop {
            let _ = provider_listener.accept().await;
        }
    });

    // Create a valid temp prompt and `fenod.toml`.
    let prompt_path = tmp.path().join("core-maintainer.md");
    fs::write(&prompt_path, "# Test Maintainer Prompt\n").unwrap();

    let valid_cfg_path = tmp.path().join("fenod.toml");
    let valid_toml = format!(
        r#"[daemon]
state_db = "{dir}/state.db"
mirror_dir = "{dir}/mirrors"
worktree_dir = "{dir}/worktrees"
socket_dir = "{dir}"
control_unix_socket = "{sock}"

[providers.local_vllm]
protocol = "openai_chat"
base_url = "http://127.0.0.1:{port}/v1"
api_key_env = ""
max_concurrency = 2

[models.local_primary]
provider = "local_vllm"
model = "Qwen3-30B-A3B"
max_context_tokens = 32768
max_output_tokens = 4096

[[agents]]
id = "core-maintainer"
system_prompt_file = "{prompt}"
gate_model = "local_primary"
worker_model = "local_primary"

[agents.croft]
kind = "podman"
image = "localhost/feno-croft:latest"
network_mode = "none"

[agents.policy]
autonomous = ["fs.*", "search.*", "shell.*"]
"#,
        dir = tmp.path().display(),
        sock = sock_path.display(),
        port = provider_port,
        prompt = prompt_path.display(),
    );
    fs::write(&valid_cfg_path, valid_toml).unwrap();
    let valid_cfg_str = valid_cfg_path.to_str().unwrap();

    // 1. Human `feno doctor` against valid config + mock Unix daemon.
    let mut human_out = Vec::new();
    run_from_args(
        ["feno", "--socket", sock_str, "doctor", "--config", valid_cfg_str],
        &mut human_out,
    )
    .await
    .expect("doctor must succeed on valid config");
    let human_text = String::from_utf8(human_out).unwrap();
    assert!(human_text.contains("[OK]   config"), "got:\n{human_text}");
    assert!(human_text.contains("[OK]   providers"), "got:\n{human_text}");
    assert!(human_text.contains("[OK]   daemon"), "got:\n{human_text}");
    assert!(human_text.contains("result: PASS"), "got:\n{human_text}");

    // 2. JSON `feno --json doctor` against valid config + mock Unix daemon.
    let mut json_out = Vec::new();
    run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "--json",
            "doctor",
            "--config",
            valid_cfg_str,
        ],
        &mut json_out,
    )
    .await
    .expect("doctor --json must succeed on valid config");
    let report: DoctorReport = serde_json::from_slice(&json_out).unwrap();
    assert!(report.ok, "expected ok=true, got {report:?}");
    let find_status = |name: &str| {
        report
            .checks
            .iter()
            .find(|c| c.name == name)
            .map(|c| c.status.as_str())
    };
    assert_eq!(find_status("config"), Some("ok"));
    assert_eq!(find_status("host_tools"), Some("ok"));
    assert_eq!(find_status("providers"), Some("ok"));
    assert_eq!(find_status("daemon"), Some("ok"));

    // 3. Invalid TOML config -> returns error AND flushes structured report in both human & `--json` modes!
    let bad_cfg_path = tmp.path().join("broken.toml");
    fs::write(&bad_cfg_path, "[daemon\nthis is = not valid toml !!!\n").unwrap();
    let bad_cfg_str = bad_cfg_path.to_str().unwrap();

    let mut bad_human_out = Vec::new();
    let bad_err = run_from_args(
        ["feno", "--socket", sock_str, "doctor", "--config", bad_cfg_str],
        &mut bad_human_out,
    )
    .await
    .expect_err("doctor must return error when config check fails");
    assert!(bad_err.to_string().contains("config"));
    let bad_human_text = String::from_utf8(bad_human_out).unwrap();
    assert!(bad_human_text.contains("[FAIL] config"));
    assert!(bad_human_text.contains("result: FAIL"));

    let mut bad_json_out = Vec::new();
    let _ = run_from_args(
        [
            "feno",
            "--socket",
            sock_str,
            "--json",
            "doctor",
            "--config",
            bad_cfg_str,
        ],
        &mut bad_json_out,
    )
    .await
    .expect_err("doctor --json must return error when ok == false");
    let bad_report: DoctorReport =
        serde_json::from_slice(&bad_json_out).expect("JSON report must still be flushed on failure");
    assert!(!bad_report.ok);
    let cfg_check = bad_report
        .checks
        .iter()
        .find(|c| c.name == "config")
        .unwrap();
    assert_eq!(cfg_check.status, "fail");

    daemon_task.abort();
    provider_task.abort();
}

#[test]
fn example_fenod_toml_parses_cleanly_for_default_and_native_croft() {
    let example_path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/fenod.example.toml");
    let cfg = FenoConfig::load_from_path(&example_path)
        .expect("config/fenod.example.toml must parse and validate cleanly");
    assert_eq!(cfg.agents.len(), 1);
    assert_eq!(cfg.agents[0].croft.kind, CroftKind::Podman);
    assert_eq!(cfg.daemon.public_webhook_base_url.as_deref(), Some(""));

    // Verify full serde round-trip & re-validation of config/fenod.example.toml.
    let serialized = serde_json::to_string(&cfg).expect("serialize config/fenod.example.toml");
    let reparsed: FenoConfig =
        serde_json::from_str(&serialized).expect("reparse serialized example");
    reparsed.validate().expect("reparsed example config valid");
    assert_eq!(cfg, reparsed);

    let raw = fs::read_to_string(&example_path).unwrap();
    assert!(raw.contains("public_webhook_base_url = \"\""));
    assert!(raw.contains("routines_dir = \"~/.config/feno/routines\""));
    assert!(raw.contains("[[agents.routines]]"));
    assert!(raw.contains("[mcp_plugins.linear]"));
    assert!(raw.contains("[mcp_plugins.jira]"));
    assert!(raw.contains("[mcp_plugins.slack_chat]"));
    assert!(raw.contains("chat_platform = \"slack\""));
    assert!(raw.contains("supports_live_edits = true"));
    assert!(raw.contains("[chat]"));
    assert!(raw.contains("[chat.rbac]"));
    assert!(raw.contains("[[agents.mcp]]"));
    assert!(raw.contains("[agents.chat]"));
    assert!(raw.contains("announce_channels"));
    assert!(raw.contains("[[agents.mcp_events]]"));
    assert!(raw.contains("delivery = \"auto\""));
    assert!(raw.contains("max_replay_age_ms ="));
    assert!(raw.contains("max_run_mode = \"readonly\""));
    assert!(raw.contains("bypass_triage_gate = false"));
    assert!(raw.contains("\"mcp.linear.*\""));

    let native_raw = raw.replace("kind = \"podman\"", "kind = \"native\"");
    let native_cfg =
        FenoConfig::from_toml_str(&native_raw).expect("native croft variant must validate");
    assert_eq!(native_cfg.agents[0].croft.kind, CroftKind::Native);

    // Uncomment the WP-7/WP-8/WP-9 example lines (lines starting with `# ` that are not `# ---`
    // or `# Format:` / `# Host` prose comments) and verify the full uncommented example validates!
    let uncommented: String = raw
        .lines()
        .map(|line| {
            if let Some(rest) = line.strip_prefix("# ")
                && !rest.starts_with('#')
                && !rest.starts_with("---")
                && !rest.starts_with("Format:")
                && !rest.starts_with("Host ")
                && !rest.starts_with("\"mcp.linear")
                && !rest.starts_with("Stateless ")
                && !rest.starts_with("Strictly ")
                && !rest.starts_with("webhook_secret_env")
                && !rest.starts_with("scm_")
            {
                return rest.to_string();
            }
            line.to_string()
        })
        .collect::<Vec<_>>()
        .join("\n");
    let full_cfg = FenoConfig::from_toml_str(&uncommented)
        .expect("uncommented WP-7/WP-8/WP-9 blocks in fenod.example.toml must validate");
    assert_eq!(
        full_cfg.mcp_plugins["slack_chat"].chat_platform.as_deref(),
        Some("slack")
    );
    assert!(full_cfg.mcp_plugins["slack_chat"].supports_live_edits);
    assert_eq!(full_cfg.chat.rbac.approvers.len(), 2);
    assert_eq!(
        full_cfg.agents[0].chat.announce_channels,
        vec!["slack_chat:C06ABC123"]
    );
    assert_eq!(full_cfg.agents[0].mcp_events.len(), 1);
    assert_eq!(full_cfg.agents[0].mcp_events[0].plugin, "linear");
    assert_eq!(full_cfg.agents[0].mcp_events[0].event, "issue.labeled");
    assert_eq!(full_cfg.agents[0].routines.len(), 1);
    assert_eq!(full_cfg.agents[0].routines[0].id, "weekday-triage-digest");
}

fn write_executable_script(path: &std::path::Path, body: &str) {
    fs::write(path, body).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = fs::metadata(path).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(path, perms).unwrap();
    }
}

#[tokio::test]
async fn feno_doctor_supports_native_sandbox_downgrades_podman_and_checks_mcp_plugins() {
    let tmp = TempDir::new().unwrap();

    // Start mock Unix-socket `fenod` health server.
    let sock_path = tmp.path().join("control.sock");
    let unix_listener = UnixListener::bind(&sock_path).unwrap();
    let app = Router::new().route("/v1/health", get(mock_health));
    let daemon_task = tokio::spawn(async move {
        axum::serve(unix_listener, app).await.unwrap();
    });

    // Start local TCP listeners for the LLM provider and HTTP MCP plugin.
    let provider_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider_port = provider_listener.local_addr().unwrap().port();
    let provider_task = tokio::spawn(async move {
        loop {
            let _ = provider_listener.accept().await;
        }
    });

    let mcp_http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mcp_http_port = mcp_http_listener.local_addr().unwrap().port();
    let mcp_http_task = tokio::spawn(async move {
        loop {
            let _ = mcp_http_listener.accept().await;
        }
    });

    // Prepare an isolated PATH directory WITHOUT `podman`, containing `git`, `rg`, `bwrap`,
    // and a stdio MCP server binary (`fake-linear-mcp`), plus a separate `feno-croft` binary.
    let bin_with_bwrap = tmp.path().join("bin-with-bwrap");
    fs::create_dir_all(&bin_with_bwrap).unwrap();
    write_executable_script(
        &bin_with_bwrap.join("git"),
        "#!/bin/sh\necho 'git version 2.49.0'\n",
    );
    write_executable_script(
        &bin_with_bwrap.join("rg"),
        "#!/bin/sh\necho 'ripgrep 14.1.1'\n",
    );
    write_executable_script(
        &bin_with_bwrap.join("bwrap"),
        "#!/bin/sh\necho 'bubblewrap 0.13.1'\n",
    );
    write_executable_script(
        &bin_with_bwrap.join("fake-linear-mcp"),
        "#!/bin/sh\nexit 0\n",
    );

    let fake_croft_bin = tmp.path().join("feno-croft-custom");
    write_executable_script(&fake_croft_bin, "#!/bin/sh\nexit 0\n");

    let abs_forgejo_mcp = tmp.path().join("forgejo-mcp");
    write_executable_script(&abs_forgejo_mcp, "#!/bin/sh\nexit 0\n");

    let prompt_path = tmp.path().join("core-maintainer.md");
    fs::write(&prompt_path, "# Native + MCP Maintainer Prompt\n").unwrap();

    let cfg_path = tmp.path().join("fenod-native-mcp.toml");
    let cfg_toml = format!(
        r#"[daemon]
state_db = "{dir}/state.db"
mirror_dir = "{dir}/mirrors"
worktree_dir = "{dir}/worktrees"
socket_dir = "{dir}"
control_unix_socket = "{sock}"

[providers.local_vllm]
protocol = "openai_chat"
base_url = "http://127.0.0.1:{prov_port}/v1"
api_key_env = ""
max_concurrency = 2

[models.local_primary]
provider = "local_vllm"
model = "Qwen3-30B-A3B"
max_context_tokens = 32768
max_output_tokens = 4096

[mcp_plugins.linear]
transport = "stdio"
command = "fake-linear-mcp"
args = ["--stdio"]
env_passthrough = ["PATH"]
[mcp_plugins.linear.env_from_host]
LINEAR_API_KEY = "FENO_TEST_LINEAR_API_KEY"

[mcp_plugins.forgejo]
transport = "stdio"
command = "{forgejo_cmd}"
env_passthrough = ["PATH"]
[mcp_plugins.forgejo.env_from_host]
FORGEJO_TOKEN = "FENO_TEST_FORGEJO_TOKEN"

[mcp_plugins.jira]
transport = "http"
url = "http://127.0.0.1:{mcp_port}/mcp"
bearer_token_env = "FENO_TEST_JIRA_TOKEN"

[[agents]]
id = "core-maintainer"
system_prompt_file = "{prompt}"
gate_model = "local_primary"
worker_model = "local_primary"

[agents.croft]
kind = "native"
network_mode = "none"

[[agents.mcp]]
plugin = "linear"
readonly_tools = ["get_*", "list_*"]
expose_tools = ["get_*", "list_*", "update_issue"]
trust_readonly_annotations = false

[[agents.mcp]]
plugin = "jira"
readonly_tools = ["search_*"]

[agents.policy]
autonomous = ["fs.*", "search.*", "shell.*", "mcp.linear.get_*", "mcp.jira.search_*"]
require_approval = ["mcp.linear.update_issue"]
deny = ["mcp.linear.delete_*"]
"#,
        dir = tmp.path().display(),
        sock = sock_path.display(),
        prov_port = provider_port,
        forgejo_cmd = abs_forgejo_mcp.display(),
        mcp_port = mcp_http_port,
        prompt = prompt_path.display(),
    );
    fs::write(&cfg_path, cfg_toml).unwrap();

    let feno_bin = env!("CARGO_BIN_EXE_feno");

    // 1. All native sandbox & MCP plugin dependencies satisfied (even with `podman` absent!).
    let healthy_out = Command::new(feno_bin)
        .args([
            "--socket",
            sock_path.to_str().unwrap(),
            "--json",
            "doctor",
            "--config",
            cfg_path.to_str().unwrap(),
        ])
        .env("PATH", &bin_with_bwrap)
        .env("FENO_CROFT_BIN", &fake_croft_bin)
        .env("FENO_TEST_LINEAR_API_KEY", "lin_test_token")
        .env("FENO_TEST_FORGEJO_TOKEN", "fg_test_token")
        .env("FENO_TEST_JIRA_TOKEN", "jira_test_token")
        .output()
        .await
        .unwrap();

    assert!(
        healthy_out.status.success(),
        "expected exit 0, stderr={}, stdout={}",
        String::from_utf8_lossy(&healthy_out.stderr),
        String::from_utf8_lossy(&healthy_out.stdout),
    );
    let report: DoctorReport = serde_json::from_slice(&healthy_out.stdout).unwrap();
    assert!(report.ok, "expected ok=true, got {report:?}");

    let get_check = |name: &str| {
        report
            .checks
            .iter()
            .find(|c| c.name == name)
            .unwrap_or_else(|| panic!("missing check '{name}' in {report:?}"))
    };

    let native_chk = get_check("native_sandbox");
    assert_eq!(native_chk.status, "ok", "got {native_chk:?}");
    assert!(native_chk.detail.contains("feno-croft="));

    // Missing `podman` and container image are downgraded to `warn` when all agents use `native`.
    let podman_chk = get_check("podman");
    assert_eq!(podman_chk.status, "warn", "got {podman_chk:?}");
    assert!(
        podman_chk
            .detail
            .contains("optional: all configured agents use croft.kind = \"native\""),
        "got {podman_chk:?}"
    );

    let img_chk = get_check("croft_image");
    assert_eq!(img_chk.status, "warn", "got {img_chk:?}");
    assert!(
        img_chk
            .detail
            .contains("optional: all configured agents use croft.kind = \"native\""),
        "got {img_chk:?}"
    );

    let mcp_chk = get_check("mcp_plugins");
    assert_eq!(mcp_chk.status, "ok", "got {mcp_chk:?}");
    assert!(mcp_chk.detail.contains("linear (stdio)"));
    assert!(mcp_chk.detail.contains("forgejo (stdio)"));
    assert!(mcp_chk.detail.contains("jira (http)"));
    assert!(mcp_chk.detail.contains("reachable"));

    // 2. Missing MCP plugin env vars -> `mcp_plugins` downgrades to `warn` (without failing overall doctor).
    let warn_out = Command::new(feno_bin)
        .args([
            "--socket",
            sock_path.to_str().unwrap(),
            "--json",
            "doctor",
            "--config",
            cfg_path.to_str().unwrap(),
        ])
        .env("PATH", &bin_with_bwrap)
        .env("FENO_CROFT_BIN", &fake_croft_bin)
        .env_remove("FENO_TEST_LINEAR_API_KEY")
        .env_remove("FENO_TEST_JIRA_TOKEN")
        .env("FENO_TEST_FORGEJO_TOKEN", "fg_test_token")
        .output()
        .await
        .unwrap();

    assert!(warn_out.status.success());
    let warn_report: DoctorReport = serde_json::from_slice(&warn_out.stdout).unwrap();
    assert!(warn_report.ok);
    let warn_mcp = warn_report
        .checks
        .iter()
        .find(|c| c.name == "mcp_plugins")
        .unwrap();
    assert_eq!(warn_mcp.status, "warn", "got {warn_mcp:?}");
    assert!(warn_mcp.detail.contains("FENO_TEST_LINEAR_API_KEY missing"));
    assert!(warn_mcp.detail.contains("FENO_TEST_JIRA_TOKEN missing"));

    // 3. On Linux, when an agent uses `croft.kind = "native"` and `bwrap` is missing, `native_sandbox` fails.
    #[cfg(not(target_os = "macos"))]
    {
        let bin_without_bwrap = tmp.path().join("bin-without-bwrap");
        fs::create_dir_all(&bin_without_bwrap).unwrap();
        write_executable_script(
            &bin_without_bwrap.join("git"),
            "#!/bin/sh\necho 'git version 2.49.0'\n",
        );
        write_executable_script(
            &bin_without_bwrap.join("rg"),
            "#!/bin/sh\necho 'ripgrep 14.1.1'\n",
        );

        let fail_out = Command::new(feno_bin)
            .args([
                "--socket",
                sock_path.to_str().unwrap(),
                "--json",
                "doctor",
                "--config",
                cfg_path.to_str().unwrap(),
            ])
            .env("PATH", &bin_without_bwrap)
            .env("FENO_CROFT_BIN", &fake_croft_bin)
            .output()
            .await
            .unwrap();

        assert!(
            !fail_out.status.success(),
            "doctor must exit non-zero when required bwrap is missing"
        );
        let fail_report: DoctorReport = serde_json::from_slice(&fail_out.stdout).unwrap();
        assert!(!fail_report.ok);
        let fail_native = fail_report
            .checks
            .iter()
            .find(|c| c.name == "native_sandbox")
            .unwrap();
        assert_eq!(fail_native.status, "fail", "got {fail_native:?}");
    }

    daemon_task.abort();
    provider_task.abort();
    mcp_http_task.abort();
}

#[tokio::test]
async fn feno_doctor_reports_chat_channels_rbac_warning_and_mcp_event_sources() {
    let tmp = TempDir::new().unwrap();

    // Start mock Unix-socket `fenod` health server and local TCP provider listener.
    let sock_path = tmp.path().join("control.sock");
    let unix_listener = UnixListener::bind(&sock_path).unwrap();
    let app = Router::new().route("/v1/health", get(mock_health));
    let daemon_task = tokio::spawn(async move {
        axum::serve(unix_listener, app).await.unwrap();
    });

    let provider_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider_port = provider_listener.local_addr().unwrap().port();
    let provider_task = tokio::spawn(async move {
        loop {
            let _ = provider_listener.accept().await;
        }
    });

    let bin_dir = tmp.path().join("bin");
    fs::create_dir_all(&bin_dir).unwrap();
    write_executable_script(
        &bin_dir.join("git"),
        "#!/bin/sh\necho 'git version 2.49.0'\n",
    );
    write_executable_script(
        &bin_dir.join("rg"),
        "#!/bin/sh\necho 'ripgrep 14.1.1'\n",
    );
    write_executable_script(
        &bin_dir.join("bwrap"),
        "#!/bin/sh\necho 'bubblewrap 0.13.1'\n",
    );
    let fake_croft_bin = tmp.path().join("feno-croft");
    write_executable_script(&fake_croft_bin, "#!/bin/sh\nexit 0\n");

    let fake_slack_mcp = tmp.path().join("fake-slack-mcp");
    write_executable_script(&fake_slack_mcp, "#!/bin/sh\nexit 0\n");
    let fake_whatsapp_mcp = tmp.path().join("fake-whatsapp-mcp");
    write_executable_script(&fake_whatsapp_mcp, "#!/bin/sh\nexit 0\n");
    let fake_github_mcp = tmp.path().join("fake-github-mcp");
    write_executable_script(&fake_github_mcp, "#!/bin/sh\nexit 0\n");

    let prompt_path = tmp.path().join("core-maintainer.md");
    fs::write(&prompt_path, "# ChatOps + MCP Events Prompt\n").unwrap();

    // 1. Empty `[chat.rbac].approvers` + NAT-first MCP events (`public_webhook_base_url = ""`) ->
    //    `mcp_plugins` displays `chat=slack`, `chat=whatsapp`, warns about empty `[chat.rbac] approvers`,
    //    and summarizes 2 additive MCP event subscriptions in NAT-first push/poll mode.
    let warn_cfg_path = tmp.path().join("fenod-chat-warn.toml");
    let make_toml = |pub_url: &str, approvers_toml: &str| {
        format!(
            r#"[daemon]
state_db = "{dir}/state.db"
mirror_dir = "{dir}/mirrors"
worktree_dir = "{dir}/worktrees"
socket_dir = "{dir}"
control_unix_socket = "{sock}"
public_webhook_base_url = "{pub_url}"

[providers.local_vllm]
protocol = "openai_chat"
base_url = "http://127.0.0.1:{prov_port}/v1"
api_key_env = ""
max_concurrency = 2

[models.local_primary]
provider = "local_vllm"
model = "Qwen3-30B-A3B"
max_context_tokens = 32768
max_output_tokens = 4096

[mcp_plugins.slack_chat]
transport = "stdio"
command = "{slack_cmd}"
chat_platform = "slack"
supports_live_edits = true

[mcp_plugins.whatsapp_chat]
transport = "stdio"
command = "{wa_cmd}"
chat_platform = "whatsapp"
supports_live_edits = false

[mcp_plugins.github]
transport = "stdio"
command = "{gh_cmd}"

[chat]
status_edit_interval_ms = 3000
diff_preview_max_chars = 1800

[chat.rbac]
approvers = {approvers_toml}
steerers = ["slack:U051TEAMMATE"]
viewers = ["*"]

[[agents]]
id = "core-maintainer"
system_prompt_file = "{prompt}"
gate_model = "local_primary"
worker_model = "local_primary"

[agents.croft]
kind = "native"
network_mode = "none"

[agents.chat]
announce_channels = ["slack_chat:C06ABC123"]
mention_approvers_on_gate = true

[[agents.mcp_events]]
plugin = "github"
event = "issue.labeled"
arguments = {{ owner = "org", repo = "core-repo", label = "feno-investigate" }}
delivery = "auto"
max_replay_age_ms = 600000
max_run_mode = "readonly"
bypass_triage_gate = false

[[agents.mcp_events]]
plugin = "github"
event = "workflow_run.completed"
arguments = {{ owner = "org", repo = "core-repo" }}
delivery = "poll"
max_replay_age_ms = 300000
max_run_mode = "readonly"
bypass_triage_gate = false

[agents.policy]
autonomous = ["fs.*", "search.*", "shell.*"]
"#,
            dir = tmp.path().display(),
            sock = sock_path.display(),
            prov_port = provider_port,
            slack_cmd = fake_slack_mcp.display(),
            wa_cmd = fake_whatsapp_mcp.display(),
            gh_cmd = fake_github_mcp.display(),
            prompt = prompt_path.display(),
        )
    };

    fs::write(&warn_cfg_path, make_toml("", "[]")).unwrap();
    let feno_bin = env!("CARGO_BIN_EXE_feno");

    let warn_out = Command::new(feno_bin)
        .args([
            "--socket",
            sock_path.to_str().unwrap(),
            "--json",
            "doctor",
            "--config",
            warn_cfg_path.to_str().unwrap(),
        ])
        .env("PATH", &bin_dir)
        .env("FENO_CROFT_BIN", &fake_croft_bin)
        .output()
        .await
        .unwrap();
    assert!(
        warn_out.status.success(),
        "doctor should pass with warning when [chat.rbac].approvers is empty: stderr={}, stdout={}",
        String::from_utf8_lossy(&warn_out.stderr),
        String::from_utf8_lossy(&warn_out.stdout),
    );

    let warn_report: DoctorReport = serde_json::from_slice(&warn_out.stdout).unwrap();
    assert!(warn_report.ok);
    let warn_mcp = warn_report
        .checks
        .iter()
        .find(|c| c.name == "mcp_plugins")
        .unwrap();
    assert_eq!(warn_mcp.status, "warn", "got {warn_mcp:?}");
    assert!(warn_mcp.detail.contains("chat=slack"), "got {warn_mcp:?}");
    assert!(
        warn_mcp.detail.contains("live_edits=true"),
        "got {warn_mcp:?}"
    );
    assert!(
        warn_mcp.detail.contains("chat=whatsapp"),
        "got {warn_mcp:?}"
    );
    assert!(
        warn_mcp.detail.contains("live_edits=false"),
        "got {warn_mcp:?}"
    );
    assert!(
        warn_mcp.detail.contains("[chat.rbac] approvers is empty"),
        "got {warn_mcp:?}"
    );
    assert!(
        warn_mcp
            .detail
            .contains("mcp_events=2 subscription(s) (NAT-first push/poll mode)"),
        "got {warn_mcp:?}"
    );

    // 2. Populated `[chat.rbac].approvers` + `public_webhook_base_url` configured ->
    //    `mcp_plugins` transitions to `ok` and reports both RBAC approver count and public webhook URL.
    let ok_cfg_path = tmp.path().join("fenod-chat-ok.toml");
    fs::write(
        &ok_cfg_path,
        make_toml(
            "https://feno.tailnet.ts.net",
            r#"["slack:U049XYZ123", "whatsapp:+16035550199"]"#,
        ),
    )
    .unwrap();

    let ok_out = Command::new(feno_bin)
        .args([
            "--socket",
            sock_path.to_str().unwrap(),
            "--json",
            "doctor",
            "--config",
            ok_cfg_path.to_str().unwrap(),
        ])
        .env("PATH", &bin_dir)
        .env("FENO_CROFT_BIN", &fake_croft_bin)
        .output()
        .await
        .unwrap();
    assert!(
        ok_out.status.success(),
        "doctor should succeed cleanly when [chat.rbac].approvers is populated: stderr={}, stdout={}",
        String::from_utf8_lossy(&ok_out.stderr),
        String::from_utf8_lossy(&ok_out.stdout),
    );

    let ok_report: DoctorReport = serde_json::from_slice(&ok_out.stdout).unwrap();
    assert!(ok_report.ok);
    let ok_mcp = ok_report
        .checks
        .iter()
        .find(|c| c.name == "mcp_plugins")
        .unwrap();
    assert_eq!(ok_mcp.status, "ok", "got {ok_mcp:?}");
    assert!(
        ok_mcp
            .detail
            .contains("chat_rbac(2 approver(s), 1 announce_channel(s))"),
        "got {ok_mcp:?}"
    );
    assert!(
        ok_mcp.detail.contains(
            "mcp_events=2 subscription(s) (public_webhook_base_url=https://feno.tailnet.ts.net enabled)"
        ),
        "got {ok_mcp:?}"
    );

    daemon_task.abort();
    provider_task.abort();
}
