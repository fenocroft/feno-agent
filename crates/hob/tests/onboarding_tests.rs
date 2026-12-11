use axum::{Json, Router, routing::get};
use hob::{DoctorReport, InitReport, run_from_args};
use hob_protocol::{HealthResponse, HobConfig};
use std::fs;
use tempfile::TempDir;
use tokio::net::{TcpListener, UnixListener};

async fn mock_health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".into(),
        uptime_ms: 42_000,
        wal_ok: true,
        active_primary_hearths: 1,
        active_ephemeral_hearths: 0,
        running_runs: 0,
        agents: vec!["core-maintainer".into()],
    })
}

#[tokio::test]
async fn hob_init_creates_valid_scaffold_respects_idempotency_and_force() {
    let tmp = TempDir::new().unwrap();
    let cfg_dir = tmp.path().join("config-hob");
    let sys_dir = tmp.path().join("systemd-user");
    let cfg_dir_str = cfg_dir.to_str().unwrap();
    let sys_dir_str = sys_dir.to_str().unwrap();

    // 1. Initial `hob init --json` scaffolds all 3 files cleanly.
    let mut out = Vec::new();
    run_from_args(
        [
            "hob",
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

    let toml_path = cfg_dir.join("hobd.toml");
    let prompt_path = cfg_dir.join("prompts").join("core-maintainer.md");
    let service_path = sys_dir.join("hobd.service");

    assert!(toml_path.exists());
    assert!(prompt_path.exists());
    assert!(service_path.exists());

    // Validate generated hobd.toml via HobConfig::load_from_path.
    let parsed_cfg = HobConfig::load_from_path(&toml_path).expect("scaffolded hobd.toml must validate");
    assert_eq!(parsed_cfg.agents.len(), 1);
    assert_eq!(
        parsed_cfg.agents[0].system_prompt_file,
        prompt_path.to_string_lossy()
    );

    let prompt_contents = fs::read_to_string(&prompt_path).unwrap();
    assert!(prompt_contents.contains("House-Rule Approvals"));
    assert!(prompt_contents.contains("Verification Expectations"));

    let service_contents = fs::read_to_string(&service_path).unwrap();
    assert!(service_contents.contains(&format!("--config {}", toml_path.display())));

    // 2. Mutate hobd.toml and re-run without `--force` -> all 3 files skipped & mutation preserved.
    let custom_marker = "\n# custom-operator-comment\n";
    let mut modified_toml = fs::read_to_string(&toml_path).unwrap();
    modified_toml.push_str(custom_marker);
    fs::write(&toml_path, &modified_toml).unwrap();

    let mut human_skip_out = Vec::new();
    run_from_args(
        [
            "hob",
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
            "hob",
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
            "hob",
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
    assert!(!no_sys_unit.join("hobd.service").exists());
}

#[tokio::test]
async fn hob_doctor_succeeds_against_valid_config_and_mock_daemon_and_fails_on_invalid_toml() {
    let tmp = TempDir::new().unwrap();

    // Start a mock Unix-socket `hobd` health server.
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

    // Create a valid temp prompt and `hobd.toml`.
    let prompt_path = tmp.path().join("core-maintainer.md");
    fs::write(&prompt_path, "# Test Maintainer Prompt\n").unwrap();

    let valid_cfg_path = tmp.path().join("hobd.toml");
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

[agents.hearth]
kind = "podman"
image = "localhost/hob-hearth:latest"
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

    // 1. Human `hob doctor` against valid config + mock Unix daemon.
    let mut human_out = Vec::new();
    run_from_args(
        ["hob", "--socket", sock_str, "doctor", "--config", valid_cfg_str],
        &mut human_out,
    )
    .await
    .expect("doctor must succeed on valid config");
    let human_text = String::from_utf8(human_out).unwrap();
    assert!(human_text.contains("[OK]   config"), "got:\n{human_text}");
    assert!(human_text.contains("[OK]   providers"), "got:\n{human_text}");
    assert!(human_text.contains("[OK]   daemon"), "got:\n{human_text}");
    assert!(human_text.contains("result: PASS"), "got:\n{human_text}");

    // 2. JSON `hob --json doctor` against valid config + mock Unix daemon.
    let mut json_out = Vec::new();
    run_from_args(
        [
            "hob",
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
        ["hob", "--socket", sock_str, "doctor", "--config", bad_cfg_str],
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
            "hob",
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
