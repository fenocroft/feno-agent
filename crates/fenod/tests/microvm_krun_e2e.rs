use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::{Command as StdCommand, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;
use tokio::process::Command;
use wiremock::{
    Mock, MockServer, Request as WireRequest, Respond, ResponseTemplate,
    matchers::{method, path},
};

struct MicrovmCleanupGuard {
    prefix: String,
}

impl Drop for MicrovmCleanupGuard {
    fn drop(&mut self) {
        if let Ok(out) = StdCommand::new("podman")
            .args(["ps", "-a", "--format", "{{.Names}}"])
            .output()
        {
            let names = String::from_utf8_lossy(&out.stdout);
            for name in names.lines().map(str::trim).filter(|n| n.starts_with(&self.prefix)) {
                let _ = StdCommand::new("podman")
                    .args(["rm", "-f", "-t", "0", name])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
            }
        }
    }
}

fn podman_image_available(image: &str) -> bool {
    StdCommand::new("podman")
        .args(["image", "exists", image])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn feno_cli_binary() -> Result<PathBuf> {
    let fenod_bin = PathBuf::from(env!("CARGO_BIN_EXE_fenod"));
    let target_dir = fenod_bin
        .parent()
        .context("CARGO_BIN_EXE_fenod missing parent dir")?;
    let feno_bin = target_dir.join("feno");
    if feno_bin.exists() {
        return Ok(feno_bin);
    }

    let status = StdCommand::new(env!("CARGO"))
        .args(["build", "-p", "feno", "--bin", "feno"])
        .status()
        .context("failed building feno CLI binary")?;
    anyhow::ensure!(status.success(), "cargo build -p feno failed");
    anyhow::ensure!(
        feno_bin.exists(),
        "feno binary missing at {}",
        feno_bin.display()
    );
    Ok(feno_bin)
}

async fn run_git(cwd: Option<&Path>, args: &[&str]) -> Result<String> {
    let mut cmd = Command::new("git");
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    let out = cmd
        .args(args)
        .output()
        .await
        .with_context(|| format!("failed running git {args:?}"))?;
    anyhow::ensure!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

async fn run_feno_cli(feno_bin: &Path, sock: &Path, args: &[&str]) -> Result<String> {
    let out = Command::new(feno_bin)
        .arg("--socket")
        .arg(sock)
        .args(args)
        .output()
        .await
        .with_context(|| format!("failed invoking feno {args:?}"))?;
    anyhow::ensure!(
        out.status.success(),
        "feno {:?} exited with {}: stdout={} stderr={}",
        args,
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(String::from_utf8_lossy(&out.stdout).to_string())
}

fn find_tool_result_content(messages: &[Value], tool_call_id: &str) -> Option<String> {
    for msg in messages {
        if msg["role"].as_str() == Some("tool")
            && msg["tool_call_id"].as_str() == Some(tool_call_id)
        {
            if let Some(s) = msg["content"].as_str() {
                return Some(s.to_string());
            }
            return Some(msg["content"].to_string());
        }
    }
    None
}

struct ScriptedMicrovmOpenAiResponder {
    readonly_step: AtomicUsize,
    mutating_step: AtomicUsize,
    readonly_tool_names: Arc<Mutex<Vec<String>>>,
    seen_readonly_messages: Arc<Mutex<Vec<Vec<Value>>>>,
    seen_mutating_messages: Arc<Mutex<Vec<Vec<Value>>>>,
}

impl Respond for ScriptedMicrovmOpenAiResponder {
    fn respond(&self, request: &WireRequest) -> ResponseTemplate {
        let body: Value =
            serde_json::from_slice(&request.body).expect("valid OpenAI request JSON");
        let messages = body["messages"].as_array().cloned().unwrap_or_default();
        let user_blob = serde_json::to_string(&messages).unwrap_or_default();

        let is_readonly = user_blob.contains("Verify readonly KVM MicroVM isolation");
        if is_readonly {
            if let Some(tools) = body["tools"].as_array() {
                let names: Vec<String> = tools
                    .iter()
                    .filter_map(|t| t["function"]["name"].as_str().map(String::from))
                    .collect();
                *self.readonly_tool_names.lock().unwrap() = names;
            }
            self.seen_readonly_messages
                .lock()
                .unwrap()
                .push(messages);

            let step = self.readonly_step.fetch_add(1, Ordering::SeqCst);
            let msg = match step {
                0 => json!({
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "id": "ro_call_uname",
                            "type": "function",
                            "function": {
                                "name": "shell.exec",
                                "arguments": serde_json::to_string(&json!({
                                    "command": "uname -r && (touch /workspace/ro_escape 2>&1 || true)"
                                })).unwrap()
                            }
                        },
                        {
                            "id": "ro_call_outline",
                            "type": "function",
                            "function": {
                                "name": "search.file_outline",
                                "arguments": "{\"path\":\"src/lib.rs\"}"
                            }
                        }
                    ]
                }),
                _ => json!({
                    "role": "assistant",
                    "content": "Readonly KVM MicroVM verification complete."
                }),
            };
            let finish = if step == 0 { "tool_calls" } else { "stop" };
            return ResponseTemplate::new(200).set_body_json(json!({
                "id": format!("chatcmpl-mvm-ro-{step}"),
                "choices": [{ "index": 0, "message": msg, "finish_reason": finish }],
                "usage": {
                    "prompt_tokens": 512,
                    "prompt_tokens_details": { "cached_tokens": 384 },
                    "completion_tokens": 48
                }
            }));
        }

        // Mutating MicroVM flow
        self.seen_mutating_messages
            .lock()
            .unwrap()
            .push(messages);
        let step = self.mutating_step.fetch_add(1, Ordering::SeqCst);
        let shell_script = concat!(
            "set -euo pipefail\n",
            "test -z \"${OPENAI_API_KEY:-}\"\n",
            "exec 3<>/dev/tcp/127.0.0.1/8118\n",
            "printf 'CONNECT evil.invalid:443 HTTP/1.1\\r\\nHost: evil.invalid:443\\r\\n\\r\\n' >&3\n",
            "IFS= read -r proxy_status <&3\n",
            "exec 3<&-\n",
            "exec 3>&-\n",
            "echo \"PROXY_RESPONSE=$proxy_status\"\n",
            "case \"$proxy_status\" in\n",
            "  *\"403 Forbidden\"*) ;;\n",
            "  *) echo \"unexpected proxy response: $proxy_status\" >&2; exit 1 ;;\n",
            "esac\n",
            "git checkout -B feat/microvm\n",
            "git config user.email feno@example.local\n",
            "git config user.name Feno\n",
            "git add microvm.txt\n",
            "git commit -m \"From KVM MicroVM\""
        );

        let (msg, finish) = match step {
            0 => (
                json!({
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "id": "mut_call_patch",
                            "type": "function",
                            "function": {
                                "name": "fs.apply_patch",
                                "arguments": serde_json::to_string(&json!({
                                    "path": "microvm.txt",
                                    "old_string": "",
                                    "new_string": "Hello from KVM MicroVM\n"
                                })).unwrap()
                            }
                        },
                        {
                            "id": "mut_call_shell",
                            "type": "function",
                            "function": {
                                "name": "shell.exec",
                                "arguments": serde_json::to_string(&json!({
                                    "command": shell_script
                                })).unwrap()
                            }
                        }
                    ]
                }),
                "tool_calls",
            ),
            1 => (
                json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "id": "mut_call_push",
                        "type": "function",
                        "function": {
                            "name": "git.remote.push_branch",
                            "arguments": "{\"branch\":\"feat/microvm\"}"
                        }
                    }]
                }),
                "tool_calls",
            ),
            _ => (
                json!({
                    "role": "assistant",
                    "content": "Pushed branch feat/microvm from KVM MicroVM!"
                }),
                "stop",
            ),
        };

        ResponseTemplate::new(200).set_body_json(json!({
            "id": format!("chatcmpl-mvm-mut-{step}"),
            "choices": [{ "index": 0, "message": msg, "finish_reason": finish }],
            "usage": {
                "prompt_tokens": 1024,
                "prompt_tokens_details": { "cached_tokens": 768 },
                "completion_tokens": 64
            }
        }))
    }
}

#[tokio::test]
async fn live_kvm_microvm_krun_croft_end_to_end() -> Result<()> {
    assert!(
        podman_image_available("localhost/feno-croft:latest"),
        "localhost/feno-croft:latest must be built before running KVM MicroVM E2E"
    );

    let host_uname_out = Command::new("uname")
        .arg("-r")
        .output()
        .await
        .context("failed running host uname -r")?;
    assert!(host_uname_out.status.success());
    let host_uname = String::from_utf8_lossy(&host_uname_out.stdout)
        .trim()
        .to_string();

    let feno_bin = feno_cli_binary()?;
    let fenod_bin = PathBuf::from(env!("CARGO_BIN_EXE_fenod"));

    std::fs::create_dir_all("/tmp/opencode")?;
    let temp = TempDir::new_in("/tmp/opencode")?;
    let root = temp.path();

    let agent_id = format!("mvm-{}", std::process::id());
    let container_prefix = format!("feno-{agent_id}");
    let _cleanup = MicrovmCleanupGuard {
        prefix: container_prefix.clone(),
    };

    // 1. Seed a real bare `origin.git` repository.
    let origin_dir = root.join("origin.git");
    let seed_dir = root.join("seed");
    std::fs::create_dir_all(seed_dir.join("src"))?;
    run_git(
        None,
        &[
            "init",
            "--bare",
            "--initial-branch=main",
            origin_dir.to_str().unwrap(),
        ],
    )
    .await?;
    run_git(
        None,
        &["init", "--initial-branch=main", seed_dir.to_str().unwrap()],
    )
    .await?;
    run_git(Some(&seed_dir), &["config", "user.email", "dev@example.local"]).await?;
    run_git(Some(&seed_dir), &["config", "user.name", "Developer"]).await?;
    std::fs::write(
        seed_dir.join("README.md"),
        "# MicroVM Repo\n\nHardware-isolated libkrun verification repository.\n",
    )?;
    std::fs::write(
        seed_dir.join("src/lib.rs"),
        "pub struct MicrovmCroft {\n    pub vcpus: usize,\n}\n\npub fn ignite_microvm(h: &mut MicrovmCroft) {\n    h.vcpus += 1;\n}\n",
    )?;
    run_git(Some(&seed_dir), &["add", "."]).await?;
    run_git(Some(&seed_dir), &["commit", "-m", "initial seed"]).await?;
    run_git(
        Some(&seed_dir),
        &["remote", "add", "origin", origin_dir.to_str().unwrap()],
    )
    .await?;
    run_git(Some(&seed_dir), &["push", "origin", "main"]).await?;

    // 2. Start wiremock OpenAI-compatible inference endpoint.
    let llm_server = MockServer::start().await;
    let readonly_tool_names = Arc::new(Mutex::new(Vec::new()));
    let seen_readonly_messages = Arc::new(Mutex::new(Vec::new()));
    let seen_mutating_messages = Arc::new(Mutex::new(Vec::new()));
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ScriptedMicrovmOpenAiResponder {
            readonly_step: AtomicUsize::new(0),
            mutating_step: AtomicUsize::new(0),
            readonly_tool_names: Arc::clone(&readonly_tool_names),
            seen_readonly_messages: Arc::clone(&seen_readonly_messages),
            seen_mutating_messages: Arc::clone(&seen_mutating_messages),
        })
        .mount(&llm_server)
        .await;

    // 3. Write prompt + fenod.toml with `croft.kind = "microvm"` and `network_mode = "allowlist"`.
    let prompt_file = root.join("prompt.md");
    std::fs::write(
        &prompt_file,
        "You are Feno running inside a hardware-isolated KVM MicroVM.",
    )?;

    let state_db = root.join("state/state.db");
    let mirror_dir = root.join("mirrors");
    let worktree_dir = root.join("worktrees");
    let socket_dir = root.join("sock");
    let control_sock = socket_dir.join("control.sock");
    let config_path = root.join("fenod.toml");

    let config_toml = format!(
        r#"[daemon]
state_db = "{state_db}"
mirror_dir = "{mirror_dir}"
worktree_dir = "{worktree_dir}"
socket_dir = "{socket_dir}"
control_unix_socket = "{control_sock}"

[providers.local_vllm]
protocol = "openai_chat"
base_url = "{base_url}/v1"
api_key_env = ""
max_concurrency = 2

[models.local_primary]
provider = "local_vllm"
model = "Qwen3-30B-A3B"
max_context_tokens = 32768
max_output_tokens = 2048
temperature = 0.0
compaction_trigger_ratio = 0.75

[[agents]]
id = "{agent_id}"
system_prompt_file = "{prompt_file}"
gate_model = "local_primary"
worker_model = "local_primary"
heartbeat_interval = "10m"
max_steps_per_wake = 15
lease_ms = 60000

[agents.croft]
kind = "microvm"
image = "localhost/feno-croft:latest"
cpus = 2
memory_mb = 1024
max_ephemeral_workers = 2
network_mode = "allowlist"
allowed_domains = ["crates.io"]

[[agents.repos]]
id = "core-repo"
remote = "{origin}"
poll_interval = "10m"
watch_branches = ["main"]
repomap_token_budget = 2048
docs_globs = ["README.md"]

[agents.policy]
autonomous = ["fs.*", "search.*", "shell.*", "git.history", "memory.*"]
require_approval = ["git.remote.push_branch", "scm.open_pull_request"]
deny = ["git.remote.force_push"]
approval_ttl_ms = 86400000
notify_webhooks = []
"#,
        state_db = state_db.display(),
        mirror_dir = mirror_dir.display(),
        worktree_dir = worktree_dir.display(),
        socket_dir = socket_dir.display(),
        control_sock = control_sock.display(),
        base_url = llm_server.uri(),
        agent_id = agent_id,
        prompt_file = prompt_file.display(),
        origin = origin_dir.display(),
    );
    std::fs::write(&config_path, config_toml)?;

    // 4. Spawn real `fenod` with a sensitive OPENAI_API_KEY in host environment to prove zero secret leakage.
    let mut fenod_child = Command::new(&fenod_bin)
        .arg("--config")
        .arg(&config_path)
        .env("OPENAI_API_KEY", "sk-host-secret-must-never-leak-into-microvm")
        .env("RUST_LOG", "fenod=info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("failed spawning fenod binary")?;

    let mut ready = false;
    for _ in 0..80 {
        if control_sock.exists()
            && let Ok(status_json) =
                run_feno_cli(&feno_bin, &control_sock, &["--json", "status"]).await
        {
            let v: Value = serde_json::from_str(&status_json)?;
            if v["wal_ok"] == json!(true) {
                ready = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ready, "fenod failed to become healthy on control.sock");

    // Step 1: Verify `feno doctor --config <fenod.toml>` passes `microvm_krun` `[OK]`.
    let doctor_text = run_feno_cli(
        &feno_bin,
        &control_sock,
        &["doctor", "--config", config_path.to_str().unwrap()],
    )
    .await?;
    assert!(
        doctor_text
            .lines()
            .any(|line| line.contains("[OK]") && line.contains("microvm_krun")),
        "expected microvm_krun [OK] in feno doctor output:\n{doctor_text}"
    );

    // Step 2: Trigger a `readonly` KVM MicroVM run.
    let ro_trigger_raw = run_feno_cli(
        &feno_bin,
        &control_sock,
        &[
            "--json",
            "trigger",
            &agent_id,
            "--mode",
            "readonly",
            "Verify readonly KVM MicroVM isolation",
        ],
    )
    .await?;
    let ro_trigger: Value = serde_json::from_str(&ro_trigger_raw)?;
    let ro_run_id = ro_trigger["run_id"]
        .as_str()
        .context("missing readonly run_id")?
        .to_string();

    let ro_logs = tokio::time::timeout(
        Duration::from_secs(60),
        run_feno_cli(&feno_bin, &control_sock, &["logs", "-f", &ro_run_id]),
    )
    .await
    .context("timed out waiting for readonly MicroVM run")??;
    assert!(
        ro_logs.contains("MicrovmCroft") && ro_logs.contains("COMPLETED"),
        "unexpected readonly MicroVM logs:\n{ro_logs}"
    );

    // Verify mutating tools were stripped from readonly tool list.
    {
        let ro_tools = readonly_tool_names.lock().unwrap().clone();
        assert!(ro_tools.contains(&"shell__exec".to_string()));
        assert!(ro_tools.contains(&"search__file_outline".to_string()));
        assert!(!ro_tools.contains(&"fs__apply_patch".to_string()));
        assert!(!ro_tools.contains(&"git__remote__push_branch".to_string()));
        assert!(!ro_tools.contains(&"scm__open_pull_request".to_string()));
    }

    // Verify separate guest kernel (`uname -r` != host `uname -r`) and `Read-only file system` on `/workspace`.
    {
        let ro_turns = seen_readonly_messages.lock().unwrap();
        let final_ro_messages = ro_turns
            .last()
            .context("missing second readonly LLM turn")?;
        let uname_output = find_tool_result_content(final_ro_messages, "ro_call_uname")
            .context("missing ro_call_uname tool result")?;
        let guest_uname = uname_output
            .lines()
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        assert!(
            !guest_uname.is_empty(),
            "guest uname -r was empty in output: {uname_output}"
        );
        assert_ne!(
            guest_uname, host_uname,
            "guest MicroVM kernel ({guest_uname}) must differ from host kernel ({host_uname})"
        );
        assert!(
            uname_output.contains("Read-only file system"),
            "expected EROFS ('Read-only file system') touching /workspace/ro_escape, got:\n{uname_output}"
        );

        let outline_output = find_tool_result_content(final_ro_messages, "ro_call_outline")
            .context("missing ro_call_outline tool result")?;
        assert!(
            outline_output.contains("MicrovmCroft") && outline_output.contains("ignite_microvm"),
            "unexpected search.file_outline output:\n{outline_output}"
        );
    }

    // Step 3: Trigger a `mutating` KVM MicroVM run.
    let mut_trigger_raw = run_feno_cli(
        &feno_bin,
        &control_sock,
        &[
            "--json",
            "trigger",
            &agent_id,
            "--mode",
            "mutating",
            "Write microvm.txt, test allowlist proxy, and push feat/microvm",
        ],
    )
    .await?;
    let mut_trigger: Value = serde_json::from_str(&mut_trigger_raw)?;
    let mut_run_id = mut_trigger["run_id"]
        .as_str()
        .context("missing mutating run_id")?
        .to_string();

    let feno_bin_clone = feno_bin.clone();
    let sock_clone = control_sock.clone();
    let run_clone = mut_run_id.clone();
    let logs_task = tokio::spawn(async move {
        run_feno_cli(&feno_bin_clone, &sock_clone, &["logs", "-f", &run_clone]).await
    });

    // Wait until the run parks in WAITING_APPROVAL on `git.remote.push_branch` with unified diff_preview.
    let mut approval_id = None;
    for _ in 0..160 {
        let app_raw = run_feno_cli(&feno_bin, &control_sock, &["--json", "approvals"]).await?;
        let app_val: Value = serde_json::from_str(&app_raw)?;
        if let Some(arr) = app_val["approvals"].as_array()
            && let Some(first) = arr.iter().find(|a| a["run_id"] == json!(mut_run_id))
        {
            assert_eq!(first["tool_name"], json!("git.remote.push_branch"));
            let diff_preview = first["diff_preview"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            assert!(
                diff_preview.contains("+Hello from KVM MicroVM"),
                "expected unified diff_preview containing '+Hello from KVM MicroVM', got:\n{diff_preview}"
            );
            approval_id = first["id"].as_str().map(String::from);
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let approval_id = approval_id.context("mutating MicroVM run never parked for approval")?;

    // Verify `mut_call_shell` observed `403 Forbidden` across `guest :8118 -> TSI 127.0.0.1:15051 -> netns bridge -> host proxy.sock`.
    {
        let mut_turns = seen_mutating_messages.lock().unwrap();
        let step1_messages = mut_turns
            .get(1)
            .context("missing mutating step 1 messages")?;
        let shell_res = find_tool_result_content(step1_messages, "mut_call_shell")
            .context("missing mut_call_shell tool result")?;
        assert!(
            shell_res.contains("PROXY_RESPONSE=HTTP/1.1 403 Forbidden"),
            "expected 403 Forbidden from ConnectAllowlistProxy across TSI + netns bridge, got:\n{shell_res}"
        );
    }

    // Approve via `feno approve` and verify push completes.
    run_feno_cli(
        &feno_bin,
        &control_sock,
        &[
            "approve",
            &approval_id,
            "--note",
            "Approved KVM MicroVM push",
        ],
    )
    .await?;

    let live_logs = tokio::time::timeout(Duration::from_secs(60), logs_task)
        .await
        .context("timed out waiting for mutating MicroVM feno logs -f completion")??
        .context("feno logs -f returned error")?;
    assert!(
        live_logs.contains("fs.apply_patch")
            && live_logs.contains("git.remote.push_branch")
            && live_logs.contains("COMPLETED"),
        "unexpected mutating MicroVM live logs:\n{live_logs}"
    );

    // Verify `feat/microvm:microvm.txt` landed in bare `origin.git` on the host.
    let pushed_blob = run_git(Some(&origin_dir), &["show", "feat/microvm:microvm.txt"]).await?;
    assert_eq!(pushed_blob, "Hello from KVM MicroVM");

    // Step 4: Send SIGTERM to `fenod` and verify zero leftover `feno-*` containers/MicroVMs remain!
    unsafe {
        libc::kill(fenod_child.id().expect("fenod pid") as i32, libc::SIGTERM);
    }
    let exit = tokio::time::timeout(Duration::from_secs(15), fenod_child.wait())
        .await
        .context("timed out waiting for fenod SIGTERM shutdown")??;
    assert!(exit.success(), "fenod exited non-zero on SIGTERM: {exit}");

    let ps_out = StdCommand::new("podman")
        .args(["ps", "-a", "--format", "{{.Names}}"])
        .output()
        .context("failed running podman ps -a")?;
    assert!(ps_out.status.success());
    let remaining: Vec<String> = String::from_utf8_lossy(&ps_out.stdout)
        .lines()
        .map(str::trim)
        .filter(|name| name.starts_with(&container_prefix))
        .map(String::from)
        .collect();
    assert!(
        remaining.is_empty(),
        "expected zero leftover MicroVM containers for '{container_prefix}' after SIGTERM, found: {remaining:?}"
    );

    Ok(())
}

#[tokio::test]
async fn live_kvm_microvm_krun_public_only_passt_rpc_and_private_egress_block() -> Result<()> {
    use feno_protocol::{AgentConfig, CroftConfig, CroftKind, NetworkMode, PolicyConfig, RunMode};
    use fenod::{CroftManager, croft::PodmanCroftManager};
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;

    assert!(
        podman_image_available("localhost/feno-croft:latest"),
        "localhost/feno-croft:latest must be built before running KVM MicroVM E2E"
    );

    let host_uname_out = Command::new("uname").arg("-r").output().await?;
    let host_uname = String::from_utf8_lossy(&host_uname_out.stdout)
        .trim()
        .to_string();

    // Bind a non-loopback / private TCP listener if possible, or verify RFC1918 egress is dropped.
    let probe_listener = TcpListener::bind("0.0.0.0:0").await?;
    let probe_port = probe_listener.local_addr()?.port();

    std::fs::create_dir_all("/tmp/opencode")?;
    let temp = TempDir::new_in("/tmp/opencode")?;
    let agent_id = format!("mvmpub-{}", std::process::id());
    let container_prefix = format!("feno-{agent_id}");
    let _cleanup = MicrovmCleanupGuard {
        prefix: container_prefix.clone(),
    };

    let worktree = temp.path().join("ro-wt");
    std::fs::create_dir_all(&worktree)?;
    std::fs::write(worktree.join("note.txt"), "passt microvm check\n")?;

    let agent = AgentConfig {
        id: agent_id.clone(),
        system_prompt_file: "prompt.md".into(),
        gate_model: "m".into(),
        worker_model: "m".into(),
        compactor_model: None,
        escalation_model: None,
        escalation_failure_threshold: 3,
        heartbeat_interval: "10m".into(),
        max_steps_per_wake: 10,
        lease_ms: 60_000,
        watch_dirs: vec![],
        croft: CroftConfig {
            kind: CroftKind::Microvm,
            oci_runtime: None,
            image: "localhost/feno-croft:latest".into(),
            cpus: 2,
            memory_mb: 1024,
            max_ephemeral_workers: 1,
            network_mode: NetworkMode::PublicOnly,
            allowed_domains: vec![],
        },
        repos: vec![],
        mcp: vec![],
        mcp_events: vec![],
        routines: vec![],
        skills: feno_protocol::skills::default_skills(),
        allow_repo_skills: true,
        memory: Default::default(),
        chat: Default::default(),
        policy: PolicyConfig {
            autonomous: vec!["shell.*".into(), "fs.*".into()],
            require_approval: vec![],
            deny: vec![],
            approval_ttl_ms: 86_400_000,
            notify_webhooks: vec![],
        },
    };

    let mgr = PodmanCroftManager::new(
        temp.path().join("ws"),
        temp.path().join("sock"),
        vec![agent],
    )?;

    // Execute `shell.exec` over `--annotation=krun.use_passt=1` + `--publish 127.0.0.1:<port>:15050`
    // and verify RFC1918/link-local egress (`169.254.169.254:80` and `10.255.255.1:<port>`) is blocked.
    let cmd = format!(
        "uname -r && ! timeout 1 bash -c 'exec 3<>/dev/tcp/169.254.169.254/80' 2>/dev/null && ! timeout 1 bash -c 'exec 3<>/dev/tcp/10.0.0.1/{probe_port}' 2>/dev/null && echo PUBLIC_ONLY_FIREWALL_OK"
    );
    let res = mgr
        .call_tool(
            &agent_id,
            "ro-pub-1",
            RunMode::Readonly,
            Some(&worktree),
            "shell.exec",
            "c-pub-1",
            &json!({ "command": cmd }),
            CancellationToken::new(),
        )
        .await?;
    assert!(
        !res.is_error,
        "PublicOnly MicroVM shell.exec failed: {}",
        res.combined_text()
    );
    let text = res.combined_text();
    let guest_uname = text.lines().next().unwrap_or("").trim();
    assert!(!guest_uname.is_empty());
    assert_ne!(guest_uname, host_uname);
    assert!(text.contains("PUBLIC_ONLY_FIREWALL_OK"), "got:\n{text}");

    mgr.release_run(&agent_id, "ro-pub-1", RunMode::Readonly)
        .await?;
    mgr.shutdown().await?;
    drop(probe_listener);

    let ps_out = StdCommand::new("podman")
        .args(["ps", "-a", "--format", "{{.Names}}"])
        .output()?;
    let remaining: Vec<String> = String::from_utf8_lossy(&ps_out.stdout)
        .lines()
        .map(str::trim)
        .filter(|name| name.starts_with(&container_prefix))
        .map(String::from)
        .collect();
    assert!(remaining.is_empty(), "leftover containers: {remaining:?}");

    Ok(())
}
