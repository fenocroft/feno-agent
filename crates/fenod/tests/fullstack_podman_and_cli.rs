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

struct ContainerCleanupGuard {
    agent_id: String,
}

impl Drop for ContainerCleanupGuard {
    fn drop(&mut self) {
        let primary_name = format!("feno-{}-primary", self.agent_id);
        let _ = StdCommand::new("podman")
            .args(["rm", "-f", &primary_name])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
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

    // Build `feno` binary into the same target dir if `cargo test -p fenod` was invoked standalone.
    let status = StdCommand::new(env!("CARGO"))
        .args(["build", "-p", "feno", "--bin", "feno"])
        .status()
        .context("failed building feno CLI binary")?;
    anyhow::ensure!(status.success(), "cargo build -p feno failed");
    anyhow::ensure!(feno_bin.exists(), "feno binary missing at {}", feno_bin.display());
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

struct ScriptedOpenAiResponder {
    readonly_step: AtomicUsize,
    mutating_step: AtomicUsize,
    readonly_tool_names: Arc<Mutex<Vec<String>>>,
    seen_mutating_messages: Arc<Mutex<Vec<Value>>>,
}

impl Respond for ScriptedOpenAiResponder {
    fn respond(&self, request: &WireRequest) -> ResponseTemplate {
        let body: Value = serde_json::from_slice(&request.body).expect("valid OpenAI request JSON");
        let messages = body["messages"].as_array().cloned().unwrap_or_default();
        let user_blob = serde_json::to_string(&messages).unwrap_or_default();

        let is_readonly = user_blob.contains("Outline lib.rs");
        if is_readonly {
            if let Some(tools) = body["tools"].as_array() {
                let names: Vec<String> = tools
                    .iter()
                    .filter_map(|t| t["function"]["name"].as_str().map(String::from))
                    .collect();
                *self.readonly_tool_names.lock().unwrap() = names;
            }
            let step = self.readonly_step.fetch_add(1, Ordering::SeqCst);
            let msg = match step {
                0 => json!({
                    "role": "assistant",
                    "tool_calls": [{
                        "id": "ro_call_1",
                        "type": "function",
                        "function": {
                            "name": "search.file_outline",
                            "arguments": "{\"path\":\"src/lib.rs\"}"
                        }
                    }]
                }),
                _ => json!({
                    "role": "assistant",
                    "content": "Readonly outline inspection complete."
                }),
            };
            let finish = if step == 0 { "tool_calls" } else { "stop" };
            return ResponseTemplate::new(200).set_body_json(json!({
                "id": format!("chatcmpl-ro-{step}"),
                "choices": [{ "index": 0, "message": msg, "finish_reason": finish }],
                "usage": {
                    "prompt_tokens": 512,
                    "prompt_tokens_details": { "cached_tokens": 384 },
                    "completion_tokens": 48
                }
            }));
        }

        // Mutating flow
        self.seen_mutating_messages
            .lock()
            .unwrap()
            .push(Value::Array(messages));
        let step = self.mutating_step.fetch_add(1, Ordering::SeqCst);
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
                                    "path": "hello.txt",
                                    "old_string": "",
                                    "new_string": "Hello from rootless Podman croft!\n"
                                })).unwrap()
                            }
                        },
                        {
                            "id": "mut_call_commit",
                            "type": "function",
                            "function": {
                                "name": "shell.exec",
                                "arguments": serde_json::to_string(&json!({
                                    "command": "test -z \"$OPENAI_API_KEY\" && git checkout -B feat/hello && git config user.email feno@example.local && git config user.name Feno && git add hello.txt && git commit -m 'Add hello.txt from croft'"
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
                            "arguments": "{\"branch\":\"feat/hello\"}"
                        }
                    }]
                }),
                "tool_calls",
            ),
            _ => (
                json!({
                    "role": "assistant",
                    "content": "Pushed branch feat/hello cleanly!"
                }),
                "stop",
            ),
        };

        ResponseTemplate::new(200).set_body_json(json!({
            "id": format!("chatcmpl-mut-{step}"),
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
async fn full_stack_feno_cli_fenod_and_rootless_podman_croft_e2e() -> Result<()> {
    assert!(
        podman_image_available("localhost/feno-croft:latest"),
        "localhost/feno-croft:latest must be built before running full-stack Podman E2E"
    );

    let feno_bin = feno_cli_binary()?;
    let fenod_bin = PathBuf::from(env!("CARGO_BIN_EXE_fenod"));
    // Use /tmp/opencode for short Unix domain socket paths (< 108 bytes SUN_LEN limit)
    // and clean SELinux/rootless Podman bind mounts.
    std::fs::create_dir_all("/tmp/opencode")?;
    let temp = TempDir::new_in("/tmp/opencode")?;
    let root = temp.path();

    let agent_id = format!("e2e-{}", std::process::id());
    let _cleanup = ContainerCleanupGuard {
        agent_id: agent_id.clone(),
    };

    // 1. Seed a real bare `origin.git` repository with Rust source & README.md.
    let origin_dir = root.join("origin.git");
    let seed_dir = root.join("seed");
    std::fs::create_dir_all(seed_dir.join("src"))?;
    run_git(None, &["init", "--bare", "--initial-branch=main", origin_dir.to_str().unwrap()]).await?;
    run_git(None, &["init", "--initial-branch=main", seed_dir.to_str().unwrap()]).await?;
    run_git(Some(&seed_dir), &["config", "user.email", "dev@example.local"]).await?;
    run_git(Some(&seed_dir), &["config", "user.name", "Developer"]).await?;
    std::fs::write(
        seed_dir.join("README.md"),
        "# Sample Repo\n\nArchitecture guide for Feno full-stack verification.\n",
    )?;
    std::fs::write(
        seed_dir.join("src/lib.rs"),
        "pub struct WorkshopSprite {\n    pub chores_done: usize,\n}\n\npub fn tend_croft(sprite: &mut WorkshopSprite) {\n    sprite.chores_done += 1;\n}\n",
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
    let seen_mutating_messages = Arc::new(Mutex::new(Vec::new()));
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ScriptedOpenAiResponder {
            readonly_step: AtomicUsize::new(0),
            mutating_step: AtomicUsize::new(0),
            readonly_tool_names: Arc::clone(&readonly_tool_names),
            seen_mutating_messages: Arc::clone(&seen_mutating_messages),
        })
        .mount(&llm_server)
        .await;

    // 3. Write prompt + fenod.toml configuration using real Podman allowlist mode.
    let prompt_file = root.join("prompt.md");
    std::fs::write(&prompt_file, "You are Feno, a careful household maintainer sprite.")?;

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
kind = "podman"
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

    // 4. Spawn the real `fenod` daemon process (injecting a fake OPENAI_API_KEY in host env so the
    // container shell.exec `test -z "$OPENAI_API_KEY"` proves Hard Invariant #1 zero secret leakage!).
    let mut fenod_child = Command::new(&fenod_bin)
        .arg("--config")
        .arg(&config_path)
        .env("OPENAI_API_KEY", "sk-host-secret-must-never-leak")
        .env("RUST_LOG", "fenod=info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("failed spawning fenod binary")?;

    // Wait for control.sock readiness via `feno status`.
    let mut ready = false;
    for _ in 0..60 {
        if control_sock.exists()
            && let Ok(status_json) = run_feno_cli(&feno_bin, &control_sock, &["--json", "status"]).await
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

    // 5. Exercise `readonly` run in an ephemeral `--read-only` rootless Podman container + detached git worktree.
    let ro_trigger_raw = run_feno_cli(
        &feno_bin,
        &control_sock,
        &["--json", "trigger", &agent_id, "--mode", "readonly", "Outline lib.rs"],
    )
    .await?;
    let ro_trigger: Value = serde_json::from_str(&ro_trigger_raw)?;
    let ro_run_id = ro_trigger["run_id"]
        .as_str()
        .context("missing readonly run_id")?
        .to_string();

    let ro_logs = tokio::time::timeout(
        Duration::from_secs(45),
        run_feno_cli(&feno_bin, &control_sock, &["logs", "-f", &ro_run_id]),
    )
    .await
    .context("timed out waiting for readonly container run")??;
    assert!(
        ro_logs.contains("WorkshopSprite") && ro_logs.contains("COMPLETED"),
        "unexpected readonly logs:\n{ro_logs}"
    );

    // Verify mutating tools were stripped from readonly tool list!
    {
        let ro_tools = readonly_tool_names.lock().unwrap().clone();
        assert!(ro_tools.contains(&"search__file_outline".to_string()));
        assert!(!ro_tools.contains(&"fs__apply_patch".to_string()));
        assert!(!ro_tools.contains(&"git__remote__push_branch".to_string()));
        assert!(!ro_tools.contains(&"scm__open_pull_request".to_string()));
    }

    // 6. Exercise `mutating` run on persistent primary Podman container + `logs -f` + `steer` + `approve`.
    let mut_trigger_raw = run_feno_cli(
        &feno_bin,
        &control_sock,
        &[
            "--json",
            "trigger",
            &agent_id,
            "--mode",
            "mutating",
            "Create feature branch and add hello.txt",
        ],
    )
    .await?;
    let mut_trigger: Value = serde_json::from_str(&mut_trigger_raw)?;
    let mut_run_id = mut_trigger["run_id"]
        .as_str()
        .context("missing mutating run_id")?
        .to_string();

    // Attach live `feno logs -f <run_id>` in the background across the entire approval cycle.
    let feno_bin_clone = feno_bin.clone();
    let sock_clone = control_sock.clone();
    let run_clone = mut_run_id.clone();
    let logs_task = tokio::spawn(async move {
        run_feno_cli(&feno_bin_clone, &sock_clone, &["logs", "-f", &run_clone]).await
    });

    // Wait until the run reaches WAITING_APPROVAL on `git.remote.push_branch`.
    let mut approval_id = None;
    for _ in 0..120 {
        let app_raw = run_feno_cli(&feno_bin, &control_sock, &["--json", "approvals"]).await?;
        let app_val: Value = serde_json::from_str(&app_raw)?;
        if let Some(arr) = app_val["approvals"].as_array()
            && let Some(first) = arr.iter().find(|a| a["run_id"] == json!(mut_run_id))
        {
            assert_eq!(first["tool_name"], json!("git.remote.push_branch"));
            approval_id = first["id"].as_str().map(String::from);
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let approval_id = approval_id.context("mutating run never parked for approval")?;

    // Queue human steering before approving so it drains into the TOOL_RESULT turn!
    run_feno_cli(
        &feno_bin,
        &control_sock,
        &[
            "steer",
            &mut_run_id,
            "Mention branch feat/hello in final report",
        ],
    )
    .await?;

    // Approve the push via `feno approve`.
    run_feno_cli(
        &feno_bin,
        &control_sock,
        &["approve", &approval_id, "--note", "Approved in full-stack E2E"],
    )
    .await?;

    // Await live `feno logs -f` completion!
    let live_logs = tokio::time::timeout(Duration::from_secs(45), logs_task)
        .await
        .context("timed out waiting for feno logs -f completion")??
        .context("feno logs -f returned error")?;

    assert!(live_logs.contains("fs.apply_patch"), "missing patch in logs:\n{live_logs}");
    assert!(live_logs.contains("git.remote.push_branch"), "missing push in logs:\n{live_logs}");
    assert!(
        live_logs.contains("Mention branch feat/hello in final report"),
        "missing steering in logs:\n{live_logs}"
    );
    assert!(live_logs.contains("COMPLETED"), "missing COMPLETED in logs:\n{live_logs}");

    // Verify `[USER STEERING (cli)]` was injected into the prompt sent to the final LLM turn!
    {
        let payloads = seen_mutating_messages.lock().unwrap();
        let final_turn_blob = serde_json::to_string(payloads.last().expect("final turn")).unwrap();
        assert!(
            final_turn_blob.contains("[USER STEERING (cli)]: Mention branch feat/hello in final report"),
            "final LLM payload missing drained steering: {final_turn_blob}"
        );
    }

    // Verify bare `origin.git` on host actually received `refs/heads/feat/hello` with `hello.txt`!
    let pushed_blob = run_git(Some(&origin_dir), &["show", "feat/hello:hello.txt"]).await?;
    assert_eq!(pushed_blob, "Hello from rootless Podman croft!");

    // 7. Send SIGTERM to `fenod` and verify graceful shutdown removes the persistent primary container!
    unsafe {
        libc::kill(fenod_child.id().expect("fenod pid") as i32, libc::SIGTERM);
    }
    let exit = tokio::time::timeout(Duration::from_secs(15), fenod_child.wait())
        .await
        .context("timed out waiting for fenod SIGTERM shutdown")??;
    assert!(exit.success(), "fenod exited non-zero on SIGTERM: {exit}");

    let primary_name = format!("feno-{agent_id}-primary");
    let exists_after = StdCommand::new("podman")
        .args(["container", "exists", &primary_name])
        .status()
        .is_ok_and(|s| s.success());
    assert!(
        !exists_after,
        "persistent primary container '{primary_name}' should be cleaned up by fenod graceful shutdown"
    );

    Ok(())
}
