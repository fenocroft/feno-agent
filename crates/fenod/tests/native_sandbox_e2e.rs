use anyhow::{Context, Result};
use feno_protocol::{AgentConfig, CroftConfig, CroftKind, NetworkMode, PolicyConfig, RunMode};
use fenod::{
    CroftManager,
    croft::{NativePlatformKind, PodmanCroftManager},
};
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    process::Command as StdCommand,
};
use tempfile::TempDir;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

fn ensure_feno_croft_binary() -> Result<PathBuf> {
    let fenod_bin = PathBuf::from(env!("CARGO_BIN_EXE_fenod"));
    let target_dir = fenod_bin
        .parent()
        .context("CARGO_BIN_EXE_fenod missing parent dir")?;
    let croft_bin = target_dir.join("feno-croft");
    if croft_bin.exists() {
        return Ok(croft_bin);
    }

    let status = StdCommand::new(env!("CARGO"))
        .args(["build", "-p", "feno-croft", "--bin", "feno-croft"])
        .status()
        .context("failed building feno-croft binary")?;
    anyhow::ensure!(status.success(), "cargo build -p feno-croft failed");
    anyhow::ensure!(
        croft_bin.exists(),
        "feno-croft binary missing at {}",
        croft_bin.display()
    );
    Ok(croft_bin)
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

/// Scans `/proc/<pid>/cmdline` on Linux for any surviving `bwrap` or `feno-croft` processes
/// referencing `needle` (such as the test's unique socket or workspace directory).
fn find_stray_sandbox_processes(needle: &str) -> Vec<(u32, String)> {
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return found;
    };
    let self_pid = std::process::id();
    for entry in entries.flatten() {
        let Some(pid_str) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let Ok(pid) = pid_str.parse::<u32>() else {
            continue;
        };
        if pid == self_pid {
            continue;
        }
        let cmdline_path = entry.path().join("cmdline");
        let Ok(raw) = std::fs::read(&cmdline_path) else {
            continue;
        };
        if raw.is_empty() {
            continue;
        }
        let cmdline = raw
            .split(|b| *b == 0)
            .filter(|part| !part.is_empty())
            .map(|part| String::from_utf8_lossy(part).into_owned())
            .collect::<Vec<_>>()
            .join(" ");
        if cmdline.contains(needle)
            && (cmdline.contains("bwrap") || cmdline.contains("feno-croft"))
        {
            found.push((pid, cmdline));
        }
    }
    found
}

fn native_agent_config(id: &str, network_mode: NetworkMode, image: &str) -> AgentConfig {
    AgentConfig {
        id: id.to_string(),
        system_prompt_file: "prompt.md".into(),
        gate_model: "m".into(),
        worker_model: "m".into(),
        compactor_model: None,
        escalation_model: None,
        escalation_failure_threshold: 3,
        heartbeat_interval: "10m".into(),
        max_steps_per_wake: 15,
        lease_ms: 60_000,
        watch_dirs: vec![],
        croft: CroftConfig {
            kind: CroftKind::Native,
            oci_runtime: None,
            image: image.to_string(),
            cpus: 2,
            memory_mb: 2048,
            max_ephemeral_workers: 2,
            network_mode,
            allowed_domains: if network_mode == NetworkMode::Allowlist {
                vec!["crates.io".into()]
            } else {
                vec![]
            },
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
            autonomous: vec!["fs.*".into(), "search.*".into(), "shell.*".into()],
            require_approval: vec![],
            deny: vec![],
            approval_ttl_ms: 86_400_000,
            notify_webhooks: vec![],
        },
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn live_native_bwrap_readonly_and_mutating_allowlist_proxy_e2e() -> Result<()> {
    let croft_bin = ensure_feno_croft_binary()?;
    assert!(croft_bin.exists());

    // Confirm Cargo populated host env vars that MUST NOT leak into the `--clearenv` native sandbox.
    let host_cargo_manifest_dir = std::env::var("CARGO_MANIFEST_DIR")?;
    assert!(!host_cargo_manifest_dir.is_empty());
    let host_home = std::env::var("HOME")?;
    assert!(!host_home.is_empty());

    std::fs::create_dir_all("/tmp/opencode")?;
    let temp = TempDir::new_in("/tmp/opencode")?;
    let temp_marker = temp.path().display().to_string();
    let ws_root = temp.path().join("worktrees");
    let sock_root = temp.path().join("sockets");

    // Prepare a detached read-only worktree containing a Rust source file for `search.file_outline`.
    let ro_worktree = temp.path().join("ro-worktree");
    std::fs::create_dir_all(ro_worktree.join("src"))?;
    std::fs::write(
        ro_worktree.join("src/lib.rs"),
        "pub struct NativeSandbox;\n\npub fn compute_answer() -> u32 {\n    41\n}\n",
    )?;

    // Configure `CroftKind::Native` with empty `image` so `resolve_feno_croft_binary` exercises
    // automatic sibling discovery next to `CARGO_BIN_EXE_fenod` (`target/debug/feno-croft`).
    let agent_id = format!("native-e2e-{}", std::process::id());
    let agent = native_agent_config(&agent_id, NetworkMode::Allowlist, "");
    let mgr = PodmanCroftManager::new(ws_root.clone(), sock_root.clone(), vec![agent])?;

    // Seed the primary mutating workspace as a real Git repository before the mutating phase.
    let primary_ws = mgr.primary_workspace_dir(&agent_id);
    std::fs::create_dir_all(primary_ws.join("src"))?;
    std::fs::write(
        primary_ws.join("src/lib.rs"),
        "pub fn compute_answer() -> u32 {\n    41\n}\n",
    )?;
    run_git(Some(&primary_ws), &["init", "-b", "main"]).await?;
    run_git(Some(&primary_ws), &["add", "."]).await?;
    run_git(
        Some(&primary_ws),
        &[
            "-c",
            "user.name=feno-test",
            "-c",
            "user.email=feno-test@localhost",
            "commit",
            "-m",
            "initial commit",
        ],
    )
    .await?;

    // =========================================================================
    // 1. Readonly Native Sandbox Run (`bwrap --ro-bind` + mutating tool strip)
    // =========================================================================
    let ro_tools = mgr.list_tools(&agent_id, RunMode::Readonly).await?;
    let ro_tool_names: Vec<&str> = ro_tools.iter().map(|t| t.name.as_str()).collect();
    assert!(
        ro_tool_names.contains(&"shell.exec") && ro_tool_names.contains(&"search.file_outline"),
        "expected readonly tools in list, got: {ro_tool_names:?}"
    );
    assert!(
        !ro_tool_names.contains(&"fs.apply_patch"),
        "fs.apply_patch must be stripped from Readonly tool list: {ro_tool_names:?}"
    );

    // Calling `fs.apply_patch` in `Readonly` mode must be rejected immediately.
    let patch_err = mgr
        .call_tool(
            &agent_id,
            "ro-run-1",
            RunMode::Readonly,
            Some(&ro_worktree),
            "fs.apply_patch",
            "ro-call-patch",
            &json!({ "patch": "" }),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(
        patch_err.to_string().contains("forbidden in readonly"),
        "unexpected error: {patch_err}"
    );

    // Execute `shell.exec` inside the Readonly `bwrap` sandbox:
    // - `$HOME` is `/tmp/feno-home`
    // - Host `$HOME` and `/var` are NOT mounted/visible
    // - Host env vars (`OPENAI_API_KEY`, `CARGO_MANIFEST_DIR`) are empty (`--clearenv`)
    // - Writing to `/workspace` and `/cache` fails with kernel VFS `Read-only file system`
    let ro_check_cmd = format!(
        "echo \"HOME=$HOME\" && \
         test -z \"$OPENAI_API_KEY\" && \
         test -z \"$CARGO_MANIFEST_DIR\" && \
         test ! -e '{}' && \
         test ! -e /var && \
         (touch /workspace/escape 2>&1 || true) && \
         (touch /cache/escape 2>&1 || true) && \
         echo READONLY_ISOLATION_OK",
        host_home
    );
    let ro_shell_res = mgr
        .call_tool(
            &agent_id,
            "ro-run-1",
            RunMode::Readonly,
            Some(&ro_worktree),
            "shell.exec",
            "ro-call-shell",
            &json!({ "command": ro_check_cmd }),
            CancellationToken::new(),
        )
        .await?;
    let ro_shell_out = ro_shell_res.combined_text();
    assert!(
        !ro_shell_res.is_error,
        "readonly shell.exec failed: {ro_shell_out}"
    );
    assert!(
        ro_shell_out.contains("HOME=/tmp/feno-home"),
        "got:\n{ro_shell_out}"
    );
    assert!(
        ro_shell_out.contains("Read-only file system"),
        "expected kernel EROFS on /workspace write attempt, got:\n{ro_shell_out}"
    );
    assert!(
        ro_shell_out.contains("READONLY_ISOLATION_OK"),
        "got:\n{ro_shell_out}"
    );
    assert!(!ro_worktree.join("escape").exists());

    // Execute `search.file_outline` on `src/lib.rs` inside the Readonly `bwrap` sandbox.
    let ro_outline_res = mgr
        .call_tool(
            &agent_id,
            "ro-run-1",
            RunMode::Readonly,
            Some(&ro_worktree),
            "search.file_outline",
            "ro-call-outline",
            &json!({ "path": "src/lib.rs" }),
            CancellationToken::new(),
        )
        .await?;
    let ro_outline_text = ro_outline_res.combined_text();
    assert!(
        !ro_outline_res.is_error,
        "readonly search.file_outline failed: {ro_outline_text}"
    );
    assert!(
        ro_outline_text.contains("NativeSandbox") && ro_outline_text.contains("compute_answer"),
        "expected symbols from src/lib.rs outline, got:\n{ro_outline_text}"
    );

    assert_eq!(mgr.active_counts(), (0, 1));
    let ro_ipc_dir = mgr.ephemeral_ipc_dir(&agent_id, "ro-run-1");
    assert!(ro_ipc_dir.exists());

    mgr.release_run(&agent_id, "ro-run-1", RunMode::Readonly)
        .await?;
    assert_eq!(mgr.active_counts(), (0, 0));
    assert!(
        !ro_ipc_dir.exists(),
        "release_run must clean up ephemeral IPC directory"
    );

    // =========================================================================
    // 2. Mutating Native Sandbox Run + `--unshare-net` Allowlist Proxy Check
    // =========================================================================
    let mut_tools = mgr.list_tools(&agent_id, RunMode::Mutating).await?;
    assert!(
        mut_tools.iter().any(|t| t.name == "fs.apply_patch"),
        "Mutating mode must expose fs.apply_patch"
    );

    let unified_patch = "\
--- a/src/lib.rs
+++ b/src/lib.rs
@@ -1,3 +1,3 @@
 pub fn compute_answer() -> u32 {
-    41
+    42
 }
";
    let patch_res = mgr
        .call_tool(
            &agent_id,
            "mut-run-1",
            RunMode::Mutating,
            None,
            "fs.apply_patch",
            "mut-call-patch",
            &json!({ "unified_diff": unified_patch }),
            CancellationToken::new(),
        )
        .await?;
    assert!(
        !patch_res.is_error,
        "fs.apply_patch failed: {}",
        patch_res.combined_text()
    );

    // Inside the primary `bwrap --unshare-net` sandbox:
    // 1. Direct raw outbound socket connect (`1.1.1.1:443`) fails immediately (`ENETUNREACH` / `Network is unreachable`).
    // 2. `CONNECT evil.invalid:443` via local proxy `127.0.0.1:8118` traverses `/run/feno/proxy.sock`
    //    to `fenod`'s host `ConnectAllowlistProxy` and returns `HTTP/1.1 403 Forbidden`.
    // 3. `git commit` records the patched `src/lib.rs` in `/workspace`.
    let mut_net_and_git_cmd = "\
python3 - <<'PY'
import errno, os, socket

assert os.environ.get('HTTPS_PROXY') == 'http://127.0.0.1:8118', os.environ

# 1. Raw outbound TCP bypass must fail in airgapped --unshare-net namespace.
raw = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
raw.settimeout(2.0)
rc = raw.connect_ex(('1.1.1.1', 443))
raw.close()
assert rc != 0, 'raw egress unexpectedly succeeded!'
print(f'RAW_EGRESS_ERR={errno.errorcode.get(rc, rc)} ({os.strerror(rc)})')

# 2. Local 127.0.0.1:8118 proxy bridge must reach host ConnectAllowlistProxy and reject evil.invalid with 403.
p = socket.create_connection(('127.0.0.1', 8118), timeout=3.0)
p.sendall(b'CONNECT evil.invalid:443 HTTP/1.1\\r\\nHost: evil.invalid:443\\r\\n\\r\\n')
resp = p.recv(512).decode('utf-8', 'replace')
p.close()
first_line = resp.splitlines()[0] if resp else ''
print(f'PROXY_STATUS={first_line}')
assert first_line.startswith('HTTP/1.1 403'), f'expected 403 Forbidden, got: {resp!r}'
PY
git -c user.name=feno-native -c user.email=feno-native@localhost commit -am 'fix: compute_answer returns 42'
echo MUTATING_ALLOWLIST_AND_GIT_OK
";

    let mut_shell_res = mgr
        .call_tool(
            &agent_id,
            "mut-run-1",
            RunMode::Mutating,
            None,
            "shell.exec",
            "mut-call-net-git",
            &json!({ "command": mut_net_and_git_cmd }),
            CancellationToken::new(),
        )
        .await?;
    let mut_shell_out = mut_shell_res.combined_text();
    assert!(
        !mut_shell_res.is_error,
        "mutating shell.exec failed:\n{mut_shell_out}"
    );
    assert!(
        mut_shell_out.contains("Network is unreachable") || mut_shell_out.contains("ENETUNREACH"),
        "expected ENETUNREACH on raw egress, got:\n{mut_shell_out}"
    );
    assert!(
        mut_shell_out.contains("PROXY_STATUS=HTTP/1.1 403 Forbidden"),
        "expected 403 Forbidden from host ConnectAllowlistProxy, got:\n{mut_shell_out}"
    );
    assert!(
        mut_shell_out.contains("MUTATING_ALLOWLIST_AND_GIT_OK"),
        "got:\n{mut_shell_out}"
    );

    // Verify persistent primary sandbox remains alive across `release_run` for Mutating runs.
    mgr.release_run(&agent_id, "mut-run-1", RunMode::Mutating)
        .await?;
    assert_eq!(mgr.active_counts(), (1, 0));

    // Verify the Git commit and patched content on the host workspace.
    let host_lib_rs = std::fs::read_to_string(primary_ws.join("src/lib.rs"))?;
    assert!(
        host_lib_rs.contains("42"),
        "expected patched src/lib.rs on host, got:\n{host_lib_rs}"
    );
    let log_subject = run_git(Some(&primary_ws), &["log", "-1", "--pretty=%s"]).await?;
    assert_eq!(log_subject, "fix: compute_answer returns 42");

    // Shut down manager and verify zero stray `bwrap` or `feno-croft` processes remain!
    let primary_ipc_dir = mgr.primary_ipc_dir(&agent_id);
    let proxy_sock_path = mgr.agent_proxy_socket_path(&agent_id);
    mgr.shutdown().await?;

    assert_eq!(mgr.active_counts(), (0, 0));
    assert!(!primary_ipc_dir.exists());
    assert!(!proxy_sock_path.exists());

    let stray = find_stray_sandbox_processes(&temp_marker);
    assert!(
        stray.is_empty(),
        "expected zero stray bwrap/feno-croft processes after shutdown, found: {stray:?}"
    );

    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn live_native_bwrap_public_only_blocks_private_egress_and_prevents_firewall_tampering() -> Result<()> {
    let croft_bin = ensure_feno_croft_binary()?;
    std::fs::create_dir_all("/tmp/opencode")?;
    let temp = TempDir::new_in("/tmp/opencode")?;
    let temp_marker = temp.path().display().to_string();

    let ro_wt = temp.path().join("ro-pub-wt");
    std::fs::create_dir_all(&ro_wt)?;

    // Also verify cross-platform macOS Seatbelt spec generation via `with_native_platform` on the same config!
    let agent_id = format!("native-pub-{}", std::process::id());
    let agent = native_agent_config(
        &agent_id,
        NetworkMode::PublicOnly,
        &croft_bin.display().to_string(),
    );

    let macos_mgr = PodmanCroftManager::new(
        temp.path().join("ws-mac"),
        temp.path().join("sock-mac"),
        vec![agent.clone()],
    )?
    .with_native_platform(NativePlatformKind::MacosSeatbelt);
    let mac_ro_spec = macos_mgr.build_ephemeral_native_run_spec(&agent_id, "r1", &ro_wt)?;
    assert_eq!(mac_ro_spec.program, "/usr/bin/sandbox-exec");
    assert!(
        mac_ro_spec
            .seatbelt_profile
            .as_deref()
            .is_some_and(|p| p.contains("(deny file-write*)") && !p.contains(&ro_wt.display().to_string()))
    );

    // Live Linux `pasta` + `nft` + `bwrap` PublicOnly test.
    let mgr = PodmanCroftManager::new(
        temp.path().join("ws"),
        temp.path().join("sock"),
        vec![agent],
    )?;

    let check_cmd = "\
python3 - <<'PY'
import socket, subprocess

# 1. Guest userns must NOT have CAP_NET_ADMIN over outer pasta netns firewall.
flush = subprocess.run(['nft', 'flush', 'ruleset'], capture_output=True, text=True)
assert flush.returncode != 0, 'guest unexpectedly flushed outer nftables ruleset!'

# 2. Private RFC1918 (10.0.0.1:80) and link-local metadata (169.254.169.254:80) must be dropped.
for target in [('169.254.169.254', 80), ('10.0.0.1', 80)]:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(0.5)
    rc = s.connect_ex(target)
    s.close()
    assert rc != 0, f'non-global target {target} unexpectedly connected!'

print('NATIVE_PUBLIC_ONLY_FIREWALL_OK')
PY
";

    let res = mgr
        .call_tool(
            &agent_id,
            "ro-pub-1",
            RunMode::Readonly,
            Some(&ro_wt),
            "shell.exec",
            "pub-call-1",
            &json!({ "command": check_cmd }),
            CancellationToken::new(),
        )
        .await?;
    let out = res.combined_text();
    assert!(!res.is_error, "PublicOnly native shell.exec failed:\n{out}");
    assert!(out.contains("NATIVE_PUBLIC_ONLY_FIREWALL_OK"), "got:\n{out}");

    mgr.release_run(&agent_id, "ro-pub-1", RunMode::Readonly)
        .await?;
    mgr.shutdown().await?;

    let stray = find_stray_sandbox_processes(&temp_marker);
    assert!(
        stray.is_empty(),
        "expected zero stray processes after PublicOnly shutdown, found: {stray:?}"
    );
    Ok(())
}
