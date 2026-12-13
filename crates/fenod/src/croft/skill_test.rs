use anyhow::{Context, Result, ensure};
use feno_protocol::ui_api::TestSkillResponse;
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    sync::Semaphore,
    time::{Instant, timeout, timeout_at},
};

const IMAGE: &str = "localhost/feno-croft:latest";
const MAX_OUTPUT: usize = 64 * 1024;
const LIMIT: Duration = Duration::from_secs(30);
static RUNNERS: Semaphore = Semaphore::const_new(4);

pub(super) async fn run(
    staged: tempfile::TempDir,
    slug: String,
    command: String,
    args: Vec<String>,
) -> Result<TestSkillResponse> {
    // `geteuid` has no arguments and does not modify process state.
    ensure!(
        unsafe { libc::geteuid() } != 0,
        "skill tests require rootless Podman"
    );
    let permit = RUNNERS
        .try_acquire()
        .context("skill test runners are busy")?;
    // Dropping the HTTP request must not interrupt container cleanup.
    tokio::spawn(async move {
        let _permit = permit;
        run_container(staged.path(), &slug, &command, &args, LIMIT).await
    })
    .await?
}

async fn drain(mut reader: impl AsyncRead + Unpin, captured: &mut Vec<u8>) -> std::io::Result<()> {
    let mut chunk = [0; 8192];
    loop {
        let read = reader.read(&mut chunk).await?;
        if read == 0 {
            return Ok(());
        }
        let remaining = MAX_OUTPUT.saturating_sub(captured.len());
        captured.extend_from_slice(&chunk[..read.min(remaining)]);
    }
}

async fn run_container(
    snapshot: &Path,
    slug: &str,
    command: &str,
    args: &[String],
    limit: Duration,
) -> Result<TestSkillResponse> {
    let name = format!(
        "feno-skill-test-{}",
        ulid::Ulid::new().to_string().to_lowercase()
    );
    let source = snapshot.join(slug);
    let mount = format!("{}:/run/feno/skills/{slug}:ro,Z", source.display());
    let runtime_timeout = format!("--timeout={}", limit.as_secs().max(1));
    let started = Instant::now();
    let mut child = Command::new("podman")
        .env_remove("CONTAINER_HOST")
        .env_remove("CONTAINER_CONNECTION")
        .args([
            "--remote=false",
            "run",
            "--rm",
            "--pull=never",
            "--runtime=crun",
            &runtime_timeout,
            "--read-only",
            "--image-volume=ignore",
            "--read-only-tmpfs=false",
            "--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=64m",
            "--network=none",
            "--no-hosts",
            "--no-healthcheck",
            "--http-proxy=false",
            "--unsetenv-all",
            "--env=PATH=/usr/local/bin:/usr/bin:/bin",
            "--env=HOME=/home/feno",
            "--tmpfs=/run/secrets:ro,noexec,nosuid,nodev,size=64k",
            "--cap-drop=all",
            "--security-opt=no-new-privileges",
            "--pids-limit=64",
            "--memory=256m",
            "--cpus=1",
            "--log-driver=none",
            "--userns=keep-id",
            "--name",
            &name,
            "--volume",
            &mount,
            "--entrypoint",
            command,
            IMAGE,
        ])
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("failed to start rootless Podman skill test")?;
    let stdout = child.stdout.take().context("missing Podman stdout pipe")?;
    let stderr = child.stderr.take().context("missing Podman stderr pipe")?;
    let mut out = Vec::new();
    let mut err = Vec::new();
    let completed = timeout_at(started + limit, async {
        tokio::try_join!(
            child.wait(),
            drain(stdout, &mut out),
            drain(stderr, &mut err)
        )
    })
    .await;
    if !matches!(&completed, Ok(Ok(_))) {
        // `podman run` does not reliably clean up a container when its own process is killed.
        let _ = child.kill().await;
        let cleanup = timeout(
            Duration::from_secs(5),
            Command::new("podman")
                .env_remove("CONTAINER_HOST")
                .env_remove("CONTAINER_CONNECTION")
                .args([
                    "--remote=false",
                    "rm",
                    "--force",
                    "--time=0",
                    "--ignore",
                    &name,
                ])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .status(),
        )
        .await;
        if !matches!(cleanup, Ok(Ok(status)) if status.success()) {
            tracing::warn!(
                container = name,
                "could not confirm skill test container cleanup"
            );
        }
    }
    let (exit_code, timed_out) = match completed {
        Ok(result) => (result?.0.code(), false),
        Err(_) => (None, true),
    };
    if timed_out {
        err.extend_from_slice(b"\nSkill test timed out");
    }
    Ok(TestSkillResponse {
        exit_code,
        stdout: String::from_utf8_lossy(&out).into_owned(),
        stderr: String::from_utf8_lossy(&err).into_owned(),
        duration_ms: started.elapsed().as_millis() as u64,
        timed_out,
    })
}
