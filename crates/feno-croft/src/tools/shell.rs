use crate::{
    CroftError, CroftResult,
    server::{ActiveRequest, ToolOutput},
    tools::{CroftContext, RawToolOutcome, fs::resolve_workspace_path},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{Read, Seek, SeekFrom},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::{Child, Command},
    sync::{Mutex, mpsc},
};
use ulid::Ulid;

pub const DEFAULT_SHELL_TIMEOUT_MS: u64 = 120_000;
const KILL_GRACE_DURATION: Duration = Duration::from_secs(2);
const OUTPUT_READ_BYTES: usize = 4096;
const OUTPUT_STREAM_BYTES: usize = 256 * 1024;
const OUTPUT_STREAM_CHUNKS: usize = 256;

#[derive(Debug, Deserialize)]
struct ShellExecArgs {
    command: String,
    cwd: Option<String>,
    timeout_ms: Option<u64>,
    #[serde(default)]
    env: BTreeMap<String, String>,
}

pub async fn exec(
    ctx: &CroftContext,
    args: &Value,
    active: &Arc<ActiveRequest>,
) -> CroftResult<RawToolOutcome> {
    exec_with_output(ctx, args, active, None).await
}

pub(crate) async fn exec_with_output(
    ctx: &CroftContext,
    args: &Value,
    active: &Arc<ActiveRequest>,
    output: Option<mpsc::Sender<ToolOutput>>,
) -> CroftResult<RawToolOutcome> {
    let parsed: ShellExecArgs = serde_json::from_value(args.clone())
        .map_err(|e| CroftError::InvalidArguments(format!("shell.exec: {e}")))?;

    let cwd_path = resolve_cwd(ctx, parsed.cwd.as_deref())?;
    let timeout_ms = parsed.timeout_ms.unwrap_or(DEFAULT_SHELL_TIMEOUT_MS).max(1);

    let mut cmd = Command::new("bash");
    cmd.arg("-c")
        .arg(&parsed.command)
        .current_dir(&cwd_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);

    for (k, v) in &parsed.env {
        cmd.env(k, v);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| CroftError::ToolFailed(format!("failed to spawn bash: {e}")))?;

    let pgid = child.id().map(|id| id as libc::pid_t).unwrap_or(0);
    if pgid > 0 {
        active.register_pgid(pgid);
    }

    let stdout_pipe = child.stdout.take().expect("stdout piped");
    let stderr_pipe = child.stderr.take().expect("stderr piped");
    let stdout_task = tokio::spawn(capture_pipe(stdout_pipe, output.clone(), "stdout"));
    let stderr_task = tokio::spawn(capture_pipe(stderr_pipe, output, "stderr"));

    enum WaitOutcome {
        Completed(std::io::Result<ExitStatus>),
        TimedOut,
        Cancelled,
    }

    let wait_outcome = tokio::select! {
        _ = active.cancel.cancelled() => WaitOutcome::Cancelled,
        _ = tokio::time::sleep(Duration::from_millis(timeout_ms)) => WaitOutcome::TimedOut,
        res = child.wait() => WaitOutcome::Completed(res),
    };

    match wait_outcome {
        WaitOutcome::Cancelled => {
            if pgid > 0 {
                terminate_pgid_and_reap(&mut child, pgid).await;
            }
            active.clear_pgid();
            stdout_task.abort();
            stderr_task.abort();
            Err(CroftError::Cancelled)
        }
        WaitOutcome::TimedOut => {
            if pgid > 0 {
                terminate_pgid_and_reap(&mut child, pgid).await;
            }
            active.clear_pgid();
            let stdout_bytes = drain_pipe_task(stdout_task).await;
            let stderr_bytes = drain_pipe_task(stderr_task).await;
            let mut combined = format_streams(&stdout_bytes, &stderr_bytes);
            if !combined.is_empty() && !combined.ends_with('\n') {
                combined.push('\n');
            }
            combined.push_str(&format!(
                "[timed out after {timeout_ms}ms; process group terminated]"
            ));
            Ok(RawToolOutcome::err(combined))
        }
        WaitOutcome::Completed(Err(err)) => {
            active.clear_pgid();
            stdout_task.abort();
            stderr_task.abort();
            Err(err.into())
        }
        WaitOutcome::Completed(Ok(status)) => {
            active.clear_pgid();
            let stdout_bytes = drain_pipe_task(stdout_task).await;
            let stderr_bytes = drain_pipe_task(stderr_task).await;
            let mut combined = format_streams(&stdout_bytes, &stderr_bytes);

            if status.success() {
                Ok(RawToolOutcome::ok(combined))
            } else {
                if !combined.is_empty() && !combined.ends_with('\n') {
                    combined.push('\n');
                }
                if let Some(code) = status.code() {
                    combined.push_str(&format!("[exit_code: {code}]"));
                } else if let Some(sig) = status.signal() {
                    combined.push_str(&format!("[terminated by signal {sig}]"));
                } else {
                    combined.push_str("[command failed]");
                }
                Ok(RawToolOutcome::err(combined))
            }
        }
    }
}

async fn capture_pipe(
    mut pipe: impl AsyncRead + Unpin,
    output: Option<mpsc::Sender<ToolOutput>>,
    stream: &'static str,
) -> Vec<u8> {
    let mut bytes = Vec::new();
    let Some(output) = output else {
        let _ = pipe.read_to_end(&mut bytes).await;
        return bytes;
    };

    let mut buffer = [0; OUTPUT_READ_BYTES];
    let mut next_byte = 0;
    let mut bytes_left = OUTPUT_STREAM_BYTES;
    let mut chunks_left = OUTPUT_STREAM_CHUNKS;
    loop {
        let size = pipe.read(&mut buffer).await.unwrap_or(0);
        bytes.extend_from_slice(&buffer[..size]);
        let pending = &bytes[next_byte..];
        // A pipe read may end in the middle of a code point. Keep that suffix until
        // the next read; genuinely invalid bytes (and incomplete EOF) become U+FFFD.
        let incomplete = if size == 0 {
            0
        } else {
            pending.utf8_chunks().last().map_or(0, |chunk| {
                let invalid = chunk.invalid();
                if std::str::from_utf8(invalid).is_err_and(|e| e.error_len().is_none()) {
                    invalid.len()
                } else {
                    0
                }
            })
        };
        let ready = &pending[..pending.len() - incomplete];
        next_byte += ready.len();
        // Live output is best effort. Pipe draining and the original artifact/result
        // continue even when the client cannot keep up or the live budget is spent.
        if !ready.is_empty()
            && let Ok(permit) = output.try_reserve()
        {
            let text = String::from_utf8_lossy(ready);
            let end = text.floor_char_boundary(bytes_left.min(text.len()));
            if end > 0 {
                permit.send(ToolOutput {
                    stream,
                    text: text[..end].to_owned(),
                });
                bytes_left -= end;
                chunks_left -= 1;
            }
        }
        if size == 0 {
            return bytes;
        }
        if bytes_left < 4 || chunks_left == 0 || output.is_closed() {
            let _ = pipe.read_to_end(&mut bytes).await;
            return bytes;
        }
    }
}

async fn drain_pipe_task(mut handle: tokio::task::JoinHandle<Vec<u8>>) -> Vec<u8> {
    match tokio::time::timeout(Duration::from_millis(500), &mut handle).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => Vec::new(),
        Err(_) => {
            handle.abort();
            Vec::new()
        }
    }
}

fn format_streams(stdout: &[u8], stderr: &[u8]) -> String {
    let out_str = String::from_utf8_lossy(stdout);
    let err_str = String::from_utf8_lossy(stderr);

    match (out_str.is_empty(), err_str.is_empty()) {
        (true, true) => String::new(),
        (false, true) => out_str.into_owned(),
        (true, false) => format!("[stderr]\n{err_str}"),
        (false, false) => {
            if out_str.ends_with('\n') {
                format!("{out_str}[stderr]\n{err_str}")
            } else {
                format!("{out_str}\n[stderr]\n{err_str}")
            }
        }
    }
}

fn resolve_cwd(ctx: &CroftContext, cwd: Option<&str>) -> CroftResult<PathBuf> {
    let Some(rel) = cwd else {
        return Ok(ctx.workspace_dir().to_path_buf());
    };
    let resolved = resolve_workspace_path(ctx, rel, true)?;
    let meta = std::fs::metadata(&resolved)?;
    if !meta.is_dir() {
        return Err(CroftError::InvalidArguments(format!(
            "cwd '{rel}' is not a directory"
        )));
    }
    Ok(resolved)
}

/// Sends `SIGTERM` to `-pgid`, waits up to 2s for exit, and escalates to `SIGKILL` if any
/// process in the group survives.
pub async fn terminate_pgid_and_reap(child: &mut Child, pgid: libc::pid_t) -> Option<ExitStatus> {
    if pgid <= 0 {
        let _ = child.kill().await;
        return child.wait().await.ok();
    }

    unsafe {
        let _ = libc::kill(-pgid, libc::SIGTERM);
    }

    let deadline = tokio::time::Instant::now() + KILL_GRACE_DURATION;
    let mut exit_status = match tokio::time::timeout_at(deadline, child.wait()).await {
        Ok(Ok(status)) => Some(status),
        _ => None,
    };

    // Even if the shell leader exited, verify no forked descendants remain in `-pgid`.
    while pgid_has_processes(pgid) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    if exit_status.is_none() || pgid_has_processes(pgid) {
        unsafe {
            let _ = libc::kill(-pgid, libc::SIGKILL);
        }
        if exit_status.is_none() {
            exit_status = tokio::time::timeout(Duration::from_secs(1), child.wait())
                .await
                .ok()
                .and_then(Result::ok);
        }
        for _ in 0..25 {
            if !pgid_has_processes(pgid) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    exit_status
}

pub fn pgid_has_processes(pgid: libc::pid_t) -> bool {
    if pgid <= 0 {
        return false;
    }
    let rc = unsafe { libc::kill(-pgid, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

pub(crate) struct BgProcess {
    pub handle_id: String,
    pub pgid: libc::pid_t,
    pub child: Child,
    pub log_path: PathBuf,
    pub read_offset: u64,
    pub cached_status: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SpawnBgArgs {
    command: String,
    cwd: Option<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
}

pub async fn spawn_bg(ctx: &CroftContext, args: &Value) -> CroftResult<RawToolOutcome> {
    let parsed: SpawnBgArgs = serde_json::from_value(args.clone())
        .map_err(|e| CroftError::InvalidArguments(format!("shell.spawn_bg: {e}")))?;

    let cwd_path = resolve_cwd(ctx, parsed.cwd.as_deref())?;
    let handle_id = Ulid::new().to_string().to_ascii_lowercase();
    let log_path = ctx.artifact_dir().join(format!("bg-{handle_id}.log"));

    tokio::fs::create_dir_all(ctx.artifact_dir()).await?;
    let log_out = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&log_path)?;
    let log_err = log_out.try_clone()?;

    let mut cmd = Command::new("bash");
    cmd.arg("-c")
        .arg(&parsed.command)
        .current_dir(&cwd_path)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_out))
        .stderr(Stdio::from(log_err))
        .process_group(0);

    for (k, v) in &parsed.env {
        cmd.env(k, v);
    }

    let child = cmd
        .spawn()
        .map_err(|e| CroftError::ToolFailed(format!("failed to spawn background command: {e}")))?;
    let pid = child.id().unwrap_or(0);
    let pgid = pid as libc::pid_t;
    let log_display = log_path.to_string_lossy().into_owned();

    let entry = Arc::new(Mutex::new(BgProcess {
        handle_id: handle_id.clone(),
        pgid,
        child,
        log_path,
        read_offset: 0,
        cached_status: None,
    }));

    ctx.bg_registry()
        .lock()
        .await
        .insert(handle_id.clone(), entry);

    let payload = json!({
        "handle_id": handle_id,
        "pid": pid,
        "status": "running",
        "log_path": log_display,
    });
    Ok(RawToolOutcome::ok(
        serde_json::to_string(&payload).expect("json serializable"),
    ))
}

#[derive(Debug, Deserialize)]
struct PollHandleArgs {
    handle_id: String,
    #[serde(default)]
    kill: bool,
}

pub async fn poll_handle(ctx: &CroftContext, args: &Value) -> CroftResult<RawToolOutcome> {
    let parsed: PollHandleArgs = serde_json::from_value(args.clone())
        .map_err(|e| CroftError::InvalidArguments(format!("shell.poll_handle: {e}")))?;

    let bg_arc = {
        let map = ctx.bg_registry().lock().await;
        map.get(&parsed.handle_id).cloned()
    }
    .ok_or_else(|| {
        CroftError::ToolFailed(format!(
            "unknown background handle_id '{}'",
            parsed.handle_id
        ))
    })?;

    let mut bg = bg_arc.lock().await;

    if bg.cached_status.is_none()
        && let Some(status) = bg.child.try_wait()?
    {
        bg.cached_status = Some(format_exit_status(status));
    }

    if parsed.kill && bg.cached_status.is_none() {
        let pgid = bg.pgid;
        let maybe_status = terminate_pgid_and_reap(&mut bg.child, pgid).await;
        bg.cached_status = Some(
            maybe_status
                .map(format_exit_status)
                .unwrap_or_else(|| "exited(killed)".to_string()),
        );
    }

    if bg.cached_status.is_none()
        && let Some(status) = bg.child.try_wait()?
    {
        bg.cached_status = Some(format_exit_status(status));
    }

    let status_str = bg
        .cached_status
        .clone()
        .unwrap_or_else(|| "running".to_string());

    let (unread, new_offset) = read_new_log_bytes(&bg.log_path, bg.read_offset)?;
    bg.read_offset = new_offset;

    let mut report = format!(
        "handle_id: {}\nstatus: {}\nlog_path: {}",
        bg.handle_id,
        status_str,
        bg.log_path.display()
    );
    if !unread.is_empty() {
        report.push_str("\n\n");
        report.push_str(&unread);
    }

    Ok(RawToolOutcome::ok(report))
}

fn format_exit_status(status: ExitStatus) -> String {
    if let Some(code) = status.code() {
        format!("exited({code})")
    } else if let Some(sig) = status.signal() {
        format!("exited(signal:{sig})")
    } else {
        "exited(unknown)".to_string()
    }
}

fn read_new_log_bytes(path: &Path, offset: u64) -> std::io::Result<(String, u64)> {
    if !path.exists() {
        return Ok((String::new(), offset));
    }
    let mut file = std::fs::File::open(path)?;
    let len = file.metadata()?.len();
    let start = offset.min(len);
    file.seek(SeekFrom::Start(start))?;
    let mut buf = Vec::with_capacity((len - start) as usize);
    file.read_to_end(&mut buf)?;
    let new_offset = start + buf.len() as u64;
    Ok((String::from_utf8_lossy(&buf).into_owned(), new_offset))
}

pub(crate) async fn shutdown_all_bg(ctx: &CroftContext) {
    let handles: Vec<Arc<Mutex<BgProcess>>> = {
        let mut map = ctx.bg_registry().lock().await;
        map.drain().map(|(_, v)| v).collect()
    };
    for handle in handles {
        let mut bg = handle.lock().await;
        if bg.cached_status.is_none() {
            let pgid = bg.pgid;
            let _ = terminate_pgid_and_reap(&mut bg.child, pgid).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn pipe_stream_preserves_utf8_across_reads_and_raw_bytes() {
        let (mut writer, reader) = tokio::io::duplex(1);
        let (output_tx, mut output_rx) = mpsc::channel(16);
        let task = tokio::spawn(capture_pipe(reader, Some(output_tx), "stdout"));
        let bytes = b"A\xf0\x9f\xa6\x80B\xffC\xe2\x82";
        writer.write_all(bytes).await.unwrap();
        writer.shutdown().await.unwrap();
        assert_eq!(task.await.unwrap(), bytes);
        let mut text = String::new();
        while let Some(chunk) = output_rx.recv().await {
            assert_eq!(chunk.stream, "stdout");
            text.push_str(&chunk.text);
        }
        assert_eq!(text, String::from_utf8_lossy(bytes));
    }
}
