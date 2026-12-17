use crate::{
    CroftManager,
    croft::{AcpCroftOptions, CroftAcpStream},
    mcp_host::secrets as secret_file,
};
use agent_client_protocol::ByteStreams;
use agent_client_protocol_http::HttpClient;
use anyhow::{Context, Result, anyhow, bail};
use feno_protocol::{AcpProviderConfig, FenoAcpExecRequest, RunMode};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use std::{
    collections::BTreeMap,
    path::Path,
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
};
use tokio_util::compat::{Compat, TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
use tracing::debug;

/// Guard that ensures a host-spawned ACP child process group is cleanly terminated on teardown.
pub struct HostChildGuard {
    command: String,
    pgid: Option<i32>,
    child: Option<Child>,
    stderr_task: Option<JoinHandle<()>>,
}

impl HostChildGuard {
    pub async fn terminate(mut self) {
        self.kill_pgid_signal(libc::SIGTERM);
        if let Some(mut child) = self.child.take() {
            let waited = tokio::time::timeout(Duration::from_millis(400), child.wait()).await;
            if waited.is_err() {
                self.kill_pgid_signal(libc::SIGKILL);
                let _ = child.kill().await;
                let _ = tokio::time::timeout(Duration::from_millis(300), child.wait()).await;
            }
        }
        if let Some(task) = self.stderr_task.take() {
            let _ = tokio::time::timeout(Duration::from_millis(200), task).await;
        }
    }

    fn kill_pgid_signal(&self, sig: libc::c_int) {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid
            && pgid > 0
        {
            unsafe {
                let _ = libc::kill(-pgid, sig);
            }
        }
    }
}

impl Drop for HostChildGuard {
    fn drop(&mut self) {
        if self.child.is_some() {
            debug!(command = %self.command, "dropping active host ACP child; sending SIGTERM to process group");
            self.kill_pgid_signal(libc::SIGTERM);
        }
    }
}

/// `ByteStreams` wrapper over a host-spawned ACP subprocess's stdin/stdout pipes.
pub type HostStdioByteStreams = ByteStreams<Compat<ChildStdin>, Compat<ChildStdout>>;

/// `ByteStreams` wrapper over a croft-tunneled ACP stdio stream.
pub type CroftStdioByteStreams = ByteStreams<
    Compat<Box<dyn tokio::io::AsyncWrite + Unpin + Send>>,
    Compat<Box<dyn tokio::io::AsyncRead + Unpin + Send>>,
>;

/// Spawns a local host ACP `stdio` subprocess with `cmd.env_clear()` and curated environment
/// inheritance, returning a `ByteStreams` transport ready for `agent_client_protocol::Client.v1()`.
pub fn spawn_host_stdio_transport(
    acp: &AcpProviderConfig,
    cwd: &Path,
    secrets: &BTreeMap<String, String>,
) -> Result<(HostStdioByteStreams, HostChildGuard)> {
    let command = acp
        .command
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("ACP stdio provider missing command"))?;

    let mut cmd = Command::new(command);
    cmd.args(&acp.args)
        .current_dir(cwd)
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    #[cfg(unix)]
    cmd.process_group(0);

    // Re-inject explicitly configured passthrough keys (defaulting to PATH if none listed).
    if acp.env_passthrough.is_empty() {
        if let Ok(path_val) = std::env::var("PATH") {
            cmd.env("PATH", path_val);
        }
    } else {
        for key in &acp.env_passthrough {
            let trimmed = key.trim();
            if !trimmed.is_empty()
                && let Ok(val) = std::env::var(trimmed)
            {
                cmd.env(trimmed, val);
            }
        }
    }

    // Re-inject explicit env_from_host mappings (secrets.env takes precedence over host env).
    for (child_key, host_or_secret_key) in &acp.env_from_host {
        if let Some(val) = secret_file::resolve_value(secrets, host_or_secret_key) {
            cmd.env(child_key, val);
        }
    }

    // Ensure a fallback private HOME exists when neither env_passthrough nor env_from_host
    // supplies one (e.g. Zero-Secrets croft probes where host HOME must not leak, yet many
    // ACP CLIs fail to start if $HOME is unset).
    let home_configured = acp
        .env_passthrough
        .iter()
        .any(|k| k.trim() == "HOME")
        || acp.env_from_host.contains_key("HOME");
    if !home_configured && let Some(parent) = cwd.parent() {
        let probe_home = parent.join(".feno-probe-home");
        if std::fs::create_dir_all(&probe_home).is_ok() {
            cmd.env("HOME", &probe_home);
            if !acp.env_passthrough.iter().any(|k| k.trim() == "XDG_CONFIG_HOME")
                && !acp.env_from_host.contains_key("XDG_CONFIG_HOME")
            {
                cmd.env("XDG_CONFIG_HOME", probe_home.join(".config"));
            }
            if !acp.env_passthrough.iter().any(|k| k.trim() == "XDG_CACHE_HOME")
                && !acp.env_from_host.contains_key("XDG_CACHE_HOME")
            {
                cmd.env("XDG_CACHE_HOME", probe_home.join(".cache"));
            }
        }
    }

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed spawning host ACP agent '{command}'"))?;
    let pgid = child.id().map(|id| id as i32);

    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow!("host ACP agent '{command}' missing stdin pipe"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("host ACP agent '{command}' missing stdout pipe"))?;
    let stderr_task = child.stderr.take().map(|stderr| {
        let label = command.to_string();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                debug!(acp_command = %label, line = %line, "host ACP stderr");
            }
        })
    });

    let transport = ByteStreams::new(stdin.compat_write(), stdout.compat());
    let guard = HostChildGuard {
        command: command.to_string(),
        pgid,
        child: Some(child),
        stderr_task,
    };
    Ok((transport, guard))
}

/// Opens a sandboxed ACP stdio stream inside `feno-croft` via `CroftManager::open_acp_stream`
/// and wraps it in `agent_client_protocol::ByteStreams`.
#[allow(clippy::too_many_arguments)]
pub async fn open_croft_stdio_transport(
    croft: &dyn CroftManager,
    agent_id: &str,
    run_id: &str,
    mode: RunMode,
    readonly_worktree: Option<&Path>,
    exec_req: &FenoAcpExecRequest,
    options: &AcpCroftOptions,
    startup_timeout: Duration,
) -> Result<CroftStdioByteStreams> {
    let CroftAcpStream { reader, writer, .. } = croft
        .open_acp_stream(
            agent_id,
            run_id,
            mode,
            readonly_worktree,
            exec_req,
            options,
            startup_timeout,
        )
        .await?;
    Ok(ByteStreams::new(writer.compat_write(), reader.compat()))
}

/// Builds an official `agent_client_protocol_http::HttpClient` supporting both Streamable HTTP+SSE
/// (`http://`/`https://`) and WebSockets (`ws://`/`wss://`) with rustls TLS and optional Bearer auth.
pub fn build_remote_http_ws_transport(
    base_url: &str,
    api_key: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    startup_timeout: Duration,
) -> Result<HttpClient> {
    let url = base_url.trim();
    if url.is_empty() {
        bail!("remote ACP provider requires a non-empty base_url");
    }

    let mut headers = HeaderMap::new();
    if let Some(key) = api_key.map(str::trim).filter(|s| !s.is_empty()) {
        let auth_val = HeaderValue::from_str(&format!("Bearer {key}"))
            .context("invalid characters in ACP Bearer token")?;
        headers.insert(AUTHORIZATION, auth_val);
    }
    for (k, v) in extra_headers {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.trim().as_bytes()),
            HeaderValue::from_str(v.trim()),
        ) {
            headers.insert(name, val);
        }
    }

    let client = HttpClient::builder_with_endpoint(url)
        .configure_http(move |http| {
            let mut b = http.connect_timeout(startup_timeout);
            if !headers.is_empty() {
                b = b.default_headers(headers);
            }
            b
        })
        .build()
        .with_context(|| format!("failed building ACP HTTP/WebSocket transport for '{url}'"))?;

    Ok(client)
}
