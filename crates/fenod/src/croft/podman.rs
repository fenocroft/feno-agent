use crate::{
    CroftManager,
    croft::{
        AcpCroftOptions, CroftAcpStream, CroftEndpoint, CroftTransport,
        native::{
            NativePlatformKind, NativeRunSpec, build_native_run_spec, resolve_feno_croft_binary,
            spawn_native_sandbox, stop_native_child, verify_native_preflight,
        },
        proxy::{
            ConnectAllowlistProxy, DEFAULT_VSOCK_PROXY_PORT, DEFAULT_VSOCK_RPC_PORT, DnsResolver,
            MICROVM_GUEST_PROXY_PORT, MICROVM_GUEST_RPC_PORT, NetworkPlan, ProxyEndpointSpec,
            SystemDnsResolver, build_netns_firewall_invocation, build_network_args,
            build_public_only_iptables_commands,
        },
    },
};
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use feno_protocol::{
    AgentConfig, CroftConfig, CroftKind, FenoConfig, McpToolInfo, NetworkMode, RunMode,
    ToolCallResult, ToolSpec, ToolsListResult, canonicalize_tool_specs, expand_path,
    is_mutating_tool_name,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, RwLock as StdRwLock,
        atomic::{AtomicU16, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    sync::{Mutex, OwnedSemaphorePermit, RwLock, Semaphore},
    task::JoinHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

const GUEST_SAFE_PATH: &str =
    "/usr/local/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
const GUEST_SAFE_HOME: &str = "/tmp/feno-home";

/// Host environment variables safe to preserve for rootless `podman` execution itself
/// (strictly excluding LLM API keys, Git/SCM tokens, webhook secrets, and bearer tokens).
const HOST_PODMAN_SAFE_ENV_KEYS: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "XDG_RUNTIME_DIR",
    "XDG_DATA_HOME",
    "XDG_CONFIG_HOME",
    "DBUS_SESSION_BUS_ADDRESS",
    "TMPDIR",
];

#[derive(Debug, Clone)]
pub struct CommandOutput {
    pub status_code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl CommandOutput {
    pub fn success(&self) -> bool {
        self.status_code == 0
    }
}

#[async_trait]
pub trait CommandRunner: Send + Sync {
    async fn run(
        &self,
        program: &str,
        args: &[String],
        stdin_data: Option<&[u8]>,
        timeout: Duration,
    ) -> Result<CommandOutput>;

    /// Whether containers launched by this runner create real Linux network namespaces in `/proc/<pid>/ns/net`.
    fn supports_live_netns(&self) -> bool {
        false
    }
}

/// Production host command runner executing `podman` / `nsenter` with a sanitized environment.
#[derive(Debug, Clone, Default)]
pub struct SystemCommandRunner;

#[async_trait]
impl CommandRunner for SystemCommandRunner {
    fn supports_live_netns(&self) -> bool {
        true
    }

    async fn run(
        &self,
        program: &str,
        args: &[String],
        stdin_data: Option<&[u8]>,
        timeout: Duration,
    ) -> Result<CommandOutput> {
        let mut cmd = Command::new(program);
        cmd.args(args)
            .env_clear()
            .stdin(if stdin_data.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        for key in HOST_PODMAN_SAFE_ENV_KEYS {
            if let Ok(val) = std::env::var(key) {
                cmd.env(key, val);
            }
        }

        let mut child = cmd
            .spawn()
            .with_context(|| format!("failed to spawn host command '{program}'"))?;

        if let Some(bytes) = stdin_data
            && let Some(mut stdin) = child.stdin.take()
        {
            stdin
                .write_all(bytes)
                .await
                .with_context(|| format!("failed writing stdin to '{program}'"))?;
            stdin.shutdown().await?;
        }

        let output = tokio::time::timeout(timeout, child.wait_with_output())
            .await
            .map_err(|_| anyhow!("host command '{program}' timed out after {timeout:?}"))?
            .with_context(|| format!("failed waiting on host command '{program}'"))?;

        Ok(CommandOutput {
            status_code: output.status.code().unwrap_or(-1),
            stdout: String::from_utf8_lossy(&output.stdout).to_string(),
            stderr: String::from_utf8_lossy(&output.stderr).to_string(),
        })
    }
}

/// Host <-> guest IPC transport mode for `CroftKind::Microvm` (`krun` / `libkrun`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MicrovmIpcMode {
    /// `libkrun` Transparent Socket Impersonation (TSI) loopback TCP (`tcp://127.0.0.1:<port>`).
    TsiTcp { base_port: u16 },
    /// `AF_VSOCK` Virtio socket (`vsock://<port>`).
    #[cfg(target_os = "linux")]
    Vsock {
        cid: u32,
        rpc_port: u32,
        proxy_port: u32,
    },
}

impl Default for MicrovmIpcMode {
    fn default() -> Self {
        Self::TsiTcp { base_port: 25050 }
    }
}

/// Configurable filesystem paths for `CroftKind::Microvm` (`/dev/kvm` + `krun` + `libkrun.so.1`) preflight verification.
#[derive(Debug, Clone)]
pub struct MicrovmPreflightConfig {
    pub kvm_device: PathBuf,
    pub runtime_search_dirs: Vec<PathBuf>,
    pub libkrun_candidates: Vec<PathBuf>,
}

impl Default for MicrovmPreflightConfig {
    fn default() -> Self {
        let mut runtime_search_dirs = Vec::new();
        if let Ok(path_var) = std::env::var("PATH") {
            runtime_search_dirs.extend(std::env::split_paths(&path_var));
        }
        for dir in ["/usr/bin", "/usr/local/bin", "/bin"] {
            let p = PathBuf::from(dir);
            if !runtime_search_dirs.contains(&p) {
                runtime_search_dirs.push(p);
            }
        }

        let mut libkrun_candidates = Vec::new();
        if let Ok(ld_var) = std::env::var("LD_LIBRARY_PATH") {
            for dir in std::env::split_paths(&ld_var) {
                libkrun_candidates.push(dir.join("libkrun.so.1"));
            }
        }
        for path in [
            "/usr/lib64/libkrun.so.1",
            "/lib64/libkrun.so.1",
            "/usr/lib/libkrun.so.1",
            "/lib/libkrun.so.1",
            "/usr/lib/x86_64-linux-gnu/libkrun.so.1",
            "/usr/lib/aarch64-linux-gnu/libkrun.so.1",
            "/usr/local/lib64/libkrun.so.1",
            "/usr/local/lib/libkrun.so.1",
        ] {
            libkrun_candidates.push(PathBuf::from(path));
        }

        Self {
            kvm_device: PathBuf::from("/dev/kvm"),
            runtime_search_dirs,
            libkrun_candidates,
        }
    }
}

/// Validates that `/dev/kvm` is accessible for R/W, the `krun` OCI runtime binary exists, and
/// `libkrun.so.1` is installed before launching a `CroftKind::Microvm` sandbox.
pub fn verify_microvm_preflight(oci_runtime: &str, cfg: &MicrovmPreflightConfig) -> Result<()> {
    if !cfg.kvm_device.exists() {
        bail!(
            "microvm preflight failed: KVM device '{}' does not exist",
            cfg.kvm_device.display()
        );
    }
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&cfg.kvm_device)
        .with_context(|| {
            format!(
                "microvm preflight failed: KVM device '{}' is not readable/writable by current user",
                cfg.kvm_device.display()
            )
        })?;

    let runtime_path = Path::new(oci_runtime);
    let runtime_found = if runtime_path.is_absolute() {
        is_executable_file(runtime_path)
    } else {
        cfg.runtime_search_dirs
            .iter()
            .map(|d| d.join(oci_runtime))
            .any(|p| is_executable_file(&p))
    };
    if !runtime_found {
        bail!(
            "microvm preflight failed: OCI runtime '{oci_runtime}' not found on PATH (install crun-krun / krun)"
        );
    }

    let libkrun_found = cfg.libkrun_candidates.iter().any(|p| p.exists());
    if !libkrun_found {
        bail!(
            "microvm preflight failed: 'libkrun.so.1' not found in system library paths (install libkrun)"
        );
    }

    Ok(())
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        (meta.permissions().mode() & 0o111) != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Proxy bridge leg inside `NetnsBridgeSpec` forwarding guest TSI TCP (`127.0.0.1:15051`)
/// to `fenod`'s host-netns `ConnectAllowlistProxy` Unix socket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetnsProxyBridgeSpec {
    pub tcp_listen: SocketAddr,
    pub host_unix: PathBuf,
}

/// Cross-namespace Unix<->TCP bridge specification executed via `nsenter -U --preserve-credentials -n`
/// for airgapped (`--network=none`) `libkrun` TSI MicroVMs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetnsBridgeSpec {
    pub rpc_unix: PathBuf,
    pub rpc_tcp: SocketAddr,
    pub proxy_bridge: Option<NetnsProxyBridgeSpec>,
}

impl NetnsBridgeSpec {
    pub fn to_bridge_args(&self) -> Vec<String> {
        let mut args = vec![
            "__netns-bridge".to_string(),
            "--rpc-unix".to_string(),
            self.rpc_unix.display().to_string(),
            "--rpc-tcp".to_string(),
            self.rpc_tcp.to_string(),
        ];
        if let Some(proxy) = &self.proxy_bridge {
            args.push("--proxy-tcp-listen".to_string());
            args.push(proxy.tcp_listen.to_string());
            args.push("--proxy-unix".to_string());
            args.push(proxy.host_unix.display().to_string());
        }
        args
    }
}

/// Complete, inspectable `podman run` invocation specification generated by `PodmanCroftManager`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PodmanRunSpec {
    pub container_name: String,
    /// Arguments passed to `podman` (starting with `"run"`, `"-d"`, ...).
    pub argv: Vec<String>,
    /// Host-side endpoint used by `CroftTransport` to reach `feno-croft`.
    pub rpc_endpoint: CroftEndpoint,
    /// Guest-facing allowlist proxy endpoint when `network_mode == NetworkMode::Allowlist`.
    pub proxy_endpoint: Option<ProxyEndpointSpec>,
    pub network_plan: NetworkPlan,
    /// Cross-namespace IPC bridge specification for airgapped `libkrun` TSI MicroVMs.
    pub netns_bridge: Option<NetnsBridgeSpec>,
}

impl PodmanRunSpec {
    pub(crate) fn add_acp_options(&mut self, opts: &AcpCroftOptions) -> Result<()> {
        let image_pos = self
            .argv
            .iter()
            .position(|arg| arg == "--listen")
            .and_then(|listen_idx| listen_idx.checked_sub(2))
            .unwrap_or(self.argv.len());

        let mut mount_args = Vec::new();
        for (host, guest) in &opts.ro_mounts {
            if host.exists() {
                let src = host.to_str().context("ACP ro_mount path must be UTF-8")?;
                if src.contains(':') {
                    bail!("ACP ro_mount path contains ':': {src}");
                }
                mount_args.push("--volume".to_string());
                mount_args.push(format!("{src}:{guest}:ro,nosuid,nodev"));
            }
        }
        for (host, guest, readonly) in &opts.config_mounts {
            if host.exists() {
                let src = host
                    .to_str()
                    .context("ACP config_mount path must be UTF-8")?;
                if src.contains(':') {
                    bail!("ACP config_mount path contains ':': {src}");
                }
                mount_args.push("--volume".to_string());
                if *readonly {
                    mount_args.push(format!("{src}:{guest}:ro,nosuid,nodev"));
                } else {
                    mount_args.push(format!("{src}:{guest}:rw,nosuid,nodev"));
                }
            }
        }
        if let Some(ref bridge_sock) = opts.host_bridge_socket {
            let src = bridge_sock
                .to_str()
                .context("ACP host_bridge_socket path must be UTF-8")?;
            mount_args.push("--volume".to_string());
            mount_args.push(format!("{src}:/run/feno/bridge.sock:rw"));
        }

        if !mount_args.is_empty() {
            self.argv.splice(image_pos..image_pos, mount_args);
        }

        if opts.host_bridge_socket.is_some() {
            self.argv.push("--host-bridge".to_string());
            self.argv.push("unix:///run/feno/bridge.sock".to_string());
        }
        Ok(())
    }
}

struct AllocatedRpcBinding {
    host_endpoint: CroftEndpoint,
    guest_listen_uri: String,
    mount_ipc_dir: Option<PathBuf>,
    publish_arg: Option<String>,
    netns_bridge: Option<NetnsBridgeSpec>,
}

#[derive(Debug, Clone)]
struct CachedAgentTools {
    result: ToolsListResult,
    expires_at: Instant,
}

struct ActiveProxyServer {
    guest_endpoint: ProxyEndpointSpec,
    cancel: CancellationToken,
    handle: JoinHandle<()>,
}

struct PrimaryCroftInstance {
    container_name: String,
    transport: Arc<CroftTransport>,
    ipc_dir: Option<PathBuf>,
    netns_bridge: Option<Child>,
    native_child: Option<Child>,
    spawned_container: bool,
    skill_mounts: Vec<(PathBuf, String)>,
}

struct EphemeralWorkerInstance {
    container_name: String,
    transport: Arc<CroftTransport>,
    ipc_dir: Option<PathBuf>,
    netns_bridge: Mutex<Option<Child>>,
    native_child: Mutex<Option<Child>>,
    spawned_container: bool,
    _permit: OwnedSemaphorePermit,
}

struct AcpCroftInstance {
    container_name: String,
    transport: Arc<CroftTransport>,
    ipc_dir: Option<PathBuf>,
    netns_bridge: Mutex<Option<Child>>,
    native_child: Mutex<Option<Child>>,
    spawned_container: bool,
    _permit: Option<OwnedSemaphorePermit>,
}

struct AgentCroftSlot {
    agent_id: String,
    config: CroftConfig,
    agent: AgentConfig,
    /// Serializes all `Mutating` runs and lazy primary container lifecycle for this agent.
    primary_mutex: Mutex<()>,
    primary_instance: Mutex<Option<PrimaryCroftInstance>>,
    /// Caps concurrent `Readonly` ephemeral workers per agent (`max_ephemeral_workers`).
    ephemeral_semaphore: Arc<Semaphore>,
    /// Serializes lazy ephemeral worker creation per `run_id` while allowing concurrent runs.
    ephemeral_init_mutex: Mutex<()>,
    ephemeral_workers: Mutex<HashMap<String, Arc<EphemeralWorkerInstance>>>,
    /// Run-scoped ACP sandbox instances (both `Mutating` and `Readonly`), cleaned up in `release_run`.
    acp_workers: Mutex<HashMap<String, Arc<AcpCroftInstance>>>,
    /// Shared per-agent `ConnectAllowlistProxy` when `network_mode == NetworkMode::Allowlist`.
    proxy_server: Mutex<Option<ActiveProxyServer>>,
    /// Agent-level `ToolsListResult` cache honoring `ttlMs` across both `Mutating` and `Readonly` runs.
    tools_cache: RwLock<Option<CachedAgentTools>>,
    /// Optional pre-attached local endpoint for in-process testing without spawning `podman`.
    local_endpoint: StdRwLock<Option<CroftEndpoint>>,
}

fn append_skill_mounts(argv: &mut Vec<String>, skills: &[(PathBuf, String)]) -> Result<()> {
    for (source, target) in skills {
        let source = source.to_str().context("skill mount path must be UTF-8")?;
        if source.contains(':') {
            bail!("skill mount path contains ':': {source}");
        }
        argv.push("--volume".into());
        argv.push(format!("{source}:{target}:ro,nosuid,nodev"));
    }
    Ok(())
}

/// Manages persistent primary crofts (`Mutating`) and ephemeral read-only worker crofts (`Readonly`)
/// across zero-image OS-native sandboxes (`bwrap` / Seatbelt), rootless Podman (`crun`) containers,
/// and `libkrun` (`krun`) KVM MicroVMs.
pub struct PodmanCroftManager {
    workspace_root: PathBuf,
    socket_dir: PathBuf,
    guest_binary_path: StdRwLock<Option<PathBuf>>,
    platform_paths: feno_protocol::paths::PlatformPaths,
    agents: StdRwLock<HashMap<String, Arc<AgentCroftSlot>>>,
    runner: Arc<dyn CommandRunner>,
    dns_resolver: Arc<dyn DnsResolver>,
    native_platform: Option<NativePlatformKind>,
    microvm_ipc_mode: MicrovmIpcMode,
    preflight_cfg: MicrovmPreflightConfig,
    skip_preflight: bool,
    next_tsi_port: AtomicU16,
    startup_timeout: Duration,
    tool_timeout: Duration,
    cmd_timeout: Duration,
    active_primary: AtomicUsize,
    active_ephemeral: AtomicUsize,
}

impl PodmanCroftManager {
    pub fn from_config(cfg: &FenoConfig) -> Result<Self> {
        let workspace_root = expand_path(&cfg.daemon.worktree_dir);
        let socket_dir = expand_path(&cfg.daemon.socket_dir);
        let manager = Self::new(workspace_root, socket_dir, cfg.agents.clone())?;
        if cfg
            .agents
            .iter()
            .any(|agent| matches!(agent.croft.kind, CroftKind::Podman | CroftKind::Microvm))
        {
            *manager.guest_binary_path.write().unwrap() =
                feno_protocol::paths::PlatformPaths::guest_binary()?;
        }
        Ok(manager)
    }

    fn build_agent_slot(agent: AgentConfig) -> Result<Arc<AgentCroftSlot>> {
        if agent.croft.kind == CroftKind::Kvm {
            bail!(
                "agent '{}' uses croft.kind = 'kvm' which is reserved for v2",
                agent.id
            );
        }
        let max_workers = agent.croft.max_ephemeral_workers.max(1);
        Ok(Arc::new(AgentCroftSlot {
            agent_id: agent.id.clone(),
            config: agent.croft.clone(),
            agent,
            primary_mutex: Mutex::new(()),
            primary_instance: Mutex::new(None),
            ephemeral_semaphore: Arc::new(Semaphore::new(max_workers)),
            ephemeral_init_mutex: Mutex::new(()),
            ephemeral_workers: Mutex::new(HashMap::new()),
            acp_workers: Mutex::new(HashMap::new()),
            proxy_server: Mutex::new(None),
            tools_cache: RwLock::new(None),
            local_endpoint: StdRwLock::new(None),
        }))
    }

    pub fn reload_config(&self, cfg: &FenoConfig) -> Result<()> {
        if cfg
            .agents
            .iter()
            .any(|agent| matches!(agent.croft.kind, CroftKind::Podman | CroftKind::Microvm))
            && self.guest_binary_path.read().unwrap().is_none()
        {
            *self.guest_binary_path.write().unwrap() =
                feno_protocol::paths::PlatformPaths::guest_binary()?;
        }
        let existing = self.agents.read().unwrap().clone();
        let mut next = HashMap::with_capacity(cfg.agents.len());
        for agent in &cfg.agents {
            if let Some(prev) = existing.get(&agent.id)
                && prev.config == agent.croft
                && prev.agent.skills == agent.skills
                && prev.agent.repos == agent.repos
            {
                next.insert(agent.id.clone(), Arc::clone(prev));
            } else {
                next.insert(agent.id.clone(), Self::build_agent_slot(agent.clone())?);
            }
        }
        *self.agents.write().unwrap() = next;
        Ok(())
    }

    pub fn new(
        workspace_root: PathBuf,
        socket_dir: PathBuf,
        agent_configs: Vec<AgentConfig>,
    ) -> Result<Self> {
        let mut agents = HashMap::with_capacity(agent_configs.len());
        for agent in agent_configs {
            let id = agent.id.clone();
            agents.insert(id, Self::build_agent_slot(agent)?);
        }

        let default_ipc = MicrovmIpcMode::default();
        let initial_port = match default_ipc {
            MicrovmIpcMode::TsiTcp { base_port } => base_port,
            #[cfg(target_os = "linux")]
            MicrovmIpcMode::Vsock { .. } => 25050,
        };

        Ok(Self {
            workspace_root,
            socket_dir,
            guest_binary_path: StdRwLock::new(None),
            platform_paths: feno_protocol::paths::PlatformPaths::discover(),
            agents: StdRwLock::new(agents),
            runner: Arc::new(SystemCommandRunner),
            dns_resolver: Arc::new(SystemDnsResolver),
            native_platform: None,
            microvm_ipc_mode: default_ipc,
            preflight_cfg: MicrovmPreflightConfig::default(),
            skip_preflight: false,
            next_tsi_port: AtomicU16::new(initial_port),
            startup_timeout: Duration::from_secs(20),
            tool_timeout: Duration::from_secs(300),
            cmd_timeout: Duration::from_secs(30),
            active_primary: AtomicUsize::new(0),
            active_ephemeral: AtomicUsize::new(0),
        })
    }

    pub fn with_platform_paths(mut self, paths: feno_protocol::paths::PlatformPaths) -> Self {
        self.platform_paths = paths;
        self
    }

    pub fn with_guest_binary_path(self, binary: &Path) -> Result<Self> {
        if !feno_protocol::paths::is_static_linux_guest(binary) {
            bail!(
                "guest binary is not a static Linux executable for this architecture: {}",
                binary.display()
            );
        }
        *self.guest_binary_path.write().unwrap() = Some(binary.canonicalize()?);
        Ok(self)
    }

    pub fn with_runner(mut self, runner: Arc<dyn CommandRunner>) -> Self {
        self.runner = runner;
        self
    }

    pub fn with_dns_resolver(mut self, resolver: Arc<dyn DnsResolver>) -> Self {
        self.dns_resolver = resolver;
        self
    }

    pub fn with_native_platform(mut self, platform: NativePlatformKind) -> Self {
        self.native_platform = Some(platform);
        self
    }

    pub fn with_microvm_ipc_mode(mut self, mode: MicrovmIpcMode) -> Self {
        if let MicrovmIpcMode::TsiTcp { base_port } = mode {
            self.next_tsi_port.store(base_port, Ordering::Relaxed);
        }
        self.microvm_ipc_mode = mode;
        self
    }

    pub fn with_preflight_config(mut self, cfg: MicrovmPreflightConfig) -> Self {
        self.preflight_cfg = cfg;
        self
    }

    pub fn with_skip_preflight(mut self, skip: bool) -> Self {
        self.skip_preflight = skip;
        self
    }

    pub fn with_startup_timeout(mut self, timeout: Duration) -> Self {
        self.startup_timeout = timeout;
        self
    }

    pub fn with_tool_timeout(mut self, timeout: Duration) -> Self {
        self.tool_timeout = timeout;
        self
    }

    /// Attaches an already-listening `CroftEndpoint` (e.g. an in-process mock MCP Unix/TCP server)
    /// for `agent_id`, enabling full `CroftManager` concurrency, filtering, and RPC testing without
    /// requiring a built container image.
    pub fn attach_local_endpoint(&self, agent_id: &str, endpoint: CroftEndpoint) -> Result<()> {
        let slot = self.agent_slot(agent_id)?;
        *slot.local_endpoint.write().unwrap() = Some(endpoint);
        Ok(())
    }

    fn agent_slot(&self, agent_id: &str) -> Result<Arc<AgentCroftSlot>> {
        self.agents
            .read()
            .unwrap()
            .get(agent_id)
            .cloned()
            .ok_or_else(|| anyhow!("unknown agent '{agent_id}' in PodmanCroftManager"))
    }

    pub fn primary_workspace_dir(&self, agent_id: &str) -> PathBuf {
        self.workspace_root
            .join(sanitize_identifier(agent_id))
            .join("workspace")
    }

    pub fn agent_cache_dir(&self, agent_id: &str) -> PathBuf {
        self.workspace_root
            .join(sanitize_identifier(agent_id))
            .join("cache")
    }

    pub fn primary_ipc_dir(&self, agent_id: &str) -> PathBuf {
        self.socket_dir
            .join(format!("p-{}", short_ipc_hash(agent_id)))
    }

    pub fn ephemeral_ipc_dir(&self, agent_id: &str, run_id: &str) -> PathBuf {
        self.socket_dir
            .join(format!("e-{}", short_ipc_hash(&format!("{agent_id}:{run_id}"))))
    }

    pub fn agent_proxy_socket_path(&self, agent_id: &str) -> PathBuf {
        self.socket_dir
            .join(format!("x-{}.sock", short_ipc_hash(agent_id)))
    }

    /// Builds the complete `podman run` specification for an agent's persistent `Mutating` primary croft.
    pub fn build_primary_run_spec(&self, agent_id: &str) -> Result<PodmanRunSpec> {
        let slot = self.agent_slot(agent_id)?;
        let proxy_ep = self.default_proxy_spec_for(&slot);
        self.build_primary_run_spec_with_proxy(&slot, proxy_ep.as_ref())
    }

    /// Builds the complete `podman run` specification for an agent's ephemeral `Readonly` worker croft.
    pub fn build_ephemeral_run_spec(
        &self,
        agent_id: &str,
        run_id: &str,
        readonly_worktree: &Path,
    ) -> Result<PodmanRunSpec> {
        let slot = self.agent_slot(agent_id)?;
        let proxy_ep = self.default_proxy_spec_for(&slot);
        self.build_ephemeral_run_spec_with_proxy(
            &slot,
            run_id,
            readonly_worktree,
            proxy_ep.as_ref(),
        )
    }

    /// Builds the complete OS-native (`bwrap` / Seatbelt) sandbox specification for an agent's
    /// persistent `Mutating` primary croft (`croft.kind = "native"`).
    pub fn build_primary_native_run_spec(&self, agent_id: &str) -> Result<NativeRunSpec> {
        let slot = self.agent_slot(agent_id)?;
        let proxy_ep = self.default_proxy_spec_for(&slot);
        self.build_primary_native_run_spec_with_proxy(&slot, proxy_ep.as_ref())
    }

    /// Builds the complete OS-native (`bwrap` / Seatbelt) sandbox specification for an agent's
    /// ephemeral `Readonly` worker croft (`croft.kind = "native"`).
    pub fn build_ephemeral_native_run_spec(
        &self,
        agent_id: &str,
        run_id: &str,
        readonly_worktree: &Path,
    ) -> Result<NativeRunSpec> {
        let slot = self.agent_slot(agent_id)?;
        let proxy_ep = self.default_proxy_spec_for(&slot);
        self.build_ephemeral_native_run_spec_with_proxy(
            &slot,
            run_id,
            readonly_worktree,
            proxy_ep.as_ref(),
        )
    }

    fn effective_native_platform(&self) -> Result<NativePlatformKind> {
        match self.native_platform {
            Some(p) => Ok(p),
            None => NativePlatformKind::current_host(),
        }
    }

    fn build_primary_native_run_spec_with_proxy(
        &self,
        slot: &AgentCroftSlot,
        proxy_endpoint: Option<&ProxyEndpointSpec>,
    ) -> Result<NativeRunSpec> {
        let platform = self.effective_native_platform()?;
        let feno_croft_bin = resolve_feno_croft_binary(&slot.config)?;
        let safe_agent = sanitize_identifier(&slot.agent_id);
        let instance_name = format!("feno-{safe_agent}-primary");
        let workspace_dir = self.primary_workspace_dir(&slot.agent_id);
        let cache_dir = self.agent_cache_dir(&slot.agent_id);
        let ipc_dir = self.primary_ipc_dir(&slot.agent_id);

        let mut spec = build_native_run_spec(
            platform,
            instance_name,
            &slot.config,
            RunMode::Mutating,
            &feno_croft_bin,
            &workspace_dir,
            &cache_dir,
            &ipc_dir,
            proxy_endpoint,
        )?;
        spec.add_skill_mounts(&self.skill_mounts(slot, RunMode::Mutating)?);
        Ok(spec)
    }

    fn build_ephemeral_native_run_spec_with_proxy(
        &self,
        slot: &AgentCroftSlot,
        run_id: &str,
        readonly_worktree: &Path,
        proxy_endpoint: Option<&ProxyEndpointSpec>,
    ) -> Result<NativeRunSpec> {
        let platform = self.effective_native_platform()?;
        let feno_croft_bin = resolve_feno_croft_binary(&slot.config)?;
        let safe_agent = sanitize_identifier(&slot.agent_id);
        let safe_run = sanitize_identifier(run_id);
        let instance_name = format!("feno-{safe_agent}-ro-{safe_run}");
        let cache_dir = self.agent_cache_dir(&slot.agent_id);
        let ipc_dir = self.ephemeral_ipc_dir(&slot.agent_id, run_id);

        let mut spec = build_native_run_spec(
            platform,
            instance_name,
            &slot.config,
            RunMode::Readonly,
            &feno_croft_bin,
            readonly_worktree,
            &cache_dir,
            &ipc_dir,
            proxy_endpoint,
        )?;
        spec.add_skill_mounts(&self.skill_mounts(slot, RunMode::Readonly)?);
        Ok(spec)
    }

    fn default_proxy_spec_for(&self, slot: &AgentCroftSlot) -> Option<ProxyEndpointSpec> {
        if slot.config.network_mode != NetworkMode::Allowlist {
            return None;
        }
        match slot.config.kind {
            CroftKind::Podman | CroftKind::Native => Some(ProxyEndpointSpec::Unix {
                host_path: self.agent_proxy_socket_path(&slot.agent_id),
            }),
            CroftKind::Microvm => match self.microvm_ipc_mode {
                MicrovmIpcMode::TsiTcp { .. } => Some(ProxyEndpointSpec::Tcp(SocketAddr::V4(
                    SocketAddrV4::new(Ipv4Addr::LOCALHOST, MICROVM_GUEST_PROXY_PORT),
                ))),
                #[cfg(target_os = "linux")]
                MicrovmIpcMode::Vsock { proxy_port, .. } => {
                    Some(ProxyEndpointSpec::Vsock { port: proxy_port })
                }
            },
            CroftKind::Kvm => None,
        }
    }

    fn uses_host_ipc_dir(&self, slot: &AgentCroftSlot) -> bool {
        match slot.config.kind {
            CroftKind::Podman => true,
            CroftKind::Microvm => match self.microvm_ipc_mode {
                MicrovmIpcMode::TsiTcp { .. } => matches!(
                    slot.config.network_mode,
                    NetworkMode::None | NetworkMode::Allowlist
                ),
                #[cfg(target_os = "linux")]
                MicrovmIpcMode::Vsock { .. } => false,
            },
            CroftKind::Kvm => false,
            CroftKind::Native => true,
        }
    }

    fn allocate_available_loopback_port(&self) -> u16 {
        for _ in 0..64 {
            let candidate = self.next_tsi_port.fetch_add(1, Ordering::Relaxed);
            if candidate >= 1024
                && std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, candidate)).is_ok()
            {
                return candidate;
            }
        }
        std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .and_then(|l| l.local_addr())
            .map(|a| a.port())
            .unwrap_or_else(|_| self.next_tsi_port.fetch_add(1, Ordering::Relaxed))
    }

    fn allocate_rpc_binding(
        &self,
        slot: &AgentCroftSlot,
        ipc_dir: &Path,
        proxy_endpoint: Option<&ProxyEndpointSpec>,
    ) -> AllocatedRpcBinding {
        match slot.config.kind {
            CroftKind::Podman => {
                let host_rpc = ipc_dir.join("rpc.sock");
                AllocatedRpcBinding {
                    host_endpoint: CroftEndpoint::Unix(host_rpc),
                    guest_listen_uri: "unix:///run/feno/rpc.sock".to_string(),
                    mount_ipc_dir: Some(ipc_dir.to_path_buf()),
                    publish_arg: None,
                    netns_bridge: None,
                }
            }
            CroftKind::Microvm => match self.microvm_ipc_mode {
                MicrovmIpcMode::TsiTcp { .. } => match slot.config.network_mode {
                    NetworkMode::None | NetworkMode::Allowlist => {
                        let rpc_unix = ipc_dir.join("rpc.sock");
                        let rpc_tcp = SocketAddr::V4(SocketAddrV4::new(
                            Ipv4Addr::LOCALHOST,
                            MICROVM_GUEST_RPC_PORT,
                        ));
                        let proxy_bridge = match (slot.config.network_mode, proxy_endpoint) {
                            (NetworkMode::Allowlist, Some(ProxyEndpointSpec::Tcp(listen_addr))) => {
                                Some(NetnsProxyBridgeSpec {
                                    tcp_listen: *listen_addr,
                                    host_unix: self.agent_proxy_socket_path(&slot.agent_id),
                                })
                            }
                            _ => None,
                        };
                        AllocatedRpcBinding {
                            host_endpoint: CroftEndpoint::Unix(rpc_unix.clone()),
                            guest_listen_uri: format!("tcp://{rpc_tcp}"),
                            mount_ipc_dir: None,
                            publish_arg: None,
                            netns_bridge: Some(NetnsBridgeSpec {
                                rpc_unix,
                                rpc_tcp,
                                proxy_bridge,
                            }),
                        }
                    }
                    NetworkMode::PublicOnly | NetworkMode::Unrestricted => {
                        let host_port = self.allocate_available_loopback_port();
                        let host_addr =
                            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, host_port));
                        AllocatedRpcBinding {
                            host_endpoint: CroftEndpoint::Tcp(host_addr),
                            guest_listen_uri: format!("tcp://0.0.0.0:{MICROVM_GUEST_RPC_PORT}"),
                            mount_ipc_dir: None,
                            publish_arg: Some(format!(
                                "127.0.0.1:{host_port}:{MICROVM_GUEST_RPC_PORT}"
                            )),
                            netns_bridge: None,
                        }
                    }
                },
                #[cfg(target_os = "linux")]
                MicrovmIpcMode::Vsock {
                    cid, rpc_port, ..
                } => AllocatedRpcBinding {
                    host_endpoint: CroftEndpoint::Vsock {
                        cid,
                        port: rpc_port,
                    },
                    guest_listen_uri: format!("vsock://{rpc_port}"),
                    mount_ipc_dir: None,
                    publish_arg: None,
                    netns_bridge: None,
                },
            },
            CroftKind::Kvm => unreachable!("validated at construction"),
            CroftKind::Native => unreachable!("handled by native croft driver"),
        }
    }

    fn build_primary_run_spec_with_proxy(
        &self,
        slot: &AgentCroftSlot,
        proxy_endpoint: Option<&ProxyEndpointSpec>,
    ) -> Result<PodmanRunSpec> {
        let safe_agent = sanitize_identifier(&slot.agent_id);
        let container_name = format!("feno-{safe_agent}-primary");
        let workspace_dir = self.primary_workspace_dir(&slot.agent_id);
        let cache_dir = self.agent_cache_dir(&slot.agent_id);
        let ipc_dir = self.primary_ipc_dir(&slot.agent_id);

        let rpc_binding = self.allocate_rpc_binding(slot, &ipc_dir, proxy_endpoint);
        let network_plan =
            build_network_args(slot.config.kind, slot.config.network_mode, proxy_endpoint)?;

        let mut argv = vec![
            "run".to_string(),
            "-d".to_string(),
            "--name".to_string(),
            container_name.clone(),
        ];
        append_common_sandbox_args(&mut argv, &slot.config, &network_plan);
        if let Some(publish) = rpc_binding.publish_arg {
            argv.push("--publish".to_string());
            argv.push(publish);
        }

        argv.push("--volume".to_string());
        argv.push(format!("{}:/workspace:rw", workspace_dir.display()));
        argv.push("--volume".to_string());
        argv.push(format!("{}:/cache:rw", cache_dir.display()));
        if let Some(ipc) = rpc_binding.mount_ipc_dir {
            argv.push("--volume".to_string());
            argv.push(format!("{}:/run/feno:rw", ipc.display()));
        }
        append_skill_mounts(&mut argv, &self.skill_mounts(slot, RunMode::Mutating)?)?;

        let guest_binary = self.guest_binary_path.read().unwrap().clone();
        append_guest_entrypoint_args(
            &mut argv,
            &slot.config,
            &rpc_binding.guest_listen_uri,
            &network_plan,
            guest_binary.as_deref(),
        )?;

        Ok(PodmanRunSpec {
            container_name,
            argv,
            rpc_endpoint: rpc_binding.host_endpoint,
            proxy_endpoint: proxy_endpoint.cloned(),
            network_plan,
            netns_bridge: rpc_binding.netns_bridge,
        })
    }

    fn build_ephemeral_run_spec_with_proxy(
        &self,
        slot: &AgentCroftSlot,
        run_id: &str,
        readonly_worktree: &Path,
        proxy_endpoint: Option<&ProxyEndpointSpec>,
    ) -> Result<PodmanRunSpec> {
        let safe_agent = sanitize_identifier(&slot.agent_id);
        let safe_run = sanitize_identifier(run_id);
        let container_name = format!("feno-{safe_agent}-ro-{safe_run}");
        let cache_dir = self.agent_cache_dir(&slot.agent_id);
        let ipc_dir = self.ephemeral_ipc_dir(&slot.agent_id, run_id);

        let rpc_binding = self.allocate_rpc_binding(slot, &ipc_dir, proxy_endpoint);
        let network_plan =
            build_network_args(slot.config.kind, slot.config.network_mode, proxy_endpoint)?;

        let mut argv = vec![
            "run".to_string(),
            "-d".to_string(),
            "--rm".to_string(),
            "--name".to_string(),
            container_name.clone(),
            "--read-only".to_string(),
            "--tmpfs".to_string(),
            "/tmp:rw,noexec,size=1G".to_string(),
        ];
        append_common_sandbox_args(&mut argv, &slot.config, &network_plan);
        if let Some(publish) = rpc_binding.publish_arg {
            argv.push("--publish".to_string());
            argv.push(publish);
        }

        argv.push("--volume".to_string());
        argv.push(format!("{}:/workspace:ro", readonly_worktree.display()));
        argv.push("--volume".to_string());
        argv.push(format!("{}:/cache:ro", cache_dir.display()));
        if let Some(ipc) = rpc_binding.mount_ipc_dir {
            argv.push("--volume".to_string());
            argv.push(format!("{}:/run/feno:rw", ipc.display()));
        }
        append_skill_mounts(&mut argv, &self.skill_mounts(slot, RunMode::Readonly)?)?;

        let guest_binary = self.guest_binary_path.read().unwrap().clone();
        append_guest_entrypoint_args(
            &mut argv,
            &slot.config,
            &rpc_binding.guest_listen_uri,
            &network_plan,
            guest_binary.as_deref(),
        )?;

        Ok(PodmanRunSpec {
            container_name,
            argv,
            rpc_endpoint: rpc_binding.host_endpoint,
            proxy_endpoint: proxy_endpoint.cloned(),
            network_plan,
            netns_bridge: rpc_binding.netns_bridge,
        })
    }

    async fn ensure_allowlist_proxy(
        &self,
        slot: &AgentCroftSlot,
    ) -> Result<Option<ProxyEndpointSpec>> {
        if slot.config.network_mode != NetworkMode::Allowlist {
            return Ok(None);
        }

        let mut guard = slot.proxy_server.lock().await;
        if let Some(existing) = guard.as_ref() {
            return Ok(Some(existing.guest_endpoint.clone()));
        }

        let proxy = Arc::new(
            ConnectAllowlistProxy::new(slot.config.allowed_domains.clone())
                .with_resolver(Arc::clone(&self.dns_resolver)),
        );
        let cancel = CancellationToken::new();

        let (guest_endpoint, handle) = match slot.config.kind {
            CroftKind::Podman | CroftKind::Native => {
                let sock_path = self.agent_proxy_socket_path(&slot.agent_id);
                let h = proxy.serve_unix(&sock_path, cancel.clone())?;
                (
                    ProxyEndpointSpec::Unix {
                        host_path: sock_path,
                    },
                    h,
                )
            }
            CroftKind::Microvm => match self.microvm_ipc_mode {
                MicrovmIpcMode::TsiTcp { .. } => {
                    // Bind ConnectAllowlistProxy on a 0600 host Unix socket inside `fenod`'s host
                    // network namespace (retaining full host DNS + outbound internet access), while
                    // `__netns-bridge` forwards `127.0.0.1:15051` inside `krun`'s `--network=none`
                    // namespace to this Unix socket.
                    let sock_path = self.agent_proxy_socket_path(&slot.agent_id);
                    let h = proxy.serve_unix(&sock_path, cancel.clone())?;
                    let guest_tsi = SocketAddr::V4(SocketAddrV4::new(
                        Ipv4Addr::LOCALHOST,
                        MICROVM_GUEST_PROXY_PORT,
                    ));
                    (ProxyEndpointSpec::Tcp(guest_tsi), h)
                }
                #[cfg(target_os = "linux")]
                MicrovmIpcMode::Vsock { proxy_port, .. } => {
                    let (bound_port, h) = proxy.serve_vsock(
                        tokio_vsock::VMADDR_CID_ANY,
                        proxy_port,
                        cancel.clone(),
                    )?;
                    (ProxyEndpointSpec::Vsock { port: bound_port }, h)
                }
            },
            CroftKind::Kvm => bail!("CroftKind::Kvm is reserved for v2"),
        };

        *guard = Some(ActiveProxyServer {
            guest_endpoint: guest_endpoint.clone(),
            cancel,
            handle,
        });
        Ok(Some(guest_endpoint))
    }

    async fn check_runtime_preflight(&self, config: &CroftConfig) -> Result<()> {
        if self.skip_preflight {
            return Ok(());
        }
        match config.kind {
            CroftKind::Podman => Ok(()),
            CroftKind::Microvm => {
                let runtime = config.effective_oci_runtime().unwrap_or("krun");
                verify_microvm_preflight(runtime, &self.preflight_cfg)
            }
            CroftKind::Native => {
                let platform = self.effective_native_platform()?;
                verify_native_preflight(
                    platform,
                    config.network_mode,
                    self.runner.as_ref(),
                    self.cmd_timeout,
                )
                .await
            }
            CroftKind::Kvm => bail!("CroftKind::Kvm is reserved for v2"),
        }
    }

    async fn spawn_native_and_wait_ready(
        &self,
        spec: &NativeRunSpec,
    ) -> Result<(Arc<CroftTransport>, Child)> {
        let child = spawn_native_sandbox(spec)?;
        let transport = Arc::new(CroftTransport::new(spec.rpc_endpoint.clone()));
        let mut child_opt = Some(child);
        if let Err(err) = self
            .wait_until_ping_ready(&transport, &mut child_opt, "native sandbox")
            .await
        {
            if let Some(mut c) = child_opt {
                stop_native_child(&mut c).await;
            }
            return Err(err.context(format!(
                "native croft '{}' failed readiness check",
                spec.instance_name
            )));
        }
        let child = child_opt.expect("native sandbox child present after readiness check");
        Ok((transport, child))
    }

    async fn spawn_and_wait_ready(
        &self,
        spec: &PodmanRunSpec,
    ) -> Result<(Arc<CroftTransport>, Option<Child>)> {
        let out = self
            .runner
            .run("podman", &spec.argv, None, self.cmd_timeout)
            .await
            .with_context(|| {
                format!(
                    "failed invoking podman run for container '{}'",
                    spec.container_name
                )
            })?;
        if !out.success() {
            bail!(
                "podman run failed for '{}' (exit {}): {}",
                spec.container_name,
                out.status_code,
                out.stderr.trim()
            );
        }

        if spec.network_plan.requires_public_only_firewall
            && let Err(err) = self.apply_public_only_firewall(&spec.container_name).await
        {
            let _ = self.force_remove_container(&spec.container_name).await;
            return Err(err);
        }

        let mut bridge_child = if let Some(bridge_spec) = &spec.netns_bridge {
            match self
                .maybe_spawn_netns_bridge(&spec.container_name, bridge_spec)
                .await
            {
                Ok(child) => child,
                Err(err) => {
                    let _ = self.force_remove_container(&spec.container_name).await;
                    return Err(err);
                }
            }
        } else {
            None
        };

        let transport = Arc::new(CroftTransport::new(spec.rpc_endpoint.clone()));
        if let Err(err) = self
            .wait_until_ping_ready(&transport, &mut bridge_child, "__netns-bridge")
            .await
        {
            if let Some(mut child) = bridge_child {
                stop_bridge_child(&mut child).await;
            }
            let _ = self.force_remove_container(&spec.container_name).await;
            return Err(err.context(format!(
                "croft container '{}' failed readiness check",
                spec.container_name
            )));
        }

        Ok((transport, bridge_child))
    }

    async fn inspect_container_pid(&self, container_name: &str) -> Result<u32> {
        let inspect_args = vec![
            "inspect".to_string(),
            "--format".to_string(),
            "{{.State.Pid}}".to_string(),
            container_name.to_string(),
        ];
        let inspect = self
            .runner
            .run("podman", &inspect_args, None, self.cmd_timeout)
            .await?;
        if !inspect.success() {
            bail!(
                "failed inspecting PID for container '{container_name}': {}",
                inspect.stderr.trim()
            );
        }
        let pid: u32 = inspect.stdout.trim().parse().with_context(|| {
            format!(
                "invalid container PID '{}' for '{container_name}'",
                inspect.stdout.trim()
            )
        })?;
        if pid == 0 {
            bail!("container '{container_name}' exited before namespace setup");
        }
        Ok(pid)
    }

    async fn maybe_spawn_netns_bridge(
        &self,
        container_name: &str,
        bridge_spec: &NetnsBridgeSpec,
    ) -> Result<Option<Child>> {
        if !self.runner.supports_live_netns() {
            return Ok(None);
        }
        let pid = self.inspect_container_pid(container_name).await?;
        let netns_path = format!("/proc/{pid}/ns/net");
        if !Path::new(&netns_path).exists() {
            return Ok(None);
        }

        let fenod_exe = resolve_fenod_executable()?;
        let mut ns_args = vec![
            "-U".to_string(),
            "--preserve-credentials".to_string(),
            "-n".to_string(),
            "-t".to_string(),
            pid.to_string(),
            "--".to_string(),
            fenod_exe.display().to_string(),
        ];
        ns_args.extend(bridge_spec.to_bridge_args());

        let mut cmd = Command::new("nsenter");
        cmd.args(&ns_args)
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        for key in HOST_PODMAN_SAFE_ENV_KEYS {
            if let Ok(val) = std::env::var(key) {
                cmd.env(key, val);
            }
        }

        let child = cmd.spawn().with_context(|| {
            format!("failed spawning nsenter __netns-bridge for '{container_name}' (pid {pid})")
        })?;
        Ok(Some(child))
    }

    async fn apply_public_only_firewall(&self, container_name: &str) -> Result<()> {
        let pid = self.inspect_container_pid(container_name).await?;

        let (nsenter_argv, nft_script) = build_netns_firewall_invocation(pid);
        let (prog, args) = nsenter_argv
            .split_first()
            .expect("nsenter invocation non-empty");
        let nft_res = self
            .runner
            .run(prog, args, Some(nft_script.as_bytes()), self.cmd_timeout)
            .await?;

        if nft_res.success() {
            return Ok(());
        }

        // Under rootless Podman with `--userns=keep-id`, the container process runs as non-root
        // UID 1000 inside the nested userns (without CAP_NET_ADMIN), while rootless Podman's
        // outer userns (`podman unshare`) owns the network namespace with CAP_NET_ADMIN.
        let podman_unshare_nft_args = vec![
            "unshare".to_string(),
            "nsenter".to_string(),
            "-n".to_string(),
            "-t".to_string(),
            pid.to_string(),
            "--".to_string(),
            "nft".to_string(),
            "-f".to_string(),
            "-".to_string(),
        ];
        let unshare_nft_res = self
            .runner
            .run(
                "podman",
                &podman_unshare_nft_args,
                Some(nft_script.as_bytes()),
                self.cmd_timeout,
            )
            .await?;
        if unshare_nft_res.success() {
            return Ok(());
        }

        // Fallback to iptables / ip6tables inside rootless Podman's owning user+net namespace if `nft` is unavailable.
        for ipt_cmd in build_public_only_iptables_commands() {
            let mut full = vec![
                "unshare".to_string(),
                "nsenter".to_string(),
                "-n".to_string(),
                "-t".to_string(),
                pid.to_string(),
                "--".to_string(),
            ];
            full.extend(ipt_cmd);
            let res = self
                .runner
                .run("podman", &full, None, self.cmd_timeout)
                .await?;
            if !res.success() {
                bail!(
                    "failed installing PublicOnly netns firewall rules (nft err: {}; podman-unshare nft err: {}; iptables err: {})",
                    nft_res.stderr.trim(),
                    unshare_nft_res.stderr.trim(),
                    res.stderr.trim()
                );
            }
        }

        Ok(())
    }

    async fn wait_until_ping_ready(
        &self,
        transport: &CroftTransport,
        watched_child: &mut Option<Child>,
        child_label: &str,
    ) -> Result<()> {
        let deadline = Instant::now() + self.startup_timeout;
        let mut last_err = None;

        while Instant::now() < deadline {
            if let Some(child) = watched_child.as_mut()
                && let Ok(Some(status)) = child.try_wait()
            {
                let mut stderr_buf = String::new();
                if let Some(mut pipe) = child.stderr.take() {
                    let _ = pipe.read_to_string(&mut stderr_buf).await;
                }
                bail!(
                    "{child_label} exited prematurely ({status}): {}",
                    stderr_buf.trim()
                );
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            let attempt_timeout = remaining.min(Duration::from_millis(750));
            if attempt_timeout.is_zero() {
                break;
            }
            match transport.ping(attempt_timeout).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    last_err = Some(err);
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            anyhow!(
                "timed out waiting {:?} for croft ping on {}",
                self.startup_timeout,
                transport.endpoint()
            )
        }))
    }

    async fn force_remove_container(&self, container_name: &str) -> Result<()> {
        let args = vec![
            "rm".to_string(),
            "-f".to_string(),
            "-t".to_string(),
            "0".to_string(),
            container_name.to_string(),
        ];
        let _ = self
            .runner
            .run("podman", &args, None, self.cmd_timeout)
            .await;
        Ok(())
    }

    /// Ensures the agent's persistent primary croft is running and healthy.
    /// Caller MUST hold `slot.primary_mutex`.
    async fn ensure_primary_transport(&self, slot: &AgentCroftSlot) -> Result<Arc<CroftTransport>> {
        let skill_mounts = self.skill_mounts(slot, RunMode::Mutating)?;
        let mut inst_guard = slot.primary_instance.lock().await;
        if let Some(mut existing) = inst_guard.take() {
            let bridge_alive = existing
                .netns_bridge
                .as_mut()
                .is_none_or(|c| matches!(c.try_wait(), Ok(None)));
            let native_alive = existing
                .native_child
                .as_mut()
                .is_none_or(|c| matches!(c.try_wait(), Ok(None)));
            if bridge_alive
                && native_alive
                && existing.skill_mounts == skill_mounts
                && existing
                    .transport
                    .ping(Duration::from_secs(2).min(self.startup_timeout))
                    .await
                    .is_ok()
            {
                let transport = Arc::clone(&existing.transport);
                *inst_guard = Some(existing);
                return Ok(transport);
            }
            // Existing primary sandbox/container or bridge became unhealthy; tear down and respawn cleanly.
            if let Some(mut native) = existing.native_child.take() {
                stop_native_child(&mut native).await;
            }
            if let Some(mut bridge) = existing.netns_bridge.take() {
                stop_bridge_child(&mut bridge).await;
            }
            if existing.spawned_container {
                let _ = self.force_remove_container(&existing.container_name).await;
            }
            if let Some(dir) = &existing.ipc_dir {
                let _ = std::fs::remove_file(dir.join("rpc.sock"));
            }
            self.active_primary.fetch_sub(1, Ordering::AcqRel);
        }

        let local_ep = slot.local_endpoint.read().unwrap().clone();
        if let Some(endpoint) = local_ep {
            let transport = Arc::new(CroftTransport::new(endpoint));
            transport.ping(self.startup_timeout).await?;
            *inst_guard = Some(PrimaryCroftInstance {
                container_name: format!(
                    "feno-{}-primary-local",
                    sanitize_identifier(&slot.agent_id)
                ),
                transport: Arc::clone(&transport),
                ipc_dir: None,
                netns_bridge: None,
                native_child: None,
                spawned_container: false,
                skill_mounts,
            });
            self.active_primary.fetch_add(1, Ordering::AcqRel);
            return Ok(transport);
        }

        self.check_runtime_preflight(&slot.config).await?;

        let workspace_dir = self.primary_workspace_dir(&slot.agent_id);
        let cache_dir = self.agent_cache_dir(&slot.agent_id);
        prepare_host_dir(&workspace_dir, false)?;
        prepare_cache_dirs(&cache_dir)?;

        let host_ipc_dir = if self.uses_host_ipc_dir(slot) {
            let ipc_dir = self.primary_ipc_dir(&slot.agent_id);
            prepare_host_dir(&ipc_dir, true)?;
            let stale_rpc = ipc_dir.join("rpc.sock");
            if stale_rpc.exists() {
                let _ = std::fs::remove_file(&stale_rpc);
            }
            Some(ipc_dir)
        } else {
            None
        };

        let proxy_ep = self.ensure_allowlist_proxy(slot).await?;

        if slot.config.kind == CroftKind::Native {
            let native_spec =
                self.build_primary_native_run_spec_with_proxy(slot, proxy_ep.as_ref())?;
            let (transport, native_child) = self.spawn_native_and_wait_ready(&native_spec).await?;
            *inst_guard = Some(PrimaryCroftInstance {
                container_name: native_spec.instance_name,
                transport: Arc::clone(&transport),
                ipc_dir: host_ipc_dir,
                netns_bridge: None,
                native_child: Some(native_child),
                spawned_container: false,
                skill_mounts,
            });
            self.active_primary.fetch_add(1, Ordering::AcqRel);
            return Ok(transport);
        }

        let spec = self.build_primary_run_spec_with_proxy(slot, proxy_ep.as_ref())?;

        // Remove any leftover container with the same deterministic name from a previous crashed daemon.
        let _ = self.force_remove_container(&spec.container_name).await;

        let (transport, netns_bridge) = self.spawn_and_wait_ready(&spec).await?;
        *inst_guard = Some(PrimaryCroftInstance {
            container_name: spec.container_name,
            transport: Arc::clone(&transport),
            ipc_dir: host_ipc_dir,
            netns_bridge,
            native_child: None,
            spawned_container: true,
            skill_mounts,
        });
        self.active_primary.fetch_add(1, Ordering::AcqRel);
        Ok(transport)
    }

    fn skill_mounts(&self, slot: &AgentCroftSlot, mode: RunMode) -> Result<Vec<(PathBuf, String)>> {
        crate::skills::trusted_mounts(&self.platform_paths, &slot.agent, mode)
    }

    /// Looks up or spawns the ephemeral read-only worker sandbox/container for `(slot, run_id)`.
    async fn ensure_ephemeral_worker(
        &self,
        slot: &AgentCroftSlot,
        run_id: &str,
        readonly_worktree: Option<&Path>,
    ) -> Result<Arc<EphemeralWorkerInstance>> {
        {
            let workers = slot.ephemeral_workers.lock().await;
            if let Some(existing) = workers.get(run_id) {
                return Ok(Arc::clone(existing));
            }
        }

        // Acquire the semaphore permit BEFORE holding `ephemeral_init_mutex` so additional runs
        // waiting for a free worker slot never block an active run's fast-path or teardown.
        let permit = Arc::clone(&slot.ephemeral_semaphore)
            .acquire_owned()
            .await
            .map_err(|_| anyhow!("ephemeral worker semaphore closed for '{}'", slot.agent_id))?;

        let _init_guard = slot.ephemeral_init_mutex.lock().await;
        {
            let workers = slot.ephemeral_workers.lock().await;
            if let Some(existing) = workers.get(run_id) {
                drop(permit);
                return Ok(Arc::clone(existing));
            }
        }

        let local_ep = slot.local_endpoint.read().unwrap().clone();
        if let Some(endpoint) = local_ep {
            let transport = Arc::new(CroftTransport::new(endpoint));
            transport.ping(self.startup_timeout).await?;
            let worker = Arc::new(EphemeralWorkerInstance {
                container_name: format!(
                    "feno-{}-ro-{}-local",
                    sanitize_identifier(&slot.agent_id),
                    sanitize_identifier(run_id)
                ),
                transport,
                ipc_dir: None,
                netns_bridge: Mutex::new(None),
                native_child: Mutex::new(None),
                spawned_container: false,
                _permit: permit,
            });
            slot.ephemeral_workers
                .lock()
                .await
                .insert(run_id.to_string(), Arc::clone(&worker));
            self.active_ephemeral.fetch_add(1, Ordering::AcqRel);
            return Ok(worker);
        }

        self.check_runtime_preflight(&slot.config).await?;

        let worktree_path = match readonly_worktree {
            Some(p) => {
                if !p.exists() {
                    bail!(
                        "readonly_worktree '{}' does not exist for agent '{}' run '{}'",
                        p.display(),
                        slot.agent_id,
                        run_id
                    );
                }
                p.to_path_buf()
            }
            None => {
                let fallback = self
                    .workspace_root
                    .join(sanitize_identifier(&slot.agent_id))
                    .join("empty-readonly-workspace");
                prepare_host_dir(&fallback, false)?;
                fallback
            }
        };

        let cache_dir = self.agent_cache_dir(&slot.agent_id);
        prepare_cache_dirs(&cache_dir)?;

        let ipc_dir = if self.uses_host_ipc_dir(slot) {
            let d = self.ephemeral_ipc_dir(&slot.agent_id, run_id);
            prepare_host_dir(&d, true)?;
            let stale_rpc = d.join("rpc.sock");
            if stale_rpc.exists() {
                let _ = std::fs::remove_file(&stale_rpc);
            }
            Some(d)
        } else {
            None
        };

        let proxy_ep = self.ensure_allowlist_proxy(slot).await?;

        if slot.config.kind == CroftKind::Native {
            let native_spec = self.build_ephemeral_native_run_spec_with_proxy(
                slot,
                run_id,
                &worktree_path,
                proxy_ep.as_ref(),
            )?;
            let (transport, native_child) =
                match self.spawn_native_and_wait_ready(&native_spec).await {
                    Ok(pair) => pair,
                    Err(err) => {
                        if let Some(dir) = &ipc_dir {
                            let _ = std::fs::remove_dir_all(dir);
                        }
                        return Err(err);
                    }
                };

            let worker = Arc::new(EphemeralWorkerInstance {
                container_name: native_spec.instance_name,
                transport,
                ipc_dir,
                netns_bridge: Mutex::new(None),
                native_child: Mutex::new(Some(native_child)),
                spawned_container: false,
                _permit: permit,
            });
            slot.ephemeral_workers
                .lock()
                .await
                .insert(run_id.to_string(), Arc::clone(&worker));
            self.active_ephemeral.fetch_add(1, Ordering::AcqRel);
            return Ok(worker);
        }

        let spec = self.build_ephemeral_run_spec_with_proxy(
            slot,
            run_id,
            &worktree_path,
            proxy_ep.as_ref(),
        )?;

        let (transport, netns_bridge) = match self.spawn_and_wait_ready(&spec).await {
            Ok(pair) => pair,
            Err(err) => {
                if let Some(dir) = &ipc_dir {
                    let _ = std::fs::remove_dir_all(dir);
                }
                return Err(err);
            }
        };

        let worker = Arc::new(EphemeralWorkerInstance {
            container_name: spec.container_name,
            transport,
            ipc_dir,
            netns_bridge: Mutex::new(netns_bridge),
            native_child: Mutex::new(None),
            spawned_container: true,
            _permit: permit,
        });
        slot.ephemeral_workers
            .lock()
            .await
            .insert(run_id.to_string(), Arc::clone(&worker));
        self.active_ephemeral.fetch_add(1, Ordering::AcqRel);
        Ok(worker)
    }

    async fn fetch_raw_tools_for_agent(
        &self,
        slot: &AgentCroftSlot,
        mode: RunMode,
    ) -> Result<ToolsListResult> {
        // 1. Fast path: check agent-level TTL cache.
        {
            let guard = slot.tools_cache.read().await;
            if let Some(cached) = guard.as_ref()
                && Instant::now() < cached.expires_at
            {
                return Ok(cached.result.clone());
            }
        }

        // 2. Check attached local endpoint if present.
        let local_ep = slot.local_endpoint.read().unwrap().clone();
        let fetched = if let Some(endpoint) = local_ep {
            let transport = CroftTransport::new(endpoint);
            transport.list_tools(self.startup_timeout).await?
        } else {
            // 3. Reuse an already-active ephemeral worker or running primary transport without blocking
            //    readonly runs on the primary mutex if possible.
            let existing_ephemeral = {
                let workers = slot.ephemeral_workers.lock().await;
                workers.values().next().map(|w| Arc::clone(&w.transport))
            };
            let existing_primary = {
                let prim = slot.primary_instance.lock().await;
                prim.as_ref().map(|p| Arc::clone(&p.transport))
            };

            if let Some(t) = existing_ephemeral {
                t.list_tools(self.startup_timeout).await?
            } else if let Some(t) = existing_primary {
                t.list_tools(self.startup_timeout).await?
            } else if mode == RunMode::Mutating {
                let _guard = slot.primary_mutex.lock().await;
                let t = self.ensure_primary_transport(slot).await?;
                t.list_tools(self.startup_timeout).await?
            } else {
                // Spawn a short-lived read-only discovery worker so readonly runs never touch primary RW volumes.
                let probe_run_id = format!("probe-{}", ulid::Ulid::new());
                let worker = self.ensure_ephemeral_worker(slot, &probe_run_id, None).await?;
                let res = worker.transport.list_tools(self.startup_timeout).await;
                let _ = self
                    .release_run(&slot.agent_id, &probe_run_id, RunMode::Readonly)
                    .await;
                res?
            }
        };

        if fetched.ttl_ms > 0 {
            let expires_at = Instant::now() + Duration::from_millis(fetched.ttl_ms);
            *slot.tools_cache.write().await = Some(CachedAgentTools {
                result: fetched.clone(),
                expires_at,
            });
        }

        Ok(fetched)
    }

    async fn is_cached_tool_mutating(&self, slot: &AgentCroftSlot, tool_name: &str) -> bool {
        let guard = slot.tools_cache.read().await;
        if let Some(cached) = guard.as_ref() {
            return cached
                .result
                .tools
                .iter()
                .any(|t| t.name == tool_name && is_mutating_mcp_tool(t));
        }
        false
    }

    /// Gracefully stops all active ephemeral workers, ACP crofts, primary sandboxes/containers, and allowlist proxies.
    pub async fn shutdown(&self) -> Result<()> {
        let slots: Vec<Arc<AgentCroftSlot>> = self.agents.read().unwrap().values().cloned().collect();
        for slot in slots {
            let drained_acp: Vec<Arc<AcpCroftInstance>> = {
                let mut map = slot.acp_workers.lock().await;
                map.drain().map(|(_, w)| w).collect()
            };
            for worker in drained_acp {
                self.teardown_acp_instance(&worker).await;
            }

            let drained_workers: Vec<Arc<EphemeralWorkerInstance>> = {
                let mut workers = slot.ephemeral_workers.lock().await;
                workers.drain().map(|(_, w)| w).collect()
            };
            for worker in drained_workers {
                if let Some(mut native) = worker.native_child.lock().await.take() {
                    stop_native_child(&mut native).await;
                }
                if let Some(mut bridge) = worker.netns_bridge.lock().await.take() {
                    stop_bridge_child(&mut bridge).await;
                }
                if worker.spawned_container {
                    let _ = self.force_remove_container(&worker.container_name).await;
                }
                if let Some(dir) = &worker.ipc_dir {
                    let _ = std::fs::remove_dir_all(dir);
                }
                self.active_ephemeral.fetch_sub(1, Ordering::AcqRel);
            }

            {
                let _guard = slot.primary_mutex.lock().await;
                let mut prim = slot.primary_instance.lock().await;
                if let Some(mut instance) = prim.take() {
                    if let Some(mut native) = instance.native_child.take() {
                        stop_native_child(&mut native).await;
                    }
                    if let Some(mut bridge) = instance.netns_bridge.take() {
                        stop_bridge_child(&mut bridge).await;
                    }
                    if instance.spawned_container {
                        let _ = self.force_remove_container(&instance.container_name).await;
                    }
                    if let Some(dir) = &instance.ipc_dir {
                        let _ = std::fs::remove_dir_all(dir);
                    }
                    self.active_primary.fetch_sub(1, Ordering::AcqRel);
                }
            }

            {
                let mut proxy_guard = slot.proxy_server.lock().await;
                if let Some(proxy) = proxy_guard.take() {
                    proxy.cancel.cancel();
                    let _ = proxy.handle.await;
                }
            }
        }
        Ok(())
    }
    async fn teardown_acp_instance(&self, worker: &AcpCroftInstance) {
        if let Some(mut native) = worker.native_child.lock().await.take() {
            stop_native_child(&mut native).await;
        }
        if let Some(mut bridge) = worker.netns_bridge.lock().await.take() {
            stop_bridge_child(&mut bridge).await;
        }
        if worker.spawned_container {
            let _ = self.force_remove_container(&worker.container_name).await;
        }
        if let Some(dir) = &worker.ipc_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    async fn ensure_acp_croft_instance(
        &self,
        slot: &AgentCroftSlot,
        run_id: &str,
        mode: RunMode,
        readonly_worktree: Option<&Path>,
        options: &AcpCroftOptions,
    ) -> Result<Arc<AcpCroftInstance>> {
        if let Some(existing) = slot.acp_workers.lock().await.get(run_id).cloned() {
            return Ok(existing);
        }

        let permit = if mode == RunMode::Readonly {
            Some(
                Arc::clone(&slot.ephemeral_semaphore)
                    .acquire_owned()
                    .await
                    .context("ephemeral worker semaphore closed")?,
            )
        } else {
            None
        };

        let workspace_dir = match mode {
            RunMode::Mutating => {
                let dir = self.primary_workspace_dir(&slot.agent_id);
                std::fs::create_dir_all(&dir)?;
                dir
            }
            RunMode::Readonly => {
                if let Some(wt) = readonly_worktree {
                    wt.to_path_buf()
                } else {
                    let fallback = self.primary_workspace_dir(&slot.agent_id);
                    std::fs::create_dir_all(&fallback)?;
                    fallback
                }
            }
        };
        let cache_dir = self.agent_cache_dir(&slot.agent_id);
        std::fs::create_dir_all(&cache_dir)?;

        let proxy_ep = self.ensure_allowlist_proxy(slot).await?;
        let acp_run_key = format!("acp-{run_id}");
        let ipc_dir = if self.uses_host_ipc_dir(slot) {
            let dir = self.ephemeral_ipc_dir(&slot.agent_id, &acp_run_key);
            if dir.exists() {
                let _ = std::fs::remove_dir_all(&dir);
            }
            std::fs::create_dir_all(&dir)?;
            Some(dir)
        } else {
            None
        };

        if slot.config.kind == CroftKind::Native {
            let platform = self.effective_native_platform()?;
            if !self.skip_preflight {
                verify_native_preflight(
                    platform,
                    slot.config.network_mode,
                    self.runner.as_ref(),
                    self.startup_timeout,
                )
                .await?;
            }
            let feno_croft_bin = resolve_feno_croft_binary(&slot.config)?;
            let ipc = ipc_dir
                .as_deref()
                .expect("native croft always uses host ipc_dir");
            let safe_agent = sanitize_identifier(&slot.agent_id);
            let safe_run = sanitize_identifier(run_id);
            let mut native_spec = build_native_run_spec(
                platform,
                format!("feno-{safe_agent}-acp-{safe_run}"),
                &slot.config,
                mode,
                &feno_croft_bin,
                &workspace_dir,
                &cache_dir,
                ipc,
                proxy_ep.as_ref(),
            )?;
            native_spec.add_skill_mounts(&self.skill_mounts(slot, mode)?);
            native_spec.add_acp_options(options);

            let (transport, native_child) = match self.spawn_native_and_wait_ready(&native_spec).await
            {
                Ok(pair) => pair,
                Err(err) => {
                    if let Some(dir) = &ipc_dir {
                        let _ = std::fs::remove_dir_all(dir);
                    }
                    return Err(err);
                }
            };

            let instance = Arc::new(AcpCroftInstance {
                container_name: native_spec.instance_name,
                transport,
                ipc_dir,
                netns_bridge: Mutex::new(None),
                native_child: Mutex::new(Some(native_child)),
                spawned_container: false,
                _permit: permit,
            });
            slot.acp_workers
                .lock()
                .await
                .insert(run_id.to_string(), Arc::clone(&instance));
            return Ok(instance);
        }

        let mut spec = if mode == RunMode::Mutating {
            self.build_primary_run_spec_with_proxy(slot, proxy_ep.as_ref())?
        } else {
            self.build_ephemeral_run_spec_with_proxy(
                slot,
                &acp_run_key,
                &workspace_dir,
                proxy_ep.as_ref(),
            )?
        };
        spec.add_acp_options(options)?;

        let (transport, netns_bridge) = match self.spawn_and_wait_ready(&spec).await {
            Ok(pair) => pair,
            Err(err) => {
                if let Some(dir) = &ipc_dir {
                    let _ = std::fs::remove_dir_all(dir);
                }
                return Err(err);
            }
        };

        let instance = Arc::new(AcpCroftInstance {
            container_name: spec.container_name,
            transport,
            ipc_dir,
            netns_bridge: Mutex::new(netns_bridge),
            native_child: Mutex::new(None),
            spawned_container: true,
            _permit: permit,
        });
        slot.acp_workers
            .lock()
            .await
            .insert(run_id.to_string(), Arc::clone(&instance));
        Ok(instance)
    }
}

#[async_trait]
impl CroftManager for PodmanCroftManager {
    async fn list_tools(&self, agent_id: &str, mode: RunMode) -> Result<Vec<ToolSpec>> {
        let slot = self.agent_slot(agent_id)?;
        let raw = self.fetch_raw_tools_for_agent(&slot, mode).await?;

        let filtered = raw.tools.into_iter().filter(|tool| match mode {
            RunMode::Mutating => true,
            RunMode::Readonly => !is_mutating_mcp_tool(tool),
        });

        Ok(canonicalize_tool_specs(filtered.map(ToolSpec::from)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn call_tool(
        &self,
        agent_id: &str,
        run_id: &str,
        mode: RunMode,
        readonly_worktree: Option<&Path>,
        tool_name: &str,
        call_id: &str,
        args: &Value,
        cancel: CancellationToken,
    ) -> Result<ToolCallResult> {
        let slot = self.agent_slot(agent_id)?;

        // Reject mutating tools on `Readonly` runs immediately BEFORE acquiring a container or touching the socket.
        if mode == RunMode::Readonly
            && (is_mutating_tool_name(tool_name)
                || self.is_cached_tool_mutating(&slot, tool_name).await)
        {
            bail!(
                "mutating tool '{tool_name}' is forbidden in readonly run mode (agent '{agent_id}', run '{run_id}')"
            );
        }

        match mode {
            RunMode::Mutating => {
                let _primary_guard = slot.primary_mutex.lock().await;
                let transport = self.ensure_primary_transport(&slot).await?;
                transport
                    .call_tool(tool_name, call_id, args, self.tool_timeout, cancel)
                    .await
            }
            RunMode::Readonly => {
                let worker = self
                    .ensure_ephemeral_worker(&slot, run_id, readonly_worktree)
                    .await?;
                worker
                    .transport
                    .call_tool(tool_name, call_id, args, self.tool_timeout, cancel)
                    .await
            }
        }
    }

    async fn release_run(&self, agent_id: &str, run_id: &str, mode: RunMode) -> Result<()> {
        let slot = self.agent_slot(agent_id)?;
        if let Some(acp_inst) = slot.acp_workers.lock().await.remove(run_id) {
            self.teardown_acp_instance(&acp_inst).await;
        }
        match mode {
            RunMode::Mutating => {
                // Persistent primary sandbox/container stays running across mutating runs by design.
                Ok(())
            }
            RunMode::Readonly => {
                let removed = slot.ephemeral_workers.lock().await.remove(run_id);
                if let Some(worker) = removed {
                    if let Some(mut native) = worker.native_child.lock().await.take() {
                        stop_native_child(&mut native).await;
                    }
                    if let Some(mut bridge) = worker.netns_bridge.lock().await.take() {
                        stop_bridge_child(&mut bridge).await;
                    }
                    if worker.spawned_container {
                        let _ = self.force_remove_container(&worker.container_name).await;
                    }
                    if let Some(dir) = &worker.ipc_dir {
                        let _ = std::fs::remove_dir_all(dir);
                    }
                    self.active_ephemeral.fetch_sub(1, Ordering::AcqRel);
                }
                Ok(())
            }
        }
    }

    fn active_counts(&self) -> (usize, usize) {
        (
            self.active_primary.load(Ordering::Acquire),
            self.active_ephemeral.load(Ordering::Acquire),
        )
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_acp_stream(
        &self,
        agent_id: &str,
        run_id: &str,
        mode: RunMode,
        readonly_worktree: Option<&Path>,
        exec_req: &feno_protocol::FenoAcpExecRequest,
        options: &AcpCroftOptions,
        startup_timeout: Duration,
    ) -> Result<CroftAcpStream> {
        let slot = self.agent_slot(agent_id)?;
        let local_ep = slot.local_endpoint.read().unwrap().clone();
        if let Some(endpoint) = local_ep {
            let transport = CroftTransport::new(endpoint);
            return transport.open_acp_stream(exec_req, startup_timeout).await;
        }
        let instance = self
            .ensure_acp_croft_instance(&slot, run_id, mode, readonly_worktree, options)
            .await?;
        instance
            .transport
            .open_acp_stream(exec_req, startup_timeout)
            .await
    }
}

pub fn is_mutating_mcp_tool(tool: &McpToolInfo) -> bool {
    tool.mutating || is_mutating_tool_name(&tool.name)
}

fn append_common_sandbox_args(
    argv: &mut Vec<String>,
    config: &CroftConfig,
    network_plan: &NetworkPlan,
) {
    // Hard Invariant #1: Zero host environment secret inheritance.
    argv.push("--env-host=false".to_string());
    argv.push("--security-opt=no-new-privileges".to_string());
    argv.push("--security-opt=label=disable".to_string());

    match config.kind {
        CroftKind::Podman => {
            let runtime = config.effective_oci_runtime().unwrap_or("crun");
            argv.push(format!("--runtime={runtime}"));
            argv.push("--userns=keep-id".to_string());
            argv.push(format!("--cpus={}", config.cpus));
            argv.push(format!("--memory={}m", config.memory_mb));
        }
        CroftKind::Microvm => {
            let runtime = config.effective_oci_runtime().unwrap_or("krun");
            argv.push(format!("--runtime={runtime}"));
            argv.push("--userns=keep-id".to_string());
            argv.push(format!("--annotation=krun.cpus={}", config.cpus));
            argv.push(format!("--annotation=krun.ram_mib={}", config.memory_mb));
        }
        CroftKind::Kvm => unreachable!("validated before argv generation"),
        CroftKind::Native => unreachable!("handled by native croft driver"),
    }

    argv.extend(network_plan.podman_args.iter().cloned());

    // Explicit safe guest environment allowlist ONLY.
    for (k, v) in [
        ("PATH", GUEST_SAFE_PATH),
        ("HOME", GUEST_SAFE_HOME),
        ("CARGO_HOME", "/cache/cargo"),
        ("GOMODCACHE", "/cache/gomod"),
        ("npm_config_cache", "/cache/npm"),
    ] {
        argv.push("--env".to_string());
        argv.push(format!("{k}={v}"));
    }

    for (k, v) in &network_plan.guest_env {
        argv.push("--env".to_string());
        argv.push(format!("{k}={v}"));
    }

    argv.push("--workdir".to_string());
    argv.push("/workspace".to_string());
}

fn append_guest_entrypoint_args(
    argv: &mut Vec<String>,
    config: &CroftConfig,
    guest_listen_uri: &str,
    network_plan: &NetworkPlan,
    guest_binary: Option<&Path>,
) -> Result<()> {
    let entrypoint = if let Some(binary) = guest_binary {
        const INJECTED_GUEST: &str = "/run/feno/bin/feno-croft";
        let source = binary.to_str().context("guest binary path is not UTF-8")?;
        if source.contains(':') {
            bail!("guest binary path cannot contain ':' for a Podman volume");
        }
        argv.push("--volume".into());
        argv.push(format!("{source}:{INJECTED_GUEST}:ro"));
        INJECTED_GUEST
    } else {
        "/usr/local/bin/feno-croft"
    };
    argv.push(format!("--entrypoint={entrypoint}"));
    argv.push(config.image.clone());
    argv.push("--listen".to_string());
    argv.push(guest_listen_uri.to_string());
    argv.extend(network_plan.croft_args.iter().cloned());
    Ok(())
}

fn short_ipc_hash(input: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(input.as_bytes());
    hex::encode(&digest[..6])
}

fn sanitize_identifier(raw: &str) -> String {
    let out: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = out.trim_matches('-');
    if trimmed.is_empty() {
        "default".to_string()
    } else {
        trimmed.to_string()
    }
}

fn prepare_host_dir(path: &Path, private_0700: bool) -> Result<()> {
    std::fs::create_dir_all(path)
        .with_context(|| format!("failed creating host directory {}", path.display()))?;
    #[cfg(unix)]
    if private_0700 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("failed chmod 0700 on {}", path.display()))?;
    }
    Ok(())
}

fn prepare_cache_dirs(cache_root: &Path) -> Result<()> {
    prepare_host_dir(cache_root, false)?;
    for sub in ["cargo", "gomod", "npm"] {
        prepare_host_dir(&cache_root.join(sub), false)?;
    }
    Ok(())
}

// Re-export default vsock constants for callers configuring `MicrovmIpcMode::Vsock`.
pub const fn default_microvm_vsock_ports() -> (u32, u32) {
    (DEFAULT_VSOCK_RPC_PORT, DEFAULT_VSOCK_PROXY_PORT)
}

async fn stop_bridge_child(child: &mut Child) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
}

/// Locates the `fenod` binary for `nsenter ... -- <fenod_exe> __netns-bridge` across both
/// production deployments and `cargo test` invocations.
pub fn resolve_fenod_executable() -> Result<PathBuf> {
    if let Some(env_exe) = std::env::var_os("CARGO_BIN_EXE_fenod") {
        let p = PathBuf::from(env_exe);
        if is_executable_file(&p) {
            return Ok(p);
        }
    }

    if let Ok(curr) = std::env::current_exe() {
        let is_fenod_stem = curr.file_stem().and_then(|s| s.to_str()) == Some("fenod");
        let in_deps_dir = curr
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            == Some("deps");
        if is_fenod_stem && !in_deps_dir && is_executable_file(&curr) {
            return Ok(curr);
        }

        if let Some(parent) = curr.parent() {
            if let Some(grandparent) = parent.parent() {
                let sibling_up = grandparent.join("fenod");
                if is_executable_file(&sibling_up) {
                    return Ok(sibling_up);
                }
            }
            let sibling = parent.join("fenod");
            if is_executable_file(&sibling) {
                return Ok(sibling);
            }
        }
    }

    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("fenod");
            if is_executable_file(&candidate) {
                return Ok(candidate);
            }
        }
    }

    bail!("unable to locate 'fenod' executable for __netns-bridge")
}

#[cfg(test)]
mod tests {
    use super::*;
    use feno_protocol::{
        JsonRpcRequest, JsonRpcResponse, PingResult, PolicyConfig,
    };
    use serde_json::json;
    use std::sync::atomic::AtomicU64;
    use tokio::{
        io::{AsyncBufReadExt, BufReader},
        net::UnixListener,
    };

    fn sample_agent(id: &str, kind: CroftKind, network_mode: NetworkMode) -> AgentConfig {
        AgentConfig {
            id: id.to_string(),
            system_prompt_file: "prompt.md".into(),
            gate_model: "m".into(),
            worker_model: "m".into(),
            compactor_model: None,
            escalation_model: None,
            escalation_failure_threshold: 3,
            heartbeat_interval: "20m".into(),
            max_steps_per_wake: 25,
            lease_ms: 180_000,
            watch_dirs: vec![],
            croft: CroftConfig {
                kind,
                oci_runtime: None,
                image: "localhost/feno-croft:latest".into(),
                cpus: 4,
                memory_mb: 8192,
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

    #[test]
    fn cli_builder_verifies_podman_vs_microvm_all_network_modes_zero_secrets_and_readonly_flags() {
        let tmp = tempfile::tempdir().unwrap();
        let ws_root = tmp.path().join("worktrees");
        let sock_root = tmp.path().join("sockets");
        let ro_wt = tmp.path().join("detached-wt-sha123");
        std::fs::create_dir_all(&ro_wt).unwrap();

        let modes = [
            NetworkMode::None,
            NetworkMode::Allowlist,
            NetworkMode::PublicOnly,
            NetworkMode::Unrestricted,
        ];

        for kind in [CroftKind::Podman, CroftKind::Microvm] {
            for mode in modes {
                let agent = sample_agent("core", kind, mode);
                let mgr = PodmanCroftManager::new(
                    ws_root.clone(),
                    sock_root.clone(),
                    vec![agent],
                )
                .unwrap();

                let primary = mgr.build_primary_run_spec("core").unwrap();
                let ephemeral = mgr
                    .build_ephemeral_run_spec("core", "run-01", &ro_wt)
                    .unwrap();

                for spec in [&primary, &ephemeral] {
                    // Zero Secrets invariant checks
                    assert!(spec.argv.contains(&"--env-host=false".to_string()));
                    let env_args: Vec<&String> = spec
                        .argv
                        .windows(2)
                        .filter_map(|w| (w[0] == "--env").then_some(&w[1]))
                        .collect();
                    for e in &env_args {
                        assert!(
                            e.contains('='),
                            "bare --env KEY without =VALUE inherits host secrets: {e}"
                        );
                        let key = e.split('=').next().unwrap();
                        assert!(
                            matches!(
                                key,
                                "PATH"
                                    | "HOME"
                                    | "CARGO_HOME"
                                    | "GOMODCACHE"
                                    | "npm_config_cache"
                                    | "HTTP_PROXY"
                                    | "HTTPS_PROXY"
                                    | "http_proxy"
                                    | "https_proxy"
                                    | "NO_PROXY"
                                    | "no_proxy"
                            ),
                            "unexpected env key {key} in croft argv"
                        );
                    }

                    // Runtime & resource flag checks
                    assert!(spec.argv.contains(&"--userns=keep-id".to_string()));
                    match kind {
                        CroftKind::Podman => {
                            assert!(spec.argv.contains(&"--runtime=crun".to_string()));
                            assert!(spec.argv.contains(&"--cpus=4".to_string()));
                            assert!(spec.argv.contains(&"--memory=8192m".to_string()));
                            assert!(spec.netns_bridge.is_none());
                        }
                        CroftKind::Microvm => {
                            assert!(spec.argv.contains(&"--runtime=krun".to_string()));
                            assert!(spec.argv.contains(&"--annotation=krun.cpus=4".to_string()));
                            assert!(
                                spec.argv
                                    .contains(&"--annotation=krun.ram_mib=8192".to_string())
                            );
                            // Microvm must NEVER mount host AF_UNIX sockets across virtio-fs
                            assert!(
                                !spec.argv.iter().any(|a| a.contains("/run/feno")),
                                "microvm must not mount AF_UNIX /run/feno: {:?}",
                                spec.argv
                            );
                            match mode {
                                NetworkMode::None => {
                                    assert!(spec.argv.contains(&"tcp://127.0.0.1:15050".to_string()));
                                    let bridge = spec
                                        .netns_bridge
                                        .as_ref()
                                        .expect("Microvm None requires __netns-bridge");
                                    assert_eq!(bridge.rpc_tcp, "127.0.0.1:15050".parse().unwrap());
                                    assert!(bridge.proxy_bridge.is_none());
                                    assert!(matches!(spec.rpc_endpoint, CroftEndpoint::Unix(_)));
                                }
                                NetworkMode::Allowlist => {
                                    assert!(spec.argv.contains(&"tcp://127.0.0.1:15050".to_string()));
                                    assert!(spec.argv.contains(&"tcp://127.0.0.1:15051".to_string()));
                                    let bridge = spec
                                        .netns_bridge
                                        .as_ref()
                                        .expect("Microvm Allowlist requires __netns-bridge");
                                    assert_eq!(bridge.rpc_tcp, "127.0.0.1:15050".parse().unwrap());
                                    let pb = bridge
                                        .proxy_bridge
                                        .as_ref()
                                        .expect("Microvm Allowlist requires proxy bridge");
                                    assert_eq!(pb.tcp_listen, "127.0.0.1:15051".parse().unwrap());
                                    assert_eq!(
                                        pb.host_unix,
                                        mgr.agent_proxy_socket_path("core")
                                    );
                                    assert!(matches!(spec.rpc_endpoint, CroftEndpoint::Unix(_)));
                                }
                                NetworkMode::PublicOnly | NetworkMode::Unrestricted => {
                                    assert!(spec.argv.contains(&"tcp://0.0.0.0:15050".to_string()));
                                    assert!(spec.netns_bridge.is_none());
                                    let CroftEndpoint::Tcp(host_addr) = spec.rpc_endpoint else {
                                        panic!("expected Tcp rpc_endpoint for passt Microvm");
                                    };
                                    assert_eq!(host_addr.ip(), Ipv4Addr::LOCALHOST);
                                    assert!(spec.argv.contains(&"--publish".to_string()));
                                    assert!(spec.argv.contains(&format!(
                                        "127.0.0.1:{}:15050",
                                        host_addr.port()
                                    )));
                                }
                            }
                        }
                        CroftKind::Kvm => unreachable!(),
                        CroftKind::Native => unreachable!(),
                    }

                    // Network mode checks
                    match mode {
                        NetworkMode::None => {
                            assert!(spec.argv.contains(&"--network=none".to_string()));
                            assert!(!spec.argv.contains(&"--proxy-bridge".to_string()));
                        }
                        NetworkMode::Allowlist => {
                            assert!(spec.argv.contains(&"--network=none".to_string()));
                            assert!(spec.argv.contains(&"--proxy-bridge".to_string()));
                            assert!(
                                spec.argv
                                    .contains(&"HTTP_PROXY=http://127.0.0.1:8118".to_string())
                            );
                            assert!(
                                spec.argv
                                    .contains(&"HTTPS_PROXY=http://127.0.0.1:8118".to_string())
                            );
                        }
                        NetworkMode::PublicOnly => {
                            assert!(spec.argv.contains(
                                &"--network=pasta:--no-map-gw,--dns-forward,169.254.1.1"
                                    .to_string()
                            ));
                            if kind == CroftKind::Microvm {
                                assert!(
                                    spec.argv
                                        .contains(&"--annotation=krun.use_passt=1".to_string())
                                );
                            }
                        }
                        NetworkMode::Unrestricted => {
                            assert!(spec.argv.contains(&"--network=pasta".to_string()));
                            if kind == CroftKind::Microvm {
                                assert!(
                                    spec.argv
                                        .contains(&"--annotation=krun.use_passt=1".to_string())
                                );
                            }
                        }
                    }
                }

                // Primary vs Ephemeral mount & read-only checks
                assert_eq!(primary.container_name, "feno-core-primary");
                assert!(!primary.argv.contains(&"--rm".to_string()));
                assert!(!primary.argv.contains(&"--read-only".to_string()));
                assert!(
                    primary
                        .argv
                        .iter()
                        .any(|a| a.ends_with(":/workspace:rw"))
                );
                assert!(primary.argv.iter().any(|a| a.ends_with(":/cache:rw")));

                assert_eq!(ephemeral.container_name, "feno-core-ro-run-01");
                assert!(ephemeral.argv.contains(&"--rm".to_string()));
                assert!(ephemeral.argv.contains(&"--read-only".to_string()));
                assert!(
                    ephemeral
                        .argv
                        .contains(&"/tmp:rw,noexec,size=1G".to_string())
                );
                assert!(
                    ephemeral
                        .argv
                        .contains(&format!("{}:/workspace:ro", ro_wt.display()))
                );
                assert!(ephemeral.argv.iter().any(|a| a.ends_with(":/cache:ro")));
            }
        }
    }

    #[test]
    fn microvm_preflight_validates_kvm_runtime_and_libkrun() {
        let tmp = tempfile::tempdir().unwrap();
        let fake_kvm = tmp.path().join("kvm");
        std::fs::write(&fake_kvm, b"").unwrap();

        let bin_dir = tmp.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let fake_krun = bin_dir.join("krun");
        std::fs::write(&fake_krun, b"#!/bin/sh\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&fake_krun, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let fake_libkrun = tmp.path().join("libkrun.so.1");
        std::fs::write(&fake_libkrun, b"").unwrap();

        let ok_cfg = MicrovmPreflightConfig {
            kvm_device: fake_kvm.clone(),
            runtime_search_dirs: vec![bin_dir.clone()],
            libkrun_candidates: vec![fake_libkrun.clone()],
        };
        verify_microvm_preflight("krun", &ok_cfg).unwrap();

        // Missing libkrun.so.1 -> fails
        let no_lib_cfg = MicrovmPreflightConfig {
            kvm_device: fake_kvm.clone(),
            runtime_search_dirs: vec![bin_dir.clone()],
            libkrun_candidates: vec![tmp.path().join("missing-libkrun.so.1")],
        };
        assert!(verify_microvm_preflight("krun", &no_lib_cfg).is_err());

        // Missing krun runtime binary -> fails
        let no_bin_cfg = MicrovmPreflightConfig {
            kvm_device: fake_kvm,
            runtime_search_dirs: vec![tmp.path().join("empty-bin")],
            libkrun_candidates: vec![fake_libkrun],
        };
        assert!(verify_microvm_preflight("krun", &no_bin_cfg).is_err());
    }

    #[tokio::test]
    async fn croft_manager_filters_and_rejects_mutating_tools_in_readonly_mode_before_socket() {
        let tmp = tempfile::tempdir().unwrap();
        let sock_path = tmp.path().join("mock-croft.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();

        let tool_call_hits = Arc::new(AtomicU64::new(0));
        let hits_srv = Arc::clone(&tool_call_hits);

        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let hits_conn = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let (r, mut w) = stream.into_split();
                    let mut reader = BufReader::new(r);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let req: JsonRpcRequest = serde_json::from_str(line.trim()).unwrap();
                        line.clear();
                        let id = req.id.unwrap();
                        let resp = match req.method.as_str() {
                            "ping" => JsonRpcResponse::ok(id, &PingResult { ok: true }),
                            "tools/list" => JsonRpcResponse::ok(
                                id,
                                &ToolsListResult {
                                    tools: vec![
                                        McpToolInfo {
                                            name: "shell.exec".into(),
                                            description: "exec".into(),
                                            input_schema: json!({"z": 1, "a": 2}),
                                            mutating: false,
                                        },
                                        McpToolInfo {
                                            name: "fs.apply_patch".into(),
                                            description: "patch".into(),
                                            input_schema: json!({"type": "object"}),
                                            mutating: true,
                                        },
                                        McpToolInfo {
                                            name: "custom.write_thing".into(),
                                            description: "custom mutating".into(),
                                            input_schema: json!({"type": "object"}),
                                            mutating: true,
                                        },
                                        McpToolInfo {
                                            name: "fs.read_range".into(),
                                            description: "read".into(),
                                            input_schema: json!({"type": "object"}),
                                            mutating: false,
                                        },
                                    ],
                                    ttl_ms: 60_000,
                                },
                            ),
                            "tools/call" => {
                                hits_conn.fetch_add(1, Ordering::SeqCst);
                                JsonRpcResponse::ok(id, &ToolCallResult::ok_text("ok", None))
                            }
                            other => JsonRpcResponse::err(id, -32601, format!("unknown {other}")),
                        };
                        let mut out = serde_json::to_vec(&resp).unwrap();
                        out.push(b'\n');
                        w.write_all(&out).await.unwrap();
                        w.flush().await.unwrap();
                    }
                });
            }
        });

        let agent = sample_agent("core", CroftKind::Podman, NetworkMode::None);
        let mgr = PodmanCroftManager::new(
            tmp.path().join("ws"),
            tmp.path().join("sock"),
            vec![agent],
        )
        .unwrap();
        mgr.attach_local_endpoint("core", CroftEndpoint::Unix(sock_path))
            .unwrap();

        // 1. Mutating mode sees all 4 tools sorted alphabetically.
        let mut_tools = mgr.list_tools("core", RunMode::Mutating).await.unwrap();
        let mut_names: Vec<&str> = mut_tools.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(
            mut_names,
            vec![
                "custom.write_thing",
                "fs.apply_patch",
                "fs.read_range",
                "shell.exec"
            ]
        );

        // 2. Readonly mode strips both known mutating tool names AND tools with `mutating: true`.
        let ro_tools = mgr.list_tools("core", RunMode::Readonly).await.unwrap();
        let ro_names: Vec<&str> = ro_tools.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(ro_names, vec!["fs.read_range", "shell.exec"]);

        // 3. Readonly call_tool rejects mutating tools BEFORE even hitting the socket!
        for forbidden in [
            "fs.apply_patch",
            "git.remote.push_branch",
            "scm.open_pull_request",
            "memory.upsert_note",
            "custom.write_thing",
        ] {
            let err = mgr
                .call_tool(
                    "core",
                    "ro-run-1",
                    RunMode::Readonly,
                    None,
                    forbidden,
                    "call-x",
                    &json!({}),
                    CancellationToken::new(),
                )
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("forbidden in readonly"),
                "unexpected err for {forbidden}: {err}"
            );
        }
        assert_eq!(
            tool_call_hits.load(Ordering::SeqCst),
            0,
            "socket must never receive rejected readonly mutating tool calls"
        );
        assert_eq!(mgr.active_counts(), (0, 0));

        // 4. Valid readonly tool call succeeds and tracks ephemeral worker count until release_run.
        let res = mgr
            .call_tool(
                "core",
                "ro-run-1",
                RunMode::Readonly,
                None,
                "fs.read_range",
                "call-ok",
                &json!({"path": "README.md"}),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(res.combined_text(), "ok");
        assert_eq!(tool_call_hits.load(Ordering::SeqCst), 1);
        assert_eq!(mgr.active_counts(), (0, 1));

        // 5. Mutating run starts persistent primary croft and keeps it running across release_run!
        mgr.call_tool(
            "core",
            "mut-run-1",
            RunMode::Mutating,
            None,
            "fs.apply_patch",
            "call-mut",
            &json!({}),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(mgr.active_counts(), (1, 1));

        mgr.release_run("core", "mut-run-1", RunMode::Mutating)
            .await
            .unwrap();
        assert_eq!(
            mgr.active_counts(),
            (1, 1),
            "primary container must remain active across mutating runs"
        );

        mgr.release_run("core", "ro-run-1", RunMode::Readonly)
            .await
            .unwrap();
        assert_eq!(
            mgr.active_counts(),
            (1, 0),
            "ephemeral worker must release on release_run"
        );

        mgr.shutdown().await.unwrap();
        assert_eq!(mgr.active_counts(), (0, 0));
        server.abort();
    }

    #[tokio::test]
    async fn ephemeral_semaphore_caps_concurrent_readonly_workers() {
        let tmp = tempfile::tempdir().unwrap();
        let sock_path = tmp.path().join("sem-croft.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();

        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let (r, mut w) = stream.into_split();
                    let mut reader = BufReader::new(r);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let req: JsonRpcRequest = serde_json::from_str(line.trim()).unwrap();
                        line.clear();
                        let id = req.id.unwrap();
                        let resp = match req.method.as_str() {
                            "ping" => JsonRpcResponse::ok(id, &PingResult { ok: true }),
                            "tools/call" => {
                                JsonRpcResponse::ok(id, &ToolCallResult::ok_text("done", None))
                            }
                            _ => JsonRpcResponse::err(id, -32601, "unsupported"),
                        };
                        let mut out = serde_json::to_vec(&resp).unwrap();
                        out.push(b'\n');
                        w.write_all(&out).await.unwrap();
                        w.flush().await.unwrap();
                    }
                });
            }
        });

        let mut agent = sample_agent("core", CroftKind::Podman, NetworkMode::None);
        agent.croft.max_ephemeral_workers = 1;
        let mgr = Arc::new(
            PodmanCroftManager::new(
                tmp.path().join("ws"),
                tmp.path().join("sock"),
                vec![agent],
            )
            .unwrap(),
        );
        mgr.attach_local_endpoint("core", CroftEndpoint::Unix(sock_path))
            .unwrap();

        // Run 1 claims the sole ephemeral worker slot.
        mgr.call_tool(
            "core",
            "run-a",
            RunMode::Readonly,
            None,
            "fs.list_dir",
            "c1",
            &json!({}),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(mgr.active_counts(), (0, 1));

        // Run 2 must block until Run 1 calls release_run.
        let mgr_bg = Arc::clone(&mgr);
        let run_b_task = tokio::spawn(async move {
            mgr_bg
                .call_tool(
                    "core",
                    "run-b",
                    RunMode::Readonly,
                    None,
                    "fs.list_dir",
                    "c2",
                    &json!({}),
                    CancellationToken::new(),
                )
                .await
                .unwrap()
        });

        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(
            !run_b_task.is_finished(),
            "run-b must wait while max_ephemeral_workers=1 is occupied by run-a"
        );

        // Releasing run-a unblocks run-b immediately.
        mgr.release_run("core", "run-a", RunMode::Readonly)
            .await
            .unwrap();
        let res_b = tokio::time::timeout(Duration::from_secs(2), run_b_task)
            .await
            .expect("run-b unblocked")
            .unwrap();
        assert_eq!(res_b.combined_text(), "done");

        mgr.release_run("core", "run-b", RunMode::Readonly)
            .await
            .unwrap();
        assert_eq!(mgr.active_counts(), (0, 0));
        server.abort();
    }

    struct RecordedCommand {
        program: String,
        args: Vec<String>,
        stdin: Option<String>,
    }

    struct RecordingPodmanRunner {
        recorded: std::sync::Mutex<Vec<RecordedCommand>>,
        listeners: std::sync::Mutex<Vec<JoinHandle<()>>>,
    }

    impl RecordingPodmanRunner {
        fn new() -> Self {
            Self {
                recorded: std::sync::Mutex::new(Vec::new()),
                listeners: std::sync::Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl CommandRunner for RecordingPodmanRunner {
        async fn run(
            &self,
            program: &str,
            args: &[String],
            stdin_data: Option<&[u8]>,
            _timeout: Duration,
        ) -> Result<CommandOutput> {
            let stdin_str = stdin_data.map(|b| String::from_utf8_lossy(b).to_string());
            self.recorded.lock().unwrap().push(RecordedCommand {
                program: program.to_string(),
                args: args.to_vec(),
                stdin: stdin_str,
            });

            if program == "podman" && args.first().map(String::as_str) == Some("run") {
                // Find the host directory mounted to `/run/feno:rw` and bind a mock `rpc.sock` inside it!
                if let Some(vol) = args
                    .iter()
                    .find(|a| a.ends_with(":/run/feno:rw"))
                    && let Some((host_ipc, _)) = vol.rsplit_once(":/run/feno:rw")
                {
                    let sock_path = PathBuf::from(host_ipc).join("rpc.sock");
                    let _ = std::fs::remove_file(&sock_path);
                    let listener = UnixListener::bind(&sock_path).unwrap();
                    let h = tokio::spawn(async move {
                        loop {
                            let Ok((stream, _)) = listener.accept().await else {
                                break;
                            };
                            tokio::spawn(async move {
                                let (r, mut w) = stream.into_split();
                                let mut reader = BufReader::new(r);
                                let mut line = String::new();
                                while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                                    let req: JsonRpcRequest =
                                        serde_json::from_str(line.trim()).unwrap();
                                    line.clear();
                                    let id = req.id.unwrap();
                                    let resp = match req.method.as_str() {
                                        "ping" => {
                                            JsonRpcResponse::ok(id, &PingResult { ok: true })
                                        }
                                        "tools/call" => JsonRpcResponse::ok(
                                            id,
                                            &ToolCallResult::ok_text("spawned-ok", None),
                                        ),
                                        _ => JsonRpcResponse::err(id, -32601, "unsupported"),
                                    };
                                    let mut out = serde_json::to_vec(&resp).unwrap();
                                    out.push(b'\n');
                                    let _ = w.write_all(&out).await;
                                    let _ = w.flush().await;
                                }
                            });
                        }
                    });
                    self.listeners.lock().unwrap().push(h);
                }
                return Ok(CommandOutput {
                    status_code: 0,
                    stdout: "container-id-123\n".into(),
                    stderr: String::new(),
                });
            }

            if program == "podman" && args.first().map(String::as_str) == Some("inspect") {
                return Ok(CommandOutput {
                    status_code: 0,
                    stdout: "4242\n".into(),
                    stderr: String::new(),
                });
            }

            Ok(CommandOutput {
                status_code: 0,
                stdout: String::new(),
                stderr: String::new(),
            })
        }
    }

    #[tokio::test]
    async fn mock_command_runner_spawns_persistent_primary_and_public_only_firewall_and_allowlist_proxy() {
        let tmp = tempfile::tempdir().unwrap();
        let ro_wt = tmp.path().join("ro-wt");
        std::fs::create_dir_all(&ro_wt).unwrap();

        let allow_agent = sample_agent("allow-agent", CroftKind::Podman, NetworkMode::Allowlist);
        let pub_agent = sample_agent("pub-agent", CroftKind::Podman, NetworkMode::PublicOnly);

        let runner = Arc::new(RecordingPodmanRunner::new());
        let mgr = PodmanCroftManager::new(
            tmp.path().join("ws"),
            tmp.path().join("sock"),
            vec![allow_agent, pub_agent],
        )
        .unwrap()
        .with_runner(Arc::clone(&runner) as Arc<dyn CommandRunner>);

        // 1. Two mutating runs on `allow-agent` -> spawns `podman run` ONLY ONCE and creates 0600 `proxy.sock`!
        mgr.call_tool(
            "allow-agent",
            "m-1",
            RunMode::Mutating,
            None,
            "shell.exec",
            "c-1",
            &json!({"cmd": "cargo check"}),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        mgr.release_run("allow-agent", "m-1", RunMode::Mutating)
            .await
            .unwrap();

        mgr.call_tool(
            "allow-agent",
            "m-2",
            RunMode::Mutating,
            None,
            "shell.exec",
            "c-2",
            &json!({"cmd": "cargo test"}),
            CancellationToken::new(),
        )
        .await
        .unwrap();

        let proxy_sock = mgr.agent_proxy_socket_path("allow-agent");
        assert!(proxy_sock.exists(), "allowlist proxy.sock must be created");

        // 2. Readonly run on `pub-agent` -> spawns `--rm --read-only` container and installs nftables rules via nsenter!
        mgr.call_tool(
            "pub-agent",
            "ro-1",
            RunMode::Readonly,
            Some(&ro_wt),
            "fs.list_dir",
            "c-3",
            &json!({"path": "."}),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        mgr.release_run("pub-agent", "ro-1", RunMode::Readonly)
            .await
            .unwrap();

        {
            let calls = runner.recorded.lock().unwrap();
            let primary_runs = calls
                .iter()
                .filter(|c| {
                    c.program == "podman"
                        && c.args.first().map(String::as_str) == Some("run")
                        && c.args.contains(&"feno-allow-agent-primary".to_string())
                })
                .count();
            assert_eq!(
                primary_runs, 1,
                "persistent primary container must only be spawned once across mutating runs"
            );

            let nsenter_nft = calls.iter().find(|c| {
                c.program == "nsenter"
                    && c.args.contains(&"4242".to_string())
                    && c.args.contains(&"nft".to_string())
                    && c.stdin
                        .as_deref()
                        .is_some_and(|s| s.contains("169.254.0.0/16"))
            });
            assert!(
                nsenter_nft.is_some(),
                "PublicOnly container must install non-global CIDR drop rules via nsenter + nft"
            );
        }

        mgr.shutdown().await.unwrap();
        for h in runner.listeners.lock().unwrap().drain(..) {
            h.abort();
        }
    }
}
