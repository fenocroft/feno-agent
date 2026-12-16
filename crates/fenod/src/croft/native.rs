use crate::croft::{
    AcpCroftOptions, CommandRunner, CroftEndpoint,
    proxy::{
        GUEST_LOCAL_PROXY_PORT, GUEST_LOCAL_PROXY_URL, ProxyEndpointSpec,
        build_public_only_iptables_commands, build_public_only_nft_ruleset,
    },
};
use anyhow::{Context, Result, bail};
use feno_protocol::{
    CroftConfig, CroftKind, GUEST_HOST_BRIDGE_PORT, NetworkMode, RunMode, expand_path,
};
use std::{
    ffi::OsStr,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::process::{Child, Command};

pub const NATIVE_GUEST_SAFE_PATH: &str = "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
pub const NATIVE_GUEST_SAFE_HOME: &str = "/tmp/feno-home";
pub const NATIVE_GUEST_SAFE_USER: &str = "feno";
pub const NATIVE_GUEST_CROFT_BIN: &str = "/opt/feno/bin/feno-croft";

/// Curated read-only Linux system toolchain & certificate paths mounted into `bwrap`.
/// Host `$HOME`, `/var`, `state.db`, and SSH/GPG agent sockets are strictly excluded.
pub const LINUX_CURATED_RO_SYSTEM_PATHS: &[&str] = &[
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib64",
    "/etc/alternatives",
    "/etc/ld.so.cache",
    "/etc/pki",
    "/etc/ssl",
    "/etc/ca-certificates",
    "/etc/gitconfig",
];

/// Curated read-only Linux DNS resolver paths mounted ONLY in `PublicOnly` and `Unrestricted` modes.
pub const LINUX_CURATED_RO_DNS_PATHS: &[&str] = &["/etc/resolv.conf", "/etc/hosts"];

/// OS-specific process sandbox driver backing `croft.kind = "native"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativePlatformKind {
    /// Linux unprivileged user/PID/mount/IPC/UTS/net namespace sandbox via `bubblewrap` (`bwrap`).
    LinuxBubblewrap,
    /// macOS Mandatory Access Control sandbox via Apple Seatbelt (`/usr/bin/sandbox-exec`).
    MacosSeatbelt,
}

impl NativePlatformKind {
    /// Selects the native OS sandbox backend for the current host platform.
    pub fn current_host() -> Result<Self> {
        if cfg!(target_os = "linux") {
            Ok(Self::LinuxBubblewrap)
        } else if cfg!(target_os = "macos") {
            Ok(Self::MacosSeatbelt)
        } else {
            bail!(
                "croft.kind = 'native' is only supported on Linux (bubblewrap) and macOS (Seatbelt sandbox-exec)"
            )
        }
    }
}

/// Complete, inspectable native sandbox execution specification across Linux `bwrap` and macOS Seatbelt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeRunSpec {
    pub instance_name: String,
    pub platform: NativePlatformKind,
    pub mode: RunMode,
    pub network_mode: NetworkMode,
    /// Outer host program to spawn (`"bwrap"`, `"pasta"`, or `"/usr/bin/sandbox-exec"`).
    pub program: String,
    /// Complete argv passed to `program`.
    pub argv: Vec<String>,
    /// Direct `bwrap` argument vector when `platform == NativePlatformKind::LinuxBubblewrap`
    /// (identical to `argv` except in `NetworkMode::PublicOnly` where `pasta` wraps `bwrap`).
    pub bwrap_argv: Vec<String>,
    /// Generated Apple Seatbelt SBPL profile when `platform == NativePlatformKind::MacosSeatbelt`.
    pub seatbelt_profile: Option<String>,
    /// Sanitized environment applied to the outer host `Command` after `env_clear()`.
    pub host_env: Vec<(String, String)>,
    /// Working directory applied to the outer host `Command` when required (macOS Seatbelt).
    pub host_chdir: Option<PathBuf>,
    /// Host-side RPC endpoint (`unix://<ipc_dir>/rpc.sock`).
    pub rpc_endpoint: CroftEndpoint,
    /// Optional host allowlist proxy socket specification when `network_mode == NetworkMode::Allowlist`.
    pub proxy_endpoint: Option<ProxyEndpointSpec>,
}

impl NativeRunSpec {
    pub(crate) fn add_skill_mounts(&mut self, skills: &[(PathBuf, String)]) {
        match self.platform {
            NativePlatformKind::LinuxBubblewrap => {
                let mount_at = self
                    .bwrap_argv
                    .iter()
                    .position(|arg| arg == "--chdir")
                    .expect("native croft specifies a working directory");
                let outer_at = self.argv.len() - self.bwrap_argv.len() + mount_at;
                let args: Vec<_> = skills
                    .iter()
                    .flat_map(|(host, guest)| {
                        [
                            "--ro-bind".to_owned(),
                            host.display().to_string(),
                            guest.clone(),
                        ]
                    })
                    .collect();
                self.bwrap_argv
                    .splice(mount_at..mount_at, args.iter().cloned());
                self.argv.splice(outer_at..outer_at, args);
            }
            NativePlatformKind::MacosSeatbelt => {
                if let Some(profile) = &mut self.seatbelt_profile {
                    use std::fmt::Write;
                    for (host, _) in skills {
                        let _ = writeln!(
                            profile,
                            "(deny file-write* (subpath \"{}\"))",
                            escape_sbpl_path(host)
                        );
                    }
                    self.argv[1] = profile.clone();
                }
            }
        }
    }

    /// Attaches ACP-specific read-only toolchain mounts, opt-in credential/config mounts,
    /// extra `PATH` dirs, and the per-run `--host-bridge` Unix socket to this native sandbox spec.
    pub(crate) fn add_acp_options(&mut self, opts: &AcpCroftOptions) {
        match self.platform {
            NativePlatformKind::LinuxBubblewrap => {
                let mount_at = self
                    .bwrap_argv
                    .iter()
                    .position(|arg| arg == "--chdir")
                    .expect("native croft specifies a working directory");
                let outer_at = self.argv.len() - self.bwrap_argv.len() + mount_at;
                let mut args = Vec::new();

                for (host, guest) in &opts.ro_mounts {
                    if host.exists() {
                        args.push("--ro-bind".to_owned());
                        args.push(host.display().to_string());
                        args.push(guest.clone());
                    }
                }
                for (host, guest, readonly) in &opts.config_mounts {
                    if host.exists() {
                        args.push(if *readonly {
                            "--ro-bind".to_owned()
                        } else {
                            "--bind".to_owned()
                        });
                        args.push(host.display().to_string());
                        args.push(guest.clone());
                    }
                }
                if let Some(ref bridge_sock) = opts.host_bridge_socket {
                    args.push("--bind".to_owned());
                    args.push(bridge_sock.display().to_string());
                    args.push("/run/feno/bridge.sock".to_owned());
                }
                if !opts.extra_path_dirs.is_empty() {
                    let mut combined = opts.extra_path_dirs.join(":");
                    combined.push(':');
                    combined.push_str(NATIVE_GUEST_SAFE_PATH);
                    args.push("--setenv".to_owned());
                    args.push("PATH".to_owned());
                    args.push(combined);
                }

                self.bwrap_argv
                    .splice(mount_at..mount_at, args.iter().cloned());
                self.argv.splice(outer_at..outer_at, args);

                if opts.host_bridge_socket.is_some() {
                    let tail = [
                        "--host-bridge".to_owned(),
                        "unix:///run/feno/bridge.sock".to_owned(),
                    ];
                    self.bwrap_argv.extend(tail.iter().cloned());
                    self.argv.extend(tail);
                }
            }
            NativePlatformKind::MacosSeatbelt => {
                if let Some(profile) = &mut self.seatbelt_profile {
                    use std::fmt::Write;
                    for (host, _, readonly) in &opts.config_mounts {
                        if !*readonly {
                            let _ = writeln!(
                                profile,
                                "(allow file-write* (subpath \"{}\"))",
                                escape_sbpl_path(host)
                            );
                        }
                    }
                    if let Some(ref bridge_sock) = opts.host_bridge_socket {
                        let escaped = escape_sbpl_path(bridge_sock);
                        let _ = writeln!(
                            profile,
                            "(allow file-write* (literal \"{escaped}\"))\n\
                             (allow network-outbound (remote unix-socket (literal \"{escaped}\")))\n\
                             (allow network-bind (local ip \"localhost:{GUEST_HOST_BRIDGE_PORT}\"))\n\
                             (allow network-inbound (local ip \"localhost:{GUEST_HOST_BRIDGE_PORT}\"))\n\
                             (allow network-outbound (remote ip \"localhost:{GUEST_HOST_BRIDGE_PORT}\"))"
                        );
                    }
                    self.argv[1] = profile.clone();
                }
                if let Some(ref bridge_sock) = opts.host_bridge_socket {
                    self.argv.push("--host-bridge".to_owned());
                    self.argv
                        .push(format!("unix://{}", bridge_sock.display()));
                }
            }
        }
    }
}

/// Returns `true` if `path` exists on disk as a regular file with executable permissions.
pub fn is_executable_file(path: &Path) -> bool {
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

/// Heuristic distinguishing OCI container image tags (e.g. `"localhost/feno-croft:latest"`,
/// `"ghcr.io/org/feno-croft:v1"`) from filesystem binary paths configured in `croft.image`.
pub fn looks_like_container_image_tag(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.starts_with('/')
        || trimmed.starts_with("./")
        || trimmed.starts_with("../")
        || trimmed.starts_with("~/")
        || trimmed == "~"
        || trimmed.starts_with("$HOME")
        || trimmed.starts_with("$XDG_RUNTIME_DIR")
    {
        return false;
    }
    if trimmed.contains(':') || trimmed.contains('@') {
        return true;
    }
    for registry_prefix in ["localhost/", "docker.io/", "ghcr.io/", "quay.io/"] {
        if trimmed.starts_with(registry_prefix) {
            return true;
        }
    }
    false
}

/// Locates the `feno-croft` guest MCP binary on the host for `croft.kind = "native"`:
/// 1. `config.image` if non-empty and either exists on disk or does not look like an OCI image tag.
/// 2. `FENO_CROFT_BIN` environment variable if set and executable.
/// 3. Adjacent to `CARGO_BIN_EXE_fenod` or `std::env::current_exe()` (`parent()/feno-croft` and `parent()/../feno-croft`).
/// 4. `$PATH` search for `feno-croft`.
/// 5. Actionable error instructing the operator to install `feno-croft` or set `FENO_CROFT_BIN`.
pub fn resolve_feno_croft_binary(config: &CroftConfig) -> Result<PathBuf> {
    let feno_croft_env = std::env::var_os("FENO_CROFT_BIN");
    let cargo_fenod_exe = std::env::var_os("CARGO_BIN_EXE_fenod");
    let current_exe = std::env::current_exe().ok();
    let path_var = std::env::var_os("PATH");

    resolve_feno_croft_binary_with(
        config,
        feno_croft_env.as_deref(),
        cargo_fenod_exe.as_deref(),
        current_exe.as_deref(),
        path_var.as_deref(),
    )
}

pub fn resolve_feno_croft_binary_with(
    config: &CroftConfig,
    feno_croft_env: Option<&OsStr>,
    cargo_fenod_exe: Option<&OsStr>,
    current_exe: Option<&Path>,
    path_var: Option<&OsStr>,
) -> Result<PathBuf> {
    resolve_with_libexec(
        config,
        feno_croft_env,
        cargo_fenod_exe,
        current_exe,
        path_var,
        || feno_protocol::paths::PlatformPaths::native_croft_libexec(current_exe),
    )
}

fn resolve_with_libexec(
    config: &CroftConfig,
    feno_croft_env: Option<&OsStr>,
    cargo_fenod_exe: Option<&OsStr>,
    current_exe: Option<&Path>,
    path_var: Option<&OsStr>,
    libexec: impl FnOnce() -> Option<PathBuf>,
) -> Result<PathBuf> {
    let image_trimmed = config.image.trim();
    if !image_trimmed.is_empty() {
        let expanded = expand_path(image_trimmed);
        if is_executable_file(&expanded) {
            return Ok(expanded);
        }
        if expanded.exists() {
            bail!(
                "configured croft.image '{}' for croft.kind = 'native' exists but is not an executable file",
                expanded.display()
            );
        }
        if !looks_like_container_image_tag(image_trimmed) {
            bail!(
                "configured croft.image '{}' for croft.kind = 'native' does not exist; provide a valid executable path, install feno-croft on PATH, or set FENO_CROFT_BIN",
                expanded.display()
            );
        }
    }

    if let Some(env_raw) = feno_croft_env {
        let env_str = env_raw.to_string_lossy();
        let trimmed = env_str.trim();
        if !trimmed.is_empty() {
            let candidate = expand_path(trimmed);
            if is_executable_file(&candidate) {
                return Ok(candidate);
            }
        }
    }

    if let Some(path) = libexec() {
        return Ok(path);
    }

    for base_exe in [
        cargo_fenod_exe.map(PathBuf::from),
        current_exe.map(Path::to_path_buf),
    ]
    .into_iter()
    .flatten()
    {
        if let Some(parent) = base_exe.parent() {
            let sibling = parent.join("feno-croft");
            if is_executable_file(&sibling) {
                return Ok(sibling);
            }
            if let Some(grandparent) = parent.parent() {
                let parent_sibling = grandparent.join("feno-croft");
                if is_executable_file(&parent_sibling) {
                    return Ok(parent_sibling);
                }
            }
        }
    }

    if let Some(paths) = path_var {
        for dir in std::env::split_paths(paths) {
            let candidate = dir.join("feno-croft");
            if is_executable_file(&candidate) {
                return Ok(candidate);
            }
        }
    }

    bail!(
        "could not locate 'feno-croft' binary for croft.kind = 'native'; install feno-croft on PATH or set FENO_CROFT_BIN"
    )
}

/// Preflight check ensuring the platform's native OS sandbox tool (`bwrap` on Linux,
/// `/usr/bin/sandbox-exec` on macOS, plus `pasta` for Linux `PublicOnly`) is installed and runnable.
pub async fn verify_native_preflight(
    platform: NativePlatformKind,
    network_mode: NetworkMode,
    runner: &dyn CommandRunner,
    timeout: Duration,
) -> Result<()> {
    match platform {
        NativePlatformKind::LinuxBubblewrap => {
            let version_args = vec!["--version".to_string()];
            let out = runner
                .run("bwrap", &version_args, None, timeout)
                .await
                .context(
                    "native sandbox preflight failed: could not execute 'bwrap --version' (install bubblewrap)",
                )?;
            if !out.success() {
                bail!(
                    "native sandbox preflight failed: 'bwrap --version' exited with {}: {}",
                    out.status_code,
                    out.stderr.trim()
                );
            }

            if network_mode == NetworkMode::PublicOnly {
                let pasta_out = runner
                    .run("pasta", &version_args, None, timeout)
                    .await
                    .context(
                        "native sandbox preflight failed: network_mode = 'public_only' requires 'pasta' (install passt)",
                    )?;
                if !pasta_out.success() {
                    bail!(
                        "native sandbox preflight failed: 'pasta --version' exited with {}: {}",
                        pasta_out.status_code,
                        pasta_out.stderr.trim()
                    );
                }
            }
            Ok(())
        }
        NativePlatformKind::MacosSeatbelt => {
            let seatbelt = Path::new("/usr/bin/sandbox-exec");
            if !is_executable_file(seatbelt) {
                bail!(
                    "native sandbox preflight failed: macOS Seatbelt binary '/usr/bin/sandbox-exec' is missing or not executable"
                );
            }
            Ok(())
        }
    }
}

fn allowlist_proxy_env_vars() -> Vec<(String, String)> {
    vec![
        ("HTTP_PROXY".to_string(), GUEST_LOCAL_PROXY_URL.to_string()),
        ("HTTPS_PROXY".to_string(), GUEST_LOCAL_PROXY_URL.to_string()),
        ("http_proxy".to_string(), GUEST_LOCAL_PROXY_URL.to_string()),
        ("https_proxy".to_string(), GUEST_LOCAL_PROXY_URL.to_string()),
        ("NO_PROXY".to_string(), "127.0.0.1,localhost".to_string()),
        ("no_proxy".to_string(), "127.0.0.1,localhost".to_string()),
    ]
}

/// Appends either `--symlink <target> <guest_dest>` (for Fedora/usrmerge symlinks into `usr/...`
/// or `/usr/...`) or `--ro-bind <host_path> <guest_dest>` (for real directories/files and for
/// symlinks pointing outside `/usr`, such as `/etc/resolv.conf -> ../run/systemd/resolve/stub-resolv.conf`).
pub fn append_linux_curated_ro_mount(
    argv: &mut Vec<String>,
    host_path: &Path,
    guest_dest: &Path,
) {
    let Ok(sym_meta) = std::fs::symlink_metadata(host_path) else {
        return;
    };
    let dest_str = guest_dest.display().to_string();

    if sym_meta.file_type().is_symlink() {
        if let Ok(target) = std::fs::read_link(host_path) {
            let target_str = target.to_string_lossy();
            if target_str.starts_with("usr/") || target_str.starts_with("/usr/") {
                argv.push("--symlink".to_string());
                argv.push(target_str.into_owned());
                argv.push(dest_str);
            } else if std::fs::metadata(host_path).is_ok() {
                argv.push("--ro-bind".to_string());
                argv.push(host_path.display().to_string());
                argv.push(dest_str);
            }
        }
    } else {
        argv.push("--ro-bind".to_string());
        argv.push(host_path.display().to_string());
        argv.push(dest_str);
    }
}

fn build_linux_public_only_pasta_wrapper_script() -> String {
    let nft_ruleset = build_public_only_nft_ruleset();
    let mut ipt_fallback = String::new();
    for cmd in build_public_only_iptables_commands() {
        ipt_fallback.push_str(&cmd.join(" "));
        ipt_fallback.push('\n');
    }
    format!(
        "if nft -f - <<'__FENO_NFT__' 2>/dev/null\n\
         {nft_ruleset}\
         __FENO_NFT__\n\
         then\n\
         \t:\n\
         else\n\
         {ipt_fallback}\
         fi\n\
         exec \"$@\"\n"
    )
}

/// Builds a native sandbox run specification for either `LinuxBubblewrap` or `MacosSeatbelt`.
#[allow(clippy::too_many_arguments)]
pub fn build_native_run_spec(
    platform: NativePlatformKind,
    instance_name: String,
    config: &CroftConfig,
    mode: RunMode,
    feno_croft_bin: &Path,
    workspace_dir: &Path,
    cache_dir: &Path,
    ipc_dir: &Path,
    proxy_endpoint: Option<&ProxyEndpointSpec>,
) -> Result<NativeRunSpec> {
    if config.kind != CroftKind::Native {
        bail!(
            "build_native_run_spec requires CroftKind::Native, got '{}'",
            config.kind.as_str()
        );
    }

    let proxy_sock_path = match (config.network_mode, proxy_endpoint) {
        (NetworkMode::Allowlist, Some(ProxyEndpointSpec::Unix { host_path })) => {
            Some(host_path.as_path())
        }
        (NetworkMode::Allowlist, Some(_)) => {
            bail!("CroftKind::Native in NetworkMode::Allowlist requires a Unix proxy_endpoint")
        }
        (NetworkMode::Allowlist, None) => {
            bail!("CroftKind::Native in NetworkMode::Allowlist requires proxy_endpoint")
        }
        (_, _) => None,
    };

    match platform {
        NativePlatformKind::LinuxBubblewrap => build_linux_bwrap_run_spec(
            instance_name,
            config.network_mode,
            mode,
            feno_croft_bin,
            workspace_dir,
            cache_dir,
            ipc_dir,
            proxy_sock_path,
        ),
        NativePlatformKind::MacosSeatbelt => build_macos_seatbelt_run_spec(
            instance_name,
            config.network_mode,
            mode,
            feno_croft_bin,
            workspace_dir,
            cache_dir,
            ipc_dir,
            proxy_sock_path,
        ),
    }
}

/// Builds the Linux `bubblewrap` (`bwrap`) sandbox execution specification.
#[allow(clippy::too_many_arguments)]
pub fn build_linux_bwrap_run_spec(
    instance_name: String,
    network_mode: NetworkMode,
    mode: RunMode,
    feno_croft_bin: &Path,
    workspace_dir: &Path,
    cache_dir: &Path,
    ipc_dir: &Path,
    proxy_sock: Option<&Path>,
) -> Result<NativeRunSpec> {
    if network_mode == NetworkMode::Allowlist && proxy_sock.is_none() {
        bail!("Linux bwrap NetworkMode::Allowlist requires a host proxy Unix socket path");
    }

    let mut bwrap_argv = vec![
        "--unshare-user".to_string(),
        "--unshare-pid".to_string(),
        "--unshare-uts".to_string(),
        "--unshare-ipc".to_string(),
        "--unshare-cgroup-try".to_string(),
    ];

    if matches!(network_mode, NetworkMode::None | NetworkMode::Allowlist) {
        bwrap_argv.push("--unshare-net".to_string());
    }

    bwrap_argv.push("--die-with-parent".to_string());
    bwrap_argv.push("--new-session".to_string());

    // Hard Invariant #1 (Zero Secrets): wipe host environment and inject explicit safe guest vars ONLY.
    bwrap_argv.push("--clearenv".to_string());
    for (key, val) in [
        ("PATH", NATIVE_GUEST_SAFE_PATH),
        ("HOME", NATIVE_GUEST_SAFE_HOME),
        ("USER", NATIVE_GUEST_SAFE_USER),
        ("CARGO_HOME", "/cache/cargo"),
        ("GOMODCACHE", "/cache/gomod"),
        ("npm_config_cache", "/cache/npm"),
    ] {
        bwrap_argv.push("--setenv".to_string());
        bwrap_argv.push(key.to_string());
        bwrap_argv.push(val.to_string());
    }

    if network_mode == NetworkMode::Allowlist {
        for (key, val) in allowlist_proxy_env_vars() {
            bwrap_argv.push("--setenv".to_string());
            bwrap_argv.push(key);
            bwrap_argv.push(val);
        }
    }

    // Core synthetic & ephemeral guest filesystems.
    bwrap_argv.extend([
        "--proc".to_string(),
        "/proc".to_string(),
        "--dev".to_string(),
        "/dev".to_string(),
        "--tmpfs".to_string(),
        "/tmp".to_string(),
        "--dir".to_string(),
        NATIVE_GUEST_SAFE_HOME.to_string(),
        "--dir".to_string(),
        "/tmp/artifacts".to_string(),
    ]);

    // Curated read-only OS toolchain & TLS certificate paths.
    for raw_path in LINUX_CURATED_RO_SYSTEM_PATHS {
        let p = Path::new(raw_path);
        append_linux_curated_ro_mount(&mut bwrap_argv, p, p);
    }

    if matches!(
        network_mode,
        NetworkMode::PublicOnly | NetworkMode::Unrestricted
    ) {
        for raw_dns_path in LINUX_CURATED_RO_DNS_PATHS {
            let p = Path::new(raw_dns_path);
            append_linux_curated_ro_mount(&mut bwrap_argv, p, p);
        }
    }

    // Mount the `feno-croft` binary itself read-only at a dedicated guest path so builds outside
    // `/usr` (e.g. `target/debug/feno-croft` or `~/.cargo/bin/feno-croft`) work without mounting
    // host `$HOME` or `/tmp`.
    bwrap_argv.extend([
        "--ro-bind".to_string(),
        feno_croft_bin.display().to_string(),
        NATIVE_GUEST_CROFT_BIN.to_string(),
    ]);

    // Workspace & cache mounts (`Mutating` RW vs `Readonly` VFS-enforced RO).
    let bind_flag = match mode {
        RunMode::Mutating => "--bind",
        RunMode::Readonly => "--ro-bind",
    };
    bwrap_argv.extend([
        bind_flag.to_string(),
        workspace_dir.display().to_string(),
        "/workspace".to_string(),
        bind_flag.to_string(),
        cache_dir.display().to_string(),
        "/cache".to_string(),
    ]);

    // Host <-> guest RPC & allowlist proxy Unix domain socket mounts.
    bwrap_argv.extend([
        "--bind".to_string(),
        ipc_dir.display().to_string(),
        "/run/feno".to_string(),
    ]);
    if let Some(host_proxy) = proxy_sock {
        bwrap_argv.extend([
            "--bind".to_string(),
            host_proxy.display().to_string(),
            "/run/feno/proxy.sock".to_string(),
        ]);
    }

    bwrap_argv.extend([
        "--chdir".to_string(),
        "/workspace".to_string(),
        "--".to_string(),
        NATIVE_GUEST_CROFT_BIN.to_string(),
        "--listen".to_string(),
        "unix:///run/feno/rpc.sock".to_string(),
    ]);

    if network_mode == NetworkMode::Allowlist {
        bwrap_argv.extend([
            "--proxy-bridge".to_string(),
            "unix:///run/feno/proxy.sock".to_string(),
        ]);
    }

    let (program, argv) = if network_mode == NetworkMode::PublicOnly {
        let fw_script = build_linux_public_only_pasta_wrapper_script();
        let mut pasta_argv = vec![
            "--quiet".to_string(),
            "--config-net".to_string(),
            "--no-map-gw".to_string(),
            "--dns-forward".to_string(),
            "169.254.1.1".to_string(),
            "--".to_string(),
            "/bin/sh".to_string(),
            "-e".to_string(),
            "-c".to_string(),
            fw_script,
            "feno-native-fw".to_string(),
            "bwrap".to_string(),
        ];
        pasta_argv.extend(bwrap_argv.iter().cloned());
        ("pasta".to_string(), pasta_argv)
    } else {
        ("bwrap".to_string(), bwrap_argv.clone())
    };

    let host_path_env = std::env::var("PATH")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| NATIVE_GUEST_SAFE_PATH.to_string());

    Ok(NativeRunSpec {
        instance_name,
        platform: NativePlatformKind::LinuxBubblewrap,
        mode,
        network_mode,
        program,
        argv,
        bwrap_argv,
        seatbelt_profile: None,
        host_env: vec![("PATH".to_string(), host_path_env)],
        host_chdir: None,
        rpc_endpoint: CroftEndpoint::Unix(ipc_dir.join("rpc.sock")),
        proxy_endpoint: proxy_sock.map(|p| ProxyEndpointSpec::Unix {
            host_path: p.to_path_buf(),
        }),
    })
}

fn escape_sbpl_path(path: &Path) -> String {
    path.display()
        .to_string()
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
}

/// Generates an Apple Seatbelt (`sandbox-exec`) SBPL profile enforcing filesystem write isolation
/// (`Mutating` vs `Readonly`) and host network policy (`None`, `Allowlist`, `PublicOnly`, `Unrestricted`).
pub fn build_macos_seatbelt_profile(
    mode: RunMode,
    network_mode: NetworkMode,
    workspace_dir: &Path,
    cache_dir: &Path,
    ipc_dir: &Path,
    proxy_sock: Option<&Path>,
) -> String {
    let ws = escape_sbpl_path(workspace_dir);
    let cache = escape_sbpl_path(cache_dir);
    let ipc = escape_sbpl_path(ipc_dir);

    let mut profile = String::from(
        "(version 1)\n\
         (deny default)\n\
         (allow process*)\n\
         (allow signal (target same-sandbox))\n\
         (allow sysctl-read)\n\
         (allow mach-lookup)\n\
         (allow ipc-posix-shm-read*)\n\
         (allow file-read*)\n\
         (deny file-write*)\n\
         (allow file-write*\n\
         \t(literal \"/dev/null\")\n\
         \t(literal \"/dev/zero\")\n\
         \t(literal \"/dev/random\")\n\
         \t(literal \"/dev/urandom\")\n\
         \t(subpath \"/private/tmp\")\n\
         \t(subpath \"/tmp\")\n",
    );
    profile.push_str(&format!("\t(subpath \"{ipc}\")\n"));
    if let Some(ps) = proxy_sock {
        let escaped_ps = escape_sbpl_path(ps);
        profile.push_str(&format!("\t(literal \"{escaped_ps}\")\n"));
    }
    if mode == RunMode::Mutating {
        profile.push_str(&format!("\t(subpath \"{ws}\")\n"));
        profile.push_str(&format!("\t(subpath \"{cache}\")\n"));
    }
    profile.push_str(")\n");

    // Enforce network_mode on the macOS Seatbelt boundary.
    profile.push_str("(deny network*)\n");
    profile.push_str(&format!(
        "(allow network* (local unix-socket (subpath \"{ipc}\")))\n\
         (allow network-outbound (remote unix-socket (subpath \"{ipc}\")))\n"
    ));

    match network_mode {
        NetworkMode::None => {}
        NetworkMode::Allowlist => {
            if let Some(ps) = proxy_sock {
                let escaped_ps = escape_sbpl_path(ps);
                profile.push_str(&format!(
                    "(allow network-outbound (remote unix-socket (literal \"{escaped_ps}\")))\n"
                ));
            }
            profile.push_str(&format!(
                "(allow network-bind (local ip \"localhost:{GUEST_LOCAL_PROXY_PORT}\"))\n\
                 (allow network-inbound (local ip \"localhost:{GUEST_LOCAL_PROXY_PORT}\"))\n\
                 (allow network-outbound (remote ip \"localhost:{GUEST_LOCAL_PROXY_PORT}\"))\n"
            ));
        }
        NetworkMode::PublicOnly => {
            profile.push_str(
                "(allow network-outbound (remote tcp))\n\
                 (allow network-outbound (remote udp))\n\
                 (deny network-outbound\n\
                 \t(remote ip \"localhost:*\")\n\
                 \t(remote ip \"127.0.0.1:*\")\n\
                 \t(remote ip \"169.254.169.254:*\"))\n",
            );
        }
        NetworkMode::Unrestricted => {
            profile.push_str(
                "(allow network-outbound)\n\
                 (allow network-bind (local ip \"*:*\"))\n\
                 (allow network-inbound (local ip \"*:*\"))\n",
            );
        }
    }

    profile
}

#[allow(clippy::too_many_arguments)]
pub fn build_macos_seatbelt_run_spec(
    instance_name: String,
    network_mode: NetworkMode,
    mode: RunMode,
    feno_croft_bin: &Path,
    workspace_dir: &Path,
    cache_dir: &Path,
    ipc_dir: &Path,
    proxy_sock: Option<&Path>,
) -> Result<NativeRunSpec> {
    if network_mode == NetworkMode::Allowlist && proxy_sock.is_none() {
        bail!("macOS Seatbelt NetworkMode::Allowlist requires a host proxy Unix socket path");
    }

    let profile = build_macos_seatbelt_profile(
        mode,
        network_mode,
        workspace_dir,
        cache_dir,
        ipc_dir,
        proxy_sock,
    );
    let rpc_sock = ipc_dir.join("rpc.sock");

    let mut argv = vec![
        "-p".to_string(),
        profile.clone(),
        feno_croft_bin.display().to_string(),
        "--listen".to_string(),
        format!("unix://{}", rpc_sock.display()),
        "--workspace".to_string(),
        workspace_dir.display().to_string(),
        "--artifact-dir".to_string(),
        "/tmp/artifacts".to_string(),
    ];
    if let Some(ps) = proxy_sock {
        argv.push("--proxy-bridge".to_string());
        argv.push(format!("unix://{}", ps.display()));
    }

    let mut host_env = vec![
        ("PATH".to_string(), NATIVE_GUEST_SAFE_PATH.to_string()),
        ("HOME".to_string(), NATIVE_GUEST_SAFE_HOME.to_string()),
        ("USER".to_string(), NATIVE_GUEST_SAFE_USER.to_string()),
        (
            "CARGO_HOME".to_string(),
            cache_dir.join("cargo").display().to_string(),
        ),
        (
            "GOMODCACHE".to_string(),
            cache_dir.join("gomod").display().to_string(),
        ),
        (
            "npm_config_cache".to_string(),
            cache_dir.join("npm").display().to_string(),
        ),
    ];
    if network_mode == NetworkMode::Allowlist {
        host_env.extend(allowlist_proxy_env_vars());
    }

    Ok(NativeRunSpec {
        instance_name,
        platform: NativePlatformKind::MacosSeatbelt,
        mode,
        network_mode,
        program: "/usr/bin/sandbox-exec".to_string(),
        argv,
        bwrap_argv: Vec::new(),
        seatbelt_profile: Some(profile),
        host_env,
        host_chdir: Some(workspace_dir.to_path_buf()),
        rpc_endpoint: CroftEndpoint::Unix(rpc_sock),
        proxy_endpoint: proxy_sock.map(|p| ProxyEndpointSpec::Unix {
            host_path: p.to_path_buf(),
        }),
    })
}

/// Spawns a `NativeRunSpec` as an isolated child process group with `kill_on_drop(true)`.
pub fn spawn_native_sandbox(spec: &NativeRunSpec) -> Result<Child> {
    if let Some(ProxyEndpointSpec::Unix { host_path }) = &spec.proxy_endpoint
        && std::fs::symlink_metadata(host_path).is_err()
    {
        if let Some(parent) = host_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let _ = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(host_path);
    }

    if spec.platform == NativePlatformKind::MacosSeatbelt {
        let _ = std::fs::create_dir_all(NATIVE_GUEST_SAFE_HOME);
        let _ = std::fs::create_dir_all("/tmp/artifacts");
    }

    let mut cmd = Command::new(&spec.program);
    cmd.args(&spec.argv)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    for (k, v) in &spec.host_env {
        cmd.env(k, v);
    }
    if let Some(chdir) = &spec.host_chdir {
        cmd.current_dir(chdir);
    }

    #[cfg(unix)]
    {
        cmd.process_group(0);
    }

    cmd.spawn().with_context(|| {
        format!(
            "failed spawning native sandbox '{}' via '{}'",
            spec.instance_name, spec.program
        )
    })
}

/// Gracefully signals and reaps a spawned native sandbox process group (`SIGTERM` -> `SIGKILL`).
pub async fn stop_native_child(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        let pgid = -(pid as libc::pid_t);
        // SAFETY: `pgid` targets the dedicated process group created via `cmd.process_group(0)`.
        unsafe {
            let _ = libc::kill(pgid, libc::SIGTERM);
        }
        let _ = tokio::time::timeout(Duration::from_millis(300), child.wait()).await;
        // Always sweep the entire dedicated process group with SIGKILL afterwards so wrapper
        // sub-supervisors (such as `bwrap` spawned inside `pasta` in `PublicOnly` mode) and their
        // `--die-with-parent --unshare-pid` namespaces are unconditionally reaped.
        // SAFETY: `pgid` is our dedicated negative process group ID.
        unsafe {
            let _ = libc::kill(pgid, libc::SIGKILL);
        }
    }

    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_native_config(image: &str, network_mode: NetworkMode) -> CroftConfig {
        CroftConfig {
            kind: CroftKind::Native,
            oci_runtime: None,
            image: image.to_string(),
            cpus: 2,
            memory_mb: 2048,
            max_ephemeral_workers: 2,
            network_mode,
            allowed_domains: if network_mode == NetworkMode::Allowlist {
                vec!["crates.io".to_string()]
            } else {
                vec![]
            },
        }
    }

    fn make_executable(path: &Path) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, b"#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    #[test]
    fn binary_discovery_honors_precedence_and_skips_container_image_tags() {
        let tmp = tempfile::tempdir().unwrap();
        let explicit_bin = tmp.path().join("custom/my-croft");
        let env_bin = tmp.path().join("env/feno-croft");
        let adj_fenod = tmp.path().join("target/debug/deps/fenod-test");
        let adj_croft = tmp.path().join("target/debug/feno-croft");
        let path_dir = tmp.path().join("usr-bin");
        let path_croft = path_dir.join("feno-croft");

        make_executable(&explicit_bin);
        make_executable(&env_bin);
        make_executable(&adj_fenod);
        make_executable(&adj_croft);
        make_executable(&path_croft);

        // 1. Explicit filesystem path in `config.image` wins over everything.
        let cfg_explicit = sample_native_config(&explicit_bin.display().to_string(), NetworkMode::None);
        let found = resolve_feno_croft_binary_with(
            &cfg_explicit,
            Some(env_bin.as_os_str()),
            None,
            Some(&adj_fenod),
            Some(path_dir.as_os_str()),
        )
        .unwrap();
        assert_eq!(found, explicit_bin);

        // 2. Container image tag in `config.image` (e.g. `localhost/feno-croft:latest`) is ignored
        //    so `FENO_CROFT_BIN` wins next.
        let cfg_tag = sample_native_config("localhost/feno-croft:latest", NetworkMode::None);
        let found = resolve_feno_croft_binary_with(
            &cfg_tag,
            Some(env_bin.as_os_str()),
            None,
            Some(&adj_fenod),
            Some(path_dir.as_os_str()),
        )
        .unwrap();
        assert_eq!(found, env_bin);

        // A packaged guest takes precedence over the adjacent development binary.
        let installed = tmp.path().join("libexec/feno/feno-croft");
        make_executable(&installed);
        let found = resolve_with_libexec(
            &cfg_tag,
            None,
            None,
            Some(&adj_fenod),
            Some(path_dir.as_os_str()),
            || Some(installed.clone()),
        )
        .unwrap();
        assert_eq!(found, installed);

        // Simulate an unpackaged build even on a host with feno installed.
        let found = resolve_with_libexec(
            &cfg_tag,
            None,
            None,
            Some(&adj_fenod),
            Some(path_dir.as_os_str()),
            || None,
        )
        .unwrap();
        assert_eq!(found, adj_croft);

        // 4. `$PATH` fallback.
        let cfg_empty = sample_native_config("", NetworkMode::None);
        let found = resolve_with_libexec(
            &cfg_empty,
            None,
            None,
            None,
            Some(path_dir.as_os_str()),
            || None,
        )
        .unwrap();
        assert_eq!(found, path_croft);

        // 5. Actionable error when binary cannot be located anywhere.
        let empty_dir = tmp.path().join("empty-path");
        std::fs::create_dir_all(&empty_dir).unwrap();
        let err = resolve_with_libexec(
            &cfg_empty,
            None,
            None,
            None,
            Some(empty_dir.as_os_str()),
            || None,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("could not locate 'feno-croft' binary for croft.kind = 'native'"),
            "unexpected error: {err}"
        );
        assert!(err.contains("FENO_CROFT_BIN"), "unexpected error: {err}");
    }

    #[cfg(unix)]
    #[test]
    fn linux_curated_mount_emits_symlink_for_usrmerge_and_ro_bind_for_external_symlinks() {
        let tmp = tempfile::tempdir().unwrap();
        let real_usr = tmp.path().join("usr/bin");
        std::fs::create_dir_all(&real_usr).unwrap();

        let bin_link = tmp.path().join("bin");
        std::os::unix::fs::symlink("usr/bin", &bin_link).unwrap();

        let stub_resolv = tmp.path().join("run-systemd-stub-resolv.conf");
        std::fs::write(&stub_resolv, "nameserver 127.0.0.53\n").unwrap();
        let resolv_link = tmp.path().join("resolv.conf");
        std::os::unix::fs::symlink(&stub_resolv, &resolv_link).unwrap();

        let mut argv = Vec::new();
        append_linux_curated_ro_mount(&mut argv, &bin_link, Path::new("/bin"));
        append_linux_curated_ro_mount(&mut argv, &resolv_link, Path::new("/etc/resolv.conf"));
        append_linux_curated_ro_mount(&mut argv, &real_usr, Path::new("/usr/bin"));

        assert_eq!(
            argv,
            vec![
                "--symlink",
                "usr/bin",
                "/bin",
                "--ro-bind",
                &resolv_link.display().to_string(),
                "/etc/resolv.conf",
                "--ro-bind",
                &real_usr.display().to_string(),
                "/usr/bin",
            ]
        );
    }

    #[test]
    fn linux_bwrap_spec_enforces_zero_secrets_readonly_mounts_and_all_four_network_modes() {
        let croft_bin = Path::new("/tmp/build/feno-croft");
        let ws = Path::new("/srv/feno/ws");
        let cache = Path::new("/srv/feno/cache");
        let ipc = Path::new("/run/user/1000/feno/p-123");
        let proxy = Path::new("/run/user/1000/feno/x-123.sock");

        // 1. Readonly + None
        let ro_none = build_linux_bwrap_run_spec(
            "feno-core-ro-1".into(),
            NetworkMode::None,
            RunMode::Readonly,
            croft_bin,
            ws,
            cache,
            ipc,
            None,
        )
        .unwrap();
        assert_eq!(ro_none.program, "bwrap");
        assert!(ro_none.bwrap_argv.contains(&"--clearenv".to_string()));
        assert!(ro_none.bwrap_argv.contains(&"--unshare-net".to_string()));
        assert!(ro_none.bwrap_argv.contains(&"--unshare-user".to_string()));
        assert!(ro_none.bwrap_argv.contains(&"--unshare-pid".to_string()));
        assert!(ro_none.bwrap_argv.contains(&"--die-with-parent".to_string()));
        assert!(ro_none.bwrap_argv.contains(&"--new-session".to_string()));
        assert!(
            !ro_none.bwrap_argv.iter().any(|a| a == "/etc/resolv.conf" || a == "/etc/hosts"),
            "airgapped None mode must not mount /etc/resolv.conf or /etc/hosts"
        );
        assert!(
            ro_none
                .bwrap_argv
                .windows(3)
                .any(|w| w == ["--ro-bind", "/srv/feno/ws", "/workspace"])
        );
        assert!(
            ro_none
                .bwrap_argv
                .windows(3)
                .any(|w| w == ["--ro-bind", "/srv/feno/cache", "/cache"])
        );

        // Verify ONLY explicit safe `--setenv` keys exist.
        for win in ro_none.bwrap_argv.windows(3) {
            if win[0] == "--setenv" {
                assert!(
                    matches!(
                        win[1].as_str(),
                        "PATH" | "HOME" | "USER" | "CARGO_HOME" | "GOMODCACHE" | "npm_config_cache"
                    ),
                    "unexpected guest env key: {}",
                    win[1]
                );
            }
        }

        // 2. Mutating + Allowlist
        let mut_allow = build_linux_bwrap_run_spec(
            "feno-core-primary".into(),
            NetworkMode::Allowlist,
            RunMode::Mutating,
            croft_bin,
            ws,
            cache,
            ipc,
            Some(proxy),
        )
        .unwrap();
        assert_eq!(mut_allow.program, "bwrap");
        assert!(mut_allow.bwrap_argv.contains(&"--unshare-net".to_string()));
        assert!(
            mut_allow
                .bwrap_argv
                .windows(3)
                .any(|w| w == ["--bind", "/srv/feno/ws", "/workspace"])
        );
        assert!(
            mut_allow
                .bwrap_argv
                .windows(3)
                .any(|w| w == ["--bind", "/srv/feno/cache", "/cache"])
        );
        assert!(
            mut_allow
                .bwrap_argv
                .windows(3)
                .any(|w| w == ["--bind", "/run/user/1000/feno/x-123.sock", "/run/feno/proxy.sock"])
        );
        assert!(
            mut_allow
                .bwrap_argv
                .windows(2)
                .any(|w| w == ["--proxy-bridge", "unix:///run/feno/proxy.sock"])
        );
        assert!(
            mut_allow
                .bwrap_argv
                .windows(3)
                .any(|w| w == ["--setenv", "HTTPS_PROXY", "http://127.0.0.1:8118"])
        );

        // 3. PublicOnly wraps bwrap inside `pasta --config-net --no-map-gw --dns-forward 169.254.1.1` + nft firewall
        let pub_only = build_linux_bwrap_run_spec(
            "feno-core-pub".into(),
            NetworkMode::PublicOnly,
            RunMode::Readonly,
            croft_bin,
            ws,
            cache,
            ipc,
            None,
        )
        .unwrap();
        assert_eq!(pub_only.program, "pasta");
        assert!(pub_only.argv.contains(&"--no-map-gw".to_string()));
        assert!(pub_only.argv.contains(&"169.254.1.1".to_string()));
        assert!(
            !pub_only.bwrap_argv.contains(&"--unshare-net".to_string()),
            "bwrap must inherit pasta's firewalled netns in PublicOnly mode"
        );
        assert!(
            pub_only
                .argv
                .iter()
                .any(|a| a.contains("table inet feno_public_only") && a.contains("169.254.0.0/16"))
        );

        // 4. Unrestricted omits `--unshare-net` while preserving user/PID/mount/IPC/env isolation
        let unres = build_linux_bwrap_run_spec(
            "feno-core-unr".into(),
            NetworkMode::Unrestricted,
            RunMode::Mutating,
            croft_bin,
            ws,
            cache,
            ipc,
            None,
        )
        .unwrap();
        assert_eq!(unres.program, "bwrap");
        assert!(!unres.bwrap_argv.contains(&"--unshare-net".to_string()));
        assert!(unres.bwrap_argv.contains(&"--unshare-pid".to_string()));
        assert!(unres.bwrap_argv.contains(&"--clearenv".to_string()));
    }

    #[test]
    fn macos_seatbelt_profile_and_spec_enforce_mutating_vs_readonly_and_network_modes() {
        let ws = Path::new("/Users/bot/feno/workspace");
        let cache = Path::new("/Users/bot/feno/cache");
        let ipc = Path::new("/tmp/feno/p-core");
        let proxy = Path::new("/tmp/feno/x-core.sock");

        // 1. Readonly + None
        let ro_none_sbpl = build_macos_seatbelt_profile(
            RunMode::Readonly,
            NetworkMode::None,
            ws,
            cache,
            ipc,
            None,
        );
        assert!(ro_none_sbpl.contains("(version 1)"));
        assert!(ro_none_sbpl.contains("(deny file-write*)"));
        assert!(ro_none_sbpl.contains("(subpath \"/private/tmp\")"));
        assert!(ro_none_sbpl.contains("(subpath \"/tmp\")"));
        assert!(ro_none_sbpl.contains("(subpath \"/tmp/feno/p-core\")"));
        assert!(
            !ro_none_sbpl.contains("/Users/bot/feno/workspace"),
            "Readonly Seatbelt profile must deny writes to workspace: {ro_none_sbpl}"
        );
        assert!(
            !ro_none_sbpl.contains("/Users/bot/feno/cache"),
            "Readonly Seatbelt profile must deny writes to cache: {ro_none_sbpl}"
        );
        assert!(ro_none_sbpl.contains("(deny network*)"));
        assert!(
            ro_none_sbpl
                .contains("(allow network* (local unix-socket (subpath \"/tmp/feno/p-core\")))")
        );
        assert!(!ro_none_sbpl.contains("localhost:8118"));
        assert!(!ro_none_sbpl.contains("(allow network-outbound)"));

        // 2. Mutating + Allowlist
        let cfg_allow = sample_native_config("/usr/local/bin/feno-croft", NetworkMode::Allowlist);
        let mut_allow_spec = build_native_run_spec(
            NativePlatformKind::MacosSeatbelt,
            "feno-core-primary".into(),
            &cfg_allow,
            RunMode::Mutating,
            Path::new("/usr/local/bin/feno-croft"),
            ws,
            cache,
            ipc,
            Some(&ProxyEndpointSpec::Unix {
                host_path: proxy.to_path_buf(),
            }),
        )
        .unwrap();
        assert_eq!(mut_allow_spec.program, "/usr/bin/sandbox-exec");
        assert_eq!(mut_allow_spec.argv[0], "-p");
        assert!(
            mut_allow_spec
                .argv
                .contains(&"unix:///tmp/feno/x-core.sock".to_string())
        );
        assert!(
            mut_allow_spec
                .host_env
                .contains(&("HTTP_PROXY".into(), "http://127.0.0.1:8118".into()))
        );

        let sbpl = mut_allow_spec.seatbelt_profile.unwrap();
        assert!(sbpl.contains("(subpath \"/Users/bot/feno/workspace\")"));
        assert!(sbpl.contains("(subpath \"/Users/bot/feno/cache\")"));
        assert!(sbpl.contains(
            "(allow network-outbound (remote unix-socket (literal \"/tmp/feno/x-core.sock\")))"
        ));
        assert!(sbpl.contains("(allow network-bind (local ip \"localhost:8118\"))"));
        assert!(sbpl.contains("(allow network-outbound (remote ip \"localhost:8118\"))"));
        assert!(!sbpl.contains("(allow network-outbound (remote tcp))"));

        // 3. PublicOnly vs Unrestricted
        let pub_sbpl = build_macos_seatbelt_profile(
            RunMode::Readonly,
            NetworkMode::PublicOnly,
            ws,
            cache,
            ipc,
            None,
        );
        assert!(pub_sbpl.contains("(allow network-outbound (remote tcp))"));
        assert!(pub_sbpl.contains("(remote ip \"169.254.169.254:*\")"));

        let unres_sbpl = build_macos_seatbelt_profile(
            RunMode::Mutating,
            NetworkMode::Unrestricted,
            ws,
            cache,
            ipc,
            None,
        );
        assert!(unres_sbpl.contains("(allow network-outbound)"));
    }
}
