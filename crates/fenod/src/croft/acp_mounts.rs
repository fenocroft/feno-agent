use anyhow::{Result, bail};
use feno_protocol::{
    AcpConfigMount, expand_path, paths::PlatformPaths, validate_safe_acp_config_mount,
    validate_safe_acp_ro_mount,
};
use std::{
    collections::BTreeSet,
    io::Read,
    path::{Component, Path, PathBuf},
};

/// System paths already mounted read-only in Linux `bwrap` crofts.
const ALREADY_MOUNTED_SYSTEM_PREFIXES: &[&str] = &["/usr", "/bin", "/sbin", "/lib", "/lib64"];

/// Per-run croft sandbox options applied when launching an ACP agent inside `feno-croft`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AcpCroftOptions {
    /// Read-only host -> guest mounts (resolved toolchain prefixes + explicit `acp.ro_mounts`).
    pub ro_mounts: Vec<(PathBuf, String)>,
    /// Opt-in agent config/credential mounts `(host_path, guest_path, readonly)`.
    pub config_mounts: Vec<(PathBuf, String, bool)>,
    /// Extra `bin/` directories prepended to the sandboxed ACP process `PATH`.
    pub extra_path_dirs: Vec<String>,
    /// Optional host-side Unix socket path bridged to guest `127.0.0.1:8119` via `--host-bridge`.
    pub host_bridge_socket: Option<PathBuf>,
}

/// Resolved toolchain mount plan for a `stdio` ACP command running inside a `native` croft.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AcpToolchainResolution {
    pub resolved_command: String,
    pub ro_mounts: Vec<(PathBuf, String)>,
    pub extra_path_dirs: Vec<String>,
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(|v| normalize_lexical(Path::new(&v)))
}

fn paths_overlap(a: &Path, b: &Path) -> bool {
    a == b || a.starts_with(b) || b.starts_with(a)
}

fn is_already_mounted_system_path(path: &Path) -> bool {
    ALREADY_MOUNTED_SYSTEM_PREFIXES
        .iter()
        .any(|prefix| path.starts_with(prefix))
}

fn is_safe_auto_mount_dir(candidate: &Path, home: Option<&Path>, paths: &PlatformPaths) -> bool {
    let norm = normalize_lexical(candidate);
    if !norm.is_absolute() {
        return false;
    }

    // Never mount root, system top-level dirs, or sensitive kernel/config paths.
    if matches!(
        norm.to_str(),
        Some("/" | "/etc" | "/var" | "/run" | "/tmp" | "/home" | "/root" | "/proc" | "/sys" | "/dev")
    ) {
        return false;
    }
    if norm.starts_with("/proc") || norm.starts_with("/sys") || norm.starts_with("/etc/shadow") {
        return false;
    }

    // Never mount anything overlapping FenoCroft's runtime dirs (`state.db`, `secrets.env`, sockets),
    // except read-only managed ACP adapter installs under `<data_dir>/acp/<id>/<version>`.
    let managed_acp_ok = feno_protocol::is_managed_acp_adapter_path(&norm, paths);
    for (is_data_dir, feno_dir) in [
        (false, normalize_lexical(&paths.config_dir)),
        (true, normalize_lexical(&paths.data_dir)),
        (false, normalize_lexical(&paths.socket_dir)),
    ] {
        if is_data_dir && managed_acp_ok {
            continue;
        }
        if paths_overlap(&norm, &feno_dir) {
            return false;
        }
    }

    // Never mount $HOME itself, broad XDG roots, or unrelated host credential stores.
    if let Some(home) = home {
        if norm == home {
            return false;
        }
        for blocked in [
            ".local",
            ".local/share",
            ".config",
            ".cache",
            ".ssh",
            ".gnupg",
            ".aws",
            ".kube",
            ".netrc",
            ".git-credentials",
        ] {
            let blocked_path = home.join(blocked);
            if norm == blocked_path
                || (matches!(
                    blocked,
                    ".ssh" | ".gnupg" | ".aws" | ".kube" | ".netrc" | ".git-credentials"
                ) && paths_overlap(&norm, &blocked_path))
            {
                return false;
            }
        }
    }

    true
}

/// Resolves an executable name on `path_var` (or expands an explicit path).
fn resolve_executable(command: &str, path_var: Option<&str>) -> Option<PathBuf> {
    let trimmed = command.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.contains('/') || trimmed.starts_with('~') {
        let p = expand_path(trimmed);
        return p.exists().then_some(p);
    }
    let path_str = path_var?;
    for dir in std::env::split_paths(path_str) {
        let candidate = dir.join(trimmed);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// Reads the first line of `path` and extracts a `#!` shebang interpreter if present.
fn parse_shebang_interpreter(path: &Path) -> Option<String> {
    let mut file = std::fs::File::open(path).ok()?;
    let mut buf = [0u8; 256];
    let n = file.read(&mut buf).ok()?;
    let slice = &buf[..n];
    if !slice.starts_with(b"#!") {
        return None;
    }
    let line_end = slice.iter().position(|&b| b == b'\n').unwrap_or(slice.len());
    let line = std::str::from_utf8(&slice[2..line_end]).ok()?.trim();
    let mut parts = line.split_whitespace();
    let first = parts.next()?;
    if first == "/usr/bin/env" || first == "/bin/env" || first.ends_with("/env") {
        // Skip flags like `-S`
        for token in parts {
            if !token.starts_with('-') {
                return Some(token.to_string());
            }
        }
        None
    } else {
        Some(first.to_string())
    }
}

/// Identifies a safe, self-contained toolchain prefix for an executable path (e.g.
/// `~/.nvm/versions/node/v22.14.0`, `~/.npm-global`, `~/.cargo`, `/nix/store/<drv>`, `/opt/<pkg>`),
/// or falls back to the executable's immediate parent directory (e.g. `~/.local/bin`, `~/bin`).
fn derive_toolchain_mount_root(
    exe_path: &Path,
    home: Option<&Path>,
    paths: &PlatformPaths,
) -> Option<PathBuf> {
    let norm = normalize_lexical(exe_path);
    if is_already_mounted_system_path(&norm) {
        return None;
    }

    // FenoCroft managed ACP adapter installs: `<data_dir>/acp/<id>/<version>/...` -> mount only `<id>/<version>`.
    if let Some(managed_root) = feno_protocol::managed_acp_root_for(&norm, paths) {
        return Some(managed_root);
    }

    // /nix/store/<drv>/... -> /nix/store/<drv>
    if let Ok(rel) = norm.strip_prefix("/nix/store")
        && let Some(first) = rel.components().next()
    {
        return Some(Path::new("/nix/store").join(first.as_os_str()));
    }

    // /opt/<pkg>/... -> /opt/<pkg>
    if let Ok(rel) = norm.strip_prefix("/opt")
        && let Some(first) = rel.components().next()
    {
        return Some(Path::new("/opt").join(first.as_os_str()));
    }

    // /home/linuxbrew/.linuxbrew/... -> /home/linuxbrew/.linuxbrew
    let linuxbrew = Path::new("/home/linuxbrew/.linuxbrew");
    if norm.starts_with(linuxbrew) {
        return Some(linuxbrew.to_path_buf());
    }

    // Recognized user toolchain roots under $HOME
    if let Some(home) = home
        && let Ok(rel) = norm.strip_prefix(home)
    {
        let comps: Vec<&std::ffi::OsStr> = rel.components().map(|c| c.as_os_str()).collect();
        let strs: Vec<Option<&str>> = comps.iter().map(|c| c.to_str()).collect();

        // ~/.nvm/versions/node/<ver>
        if strs.len() >= 4
            && strs[0] == Some(".nvm")
            && strs[1] == Some("versions")
            && strs[2] == Some("node")
        {
            return Some(home.join(".nvm/versions/node").join(comps[3]));
        }
        // ~/.fnm/node-versions/<ver>
        if strs.len() >= 3 && strs[0] == Some(".fnm") && strs[1] == Some("node-versions") {
            return Some(home.join(".fnm/node-versions").join(comps[2]));
        }
        // ~/.local/share/fnm, ~/.local/share/mise, ~/.local/share/nvm, ~/.local/share/pnpm
        if strs.len() >= 3
            && strs[0] == Some(".local")
            && strs[1] == Some("share")
            && matches!(
                strs[2],
                Some("fnm" | "mise" | "nvm" | "pnpm" | "volta" | "pipx" | "uv")
            )
        {
            return Some(home.join(".local/share").join(comps[2]));
        }
        // Top-level self-contained user toolchain dirs
        if let Some(Some(top)) = strs.first()
            && matches!(
                *top,
                ".volta"
                    | ".npm-global"
                    | ".pnpm-global"
                    | ".cargo"
                    | ".bun"
                    | ".deno"
                    | ".asdf"
                    | ".mise"
                    | ".pyenv"
                    | ".nodenv"
                    | ".rbenv"
            )
        {
            return Some(home.join(top));
        }
    }

    // Fallback: if `<prefix>/lib/node_modules/...`, mount `<prefix>` only if `<prefix>` is safe;
    // otherwise mount the immediate parent directory (e.g. `~/.local/bin` or `~/bin`).
    if let Some(parent) = norm.parent() {
        // Check if inside `<dir>/bin/<exe>` where `<dir>` is a standalone non-home directory
        // (e.g. `/custom/tools/bin/agent` -> `/custom/tools`).
        if parent.file_name().and_then(|s| s.to_str()) == Some("bin")
            && let Some(grandparent) = parent.parent()
            && grandparent != Path::new("/")
            && home.is_none_or(|h| {
                grandparent != h
                    && grandparent != h.join(".local")
                    && grandparent != h.join(".local/share")
                    && grandparent != h.join(".config")
            })
        {
            return Some(grandparent.to_path_buf());
        }
        return Some(parent.to_path_buf());
    }

    None
}

/// Resolves a `stdio` ACP command and its `#!` shebang interpreter into safe read-only croft
/// mounts + extra `PATH` entries, combined with any explicit `acp.ro_mounts`.
pub fn resolve_acp_toolchain_mounts(
    command: &str,
    extra_ro_mounts: &[String],
    paths: &PlatformPaths,
) -> Result<AcpToolchainResolution> {
    let host_path = std::env::var("PATH").ok();
    resolve_acp_toolchain_mounts_with(
        command,
        extra_ro_mounts,
        host_path.as_deref(),
        home_dir().as_deref(),
        paths,
    )
}

pub fn resolve_acp_toolchain_mounts_with(
    command: &str,
    extra_ro_mounts: &[String],
    host_path: Option<&str>,
    home: Option<&Path>,
    paths: &PlatformPaths,
) -> Result<AcpToolchainResolution> {
    let mut mount_set: BTreeSet<PathBuf> = BTreeSet::new();
    let mut path_dirs: BTreeSet<String> = BTreeSet::new();

    let mut inspect_exe = |exe: &Path| {
        if let Some(parent) = exe.parent()
            && !is_already_mounted_system_path(parent)
        {
            path_dirs.insert(parent.display().to_string());
        }
        if let Some(root) = derive_toolchain_mount_root(exe, home, paths)
            && is_safe_auto_mount_dir(&root, home, paths)
        {
            mount_set.insert(root);
        }
        if let Ok(canon) = std::fs::canonicalize(exe)
            && canon != exe
        {
            if let Some(root) = derive_toolchain_mount_root(&canon, home, paths)
                && is_safe_auto_mount_dir(&root, home, paths)
            {
                mount_set.insert(root);
            }
            // If canonical path is inside `.../node_modules/...`, also ensure its immediate parent dir
            // (or safe prefix) is mounted.
            if let Some(parent) = canon.parent()
                && !is_already_mounted_system_path(parent)
                && is_safe_auto_mount_dir(parent, home, paths)
            {
                let already_covered = mount_set.iter().any(|m| parent.starts_with(m));
                if !already_covered {
                    mount_set.insert(parent.to_path_buf());
                }
            }
        }
    };

    let resolved_command = if let Some(found) = resolve_executable(command, host_path) {
        inspect_exe(&found);

        // Inspect `#!` shebang on the resolved executable (e.g. `#!/usr/bin/env node`).
        let shebang_target = std::fs::canonicalize(&found).unwrap_or_else(|_| found.clone());
        if let Some(interp) = parse_shebang_interpreter(&shebang_target)
            && let Some(interp_path) = resolve_executable(&interp, host_path)
        {
            inspect_exe(&interp_path);
        }
        found.display().to_string()
    } else {
        command.trim().to_string()
    };

    // Append any explicit `acp.ro_mounts` after validation.
    for raw in extra_ro_mounts {
        validate_safe_acp_ro_mount(raw, paths)?;
        let expanded = normalize_lexical(&expand_path(raw.trim()));
        if expanded.exists() {
            mount_set.insert(expanded);
        }
    }

    // Deduplicate nested mounts (if `/a/b` is already covered by `/a`, drop `/a/b`).
    let mut deduped: Vec<PathBuf> = Vec::new();
    for m in mount_set {
        if !deduped.iter().any(|existing| m.starts_with(existing)) {
            deduped.push(m);
        }
    }

    let ro_mounts = deduped
        .into_iter()
        .map(|p| {
            let guest = p.display().to_string();
            (p, guest)
        })
        .collect();

    Ok(AcpToolchainResolution {
        resolved_command,
        ro_mounts,
        extra_path_dirs: path_dirs.into_iter().collect(),
    })
}

/// Builds validated `config_mounts` tuples `(host_path, guest_path, readonly)` for an ACP provider.
pub fn resolve_acp_config_mounts(
    mounts: &[AcpConfigMount],
    allow_credentials_in_croft: bool,
    paths: &PlatformPaths,
) -> Result<Vec<(PathBuf, String, bool)>> {
    if mounts.is_empty() {
        return Ok(Vec::new());
    }
    if !allow_credentials_in_croft {
        bail!(
            "refusing to mount acp.config_mounts into croft without allow_credentials_in_croft = true"
        );
    }
    let mut resolved = Vec::with_capacity(mounts.len());
    for m in mounts {
        validate_safe_acp_config_mount(m, paths)?;
        let host = normalize_lexical(&expand_path(m.host_path.trim()));
        let guest = m.effective_guest_path()?;
        resolved.push((host, guest, m.readonly));
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn make_exec(path: &Path, content: &str) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, content).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn auto_mounts_nvm_toolchain_prefix_and_shebang_node() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path();
        let paths = PlatformPaths {
            config_dir: home.join(".config/feno"),
            data_dir: home.join(".local/share/feno"),
            socket_dir: home.join(".cache/feno/sock"),
            share_dir: home.join(".local/share/feno-shared"),
        };

        let nvm_v22 = home.join(".nvm/versions/node/v22.14.0");
        let node_bin = nvm_v22.join("bin/node");
        let acp_script = nvm_v22.join("lib/node_modules/demo-acp/cli.js");
        let acp_bin = nvm_v22.join("bin/demo-acp");

        make_exec(&node_bin, "#!/bin/sh\necho node\n");
        make_exec(&acp_script, "#!/usr/bin/env node\nconsole.log('hi');\n");
        std::os::unix::fs::symlink(&acp_script, &acp_bin).unwrap();

        let path_env = format!("{}:/usr/bin:/bin", nvm_v22.join("bin").display());
        let res = resolve_acp_toolchain_mounts_with(
            "demo-acp",
            &[],
            Some(&path_env),
            Some(home),
            &paths,
        )
        .unwrap();

        assert_eq!(res.resolved_command, acp_bin.display().to_string());
        assert_eq!(res.ro_mounts.len(), 1);
        assert_eq!(res.ro_mounts[0].0, nvm_v22);
        assert!(
            res.extra_path_dirs
                .contains(&nvm_v22.join("bin").display().to_string())
        );
    }

    #[test]
    fn local_bin_never_mounts_dot_local_or_feno_state_db() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path();
        let paths = PlatformPaths {
            config_dir: home.join(".config/feno"),
            data_dir: home.join(".local/share/feno"),
            socket_dir: home.join(".cache/feno/sock"),
            share_dir: home.join(".local/share/feno-shared"),
        };
        std::fs::create_dir_all(&paths.data_dir).unwrap();

        let local_bin = home.join(".local/bin");
        let agent = local_bin.join("my-acp");
        make_exec(&agent, "#!/bin/sh\necho ok\n");

        let path_env = format!("{}:/usr/bin:/bin", local_bin.display());
        let res =
            resolve_acp_toolchain_mounts_with("my-acp", &[], Some(&path_env), Some(home), &paths)
                .unwrap();

        assert_eq!(res.ro_mounts.len(), 1);
        assert_eq!(res.ro_mounts[0].0, local_bin);
        assert!(
            !res.ro_mounts
                .iter()
                .any(|(p, _)| *p == home.join(".local") || *p == home)
        );
    }

    #[test]
    fn home_bin_never_mounts_home_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path();
        let paths = PlatformPaths {
            config_dir: home.join(".config/feno"),
            data_dir: home.join(".local/share/feno"),
            socket_dir: home.join(".cache/feno/sock"),
            share_dir: home.join(".local/share/feno-shared"),
        };

        let home_bin = home.join("bin");
        let agent = home_bin.join("custom-acp");
        make_exec(&agent, "#!/bin/sh\necho ok\n");

        let path_env = format!("{}:/usr/bin:/bin", home_bin.display());
        let res = resolve_acp_toolchain_mounts_with(
            "custom-acp",
            &[],
            Some(&path_env),
            Some(home),
            &paths,
        )
        .unwrap();

        assert_eq!(res.ro_mounts.len(), 1);
        assert_eq!(res.ro_mounts[0].0, home_bin);
        assert!(!res.ro_mounts.iter().any(|(p, _)| *p == home));
    }

    #[test]
    fn config_mounts_refused_without_explicit_opt_in() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = PlatformPaths {
            config_dir: tmp.path().join("cfg"),
            data_dir: tmp.path().join("data"),
            socket_dir: tmp.path().join("sock"),
            share_dir: tmp.path().join("share"),
        };
        let claude_dir = tmp.path().join("claude-auth");
        std::fs::create_dir_all(&claude_dir).unwrap();
        let mounts = vec![AcpConfigMount {
            host_path: claude_dir.display().to_string(),
            guest_path: String::new(),
            readonly: false,
        }];

        assert!(resolve_acp_config_mounts(&mounts, false, &paths).is_err());
        let ok = resolve_acp_config_mounts(&mounts, true, &paths).unwrap();
        assert_eq!(ok.len(), 1);
        assert_eq!(ok[0].1, "/tmp/feno-home/claude-auth");
        assert!(!ok[0].2);
    }

    #[test]
    fn managed_acp_adapter_auto_mounts_version_root_without_exposing_data_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path();
        let paths = PlatformPaths {
            config_dir: home.join(".config/feno"),
            data_dir: home.join(".local/share/feno"),
            socket_dir: home.join(".cache/feno/sock"),
            share_dir: home.join(".local/share/feno-shared"),
        };

        let adapter_root = paths.data_dir.join("acp/codex-acp/2.16.1");
        let bin_path = adapter_root.join("node_modules/.bin/codex-acp");
        make_exec(&bin_path, "#!/bin/sh\necho ok\n");

        let res = resolve_acp_toolchain_mounts_with(
            &bin_path.display().to_string(),
            &[],
            Some("/usr/bin:/bin"),
            Some(home),
            &paths,
        )
        .unwrap();

        assert_eq!(res.ro_mounts.len(), 1);
        assert_eq!(res.ro_mounts[0].0, adapter_root);
        assert!(
            !res.ro_mounts
                .iter()
                .any(|(p, _)| *p == paths.data_dir || *p == paths.data_dir.join("acp"))
        );
        // Ensure raw data_dir or state.db still rejected
        assert!(!is_safe_auto_mount_dir(&paths.data_dir, Some(home), &paths));
        assert!(!is_safe_auto_mount_dir(
            &paths.data_dir.join("state.db"),
            Some(home),
            &paths
        ));
    }
}
