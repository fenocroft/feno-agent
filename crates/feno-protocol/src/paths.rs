use anyhow::{Context, Result, ensure};
use std::{
    env,
    ffi::{OsStr, OsString},
    fs,
    path::{Path, PathBuf},
};

#[derive(Debug, Clone)]
pub struct PlatformPaths {
    pub config_dir: PathBuf,
    pub data_dir: PathBuf,
    pub socket_dir: PathBuf,
    pub share_dir: PathBuf,
}

impl PlatformPaths {
    pub fn discover() -> Self {
        let home = env_path("HOME").unwrap_or_else(|| PathBuf::from("~"));
        let traditional_config = home.join(".config/feno");
        let support = home.join("Library/Application Support/feno");
        let config_dir = env_path("FENO_CONFIG_DIR").unwrap_or_else(|| {
            if cfg!(target_os = "macos") {
                if traditional_config.is_dir() {
                    traditional_config
                } else {
                    support.clone()
                }
            } else {
                env_path("XDG_CONFIG_HOME").map_or(traditional_config, |p| p.join("feno"))
            }
        });
        let data_dir = env_path("FENO_DATA_DIR").unwrap_or_else(|| {
            if cfg!(target_os = "macos") {
                support.join("data")
            } else {
                env_path("XDG_DATA_HOME")
                    .unwrap_or_else(|| home.join(".local/share"))
                    .join("feno")
            }
        });
        let share_dir = env_path("FENO_SHARE_DIR").unwrap_or_else(|| {
            installed_prefix()
                .map(|prefix| prefix.join("share/feno"))
                .filter(|path| path.is_dir())
                .unwrap_or_else(|| PathBuf::from("/usr/share/feno"))
        });
        Self {
            config_dir,
            data_dir,
            socket_dir: Self::socket_dir_with_env(|key| env::var_os(key)),
            share_dir,
        }
    }

    pub fn config_file(&self) -> PathBuf {
        self.config_dir.join("fenod.toml")
    }

    pub fn control_socket_with_env(get_env: impl Fn(&str) -> Option<OsString>) -> PathBuf {
        get_env("FENO_SOCKET")
            .filter(|path| !path.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| Self::socket_dir_with_env(get_env).join("control.sock"))
    }

    fn socket_dir_with_env(get_env: impl Fn(&str) -> Option<OsString>) -> PathBuf {
        if let Some(dir) = get_env("FENO_SOCKET_DIR").filter(|p| !p.is_empty()) {
            return dir.into();
        }
        let runtime = if cfg!(target_os = "macos") {
            get_env("TMPDIR").map(|p| PathBuf::from(p).join(format!("feno-{}", user_id())))
        } else {
            get_env("XDG_RUNTIME_DIR").map(|p| PathBuf::from(p).join("feno"))
        };
        short_runtime_dir(runtime)
    }

    pub fn validate_socket_path(path: &Path) -> Result<()> {
        ensure!(
            path.as_os_str().as_encoded_bytes().len() < 100,
            "Unix socket path must be shorter than 100 bytes: {}",
            path.display()
        );
        Ok(())
    }

    /// Creates private state directories without following a symlink at the
    /// leaf. In particular, the `/tmp` fallback may be pre-created by another user.
    pub fn ensure_private_dir(path: &Path) -> Result<()> {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};

        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)
            .with_context(|| format!("creating private directory {}", path.display()))?;
        let dir = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(path)
            .with_context(|| format!("opening private directory {}", path.display()))?;
        let meta = dir.metadata()?;
        ensure!(
            meta.uid() == user_id() && meta.mode() & 0o022 == 0,
            "{} must be owned by UID {} and writable only by its owner",
            path.display(),
            user_id()
        );
        if meta.mode() & 0o777 != 0o700 {
            dir.set_permissions(fs::Permissions::from_mode(0o700))?;
        }
        Ok(())
    }

    /// Locate the Linux guest payload, including a cross-ABI bundle on Darwin.
    pub fn guest_binary() -> Result<Option<PathBuf>> {
        if let Some(path) = env_path("FENO_CROFT_BIN") {
            let path = crate::expand_path(&path.to_string_lossy());
            ensure!(
                is_static_linux_guest(&path),
                "{} is not a static Linux guest for this architecture (FENO_CROFT_BIN)",
                path.display()
            );
            return Ok(Some(path.canonicalize()?));
        }
        let exe = env::current_exe().ok();
        let arch = if cfg!(target_arch = "aarch64") {
            "arm64"
        } else {
            "amd64"
        };
        let name = if cfg!(target_os = "macos") {
            format!("feno-croft-linux-{arch}")
        } else {
            "feno-croft".into()
        };
        let conventional = if cfg!(target_os = "macos") {
            "/opt/homebrew"
        } else {
            "/usr"
        };
        let packaged = libexec_candidates(exe.as_deref(), &name, conventional);
        let sibling = exe
            .as_deref()
            .and_then(Path::parent)
            .map(|dir| dir.join(&name));
        packaged
            .into_iter()
            .chain(sibling)
            .find(|path| is_static_linux_guest(path))
            .map(|path| path.canonicalize().map_err(Into::into))
            .transpose()
    }

    pub fn native_croft_libexec(exe: Option<&Path>) -> Option<PathBuf> {
        if cfg!(target_os = "macos") {
            return None; // The packaged Linux guest cannot run under Seatbelt.
        }
        libexec_candidates(exe, "feno-croft", "/usr")
            .into_iter()
            .find(|path| is_executable_file(path))
    }

    pub fn systemd_user_dir() -> PathBuf {
        env_path("XDG_CONFIG_HOME")
            .unwrap_or_else(|| {
                env_path("HOME")
                    .unwrap_or_else(|| PathBuf::from("~"))
                    .join(".config")
            })
            .join("systemd/user")
    }
}

pub fn user_id() -> u32 {
    // SAFETY: geteuid takes no arguments and has no side effects.
    unsafe { libc::geteuid() }
}

pub fn is_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    path.metadata()
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
}

pub fn is_static_linux_guest(path: &Path) -> bool {
    use goblin::elf::{Elf, header};

    let machine = if cfg!(target_arch = "aarch64") {
        header::EM_AARCH64
    } else {
        header::EM_X86_64
    };
    if !is_executable_file(path) {
        return false;
    }
    fs::read(path).is_ok_and(|bytes| {
        Elf::parse(&bytes).is_ok_and(|elf| {
            elf.header.e_machine == machine && elf.interpreter.is_none() && elf.libraries.is_empty()
        })
    })
}

fn env_path(key: &str) -> Option<PathBuf> {
    env::var_os(key)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

fn installed_prefix() -> Option<PathBuf> {
    env::current_exe()
        .ok()?
        .parent()?
        .parent()
        .map(Path::to_path_buf)
}

fn libexec_candidates(
    exe: Option<&Path>,
    name: impl AsRef<OsStr>,
    system_prefix: &str,
) -> Vec<PathBuf> {
    exe.and_then(Path::parent)
        .and_then(Path::parent)
        .into_iter()
        .chain([Path::new(system_prefix)])
        .map(|prefix| prefix.join("libexec/feno").join(name.as_ref()))
        .collect()
}

fn short_runtime_dir(candidate: Option<PathBuf>) -> PathBuf {
    candidate
        .filter(|dir| {
            dir.is_absolute()
                && PlatformPaths::validate_socket_path(&dir.join("e-000000000000/rpc.sock")).is_ok()
        })
        .unwrap_or_else(|| PathBuf::from(format!("/tmp/feno-{}", user_id())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlong_runtime_path_falls_back_to_uid_directory() {
        let long = PathBuf::from("/tmp").join("x".repeat(88)).join("feno");
        assert!(PlatformPaths::validate_socket_path(&long.join("control.sock")).is_err());
        assert_eq!(
            short_runtime_dir(Some(long)),
            PathBuf::from(format!("/tmp/feno-{}", user_id()))
        );
    }

    #[test]
    fn private_directory_rejects_symlink_and_open_permissions() {
        let tmp = tempfile::tempdir().unwrap();
        let private = tmp.path().join("private");
        PlatformPaths::ensure_private_dir(&private).unwrap();
        let symlink = tmp.path().join("symlink");
        std::os::unix::fs::symlink(&private, &symlink).unwrap();
        assert!(PlatformPaths::ensure_private_dir(&symlink).is_err());
        assert!(PlatformPaths::ensure_private_dir(Path::new("/tmp")).is_err());
    }
}
