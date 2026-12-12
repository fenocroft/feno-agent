use super::index::{pinned_image, sha256};
use anyhow::{Context, Result, bail, ensure};
use clap::ValueEnum;
use feno_protocol::{
    catalog::{CatalogArchive, CatalogDistribution, CatalogDistributionKind, CatalogPlugin},
    paths::{PlatformPaths, is_executable_file, user_id},
};
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    io::{self, Read, Seek},
    os::fd::AsFd,
    os::unix::fs::PermissionsExt,
    path::{Component, Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{io::AsyncWriteExt, process::Command};

const MAX_ARCHIVE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_UNPACKED_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum InstallMethod {
    Auto,
    Package,
    Binary,
    Container,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum EnableMethod {
    Auto,
    Binary,
    Container,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Delivery {
    Binary,
    Container,
    Remote,
    Custom,
}

impl Delivery {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Binary => "binary",
            Self::Container => "container",
            Self::Remote => "remote",
            Self::Custom => "custom",
        }
    }
}

pub(super) struct Availability {
    pub binary: Option<PathBuf>,
    pub container: bool,
}

impl Availability {
    pub(super) fn installed_methods(&self) -> Vec<&'static str> {
        [
            self.binary.is_some().then_some("binary"),
            self.container.then_some("container"),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    pub(super) fn status(&self, plugin: &CatalogPlugin) -> &'static str {
        if self.binary.is_some() || self.container {
            "installed"
        } else if plugin.distribution.pending_first_release {
            "pending release"
        } else if plugin.distribution.kind == CatalogDistributionKind::RemoteHttp {
            "remote"
        } else {
            "not installed"
        }
    }

    pub(super) fn select(&self, plugin: &CatalogPlugin, method: EnableMethod) -> Result<Delivery> {
        use CatalogDistributionKind::{ContainerStdio, NativeBinary, RemoteHttp};
        match (method, plugin.distribution.kind) {
            (EnableMethod::Binary, NativeBinary) => Ok(Delivery::Binary),
            (EnableMethod::Binary, _) => bail!("{} has no native binary delivery", plugin.id),
            (EnableMethod::Container, _) => {
                pinned_image(plugin)?;
                Ok(Delivery::Container)
            }
            (EnableMethod::Auto, NativeBinary) if self.binary.is_none() && self.container => {
                Ok(Delivery::Container)
            }
            (EnableMethod::Auto, NativeBinary) => Ok(Delivery::Binary),
            (EnableMethod::Auto, ContainerStdio) => Ok(Delivery::Container),
            (EnableMethod::Auto, RemoteHttp) => Ok(Delivery::Remote),
        }
    }
}

pub(super) fn native_path(distribution: &CatalogDistribution, bin_dir: &Path) -> Option<PathBuf> {
    native_paths(distribution, bin_dir)?
        .into_iter()
        .find(|path| is_executable_file(path))
}

pub(super) fn native_paths(
    distribution: &CatalogDistribution,
    bin_dir: &Path,
) -> Option<[PathBuf; 2]> {
    let binary = distribution.binary_name.as_deref()?;
    Some([bin_dir.join(binary), Path::new("/usr/bin").join(binary)])
}

pub(super) async fn availability(plugin: &CatalogPlugin, bin_dir: &Path) -> Availability {
    let binary = (plugin.distribution.kind == CatalogDistributionKind::NativeBinary)
        .then(|| native_path(&plugin.distribution, bin_dir))
        .flatten();
    let container = if !plugin.distribution.pending_first_release
        && user_id() != 0
        && let Ok(image) = pinned_image(plugin)
    {
        tokio::time::timeout(
            Duration::from_secs(3),
            podman()
                .args(["image", "exists", "--", image])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .status(),
        )
        .await
        .is_ok_and(|status| status.is_ok_and(|status| status.success()))
    } else {
        false
    };
    Availability { binary, container }
}

fn podman() -> Command {
    let mut command = Command::new("podman");
    command
        .env_remove("CONTAINER_HOST")
        .env_remove("CONTAINER_CONNECTION");
    command
}

pub(super) fn ensure_rootless() -> Result<()> {
    ensure!(
        user_id() != 0,
        "use container plugins as the daemon user with rootless Podman"
    );
    Ok(())
}

pub(super) async fn install(
    plugin: &CatalogPlugin,
    method: InstallMethod,
    bin_dir: &Path,
) -> Result<String> {
    let distribution = &plugin.distribution;
    ensure!(
        !distribution.pending_first_release,
        "{}: first release is pending",
        plugin.id
    );
    if method == InstallMethod::Container
        || (method == InstallMethod::Auto
            && distribution.kind == CatalogDistributionKind::ContainerStdio)
    {
        let image = pinned_image(plugin)?;
        ensure_rootless()?;
        run(podman().args(["pull", "--", image]), "podman pull").await?;
        return Ok(format!("Pulled {image}"));
    }
    if distribution.host_runtime_warning || plugin.config_template.host_runtime_warning {
        eprintln!(
            "Warning: {} uses a third-party runtime outside a container.",
            plugin.id
        );
    }
    match distribution.kind {
        CatalogDistributionKind::ContainerStdio => {
            bail!("container-only plugins require --method auto or container")
        }
        CatalogDistributionKind::RemoteHttp => {
            ensure!(
                method == InstallMethod::Auto,
                "remote plugins require --method auto"
            );
            Ok("Remote HTTP plugin; no local installation required".into())
        }
        CatalogDistributionKind::NativeBinary => {
            install_native(distribution, method, bin_dir).await
        }
    }
}

async fn install_native(
    distribution: &CatalogDistribution,
    method: InstallMethod,
    bin_dir: &Path,
) -> Result<String> {
    let name = distribution
        .binary_name
        .as_deref()
        .context("catalog entry has no binary_name")?;
    let packaged = Path::new("/usr/bin").join(name);
    if method != InstallMethod::Binary && is_executable_file(&packaged) {
        return Ok(format!("Already installed at {}", packaged.display()));
    }
    if method != InstallMethod::Binary
        && let Some((manager, package)) = package_manager(distribution, method)
    {
        // Use the system package manager; catalog identifiers have been validated.
        let mut command = if user_id() == 0 {
            Command::new(manager)
        } else {
            let mut command = Command::new("sudo");
            command.arg(manager);
            command
        };
        command.args(["install", "--", package]);
        run(&mut command, &format!("{manager} install {package}")).await?;
        ensure!(
            is_executable_file(&packaged),
            "package completed but {} was not installed",
            packaged.display()
        );
        return Ok(format!("Installed {}", packaged.display()));
    }
    ensure!(
        method != InstallMethod::Package,
        "no supported package manager and package found; use --method binary"
    );
    ensure!(
        cfg!(target_os = "linux"),
        "native catalog archives are currently available only on Linux"
    );
    let target = format!("{}-unknown-linux-musl", env::consts::ARCH);
    let archive = distribution
        .archives
        .get(&target)
        .with_context(|| format!("no binary archive published for {target}"))?;
    let client = reqwest::Client::builder()
        .https_only(true)
        .timeout(Duration::from_secs(180))
        .build()?;
    let path = install_archive(&client, archive, bin_dir, name).await?;
    Ok(format!("Installed {}", path.display()))
}

fn package_manager(
    distribution: &CatalogDistribution,
    method: InstallMethod,
) -> Option<(&'static str, &str)> {
    [
        (
            "/usr/bin/apt-get",
            "/etc/apt/sources.list.d/feno.sources",
            distribution.apt_package.as_deref(),
        ),
        (
            "/usr/bin/dnf",
            "/etc/yum.repos.d/feno.repo",
            distribution.rpm_package.as_deref(),
        ),
    ]
    .into_iter()
    .find_map(|(manager, repo, package)| {
        let package = package?;
        (is_executable_file(Path::new(manager))
            && (method == InstallMethod::Package || user_id() == 0 || Path::new(repo).is_file()))
        .then_some((manager, package))
    })
}

async fn run(command: &mut Command, what: &str) -> Result<()> {
    // Keep installer progress separate from the CLI's structured output.
    let progress = io::stderr().as_fd().try_clone_to_owned()?;
    let status = command
        .stdout(Stdio::from(progress))
        .kill_on_drop(true)
        .status()
        .await
        .with_context(|| format!("could not run {what}"))?;
    ensure!(status.success(), "{what} failed with {status}");
    Ok(())
}

async fn install_archive(
    client: &reqwest::Client,
    archive: &CatalogArchive,
    bin_dir: &Path,
    name: &str,
) -> Result<PathBuf> {
    let expected = sha256(&archive.sha256)?;
    let mut response = client.get(&archive.url).send().await?.error_for_status()?;
    let mut downloaded = tokio::fs::File::from_std(tempfile::tempfile()?);
    let mut size = 0;
    let mut hasher = Sha256::new();
    while let Some(chunk) = response.chunk().await? {
        size += chunk.len() as u64;
        ensure!(
            size <= MAX_ARCHIVE_BYTES,
            "plugin archive exceeds maximum size"
        );
        hasher.update(&chunk);
        downloaded.write_all(&chunk).await?;
    }
    let actual: [u8; 32] = hasher.finalize().into();
    ensure!(
        actual == expected,
        "CHECKSUM_MISMATCH: expected {}, got {}",
        archive.sha256,
        hex::encode(actual)
    );
    downloaded.flush().await?;

    let archive = downloaded.into_std().await;
    let bin_dir = bin_dir.to_owned();
    let name = name.to_owned();
    tokio::task::spawn_blocking(move || extract_binary(archive, &bin_dir, &name)).await?
}

fn extract_binary(mut archive: fs::File, bin_dir: &Path, name: &str) -> Result<PathBuf> {
    archive.rewind()?;
    let decoder = zstd::stream::read::Decoder::new(archive)?;
    let mut tar = tar::Archive::new(decoder.take(MAX_UNPACKED_BYTES));
    PlatformPaths::ensure_private_dir(bin_dir)?;
    let mut temp = tempfile::NamedTempFile::new_in(bin_dir)?;
    let mut found = false;
    for entry in tar.entries()? {
        let mut entry = entry?;
        let path = entry.path()?;
        if !path.file_name().is_some_and(|basename| basename == name) {
            continue;
        }
        ensure!(!found, "archive contains multiple entries for {name}");
        ensure!(
            entry.header().entry_type().is_file()
                && path
                    .components()
                    .all(|part| matches!(part, Component::Normal(_) | Component::CurDir)),
            "archive entry {} is not a safe regular file",
            path.display()
        );
        let copied = io::copy(&mut entry, &mut temp)?;
        ensure!(copied == entry.size(), "truncated plugin archive entry");
        found = true;
    }
    ensure!(
        tar.into_inner().limit() > 0,
        "unpacked plugin archive exceeds maximum size"
    );
    if !found {
        bail!("archive does not contain {name}");
    }
    temp.as_file()
        .set_permissions(fs::Permissions::from_mode(0o755))?;
    temp.as_file().sync_all()?;
    let destination = bin_dir.join(name);
    temp.persist(&destination)?;
    Ok(destination)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, routing::get};

    #[tokio::test]
    async fn plugin_binary_sha256_verification_test() {
        let mut contents = tar::Builder::new(Vec::new());
        let binary = b"test binary contents";
        let mut header = tar::Header::new_gnu();
        header.set_size(binary.len() as u64);
        header.set_mode(0o755);
        contents
            .append_data(&mut header, "release/usr/bin/feno-mcp-test", &binary[..])
            .unwrap();
        let archive = zstd::encode_all(contents.into_inner().unwrap().as_slice(), 0).unwrap();
        let sha256 = hex::encode(Sha256::digest(&archive));
        let mut tampered = archive.clone();
        let end = tampered.len() - 1;
        tampered[end] ^= 1;
        let router = Router::new()
            .route("/valid", get(move || async { archive }))
            .route("/tampered", get(move || async { tampered }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let bin_dir = temp.path().join("plugins/bin");
        let name = "feno-mcp-test";
        let invalid = CatalogArchive {
            url: format!("http://{addr}/tampered"),
            sha256: sha256.clone(),
        };
        let result = install_archive(&client, &invalid, &bin_dir, name)
            .await
            .unwrap_err();
        assert!(result.to_string().contains("CHECKSUM_MISMATCH"));
        assert!(!bin_dir.exists());

        let valid = CatalogArchive {
            url: format!("http://{addr}/valid"),
            sha256,
        };
        let installed = install_archive(&client, &valid, &bin_dir, name)
            .await
            .unwrap();
        assert_eq!(installed, bin_dir.join(name));
        assert_eq!(fs::read(&installed).unwrap(), binary);
        assert_eq!(
            fs::metadata(&installed).unwrap().permissions().mode() & 0o777,
            0o755
        );
        assert_eq!(fs::read_dir(&bin_dir).unwrap().count(), 1);

        let result = install_archive(&client, &invalid, &bin_dir, name)
            .await
            .unwrap_err();
        assert!(result.to_string().contains("CHECKSUM_MISMATCH"));
        assert_eq!(fs::read(&installed).unwrap(), binary);
        assert_eq!(fs::read_dir(&bin_dir).unwrap().count(), 1);
        server.abort();
    }
}
