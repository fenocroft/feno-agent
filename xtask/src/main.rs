use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use flate2::{Compression, write::GzEncoder};
use std::{
    env, fs,
    path::{Path, PathBuf},
};

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Task,
}

#[derive(Subcommand)]
enum Task {
    /// Generate compressed manuals and Bash, Zsh, and Fish completions.
    DistAssets {
        #[arg(long)]
        out_dir: Option<PathBuf>,
    },
    /// Assemble a relocatable root filesystem for Linux packages.
    StageRootfs {
        /// Rust target triple of the host binaries (without a glibc suffix).
        #[arg(long)]
        target: String,
        /// Directory containing feno and fenod; defaults to target/<triple>/release.
        #[arg(long)]
        host_bin_dir: Option<PathBuf>,
        #[arg(long)]
        croft_bin: PathBuf,
        #[arg(long)]
        out_dir: Option<PathBuf>,
    },
}

fn main() -> Result<()> {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .context("locating workspace")?;
    let target_dir =
        env::var_os("CARGO_TARGET_DIR").map_or_else(|| workspace.join("target"), PathBuf::from);
    match Cli::parse().command {
        Task::DistAssets { out_dir } => {
            let path = out_dir.unwrap_or_else(|| target_dir.join("dist/assets"));
            dist_assets(&path)?;
            println!("{}", path.display());
        }
        Task::StageRootfs {
            target,
            host_bin_dir,
            croft_bin,
            out_dir,
        } => {
            ensure!(
                matches!(
                    target.as_str(),
                    "x86_64-unknown-linux-gnu"
                        | "aarch64-unknown-linux-gnu"
                        | "x86_64-unknown-linux-musl"
                        | "aarch64-unknown-linux-musl"
                ),
                "unsupported Linux distribution target {target}"
            );
            let hosts = host_bin_dir.unwrap_or_else(|| target_dir.join(&target).join("release"));
            let root =
                out_dir.unwrap_or_else(|| target_dir.join("dist").join(&target).join("rootfs"));
            stage_rootfs(workspace, &root, &hosts, &croft_bin)?;
            println!("{}", root.display());
        }
    }
    Ok(())
}

fn dist_assets(path: &Path) -> Result<()> {
    use clap_complete::{Shell, generate};
    fs::create_dir_all(path)?;
    for (shell, file) in [
        (Shell::Bash, "feno.bash"),
        (Shell::Zsh, "_feno"),
        (Shell::Fish, "feno.fish"),
    ] {
        generate(
            shell,
            &mut feno::cli::command(),
            "feno",
            &mut fs::File::create(path.join(file))?,
        );
    }
    for command in [feno::cli::command(), fenod::cli::command()] {
        let file = fs::File::create(path.join(format!("{}.1.gz", command.get_name())))?;
        let mut compressed = GzEncoder::new(file, Compression::best());
        clap_mangen::Man::new(command).render(&mut compressed)?;
        compressed.finish()?;
    }
    Ok(())
}

fn stage_rootfs(workspace: &Path, root: &Path, hosts: &Path, croft: &Path) -> Result<()> {
    for binary in ["feno", "fenod"] {
        install(
            &hosts.join(binary),
            &root.join("usr/bin").join(binary),
            0o755,
        )?;
    }
    install(croft, &root.join("usr/libexec/feno/feno-croft"), 0o755)?;
    for (src, dest) in [
        (
            "config/systemd/fenod.service",
            "usr/lib/systemd/user/fenod.service",
        ),
        (
            "config/fenod.example.toml",
            "usr/share/feno/fenod.example.toml",
        ),
        ("Containerfile.croft", "usr/share/feno/Containerfile.croft"),
        ("LICENSE-MIT", "usr/share/doc/feno/LICENSE-MIT"),
        ("LICENSE-APACHE", "usr/share/doc/feno/LICENSE-APACHE"),
    ] {
        install(&workspace.join(src), &root.join(dest), 0o644)?;
    }
    fs::write(
        root.join("usr/share/doc/feno/LICENSE"),
        "feno is available under either the MIT or Apache-2.0 license.\nSee LICENSE-MIT and LICENSE-APACHE in this directory.\n",
    )?;

    let assets = root
        .parent()
        .context("staging root must have a parent")?
        .join("assets");
    dist_assets(&assets)?;
    for (src, dest) in [
        ("feno.bash", "usr/share/bash-completion/completions/feno"),
        ("_feno", "usr/share/zsh/site-functions/_feno"),
        ("feno.fish", "usr/share/fish/vendor_completions.d/feno.fish"),
        ("feno.1.gz", "usr/share/man/man1/feno.1.gz"),
        ("fenod.1.gz", "usr/share/man/man1/fenod.1.gz"),
    ] {
        install(&assets.join(src), &root.join(dest), 0o644)?;
    }
    Ok(())
}

fn install(from: &Path, to: &Path, mode: u32) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::create_dir_all(to.parent().context("file must have a parent directory")?)?;
    fs::copy(from, to)
        .with_context(|| format!("installing {} to {}", from.display(), to.display()))?;
    fs::set_permissions(to, fs::Permissions::from_mode(mode))?;
    Ok(())
}
