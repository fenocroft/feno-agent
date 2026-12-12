use anyhow::{Context, Result, bail};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::Command,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackedBlob {
    pub path: String,
    pub object_sha: String,
    pub size: usize,
}

async fn run_git_bytes(cwd: Option<&Path>, args: &[&str]) -> Result<Vec<u8>> {
    let mut cmd = Command::new("git");
    if let Some(dir) = cwd {
        cmd.arg("-C").arg(dir);
    }
    cmd.args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let out = cmd
        .output()
        .await
        .with_context(|| format!("failed to spawn git {:?}", args))?;

    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        bail!(
            "git {:?} (cwd={:?}) exited with {}: {}",
            args,
            cwd,
            out.status,
            stderr.trim()
        );
    }
    Ok(out.stdout)
}

async fn run_git_string(cwd: Option<&Path>, args: &[&str]) -> Result<String> {
    let bytes = run_git_bytes(cwd, args).await?;
    Ok(String::from_utf8_lossy(&bytes).trim().to_string())
}

pub(crate) async fn matches_watched_branch(mirror: &Path, branches: &[String], head: &str) -> bool {
    for branch in branches {
        let branch = branch.trim();
        if !branch.is_empty()
            && run_git_string(
                Some(mirror),
                &[
                    "rev-parse",
                    "--verify",
                    "--quiet",
                    &format!("refs/heads/{branch}^{{commit}}"),
                ],
            )
            .await
            .is_ok_and(|sha| sha == head)
        {
            return true;
        }
    }
    false
}

pub fn mirror_dir_for_repo(mirror_root: &Path, repo_id: &str) -> PathBuf {
    mirror_root.join(format!("{repo_id}.git"))
}

/// Clones `<remote>` as a bare git mirror into `<mirror_root>/<repo_id>.git` on first run,
/// or updates refs via `git fetch --prune origin` on subsequent polls.
pub async fn sync_bare_mirror(
    mirror_root: &Path,
    repo_id: &str,
    remote: &str,
) -> Result<PathBuf> {
    tokio::fs::create_dir_all(mirror_root)
        .await
        .with_context(|| format!("failed to create mirror root {}", mirror_root.display()))?;

    let mirror_path = mirror_dir_for_repo(mirror_root, repo_id);
    if !mirror_path.join("HEAD").exists() {
        let mirror_str = mirror_path
            .to_str()
            .context("mirror path must be valid UTF-8")?;
        run_git_bytes(None, &["clone", "--mirror", "--", remote, mirror_str]).await?;
    } else {
        run_git_bytes(
            Some(&mirror_path),
            &["remote", "set-url", "origin", remote],
        )
        .await?;
        run_git_bytes(Some(&mirror_path), &["fetch", "--prune", "origin"]).await?;
    }

    Ok(mirror_path)
}

/// Resolves the watched branch commit SHA (or falls back to `HEAD` / first local branch ref)
/// inside a bare mirror repository.
pub async fn resolve_target_sha(
    mirror_path: &Path,
    watch_branches: &[String],
) -> Result<String> {
    for branch in watch_branches {
        let b = branch.trim();
        if b.is_empty() {
            continue;
        }
        for candidate in [format!("refs/heads/{b}^{{commit}}"), format!("{b}^{{commit}}")] {
            if let Ok(sha) =
                run_git_string(Some(mirror_path), &["rev-parse", "--verify", "--quiet", &candidate])
                    .await
                && !sha.is_empty()
            {
                return Ok(sha);
            }
        }
    }

    if let Ok(sha) =
        run_git_string(Some(mirror_path), &["rev-parse", "--verify", "--quiet", "HEAD^{commit}"])
            .await
        && !sha.is_empty()
    {
        return Ok(sha);
    }

    let fallback = run_git_string(
        Some(mirror_path),
        &[
            "for-each-ref",
            "--count=1",
            "--format=%(objectname)",
            "refs/heads",
        ],
    )
    .await?;
    if fallback.is_empty() {
        bail!(
            "bare mirror at {} contains no commits",
            mirror_path.display()
        );
    }
    Ok(fallback)
}

/// Lists all tracked blobs (`type == "blob"`) at `commit_sha` sorted deterministically by path.
pub async fn list_blobs(mirror_path: &Path, commit_sha: &str) -> Result<Vec<TrackedBlob>> {
    let raw = run_git_bytes(
        Some(mirror_path),
        &["ls-tree", "-r", "-l", "-z", commit_sha],
    )
    .await?;

    let mut blobs = Vec::new();
    for entry in raw.split(|&b| b == 0) {
        if entry.is_empty() {
            continue;
        }
        let line = String::from_utf8_lossy(entry);
        let Some((meta, path)) = line.split_once('\t') else {
            continue;
        };
        let mut parts = meta.split_whitespace();
        let _mode = parts.next();
        let Some(obj_type) = parts.next() else {
            continue;
        };
        if obj_type != "blob" {
            continue;
        }
        let Some(object_sha) = parts.next() else {
            continue;
        };
        let size: usize = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
        blobs.push(TrackedBlob {
            path: path.to_string(),
            object_sha: object_sha.to_string(),
            size,
        });
    }

    blobs.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(blobs)
}

/// Reads multiple blob contents in a single `git cat-file --batch` subprocess.
pub async fn read_blobs_batch(
    mirror_path: &Path,
    blobs: &[TrackedBlob],
) -> Result<Vec<(String, Vec<u8>)>> {
    if blobs.is_empty() {
        return Ok(Vec::new());
    }

    let mut child = Command::new("git")
        .arg("-C")
        .arg(mirror_path)
        .args(["cat-file", "--batch"])
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("failed to spawn git cat-file --batch")?;

    {
        let mut stdin = child.stdin.take().context("missing cat-file stdin")?;
        let mut req_buf = String::with_capacity(blobs.len() * 42);
        for b in blobs {
            req_buf.push_str(&b.object_sha);
            req_buf.push('\n');
        }
        stdin.write_all(req_buf.as_bytes()).await?;
        stdin.flush().await?;
    }

    let stdout = child.stdout.take().context("missing cat-file stdout")?;
    let mut reader = BufReader::new(stdout);
    let mut results = Vec::with_capacity(blobs.len());
    let mut header = String::new();

    for blob in blobs {
        header.clear();
        let n = reader.read_line(&mut header).await?;
        if n == 0 {
            bail!(
                "unexpected EOF from git cat-file --batch while reading {}",
                blob.path
            );
        }
        let parts: Vec<&str> = header.split_whitespace().collect();
        if parts.len() < 3 || parts[1] == "missing" {
            bail!("missing git blob {} ({})", blob.object_sha, blob.path);
        }
        let size: usize = parts[2]
            .parse()
            .with_context(|| format!("invalid cat-file size header '{}'", header.trim()))?;

        let mut content = vec![0_u8; size];
        reader.read_exact(&mut content).await?;
        // Consume trailing LF delimiter emitted by `cat-file --batch`
        let mut lf = [0_u8; 1];
        reader.read_exact(&mut lf).await?;

        results.push((blob.path.clone(), content));
    }

    let status = child.wait().await?;
    if !status.success() {
        bail!("git cat-file --batch exited with {status}");
    }

    Ok(results)
}

/// Creates an ephemeral detached `git worktree` at `<worktree_root>/<repo_id>-<run_id>` pinned to `commit_sha`.
pub async fn create_detached_worktree(
    mirror_path: &Path,
    worktree_root: &Path,
    repo_id: &str,
    run_id: &str,
    commit_sha: &str,
) -> Result<PathBuf> {
    tokio::fs::create_dir_all(worktree_root)
        .await
        .with_context(|| format!("failed to create worktree root {}", worktree_root.display()))?;

    let safe_dir_name = format!(
        "{}-{}",
        sanitize_path_component(repo_id),
        sanitize_path_component(run_id)
    );
    let target = worktree_root.join(safe_dir_name);

    if target.exists() {
        let _ = remove_detached_worktree(mirror_path, &target).await;
    }

    let target_str = target
        .to_str()
        .context("worktree target path must be valid UTF-8")?;
    run_git_bytes(
        Some(mirror_path),
        &["worktree", "add", "--force", "--detach", target_str, commit_sha],
    )
    .await?;

    Ok(target)
}

/// Removes a detached `git worktree` and prunes stale worktree entries in the bare mirror.
pub async fn remove_detached_worktree(mirror_path: &Path, worktree_path: &Path) -> Result<()> {
    if let Some(wt_str) = worktree_path.to_str()
        && mirror_path.exists()
    {
        let _ = run_git_bytes(
            Some(mirror_path),
            &["worktree", "remove", "--force", wt_str],
        )
        .await;
    }

    if worktree_path.exists() {
        tokio::fs::remove_dir_all(worktree_path)
            .await
            .with_context(|| {
                format!(
                    "failed to remove detached worktree directory {}",
                    worktree_path.display()
                )
            })?;
    }

    if mirror_path.exists() {
        let _ = run_git_bytes(Some(mirror_path), &["worktree", "prune"]).await;
    }

    Ok(())
}

/// Initializes or fetches the persistent primary workspace cloned from the local bare mirror
/// (exposing zero upstream SSH/PAT URLs inside the sandboxed workspace).
pub async fn sync_primary_workspace(
    mirror_path: &Path,
    workspace_dir: &Path,
    preferred_branch: Option<&str>,
) -> Result<String> {
    if let Some(parent) = workspace_dir.parent()
        && !parent.as_os_str().is_empty()
    {
        tokio::fs::create_dir_all(parent).await?;
    }

    let mirror_str = mirror_path
        .to_str()
        .context("mirror path must be valid UTF-8")?;
    let ws_str = workspace_dir
        .to_str()
        .context("workspace path must be valid UTF-8")?;

    if !workspace_dir.join(".git").exists() {
        run_git_bytes(None, &["clone", "--", mirror_str, ws_str]).await?;
        if let Some(branch) = preferred_branch.map(str::trim).filter(|b| !b.is_empty()) {
            let remote_ref = format!("origin/{branch}");
            if run_git_string(
                Some(workspace_dir),
                &["rev-parse", "--verify", "--quiet", &remote_ref],
            )
            .await
            .is_ok()
            {
                let _ = run_git_bytes(
                    Some(workspace_dir),
                    &["checkout", "-B", branch, &remote_ref],
                )
                .await;
            }
        }
    } else {
        run_git_bytes(
            Some(workspace_dir),
            &["remote", "set-url", "origin", mirror_str],
        )
        .await?;
        run_git_bytes(Some(workspace_dir), &["fetch", "--prune", "origin"]).await?;

        // Fast-forward only when working tree is clean so in-progress mutating work is preserved.
        let status = run_git_string(Some(workspace_dir), &["status", "--porcelain"]).await?;
        if status.is_empty()
            && let Some(branch) = preferred_branch.map(str::trim).filter(|b| !b.is_empty())
        {
            let current_branch = run_git_string(
                Some(workspace_dir),
                &["rev-parse", "--abbrev-ref", "HEAD"],
            )
            .await
            .unwrap_or_default();
            if current_branch == branch {
                let remote_ref = format!("origin/{branch}");
                let _ = run_git_bytes(
                    Some(workspace_dir),
                    &["merge", "--ff-only", &remote_ref],
                )
                .await;
            }
        }
    }

    run_git_string(Some(workspace_dir), &["rev-parse", "HEAD"]).await
}

fn sanitize_path_component(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect()
}
