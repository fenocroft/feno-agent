use crate::{
    HearthError, HearthResult,
    tools::{HearthContext, RawToolOutcome},
};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::VecDeque,
    ffi::OsString,
    path::{Component, Path, PathBuf},
};
use tokio::io::AsyncWriteExt;
use ulid::Ulid;

#[derive(Debug, Clone)]
enum OwnedComp {
    Root,
    Cur,
    Parent,
    Normal(OsString),
}

fn to_owned_components(path: &Path) -> Vec<OwnedComp> {
    path.components()
        .map(|c| match c {
            Component::Prefix(p) => OwnedComp::Normal(p.as_os_str().to_os_string()),
            Component::RootDir => OwnedComp::Root,
            Component::CurDir => OwnedComp::Cur,
            Component::ParentDir => OwnedComp::Parent,
            Component::Normal(s) => OwnedComp::Normal(s.to_os_string()),
        })
        .collect()
}

/// Resolves `start` component-by-component following symlinks (including dangling symlinks)
/// so neither `..` nor symlink targets can escape allowed roots.
fn resolve_following_symlinks(start: &Path) -> HearthResult<PathBuf> {
    let mut resolved = PathBuf::from("/");
    let mut queue: VecDeque<OwnedComp> = to_owned_components(start).into();
    let mut symlink_hops = 0usize;

    while let Some(comp) = queue.pop_front() {
        match comp {
            OwnedComp::Root => {
                resolved.clear();
                resolved.push("/");
            }
            OwnedComp::Cur => {}
            OwnedComp::Parent => {
                resolved.pop();
                if resolved.as_os_str().is_empty() {
                    resolved.push("/");
                }
            }
            OwnedComp::Normal(seg) => {
                resolved.push(&seg);
                match std::fs::symlink_metadata(&resolved) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        symlink_hops += 1;
                        if symlink_hops > 40 {
                            return Err(HearthError::PathEscape(
                                "too many levels of symbolic links".to_string(),
                            ));
                        }
                        let link_target = std::fs::read_link(&resolved)?;
                        resolved.pop();
                        if resolved.as_os_str().is_empty() {
                            resolved.push("/");
                        }
                        let target_comps = to_owned_components(&link_target);
                        for item in target_comps.into_iter().rev() {
                            queue.push_front(item);
                        }
                    }
                    Ok(_) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(HearthError::Io(err)),
                }
            }
        }
    }

    Ok(resolved)
}

/// Resolves a path strictly inside `ctx.workspace_dir()`.
pub fn resolve_workspace_path(
    ctx: &HearthContext,
    raw_path: &str,
    must_exist: bool,
) -> HearthResult<PathBuf> {
    resolve_sandboxed_path(ctx, raw_path, must_exist, false)
}

/// Resolves a readable path inside `ctx.workspace_dir()` OR `ctx.artifact_dir()`.
pub fn resolve_readable_path(ctx: &HearthContext, raw_path: &str) -> HearthResult<PathBuf> {
    resolve_sandboxed_path(ctx, raw_path, true, true)
}

fn resolve_sandboxed_path(
    ctx: &HearthContext,
    raw_path: &str,
    must_exist: bool,
    allow_artifacts: bool,
) -> HearthResult<PathBuf> {
    if raw_path.contains('\0') {
        return Err(HearthError::InvalidArguments(
            "path must not contain NUL bytes".to_string(),
        ));
    }
    let trimmed = raw_path.trim();
    if trimmed.is_empty() {
        return Err(HearthError::InvalidArguments(
            "path must not be empty".to_string(),
        ));
    }

    let candidate = if Path::new(trimmed).is_absolute() {
        PathBuf::from(trimmed)
    } else {
        ctx.workspace_dir().join(trimmed)
    };

    let resolved = resolve_following_symlinks(&candidate)?;
    let in_workspace = resolved.starts_with(ctx.workspace_dir());
    let in_artifacts = allow_artifacts && resolved.starts_with(ctx.artifact_dir());

    if !in_workspace && !in_artifacts {
        return Err(HearthError::PathEscape(format!(
            "path '{raw_path}' resolves outside allowed sandbox roots"
        )));
    }

    if must_exist && !resolved.exists() {
        return Err(HearthError::ToolFailed(format!(
            "path '{raw_path}' does not exist"
        )));
    }

    Ok(resolved)
}

#[derive(Debug, Deserialize)]
struct ReadRangeArgs {
    path: String,
    start_line: Option<usize>,
    end_line: Option<usize>,
}

pub async fn read_range(ctx: &HearthContext, args: &Value) -> HearthResult<RawToolOutcome> {
    let parsed: ReadRangeArgs = serde_json::from_value(args.clone())
        .map_err(|e| HearthError::InvalidArguments(format!("fs.read_range: {e}")))?;

    let start_line = parsed.start_line.unwrap_or(1);
    if start_line == 0 {
        return Err(HearthError::InvalidArguments(
            "start_line is 1-based and must be >= 1".to_string(),
        ));
    }
    if let Some(end) = parsed.end_line
        && end < start_line
    {
        return Err(HearthError::InvalidArguments(format!(
            "end_line ({end}) must be >= start_line ({start_line})"
        )));
    }

    let target = resolve_readable_path(ctx, &parsed.path)?;
    let meta = tokio::fs::metadata(&target).await?;
    if meta.is_dir() {
        return Err(HearthError::ToolFailed(format!(
            "'{}' is a directory; use fs.list_dir",
            parsed.path
        )));
    }

    let bytes = tokio::fs::read(&target).await?;
    let content = String::from_utf8_lossy(&bytes);
    let all_lines: Vec<&str> = content.lines().collect();

    if all_lines.is_empty() || start_line > all_lines.len() {
        return Ok(RawToolOutcome::ok_from_path(String::new(), target));
    }

    let end_line = parsed
        .end_line
        .unwrap_or(all_lines.len())
        .min(all_lines.len());

    let mut formatted = String::new();
    for (idx, line) in all_lines[(start_line - 1)..end_line].iter().enumerate() {
        let line_no = start_line + idx;
        if !formatted.is_empty() {
            formatted.push('\n');
        }
        formatted.push_str(&format!("{line_no}: {line}"));
    }

    Ok(RawToolOutcome::ok_from_path(formatted, target))
}

#[derive(Debug, Deserialize)]
struct ListDirArgs {
    path: Option<String>,
    max_depth: Option<usize>,
}

pub async fn list_dir(ctx: &HearthContext, args: &Value) -> HearthResult<RawToolOutcome> {
    let parsed: ListDirArgs = serde_json::from_value(args.clone())
        .map_err(|e| HearthError::InvalidArguments(format!("fs.list_dir: {e}")))?;

    let rel = parsed.path.as_deref().unwrap_or(".");
    let max_depth = parsed.max_depth.unwrap_or(2).clamp(1, 16);
    let root = resolve_workspace_path(ctx, rel, true)?;

    let meta = tokio::fs::metadata(&root).await?;
    if !meta.is_dir() {
        return Err(HearthError::ToolFailed(format!(
            "'{}' is not a directory",
            rel
        )));
    }

    let explicit_git = rel.trim_start_matches("./").starts_with(".git");
    let mut entries = Vec::new();
    walk_dir_sorted(
        ctx.workspace_dir(),
        &root,
        1,
        max_depth,
        explicit_git,
        &mut entries,
    )?;

    Ok(RawToolOutcome::ok(entries.join("\n")))
}

fn walk_dir_sorted(
    workspace_root: &Path,
    dir: &Path,
    depth: usize,
    max_depth: usize,
    include_git_children: bool,
    out: &mut Vec<String>,
) -> HearthResult<()> {
    let mut children: Vec<(String, PathBuf, std::fs::FileType)> = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let file_type = entry.file_type()?;
        children.push((name, entry.path(), file_type));
    }
    children.sort_by(|a, b| a.0.cmp(&b.0));

    for (name, path, file_type) in children {
        let rel = path
            .strip_prefix(workspace_root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");

        if file_type.is_symlink() {
            out.push(format!("{rel}@"));
            continue;
        }

        if file_type.is_dir() {
            out.push(format!("{rel}/"));
            if depth < max_depth && (include_git_children || name != ".git") {
                walk_dir_sorted(
                    workspace_root,
                    &path,
                    depth + 1,
                    max_depth,
                    include_git_children,
                    out,
                )?;
            }
        } else {
            out.push(rel);
        }
    }

    Ok(())
}

#[derive(Debug, Deserialize)]
struct ApplyPatchArgs {
    path: Option<String>,
    old_string: Option<String>,
    new_string: Option<String>,
    #[serde(default)]
    replace_all: bool,
    unified_diff: Option<String>,
}

pub async fn apply_patch(ctx: &HearthContext, args: &Value) -> HearthResult<RawToolOutcome> {
    let parsed: ApplyPatchArgs = serde_json::from_value(args.clone())
        .map_err(|e| HearthError::InvalidArguments(format!("fs.apply_patch: {e}")))?;

    if let Some(diff_text) = parsed.unified_diff.as_deref() {
        if parsed.old_string.is_some() || parsed.new_string.is_some() {
            return Err(HearthError::InvalidArguments(
                "specify either unified_diff OR old_string/new_string, not both".to_string(),
            ));
        }
        return apply_unified_diff(ctx, parsed.path.as_deref(), diff_text).await;
    }

    let raw_path = parsed.path.as_deref().ok_or_else(|| {
        HearthError::InvalidArguments(
            "fs.apply_patch requires 'path' for search/replace".to_string(),
        )
    })?;
    let old_string = parsed.old_string.as_deref().ok_or_else(|| {
        HearthError::InvalidArguments(
            "fs.apply_patch requires either 'unified_diff' or ('old_string' and 'new_string')"
                .to_string(),
        )
    })?;
    let new_string = parsed.new_string.as_deref().ok_or_else(|| {
        HearthError::InvalidArguments(
            "fs.apply_patch requires 'new_string' alongside 'old_string'".to_string(),
        )
    })?;

    let target = resolve_workspace_path(ctx, raw_path, false)?;
    if target == ctx.workspace_dir() {
        return Err(HearthError::InvalidArguments(
            "target path must refer to a file inside workspace, not the workspace directory itself"
                .to_string(),
        ));
    }

    if old_string.is_empty() {
        if target.exists() {
            let existing = tokio::fs::read_to_string(&target).await?;
            if !existing.is_empty() {
                return Err(HearthError::ToolFailed(format!(
                    "cannot use empty old_string on non-empty existing file '{raw_path}'"
                )));
            }
        }
        atomic_write_file(&target, new_string.as_bytes()).await?;
        return Ok(RawToolOutcome::ok(format!("wrote {raw_path}")));
    }

    if !target.exists() {
        return Err(HearthError::ToolFailed(format!(
            "file '{raw_path}' does not exist"
        )));
    }

    let existing = tokio::fs::read_to_string(&target).await?;
    let match_count = existing.matches(old_string).count();
    if match_count == 0 {
        return Err(HearthError::ToolFailed(format!(
            "old_string not found in '{raw_path}'"
        )));
    }
    if !parsed.replace_all && match_count > 1 {
        return Err(HearthError::ToolFailed(format!(
            "old_string matched {match_count} locations in '{raw_path}'; add context or set replace_all: true"
        )));
    }

    let updated = if parsed.replace_all {
        existing.replace(old_string, new_string)
    } else {
        existing.replacen(old_string, new_string, 1)
    };

    atomic_write_file(&target, updated.as_bytes()).await?;
    let replaced = if parsed.replace_all { match_count } else { 1 };
    Ok(RawToolOutcome::ok(format!(
        "patched {raw_path} ({replaced} replacement{})",
        if replaced == 1 { "" } else { "s" }
    )))
}

async fn atomic_write_file(target: &Path, content: &[u8]) -> HearthResult<()> {
    let parent = target.parent().ok_or_else(|| {
        HearthError::InvalidArguments(format!("target '{}' has no parent directory", target.display()))
    })?;
    tokio::fs::create_dir_all(parent).await?;

    let existing_perms = tokio::fs::metadata(target)
        .await
        .ok()
        .map(|m| m.permissions());

    let tmp_path = parent.join(format!(".hob-tmp-{}.part", Ulid::new()));
    let write_res: std::io::Result<()> = async {
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .await?;
        file.write_all(content).await?;
        file.flush().await?;
        file.sync_data().await?;
        drop(file);

        if let Some(perms) = existing_perms {
            tokio::fs::set_permissions(&tmp_path, perms).await?;
        }

        tokio::fs::rename(&tmp_path, target).await?;
        Ok(())
    }
    .await;

    if let Err(err) = write_res {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(HearthError::Io(err));
    }

    Ok(())
}

#[derive(Debug)]
struct FilePatch {
    old_path: Option<String>,
    new_path: Option<String>,
    hunks: Vec<DiffHunk>,
}

#[derive(Debug)]
struct DiffHunk {
    old_start: usize,
    lines: Vec<HunkOp>,
}

#[derive(Debug, Clone)]
enum HunkOp {
    Context(String),
    Remove(String),
    Add(String),
    NoNewlineAtEof,
}

async fn apply_unified_diff(
    ctx: &HearthContext,
    default_path: Option<&str>,
    diff_text: &str,
) -> HearthResult<RawToolOutcome> {
    let file_patches = parse_unified_diff(diff_text, default_path)?;
    if file_patches.is_empty() {
        return Err(HearthError::InvalidArguments(
            "unified_diff contained no hunks".to_string(),
        ));
    }

    enum PlannedAction {
        Write {
            display_path: String,
            target: PathBuf,
            bytes: Vec<u8>,
        },
        Delete {
            display_path: String,
            target: PathBuf,
        },
    }

    let mut actions: Vec<PlannedAction> = Vec::with_capacity(file_patches.len());

    for patch in &file_patches {
        let is_new_file = patch.old_path.as_deref() == Some("/dev/null");
        let is_delete_file = patch.new_path.as_deref() == Some("/dev/null");

        let source_rel = if is_new_file {
            None
        } else {
            patch.old_path.as_deref().or(patch.new_path.as_deref())
        };
        let dest_rel = if is_delete_file {
            None
        } else {
            patch.new_path.as_deref().or(patch.old_path.as_deref())
        };

        let original_text = if let Some(src) = source_rel {
            let src_target = resolve_workspace_path(ctx, src, !is_new_file && patch.new_path.is_some())?;
            if src_target.exists() {
                tokio::fs::read_to_string(&src_target).await?
            } else if patch.hunks.iter().all(|h| {
                h.lines
                    .iter()
                    .all(|op| matches!(op, HunkOp::Add(_) | HunkOp::NoNewlineAtEof))
            }) {
                String::new()
            } else {
                return Err(HearthError::ToolFailed(format!(
                    "target file '{src}' does not exist"
                )));
            }
        } else {
            String::new()
        };

        let patched_text = apply_hunks_to_text(&original_text, &patch.hunks)?;

        if is_delete_file {
            let del_rel = source_rel.ok_or_else(|| {
                HearthError::InvalidArguments("delete diff missing source path".to_string())
            })?;
            let del_target = resolve_workspace_path(ctx, del_rel, true)?;
            actions.push(PlannedAction::Delete {
                display_path: del_rel.to_string(),
                target: del_target,
            });
        } else {
            let out_rel = dest_rel.ok_or_else(|| {
                HearthError::InvalidArguments("diff missing destination file path".to_string())
            })?;
            let out_target = resolve_workspace_path(ctx, out_rel, false)?;
            actions.push(PlannedAction::Write {
                display_path: out_rel.to_string(),
                target: out_target,
                bytes: patched_text.into_bytes(),
            });
        }
    }

    let mut summary = Vec::with_capacity(actions.len());
    for action in actions {
        match action {
            PlannedAction::Write {
                display_path,
                target,
                bytes,
            } => {
                atomic_write_file(&target, &bytes).await?;
                summary.push(format!("patched {display_path}"));
            }
            PlannedAction::Delete {
                display_path,
                target,
            } => {
                tokio::fs::remove_file(&target).await?;
                summary.push(format!("deleted {display_path}"));
            }
        }
    }

    Ok(RawToolOutcome::ok(summary.join("\n")))
}

fn strip_diff_header_path(raw: &str, prefix: &str) -> String {
    let without_ts = raw.split('\t').next().unwrap_or(raw).trim();
    if without_ts == "/dev/null" {
        return "/dev/null".to_string();
    }
    if let Some(stripped) = without_ts.strip_prefix(prefix)
        && !stripped.is_empty()
    {
        return stripped.to_string();
    }
    without_ts.to_string()
}

fn parse_unified_diff(diff_text: &str, default_path: Option<&str>) -> HearthResult<Vec<FilePatch>> {
    let raw_lines: Vec<&str> = diff_text
        .split('\n')
        .map(|l| l.strip_suffix('\r').unwrap_or(l))
        .collect();

    let mut patches: Vec<FilePatch> = Vec::new();
    let mut pending_old: Option<String> = None;
    let mut current: Option<FilePatch> = None;
    let mut idx = 0usize;

    while idx < raw_lines.len() {
        let line = raw_lines[idx];

        if let Some(rest) = line.strip_prefix("--- ") {
            if let Some(fin) = current.take()
                && !fin.hunks.is_empty()
            {
                patches.push(fin);
            }
            pending_old = Some(strip_diff_header_path(rest, "a/"));
            idx += 1;
            continue;
        }

        if let Some(rest) = line.strip_prefix("+++ ") {
            let new_p = strip_diff_header_path(rest, "b/");
            let old_p = pending_old.take().or_else(|| default_path.map(str::to_string));
            current = Some(FilePatch {
                old_path: old_p,
                new_path: Some(new_p),
                hunks: Vec::new(),
            });
            idx += 1;
            continue;
        }

        if line.starts_with("@@ ") {
            if current.is_none() {
                let fallback = pending_old
                    .take()
                    .or_else(|| default_path.map(str::to_string))
                    .ok_or_else(|| {
                        HearthError::InvalidArguments(
                            "unified diff hunk missing '--- / +++' file headers and no 'path' provided"
                                .to_string(),
                        )
                    })?;
                current = Some(FilePatch {
                    old_path: Some(fallback.clone()),
                    new_path: Some(fallback),
                    hunks: Vec::new(),
                });
            }

            let (old_start, old_expected, new_expected) = parse_hunk_header(line)?;
            idx += 1;

            let mut ops = Vec::new();
            let mut seen_old = 0usize;
            let mut seen_new = 0usize;

            while idx < raw_lines.len() {
                let hline = raw_lines[idx];
                if hline.starts_with("@@ ")
                    || hline.starts_with("--- ")
                    || hline.starts_with("diff --git ")
                {
                    break;
                }

                if hline.starts_with("\\ No newline at end of file") {
                    ops.push(HunkOp::NoNewlineAtEof);
                    idx += 1;
                    continue;
                }

                if seen_old >= old_expected && seen_new >= new_expected {
                    if hline.is_empty() {
                        idx += 1;
                    }
                    break;
                }

                if let Some(ctx_line) = hline.strip_prefix(' ') {
                    ops.push(HunkOp::Context(ctx_line.to_string()));
                    seen_old += 1;
                    seen_new += 1;
                } else if let Some(rem_line) = hline.strip_prefix('-') {
                    ops.push(HunkOp::Remove(rem_line.to_string()));
                    seen_old += 1;
                } else if let Some(add_line) = hline.strip_prefix('+') {
                    ops.push(HunkOp::Add(add_line.to_string()));
                    seen_new += 1;
                } else if hline.is_empty() && seen_old < old_expected && seen_new < new_expected {
                    ops.push(HunkOp::Context(String::new()));
                    seen_old += 1;
                    seen_new += 1;
                } else {
                    return Err(HearthError::InvalidArguments(format!(
                        "unexpected line inside unified diff hunk: '{hline}'"
                    )));
                }
                idx += 1;
            }

            if let Some(file_patch) = current.as_mut() {
                file_patch.hunks.push(DiffHunk {
                    old_start,
                    lines: ops,
                });
            }
            continue;
        }

        idx += 1;
    }

    if let Some(fin) = current
        && !fin.hunks.is_empty()
    {
        patches.push(fin);
    }

    Ok(patches)
}

fn parse_hunk_header(header: &str) -> HearthResult<(usize, usize, usize)> {
    // Format: @@ -old_start[,old_count] +new_start[,new_count] @@ ...
    let inner = header
        .strip_prefix("@@ ")
        .and_then(|s| s.split(" @@").next())
        .ok_or_else(|| HearthError::InvalidArguments(format!("invalid hunk header '{header}'")))?;

    let mut parts = inner.split_whitespace();
    let old_part = parts
        .next()
        .and_then(|s| s.strip_prefix('-'))
        .ok_or_else(|| HearthError::InvalidArguments(format!("invalid hunk header '{header}'")))?;
    let new_part = parts
        .next()
        .and_then(|s| s.strip_prefix('+'))
        .ok_or_else(|| HearthError::InvalidArguments(format!("invalid hunk header '{header}'")))?;

    let (old_start, old_count) = parse_range_pair(old_part)?;
    let (_new_start, new_count) = parse_range_pair(new_part)?;
    Ok((old_start, old_count, new_count))
}

fn parse_range_pair(spec: &str) -> HearthResult<(usize, usize)> {
    if let Some((start_s, count_s)) = spec.split_once(',') {
        let start = start_s
            .parse::<usize>()
            .map_err(|_| HearthError::InvalidArguments(format!("invalid hunk range '{spec}'")))?;
        let count = count_s
            .parse::<usize>()
            .map_err(|_| HearthError::InvalidArguments(format!("invalid hunk range '{spec}'")))?;
        Ok((start, count))
    } else {
        let start = spec
            .parse::<usize>()
            .map_err(|_| HearthError::InvalidArguments(format!("invalid hunk range '{spec}'")))?;
        Ok((start, 1))
    }
}

fn apply_hunks_to_text(original: &str, hunks: &[DiffHunk]) -> HearthResult<String> {
    let had_trailing_newline = original.ends_with('\n');
    let mut lines: Vec<String> = if original.is_empty() {
        Vec::new()
    } else {
        let trimmed = original.strip_suffix('\n').unwrap_or(original);
        trimmed
            .split('\n')
            .map(|l| l.strip_suffix('\r').unwrap_or(l).to_string())
            .collect()
    };

    let mut cursor = 0usize;
    let mut keep_trailing_newline = if original.is_empty() {
        true
    } else {
        had_trailing_newline
    };

    for hunk in hunks {
        let expected_old: Vec<&str> = hunk
            .lines
            .iter()
            .filter_map(|op| match op {
                HunkOp::Context(s) | HunkOp::Remove(s) => Some(s.as_str()),
                HunkOp::Add(_) | HunkOp::NoNewlineAtEof => None,
            })
            .collect();

        let preferred_idx = hunk.old_start.saturating_sub(1).max(cursor);
        let match_idx = find_hunk_position(&lines, &expected_old, preferred_idx, cursor)
            .ok_or_else(|| {
                HearthError::ToolFailed(format!(
                    "failed to match unified diff hunk starting around line {}",
                    hunk.old_start
                ))
            })?;

        let mut replacement: Vec<String> = Vec::new();
        let mut last_added_or_ctx_saw_no_nl = false;
        let mut prev_was_new_output = false;

        for op in &hunk.lines {
            match op {
                HunkOp::Context(s) | HunkOp::Add(s) => {
                    replacement.push(s.clone());
                    prev_was_new_output = true;
                    last_added_or_ctx_saw_no_nl = false;
                }
                HunkOp::Remove(_) => {
                    prev_was_new_output = false;
                }
                HunkOp::NoNewlineAtEof => {
                    if prev_was_new_output {
                        last_added_or_ctx_saw_no_nl = true;
                    }
                }
            }
        }

        let end_idx = match_idx + expected_old.len();
        let touches_eof = end_idx == lines.len();
        let repl_len = replacement.len();
        lines.splice(match_idx..end_idx, replacement);
        cursor = match_idx + repl_len;

        if touches_eof {
            keep_trailing_newline = !last_added_or_ctx_saw_no_nl;
        }
    }

    if lines.is_empty() {
        return Ok(String::new());
    }

    let mut out = lines.join("\n");
    if keep_trailing_newline {
        out.push('\n');
    }
    Ok(out)
}

fn find_hunk_position(
    lines: &[String],
    expected: &[&str],
    preferred: usize,
    min_cursor: usize,
) -> Option<usize> {
    if expected.is_empty() {
        return Some(preferred.min(lines.len()));
    }
    if expected.len() > lines.len() {
        return None;
    }
    let max_start = lines.len() - expected.len();
    let clamped_pref = preferred.min(max_start).max(min_cursor);

    if matches_slice(lines, clamped_pref, expected) {
        return Some(clamped_pref);
    }

    for delta in 1..=64 {
        if clamped_pref >= min_cursor + delta {
            let back = clamped_pref - delta;
            if matches_slice(lines, back, expected) {
                return Some(back);
            }
        }
        let fwd = clamped_pref + delta;
        if fwd <= max_start && matches_slice(lines, fwd, expected) {
            return Some(fwd);
        }
    }

    None
}

fn matches_slice(lines: &[String], start: usize, expected: &[&str]) -> bool {
    lines[start..start + expected.len()]
        .iter()
        .zip(expected.iter())
        .all(|(actual, exp)| actual == exp)
}
