use crate::store::{StateStore, StaticRoutineSyncItem};
use anyhow::{Context, Result};
use feno_protocol::{
    AgentConfig, RoutineOrigin, canonicalize_json, parse_routine_playbook_markdown,
};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

pub fn compute_sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Scans `dir` for `*.md` playbook files (`+++` TOML frontmatter + Markdown prompt template),
/// computing raw-file SHA-256 hashes for zero-clobber hot reload (`WP-10` Section 5.1).
fn scan_playbook_directory(dir: &Path) -> Result<(Vec<StaticRoutineSyncItem>, HashSet<String>)> {
    if !dir.exists() {
        return Ok((Vec::new(), HashSet::new()));
    }

    let mut md_paths: Vec<PathBuf> = std::fs::read_dir(dir)
        .with_context(|| format!("failed reading routines_dir {}", dir.display()))?
        .map(|entry| entry.map(|e| e.path()))
        .collect::<std::io::Result<Vec<_>>>()?
        .into_iter()
        .filter(|path| {
            path.is_file()
                && path
                    .extension()
                    .and_then(|ext| ext.to_str())
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("md"))
        })
        .collect();
    md_paths.sort();

    let mut items = Vec::with_capacity(md_paths.len());
    let mut unreadable_paths = HashSet::new();
    for path in md_paths {
        let raw_bytes = match std::fs::read(&path) {
            Ok(b) => b,
            Err(err) => {
                warn!(
                    path = %path.display(),
                    error = %err,
                    "Failed reading routine playbook file; skipping"
                );
                unreadable_paths.insert(path.to_string_lossy().into_owned());
                continue;
            }
        };
        let source_hash = compute_sha256_hex(&raw_bytes);
        let Ok(raw_str) = String::from_utf8(raw_bytes) else {
            warn!(
                path = %path.display(),
                "Routine playbook file is not valid UTF-8; skipping"
            );
            unreadable_paths.insert(path.to_string_lossy().into_owned());
            continue;
        };
        match parse_routine_playbook_markdown(&raw_str) {
            Ok(spec) => {
                items.push(StaticRoutineSyncItem {
                    spec,
                    source_path: Some(path.to_string_lossy().into_owned()),
                    source_hash,
                });
            }
            Err(err) => {
                warn!(
                    path = %path.display(),
                    error = ?err,
                    "Invalid routine playbook markdown; skipping file"
                );
                unreadable_paths.insert(path.to_string_lossy().into_owned());
            }
        }
    }

    Ok((items, unreadable_paths))
}

/// Converts inline `[[agents.routines]]` entries from `fenod.toml` into `origin = 'toml'` sync items.
pub fn build_toml_routine_sync_items(agents: &[AgentConfig]) -> Result<Vec<StaticRoutineSyncItem>> {
    let mut items = Vec::new();
    for agent in agents {
        for mut spec in agent.routines.iter().cloned() {
            if spec.agent_id.trim().is_empty() {
                spec.agent_id = agent.id.clone();
            }
            spec.validate().with_context(|| {
                format!(
                    "invalid inline routine '{}' on agent '{}'",
                    spec.id, agent.id
                )
            })?;
            let canonical_val = canonicalize_json(serde_json::to_value(&spec)?);
            let canonical_bytes = serde_json::to_vec(&canonical_val)?;
            let source_hash = compute_sha256_hex(&canonical_bytes);
            items.push(StaticRoutineSyncItem {
                spec,
                source_path: Some("fenod.toml".to_string()),
                source_hash,
            });
        }
    }
    Ok(items)
}

pub async fn sync_routines_dir_once(store: &StateStore, dir: &Path, now_ms: i64) -> Result<usize> {
    let (items, unreadable_paths) = scan_playbook_directory(dir)?;
    store
        .sync_static_routines_for_origin(RoutineOrigin::File, &items, &unreadable_paths, now_ms)
        .await
}

pub async fn sync_toml_routines_once(
    store: &StateStore,
    agents: &[AgentConfig],
    now_ms: i64,
) -> Result<usize> {
    let items = build_toml_routine_sync_items(agents)?;
    store
        .sync_static_routines_for_origin(RoutineOrigin::Toml, &items, &HashSet::new(), now_ms)
        .await
}

fn is_relevant_playbook_fs_event(ev: &Event) -> bool {
    let relevant_kind = matches!(
        ev.kind,
        EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_) | EventKind::Any
    );
    if !relevant_kind {
        return false;
    }
    ev.paths.is_empty()
        || ev.paths.iter().any(|p| {
            p.extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| ext.eq_ignore_ascii_case("md"))
        })
}

/// Spawns an OS filesystem watcher (`inotify` on Linux) on `dir` that hot-reloads `*.md` playbooks
/// into SQLite via SHA-256 hash comparison whenever files are created, modified, renamed, or deleted.
pub fn spawn_playbook_dir_watcher(
    store: StateStore,
    dir: PathBuf,
    reload_notify: Arc<Notify>,
    shutdown: CancellationToken,
) -> Result<JoinHandle<()>> {
    std::fs::create_dir_all(&dir).with_context(|| {
        format!(
            "failed creating routines_dir {} for filesystem watcher",
            dir.display()
        )
    })?;

    let (fs_tx, mut fs_rx) = mpsc::unbounded_channel::<()>();
    let mut watcher = RecommendedWatcher::new(
        move |res: notify::Result<Event>| {
            if let Ok(ev) = res
                && is_relevant_playbook_fs_event(&ev)
            {
                let _ = fs_tx.send(());
            }
        },
        notify::Config::default(),
    )
    .context("failed initializing notify::RecommendedWatcher for routines_dir")?;

    watcher
        .watch(&dir, RecursiveMode::NonRecursive)
        .with_context(|| format!("failed watching routines_dir {}", dir.display()))?;

    let handle = tokio::spawn(async move {
        let _keep_watcher_alive = watcher;
        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                maybe_ev = fs_rx.recv() => {
                    if maybe_ev.is_none() {
                        break;
                    }
                    // Coalesce rapid editor write+rename events over a 40ms window.
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    while fs_rx.try_recv().is_ok() {}

                    match sync_routines_dir_once(&store, &dir, StateStore::now_ms()).await {
                        Ok(count) => {
                            info!(
                                dir = %dir.display(),
                                synced_playbooks = count,
                                "Hot-reloaded routine playbooks from disk"
                            );
                            reload_notify.notify_waiters();
                        }
                        Err(err) => {
                            warn!(
                                dir = %dir.display(),
                                error = ?err,
                                "Failed hot-reloading routine playbooks from disk"
                            );
                        }
                    }
                }
            }
        }
    });

    Ok(handle)
}
