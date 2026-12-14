pub mod fts;
pub mod git_mirror;
pub mod repomap;

pub use crate::{ContextProvider, DocSearchHit, RepoSnapshotInfo};

use crate::store::StateStore;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use feno_protocol::{AgentConfig, FenoConfig, RepoConfig, expand_path};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, RwLock as StdRwLock},
};
use tokio::sync::Mutex;

const MAX_INDEXABLE_BLOB_BYTES: usize = 512 * 1024;

struct ContextRepoMaps {
    agent_repos: HashMap<String, Vec<RepoConfig>>,
    repos_by_id: HashMap<String, RepoConfig>,
}

impl ContextRepoMaps {
    fn from_agents(agents: &[AgentConfig]) -> Self {
        let mut agent_repos: HashMap<String, Vec<RepoConfig>> = HashMap::new();
        let mut repos_by_id: HashMap<String, RepoConfig> = HashMap::new();

        for agent in agents {
            let mut sorted_repos = agent.repos.clone();
            sorted_repos.sort_by(|a, b| a.id.cmp(&b.id));
            for repo in &sorted_repos {
                repos_by_id.insert(repo.id.clone(), repo.clone());
            }
            agent_repos.insert(agent.id.clone(), sorted_repos);
        }

        Self {
            agent_repos,
            repos_by_id,
        }
    }
}

/// Zero-vector context engine backed by bare Git mirrors, compiled-in Tree-sitter symbol ranking,
/// and SQLite FTS5 (`porter unicode61`) BM25 lexical search.
pub struct ZeroVectorContextEngine {
    store: StateStore,
    mirror_dir: PathBuf,
    worktree_dir: PathBuf,
    maps: StdRwLock<ContextRepoMaps>,
    repo_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl ZeroVectorContextEngine {
    pub fn new(
        store: StateStore,
        mirror_dir: PathBuf,
        worktree_dir: PathBuf,
        agents: &[AgentConfig],
    ) -> Self {
        Self {
            store,
            mirror_dir,
            worktree_dir,
            maps: StdRwLock::new(ContextRepoMaps::from_agents(agents)),
            repo_locks: Mutex::new(HashMap::new()),
        }
    }

    pub fn from_config(store: StateStore, cfg: &FenoConfig) -> Self {
        Self::new(
            store,
            expand_path(&cfg.daemon.mirror_dir),
            expand_path(&cfg.daemon.worktree_dir),
            &cfg.agents,
        )
    }

    pub fn reload_config(&self, agents: &[AgentConfig]) {
        *self.maps.write().unwrap() = ContextRepoMaps::from_agents(agents);
    }

    async fn lock_for_repo(&self, repo_id: &str) -> Arc<Mutex<()>> {
        let mut guard = self.repo_locks.lock().await;
        guard
            .entry(repo_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }
}

#[async_trait]
impl ContextProvider for ZeroVectorContextEngine {
    async fn refresh_repo(
        &self,
        _agent_id: &str,
        repo: &RepoConfig,
    ) -> Result<Option<RepoSnapshotInfo>> {
        let repo_mutex = self.lock_for_repo(&repo.id).await;
        let _guard = repo_mutex.lock().await;

        let mirror_path =
            git_mirror::sync_bare_mirror(&self.mirror_dir, &repo.id, &repo.remote).await?;
        let head_sha = git_mirror::resolve_target_sha(&mirror_path, &repo.watch_branches).await?;

        if let Some(existing) = self.store.get_repo_snapshot(&repo.id).await?
            && existing.indexed_head_sha == head_sha
        {
            return Ok(None);
        }

        let all_blobs = git_mirror::list_blobs(&mirror_path, &head_sha).await?;
        let docs_globset = fts::compile_docs_globset(&repo.docs_globs)?;

        let mut wanted_blobs = Vec::new();
        let mut source_paths = HashSet::new();
        let mut doc_paths = HashSet::new();

        for blob in all_blobs {
            if blob.size > MAX_INDEXABLE_BLOB_BYTES {
                continue;
            }
            let is_src = repomap::is_supported_source_path(&blob.path);
            let is_doc = docs_globset.is_match(&blob.path);
            if is_src {
                source_paths.insert(blob.path.clone());
            }
            if is_doc {
                doc_paths.insert(blob.path.clone());
            }
            if is_src || is_doc {
                wanted_blobs.push(blob);
            }
        }

        let raw_contents = git_mirror::read_blobs_batch(&mirror_path, &wanted_blobs).await?;
        let mut source_files: Vec<(String, String)> = Vec::with_capacity(source_paths.len());
        let mut doc_files: Vec<(String, String)> = Vec::with_capacity(doc_paths.len());

        for (path, bytes) in raw_contents {
            let Ok(text) = String::from_utf8(bytes) else {
                continue;
            };
            if source_paths.contains(&path) {
                source_files.push((path.clone(), text.clone()));
            }
            if doc_paths.contains(&path) {
                doc_files.push((path, text));
            }
        }

        let budget = repo.repomap_token_budget;
        let repomap_text =
            tokio::task::spawn_blocking(move || repomap::build_repomap(&source_files, budget))
                .await
                .context("repomap builder task panicked")?;

        doc_files.sort_by(|a, b| a.0.cmp(&b.0));
        fts::index_repo_docs(&self.store, &repo.id, &doc_files).await?;

        let mirror_str = mirror_path.to_string_lossy().into_owned();
        self.store
            .upsert_repo_snapshot(
                &repo.id,
                &repo.remote,
                &mirror_str,
                &head_sha,
                &repomap_text,
            )
            .await?;

        Ok(Some(RepoSnapshotInfo {
            repo_id: repo.id.clone(),
            remote_url: repo.remote.clone(),
            mirror_path,
            indexed_head_sha: head_sha,
            repomap_text,
        }))
    }

    async fn current_repomap(&self, agent_id: &str) -> Result<String> {
        let Some(repos) = self.maps.read().unwrap().agent_repos.get(agent_id).cloned() else {
            return Ok(String::new());
        };

        let mut sections = Vec::new();
        for repo in &repos {
            let snap = match self.store.get_repo_snapshot(&repo.id).await? {
                Some(existing) => Some(existing),
                None => {
                    let _ = self.refresh_repo(agent_id, repo).await?;
                    self.store.get_repo_snapshot(&repo.id).await?
                }
            };
            if let Some(snap) = snap
                && !snap.repomap_text.trim().is_empty()
            {
                if repos.len() == 1 {
                    return Ok(snap.repomap_text);
                }
                sections.push(format!("## Repository: {}\n{}", repo.id, snap.repomap_text));
            }
        }
        Ok(sections.join("\n\n"))
    }

    async fn checkout_readonly_worktree(
        &self,
        repo_id: &str,
        run_id: &str,
    ) -> Result<(PathBuf, String)> {
        let repo_mutex = self.lock_for_repo(repo_id).await;
        let _guard = repo_mutex.lock().await;

        let configured_repo = self.maps.read().unwrap().repos_by_id.get(repo_id).cloned();
        let (mirror_path, head_sha) =
            if let Some(snap) = self.store.get_repo_snapshot(repo_id).await? {
                (snap.mirror_path, snap.indexed_head_sha)
            } else if let Some(cfg) = configured_repo {
                let mp =
                    git_mirror::sync_bare_mirror(&self.mirror_dir, &cfg.id, &cfg.remote).await?;
                let sha = git_mirror::resolve_target_sha(&mp, &cfg.watch_branches).await?;
                (mp, sha)
            } else {
                let mp = git_mirror::mirror_dir_for_repo(&self.mirror_dir, repo_id);
                if !mp.join("HEAD").exists() {
                    bail!("unknown or unindexed repository '{repo_id}'");
                }
                let sha = git_mirror::resolve_target_sha(&mp, &[]).await?;
                (mp, sha)
            };

        let worktree_path = git_mirror::create_detached_worktree(
            &mirror_path,
            &self.worktree_dir,
            repo_id,
            run_id,
            &head_sha,
        )
        .await?;

        Ok((worktree_path, head_sha))
    }

    async fn cleanup_readonly_worktree(&self, repo_id: &str, worktree_path: &Path) -> Result<()> {
        let repo_mutex = self.lock_for_repo(repo_id).await;
        let _guard = repo_mutex.lock().await;

        let mirror_path = if let Some(snap) = self.store.get_repo_snapshot(repo_id).await? {
            snap.mirror_path
        } else {
            git_mirror::mirror_dir_for_repo(&self.mirror_dir, repo_id)
        };

        git_mirror::remove_detached_worktree(&mirror_path, worktree_path).await
    }

    async fn ensure_primary_workspace(
        &self,
        agent_id: &str,
        workspace_dir: &Path,
    ) -> Result<Option<String>> {
        let first_repo = self
            .maps
            .read()
            .unwrap()
            .agent_repos
            .get(agent_id)
            .and_then(|repos| repos.first().cloned());
        let Some(repo) = first_repo else {
            tokio::fs::create_dir_all(workspace_dir).await?;
            return Ok(None);
        };

        let repo_mutex = self.lock_for_repo(&repo.id).await;
        let _guard = repo_mutex.lock().await;

        let mirror_path =
            git_mirror::sync_bare_mirror(&self.mirror_dir, &repo.id, &repo.remote).await?;
        let preferred_branch = repo.watch_branches.first().map(String::as_str);
        let head_sha =
            git_mirror::sync_primary_workspace(&mirror_path, workspace_dir, preferred_branch)
                .await?;
        Ok(Some(head_sha))
    }

    async fn search_docs(
        &self,
        agent_id: &str,
        repo_id: Option<&str>,
        query: &str,
        limit: usize,
    ) -> Result<Vec<DocSearchHit>> {
        fts::search_docs(&self.store, agent_id, repo_id, query, limit).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use feno_protocol::{CroftConfig, CroftKind, NetworkMode, PolicyConfig};
    use std::process::Command as StdCommand;
    use tempfile::TempDir;

    fn run_git_sync(dir: &Path, args: &[&str]) {
        let out = StdCommand::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .output()
            .expect("git command failed");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[test]
    fn tree_sitter_repomap_ranks_cross_file_symbols_and_is_byte_identical_across_permutations() {
        let files_a = vec![
            (
                "src/engine.rs".to_string(),
                r#"
pub struct CoreEngine {
    pub workers: usize,
}

impl CoreEngine {
    pub fn execute_batch(&self, count: usize) -> usize {
        count * self.workers
    }
}

fn internal_unused_helper() -> u32 {
    42
}
"#
                .to_string(),
            ),
            (
                "src/runner.rs".to_string(),
                r#"
use crate::engine::CoreEngine;

pub fn spawn_runner() {
    let eng = CoreEngine { workers: 4 };
    let _ = eng.execute_batch(10);
}
"#
                .to_string(),
            ),
            (
                "pkg/worker.go".to_string(),
                r#"
package pkg

type TaskDispatcher struct {
    Limit int
}

func (d *TaskDispatcher) DispatchNow(id string) error {
    _ = CoreEngine{}
    return nil
}
"#
                .to_string(),
            ),
            (
                "web/client.ts".to_string(),
                r#"
export interface ApiClient {
    endpoint: string;
}

export function connectClient(cfg: ApiClient): boolean {
    const _ref = "CoreEngine";
    return cfg.endpoint.length > 0;
}
"#
                .to_string(),
            ),
            (
                "scripts/analyze.py".to_string(),
                r#"
class MetricsCollector:
    def record_sample(self, name: str) -> None:
        pass

def summarize_all(collector: MetricsCollector) -> dict:
    collector.record_sample("ok")
    return {}
"#
                .to_string(),
            ),
        ];

        let mut files_reversed = files_a.clone();
        files_reversed.reverse();

        let map_1 = repomap::build_repomap(&files_a, 1024);
        let map_2 = repomap::build_repomap(&files_reversed, 1024);
        assert_eq!(
            map_1, map_2,
            "repomap bytes MUST be identical regardless of input file order"
        );

        // Verify all 4 language families extracted signatures cleanly
        assert!(map_1.contains("pkg/worker.go:"));
        assert!(map_1.contains("scripts/analyze.py:"));
        assert!(map_1.contains("src/engine.rs:"));
        assert!(map_1.contains("web/client.ts:"));

        // Verify file paths appear in strict alphabetical order: pkg/ -> scripts/ -> src/ -> web/
        let idx_go = map_1.find("pkg/worker.go:").unwrap();
        let idx_py = map_1.find("scripts/analyze.py:").unwrap();
        let idx_rs = map_1.find("src/engine.rs:").unwrap();
        let idx_ts = map_1.find("web/client.ts:").unwrap();
        assert!(idx_go < idx_py && idx_py < idx_rs && idx_rs < idx_ts);

        // Under a tight budget (~25 tokens = 100 chars), cross-file referenced `CoreEngine` wins!
        let tight = repomap::build_repomap(&files_a, 25);
        assert!(
            tight.contains("pub struct CoreEngine"),
            "highest cross-file referenced symbol should win tight budget; got:\n{tight}"
        );
    }

    #[tokio::test]
    async fn git_mirror_worktrees_and_fts5_context_engine_end_to_end() {
        let tmp = TempDir::new().unwrap();
        let origin_dir = tmp.path().join("upstream-repo");
        std::fs::create_dir_all(origin_dir.join("src")).unwrap();
        std::fs::create_dir_all(origin_dir.join("docs")).unwrap();

        run_git_sync(&origin_dir, &["init", "-b", "main"]);
        run_git_sync(&origin_dir, &["config", "user.email", "feno@example.com"]);
        run_git_sync(&origin_dir, &["config", "user.name", "Feno Test"]);

        std::fs::write(
            origin_dir.join("src/lib.rs"),
            "pub struct SandboxGuard;\npub fn enforce_boundary(_g: &SandboxGuard) {}\n",
        )
        .unwrap();
        std::fs::write(
            origin_dir.join("src/caller.rs"),
            "use crate::SandboxGuard;\npub fn run() { let g = SandboxGuard; crate::enforce_boundary(&g); }\n",
        )
        .unwrap();
        std::fs::write(
            origin_dir.join("docs/SECURITY.md"),
            "# Sandbox Security\nAll croft network modes are enforced on the Linux host boundary.\n",
        )
        .unwrap();
        std::fs::write(origin_dir.join("README.md"), "# Demo Repo\n").unwrap();

        run_git_sync(&origin_dir, &["add", "."]);
        run_git_sync(&origin_dir, &["commit", "-m", "initial commit"]);

        let repo_cfg = RepoConfig {
            id: "demo-repo".into(),
            remote: origin_dir.to_string_lossy().into_owned(),
            poll_interval: "5m".into(),
            watch_branches: vec!["main".into()],
            repomap_token_budget: 2048,
            docs_globs: vec!["README.md".into(), "docs/**/*.md".into()],
            scm_kind: None,
            scm_token_env: None,
            scm_api_base_url: None,
            webhook_secret_env: None,
        };

        let agent_cfg = AgentConfig {
            id: "core-maintainer".into(),
            system_prompt_file: "/tmp/unused.md".into(),
            gate_model: "local".into(),
            worker_model: "local".into(),
            compactor_model: None,
            escalation_model: None,
            escalation_failure_threshold: 3,
            heartbeat_interval: "20m".into(),
            max_steps_per_wake: 25,
            lease_ms: 180_000,
            watch_dirs: Vec::new(),
            croft: CroftConfig {
                kind: CroftKind::Podman,
                oci_runtime: None,
                image: "localhost/feno-croft:latest".into(),
                cpus: 2,
                memory_mb: 2048,
                max_ephemeral_workers: 2,
                network_mode: NetworkMode::None,
                allowed_domains: Vec::new(),
            },
            repos: vec![repo_cfg.clone()],
            mcp: Vec::new(),
            mcp_events: Vec::new(),
            routines: Vec::new(),
            skills: feno_protocol::skills::default_skills(),
            allow_repo_skills: true,
            memory: Default::default(),
            chat: Default::default(),
            policy: PolicyConfig {
                autonomous: vec!["fs.*".into()],
                require_approval: Vec::new(),
                deny: Vec::new(),
                approval_ttl_ms: 86_400_000,
                notify_webhooks: Vec::new(),
            },
        };

        let store = StateStore::open(&tmp.path().join("state.db")).await.unwrap();
        store
            .upsert_agent(
                "core-maintainer",
                "core-maintainer",
                CroftKind::Podman,
                None,
                None,
            )
            .await
            .unwrap();

        let engine = ZeroVectorContextEngine::new(
            store.clone(),
            tmp.path().join("mirrors"),
            tmp.path().join("worktrees"),
            &[agent_cfg],
        );

        // 1. Initial mirror clone + Tree-sitter repomap + FTS5 indexing
        let snap1 = engine
            .refresh_repo("core-maintainer", &repo_cfg)
            .await
            .unwrap()
            .expect("first refresh must index HEAD");
        assert!(snap1.repomap_text.contains("pub struct SandboxGuard"));

        // Unchanged HEAD returns Ok(None)
        assert!(
            engine
                .refresh_repo("core-maintainer", &repo_cfg)
                .await
                .unwrap()
                .is_none()
        );

        assert_eq!(
            engine.current_repomap("core-maintainer").await.unwrap(),
            snap1.repomap_text
        );

        // 2. FTS5 search over indexed docs_globs
        let hits = engine
            .search_docs("core-maintainer", Some("demo-repo"), "Linux host boundary", 5)
            .await
            .unwrap();
        assert!(!hits.is_empty());
        assert_eq!(hits[0].path_or_topic, "docs/SECURITY.md");

        // 3. Ephemeral readonly detached worktree checkout & cleanup
        let (wt_path, wt_sha) = engine
            .checkout_readonly_worktree("demo-repo", "run-01")
            .await
            .unwrap();
        assert_eq!(wt_sha, snap1.indexed_head_sha);
        assert!(wt_path.join("src/lib.rs").is_file());

        engine
            .cleanup_readonly_worktree("demo-repo", &wt_path)
            .await
            .unwrap();
        assert!(!wt_path.exists());

        // 4. Persistent primary workspace initialization & fast-forward update after new commit
        let primary_ws = tmp.path().join("primary-workspace");
        let ws_sha1 = engine
            .ensure_primary_workspace("core-maintainer", &primary_ws)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ws_sha1, snap1.indexed_head_sha);

        // Push a new commit to upstream origin_dir and verify refresh_repo + ensure_primary_workspace pick it up
        std::fs::write(
            origin_dir.join("src/lib.rs"),
            "pub struct SandboxGuard;\npub struct NewMicrovmPolicy;\n",
        )
        .unwrap();
        run_git_sync(&origin_dir, &["add", "."]);
        run_git_sync(&origin_dir, &["commit", "-m", "add microvm policy"]);

        let snap2 = engine
            .refresh_repo("core-maintainer", &repo_cfg)
            .await
            .unwrap()
            .expect("new commit must re-index");
        assert_ne!(snap2.indexed_head_sha, snap1.indexed_head_sha);
        assert!(snap2.repomap_text.contains("pub struct NewMicrovmPolicy"));

        let ws_sha2 = engine
            .ensure_primary_workspace("core-maintainer", &primary_ws)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ws_sha2, snap2.indexed_head_sha);
    }
}
