use crate::{DocSearchHit, store::StateStore};
use anyhow::{Context, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};

pub fn compile_docs_globset(docs_globs: &[String]) -> Result<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for pattern in docs_globs {
        let trimmed = pattern.trim();
        if trimmed.is_empty() {
            continue;
        }
        let glob = Glob::new(trimmed)
            .with_context(|| format!("invalid docs_glob pattern '{trimmed}'"))?;
        builder.add(glob);
    }
    builder.build().context("failed to compile docs_globs GlobSet")
}

pub async fn index_repo_docs(
    store: &StateStore,
    repo_id: &str,
    docs: &[(String, String)],
) -> Result<()> {
    store.replace_repo_fts_docs(repo_id, docs).await
}

pub async fn search_docs(
    store: &StateStore,
    agent_id: &str,
    repo_id: Option<&str>,
    query: &str,
    limit: usize,
) -> Result<Vec<DocSearchHit>> {
    store.search_fts(agent_id, repo_id, query, limit).await
}
