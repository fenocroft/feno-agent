use serde::{Deserialize, Serialize};
use std::str::FromStr;
use ts_rs::TS;

#[async_trait::async_trait]
pub trait MemoryIndex: Send + Sync {
    async fn snapshot_core_memory(
        &self,
        agent_id: &str,
        repos: &[String],
        max_bytes: usize,
    ) -> anyhow::Result<String>;
    async fn search_facts(
        &self,
        agent_id: &str,
        repos: &[String],
        query: &str,
        limit: usize,
    ) -> anyhow::Result<Vec<MemoryEntry>>;
    async fn search_episodes(
        &self,
        agent_id: &str,
        query: &str,
        limit: usize,
    ) -> anyhow::Result<Vec<EpisodeHit>>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum MemoryScope {
    Global,
    Agent(String),
    Repo(String),
}

impl MemoryScope {
    pub fn parts(&self) -> (&'static str, &str) {
        match self {
            Self::Global => ("global", "*"),
            Self::Agent(id) => ("agent", id),
            Self::Repo(id) => ("repo", id),
        }
    }
}

impl FromStr for MemoryScope {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.split_once(':') {
            Some(("agent", id)) if !id.is_empty() => Ok(Self::Agent(id.into())),
            Some(("repo", id)) if !id.is_empty() => Ok(Self::Repo(id.into())),
            _ if value == "global" => Ok(Self::Global),
            _ => Err("expected global, agent:<id>, or repo:<id>"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum MemoryCategory {
    Preference,
    Architecture,
    Gotcha,
    Runbook,
    Decision,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum TrustLevel {
    Trusted,
    Quarantined,
    Rejected,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct MemoryEntry {
    pub id: String,
    pub scope: MemoryScope,
    pub category: MemoryCategory,
    pub topic: String,
    pub body: String,
    pub pinned: bool,
    pub archived: bool,
    pub trust_level: TrustLevel,
    pub source_run_id: Option<String>,
    pub supersedes_id: Option<String>,
    pub superseded_by_id: Option<String>,
    #[ts(type = "number")]
    pub hit_count: i64,
    #[ts(type = "number")]
    pub last_verified_at: i64,
    #[ts(type = "number")]
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryWrite {
    pub scope: MemoryScope,
    pub category: MemoryCategory,
    pub topic: String,
    pub body: String,
    #[serde(default)]
    pub pinned: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpisodeHit {
    pub run_id: String,
    pub kind: String,
    pub body: String,
    pub untrusted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryConfig {
    #[serde(default = "default_core_memory_bytes")]
    pub max_core_memory_bytes: usize,
    #[serde(default = "default_true")]
    pub consolidate_after_mutating_runs: bool,
}

pub const fn default_core_memory_bytes() -> usize {
    8192
}

pub const fn default_true() -> bool {
    true
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            max_core_memory_bytes: default_core_memory_bytes(),
            consolidate_after_mutating_runs: true,
        }
    }
}
