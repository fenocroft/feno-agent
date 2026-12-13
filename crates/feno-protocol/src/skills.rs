use crate::{RunMode, catalog::CatalogTier};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use ts_rs::TS;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum SkillOrigin {
    System,
    User,
    Repo,
}

impl SkillOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::User => "user",
            Self::Repo => "repo",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum SkillCategory {
    Debugging,
    Review,
    Refactoring,
    Ops,
    Release,
}

impl SkillCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Debugging => "debugging",
            Self::Review => "review",
            Self::Refactoring => "refactoring",
            Self::Ops => "ops",
            Self::Release => "release",
        }
    }
}

pub fn is_valid_skill_slug(name: &str) -> bool {
    (2..=49).contains(&name.len())
        && (name.as_bytes()[0].is_ascii_lowercase() || name.as_bytes()[0].is_ascii_digit())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct SkillManifest {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub category: Option<String>,
    pub description: String,
    #[serde(default = "all_modes")]
    pub allowed_modes: Vec<RunMode>,
    #[serde(default)]
    pub required_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub recommended_plugins: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub author: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub license: Option<String>,
}

fn all_modes() -> Vec<RunMode> {
    vec![RunMode::Readonly, RunMode::Mutating]
}

pub fn default_skills() -> Vec<String> {
    vec!["*".into()]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillProposal {
    pub name: String,
    pub description: String,
    pub skill_markdown: String,
    #[serde(default)]
    pub scripts: BTreeMap<String, String>,
    #[serde(default)]
    pub references: BTreeMap<String, String>,
}

/// Wire types for `https://fenocroft.dev/skills/v1/index.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillsCatalogIndex {
    pub schema_version: u32,
    pub generated_at: String,
    pub skills: Vec<CatalogSkill>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct CatalogSkill {
    pub name: String,
    pub tier: CatalogTier,
    pub version: String,
    pub category: SkillCategory,
    pub description: String,
    #[serde(default = "all_modes")]
    pub allowed_modes: Vec<RunMode>,
    #[serde(default)]
    pub required_tools: Vec<String>,
    #[serde(default)]
    pub recommended_plugins: Vec<String>,
    #[serde(default)]
    pub stage1_tokens: u32,
    #[serde(default)]
    pub stage2_tokens: u32,
    #[serde(default)]
    pub scripts: Vec<String>,
    #[serde(default)]
    pub references: Vec<String>,
    pub archive_url: String,
    pub sha256: String,
}
