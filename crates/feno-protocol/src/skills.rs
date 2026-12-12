use crate::RunMode;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillManifest {
    pub name: String,
    pub description: String,
    #[serde(default = "all_modes")]
    pub allowed_modes: Vec<RunMode>,
    #[serde(default)]
    pub required_tools: Vec<String>,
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
