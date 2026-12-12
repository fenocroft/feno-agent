use crate::client::{ControlClient, encode_uri_component};
use anyhow::Result;
use clap::Subcommand;
use feno_protocol::{expand_path, memory::MemoryEntry};
use http::Method;
use serde_json::{Value, json};

#[derive(Debug, Clone, Subcommand)]
pub enum SkillCommands {
    /// List discovered skills and their sandbox paths.
    Ls {
        #[arg(long)]
        agent: Option<String>,
    },
    /// Show a skill's instructions and bundled files.
    Inspect {
        name: String,
        #[arg(long)]
        agent: Option<String>,
    },
    /// Install a skill directory or HTTPS git repository without running its scripts.
    Install { path_or_git_url: String },
}

impl SkillCommands {
    pub async fn execute(&self, client: &ControlClient) -> Result<Value> {
        match self {
            Self::Ls { agent } => get_skills(client, "/v1/skills".into(), agent.as_deref()).await,
            Self::Inspect { name, agent } => {
                let path = format!("/v1/skills/{}", encode_uri_component(name));
                get_skills(client, path, agent.as_deref()).await
            }
            Self::Install { path_or_git_url } => {
                let source = if path_or_git_url.contains("://") {
                    path_or_git_url.clone()
                } else {
                    std::path::absolute(expand_path(path_or_git_url))?
                        .display()
                        .to_string()
                };
                client
                    .request_json(
                        Method::POST,
                        "/v1/skills/install",
                        Some(&json!({"source":source})),
                    )
                    .await
            }
        }
    }
}

async fn get_skills(
    client: &ControlClient,
    mut path: String,
    agent: Option<&str>,
) -> Result<Value> {
    if let Some(agent) = agent {
        path.push_str("?agent=");
        path.push_str(&encode_uri_component(agent));
    }
    client.request_json::<(), _>(Method::GET, &path, None).await
}

#[derive(Debug, Clone, Subcommand)]
pub enum MemoryCommands {
    /// List active memory or entries awaiting review.
    Ls {
        /// Filter by global, agent:<id>, or repo:<id>.
        #[arg(long)]
        scope: Option<String>,
        #[arg(long, conflicts_with = "quarantined")]
        pinned: bool,
        #[arg(long)]
        quarantined: bool,
    },
    /// Search trusted active memory by keyword.
    Search { query: String },
    /// Include a memory entry in future runs' core prompt.
    Pin { id: String },
    /// Remove a fact from future runs' core prompt.
    Unpin { id: String },
    /// Promote a quarantined fact into trusted archival memory.
    Approve { id: String },
    /// Reject a quarantined fact.
    Reject { id: String },
    /// Show all versions of a topic, including supersession links.
    History { scope: String, topic: String },
}

impl MemoryCommands {
    pub async fn execute(&self, client: &ControlClient) -> Result<Value> {
        let path = match self {
            Self::Ls {
                scope,
                pinned,
                quarantined,
            } => {
                let mut path = format!("/v1/memory?pinned={pinned}&quarantined={quarantined}");
                if let Some(scope) = scope {
                    path.push_str("&scope=");
                    path.push_str(&encode_uri_component(scope));
                }
                path
            }
            Self::Search { query } => {
                format!("/v1/memory/search?query={}", encode_uri_component(query))
            }
            Self::History { scope, topic } => format!(
                "/v1/memory/history?scope={}&topic={}",
                encode_uri_component(scope),
                encode_uri_component(topic),
            ),
            Self::Pin { id } => return review(client, id, "pin").await,
            Self::Unpin { id } => return review(client, id, "unpin").await,
            Self::Approve { id } => return review(client, id, "approve").await,
            Self::Reject { id } => return review(client, id, "reject").await,
        };
        client.request_json::<(), _>(Method::GET, &path, None).await
    }
}

async fn review(client: &ControlClient, id: &str, action: &str) -> Result<Value> {
    let path = format!("/v1/memory/{}/{action}", encode_uri_component(id));
    client
        .request_json::<(), _>(Method::POST, &path, None)
        .await
}

pub fn format_skills(value: &Value) -> String {
    if let Some(skills) = value.as_array() {
        if skills.is_empty() {
            return "No skills found.\n".into();
        }
        return skills
            .iter()
            .map(|skill| {
                format!(
                    "{} [{}] {}\n  {}\n",
                    skill["manifest"]["name"].as_str().unwrap_or_default(),
                    skill["origin"].as_str().unwrap_or_default(),
                    skill["manifest"]["description"]
                        .as_str()
                        .unwrap_or_default(),
                    skill["sandbox_path"].as_str().unwrap_or_default(),
                )
            })
            .collect();
    }
    if let Some(path) = value["path"].as_str() {
        return format!("Installed skill: {path}\n");
    }
    format!("{value:#}\n")
}

pub fn format_memory(value: &Value) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    let entries = value
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_else(|| std::slice::from_ref(value));
    for entry in entries {
        let Ok(entry) = serde_json::from_value::<MemoryEntry>(entry.clone()) else {
            return format!("{value:#}\n");
        };
        let (scope, id) = entry.scope.parts();
        let pin = if entry.pinned { ", pinned" } else { "" };
        let lifecycle = if entry.archived {
            ", archived"
        } else if entry.superseded_by_id.is_some() {
            ", superseded"
        } else {
            ""
        };
        let _ = writeln!(
            out,
            "{} {scope}:{id} {} [{:?}{pin}{lifecycle}]\n  {}",
            entry.id,
            terminal_text(&entry.topic),
            entry.trust_level,
            terminal_text(&entry.body)
        );
        if let Some(previous) = entry.supersedes_id {
            let _ = writeln!(out, "  Supersedes {previous}");
        }
    }
    if out.is_empty() {
        "No memory entries found.\n".into()
    } else {
        out
    }
}

fn terminal_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if ch.is_control() && !matches!(ch, '\n' | '\t') {
            out.extend(ch.escape_default());
        } else {
            out.push(ch);
        }
    }
    out
}
