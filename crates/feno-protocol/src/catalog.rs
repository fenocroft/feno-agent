//! Wire types for the curated plugin catalog v1 index.

use crate::McpPluginTransportKind;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use ts_rs::TS;

#[derive(Debug, Deserialize, Serialize)]
pub struct CatalogIndex {
    pub schema_version: u32,
    pub generated_at: String,
    pub plugins: Vec<CatalogPlugin>,
}

#[derive(Debug, Deserialize, Serialize, TS)]
pub struct CatalogPlugin {
    pub id: String,
    pub name: String,
    pub tier: CatalogTier,
    pub repo_slug: Option<String>,
    pub homepage: Option<String>,
    pub version: Option<String>,
    pub license: Option<String>,
    pub description: String,
    #[serde(default)]
    pub categories: Vec<String>,
    pub capabilities: CatalogCapabilities,
    pub distribution: CatalogDistribution,
    pub config_template: CatalogConfigTemplate,
    pub policy_preset: CatalogPolicyPreset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum CatalogTier {
    Official,
    Verified,
    Community,
}

impl CatalogTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Official => "official",
            Self::Verified => "verified",
            Self::Community => "community",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum CatalogRole {
    Tools,
    FenoChat,
    McpEvents,
}

impl CatalogRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tools => "tools",
            Self::FenoChat => "chat",
            Self::McpEvents => "events",
        }
    }
}

#[derive(Debug, Deserialize, Serialize, TS)]
pub struct CatalogCapabilities {
    pub mcp_protocol: Option<String>,
    #[serde(default)]
    pub roles: Vec<CatalogRole>,
    pub chat_platform: Option<String>,
    #[serde(default)]
    pub supports_live_edits: bool,
    pub tool_count: Option<u32>,
    pub estimated_schema_tokens: Option<u32>,
    #[serde(default)]
    pub events: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum CatalogDistributionKind {
    NativeBinary,
    ContainerStdio,
    RemoteHttp,
}

#[derive(Debug, Deserialize, Serialize, TS)]
pub struct CatalogDistribution {
    pub kind: CatalogDistributionKind,
    #[serde(default)]
    pub pending_first_release: bool,
    pub binary_name: Option<String>,
    pub apt_package: Option<String>,
    pub rpm_package: Option<String>,
    #[serde(default)]
    pub archives: BTreeMap<String, CatalogArchive>,
    /// Digest-pinned image for container delivery, also permitted on native entries.
    pub oci_image: Option<String>,
    /// Repository advertised before an image is published. Never an install reference.
    pub oci_repository: Option<String>,
    pub url: Option<String>,
    /// Arguments appended after the OCI image reference, never Podman options.
    #[serde(default)]
    pub container_args: Vec<String>,
    #[serde(default)]
    pub host_runtime_warning: bool,
}

#[derive(Debug, Deserialize, Serialize, TS)]
pub struct CatalogArchive {
    pub url: String,
    pub sha256: String,
}

#[derive(Debug, Deserialize, Serialize, TS)]
pub struct CatalogConfigTemplate {
    pub transport: McpPluginTransportKind,
    pub url: Option<String>,
    pub bearer_token_env: Option<String>,
    #[serde(default)]
    pub extra_headers: BTreeMap<String, String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env_passthrough: Vec<String>,
    #[serde(default)]
    pub required_host_env: BTreeMap<String, String>,
    #[serde(default)]
    pub host_runtime_warning: bool,
}

#[derive(Debug, Deserialize, Serialize, TS)]
pub struct CatalogPolicyPreset {
    #[serde(default)]
    pub readonly_tools: Vec<String>,
    #[serde(default)]
    pub autonomous: Vec<String>,
    #[serde(default)]
    pub require_approval: Vec<String>,
    #[serde(default)]
    pub deny: Vec<String>,
}
