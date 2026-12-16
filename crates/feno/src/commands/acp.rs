use crate::{cli::write_output, client::ControlClient};
use anyhow::Result;
use clap::{Subcommand, ValueEnum};
use feno_protocol::ui_api::{
    AcpInstallMethod, InstallAcpAgentRequest, InstallAcpAgentResponse, ListAcpRegistryResponse,
};
use std::io::Write;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum CliAcpInstallMethod {
    Auto,
    Binary,
    Npx,
    Uvx,
}

impl From<CliAcpInstallMethod> for AcpInstallMethod {
    fn from(value: CliAcpInstallMethod) -> Self {
        match value {
            CliAcpInstallMethod::Auto => Self::Auto,
            CliAcpInstallMethod::Binary => Self::Binary,
            CliAcpInstallMethod::Npx => Self::Npx,
            CliAcpInstallMethod::Uvx => Self::Uvx,
        }
    }
}

#[derive(Debug, Clone, Subcommand)]
pub enum AcpCommands {
    /// Browse or search agents published in the official ACP Registry (`GET /v1/acp/registry`).
    #[command(visible_alias = "ls")]
    Catalog {
        /// Optional substring filter across agent ID, name, and description.
        query: Option<String>,
        /// Force a fresh fetch from the official ACP Registry instead of using the local cache.
        #[arg(long)]
        refresh: bool,
    },

    /// Download and install an ACP adapter into FenoCroft's managed directory (`POST /v1/acp/registry/{id}/install`).
    Install {
        /// Agent ID from the official ACP Registry (e.g. `claude-acp`, `codex-acp`, `opencode`, `gemini`).
        id: String,
        /// Preferred installation method (`auto`, `binary`, `npx`, `uvx`).
        #[arg(long, value_enum, default_value = "auto")]
        method: CliAcpInstallMethod,
    },
}

pub async fn run<W>(
    client: &ControlClient,
    action: &AcpCommands,
    json_mode: bool,
    out: &mut W,
) -> Result<()>
where
    W: Write + Send + ?Sized,
{
    match action {
        AcpCommands::Catalog { query, refresh } => {
            let mut resp = client.list_acp_registry(*refresh).await?;
            if let Some(q) = query.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                let needle = q.to_lowercase();
                resp.agents.retain(|a| {
                    a.id.to_lowercase().contains(&needle)
                        || a.name.to_lowercase().contains(&needle)
                        || a.description.to_lowercase().contains(&needle)
                });
            }
            write_output(out, json_mode, &resp, format_catalog)?;
        }
        AcpCommands::Install { id, method } => {
            let req = InstallAcpAgentRequest {
                method: Some((*method).into()),
            };
            let resp = client.install_acp_agent(id, &req).await?;
            write_output(out, json_mode, &resp, format_install)?;
        }
    }
    Ok(())
}

fn format_catalog(resp: &ListAcpRegistryResponse) -> String {
    let mut out = format!(
        "ACP Registry v{} ({}, {} agent{})\n",
        resp.version,
        resp.source,
        resp.agents.len(),
        if resp.agents.len() == 1 { "" } else { "s" }
    );
    if let Some(err) = &resp.refresh_error {
        out.push_str(&format!("Warning: refresh failed ({err}); showing cached catalog.\n"));
    }
    if resp.agents.is_empty() {
        out.push_str("No matching ACP agents found.\n");
        return out;
    }
    out.push_str(&format!(
        "\n{:<22} {:<12} {:<14} {:<16} {}\n",
        "ID", "VERSION", "STATUS", "METHODS", "DESCRIPTION"
    ));
    for agent in &resp.agents {
        let status = if agent.installed {
            "installed"
        } else if agent.on_path_command.is_some() {
            "on PATH"
        } else {
            "available"
        };
        let methods = if agent.supported_methods.is_empty() {
            "-".to_string()
        } else {
            agent.supported_methods.join(",")
        };
        let desc: String = agent.description.chars().take(60).collect();
        out.push_str(&format!(
            "{:<22} {:<12} {:<14} {:<16} {}\n",
            agent.id, agent.version, status, methods, desc
        ));
    }
    out.push_str("\nInstall an adapter with: feno acp install <id>\n");
    out
}

fn format_install(resp: &InstallAcpAgentResponse) -> String {
    let mut out = format!(
        "Installed ACP adapter {} ({}) v{} via {}\n",
        resp.name, resp.id, resp.version, resp.method
    );
    out.push_str(&format!("  Directory: {}\n", resp.install_dir));
    out.push_str(&format!("  Command:   {}\n", resp.command));
    if !resp.args.is_empty() {
        out.push_str(&format!("  Args:      {}\n", resp.args.join(" ")));
    }
    if let Some(key_env) = &resp.suggested_api_key_env {
        out.push_str(&format!(
            "  Suggested API key env (Zero-Secrets proxy): {key_env}\n"
        ));
    }
    out.push_str(
        "\nNext step: add this command to an ACP provider in fenod.toml or via the Settings -> Providers UI.\n",
    );
    out
}
