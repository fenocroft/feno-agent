//! Local CLI for the curated MCP plugin catalog.

mod config;
mod index;
mod install;

use crate::cli::write_output;
use anyhow::{Context, Result};
use clap::Subcommand;
use feno_protocol::{
    FenoConfig,
    catalog::{CatalogIndex, CatalogPlugin},
    expand_path,
    paths::PlatformPaths,
};
use install::{Delivery, EnableMethod, InstallMethod};
use serde::Serialize;
use serde_json::json;
use std::{collections::BTreeMap, io::Write, path::Path};

#[derive(Debug, Clone, Subcommand)]
pub enum PluginCommands {
    /// Refresh the curated catalog cache.
    Sync,
    /// Search the curated MCP plugin catalog.
    Search {
        query: Option<String>,
        #[arg(long, value_parser = ["chat", "events", "tools"])]
        role: Option<String>,
        #[arg(long, value_parser = ["official", "verified", "community"])]
        tier: Option<String>,
    },
    /// Show plugin capabilities, configuration, and environment requirements.
    Info {
        id: String,
        /// Preview a specific delivery method.
        #[arg(long, value_enum, default_value = "auto")]
        method: EnableMethod,
    },
    /// Install a plugin using its catalog distribution.
    Install {
        id: String,
        #[arg(long, value_enum, default_value = "auto")]
        method: InstallMethod,
    },
    /// Attach a plugin to one agent and merge the curated policy preset.
    Enable {
        id: String,
        #[arg(long)]
        agent: String,
        /// Use the native binary by default, or select a delivery method explicitly.
        #[arg(long, value_enum, default_value = "auto")]
        method: EnableMethod,
    },
    /// Detach a plugin's MCP tools from one agent.
    Disable {
        id: String,
        #[arg(long)]
        agent: String,
    },
    /// List installed plugins and agent attachments.
    Ls,
}

pub(crate) async fn run(
    action: &PluginCommands,
    config_path: Option<&Path>,
    json_mode: bool,
    out: &mut (impl Write + Send + ?Sized),
) -> Result<()> {
    let paths = PlatformPaths::discover();
    let config_path = config_path
        .map(|path| expand_path(&path.to_string_lossy()))
        .unwrap_or_else(|| paths.config_file());
    let bin_dir = std::path::absolute(paths.data_dir.join("plugins/bin"))?;

    // Detachment also works for manually configured plugins and offline.
    if let PluginCommands::Disable { id, agent } = action {
        let (removed, _) = config::edit(&config_path, |doc, _| config::disable(doc, id, agent))?;
        write_output(
            out,
            json_mode,
            &json!({"id": id, "agent": agent, "removed": removed}),
            |_| {
                if removed {
                    format!("Detached {id} from {agent}. Restart fenod to apply the change.\n")
                } else {
                    format!("{id} is not attached to {agent}.\n")
                }
            },
        )?;
        out.flush()?;
        return Ok(());
    }

    let loaded = index::load(matches!(action, PluginCommands::Sync)).await?;
    let catalog = &loaded.index;
    match action {
        PluginCommands::Sync => {
            let count = catalog.plugins.len();
            write_output(
                out,
                json_mode,
                &json!({
                    "source": loaded.source,
                    "generated_at": catalog.generated_at,
                    "plugin_count": count,
                    "refresh_error": loaded.refresh_error,
                }),
                |_| {
                    let mut message =
                        format!("Catalog: {count} plugin(s) from {}.\n", loaded.source);
                    if let Some(error) = &loaded.refresh_error {
                        message.push_str(&format!("Refresh: {error}\n"));
                    }
                    message
                },
            )?;
        }
        PluginCommands::Search { query, role, tier } => {
            let query = query.as_ref().map(|query| query.to_lowercase());
            let mut rows = Vec::new();
            for plugin in &catalog.plugins {
                if role.as_ref().is_some_and(|role| {
                    !plugin.capabilities.roles.iter().any(|r| r.as_str() == role)
                }) || tier
                    .as_ref()
                    .is_some_and(|tier| plugin.tier.as_str() != tier)
                    || query
                        .as_ref()
                        .is_some_and(|query| !matches_query(plugin, query))
                {
                    continue;
                }
                let available = install::availability(plugin, &bin_dir).await;
                rows.push(SearchRow {
                    id: &plugin.id,
                    tier: plugin.tier.as_str(),
                    roles: plugin
                        .capabilities
                        .roles
                        .iter()
                        .map(|role| role.as_str())
                        .collect(),
                    tools: plugin.capabilities.tool_count,
                    tokens: plugin.capabilities.estimated_schema_tokens,
                    install_status: available.status(plugin),
                    installed_methods: available.installed_methods(),
                    summary: &plugin.description,
                });
            }
            rows.sort_by_key(|row| row.id);
            write_output(out, json_mode, &rows, |rows| format_search(rows))?;
        }
        PluginCommands::Info { id, method } => {
            let plugin = index::find(catalog, id)?;
            let available = install::availability(plugin, &bin_dir).await;
            let status = available.status(plugin);
            let installed_methods = available.installed_methods();
            let current = config::read(&config_path);
            let configured = current
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .and_then(|config| config.mcp_plugins.get(id))
                .map(|config| config::configured_delivery(Some(plugin), config, &bin_dir));
            let selected = match configured {
                Some(delivery) if *method == EnableMethod::Auto && delivery != Delivery::Custom => {
                    Ok(delivery)
                }
                _ => available.select(plugin, *method),
            };
            let required_host_env = plugin
                .config_template
                .required_host_env
                .values()
                .chain(&plugin.config_template.bearer_token_env)
                .collect::<std::collections::BTreeSet<_>>();
            let preview_method = selected.as_ref().ok().map(|delivery| delivery.label());
            let snippet = selected
                .and_then(|delivery| config::preview(plugin, &bin_dir, &available, delivery));
            let detail = serde_json::to_string_pretty(plugin)?;
            write_output(
                out,
                json_mode,
                &json!({
                    "plugin": plugin,
                    "install_status": status,
                    "installed_methods": installed_methods,
                    "configured_method": configured.map(Delivery::label),
                    "config_error": current.as_ref().err().map(|err| format!("{err:#}")),
                    "preview_method": preview_method,
                    "required_host_env": required_host_env,
                    "toml": snippet.as_ref().ok(),
                    "toml_unavailable": snippet.as_ref().err().map(|err| format!("{err:#}")),
                }),
                |_| {
                    let env = required_host_env
                        .into_iter()
                        .map(String::as_str)
                        .collect::<Vec<_>>()
                        .join(", ");
                    let rendered = match snippet {
                        Ok(toml) => format!(
                            "Enablement TOML for {} delivery:\n{toml}",
                            preview_method.unwrap_or_default()
                        ),
                        Err(err) => format!("Enablement TOML unavailable: {err:#}\n"),
                    };
                    let configured = if let Err(err) = current {
                        format!("Configuration unavailable: {err:#}")
                    } else {
                        format!(
                            "Configured method: {}",
                            configured.map(Delivery::label).unwrap_or("none")
                        )
                    };
                    format!(
                        "{detail}\n\nInstall status: {}\n{configured}\nRequired host environment: {}\n\n{rendered}",
                        format_status(status, &installed_methods),
                        if env.is_empty() { "(none)" } else { &env }
                    )
                },
            )?;
        }
        PluginCommands::Install { id, method } => {
            let plugin = index::find(catalog, id)?;
            let message = install::install(plugin, *method, &bin_dir).await?;
            write_output(
                out,
                json_mode,
                &json!({"id": id, "message": message}),
                |_| format!("{message}\n"),
            )?;
        }
        PluginCommands::Enable { id, agent, method } => {
            let plugin = index::find(catalog, id)?;
            let available = install::availability(plugin, &bin_dir).await;
            let (delivery, updated) = config::edit(&config_path, |doc, current| {
                config::enable(
                    doc,
                    current.mcp_plugins.get(id),
                    plugin,
                    agent,
                    &bin_dir,
                    &available,
                    *method,
                )
            })?;
            let missing = config::missing_env(
                updated
                    .mcp_plugins
                    .get(id)
                    .context("missing edited plugin definition")?,
            );
            write_output(
                out,
                json_mode,
                &json!({"id": id, "agent": agent, "method": delivery.label(), "missing_host_env": missing}),
                |_| {
                    let mut message = format!(
                        "Enabled {id} for {agent} ({}). Restart fenod to apply the change.\n",
                        delivery.label()
                    );
                    if !missing.is_empty() {
                        message.push_str(
                            "Set these variables for fenod in ~/.config/environment.d/feno.conf:\n",
                        );
                        for key in missing {
                            message.push_str(&format!("  [ ] {key}\n"));
                        }
                    }
                    message
                },
            )?;
        }
        PluginCommands::Ls => {
            let config = config::read(&config_path)?;
            let rows = list(catalog, config.as_ref(), &bin_dir).await;
            write_output(out, json_mode, &rows, |rows| {
                let mut table = format!(
                    "{:<24} {:<32} {:<12} {}\n",
                    "ID", "INSTALL STATUS", "CONFIGURED", "ENABLED AGENTS"
                );
                for row in rows {
                    let agents = if row.enabled_agents.is_empty() {
                        "-".into()
                    } else {
                        row.enabled_agents.join(", ")
                    };
                    table.push_str(&format!(
                        "{:<24} {:<32} {:<12} {}\n",
                        row.id,
                        format_status(row.install_status, &row.installed_methods),
                        row.configured_method.unwrap_or("-"),
                        agents
                    ));
                }
                table
            })?;
        }
        PluginCommands::Disable { .. } => unreachable!("handled before catalog lookup"),
    }
    out.flush()?;
    Ok(())
}

#[derive(Serialize)]
struct SearchRow<'a> {
    id: &'a str,
    tier: &'static str,
    roles: Vec<&'static str>,
    tools: Option<u32>,
    tokens: Option<u32>,
    install_status: &'static str,
    installed_methods: Vec<&'static str>,
    summary: &'a str,
}

fn matches_query(plugin: &CatalogPlugin, query: &str) -> bool {
    [&plugin.id, &plugin.name, &plugin.description]
        .into_iter()
        .chain(&plugin.categories)
        .chain(&plugin.repo_slug)
        .any(|text| text.to_lowercase().contains(query))
}

fn format_search(rows: &[SearchRow<'_>]) -> String {
    let mut table = format!(
        "{:<32} {:<10} {:<18} {:<15} {:<32} {}\n",
        "ID", "TIER", "ROLES", "TOOLS / TOKENS", "INSTALL STATUS", "SUMMARY"
    );
    for row in rows {
        let tools = row
            .tools
            .map_or_else(|| "-".to_owned(), |value| value.to_string());
        let tokens = row
            .tokens
            .map_or_else(|| "-".to_owned(), |value| value.to_string());
        let summary: String = row
            .summary
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        table.push_str(&format!(
            "{:<32} {:<10} {:<18} {:<15} {:<32} {summary}\n",
            row.id,
            row.tier,
            row.roles.join(","),
            format!("{tools} / {tokens}"),
            format_status(row.install_status, &row.installed_methods)
        ));
    }
    table
}

fn format_status(status: &str, methods: &[&str]) -> String {
    if methods.is_empty() {
        status.to_owned()
    } else {
        format!("{status} ({})", methods.join(", "))
    }
}

#[derive(Serialize)]
struct ListRow<'a> {
    id: &'a str,
    install_status: &'static str,
    installed_methods: Vec<&'static str>,
    configured_method: Option<&'static str>,
    enabled_agents: Vec<&'a str>,
}

async fn list<'a>(
    catalog: &'a CatalogIndex,
    config: Option<&'a FenoConfig>,
    bin_dir: &Path,
) -> Vec<ListRow<'a>> {
    let mut configured = BTreeMap::<&str, _>::new();
    if let Some(config) = config {
        for (id, definition) in &config.mcp_plugins {
            let agents = config
                .agents
                .iter()
                .filter(|agent| agent.mcp.iter().any(|att| &att.plugin == id))
                .map(|agent| agent.id.as_str())
                .collect();
            configured.insert(id, (agents, definition));
        }
    }
    let mut rows = Vec::new();
    for plugin in &catalog.plugins {
        let available = install::availability(plugin, bin_dir).await;
        let status = available.status(plugin);
        let definition = configured.remove(plugin.id.as_str());
        if status == "installed" || definition.is_some() {
            let (enabled_agents, configured_method) = match definition {
                Some((agents, config)) => (
                    agents,
                    Some(config::configured_delivery(Some(plugin), config, bin_dir).label()),
                ),
                None => (Vec::new(), None),
            };
            rows.push(ListRow {
                id: &plugin.id,
                install_status: status,
                installed_methods: available.installed_methods(),
                configured_method,
                enabled_agents,
            });
        }
    }
    rows.extend(
        configured
            .into_iter()
            .map(|(id, (enabled_agents, definition))| ListRow {
                id,
                install_status: "configured",
                installed_methods: Vec::new(),
                configured_method: Some(
                    config::configured_delivery(None, definition, bin_dir).label(),
                ),
                enabled_agents,
            }),
    );
    rows.sort_by_key(|row| row.id);
    rows
}
