use crate::{cli::write_output, client::ControlClient};
use anyhow::Result;
use clap::Args;
use feno_protocol::ui_api::{
    DaemonConfigResponse, DiscoveredModelDto, ListDiscoveredModelsResponse,
    ModelProfileAvailability, ProviderModelsDiscoveryDto,
};
use serde::Serialize;
use std::{collections::BTreeMap, io::Write};

#[derive(Debug, Clone, Args)]
pub struct ModelsArgs {
    /// Filter discovery and profile listings to a single configured provider ID.
    #[arg(long)]
    pub provider: Option<String>,

    /// Force a live refresh from provider endpoints instead of using the daemon's TTL cache.
    #[arg(long)]
    pub refresh: bool,

    /// Show only live discovered models from providers (omit the configured profiles table).
    #[arg(long)]
    pub available_only: bool,
}

#[derive(Debug, Clone, Serialize)]
struct ModelsCommandOutput {
    profiles: Vec<ProfileReportRow>,
    providers: Vec<ProviderModelsDiscoveryDto>,
}

#[derive(Debug, Clone, Serialize)]
struct ProfileReportRow {
    id: String,
    provider: String,
    model: String,
    max_context_tokens: i64,
    max_output_tokens: u32,
    availability: ModelProfileAvailability,
    used_by: Vec<String>,
}

pub async fn run<W>(
    client: &ControlClient,
    args: &ModelsArgs,
    json_mode: bool,
    out: &mut W,
) -> Result<()>
where
    W: Write + Send + ?Sized,
{
    let config = client.get_config().await?;
    let discovery: ListDiscoveredModelsResponse = match args
        .provider
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(provider_id) => {
            let single = client
                .discover_provider_models(provider_id, args.refresh)
                .await?;
            let availability = compute_availability_for_single(&config, &single);
            ListDiscoveredModelsResponse {
                providers: vec![single],
                profile_availability: availability,
            }
        }
        None => client.discover_models(args.refresh).await?,
    };

    let filter_provider = args
        .provider
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let profiles: Vec<ProfileReportRow> = config
        .models
        .iter()
        .filter(|m| filter_provider.is_none_or(|p| m.provider == p))
        .map(|m| {
            let availability = discovery
                .profile_availability
                .get(&m.id)
                .copied()
                .unwrap_or(ModelProfileAvailability::Unknown);
            let used_by = collect_agent_usages(&config, &m.id);
            ProfileReportRow {
                id: m.id.clone(),
                provider: m.provider.clone(),
                model: m.model.clone(),
                max_context_tokens: m.max_context_tokens,
                max_output_tokens: m.max_output_tokens,
                availability,
                used_by,
            }
        })
        .collect();

    let payload = ModelsCommandOutput {
        profiles,
        providers: discovery.providers,
    };

    let available_only = args.available_only;
    write_output(out, json_mode, &payload, |data| {
        format_models_output(data, available_only)
    })
}

fn compute_availability_for_single(
    config: &DaemonConfigResponse,
    provider: &ProviderModelsDiscoveryDto,
) -> BTreeMap<String, ModelProfileAvailability> {
    let mut map = BTreeMap::new();
    for m in &config.models {
        if m.provider != provider.provider_id {
            continue;
        }
        let status = if !provider.reachable || provider.models.is_empty() {
            ModelProfileAvailability::Unknown
        } else if (provider.protocol == "acp" && m.model.trim() == "default")
            || provider.models.iter().any(|dm| dm.id == m.model.trim())
        {
            ModelProfileAvailability::Available
        } else {
            ModelProfileAvailability::Unavailable
        };
        map.insert(m.id.clone(), status);
    }
    map
}

fn collect_agent_usages(config: &DaemonConfigResponse, profile_id: &str) -> Vec<String> {
    let mut usages = Vec::new();
    for agent in &config.agents {
        let mut roles = Vec::new();
        if agent.worker_model == profile_id {
            roles.push("worker");
        }
        if agent.gate_model == profile_id {
            roles.push("gate");
        }
        if agent.compactor_model.as_deref() == Some(profile_id) {
            roles.push("compactor");
        }
        if agent.escalation_model.as_deref() == Some(profile_id) {
            roles.push("escalation");
        }
        if !roles.is_empty() {
            usages.push(format!("{} ({})", agent.id, roles.join(",")));
        }
    }
    usages
}

fn format_models_output(data: &ModelsCommandOutput, available_only: bool) -> String {
    let mut out = String::new();

    if !available_only {
        out.push_str("Configured model profiles:\n");
        if data.profiles.is_empty() {
            out.push_str("  (none configured)\n");
        } else {
            out.push_str(&format!(
                "  {:<18} {:<14} {:<30} {:<10} {:<15} {}\n",
                "PROFILE", "PROVIDER", "MODEL", "CONTEXT", "STATUS", "USED BY"
            ));
            for p in &data.profiles {
                let status = match p.availability {
                    ModelProfileAvailability::Available => "available",
                    ModelProfileAvailability::Unavailable => "not advertised",
                    ModelProfileAvailability::Unknown => "unverified",
                };
                let used = if p.used_by.is_empty() {
                    "-".to_string()
                } else {
                    p.used_by.join(", ")
                };
                out.push_str(&format!(
                    "  {:<18} {:<14} {:<30} {:<10} {:<15} {}\n",
                    p.id,
                    p.provider,
                    p.model,
                    format_tokens(p.max_context_tokens),
                    status,
                    used
                ));
            }
        }
        out.push('\n');
    }

    out.push_str("Available models by provider:\n");
    if data.providers.is_empty() {
        out.push_str("  (no providers configured)\n");
        return out;
    }

    for prov in &data.providers {
        let state = if prov.reachable {
            format!(
                "{} model(s), {}ms{}",
                prov.models.len(),
                prov.latency_ms,
                if prov.cached { ", cached" } else { "" }
            )
        } else {
            format!(
                "unreachable ({})",
                prov.error.as_deref().unwrap_or("connection failed")
            )
        };
        out.push_str(&format!(
            "\n  {} [{}] — {}\n",
            prov.provider_id, prov.protocol, state
        ));
        if prov.models.is_empty() {
            if prov.reachable {
                out.push_str("    (provider did not advertise a model list)\n");
            }
            continue;
        }
        for model in &prov.models {
            let matching_profiles: Vec<&str> = data
                .profiles
                .iter()
                .filter(|p| p.provider == prov.provider_id && p.model == model.id)
                .map(|p| p.id.as_str())
                .collect();
            out.push_str(&format!(
                "    {}\n",
                format_discovered_model_line(model, &matching_profiles)
            ));
        }
    }
    out
}

fn format_discovered_model_line(model: &DiscoveredModelDto, profiles: &[&str]) -> String {
    let mut extras = Vec::new();
    if let Some(ref name) = model.display_name {
        extras.push(name.clone());
    }
    if let Some(ctx) = model.context_window {
        extras.push(format!("{} ctx", format_tokens(ctx)));
    }
    if let Some(out_tok) = model.max_output_tokens {
        extras.push(format!("{} out", format_tokens(i64::from(out_tok))));
    }
    if let Some(ref owner) = model.owned_by {
        extras.push(owner.clone());
    }
    if model.is_default {
        extras.push("default".to_string());
    }
    if !profiles.is_empty() {
        extras.push(format!("profile: {}", profiles.join(", ")));
    }
    if extras.is_empty() {
        model.id.clone()
    } else {
        format!("{}  ({})", model.id, extras.join(" · "))
    }
}

fn format_tokens(tokens: i64) -> String {
    if tokens >= 1_000_000 {
        format!("{:.1}M", tokens as f64 / 1_000_000.0)
    } else if tokens >= 1_000 {
        format!("{}k", tokens / 1_000)
    } else {
        tokens.to_string()
    }
}
