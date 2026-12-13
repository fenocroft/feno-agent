//! Wire types, parser, validator, and Phase-1 renderer for parameterized routine blueprints
//! (`playbook.md.tmpl`) and the curated playbooks catalog (`playbooks/v1/index.json`).

use crate::{
    ConcurrencyMode, RoutineSpec, RunMode, catalog::CatalogTier,
    routines::parse_routine_playbook_markdown, skills::is_valid_skill_slug,
};
use anyhow::{Context, Result, bail, ensure};
use chrono_tz::Tz;
use croner::Cron;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    str::FromStr,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlaybookCategory {
    Review,
    Triage,
    Quality,
    Ops,
    Release,
}

impl PlaybookCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Review => "review",
            Self::Triage => "triage",
            Self::Quality => "quality",
            Self::Ops => "ops",
            Self::Release => "release",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlueprintVarType {
    Enum,
    Identifier,
    RepoSlug,
    Cron,
    Timezone,
    Channel,
    String,
    #[serde(alias = "int")]
    Integer,
    #[serde(alias = "bool")]
    Boolean,
}

impl BlueprintVarType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Enum => "enum",
            Self::Identifier => "identifier",
            Self::RepoSlug => "repo_slug",
            Self::Cron => "cron",
            Self::Timezone => "timezone",
            Self::Channel => "channel",
            Self::String => "string",
            Self::Integer => "integer",
            Self::Boolean => "boolean",
        }
    }

    pub fn is_unquoted_toml_scalar(self) -> bool {
        matches!(self, Self::Integer | Self::Boolean)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlueprintVarSpec {
    #[serde(rename = "type")]
    pub var_type: BlueprintVarType,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<String>,
    #[serde(default)]
    pub required: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_scalar_string"
    )]
    pub default: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_scalar_string"
    )]
    pub example: Option<String>,
    #[serde(default)]
    pub description: String,
}

fn deserialize_opt_scalar_string<'de, D>(deserializer: D) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<serde_json::Value>::deserialize(deserializer)?;
    match opt {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(s)) => Ok(Some(s)),
        Some(serde_json::Value::Bool(b)) => Ok(Some(b.to_string())),
        Some(serde_json::Value::Number(n)) => Ok(Some(n.to_string())),
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected scalar string/number/bool, got {other}"
        ))),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlueprintComputedSpec {
    pub from: String,
    pub map: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlueprintHeader {
    pub slug: String,
    pub name: String,
    pub version: String,
    pub category: PlaybookCategory,
    pub description: String,
    #[serde(default)]
    pub required_plugins: Vec<String>,
    #[serde(default)]
    pub recommended_skills: Vec<String>,
    #[serde(default)]
    pub author: String,
    #[serde(default)]
    pub license: String,
    #[serde(default)]
    pub vars: BTreeMap<String, BlueprintVarSpec>,
    #[serde(default)]
    pub computed: BTreeMap<String, BlueprintComputedSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaybooksCatalogIndex {
    pub schema_version: u32,
    pub generated_at: String,
    pub playbooks: Vec<CatalogPlaybook>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogPlaybook {
    pub slug: String,
    pub name: String,
    pub tier: CatalogTier,
    pub version: String,
    pub category: PlaybookCategory,
    pub description: String,
    pub mode: RunMode,
    #[serde(default)]
    pub triggers_summary: Vec<String>,
    pub concurrency: ConcurrencyMode,
    #[serde(default)]
    pub debounce_ms: u64,
    #[serde(default)]
    pub required_plugins: Vec<String>,
    #[serde(default)]
    pub recommended_skills: Vec<String>,
    #[serde(default)]
    pub vars: BTreeMap<String, BlueprintVarSpec>,
    pub archive_url: String,
    pub sha256: String,
}

#[derive(Debug, Clone)]
pub struct ParsedBlueprintTemplate {
    pub header: BlueprintHeader,
    pub routine_frontmatter_tmpl: String,
    pub body_tmpl: String,
}

#[derive(Debug, Clone)]
pub struct InstantiatedPlaybook {
    pub markdown: String,
    pub spec: RoutineSpec,
    pub bound_vars: BTreeMap<String, String>,
    pub resolved_required_plugins: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct BlueprintWrapper {
    blueprint: BlueprintHeader,
}

/// Parses a `playbook.md.tmpl` file, separating `[blueprint]` metadata from the `WP-10` routine
/// frontmatter template and Markdown body template.
pub fn parse_blueprint_template(raw: &str) -> Result<ParsedBlueprintTemplate> {
    let normalized = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let mut lines = normalized.lines();
    let Some(first) = lines.next() else {
        bail!("blueprint template is empty; expected opening '+++' delimiter");
    };
    ensure!(
        first.trim() == "+++",
        "blueprint template must start with '+++' delimiter"
    );

    let mut fm_lines = Vec::new();
    let mut body_lines = Vec::new();
    let mut found_closing = false;
    for line in lines {
        if !found_closing {
            if line.trim() == "+++" {
                found_closing = true;
            } else {
                fm_lines.push(line);
            }
        } else {
            body_lines.push(line);
        }
    }
    ensure!(
        found_closing,
        "blueprint template missing closing '+++' delimiter"
    );

    let mut blueprint_lines = Vec::new();
    let mut routine_lines = Vec::new();
    let mut in_blueprint = false;
    let mut seen_blueprint_subtable = false;

    for line in fm_lines {
        let trimmed = line.trim();
        if trimmed.starts_with('[') && !trimmed.starts_with("[[triggers") {
            let header_name = trimmed
                .trim_start_matches('[')
                .trim_end_matches(']')
                .trim();
            if header_name == "blueprint" || header_name.starts_with("blueprint.") {
                in_blueprint = true;
                if header_name.starts_with("blueprint.") {
                    seen_blueprint_subtable = true;
                }
                blueprint_lines.push(line);
                continue;
            } else if trimmed.starts_with('[') && trimmed.ends_with(']') {
                in_blueprint = false;
                routine_lines.push(line);
                continue;
            }
        } else if trimmed.starts_with("[[triggers") {
            in_blueprint = false;
            routine_lines.push(line);
            continue;
        }

        if in_blueprint {
            let is_separator = trimmed.starts_with("# ---") && trimmed.contains("WP-10");
            let is_routine_root_key = seen_blueprint_subtable && is_top_level_routine_key(trimmed);
            if is_separator || is_routine_root_key {
                in_blueprint = false;
                routine_lines.push(line);
            } else {
                blueprint_lines.push(line);
            }
        } else {
            routine_lines.push(line);
        }
    }

    ensure!(
        !blueprint_lines.is_empty(),
        "blueprint template missing [blueprint] metadata table"
    );
    let blueprint_toml = blueprint_lines.join("\n");
    let wrapper: BlueprintWrapper =
        toml::from_str(&blueprint_toml).context("failed parsing [blueprint] metadata TOML")?;
    let header = wrapper.blueprint;

    ensure!(
        is_valid_skill_slug(&header.slug),
        "invalid blueprint slug '{}'",
        header.slug
    );
    ensure!(
        is_valid_semver(&header.version),
        "invalid blueprint version '{}' (expected X.Y.Z)",
        header.version
    );
    ensure!(
        !header.name.trim().is_empty() && !header.description.trim().is_empty(),
        "blueprint '{}' requires non-empty name and description",
        header.slug
    );
    for (var_name, spec) in &header.vars {
        ensure!(
            is_valid_var_name(var_name),
            "invalid blueprint variable name '{var_name}'"
        );
        if spec.var_type == BlueprintVarType::Enum {
            ensure!(
                !spec.values.is_empty(),
                "enum variable '{var_name}' must declare non-empty values"
            );
        }
        if let Some(ref def) = spec.default {
            validate_var_value(var_name, spec, def)
                .with_context(|| format!("invalid default for variable '{var_name}'"))?;
        }
        if let Some(ref ex) = spec.example {
            validate_var_value(var_name, spec, ex)
                .with_context(|| format!("invalid example for variable '{var_name}'"))?;
        }
    }
    for (comp_name, comp) in &header.computed {
        ensure!(
            is_valid_var_name(comp_name),
            "invalid computed variable name '{comp_name}'"
        );
        ensure!(
            header.vars.contains_key(&comp.from),
            "computed variable '{comp_name}' references unknown var '{}'",
            comp.from
        );
    }

    let routine_frontmatter_tmpl = routine_lines.join("\n");
    validate_frontmatter_placeholder_quoting(&routine_frontmatter_tmpl, &header)?;

    Ok(ParsedBlueprintTemplate {
        header,
        routine_frontmatter_tmpl,
        body_tmpl: body_lines.join("\n"),
    })
}

fn is_top_level_routine_key(trimmed: &str) -> bool {
    for key in ["id", "agent_id", "enabled", "mode", "max_consecutive_failures"] {
        if let Some(rest) = trimmed.strip_prefix(key) {
            if rest.trim_start().starts_with('=') {
                return true;
            }
        }
    }
    false
}

fn is_valid_semver(version: &str) -> bool {
    let mut parts = version.split('.');
    matches!(
        (parts.next(), parts.next(), parts.next(), parts.next()),
        (Some(a), Some(b), Some(c), None)
            if !a.is_empty()
                && !b.is_empty()
                && !c.is_empty()
                && a.bytes().all(|x| x.is_ascii_digit())
                && b.bytes().all(|x| x.is_ascii_digit())
                && c.bytes().all(|x| x.is_ascii_digit())
    )
}

fn is_valid_var_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// Ensures every string-like `[[ var ]]` placeholder in TOML frontmatter appears inside double
/// quotes so TOML scalar escaping is guaranteed to prevent syntax breakouts.
fn validate_frontmatter_placeholder_quoting(fm: &str, header: &BlueprintHeader) -> Result<()> {
    let placeholder_re = Regex::new(r"\[\[\s*([a-zA-Z0-9_.-]+)\s*\]\]").expect("valid regex");
    for (line_no, line) in fm.lines().enumerate() {
        if line.trim().starts_with("[[") && line.trim().ends_with("]]") && !line.trim().contains(' ')
        {
            continue;
        }
        let mut in_quotes = false;
        let mut escaped = false;
        let bytes = line.as_bytes();
        let mut quote_map = vec![false; bytes.len()];
        for (i, &b) in bytes.iter().enumerate() {
            if !in_quotes && b == b'#' {
                break;
            }
            quote_map[i] = in_quotes;
            if escaped {
                escaped = false;
            } else if b == b'\\' && in_quotes {
                escaped = true;
            } else if b == b'"' {
                in_quotes = !in_quotes;
            }
        }
        for caps in placeholder_re.captures_iter(line) {
            let m = caps.get(0).unwrap();
            let var = caps.get(1).unwrap().as_str();
            let inside_quotes = quote_map.get(m.start()).copied().unwrap_or(false);
            let allowed_unquoted = matches!(var, "enabled" | "notify_channels_array")
                || header
                    .vars
                    .get(var)
                    .is_some_and(|v| v.var_type.is_unquoted_toml_scalar());
            if !inside_quotes && !allowed_unquoted {
                bail!(
                    "frontmatter line {}: string placeholder '[[ {var} ]]' must be inside double quotes",
                    line_no + 1
                );
            }
        }
    }
    Ok(())
}

/// Validates a single bound variable value against its declared `[blueprint.vars.<key>]` type.
pub fn validate_var_value(name: &str, spec: &BlueprintVarSpec, value: &str) -> Result<()> {
    // Reject NUL and non-whitespace control characters across all variable types.
    for ch in value.chars() {
        if ch == '\0' || ch == '\u{7f}' {
            bail!("variable '{name}' contains forbidden control byte");
        }
        if ch.is_control() {
            if spec.var_type == BlueprintVarType::String && matches!(ch, '\n' | '\r' | '\t') {
                continue;
            }
            bail!("variable '{name}' contains forbidden control character");
        }
    }
    if spec.required && value.trim().is_empty() {
        bail!("required variable '{name}' cannot be empty");
    }
    match spec.var_type {
        BlueprintVarType::Enum => {
            ensure!(
                spec.values.iter().any(|v| v == value),
                "invalid value '{value}' for enum variable '{name}' (expected one of: {})",
                spec.values.join(", ")
            );
        }
        BlueprintVarType::Identifier => {
            validate_identifier(name, value)?;
        }
        BlueprintVarType::RepoSlug => {
            validate_repo_slug(name, value)?;
        }
        BlueprintVarType::Cron => {
            ensure!(
                !value.contains('"') && !value.contains('\\'),
                "cron variable '{name}' cannot contain quotes or backslashes"
            );
            Cron::from_str(value.trim())
                .map_err(|e| anyhow::anyhow!("invalid cron expression '{value}' for '{name}': {e}"))?;
        }
        BlueprintVarType::Timezone => {
            value
                .trim()
                .parse::<Tz>()
                .map_err(|_| anyhow::anyhow!("unknown IANA timezone '{value}' for '{name}'"))?;
        }
        BlueprintVarType::Channel => {
            if !value.is_empty() {
                let Some((plugin, channel)) = value.split_once(':') else {
                    bail!(
                        "invalid channel '{value}' for '{name}' (expected '<plugin>:<channel_id>')"
                    );
                };
                ensure!(
                    (2..=32).contains(&plugin.len())
                        && plugin.as_bytes()[0].is_ascii_alphanumeric()
                        && plugin
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_')),
                    "invalid plugin prefix '{plugin}' in channel '{value}'"
                );
                ensure!(
                    !channel.is_empty()
                        && channel.len() <= 128
                        && !channel
                            .chars()
                            .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '"' | '\\')),
                    "invalid channel ID '{channel}' in channel '{value}'"
                );
            }
        }
        BlueprintVarType::Integer => {
            value
                .trim()
                .parse::<i64>()
                .with_context(|| format!("invalid integer '{value}' for '{name}'"))?;
        }
        BlueprintVarType::Boolean => {
            ensure!(
                matches!(value.trim(), "true" | "false"),
                "invalid boolean '{value}' for '{name}' (expected 'true' or 'false')"
            );
        }
        BlueprintVarType::String => {}
    }
    Ok(())
}

pub fn validate_identifier(field: &str, value: &str) -> Result<()> {
    ensure!(
        !value.is_empty()
            && value.len() <= 128
            && value != "."
            && value != ".."
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')),
        "invalid identifier '{value}' for '{field}' (must match [a-zA-Z0-9_.-]{{1,128}})"
    );
    Ok(())
}

fn validate_repo_slug(field: &str, value: &str) -> Result<()> {
    ensure!(
        !value.is_empty() && value.len() <= 200 && !value.starts_with('/') && !value.ends_with('/'),
        "invalid repository slug '{value}' for '{field}'"
    );
    let segments: Vec<&str> = value.split('/').collect();
    ensure!(
        segments.len() >= 2,
        "repository slug '{value}' for '{field}' must be '<owner>/<repo>'"
    );
    for seg in segments {
        ensure!(
            !seg.is_empty()
                && seg != "."
                && seg != ".."
                && seg
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')),
            "invalid segment '{seg}' in repository slug '{value}' for '{field}'"
        );
    }
    Ok(())
}

/// Escapes a string for safe embedding inside a TOML basic double-quoted string (`"..."`).
pub fn escape_toml_basic_string(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000c}' => out.push_str("\\f"),
            c => out.push(c),
        }
    }
    out
}

fn sanitize_body_var(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\n' | '\r' | '\t' => out.push(' '),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

/// Instantiates a parsed blueprint template with bound variables into a validated `WP-10` Markdown
/// playbook, stripping `[blueprint]`, enforcing TOML escaping, and self-checking `RoutineSpec`.
pub fn instantiate_blueprint(
    parsed: &ParsedBlueprintTemplate,
    instance_id: &str,
    agent_id: &str,
    enabled: bool,
    provided_vars: &BTreeMap<String, String>,
) -> Result<InstantiatedPlaybook> {
    validate_identifier("instance_id", instance_id)?;
    validate_identifier("agent_id", agent_id)?;

    // Reject unknown --set keys so typos never silently get ignored.
    for key in provided_vars.keys() {
        ensure!(
            parsed.header.vars.contains_key(key),
            "unknown blueprint variable '{key}' for blueprint '{}'",
            parsed.header.slug
        );
    }

    let mut bound_vars = BTreeMap::new();
    for (name, spec) in &parsed.header.vars {
        let value = if let Some(val) = provided_vars.get(name) {
            val.clone()
        } else if let Some(ref def) = spec.default {
            def.clone()
        } else if spec.required {
            bail!(
                "missing required blueprint variable '--set {name}=<value>' ({})",
                spec.description
            );
        } else {
            String::new()
        };
        validate_var_value(name, spec, &value)?;
        bound_vars.insert(name.clone(), value);
    }

    // Build complete Phase-1 substitution map (explicit vars + computed vars + implicit vars).
    let mut toml_vars = BTreeMap::new();
    let mut body_vars = BTreeMap::new();

    for (name, value) in &bound_vars {
        let spec = &parsed.header.vars[name];
        if spec.var_type.is_unquoted_toml_scalar() {
            toml_vars.insert(name.clone(), value.trim().to_string());
        } else {
            toml_vars.insert(name.clone(), escape_toml_basic_string(value));
        }
        body_vars.insert(name.clone(), sanitize_body_var(value));
    }

    for (comp_name, comp) in &parsed.header.computed {
        let src_val = bound_vars
            .get(&comp.from)
            .with_context(|| format!("missing source var '{}' for computed '{comp_name}'", comp.from))?;
        let mapped = comp
            .map
            .get(src_val)
            .or(comp.default.as_ref())
            .with_context(|| {
                format!(
                    "computed variable '{comp_name}' has no mapping for {}='{src_val}'",
                    comp.from
                )
            })?;
        toml_vars.insert(comp_name.clone(), escape_toml_basic_string(mapped));
        body_vars.insert(comp_name.clone(), sanitize_body_var(mapped));
    }

    toml_vars.insert("instance_id".into(), escape_toml_basic_string(instance_id));
    body_vars.insert("instance_id".into(), sanitize_body_var(instance_id));
    toml_vars.insert("agent_id".into(), escape_toml_basic_string(agent_id));
    body_vars.insert("agent_id".into(), sanitize_body_var(agent_id));
    toml_vars.insert("enabled".into(), enabled.to_string());
    body_vars.insert("enabled".into(), enabled.to_string());

    let notify_array = match bound_vars.get("notify_channel").map(String::as_str) {
        Some(ch) if !ch.trim().is_empty() => {
            format!("[\"{}\"]", escape_toml_basic_string(ch.trim()))
        }
        _ => "[]".to_string(),
    };
    toml_vars.insert("notify_channels_array".into(), notify_array.clone());
    body_vars.insert("notify_channels_array".into(), notify_array);

    let rendered_fm = substitute_phase1(&parsed.routine_frontmatter_tmpl, &toml_vars)?;
    let rendered_body = substitute_phase1(&parsed.body_tmpl, &body_vars)?;

    let mut resolved_required_plugins = Vec::new();
    let mut seen_plugins = BTreeSet::new();
    for raw_plugin in &parsed.header.required_plugins {
        let substituted = substitute_phase1(raw_plugin, &body_vars)?;
        let trimmed = substituted.trim();
        if !trimmed.is_empty() && seen_plugins.insert(trimmed.to_string()) {
            resolved_required_plugins.push(trimmed.to_string());
        }
    }

    let vars_json = serde_json::to_string(&bound_vars)?;
    let markdown = format!(
        "+++\n# feno-blueprint: {}@{}\n# feno-blueprint-vars: {}\n{}\n+++\n\n{}\n",
        parsed.header.slug,
        parsed.header.version,
        vars_json,
        rendered_fm.trim(),
        rendered_body.trim()
    );

    let spec = parse_routine_playbook_markdown(&markdown)
        .context("rendered blueprint failed RoutineSpec validation")?;

    Ok(InstantiatedPlaybook {
        markdown,
        spec,
        bound_vars,
        resolved_required_plugins,
    })
}

fn substitute_phase1(input: &str, vars: &BTreeMap<String, String>) -> Result<String> {
    let re = Regex::new(r"\[\[\s*([a-zA-Z0-9_.-]+)\s*\]\]").expect("valid regex");
    let mut missing = Vec::new();
    let rendered = re.replace_all(input, |caps: &regex::Captures<'_>| {
        let full = caps.get(0).unwrap().as_str();
        let key = caps.get(1).unwrap().as_str();
        // Preserve TOML array-of-tables headers like `[[triggers]]`.
        if full == format!("[[{key}]]") && !vars.contains_key(key) && key == "triggers" {
            return full.to_string();
        }
        if let Some(val) = vars.get(key) {
            val.clone()
        } else {
            missing.push(key.to_string());
            full.to_string()
        }
    });
    if !missing.is_empty() {
        bail!(
            "unresolved Phase-1 blueprint placeholder(s): {}",
            missing.join(", ")
        );
    }
    let rendered = rendered.into_owned();
    for m in re.find_iter(&rendered) {
        if m.as_str() == "[[triggers]]" {
            continue;
        }
        bail!("leftover Phase-1 blueprint placeholder '{}'", m.as_str());
    }
    Ok(rendered)
}

/// Extracts `# feno-blueprint: <slug>@<version>` and optional `# feno-blueprint-vars: <json>`
/// provenance headers from an installed routine playbook file.
pub fn parse_blueprint_provenance(raw: &str) -> Option<(String, String, BTreeMap<String, String>)> {
    let mut slug_ver = None;
    let mut vars = BTreeMap::new();
    for line in raw.lines().take(30) {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("# feno-blueprint:") {
            let rest = rest.trim();
            if let Some((slug, ver)) = rest.split_once('@') {
                slug_ver = Some((slug.trim().to_string(), ver.trim().to_string()));
            }
        } else if let Some(rest) = trimmed.strip_prefix("# feno-blueprint-vars:") {
            if let Ok(parsed) = serde_json::from_str::<BTreeMap<String, String>>(rest.trim()) {
                vars = parsed;
            }
        }
    }
    slug_ver.map(|(slug, ver)| (slug, ver, vars))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_TMPL: &str = r#"+++
[blueprint]
slug = "pr-security-review"
name = "Automated Read-Only PR Security Review"
version = "0.1.0"
category = "review"
description = "Audit non-draft PR pushes for security regressions."
required_plugins = ["[[ forge_plugin ]]"]
recommended_skills = ["diff-security-audit"]
author = "Fenocroft Maintainers"
license = "Apache-2.0 OR MIT"

[blueprint.vars.forge_plugin]
type = "enum"
values = ["github", "forgejo", "gitlab"]
default = "github"
description = "Git forge plugin."

[blueprint.vars.repository]
type = "repo_slug"
required = true
example = "fenocroft/feno-agent"
description = "Target repo."

[blueprint.vars.base_branch]
type = "string"
default = "main"
description = "Base branch."

[blueprint.vars.notify_channel]
type = "channel"
default = ""
description = "Optional ChatOps channel."

[blueprint.computed.pr_event_name]
from = "forge_plugin"
map = { github = "pull_request.updated", forgejo = "pull_request.updated", gitlab = "merge_request.updated" }

# --- WP-10 Routine Fields ---
id = "[[ instance_id ]]"
name = "PR Security Review ([[ repository ]])"
agent_id = "[[ agent_id ]]"
enabled = [[ enabled ]]
mode = "readonly"

[[triggers]]
kind = "mcp_event"
plugin = "[[ forge_plugin ]]"
event = "[[ pr_event_name ]]"

[filter]
triage = "skip"
predicates = [
  { path = "data.repo", op = "eq", value = "[[ repository ]]" },
  { path = "data.base_branch", op = "eq", value = "[[ base_branch ]]" },
  { path = "data.draft", op = "eq", value = false }
]

[execution]
partition_key = "pr:{{ event.data.pr_number }}"
debounce_ms = 45000
max_batch_wait_ms = 180000
concurrency = "cancel_previous"
max_steps = 14
worktree_ref = "{{ event.data.head_sha }}"
preload_skills = ["diff-security-audit"]

[policy_override]
allow_only = ["fs.read_range", "mcp.[[ forge_plugin ]].get_pr_diff"]
notify_channels = [[ notify_channels_array ]]
+++

Audit PR #{{ event.data.pr_number }} in `[[ repository ]]` targeting `[[ base_branch ]]`.

{{ untrusted_events_xml }}
"#;

    #[test]
    fn renders_blueprint_and_defends_against_toml_injection() {
        let parsed = parse_blueprint_template(SAMPLE_TMPL).unwrap();

        // 1. Enum hard-reject
        let mut bad_enum = BTreeMap::new();
        bad_enum.insert("repository".into(), "fenocroft/feno-agent".into());
        bad_enum.insert("forge_plugin".into(), "evil".into());
        assert!(instantiate_blueprint(&parsed, "pr-sec", "core", true, &bad_enum).is_err());

        // 2. Repo slug traversal hard-reject
        let mut bad_repo = BTreeMap::new();
        bad_repo.insert("repository".into(), "../../etc/passwd".into());
        assert!(instantiate_blueprint(&parsed, "pr-sec", "core", true, &bad_repo).is_err());

        // 3. TOML string breakout attempt remains safely escaped inside string literal & mode stays readonly!
        let mut injection = BTreeMap::new();
        injection.insert("repository".into(), "fenocroft/feno-agent".into());
        injection.insert(
            "base_branch".into(),
            "main\"\nmode = \"mutating\nfoo=\"".into(),
        );
        let inst = instantiate_blueprint(&parsed, "pr-sec", "core", true, &injection).unwrap();
        assert_eq!(inst.spec.mode, RunMode::Readonly);
        assert_eq!(inst.spec.execution.preload_skills, vec!["diff-security-audit"]);
        assert!(inst.markdown.contains("{{ event.data.pr_number }}"));
        assert!(inst.markdown.contains("{{ untrusted_events_xml }}"));
        assert!(!inst.markdown.contains("[[ "));
        assert_eq!(
            inst.spec.filter.predicates[1].value,
            serde_json::json!("main\"\nmode = \"mutating\nfoo=\"")
        );
    }
}
