use crate::canonical::RunMode;
use anyhow::{Context, Result, bail};
use chrono::{TimeZone, Utc};
use chrono_tz::Tz;
use croner::Cron;
use regex::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{fmt, str::FromStr};

pub const DEFAULT_MISFIRE_WINDOW_MS: u64 = 3_600_000;
pub const DEFAULT_MAX_BATCH_WAIT_MS: u64 = 180_000;
pub const DEFAULT_MAX_CONSECUTIVE_FAILURES: u32 = 5;
pub const MAX_PREDICATE_REGEX_DFA_BYTES: usize = 64 * 1024;

fn default_utc() -> String {
    "UTC".to_string()
}

fn default_true() -> bool {
    true
}

fn default_max_batch_wait() -> u64 {
    DEFAULT_MAX_BATCH_WAIT_MS
}

fn default_max_consecutive_failures() -> u32 {
    DEFAULT_MAX_CONSECUTIVE_FAILURES
}

fn default_readonly_mode() -> RunMode {
    RunMode::Readonly
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoutineOrigin {
    File,
    Toml,
    Cli,
    Chat,
    Agent,
}

impl RoutineOrigin {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Toml => "toml",
            Self::Cli => "cli",
            Self::Chat => "chat",
            Self::Agent => "agent",
        }
    }

    pub fn is_immutable_static(&self) -> bool {
        matches!(self, Self::File | Self::Toml)
    }
}

impl fmt::Display for RoutineOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for RoutineOrigin {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim() {
            "file" => Ok(Self::File),
            "toml" => Ok(Self::Toml),
            "cli" => Ok(Self::Cli),
            "chat" => Ok(Self::Chat),
            "agent" => Ok(Self::Agent),
            other => bail!("invalid routine origin '{other}'"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RoutineStatus {
    Active,
    Paused,
    PendingApproval,
    Completed,
    Error,
}

impl RoutineStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Paused => "PAUSED",
            Self::PendingApproval => "PENDING_APPROVAL",
            Self::Completed => "COMPLETED",
            Self::Error => "ERROR",
        }
    }
}

impl fmt::Display for RoutineStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for RoutineStatus {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim() {
            "ACTIVE" => Ok(Self::Active),
            "PAUSED" => Ok(Self::Paused),
            "PENDING_APPROVAL" => Ok(Self::PendingApproval),
            "COMPLETED" => Ok(Self::Completed),
            "ERROR" => Ok(Self::Error),
            other => bail!("invalid routine status '{other}'"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(tag = "policy", rename_all = "snake_case")]
pub enum MisfirePolicy {
    Skip,
    FireOnceWithin {
        #[ts(type = "number")]
        window_ms: u64,
    },
}

impl Default for MisfirePolicy {
    fn default() -> Self {
        Self::FireOnceWithin {
            window_ms: DEFAULT_MISFIRE_WINDOW_MS,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TriggerSpec {
    Cron {
        expr: String,
        #[serde(default = "default_utc")]
        tz: String,
        #[serde(default)]
        misfire: MisfirePolicy,
    },
    Interval {
        #[ts(type = "number")]
        every_ms: u64,
        #[serde(default)]
        #[ts(type = "number")]
        jitter_ms: u64,
    },
    At {
        #[ts(type = "number")]
        timestamp_ms: i64,
        #[serde(default)]
        misfire: MisfirePolicy,
    },
    BuiltInEvent {
        /// Matches `events.source`: `"git_poll"` | `"inotify"` | `"webhook"` | `"heartbeat"` | `"cli"`
        source: String,
    },
    McpEvent {
        plugin: String,
        event: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "snake_case")]
pub enum PredicateOp {
    Eq,
    Ne,
    In,
    Contains,
    Matches,
    Exists,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
pub struct Predicate {
    pub path: String,
    pub op: PredicateOp,
    #[serde(default)]
    pub value: Value,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "snake_case")]
pub enum TriageBehavior {
    #[default]
    Skip,
    Gate,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, ts_rs::TS)]
pub struct FilterSpec {
    #[serde(default)]
    pub predicates: Vec<Predicate>,
    #[serde(default)]
    pub triage: TriageBehavior,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub gate_prompt: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "snake_case")]
pub enum ConcurrencyMode {
    #[default]
    Queue,
    Forbid,
    SteerActive,
    CancelPrevious,
    Parallel,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
pub struct ExecutionPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub partition_key: Option<String>,
    #[serde(default)]
    #[ts(type = "number")]
    pub debounce_ms: u64,
    #[serde(default = "default_max_batch_wait")]
    #[ts(type = "number")]
    pub max_batch_wait_ms: u64,
    #[serde(default)]
    pub concurrency: ConcurrencyMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub max_steps: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub worktree_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub preload_skills: Vec<String>,
}

impl Default for ExecutionPolicy {
    fn default() -> Self {
        Self {
            partition_key: None,
            debounce_ms: 0,
            max_batch_wait_ms: DEFAULT_MAX_BATCH_WAIT_MS,
            concurrency: ConcurrencyMode::Queue,
            max_steps: None,
            worktree_ref: None,
            preload_skills: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
pub struct RoutinePolicyOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub allow_only: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub notify_channels: Option<Vec<String>>,
}

/// Complete declarative routine specification (used across TOML config, `+++` Markdown playbooks,
/// REST creation, and `routines.propose`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
pub struct RoutineSpec {
    pub id: String,
    pub name: String,
    #[serde(default)]
    #[ts(as = "Option<String>", optional)]
    pub agent_id: String,
    #[serde(default = "default_true")]
    #[ts(as = "Option<bool>", optional)]
    pub enabled: bool,
    #[serde(default = "default_readonly_mode")]
    #[ts(as = "Option<RunMode>", optional)]
    pub mode: RunMode,
    #[serde(default)]
    #[ts(as = "Option<Vec<TriggerSpec>>", optional)]
    pub triggers: Vec<TriggerSpec>,
    #[serde(default)]
    #[ts(as = "Option<FilterSpec>", optional)]
    pub filter: FilterSpec,
    #[serde(default)]
    #[ts(as = "Option<ExecutionPolicy>", optional)]
    pub execution: ExecutionPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub policy_override: Option<RoutinePolicyOverride>,
    #[serde(default)]
    #[ts(as = "Option<String>", optional)]
    pub prompt_template: String,
    #[serde(default = "default_max_consecutive_failures")]
    #[ts(as = "Option<u32>", optional)]
    pub max_consecutive_failures: u32,
}

impl RoutineSpec {
    /// Validates routine invariants, cron/timezone syntax, bounded regexes, and `Parallel` + `Mutating` prohibition.
    pub fn validate(&self) -> Result<()> {
        let id = self.id.trim();
        if id.is_empty()
            || id != self.id
            || id.len() > 128
            || !id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            bail!(
                "routine id '{}' must be 1..=128 ASCII chars matching [a-zA-Z0-9_.-]",
                self.id
            );
        }
        if self.name.trim().is_empty() {
            bail!("routine '{id}' name cannot be empty");
        }
        if self.agent_id.trim().is_empty() {
            bail!("routine '{id}' agent_id cannot be empty");
        }
        if self.prompt_template.trim().is_empty() {
            bail!("routine '{id}' prompt_template cannot be empty");
        }
        if self.triggers.is_empty() {
            bail!("routine '{id}' must specify at least one trigger");
        }
        if self.max_consecutive_failures == 0 {
            bail!("routine '{id}' max_consecutive_failures must be >= 1");
        }
        if self.execution.concurrency == ConcurrencyMode::Parallel && self.mode == RunMode::Mutating
        {
            bail!(
                "routine '{id}' cannot combine execution.concurrency = 'parallel' with mode = 'mutating'"
            );
        }
        if let Some(max_steps) = self.execution.max_steps
            && max_steps == 0
        {
            bail!("routine '{id}' execution.max_steps must be >= 1 when set");
        }
        if self.execution.debounce_ms > 0
            && self.execution.max_batch_wait_ms < self.execution.debounce_ms
        {
            bail!(
                "routine '{id}' execution.max_batch_wait_ms ({}) must be >= debounce_ms ({})",
                self.execution.max_batch_wait_ms,
                self.execution.debounce_ms
            );
        }
        {
            let mut seen_skills = std::collections::HashSet::new();
            for slug in &self.execution.preload_skills {
                if !crate::skills::is_valid_skill_slug(slug) {
                    bail!("routine '{id}' execution.preload_skills contains invalid skill slug '{slug}'");
                }
                if !seen_skills.insert(slug.as_str()) {
                    bail!("routine '{id}' execution.preload_skills contains duplicate skill '{slug}'");
                }
            }
        }

        for trigger in &self.triggers {
            match trigger {
                TriggerSpec::Cron { expr, tz, .. } => {
                    parse_cron_and_tz(expr, tz)
                        .with_context(|| format!("routine '{id}' has invalid cron trigger"))?;
                }
                TriggerSpec::Interval { every_ms, .. } => {
                    if *every_ms == 0 {
                        bail!("routine '{id}' interval trigger every_ms must be > 0");
                    }
                }
                TriggerSpec::At { timestamp_ms, .. } => {
                    if *timestamp_ms <= 0 {
                        bail!("routine '{id}' at trigger timestamp_ms must be > 0");
                    }
                }
                TriggerSpec::BuiltInEvent { source } => {
                    let s = source.trim();
                    if !matches!(s, "git_poll" | "inotify" | "webhook" | "heartbeat" | "cli") {
                        bail!("routine '{id}' built_in_event trigger has unsupported source '{s}'");
                    }
                }
                TriggerSpec::McpEvent { plugin, event } => {
                    if plugin.trim().is_empty() || event.trim().is_empty() {
                        bail!(
                            "routine '{id}' mcp_event trigger requires non-empty plugin and event"
                        );
                    }
                }
            }
        }

        for pred in &self.filter.predicates {
            if pred.path.trim().is_empty() {
                bail!("routine '{id}' has a filter predicate with an empty path");
            }
            if pred.op == PredicateOp::Matches {
                let pat = pred.value.as_str().ok_or_else(|| {
                    anyhow::anyhow!(
                        "routine '{id}' predicate '{}' with op = 'matches' requires a string regex value",
                        pred.path
                    )
                })?;
                compile_bounded_regex(pat).with_context(|| {
                    format!(
                        "routine '{id}' predicate '{}' regex failed bounded compilation",
                        pred.path
                    )
                })?;
            }
        }

        if let Some(ref ov) = self.policy_override
            && let Some(ref chans) = ov.notify_channels
        {
            for ch in chans {
                let Some((p, c)) = ch.split_once(':') else {
                    bail!(
                        "routine '{id}' policy_override.notify_channels entry '{ch}' must be '<plugin_id>:<channel_id>'"
                    );
                };
                if p.trim().is_empty() || c.trim().is_empty() {
                    bail!(
                        "routine '{id}' policy_override.notify_channels entry '{ch}' has empty plugin or channel"
                    );
                }
            }
        }

        Ok(())
    }
}

/// Compiles a predicate regular expression with strict 64 KiB NFA/DFA size limits to defeat ReDoS / memory bombs.
pub fn compile_bounded_regex(pattern: &str) -> Result<Regex> {
    RegexBuilder::new(pattern)
        .size_limit(MAX_PREDICATE_REGEX_DFA_BYTES)
        .dfa_size_limit(MAX_PREDICATE_REGEX_DFA_BYTES)
        .build()
        .with_context(|| format!("invalid or oversized regex pattern '{pattern}'"))
}

pub fn parse_cron_and_tz(expr: &str, tz_name: &str) -> Result<(Cron, Tz)> {
    let tz: Tz = tz_name
        .trim()
        .parse()
        .map_err(|_| anyhow::anyhow!("unknown IANA timezone '{}'", tz_name.trim()))?;
    let cron = Cron::from_str(expr.trim())
        .map_err(|e| anyhow::anyhow!("invalid cron expression '{}': {e}", expr.trim()))?;
    Ok((cron, tz))
}

/// Evaluates the next cron fire epoch millisecond **strictly greater than** `strictly_after_ms`
/// in the configured IANA timezone (DST-aware).
pub fn compute_next_cron_fire_ms(
    expr: &str,
    tz_name: &str,
    strictly_after_ms: i64,
) -> Result<Option<i64>> {
    let (cron, tz) = parse_cron_and_tz(expr, tz_name)?;
    // Round up to at least the current second boundary; cron has minute/second granularity,
    // and passing `inclusive = false` ensures strictly > `base_dt`.
    let base_utc = Utc
        .timestamp_millis_opt(strictly_after_ms)
        .single()
        .ok_or_else(|| anyhow::anyhow!("timestamp out of range: {strictly_after_ms}"))?;
    let base_tz = base_utc.with_timezone(&tz);

    match cron.find_next_occurrence(&base_tz, false) {
        Ok(next_dt) => {
            let mut next_ms = next_dt.timestamp_millis();
            if next_ms <= strictly_after_ms {
                let plus_sec = (base_utc + chrono::Duration::seconds(1)).with_timezone(&tz);
                next_ms = cron
                    .find_next_occurrence(&plus_sec, false)
                    .map_err(|e| anyhow::anyhow!("cron next occurrence search failed: {e}"))?
                    .timestamp_millis();
            }
            Ok(Some(next_ms))
        }
        Err(_) => Ok(None),
    }
}

/// Computes the initial `next_fire_at` epoch ms across all time triggers (`Cron`, `Interval`, `At`)
/// on an enabled routine, or `None` for event-only routines.
pub fn compute_initial_next_fire_ms(triggers: &[TriggerSpec], now_ms: i64) -> Result<Option<i64>> {
    let mut earliest: Option<i64> = None;
    for trigger in triggers {
        let candidate = match trigger {
            TriggerSpec::Cron { expr, tz, .. } => compute_next_cron_fire_ms(expr, tz, now_ms)?,
            TriggerSpec::Interval { every_ms, .. } => {
                Some(now_ms.saturating_add((*every_ms).min(i64::MAX as u64) as i64))
            }
            TriggerSpec::At { timestamp_ms, .. } => Some(*timestamp_ms),
            TriggerSpec::BuiltInEvent { .. } | TriggerSpec::McpEvent { .. } => None,
        };
        if let Some(ts) = candidate {
            earliest = Some(earliest.map_or(ts, |cur| cur.min(ts)));
        }
    }
    Ok(earliest)
}

#[derive(Debug, Deserialize)]
struct PlaybookFrontmatter {
    pub id: String,
    pub name: String,
    pub agent_id: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_readonly_mode")]
    pub mode: RunMode,
    #[serde(default)]
    pub triggers: Vec<TriggerSpec>,
    #[serde(default)]
    pub filter: FilterSpec,
    #[serde(default)]
    pub execution: ExecutionPolicy,
    #[serde(default)]
    pub policy_override: Option<RoutinePolicyOverride>,
    #[serde(default = "default_max_consecutive_failures")]
    pub max_consecutive_failures: u32,
}

/// Parses a `+++` TOML-frontmatter Markdown playbook (`*.md`) into a validated [`RoutineSpec`].
pub fn parse_routine_playbook_markdown(raw: &str) -> Result<RoutineSpec> {
    let normalized = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let mut lines = normalized.lines();
    let Some(first) = lines.next() else {
        bail!("playbook file is empty; expected opening '+++' TOML frontmatter delimiter");
    };
    if first.trim() != "+++" {
        bail!("playbook must start with '+++' TOML frontmatter delimiter");
    }

    let mut frontmatter_lines = Vec::new();
    let mut found_closing = false;
    let mut body_lines = Vec::new();

    for line in lines {
        if !found_closing {
            if line.trim() == "+++" {
                found_closing = true;
            } else {
                frontmatter_lines.push(line);
            }
        } else {
            body_lines.push(line);
        }
    }

    if !found_closing {
        bail!("playbook missing closing '+++' TOML frontmatter delimiter");
    }

    let fm_str = frontmatter_lines.join("\n");
    let fm: PlaybookFrontmatter =
        toml::from_str(&fm_str).context("failed parsing playbook TOML frontmatter")?;
    let prompt_template = body_lines.join("\n").trim().to_string();

    let spec = RoutineSpec {
        id: fm.id,
        name: fm.name,
        agent_id: fm.agent_id,
        enabled: fm.enabled,
        mode: fm.mode,
        triggers: fm.triggers,
        filter: fm.filter,
        execution: fm.execution,
        policy_override: fm.policy_override,
        prompt_template,
        max_consecutive_failures: fm.max_consecutive_failures,
    };
    spec.validate()?;
    Ok(spec)
}

// ============================================================================
// Control Plane REST & CLI DTOs (`WP-10` Section 6)
// ============================================================================

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
pub struct ListRoutinesQuery {
    #[serde(default)]
    #[ts(optional)]
    pub agent_id: Option<String>,
    #[serde(default)]
    #[ts(optional)]
    pub status: Option<String>,
    #[serde(default)]
    #[ts(optional)]
    pub origin: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
pub struct RoutineSummaryDto {
    pub id: String,
    pub agent_id: String,
    pub name: String,
    pub origin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub source_path: Option<String>,
    pub status: String,
    pub mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(as = "Option<f64>", optional)]
    pub next_fire_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(as = "Option<f64>", optional)]
    pub last_fired_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(as = "Option<f64>", optional)]
    pub last_success_at: Option<i64>,
    #[ts(type = "number")]
    pub run_count: i64,
    pub consecutive_failures: u32,
    pub max_consecutive_failures: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub last_error: Option<String>,
    pub pending_batch_count: usize,
    pub created_by: String,
    #[ts(type = "number")]
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
pub struct ListRoutinesResponse {
    pub routines: Vec<RoutineSummaryDto>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
pub struct RoutineRunHistoryItem {
    pub run_id: String,
    pub routine_id: String,
    pub partition_key: String,
    pub trigger_summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub proposed_cursor: Option<Value>,
    #[ts(type = "number")]
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
pub struct RoutineDetailResponse {
    /// Pending partitions in next-fire order. Raw event payloads stay in the store.
    #[serde(default)]
    pub pending_batches: Vec<PendingRoutineBatch>,
    pub summary: RoutineSummaryDto,
    pub triggers: Vec<TriggerSpec>,
    pub filter: FilterSpec,
    pub execution: ExecutionPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub policy_override: Option<RoutinePolicyOverride>,
    pub prompt_template: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub cursor: Option<Value>,
    pub recent_runs: Vec<RoutineRunHistoryItem>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
pub struct PendingRoutineBatch {
    pub partition_key: String,
    #[ts(type = "number")]
    pub event_count: i64,
    #[ts(type = "number")]
    pub first_event_at: i64,
    #[ts(type = "number")]
    pub fire_after_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
pub struct CreateRoutineRequest {
    #[serde(flatten)]
    pub spec: RoutineSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub created_by: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, ts_rs::TS)]
pub struct FireRoutineRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub mock_event: Option<Value>,
    #[serde(default)]
    #[ts(as = "Option<bool>", optional)]
    pub dry_run: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
pub struct FireRoutineResponse {
    pub routine_id: String,
    pub dry_run: bool,
    pub predicates_matched: bool,
    pub partition_key: String,
    pub rendered_prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub run_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
pub struct RoutineMutationResponse {
    pub routine_id: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(as = "Option<f64>", optional)]
    pub next_fire_at: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn parses_playbook_markdown_and_rejects_parallel_mutating() {
        let md = r#"+++
id = "pr-review-on-sync"
name = "Automated Read-Only PR Security Review"
agent_id = "core-maintainer"
enabled = true
mode = "readonly"

[[triggers]]
kind = "mcp_event"
plugin = "github"
event = "pull_request.updated"

[[triggers]]
kind = "cron"
expr = "0 9 * * MON-FRI"
tz = "America/New_York"
misfire = { policy = "fire_once_within", window_ms = 14400000 }

[filter]
triage = "skip"
predicates = [
  { path = "data.draft", op = "eq", value = false },
  { path = "data.base_branch", op = "in", value = ["main", "release/*"] },
  { path = "data.author", op = "ne", value = "feno-bot" }
]

[execution]
partition_key = "pr:{{ event.data.pr_number }}"
debounce_ms = 30000
max_batch_wait_ms = 180000
concurrency = "cancel_previous"
max_steps = 15
worktree_ref = "{{ event.data.head_sha }}"

[policy_override]
allow_only = ["fs.read_range", "fs.list_dir", "search.*", "git.history"]
notify_channels = ["slack_chat:C06PRREVIEWS"]
+++

Review PR #{{ event.data.pr_number }} at `{{ event.data.head_sha }}`.
"#;
        let spec = parse_routine_playbook_markdown(md).expect("valid playbook");
        assert_eq!(spec.id, "pr-review-on-sync");
        assert_eq!(spec.mode, RunMode::Readonly);
        assert_eq!(spec.triggers.len(), 2);
        assert_eq!(spec.filter.predicates.len(), 3);
        assert_eq!(spec.execution.concurrency, ConcurrencyMode::CancelPrevious);

        // Parallel + Mutating must fail validation!
        let mut illegal = spec.clone();
        illegal.mode = RunMode::Mutating;
        illegal.execution.concurrency = ConcurrencyMode::Parallel;
        assert!(illegal.validate().is_err());
    }

    #[test]
    fn cron_evaluates_iana_dst_transitions_correctly() {
        // March 8, 2026 is US spring-forward DST day in America/New_York (EDT UTC-4 after 02:00).
        let before_dst = chrono_tz::America::New_York
            .with_ymd_and_hms(2026, 3, 7, 9, 0, 0)
            .single()
            .unwrap()
            .timestamp_millis();
        let next_ms = compute_next_cron_fire_ms("0 8 * * *", "America/New_York", before_dst)
            .unwrap()
            .unwrap();
        let expected_after_dst = chrono_tz::America::New_York
            .with_ymd_and_hms(2026, 3, 8, 8, 0, 0)
            .single()
            .unwrap()
            .timestamp_millis();
        assert_eq!(next_ms, expected_after_dst);
    }
}
