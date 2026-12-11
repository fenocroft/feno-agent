pub mod http;
pub mod stdio;

pub use http::HttpMcpTransport;
pub use stdio::{StdioMcpTransport, backoff_delay_for_failure};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use hob_protocol::{
    AgentMcpAttachment, McpPluginConfig, McpPluginTransportKind, RunMode, ToolSpec,
    canonicalize_json, canonicalize_tool_specs,
};
use reqwest::Client;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};
use tokio::sync::Mutex as TokioMutex;
use tracing::warn;

pub const HOST_MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const MAX_TOOLS_LIST_PAGES: usize = 32;

#[derive(Debug, Clone, PartialEq)]
pub struct DiscoveredMcpTool {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    pub read_only_hint: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpCallOutput {
    pub content: String,
    pub is_error: bool,
}

#[async_trait]
pub trait McpTransport: Send + Sync {
    async fn request(&self, method: &str, params: Value) -> Result<Value>;
    async fn shutdown(&self) -> Result<()>;
}

struct CachedToolsEntry {
    tools: Vec<DiscoveredMcpTool>,
    expires_at: Instant,
}

struct RegisteredPlugin {
    cfg: McpPluginConfig,
    transport: Arc<dyn McpTransport>,
    discovery_lock: TokioMutex<()>,
    cache: StdMutex<Option<CachedToolsEntry>>,
}

pub struct McpPluginManager {
    plugins: HashMap<String, Arc<RegisteredPlugin>>,
}

impl Default for McpPluginManager {
    fn default() -> Self {
        Self::new()
    }
}

impl McpPluginManager {
    pub fn new() -> Self {
        Self {
            plugins: HashMap::new(),
        }
    }

    pub fn from_configs(
        configs: &BTreeMap<String, McpPluginConfig>,
        http_client: Client,
    ) -> Result<Self> {
        let mut mgr = Self::new();
        for (plugin_id, cfg) in configs {
            let transport: Arc<dyn McpTransport> = match cfg.transport {
                McpPluginTransportKind::Stdio => {
                    Arc::new(StdioMcpTransport::new(plugin_id.clone(), cfg.clone())?)
                }
                McpPluginTransportKind::Http => Arc::new(HttpMcpTransport::new(
                    plugin_id.clone(),
                    cfg.clone(),
                    http_client.clone(),
                )?),
            };
            mgr.register_plugin(plugin_id.clone(), cfg.clone(), transport);
        }
        Ok(mgr)
    }

    pub fn register_plugin(
        &mut self,
        plugin_id: impl Into<String>,
        cfg: McpPluginConfig,
        transport: Arc<dyn McpTransport>,
    ) {
        self.plugins.insert(
            plugin_id.into(),
            Arc::new(RegisteredPlugin {
                cfg,
                transport,
                discovery_lock: TokioMutex::new(()),
                cache: StdMutex::new(None),
            }),
        );
    }

    pub fn is_empty(&self) -> bool {
        self.plugins.is_empty()
    }

    pub fn invalidate_cache(&self, plugin_id: &str) {
        if let Some(plugin) = self.plugins.get(plugin_id) {
            let mut guard = plugin.cache.lock().unwrap_or_else(|e| e.into_inner());
            *guard = None;
        }
    }

    /// Discovers raw tools from `plugin_id` via `tools/list` (following `nextCursor` pagination
    /// up to `MAX_TOOLS_LIST_PAGES`) and caches the canonicalized schemas for `schema_cache_ttl_sec`.
    pub async fn discover_tools(&self, plugin_id: &str) -> Result<Vec<DiscoveredMcpTool>> {
        let plugin = self
            .plugins
            .get(plugin_id)
            .ok_or_else(|| anyhow!("unknown MCP plugin '{plugin_id}'"))?;

        let ttl = Duration::from_secs(plugin.cfg.schema_cache_ttl_sec);
        if !ttl.is_zero()
            && let Some(cached) = plugin
                .cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
            && Instant::now() < cached.expires_at
        {
            return Ok(cached.tools.clone());
        }

        let _discover_guard = plugin.discovery_lock.lock().await;
        if !ttl.is_zero()
            && let Some(cached) = plugin
                .cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
            && Instant::now() < cached.expires_at
        {
            return Ok(cached.tools.clone());
        }

        let mut discovered = Vec::new();
        let mut cursor: Option<String> = None;

        for page in 0..MAX_TOOLS_LIST_PAGES {
            let params = match cursor.as_deref() {
                Some(c) => json!({ "cursor": c }),
                None => json!({}),
            };

            let res = plugin
                .transport
                .request("tools/list", params)
                .await
                .map_err(|err| {
                    anyhow!("failed discovering tools from MCP plugin '{plugin_id}': {err:#}")
                })?;

            let tools_arr = res
                .get("tools")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    anyhow!("MCP plugin '{plugin_id}' tools/list response missing 'tools' array")
                })?;

            for item in tools_arr {
                let Some(raw_name) = item
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };

                let description = item
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();

                let raw_schema = item
                    .get("inputSchema")
                    .or_else(|| item.get("input_schema"))
                    .cloned()
                    .unwrap_or_else(|| {
                        json!({
                            "type": "object",
                            "properties": {}
                        })
                    });
                let input_schema = canonicalize_json(raw_schema);

                let read_only_hint = item
                    .get("annotations")
                    .and_then(|ann| ann.get("readOnlyHint"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);

                discovered.push(DiscoveredMcpTool {
                    name: raw_name.to_string(),
                    description,
                    input_schema,
                    read_only_hint,
                });
            }

            let next_cursor = res
                .get("nextCursor")
                .or_else(|| res.get("next_cursor"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);

            match next_cursor {
                None => break,
                Some(next) => {
                    if cursor.as_deref() == Some(next.as_str()) {
                        bail!(
                            "MCP plugin '{plugin_id}' returned repeating nextCursor '{next}' in tools/list"
                        );
                    }
                    if page + 1 == MAX_TOOLS_LIST_PAGES {
                        bail!(
                            "MCP plugin '{plugin_id}' exceeded maximum tools/list pagination depth ({MAX_TOOLS_LIST_PAGES} pages)"
                        );
                    }
                    cursor = Some(next);
                }
            }
        }

        if !ttl.is_zero() {
            let mut guard = plugin.cache.lock().unwrap_or_else(|e| e.into_inner());
            *guard = Some(CachedToolsEntry {
                tools: discovered.clone(),
                expires_at: Instant::now() + ttl,
            });
        }

        Ok(discovered)
    }

    /// Returns deterministically sorted, namespaced (`mcp.<plugin>.<tool>`) `ToolSpec`s for
    /// an agent's attached MCP plugins filtered by `expose_tools` and `RunMode`.
    pub async fn tool_specs_for_agent(
        &self,
        attachments: &[AgentMcpAttachment],
        mode: RunMode,
    ) -> Result<Vec<ToolSpec>> {
        let mut specs = Vec::new();

        for att in attachments {
            let expose_globs = compile_tool_globs(&att.expose_tools)?;
            let readonly_globs = compile_tool_globs(&att.readonly_tools)?;
            let tools = self.discover_tools(&att.plugin).await?;

            for tool in tools {
                if !att.expose_tools.is_empty() && !expose_globs.is_match(&tool.name) {
                    continue;
                }
                if mode == RunMode::Readonly {
                    let allowed_by_glob =
                        !att.readonly_tools.is_empty() && readonly_globs.is_match(&tool.name);
                    let allowed_by_annotation =
                        att.trust_readonly_annotations && tool.read_only_hint;
                    if !allowed_by_glob && !allowed_by_annotation {
                        continue;
                    }
                }

                specs.push(ToolSpec {
                    name: format!("mcp.{}.{}", att.plugin, tool.name),
                    description: tool.description,
                    json_schema: tool.input_schema,
                });
            }
        }

        Ok(canonicalize_tool_specs(specs))
    }

    /// Validates attachment, `expose_tools`, and `RunMode::Readonly` rules before dispatching
    /// `tools/call` to the host MCP plugin transport and head/tail truncating oversized output.
    pub async fn dispatch(
        &self,
        attachments: &[AgentMcpAttachment],
        mode: RunMode,
        canonical_tool_name: &str,
        args: &Value,
    ) -> Result<McpCallOutput> {
        let (plugin_id, remote_name) = parse_canonical_mcp_tool_name(canonical_tool_name)?;

        let att = attachments
            .iter()
            .find(|a| a.plugin == plugin_id)
            .ok_or_else(|| {
                anyhow!(
                    "MCP plugin '{plugin_id}' is not attached to this agent (cannot invoke '{canonical_tool_name}')"
                )
            })?;

        if !att.expose_tools.is_empty() {
            let expose_globs = compile_tool_globs(&att.expose_tools)?;
            if !expose_globs.is_match(remote_name) {
                bail!(
                    "MCP tool '{canonical_tool_name}' is not exposed by agent expose_tools configuration"
                );
            }
        }

        if mode == RunMode::Readonly {
            let allowed_by_glob = if att.readonly_tools.is_empty() {
                false
            } else {
                compile_tool_globs(&att.readonly_tools)?.is_match(remote_name)
            };

            if !allowed_by_glob {
                if !att.trust_readonly_annotations {
                    bail!(
                        "MCP tool '{canonical_tool_name}' is forbidden in readonly run mode (not matched by readonly_tools)"
                    );
                }

                let discovered = self.discover_tools(plugin_id).await?;
                let hint_ok = discovered
                    .iter()
                    .find(|t| t.name == remote_name)
                    .is_some_and(|t| t.read_only_hint);
                if !hint_ok {
                    bail!(
                        "MCP tool '{canonical_tool_name}' is forbidden in readonly run mode (not matched by readonly_tools and readOnlyHint is not true)"
                    );
                }
            }
        }

        let plugin = self
            .plugins
            .get(plugin_id)
            .ok_or_else(|| anyhow!("unknown MCP plugin '{plugin_id}'"))?;

        let arguments = if args.is_null() {
            json!({})
        } else {
            args.clone()
        };

        let raw_result = plugin
            .transport
            .request(
                "tools/call",
                json!({
                    "name": remote_name,
                    "arguments": arguments,
                }),
            )
            .await
            .map_err(|err| anyhow!("failed invoking MCP tool '{canonical_tool_name}': {err:#}"))?;

        let mut output = flatten_mcp_call_result(&raw_result);
        if output.content.len() > plugin.cfg.max_output_bytes {
            output.content = truncate_mcp_output(
                &output.content,
                canonical_tool_name,
                plugin.cfg.max_output_bytes,
            );
        }

        Ok(output)
    }

    pub async fn shutdown(&self) {
        for (plugin_id, plugin) in &self.plugins {
            if let Err(err) = plugin.transport.shutdown().await {
                warn!(
                    plugin = %plugin_id,
                    error = ?err,
                    "Failed shutting down MCP plugin transport cleanly"
                );
            }
        }
    }
}

pub fn parse_canonical_mcp_tool_name(canonical_tool_name: &str) -> Result<(&str, &str)> {
    let rest = canonical_tool_name
        .strip_prefix("mcp.")
        .ok_or_else(|| anyhow!("invalid MCP tool name '{canonical_tool_name}' (missing 'mcp.' prefix)"))?;
    let (plugin_id, remote_name) = rest.split_once('.').ok_or_else(|| {
        anyhow!(
            "invalid MCP tool name '{canonical_tool_name}' (expected 'mcp.<plugin_id>.<tool_name>')"
        )
    })?;
    if plugin_id.trim().is_empty() || remote_name.trim().is_empty() {
        bail!(
            "invalid MCP tool name '{canonical_tool_name}' (plugin_id and tool_name must be non-empty)"
        );
    }
    Ok((plugin_id, remote_name))
}

fn compile_tool_globs(patterns: &[String]) -> Result<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for pat in patterns {
        let trimmed = pat.trim();
        if trimmed.is_empty() {
            continue;
        }
        let glob = GlobBuilder::new(trimmed)
            .literal_separator(false)
            .build()
            .with_context(|| format!("invalid MCP tool glob pattern '{trimmed}'"))?;
        builder.add(glob);
    }
    builder.build().context("failed building MCP tool GlobSet")
}

/// Flattens an MCP `tools/call` `result` object (`content` blocks + `isError` flag) into text.
pub fn flatten_mcp_call_result(result: &Value) -> McpCallOutput {
    let is_error = result
        .get("isError")
        .or_else(|| result.get("is_error"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let content = if let Some(items) = result.get("content").and_then(Value::as_array) {
        let mut parts = Vec::with_capacity(items.len());
        for item in items {
            let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
            match kind {
                "text" => {
                    if let Some(t) = item.get("text").and_then(Value::as_str) {
                        parts.push(t.to_string());
                    } else {
                        parts.push(serde_json::to_string(item).unwrap_or_default());
                    }
                }
                "resource" => {
                    if let Some(res_obj) = item.get("resource") {
                        if let Some(t) = res_obj.get("text").and_then(Value::as_str) {
                            parts.push(t.to_string());
                        } else {
                            parts.push(serde_json::to_string(res_obj).unwrap_or_default());
                        }
                    } else {
                        parts.push(serde_json::to_string(item).unwrap_or_default());
                    }
                }
                _ => {
                    if let Some(t) = item.get("text").and_then(Value::as_str) {
                        parts.push(t.to_string());
                    } else {
                        parts.push(serde_json::to_string(item).unwrap_or_default());
                    }
                }
            }
        }
        parts.join("\n")
    } else if let Some(s) = result.as_str() {
        s.to_string()
    } else {
        serde_json::to_string(result).unwrap_or_default()
    };

    McpCallOutput { content, is_error }
}

/// Applies UTF-8-safe head/tail truncation (`head = 1/4 of max_output_bytes`, `tail = remaining
/// budget`) with an informative banner so the returned `String` is guaranteed `<= max_output_bytes`.
pub fn truncate_mcp_output(
    raw: &str,
    canonical_tool_name: &str,
    max_output_bytes: usize,
) -> String {
    if raw.len() <= max_output_bytes {
        return raw.to_string();
    }

    let worst_banner = format!(
        "\n\n[... TRUNCATED {} bytes from {canonical_tool_name} ...]\n\n",
        raw.len()
    );
    if max_output_bytes <= worst_banner.len() {
        return raw[..raw.floor_char_boundary(max_output_bytes)].to_string();
    }

    let content_budget = max_output_bytes - worst_banner.len();
    let head_budget = (max_output_bytes / 4).min(content_budget);
    let head_end = raw.floor_char_boundary(head_budget);

    let tail_budget = content_budget.saturating_sub(head_end);
    let raw_tail_start = raw.len().saturating_sub(tail_budget);
    let tail_start = raw.ceil_char_boundary(raw_tail_start).max(head_end);

    let head_slice = &raw[..head_end];
    let tail_slice = &raw[tail_start..];
    let omitted = raw
        .len()
        .saturating_sub(head_slice.len() + tail_slice.len());
    let banner = format!("\n\n[... TRUNCATED {omitted} bytes from {canonical_tool_name} ...]\n\n");

    let out = format!("{head_slice}{banner}{tail_slice}");
    debug_assert!(out.len() <= max_output_bytes);
    out
}
