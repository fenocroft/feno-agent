pub mod events_client;
pub mod http;
mod managed;
pub(crate) mod secrets;
pub mod stdio;

pub use http::HttpMcpTransport;
pub use stdio::{StdioMcpTransport, backoff_delay_for_failure};

pub fn load_secrets_map(path: &Path) -> Result<BTreeMap<String, String>> {
    Ok(secrets::read(path)?.values)
}

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use feno_protocol::{
    AgentMcpAttachment, EventDescriptor, EventsActiveNotificationParams,
    EventsOccurrenceNotificationParams, EventsStreamParams, JSONRPC_INVALID_CURSOR,
    McpPluginConfig, McpPluginTransportKind, RunMode, ToolSpec, VerifiedInboundChatEvent,
    canonicalize_json, canonicalize_tool_specs, is_reserved_chat_tool, parse_chat_tool_result,
};
use reqwest::Client;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex as StdMutex, RwLock},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex as TokioMutex, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::warn;

pub const HOST_MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const MAX_TOOLS_LIST_PAGES: usize = 32;

pub type InboundChatSink = Arc<StdMutex<Option<mpsc::Sender<VerifiedInboundChatEvent>>>>;

/// Structured JSON-RPC 2.0 error returned by a host MCP plugin transport so callers can inspect
/// SEP-3415 codes such as `-32023` (`InvalidCursor`) and `-32020` (`HeaderMismatch`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpRpcError {
    pub transport_label: &'static str,
    pub plugin_id: String,
    pub code: i64,
    pub message: String,
}

impl fmt::Display for McpRpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "MCP {} plugin '{}' JSON-RPC error ({}): {}",
            self.transport_label, self.plugin_id, self.code, self.message
        )
    }
}

impl std::error::Error for McpRpcError {}

/// Walks an `anyhow::Error` causal chain to extract an underlying `McpRpcError`, if any.
pub fn extract_mcp_rpc_error(err: &anyhow::Error) -> Option<&McpRpcError> {
    err.chain().find_map(|cause| cause.downcast_ref::<McpRpcError>())
}

/// Returns `true` if `err` was caused by SEP-3415 `InvalidCursor (-32023)`.
pub fn is_invalid_cursor_error(err: &anyhow::Error) -> bool {
    extract_mcp_rpc_error(err).is_some_and(|e| e.code == i64::from(JSONRPC_INVALID_CURSOR))
}

/// Streaming frame emitted by SEP-3415 `events/stream` over `stdio` or Streamable HTTP SSE.
#[derive(Debug, Clone, PartialEq)]
pub enum McpPushFrame {
    Active(EventsActiveNotificationParams),
    Occurrence(EventsOccurrenceNotificationParams),
}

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
    async fn ensure_connected(&self) -> Result<()> {
        Ok(())
    }
    fn advertises_events_extension(&self) -> Option<bool> {
        None
    }
    fn is_connected(&self) -> bool {
        false
    }
    fn last_error(&self) -> Option<&'static str> {
        None
    }
    async fn request(&self, method: &str, params: Value) -> Result<Value>;
    async fn request_with_headers(
        &self,
        method: &str,
        params: Value,
        _extra_headers: &[(&str, &str)],
    ) -> Result<Value> {
        self.request(method, params).await
    }
    async fn open_events_stream(
        &self,
        _params: EventsStreamParams,
    ) -> Result<mpsc::Receiver<Result<McpPushFrame>>> {
        bail!("MCP transport does not support push events/stream")
    }
    async fn shutdown(&self) -> Result<()>;
}

pub(crate) struct CachedToolsEntry {
    tools: Vec<DiscoveredMcpTool>,
    expires_at: Instant,
}

pub(crate) struct CachedEventsEntry {
    pub(crate) events: Vec<EventDescriptor>,
    pub(crate) expires_at: Instant,
}

pub(crate) struct RegisteredPlugin {
    pub(crate) cfg: McpPluginConfig,
    pub(crate) transport: Arc<dyn McpTransport>,
    pub(crate) inbound_token: StdMutex<Option<String>>,
    pub(crate) discovery_lock: TokioMutex<()>,
    pub(crate) cache: StdMutex<Option<CachedToolsEntry>>,
    pub(crate) events_discovery_lock: TokioMutex<()>,
    pub(crate) events_cache: StdMutex<Option<CachedEventsEntry>>,
    pub(crate) events_supported: StdMutex<Option<bool>>,
    health: StdMutex<ToolHealth>,
}

#[derive(Default)]
struct ToolHealth {
    count: usize,
    schema_tokens: usize,
    discovery_failed: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PluginHealth {
    pub connected: bool,
    pub tools_count: usize,
    pub schema_tokens: usize,
    pub events_supported: bool,
    pub last_error: Option<String>,
}

pub struct McpPluginManager {
    plugins: RwLock<HashMap<String, Arc<RegisteredPlugin>>>,
    inbound_chat_sink: InboundChatSink,
    http_client: Client,
    config_path: Option<PathBuf>,
    pub(crate) control_mutation: TokioMutex<()>,
    live_agents: RwLock<HashMap<String, LiveAgentMcp>>,
    published_health: TokioMutex<HashMap<String, PluginHealth>>,
}

struct LiveAgentMcp {
    attachments: Vec<AgentMcpAttachment>,
    policy: Arc<crate::policy::GlobPolicyEvaluator>,
}

impl Default for McpPluginManager {
    fn default() -> Self {
        Self::new()
    }
}

fn generate_plugin_inbound_token(plugin_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(plugin_id.as_bytes());
    hasher.update(b":");
    hasher.update(ulid::Ulid::new().to_string().as_bytes());
    hasher.update(b":");
    hasher.update(std::process::id().to_le_bytes());
    hex::encode(hasher.finalize())
}

impl McpPluginManager {
    pub fn new() -> Self {
        Self {
            plugins: RwLock::new(HashMap::new()),
            inbound_chat_sink: Arc::new(StdMutex::new(None)),
            http_client: Client::new(),
            config_path: None,
            control_mutation: TokioMutex::new(()),
            live_agents: RwLock::new(HashMap::new()),
            published_health: TokioMutex::new(HashMap::new()),
        }
    }

    pub fn inbound_chat_sink(&self) -> InboundChatSink {
        Arc::clone(&self.inbound_chat_sink)
    }

    pub fn attach_chat_inbound_sender(&self, tx: mpsc::Sender<VerifiedInboundChatEvent>) {
        let mut guard = self
            .inbound_chat_sink
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Some(tx);
    }

    pub fn from_configs(
        configs: &BTreeMap<String, McpPluginConfig>,
        http_client: Client,
    ) -> Result<Self> {
        let mgr = Self {
            http_client,
            ..Self::new()
        };
        for (plugin_id, cfg) in configs {
            let plugin = mgr.make_plugin(plugin_id, cfg, &BTreeMap::new())?;
            mgr.insert(plugin_id.clone(), plugin);
        }
        Ok(mgr)
    }

    /// Attach the active config path and load managed credentials before any transport starts.
    pub fn with_control_paths(
        mut self,
        config_path: PathBuf,
        paths: &feno_protocol::paths::PlatformPaths,
    ) -> Result<Self> {
        let secrets = secrets::read(&paths.config_dir.join("secrets.env"))?;
        self.config_path = Some(config_path);
        for (id, plugin) in self.snapshot() {
            let updated = self.make_plugin(&id, &plugin.cfg, &secrets.values)?;
            self.insert(id, updated);
        }
        Ok(self)
    }

    pub fn config_path(&self) -> Option<&Path> {
        self.config_path.as_deref()
    }

    pub(crate) fn plugin(&self, id: &str) -> Option<Arc<RegisteredPlugin>> {
        self.plugins
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .cloned()
    }

    fn snapshot(&self) -> HashMap<String, Arc<RegisteredPlugin>> {
        self.plugins
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn insert(&self, id: String, plugin: Arc<RegisteredPlugin>) -> Option<Arc<RegisteredPlugin>> {
        self.plugins
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, plugin)
    }

    pub(crate) fn plugin_configs(&self) -> BTreeMap<String, McpPluginConfig> {
        self.snapshot()
            .into_iter()
            .map(|(id, plugin)| (id, plugin.cfg.clone()))
            .collect()
    }

    pub(crate) fn secret_keys(cfg: &McpPluginConfig) -> BTreeSet<&str> {
        match cfg.transport {
            McpPluginTransportKind::Stdio => cfg
                .env_from_host
                .values()
                .chain(&cfg.env_passthrough)
                .map(|key| key.trim())
                .collect(),
            McpPluginTransportKind::Http => {
                cfg.bearer_token_env.iter().map(|key| key.trim()).collect()
            }
        }
    }

    pub(crate) fn make_plugin(
        &self,
        id: &str,
        cfg: &McpPluginConfig,
        all_secrets: &BTreeMap<String, String>,
    ) -> Result<Arc<RegisteredPlugin>> {
        let keys = Self::secret_keys(cfg);
        let secrets = Arc::new(
            all_secrets
                .iter()
                .filter(|(key, _)| keys.contains(key.as_str()))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        );
        let inbound_token = cfg.chat_platform.as_ref().map(|_| {
            self.plugin_inbound_token(id)
                .unwrap_or_else(|| generate_plugin_inbound_token(id))
        });
        let transport: Arc<dyn McpTransport> = match cfg.transport {
            McpPluginTransportKind::Stdio => Arc::new(
                StdioMcpTransport::new(id, cfg.clone())?
                    .with_inbound_chat_sink(self.inbound_chat_sink())
                    .with_managed_env(Arc::clone(&secrets)),
            ),
            McpPluginTransportKind::Http => Arc::new(
                HttpMcpTransport::new(id, cfg.clone(), self.http_client.clone())?
                    .with_inbound_token(inbound_token.clone())
                    .with_managed_env(Arc::clone(&secrets)),
            ),
        };
        Ok(Self::registration(
            cfg.clone(),
            Arc::new(managed::ManagedTransport::new(transport, secrets)),
            inbound_token,
        ))
    }

    pub(crate) async fn reload_plugin(
        &self,
        id: &str,
        cfg: &McpPluginConfig,
        secrets: &BTreeMap<String, String>,
    ) -> Result<()> {
        let plugin = self.make_plugin(id, cfg, secrets)?;
        self.replace_plugins(BTreeMap::from([(id.to_owned(), plugin)]))
            .await;
        Ok(())
    }

    pub(crate) async fn replace_plugins(
        &self,
        replacements: BTreeMap<String, Arc<RegisteredPlugin>>,
    ) {
        let retired = {
            let mut plugins = self.plugins.write().unwrap_or_else(|e| e.into_inner());
            replacements
                .into_iter()
                .filter_map(|(id, plugin)| plugins.insert(id, plugin))
                .collect::<Vec<_>>()
        };
        futures_util::future::join_all(retired.into_iter().map(|plugin| async move {
            if plugin.transport.shutdown().await.is_err() {
                warn!("Could not shut down a replaced MCP transport");
            }
        }))
        .await;
    }

    pub(crate) fn set_agent_mcp(
        &self,
        agent: String,
        attachments: Vec<AgentMcpAttachment>,
        policy: Arc<crate::policy::GlobPolicyEvaluator>,
    ) {
        self.live_agents
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                agent,
                LiveAgentMcp {
                    attachments,
                    policy,
                },
            );
    }

    pub fn agent_attachments(
        &self,
        agent: &str,
        fallback: &[AgentMcpAttachment],
    ) -> Vec<AgentMcpAttachment> {
        self.live_agents
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(agent)
            .map_or_else(|| fallback.to_vec(), |live| live.attachments.clone())
    }

    pub(crate) fn agent_policy(
        &self,
        agent: &str,
    ) -> Option<Arc<crate::policy::GlobPolicyEvaluator>> {
        self.live_agents
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(agent)
            .map(|live| Arc::clone(&live.policy))
    }

    pub fn register_plugin(
        &mut self,
        plugin_id: impl Into<String>,
        cfg: McpPluginConfig,
        transport: Arc<dyn McpTransport>,
    ) {
        let pid = plugin_id.into();
        let tok = cfg
            .chat_platform
            .is_some()
            .then(|| generate_plugin_inbound_token(&pid));
        self.register_plugin_with_token(pid, cfg, transport, tok);
    }

    pub fn register_plugin_with_token(
        &mut self,
        plugin_id: impl Into<String>,
        cfg: McpPluginConfig,
        transport: Arc<dyn McpTransport>,
        inbound_token: Option<String>,
    ) {
        self.insert(
            plugin_id.into(),
            Self::registration(cfg, transport, inbound_token),
        );
    }

    fn registration(
        cfg: McpPluginConfig,
        transport: Arc<dyn McpTransport>,
        inbound_token: Option<String>,
    ) -> Arc<RegisteredPlugin> {
        Arc::new(RegisteredPlugin {
            cfg,
            transport,
            inbound_token: StdMutex::new(inbound_token),
            discovery_lock: TokioMutex::new(()),
            cache: StdMutex::new(None),
            events_discovery_lock: TokioMutex::new(()),
            events_cache: StdMutex::new(None),
            events_supported: StdMutex::new(None),
            health: StdMutex::new(ToolHealth::default()),
        })
    }

    pub fn is_empty(&self) -> bool {
        self.plugins
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    pub fn plugin_config(&self, plugin_id: &str) -> Option<McpPluginConfig> {
        self.plugin(plugin_id).map(|p| p.cfg.clone())
    }

    pub fn chat_plugin_configs(&self) -> Vec<(String, McpPluginConfig)> {
        let mut out: Vec<(String, McpPluginConfig)> = self
            .snapshot()
            .iter()
            .filter(|(_, p)| p.cfg.chat_platform.is_some())
            .map(|(id, p)| (id.clone(), p.cfg.clone()))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    pub fn plugin_inbound_token(&self, plugin_id: &str) -> Option<String> {
        self.plugin(plugin_id).and_then(|p| {
            p.inbound_token
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        })
    }

    pub fn set_plugin_inbound_token(&self, plugin_id: &str, token: impl Into<String>) {
        if let Some(p) = self.plugin(plugin_id) {
            *p.inbound_token.lock().unwrap_or_else(|e| e.into_inner()) = Some(token.into());
        }
    }

    /// Eagerly boots configured `chat_platform` transports so stdio Socket-Mode / Gateway readers
    /// begin demultiplexing `notifications/feno.chat.inbound` frames immediately at daemon boot.
    pub async fn start_chat_channels(&self) {
        for (plugin_id, plugin) in self.snapshot() {
            if plugin.cfg.chat_platform.is_some()
                && let Err(err) = plugin.transport.ensure_connected().await
            {
                warn!(
                    plugin = %plugin_id,
                    error = ?err,
                    "Failed starting chat channel MCP plugin on boot (will retry lazily)"
                );
            }
        }
    }

    pub fn invalidate_cache(&self, plugin_id: &str) {
        if let Some(plugin) = self.plugin(plugin_id) {
            *plugin.cache.lock().unwrap_or_else(|e| e.into_inner()) = None;
            *plugin.events_cache.lock().unwrap_or_else(|e| e.into_inner()) = None;
            *plugin
                .events_supported
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = None;
        }
    }

    pub(crate) fn health(&self, id: &str) -> PluginHealth {
        let Some(plugin) = self.plugin(id) else {
            return PluginHealth::default();
        };
        let connected = plugin.transport.is_connected();
        let tools = plugin.health.lock().unwrap_or_else(|e| e.into_inner());
        PluginHealth {
            connected,
            tools_count: tools.count,
            schema_tokens: tools.schema_tokens,
            events_supported: connected
                && plugin
                    .transport
                    .advertises_events_extension()
                    .or_else(|| {
                        *plugin
                            .events_supported
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                    })
                    .unwrap_or(false),
            last_error: plugin
                .transport
                .last_error()
                .or_else(|| {
                    tools
                        .discovery_failed
                        .then_some("MCP tool discovery failed")
                })
                .map(str::to_owned),
        }
    }

    pub(crate) async fn probe(&self, id: &str) {
        if let Some(plugin) = self.plugin(id) {
            let result =
                tokio::time::timeout(Duration::from_secs(8), self.discover_tools(id)).await;
            if result.is_err() {
                plugin
                    .health
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .discovery_failed = true;
            }
        }
    }

    pub(crate) async fn publish_health(&self, store: &crate::store::StateStore, id: &str) {
        let mut published = self.published_health.lock().await;
        let health = self.health(id);
        if published.get(id) == Some(&health) {
            return;
        }
        let event = feno_protocol::ui_api::UiSseEvent::PluginHealthChanged {
            id: id.to_owned(),
            connected: health.connected,
            tools_count: health.tools_count,
            schema_tokens: health.schema_tokens,
            events_supported: health.events_supported,
            last_error: health.last_error.clone(),
        };
        if store.append_ui_event(None, None, event).await.is_ok() {
            published.insert(id.to_owned(), health);
        } else {
            warn!("Could not persist plugin health event");
        }
    }

    /// Observe crashes and lazy reconnects without initiating RPCs or starting idle plugins.
    pub async fn watch_health(
        &self,
        store: &crate::store::StateStore,
        shutdown: CancellationToken,
    ) {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                _ = tick.tick() => {
                    for id in self.snapshot().into_keys() {
                        self.publish_health(store, &id).await;
                    }
                }
            }
        }
    }

    /// Discovers raw tools from `plugin_id` via `tools/list` (following `nextCursor` pagination
    /// up to `MAX_TOOLS_LIST_PAGES`) and caches the canonicalized schemas for `schema_cache_ttl_sec`.
    pub async fn discover_tools(&self, plugin_id: &str) -> Result<Vec<DiscoveredMcpTool>> {
        let plugin = self
            .plugin(plugin_id)
            .ok_or_else(|| anyhow!("unknown MCP plugin '{plugin_id}'"))?;

        Self::discover_registered_tools(plugin_id, &plugin).await
    }

    async fn discover_registered_tools(
        plugin_id: &str,
        plugin: &RegisteredPlugin,
    ) -> Result<Vec<DiscoveredMcpTool>> {
        let result = Self::list_tools(plugin_id, plugin).await;
        let mut health = plugin.health.lock().unwrap_or_else(|e| e.into_inner());
        match &result {
            Ok(tools) => {
                health.count = tools.len();
                health.schema_tokens = tools
                    .iter()
                    .map(|tool| {
                        tool.name.len()
                            + tool.description.len()
                            + tool.input_schema.to_string().len()
                    })
                    .sum::<usize>()
                    .div_ceil(4);
                health.discovery_failed = false;
            }
            Err(_) => health.discovery_failed = true,
        }
        result
    }

    async fn list_tools(
        plugin_id: &str,
        plugin: &RegisteredPlugin,
    ) -> Result<Vec<DiscoveredMcpTool>> {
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
    ///
    /// **WP-8 Hard Invariant #2:** Strictly strips all reserved orchestrator-only `feno_chat.*`
    /// tools from LLM prompt schemas in both `Mutating` and `Readonly` modes.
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
                if is_reserved_chat_tool(&tool.name) {
                    continue;
                }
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

        if is_reserved_chat_tool(remote_name) {
            bail!(
                "MCP tool '{canonical_tool_name}' is a reserved orchestrator-only chat tool and cannot be invoked by an LLM"
            );
        }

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

        let plugin = self
            .plugin(plugin_id)
            .ok_or_else(|| anyhow!("unknown MCP plugin '{plugin_id}'"))?;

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

                let discovered = Self::discover_registered_tools(plugin_id, &plugin).await?;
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

    /// Invokes a reserved orchestrator-only `feno_chat.*` system tool directly on `plugin_id`
    /// without going through LLM tool schemas (`WP-8` Hard Invariant #1).
    pub async fn call_system_tool<A, R>(
        &self,
        plugin_id: &str,
        remote_tool_name: &str,
        args: &A,
    ) -> Result<R>
    where
        A: Serialize + Sync,
        R: DeserializeOwned,
    {
        if !is_reserved_chat_tool(remote_tool_name) {
            bail!(
                "call_system_tool only permits reserved 'feno_chat.*' tools, got '{remote_tool_name}'"
            );
        }

        let plugin = self
            .plugin(plugin_id)
            .ok_or_else(|| anyhow!("unknown MCP plugin '{plugin_id}'"))?;

        let arguments =
            serde_json::to_value(args).context("failed serializing system tool arguments")?;
        let raw_result = plugin
            .transport
            .request(
                "tools/call",
                json!({
                    "name": remote_tool_name,
                    "arguments": arguments,
                }),
            )
            .await
            .map_err(|err| {
                anyhow!("failed invoking system chat tool '{plugin_id}:{remote_tool_name}': {err:#}")
            })?;

        parse_chat_tool_result(&raw_result)
    }

    pub async fn shutdown(&self) {
        for (plugin_id, plugin) in self.snapshot() {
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
    let rest = canonical_tool_name.strip_prefix("mcp.").ok_or_else(|| {
        anyhow!("invalid MCP tool name '{canonical_tool_name}' (missing 'mcp.' prefix)")
    })?;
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
