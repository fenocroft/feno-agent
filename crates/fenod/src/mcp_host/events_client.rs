use super::{CachedEventsEntry, McpPluginManager, McpPushFrame};
use anyhow::{Context, Result, anyhow, bail};
use feno_protocol::{
    AgentMcpAttachment, EventDescriptor, EventsListParams, EventsListResult, EventsPollParams,
    EventsPollResult, EventsStreamParams, EventsSubscribeParams, EventsSubscribeResult,
    EventsUnsubscribeParams, HEADER_MCP_NAME, METHOD_EVENTS_LIST, METHOD_EVENTS_POLL,
    METHOD_EVENTS_SUBSCRIBE, METHOD_EVENTS_UNSUBSCRIBE, canonicalize_json, events_extension_meta,
    inject_events_extension_meta, validate_event_arguments_schema,
};
use serde_json::Value;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

const MAX_EVENTS_LIST_PAGES: usize = 32;

impl McpPluginManager {
    /// Returns `true` if `plugin_id` advertises SEP-3415 `io.modelcontextprotocol/events`.
    ///
    /// Uses the `initialize` server capabilities advertised by `StdioMcpTransport` / `HttpMcpTransport`
    /// without issuing extra unsupported RPC calls to legacy non-events MCP plugins.
    pub async fn plugin_supports_events(&self, plugin_id: &str) -> bool {
        let Some(plugin) = self.plugins.get(plugin_id) else {
            return false;
        };

        if let Some(cached) = *plugin
            .events_supported
            .lock()
            .unwrap_or_else(|e| e.into_inner())
        {
            return cached;
        }

        if plugin.transport.ensure_connected().await.is_err() {
            return false;
        }

        let supported = match plugin.transport.advertises_events_extension() {
            Some(flag) => flag,
            None => self.events_list(plugin_id).await.is_ok(),
        };

        *plugin
            .events_supported
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(supported);
        supported
    }

    /// Returns `true` if at least one MCP plugin attached to an agent supports
    /// `io.modelcontextprotocol/events`.
    pub async fn agent_has_events_capable_plugin(
        &self,
        attachments: &[AgentMcpAttachment],
    ) -> bool {
        for att in attachments {
            if self.plugin_supports_events(&att.plugin).await {
                return true;
            }
        }
        false
    }

    /// Discovers SEP-3415 `EventDescriptor`s via `events/list` (following `nextCursor` pagination
    /// up to `MAX_EVENTS_LIST_PAGES`) and caches canonicalized schemas for `schema_cache_ttl_sec`.
    pub async fn events_list(&self, plugin_id: &str) -> Result<Vec<EventDescriptor>> {
        let plugin = self
            .plugins
            .get(plugin_id)
            .ok_or_else(|| anyhow!("unknown MCP plugin '{plugin_id}'"))?;

        let ttl = Duration::from_secs(plugin.cfg.schema_cache_ttl_sec);
        if !ttl.is_zero()
            && let Some(cached) = plugin
                .events_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
            && Instant::now() < cached.expires_at
        {
            return Ok(cached.events.clone());
        }

        let _discover_guard = plugin.events_discovery_lock.lock().await;
        if !ttl.is_zero()
            && let Some(cached) = plugin
                .events_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
            && Instant::now() < cached.expires_at
        {
            return Ok(cached.events.clone());
        }

        let mut discovered = Vec::new();
        let mut cursor: Option<String> = None;

        for page in 0..MAX_EVENTS_LIST_PAGES {
            let params = EventsListParams {
                cursor: cursor.clone(),
                meta: events_extension_meta(),
            };
            let params_val = inject_events_extension_meta(
                serde_json::to_value(&params).context("failed serializing EventsListParams")?,
            );

            let res = plugin
                .transport
                .request(METHOD_EVENTS_LIST, params_val)
                .await
                .with_context(|| {
                    format!("failed discovering events from MCP plugin '{plugin_id}'")
                })?;

            let parsed: EventsListResult = serde_json::from_value(res).with_context(|| {
                format!("MCP plugin '{plugin_id}' returned malformed events/list result")
            })?;

            for mut desc in parsed.events {
                if desc.name.trim().is_empty() {
                    continue;
                }
                desc.name = desc.name.trim().to_string();
                desc.input_schema = canonicalize_json(desc.input_schema);
                discovered.push(desc);
            }

            let next_cursor = parsed
                .next_cursor
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());

            match next_cursor {
                None => break,
                Some(next) => {
                    if cursor.as_deref() == Some(next.as_str()) {
                        bail!(
                            "MCP plugin '{plugin_id}' returned repeating nextCursor '{next}' in events/list"
                        );
                    }
                    if page + 1 == MAX_EVENTS_LIST_PAGES {
                        bail!(
                            "MCP plugin '{plugin_id}' exceeded maximum events/list pagination depth ({MAX_EVENTS_LIST_PAGES} pages)"
                        );
                    }
                    cursor = Some(next);
                }
            }
        }

        *plugin
            .events_supported
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(true);

        if !ttl.is_zero() {
            *plugin
                .events_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(CachedEventsEntry {
                events: discovered.clone(),
                expires_at: Instant::now() + ttl,
            });
        }

        Ok(discovered)
    }

    /// Verifies `event_name` exists in `events/list` on `plugin_id` and validates `args` against
    /// its JSON Schema `inputSchema` (`WP-9` Section 5.1).
    pub async fn validate_event_subscription(
        &self,
        plugin_id: &str,
        event_name: &str,
        args: &Value,
    ) -> Result<EventDescriptor> {
        let descriptors = self.events_list(plugin_id).await?;
        let desc = descriptors
            .into_iter()
            .find(|d| d.name == event_name)
            .ok_or_else(|| {
                anyhow!(
                    "MCP plugin '{plugin_id}' does not advertise event '{event_name}' in events/list"
                )
            })?;

        validate_event_arguments_schema(&desc.input_schema, args).with_context(|| {
            format!(
                "invalid filter arguments for MCP event '{plugin_id}:{event_name}'"
            )
        })?;

        Ok(desc)
    }

    /// Invokes SEP-3415 `events/poll`, injecting `_meta.capabilities.extensions["io.modelcontextprotocol/events"]`
    /// and attaching `Mcp-Name: <event_name>` on Streamable HTTP transports.
    pub async fn events_poll(
        &self,
        plugin_id: &str,
        params: &EventsPollParams,
    ) -> Result<EventsPollResult> {
        let plugin = self
            .plugins
            .get(plugin_id)
            .ok_or_else(|| anyhow!("unknown MCP plugin '{plugin_id}'"))?;

        let params_val = inject_events_extension_meta(
            serde_json::to_value(params).context("failed serializing EventsPollParams")?,
        );
        let res = plugin
            .transport
            .request_with_headers(
                METHOD_EVENTS_POLL,
                params_val,
                &[(HEADER_MCP_NAME, params.name.as_str())],
            )
            .await
            .with_context(|| {
                format!(
                    "events/poll failed on MCP plugin '{plugin_id}' for event '{}'",
                    params.name
                )
            })?;

        serde_json::from_value(res).with_context(|| {
            format!("MCP plugin '{plugin_id}' returned malformed events/poll result")
        })
    }

    /// Opens a SEP-3415 `events/stream` push receiver (`notifications/events/active` +
    /// `notifications/events/event`), attaching `Mcp-Name: <event_name>` on Streamable HTTP.
    pub async fn events_stream(
        &self,
        plugin_id: &str,
        params: &EventsStreamParams,
    ) -> Result<mpsc::Receiver<Result<McpPushFrame>>> {
        let plugin = self
            .plugins
            .get(plugin_id)
            .ok_or_else(|| anyhow!("unknown MCP plugin '{plugin_id}'"))?;

        plugin
            .transport
            .open_events_stream(params.clone())
            .await
            .with_context(|| {
                format!(
                    "events/stream failed on MCP plugin '{plugin_id}' for event '{}'",
                    params.name
                )
            })
    }

    /// Invokes SEP-3415 `events/subscribe` for Standard Webhooks delivery, attaching
    /// `Mcp-Name: <event_name>` on Streamable HTTP.
    pub async fn events_subscribe(
        &self,
        plugin_id: &str,
        params: &EventsSubscribeParams,
    ) -> Result<EventsSubscribeResult> {
        let plugin = self
            .plugins
            .get(plugin_id)
            .ok_or_else(|| anyhow!("unknown MCP plugin '{plugin_id}'"))?;

        let params_val = inject_events_extension_meta(
            serde_json::to_value(params).context("failed serializing EventsSubscribeParams")?,
        );
        let res = plugin
            .transport
            .request_with_headers(
                METHOD_EVENTS_SUBSCRIBE,
                params_val,
                &[(HEADER_MCP_NAME, params.name.as_str())],
            )
            .await
            .with_context(|| {
                format!(
                    "events/subscribe failed on MCP plugin '{plugin_id}' for event '{}'",
                    params.name
                )
            })?;

        serde_json::from_value(res).with_context(|| {
            format!("MCP plugin '{plugin_id}' returned malformed events/subscribe result")
        })
    }

    /// Invokes SEP-3415 `events/unsubscribe`, attaching `Mcp-Name: <event_name>` on Streamable HTTP.
    pub async fn events_unsubscribe(
        &self,
        plugin_id: &str,
        params: &EventsUnsubscribeParams,
    ) -> Result<()> {
        let plugin = self
            .plugins
            .get(plugin_id)
            .ok_or_else(|| anyhow!("unknown MCP plugin '{plugin_id}'"))?;

        let params_val = inject_events_extension_meta(
            serde_json::to_value(params).context("failed serializing EventsUnsubscribeParams")?,
        );
        let _ = plugin
            .transport
            .request_with_headers(
                METHOD_EVENTS_UNSUBSCRIBE,
                params_val,
                &[(HEADER_MCP_NAME, params.name.as_str())],
            )
            .await
            .with_context(|| {
                format!(
                    "events/unsubscribe failed on MCP plugin '{plugin_id}' for event '{}'",
                    params.name
                )
            })?;

        Ok(())
    }
}
