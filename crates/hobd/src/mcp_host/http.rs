use super::{HOST_MCP_PROTOCOL_VERSION, McpTransport};
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use hob_protocol::McpPluginConfig;
use reqwest::{Client, Response, StatusCode, header::CONTENT_TYPE};
use serde_json::{Value, json};
use std::{
    sync::{
        Mutex as StdMutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::Mutex as TokioMutex;

const MCP_SESSION_ID_HEADER: &str = "Mcp-Session-Id";

#[derive(Debug, Default, Clone)]
struct HttpSessionState {
    initialized: bool,
    session_id: Option<String>,
}

pub struct HttpMcpTransport {
    plugin_id: String,
    url: String,
    cfg: McpPluginConfig,
    inbound_token: Option<String>,
    client: Client,
    next_req_id: AtomicU64,
    init_lock: TokioMutex<()>,
    state: StdMutex<HttpSessionState>,
}

impl HttpMcpTransport {
    pub fn new(plugin_id: impl Into<String>, cfg: McpPluginConfig, client: Client) -> Result<Self> {
        let plugin_id = plugin_id.into();
        let url = cfg
            .url
            .as_deref()
            .map(str::trim)
            .filter(|u| !u.is_empty())
            .ok_or_else(|| {
                anyhow!("MCP HTTP plugin '{plugin_id}' requires a non-empty 'url'")
            })?
            .to_string();
        if !url.starts_with("http://") && !url.starts_with("https://") {
            bail!(
                "MCP HTTP plugin '{plugin_id}' url '{url}' must start with http:// or https://"
            );
        }

        Ok(Self {
            plugin_id,
            url,
            cfg,
            inbound_token: None,
            client,
            next_req_id: AtomicU64::new(10),
            init_lock: TokioMutex::new(()),
            state: StdMutex::new(HttpSessionState::default()),
        })
    }

    pub fn with_inbound_token(mut self, token: Option<String>) -> Self {
        self.inbound_token = token;
        self
    }

    fn resolve_bearer_token(&self) -> Result<Option<String>> {
        let Some(env_key) = self
            .cfg
            .bearer_token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Ok(None);
        };

        let token = std::env::var(env_key)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                anyhow!(
                    "MCP HTTP plugin '{}' requires bearer token environment variable '{}', which is missing or empty",
                    self.plugin_id,
                    env_key
                )
            })?;
        Ok(Some(token))
    }

    async fn post_jsonrpc(
        &self,
        payload: &Value,
        session_id: Option<&str>,
        timeout_dur: Duration,
    ) -> Result<Response> {
        let bearer = self.resolve_bearer_token()?;

        let mut req = self
            .client
            .post(&self.url)
            .timeout(timeout_dur)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream");

        for (k, v) in &self.cfg.extra_headers {
            let key = k.trim();
            if !key.is_empty() {
                req = req.header(key, v);
            }
        }

        if let Some(token) = bearer {
            req = req.header("Authorization", format!("Bearer {token}"));
        }

        if let Some(sid) = session_id.filter(|s| !s.is_empty()) {
            req = req.header(MCP_SESSION_ID_HEADER, sid);
        }

        if let Some(ref inbound_tok) = self.inbound_token {
            req = req
                .header("X-Hob-Plugin-Id", &self.plugin_id)
                .header("X-Hob-Plugin-Token", inbound_tok);
        }

        req.json(payload).send().await.with_context(|| {
            format!(
                "failed sending HTTP MCP request to '{}' (plugin '{}')",
                self.url, self.plugin_id
            )
        })
    }

    fn extract_session_header(resp: &Response) -> Option<String> {
        resp.headers()
            .get(MCP_SESSION_ID_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    }

    fn is_event_stream(resp: &Response) -> bool {
        resp.headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/event-stream"))
    }

    async fn ensure_initialized(&self) -> Result<Option<String>> {
        {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.initialized {
                return Ok(st.session_id.clone());
            }
        }

        let _guard = self.init_lock.lock().await;
        {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.initialized {
                return Ok(st.session_id.clone());
            }
        }

        let startup_timeout = Duration::from_millis(self.cfg.startup_timeout_ms);
        let init_req_id = 1_u64;
        let init_payload = json!({
            "jsonrpc": "2.0",
            "id": init_req_id,
            "method": "initialize",
            "params": {
                "protocolVersion": HOST_MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {
                    "name": "hobd",
                    "version": "0.1.0"
                }
            }
        });

        let init_resp = self
            .post_jsonrpc(&init_payload, None, startup_timeout)
            .await?;
        let status = init_resp.status();
        if !status.is_success() {
            let body = init_resp.text().await.unwrap_or_default();
            bail!(
                "MCP HTTP plugin '{}' 'initialize' failed with HTTP {}: {}",
                self.plugin_id,
                status.as_u16(),
                body.trim()
            );
        }

        let captured_sid = Self::extract_session_header(&init_resp);
        let _server_caps = self.decode_jsonrpc_response(init_resp, init_req_id).await?;

        let notif_payload = json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        });
        let notif_resp = self
            .post_jsonrpc(&notif_payload, captured_sid.as_deref(), startup_timeout)
            .await?;
        let notif_status = notif_resp.status();
        if !notif_status.is_success() {
            let body = notif_resp.text().await.unwrap_or_default();
            bail!(
                "MCP HTTP plugin '{}' 'notifications/initialized' failed with HTTP {}: {}",
                self.plugin_id,
                notif_status.as_u16(),
                body.trim()
            );
        }
        let final_sid = Self::extract_session_header(&notif_resp).or(captured_sid);

        {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.initialized = true;
            st.session_id = final_sid.clone();
        }

        Ok(final_sid)
    }

    async fn invalidate_expired_session(&self, expired_sid: &str) {
        let _guard = self.init_lock.lock().await;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.session_id.as_deref() == Some(expired_sid) {
            st.initialized = false;
            st.session_id = None;
        }
    }

    async fn decode_jsonrpc_response(&self, resp: Response, expected_id: u64) -> Result<Value> {
        if Self::is_event_stream(&resp) {
            self.decode_sse_jsonrpc_response(resp, expected_id).await
        } else {
            let raw = resp.text().await.with_context(|| {
                format!(
                    "failed reading HTTP response body from MCP plugin '{}'",
                    self.plugin_id
                )
            })?;
            let parsed: Value = serde_json::from_str(&raw).with_context(|| {
                format!(
                    "MCP HTTP plugin '{}' returned invalid JSON response",
                    self.plugin_id
                )
            })?;
            self.extract_matching_result(&parsed, expected_id)?
                .ok_or_else(|| {
                    anyhow!(
                        "MCP HTTP plugin '{}' JSON response did not include matching id {}",
                        self.plugin_id,
                        expected_id
                    )
                })
        }
    }

    async fn decode_sse_jsonrpc_response(
        &self,
        resp: Response,
        expected_id: u64,
    ) -> Result<Value> {
        let mut stream = resp.bytes_stream();
        let mut parser = SseStreamAccumulator::default();

        while let Some(chunk_res) = stream.next().await {
            let chunk: Bytes = chunk_res.with_context(|| {
                format!(
                    "SSE stream read error from MCP HTTP plugin '{}'",
                    self.plugin_id
                )
            })?;
            for data in parser.push_chunk(&chunk, false) {
                if let Some(res) = self.try_parse_sse_data_frame(&data, expected_id)? {
                    return Ok(res);
                }
            }
        }

        for data in parser.push_chunk(&[], true) {
            if let Some(res) = self.try_parse_sse_data_frame(&data, expected_id)? {
                return Ok(res);
            }
        }

        bail!(
            "MCP HTTP plugin '{}' SSE stream ended without a JSON-RPC response for id {}",
            self.plugin_id,
            expected_id
        )
    }

    fn try_parse_sse_data_frame(&self, data: &str, expected_id: u64) -> Result<Option<Value>> {
        let trimmed = data.trim();
        if trimmed.is_empty() || trimmed == "[DONE]" {
            return Ok(None);
        }
        let Ok(parsed) = serde_json::from_str::<Value>(trimmed) else {
            return Ok(None);
        };
        self.extract_matching_result(&parsed, expected_id)
    }

    fn extract_matching_result(&self, msg: &Value, expected_id: u64) -> Result<Option<Value>> {
        match msg {
            Value::Array(items) => {
                for item in items {
                    if let Some(found) = self.extract_matching_object(item, expected_id)? {
                        return Ok(Some(found));
                    }
                }
                Ok(None)
            }
            Value::Object(_) => self.extract_matching_object(msg, expected_id),
            _ => Ok(None),
        }
    }

    fn extract_matching_object(&self, obj: &Value, expected_id: u64) -> Result<Option<Value>> {
        // Ignore server->client notifications or requests embedded in the stream.
        if obj.get("method").is_some() {
            return Ok(None);
        }

        let id_matches = obj
            .get("id")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
            .is_some_and(|id| id == expected_id);

        if !id_matches {
            return Ok(None);
        }

        if let Some(err_obj) = obj.get("error")
            && !err_obj.is_null()
        {
            let code = err_obj.get("code").and_then(Value::as_i64).unwrap_or(-1);
            let message = err_obj
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown JSON-RPC error");
            bail!(
                "MCP HTTP plugin '{}' JSON-RPC error ({code}): {message}",
                self.plugin_id
            );
        }

        Ok(Some(obj.get("result").cloned().unwrap_or(Value::Null)))
    }
}

#[async_trait]
impl McpTransport for HttpMcpTransport {
    async fn request(&self, method: &str, params: Value) -> Result<Value> {
        let timeout_dur = Duration::from_millis(self.cfg.call_timeout_ms);

        for attempt in 0..2 {
            let session_id = self.ensure_initialized().await?;
            let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
            let payload = json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": method,
                "params": params,
            });

            let resp = self
                .post_jsonrpc(&payload, session_id.as_deref(), timeout_dur)
                .await?;
            let status = resp.status();

            // MCP 2025-03-26 Streamable HTTP: HTTP 404 when sending `Mcp-Session-Id` signals
            // that the remote session expired; clear cached session, re-initialize, and retry once.
            if status == StatusCode::NOT_FOUND
                && attempt == 0
                && let Some(ref used_sid) = session_id
            {
                self.invalidate_expired_session(used_sid).await;
                continue;
            }

            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                bail!(
                    "MCP HTTP plugin '{}' '{}' failed with HTTP {}: {}",
                    self.plugin_id,
                    method,
                    status.as_u16(),
                    body.trim()
                );
            }

            if session_id.is_none()
                && let Some(new_sid) = Self::extract_session_header(&resp)
            {
                let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if st.session_id.is_none() {
                    st.session_id = Some(new_sid);
                }
            }

            return self.decode_jsonrpc_response(resp, req_id).await;
        }

        bail!(
            "MCP HTTP plugin '{}' failed '{}' after session re-initialization retry",
            self.plugin_id,
            method
        )
    }

    async fn shutdown(&self) -> Result<()> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.initialized = false;
        st.session_id = None;
        Ok(())
    }
}

/// Incremental SSE frame accumulator supporting arbitrary UTF-8 multi-byte chunk splits,
/// `\r\n` / `\n` / `\r` line endings, `: comment` keep-alives, and multi-line `data:` payloads.
#[derive(Default)]
struct SseStreamAccumulator {
    buf: Vec<u8>,
    first_line: bool,
    initialized_first: bool,
    pending_data: Vec<String>,
}

impl SseStreamAccumulator {
    fn push_chunk(&mut self, chunk: &[u8], eof: bool) -> Vec<String> {
        if !self.initialized_first {
            self.first_line = true;
            self.initialized_first = true;
        }
        if !chunk.is_empty() {
            self.buf.extend_from_slice(chunk);
        }

        let mut events = Vec::new();
        while let Some(raw_line) = self.pop_line(eof) {
            if let Some(ev_data) = self.process_line(&raw_line) {
                events.push(ev_data);
            }
        }

        if eof && !self.pending_data.is_empty() {
            events.push(self.pending_data.join("\n"));
            self.pending_data.clear();
        }

        events
    }

    fn pop_line(&mut self, eof: bool) -> Option<Vec<u8>> {
        for i in 0..self.buf.len() {
            match self.buf[i] {
                b'\n' => {
                    let end = if i > 0 && self.buf[i - 1] == b'\r' {
                        i - 1
                    } else {
                        i
                    };
                    let line = self.buf[..end].to_vec();
                    self.buf.drain(..=i);
                    return Some(line);
                }
                b'\r' => {
                    if i + 1 < self.buf.len() {
                        let drain_end = if self.buf[i + 1] == b'\n' { i + 1 } else { i };
                        let line = self.buf[..i].to_vec();
                        self.buf.drain(..=drain_end);
                        return Some(line);
                    } else if eof {
                        let line = self.buf[..i].to_vec();
                        self.buf.drain(..=i);
                        return Some(line);
                    } else {
                        return None;
                    }
                }
                _ => {}
            }
        }

        if eof && !self.buf.is_empty() {
            return Some(std::mem::take(&mut self.buf));
        }
        None
    }

    fn process_line(&mut self, raw_line: &[u8]) -> Option<String> {
        let decoded = String::from_utf8_lossy(raw_line);
        let line: &str = if self.first_line {
            self.first_line = false;
            decoded.strip_prefix('\u{feff}').unwrap_or(&decoded)
        } else {
            &decoded
        };

        if line.is_empty() {
            if self.pending_data.is_empty() {
                return None;
            }
            let data = self.pending_data.join("\n");
            self.pending_data.clear();
            return Some(data);
        }

        if line.starts_with(':') {
            return None;
        }

        let (field, val) = match line.split_once(':') {
            Some((f, rest)) => (f, rest.strip_prefix(' ').unwrap_or(rest)),
            None => (line, ""),
        };

        if field == "data" {
            self.pending_data.push(val.to_string());
        }
        None
    }
}
