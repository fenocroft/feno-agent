use super::managed::{ManagedEnv, resolve};
use super::{HOST_MCP_PROTOCOL_VERSION, McpPushFrame, McpRpcError, McpTransport};
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use feno_protocol::{
    EventsActiveNotificationParams, EventsOccurrenceNotificationParams, EventsStreamParams,
    HEADER_MCP_NAME, MCP_EVENTS_EXTENSION_ID, METHOD_EVENTS_STREAM, McpPluginConfig,
    NOTIFICATION_EVENTS_ACTIVE, NOTIFICATION_EVENTS_EVENT, inject_events_extension_meta,
};
use reqwest::{Client, Response, StatusCode, header::CONTENT_TYPE};
use serde_json::{Value, json};
use std::{
    sync::{
        Mutex as StdMutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex as TokioMutex, mpsc};

const MCP_SESSION_ID_HEADER: &str = "Mcp-Session-Id";

#[derive(Debug, Default, Clone)]
struct HttpSessionState {
    initialized: bool,
    session_id: Option<String>,
    events_supported: Option<bool>,
}

pub struct HttpMcpTransport {
    plugin_id: String,
    url: String,
    cfg: McpPluginConfig,
    inbound_token: Option<String>,
    managed_env: ManagedEnv,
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
            managed_env: ManagedEnv::default(),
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

    pub(super) fn with_managed_env(mut self, env: ManagedEnv) -> Self {
        self.managed_env = env;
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

        let token = resolve(&self.managed_env, env_key)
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
        extra_headers: &[(&str, &str)],
        body_timeout: Option<Duration>,
        connect_header_timeout: Duration,
    ) -> Result<Response> {
        let bearer = self.resolve_bearer_token()?;

        let mut req = self
            .client
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream");

        if let Some(dur) = body_timeout {
            req = req.timeout(dur);
        }

        for (k, v) in &self.cfg.extra_headers {
            let key = k.trim();
            if !key.is_empty() {
                req = req.header(key, v);
            }
        }

        for (k, v) in extra_headers {
            let key = k.trim();
            if !key.is_empty() {
                req = req.header(key, *v);
            }
        }

        if let Some(token) = bearer {
            req = req.bearer_auth(token);
        }

        if let Some(sid) = session_id.filter(|s| !s.is_empty()) {
            req = req.header(MCP_SESSION_ID_HEADER, sid);
        }

        if let Some(ref inbound_tok) = self.inbound_token {
            req = req
                .header("X-Feno-Plugin-Id", &self.plugin_id)
                .header("X-Feno-Plugin-Token", inbound_tok);
        }

        let send_fut = req.json(payload).send();
        match tokio::time::timeout(connect_header_timeout, send_fut).await {
            Ok(res) => res.with_context(|| {
                format!(
                    "failed sending HTTP MCP request to '{}' (plugin '{}')",
                    self.url, self.plugin_id
                )
            }),
            Err(_) => bail!(
                "timed out after {}ms waiting for HTTP MCP response headers from '{}' (plugin '{}')",
                connect_header_timeout.as_millis(),
                self.url,
                self.plugin_id
            ),
        }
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
                "capabilities": {
                    "extensions": {
                        MCP_EVENTS_EXTENSION_ID: {}
                    }
                },
                "clientInfo": {
                    "name": "fenod",
                    "version": "0.1.0"
                }
            }
        });

        let init_resp = self
            .post_jsonrpc(
                &init_payload,
                None,
                &[],
                Some(startup_timeout),
                startup_timeout,
            )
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
        let server_caps = self.decode_jsonrpc_response(init_resp, init_req_id).await?;
        let has_events = server_caps
            .get("capabilities")
            .and_then(|c| c.get("extensions"))
            .and_then(|e| e.get(MCP_EVENTS_EXTENSION_ID))
            .is_some();

        let notif_payload = json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        });
        let notif_resp = self
            .post_jsonrpc(
                &notif_payload,
                captured_sid.as_deref(),
                &[],
                Some(startup_timeout),
                startup_timeout,
            )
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
            st.events_supported = Some(has_events);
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
                .unwrap_or("unknown JSON-RPC error")
                .to_string();
            return Err(anyhow::Error::new(McpRpcError {
                transport_label: "HTTP",
                plugin_id: self.plugin_id.clone(),
                code,
                message,
            }));
        }

        Ok(Some(obj.get("result").cloned().unwrap_or(Value::Null)))
    }

    fn dispatch_push_jsonrpc_object(
        plugin_id: &str,
        expected_id: u64,
        obj: &Value,
        out_frames: &mut Vec<Result<McpPushFrame>>,
    ) -> bool {
        if let Some(method) = obj.get("method").and_then(Value::as_str) {
            if method == NOTIFICATION_EVENTS_ACTIVE {
                if let Some(params_val) = obj.get("params")
                    && let Ok(p) =
                        serde_json::from_value::<EventsActiveNotificationParams>(params_val.clone())
                {
                    out_frames.push(Ok(McpPushFrame::Active(p)));
                }
            } else if method == NOTIFICATION_EVENTS_EVENT
                && let Some(params_val) = obj.get("params")
                && let Ok(p) =
                    serde_json::from_value::<EventsOccurrenceNotificationParams>(params_val.clone())
            {
                out_frames.push(Ok(McpPushFrame::Occurrence(p)));
            }
            return false;
        }

        let id_matches = obj
            .get("id")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
            .is_some_and(|id| id == expected_id);

        if id_matches
            && let Some(err_obj) = obj.get("error")
            && !err_obj.is_null()
        {
            let code = err_obj.get("code").and_then(Value::as_i64).unwrap_or(-1);
            let message = err_obj
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown JSON-RPC error")
                .to_string();
            out_frames.push(Err(anyhow::Error::new(McpRpcError {
                transport_label: "HTTP",
                plugin_id: plugin_id.to_string(),
                code,
                message,
            })));
            return true;
        }

        false
    }

    fn parse_push_frames_from_value(
        plugin_id: &str,
        expected_id: u64,
        val: &Value,
    ) -> (Vec<Result<McpPushFrame>>, bool) {
        let mut out = Vec::new();
        let mut stop = false;
        match val {
            Value::Array(items) => {
                for item in items {
                    if Self::dispatch_push_jsonrpc_object(plugin_id, expected_id, item, &mut out) {
                        stop = true;
                        break;
                    }
                }
            }
            Value::Object(_) => {
                stop = Self::dispatch_push_jsonrpc_object(plugin_id, expected_id, val, &mut out);
            }
            _ => {}
        }
        (out, stop)
    }
}

#[async_trait]
impl McpTransport for HttpMcpTransport {
    async fn ensure_connected(&self) -> Result<()> {
        let _ = self.ensure_initialized().await?;
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .initialized
    }

    fn advertises_events_extension(&self) -> Option<bool> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .events_supported
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value> {
        self.request_with_headers(method, params, &[]).await
    }

    async fn request_with_headers(
        &self,
        method: &str,
        params: Value,
        extra_headers: &[(&str, &str)],
    ) -> Result<Value> {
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
                .post_jsonrpc(
                    &payload,
                    session_id.as_deref(),
                    extra_headers,
                    Some(timeout_dur),
                    timeout_dur,
                )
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

    async fn open_events_stream(
        &self,
        params: EventsStreamParams,
    ) -> Result<mpsc::Receiver<Result<McpPushFrame>>> {
        let connect_timeout = Duration::from_millis(self.cfg.call_timeout_ms);
        let event_name = params.name.clone();
        let params_val = inject_events_extension_meta(
            serde_json::to_value(&params).context("failed serializing EventsStreamParams")?,
        );

        for attempt in 0..2 {
            let session_id = self.ensure_initialized().await?;
            let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
            let payload = json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": METHOD_EVENTS_STREAM,
                "params": params_val,
            });

            let resp = self
                .post_jsonrpc(
                    &payload,
                    session_id.as_deref(),
                    &[(HEADER_MCP_NAME, event_name.as_str())],
                    None,
                    connect_timeout,
                )
                .await?;
            let status = resp.status();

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
                    "MCP HTTP plugin '{}' 'events/stream' failed with HTTP {}: {}",
                    self.plugin_id,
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

            if !Self::is_event_stream(&resp) {
                let raw = resp.text().await.with_context(|| {
                    format!(
                        "failed reading events/stream JSON response from MCP plugin '{}'",
                        self.plugin_id
                    )
                })?;
                let parsed: Value = serde_json::from_str(&raw).with_context(|| {
                    format!(
                        "MCP HTTP plugin '{}' returned invalid JSON for events/stream",
                        self.plugin_id
                    )
                })?;
                // Check for immediate JSON-RPC error (e.g. -32023 InvalidCursor or -32020 HeaderMismatch)
                let _ = self.extract_matching_result(&parsed, req_id)?;

                let (frames, _) =
                    Self::parse_push_frames_from_value(&self.plugin_id, req_id, &parsed);
                let (tx, rx) = mpsc::channel(frames.len().max(1));
                for frame in frames {
                    let _ = tx.send(frame).await;
                }
                return Ok(rx);
            }

            let (tx, rx) = mpsc::channel::<Result<McpPushFrame>>(256);
            let plugin_id = self.plugin_id.clone();

            tokio::spawn(async move {
                let mut stream = resp.bytes_stream();
                let mut parser = SseStreamAccumulator::default();

                loop {
                    tokio::select! {
                        biased;
                        () = tx.closed() => break,
                        chunk_opt = stream.next() => {
                            let Some(chunk_res) = chunk_opt else {
                                for data in parser.push_chunk(&[], true) {
                                    let trimmed = data.trim();
                                    if trimmed.is_empty() || trimmed == "[DONE]" {
                                        continue;
                                    }
                                    if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                                        let (frames, _) = Self::parse_push_frames_from_value(&plugin_id, req_id, &parsed);
                                        for frame in frames {
                                            if tx.send(frame).await.is_err() {
                                                return;
                                            }
                                        }
                                    }
                                }
                                break;
                            };

                            match chunk_res {
                                Ok(chunk) => {
                                    for data in parser.push_chunk(&chunk, false) {
                                        let trimmed = data.trim();
                                        if trimmed.is_empty() || trimmed == "[DONE]" {
                                            continue;
                                        }
                                        if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                                            let (frames, stop) = Self::parse_push_frames_from_value(&plugin_id, req_id, &parsed);
                                            for frame in frames {
                                                if tx.send(frame).await.is_err() {
                                                    return;
                                                }
                                            }
                                            if stop {
                                                return;
                                            }
                                        }
                                    }
                                }
                                Err(err) => {
                                    let _ = tx.send(Err(anyhow!(
                                        "SSE events/stream read error from MCP HTTP plugin '{plugin_id}': {err}"
                                    ))).await;
                                    break;
                                }
                            }
                        }
                    }
                }
            });

            return Ok(rx);
        }

        bail!(
            "MCP HTTP plugin '{}' failed 'events/stream' after session re-initialization retry",
            self.plugin_id
        )
    }

    async fn shutdown(&self) -> Result<()> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.initialized = false;
        st.session_id = None;
        st.events_supported = None;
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
