use super::{McpPushFrame, McpTransport, extract_mcp_rpc_error};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use feno_protocol::EventsStreamParams;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub(super) type ManagedEnv = Arc<BTreeMap<String, String>>;

pub(super) fn resolve(env: &ManagedEnv, key: &str) -> Option<String> {
    env.get(key).cloned().or_else(|| std::env::var(key).ok())
}

pub(super) fn contains_secret(text: &str, env: &ManagedEnv) -> bool {
    env.values().any(|value| {
        let value = value.trim();
        !value.is_empty() && text.contains(value)
    })
}

pub(super) fn redact(text: &mut String, env: &ManagedEnv) {
    if contains_secret(text, env) {
        *text = "[REDACTED]".to_owned();
    }
}

pub(super) fn json_contains_secret(value: &Value, env: &ManagedEnv) -> bool {
    if env.is_empty() {
        return false;
    }
    match value {
        Value::String(text) => contains_secret(text, env),
        Value::Array(items) => items.iter().any(|item| json_contains_secret(item, env)),
        Value::Object(fields) => fields
            .iter()
            .any(|(key, value)| contains_secret(key, env) || json_contains_secret(value, env)),
        _ => false,
    }
}

pub(super) fn redact_json(value: &mut Value, env: &ManagedEnv) {
    if env.is_empty() {
        return;
    }
    match value {
        Value::String(text) => redact(text, env),
        Value::Array(items) => items.iter_mut().for_each(|item| redact_json(item, env)),
        Value::Object(fields) => {
            fields.retain(|key, item| {
                redact_json(item, env);
                !contains_secret(key, env)
            });
        }
        _ => {}
    }
}

fn sanitize_frame(mut frame: McpPushFrame, env: &ManagedEnv) -> Result<McpPushFrame> {
    if env.is_empty() {
        return Ok(frame);
    }
    // IDs and cursors drive deduplication and replay. A shared replacement
    // marker would merge unrelated events, so reject tainted metadata.
    let metadata = match &mut frame {
        McpPushFrame::Active(active) => serde_json::to_value(active)?,
        McpPushFrame::Occurrence(event) => {
            redact_json(&mut event.occurrence.data, env);
            serde_json::to_value(event)?
        }
    };
    if json_contains_secret(&metadata, env) {
        return Err(anyhow!("MCP event metadata contained a managed credential"));
    }
    Ok(frame)
}

fn redact_error(err: anyhow::Error, env: &ManagedEnv) -> anyhow::Error {
    if env.is_empty() {
        return err;
    }
    let original = format!("{err:#}");
    if !contains_secret(&original, env) {
        return err;
    }
    if let Some(rpc) = extract_mcp_rpc_error(&err) {
        let mut rpc = rpc.clone();
        redact(&mut rpc.message, env);
        return rpc.into();
    }
    anyhow!("MCP request failed; error contained a managed credential")
}

pub(super) struct ManagedTransport {
    transport: Arc<dyn McpTransport>,
    env: ManagedEnv,
    retired: CancellationToken,
    last_error: Mutex<Option<&'static str>>,
}

impl ManagedTransport {
    pub(super) fn new(transport: Arc<dyn McpTransport>, env: ManagedEnv) -> Self {
        Self {
            transport,
            env,
            retired: CancellationToken::new(),
            last_error: Mutex::new(None),
        }
    }

    async fn run<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        let result = tokio::select! {
            biased;
            () = self.retired.cancelled() => return Err(anyhow!("MCP plugin was reloaded")),
            result = operation => result,
        };
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) =
            result.as_ref().err().map(|_| "MCP request failed");
        result.map_err(|err| redact_error(err, &self.env))
    }
}

#[async_trait]
impl McpTransport for ManagedTransport {
    async fn ensure_connected(&self) -> Result<()> {
        self.run(self.transport.ensure_connected()).await
    }

    fn is_connected(&self) -> bool {
        !self.retired.is_cancelled() && self.transport.is_connected()
    }

    fn last_error(&self) -> Option<&'static str> {
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn advertises_events_extension(&self) -> Option<bool> {
        self.transport.advertises_events_extension()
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
        let mut value = self
            .run(
                self.transport
                    .request_with_headers(method, params, extra_headers),
            )
            .await?;
        redact_json(&mut value, &self.env);
        Ok(value)
    }

    async fn open_events_stream(
        &self,
        params: EventsStreamParams,
    ) -> Result<mpsc::Receiver<Result<McpPushFrame>>> {
        let mut incoming = self.run(self.transport.open_events_stream(params)).await?;
        let (tx, rx) = mpsc::channel(256);
        let retired = self.retired.clone();
        let env = self.env.clone();
        tokio::spawn(async move {
            let forward = async {
                while let Some(frame) = incoming.recv().await {
                    let frame = frame
                        .and_then(|frame| sanitize_frame(frame, &env))
                        .map_err(|err| redact_error(err, &env));
                    if tx.send(frame).await.is_err() {
                        break;
                    }
                }
            };
            tokio::select! {
                () = retired.cancelled() => {},
                () = tx.closed() => {},
                () = forward => {},
            }
        });
        Ok(rx)
    }

    async fn shutdown(&self) -> Result<()> {
        self.retired.cancel();
        self.transport.shutdown().await
    }
}

#[cfg(test)]
mod tests {
    use super::{ManagedEnv, McpPushFrame, sanitize_frame};
    use crate::mcp_host::{McpPluginManager, secrets};
    use axum::{
        Json, Router,
        http::{HeaderMap, StatusCode, header},
        response::{IntoResponse, Response},
        routing::post,
    };
    use feno_protocol::{McpPluginConfig, paths::PlatformPaths};
    use serde_json::{Value, json};
    use std::collections::BTreeMap;

    #[test]
    fn stream_rejects_tainted_identifiers_and_redacts_payloads() {
        let secret = "managed-test-credential";
        let env = ManagedEnv::new(BTreeMap::from([("TOKEN".into(), secret.into())]));
        for field in ["cursor", "subscriptionId", "name"] {
            let mut active = json!({"cursor": "cursor-1"});
            active[field] = json!(secret);
            let frame = McpPushFrame::Active(serde_json::from_value(active).unwrap());
            let err = sanitize_frame(frame, &env).unwrap_err();
            assert!(!err.to_string().contains(secret));
        }
        let event = json!({
            "subscriptionId": "sub",
            "occurrence": {"name":"update","eventId":"1","data":{"nested":[secret]}}
        });
        let parse = |v| McpPushFrame::Occurrence(serde_json::from_value(v).unwrap());
        for field in ["eventId", "timestamp", "cursor", "name"] {
            let mut bad = event.clone();
            bad["occurrence"][field] = json!(format!("prefix-{secret}"));
            assert!(sanitize_frame(parse(bad), &env).is_err());
        }
        let mut bad = event.clone();
        bad["subscriptionId"] = json!(secret);
        assert!(sanitize_frame(parse(bad), &env).is_err());
        let McpPushFrame::Occurrence(clean) = sanitize_frame(parse(event), &env).unwrap() else {
            panic!("unexpected frame")
        };
        assert_eq!(clean.occurrence.data["nested"][0], "[REDACTED]");
    }

    async fn mcp(headers: HeaderMap, Json(request): Json<Value>) -> Response {
        let (session, tool) = match headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
        {
            Some("Bearer wp23-old-test-token") => ("old-session", "old_tool"),
            Some("Bearer wp23-new-test-token") => ("new-session", "new_tool"),
            _ => return StatusCode::UNAUTHORIZED.into_response(),
        };
        let previous = headers.get("mcp-session-id").and_then(|v| v.to_str().ok());
        let result = match request["method"].as_str() {
            Some("initialize") if previous.is_none() => json!({"capabilities": {}}),
            Some("notifications/initialized") if previous == Some(session) => {
                return StatusCode::ACCEPTED.into_response();
            }
            Some("tools/list") if previous == Some(session) => json!({"tools": [{"name": tool}]}),
            _ => return StatusCode::BAD_REQUEST.into_response(),
        };
        (
            [("mcp-session-id", session)],
            Json(json!({
                "jsonrpc": "2.0", "id": request["id"], "result": result,
            })),
        )
            .into_response()
    }

    #[tokio::test]
    async fn http_reload_reinitializes_session_with_new_bearer() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().route("/", post(mcp)))
                .await
                .unwrap();
        });
        let directory = tempfile::tempdir().unwrap();
        let paths = PlatformPaths {
            config_dir: directory.path().join("config"),
            data_dir: directory.path().join("data"),
            share_dir: directory.path().join("share"),
            socket_dir: directory.path().join("socket"),
        };
        let key = "FENO_WP23_HTTP_TEST_TOKEN";
        let config: McpPluginConfig = serde_json::from_value(json!({
            "transport": "http", "url": format!("http://{addr}"), "bearer_token_env": key,
        }))
        .unwrap();
        secrets::write(
            &paths.config_dir.join("secrets.env"),
            &BTreeMap::from([(key.into(), "wp23-old-test-token".into())]),
        )
        .unwrap();
        let manager = McpPluginManager::from_configs(
            &BTreeMap::from([("http_test".into(), config.clone())]),
            reqwest::Client::builder().no_proxy().build().unwrap(),
        )
        .unwrap()
        .with_control_paths(paths.config_file(), &paths)
        .unwrap();
        assert_eq!(
            manager.discover_tools("http_test").await.unwrap()[0].name,
            "old_tool"
        );

        let old = manager.plugin("http_test").unwrap();
        manager
            .reload_plugin(
                "http_test",
                &config,
                &BTreeMap::from([(key.into(), "wp23-new-test-token".into())]),
            )
            .await
            .unwrap();
        assert!(old.transport.ensure_connected().await.is_err());
        assert_eq!(
            manager.discover_tools("http_test").await.unwrap()[0].name,
            "new_tool"
        );
        manager.shutdown().await;
        server.abort();
    }
}
