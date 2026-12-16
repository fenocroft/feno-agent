use crate::sse::{BoxByteStream, BoxEventStream, into_sse_event_stream};
use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use futures_util::StreamExt;
use feno_protocol::{
    ApprovalDecisionRequest, ApprovalDecisionResponse, CancelRunResponse, CreateRoutineRequest,
    FireRoutineRequest, FireRoutineResponse, HealthResponse, ListApprovalsResponse,
    ListRoutinesQuery, ListRoutinesResponse, ListRunsQuery, ListRunsResponse, PostEventRequest,
    PostEventResponse, RoutineDetailResponse, RoutineMutationResponse, RoutineSummaryDto,
    RunDetailResponse, SteerRequest, SteerResponse,
    ui_api::{
        DaemonConfigResponse, InstallAcpAgentRequest, InstallAcpAgentResponse,
        ListAcpRegistryResponse, ListDiscoveredModelsResponse, ProviderModelsDiscoveryDto,
    },
};
use http::{Method, Request, header};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
};
use tokio::net::UnixStream;

/// Resolved transport target for talking to `fenod`'s control plane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlEndpoint {
    Unix {
        path: PathBuf,
        bearer_token: Option<String>,
    },
    Http {
        base_url: String,
        bearer_token: Option<String>,
    },
}

/// Resolves the local socket using the platform runtime directory and FENO overrides.
pub fn default_control_socket_path() -> PathBuf {
    default_control_socket_path_with_env(|k| std::env::var(k).ok())
}

pub fn default_control_socket_path_with_env<F>(get_env: F) -> PathBuf
where
    F: Fn(&str) -> Option<String>,
{
    feno_protocol::paths::PlatformPaths::control_socket_with_env(|key| {
        get_env(key).map(|val| val.trim().into())
    })
}

/// Resolves the [`ControlEndpoint`] from explicit CLI options and environment variables.
///
/// Precedence:
/// 1. `--url` or `$FENO_URL` -> TCP HTTP/HTTPS (attaching `Authorization: Bearer <token>` if `--token` or `$FENOD_CONTROL_TOKEN` is set).
/// 2. `--socket`, `$FENO_SOCKET`, or the platform runtime directory -> Unix domain socket.
pub fn resolve_endpoint(
    socket: Option<PathBuf>,
    url: Option<String>,
    token: Option<String>,
) -> Result<ControlEndpoint> {
    resolve_endpoint_with_env(socket, url, token, |k| std::env::var(k).ok())
}

pub fn resolve_endpoint_with_env<F>(
    socket: Option<PathBuf>,
    url: Option<String>,
    token: Option<String>,
    get_env: F,
) -> Result<ControlEndpoint>
where
    F: Fn(&str) -> Option<String>,
{
    let resolved_url = url
        .or_else(|| get_env("FENO_URL"))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let resolved_token = token
        .or_else(|| get_env("FENOD_CONTROL_TOKEN"))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    if let Some(raw_url) = resolved_url {
        if !raw_url.starts_with("http://") && !raw_url.starts_with("https://") {
            bail!("invalid control URL '{raw_url}': expected 'http://' or 'https://' scheme");
        }
        let base_url = raw_url.trim_end_matches('/').to_string();
        return Ok(ControlEndpoint::Http {
            base_url,
            bearer_token: resolved_token,
        });
    }

    let path = socket
        .filter(|p| !p.as_os_str().is_empty())
        .or_else(|| {
            get_env("FENO_SOCKET")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
        })
        .unwrap_or_else(|| default_control_socket_path_with_env(&get_env));

    Ok(ControlEndpoint::Unix {
        path,
        bearer_token: resolved_token,
    })
}

/// Dual-transport HTTP + SSE client for `fenod`.
#[derive(Debug, Clone)]
pub struct ControlClient {
    endpoint: ControlEndpoint,
    http_client: Arc<OnceLock<std::result::Result<reqwest::Client, reqwest::Error>>>,
}

impl ControlClient {
    pub fn new(endpoint: ControlEndpoint) -> Self {
        Self {
            endpoint,
            http_client: Arc::new(OnceLock::new()),
        }
    }

    fn http_client(&self) -> Result<&reqwest::Client> {
        self.http_client
            .get_or_init(|| reqwest::Client::builder().build())
            .as_ref()
            .map_err(|err| anyhow!("initializing HTTP control client: {err:#}"))
    }

    pub fn from_options(
        socket: Option<PathBuf>,
        url: Option<String>,
        token: Option<String>,
    ) -> Result<Self> {
        Ok(Self::new(resolve_endpoint(socket, url, token)?))
    }

    pub fn unix(path: impl Into<PathBuf>) -> Self {
        Self::new(ControlEndpoint::Unix {
            path: path.into(),
            bearer_token: None,
        })
    }

    pub fn http(base_url: impl Into<String>, bearer_token: Option<String>) -> Result<Self> {
        let raw = base_url.into();
        let trimmed = raw.trim();
        if !trimmed.starts_with("http://") && !trimmed.starts_with("https://") {
            bail!("invalid control URL '{trimmed}': expected 'http://' or 'https://' scheme");
        }
        Ok(Self::new(ControlEndpoint::Http {
            base_url: trimmed.trim_end_matches('/').to_string(),
            bearer_token: bearer_token.filter(|t| !t.trim().is_empty()),
        }))
    }

    pub fn endpoint(&self) -> &ControlEndpoint {
        &self.endpoint
    }

    /// `GET /v1/health`
    pub async fn health(&self) -> Result<HealthResponse> {
        self.request_json::<(), HealthResponse>(Method::GET, "/v1/health", None)
            .await
    }

    /// `POST /v1/events`
    pub async fn post_event(&self, req: &PostEventRequest) -> Result<PostEventResponse> {
        self.request_json(Method::POST, "/v1/events", Some(req))
            .await
    }

    /// `GET /v1/runs`
    pub async fn list_runs(&self, query: &ListRunsQuery) -> Result<ListRunsResponse> {
        let mut params = Vec::new();
        if let Some(agent_id) = query.agent_id.as_deref() {
            params.push(format!("agent_id={}", encode_uri_component(agent_id)));
        }
        if let Some(state) = query.state.as_deref() {
            params.push(format!("state={}", encode_uri_component(state)));
        }
        if let Some(mode) = query.mode.as_deref() {
            params.push(format!("mode={}", encode_uri_component(mode)));
        }
        if let Some(cursor) = query.cursor.as_deref() {
            params.push(format!("cursor={}", encode_uri_component(cursor)));
        }
        if let Some(limit) = query.limit {
            params.push(format!("limit={limit}"));
        }

        let path = if params.is_empty() {
            "/v1/runs".to_string()
        } else {
            format!("/v1/runs?{}", params.join("&"))
        };

        self.request_json::<(), ListRunsResponse>(Method::GET, &path, None)
            .await
    }

    /// `GET /v1/runs/{id}`
    pub async fn get_run(&self, run_id: &str) -> Result<RunDetailResponse> {
        let path = format!("/v1/runs/{}", encode_uri_component(run_id));
        self.request_json::<(), RunDetailResponse>(Method::GET, &path, None)
            .await
    }

    /// `POST /v1/runs/{id}/cancel`
    pub async fn cancel_run(&self, run_id: &str) -> Result<CancelRunResponse> {
        let path = format!("/v1/runs/{}/cancel", encode_uri_component(run_id));
        self.request_json::<(), CancelRunResponse>(Method::POST, &path, None)
            .await
    }

    /// `POST /v1/runs/{id}/steer`
    pub async fn steer_run(&self, run_id: &str, req: &SteerRequest) -> Result<SteerResponse> {
        let path = format!("/v1/runs/{}/steer", encode_uri_component(run_id));
        self.request_json(Method::POST, &path, Some(req)).await
    }

    /// `GET /v1/approvals`
    pub async fn list_approvals(&self) -> Result<ListApprovalsResponse> {
        self.request_json::<(), ListApprovalsResponse>(Method::GET, "/v1/approvals", None)
            .await
    }

    /// `POST /v1/approvals/{id}/decide`
    pub async fn decide_approval(
        &self,
        approval_id: &str,
        req: &ApprovalDecisionRequest,
    ) -> Result<ApprovalDecisionResponse> {
        let path = format!("/v1/approvals/{}/decide", encode_uri_component(approval_id));
        self.request_json(Method::POST, &path, Some(req)).await
    }

    /// `GET /v1/routines`
    pub async fn list_routines(&self, query: &ListRoutinesQuery) -> Result<ListRoutinesResponse> {
        let mut params = Vec::new();
        if let Some(agent_id) = query.agent_id.as_deref() {
            params.push(format!("agent_id={}", encode_uri_component(agent_id)));
        }
        if let Some(status) = query.status.as_deref() {
            params.push(format!("status={}", encode_uri_component(status)));
        }
        if let Some(origin) = query.origin.as_deref() {
            params.push(format!("origin={}", encode_uri_component(origin)));
        }

        let path = if params.is_empty() {
            "/v1/routines".to_string()
        } else {
            format!("/v1/routines?{}", params.join("&"))
        };

        self.request_json::<(), ListRoutinesResponse>(Method::GET, &path, None)
            .await
    }

    /// `POST /v1/routines`
    pub async fn create_routine(&self, req: &CreateRoutineRequest) -> Result<RoutineSummaryDto> {
        self.request_json(Method::POST, "/v1/routines", Some(req))
            .await
    }

    /// `GET /v1/routines/{id}`
    pub async fn get_routine(&self, routine_id: &str) -> Result<RoutineDetailResponse> {
        let path = format!("/v1/routines/{}", encode_uri_component(routine_id));
        self.request_json::<(), RoutineDetailResponse>(Method::GET, &path, None)
            .await
    }

    /// `POST /v1/routines/{id}/pause`
    pub async fn pause_routine(&self, routine_id: &str) -> Result<RoutineMutationResponse> {
        let path = format!("/v1/routines/{}/pause", encode_uri_component(routine_id));
        self.request_json::<(), RoutineMutationResponse>(Method::POST, &path, None)
            .await
    }

    /// `POST /v1/routines/{id}/resume`
    pub async fn resume_routine(&self, routine_id: &str) -> Result<RoutineMutationResponse> {
        let path = format!("/v1/routines/{}/resume", encode_uri_component(routine_id));
        self.request_json::<(), RoutineMutationResponse>(Method::POST, &path, None)
            .await
    }

    /// `POST /v1/routines/{id}/fire`
    pub async fn fire_routine(
        &self,
        routine_id: &str,
        req: &FireRoutineRequest,
    ) -> Result<FireRoutineResponse> {
        let path = format!("/v1/routines/{}/fire", encode_uri_component(routine_id));
        self.request_json(Method::POST, &path, Some(req)).await
    }

    /// `DELETE /v1/routines/{id}`
    pub async fn delete_routine(&self, routine_id: &str) -> Result<RoutineMutationResponse> {
        let path = format!("/v1/routines/{}", encode_uri_component(routine_id));
        let resp_bytes = match &self.endpoint {
            ControlEndpoint::Unix {
                path: sock,
                bearer_token,
            } => {
                self.unix_request_bytes(sock, bearer_token.as_deref(), Method::DELETE, &path, None)
                    .await?
            }
            ControlEndpoint::Http {
                base_url,
                bearer_token,
            } => {
                self.http_request_bytes(
                    base_url,
                    bearer_token.as_deref(),
                    Method::DELETE,
                    &path,
                    None,
                )
                .await?
            }
        };

        if resp_bytes.iter().all(|b| b.is_ascii_whitespace()) {
            return Ok(RoutineMutationResponse {
                routine_id: routine_id.to_string(),
                status: "DELETED".to_string(),
                next_fire_at: None,
            });
        }

        serde_json::from_slice::<RoutineMutationResponse>(&resp_bytes).with_context(|| {
            let preview = String::from_utf8_lossy(&resp_bytes);
            format!("failed to parse JSON response from DELETE {path}: {preview}")
        })
    }

    pub async fn get_config(&self) -> Result<DaemonConfigResponse> {
        self.request_json::<(), DaemonConfigResponse>(Method::GET, "/v1/config", None)
            .await
    }

    pub async fn discover_models(&self, refresh: bool) -> Result<ListDiscoveredModelsResponse> {
        let path = if refresh {
            "/v1/models/discover?refresh=true"
        } else {
            "/v1/models/discover"
        };
        self.request_json::<(), ListDiscoveredModelsResponse>(Method::GET, path, None)
            .await
    }

    pub async fn discover_provider_models(
        &self,
        provider_id: &str,
        refresh: bool,
    ) -> Result<ProviderModelsDiscoveryDto> {
        let encoded = encode_uri_component(provider_id);
        let path = if refresh {
            format!("/v1/config/providers/{encoded}/models?refresh=true")
        } else {
            format!("/v1/config/providers/{encoded}/models")
        };
        self.request_json::<(), ProviderModelsDiscoveryDto>(Method::GET, &path, None)
            .await
    }

    /// `GET /v1/runs/{id}/events?after_seq={n}` (Server-Sent Events stream)
    pub async fn list_acp_registry(&self, refresh: bool) -> Result<ListAcpRegistryResponse> {
        let path = if refresh {
            "/v1/acp/registry?refresh=true"
        } else {
            "/v1/acp/registry"
        };
        self.request_json::<(), ListAcpRegistryResponse>(Method::GET, path, None)
            .await
    }

    pub async fn install_acp_agent(
        &self,
        id: &str,
        req: &InstallAcpAgentRequest,
    ) -> Result<InstallAcpAgentResponse> {
        let encoded = encode_uri_component(id);
        let path = format!("/v1/acp/registry/{encoded}/install");
        self.request_json(Method::POST, &path, Some(req)).await
    }

    pub async fn stream_run_events(
        &self,
        run_id: &str,
        after_seq: Option<i64>,
    ) -> Result<BoxEventStream> {
        let encoded_id = encode_uri_component(run_id);
        let path = match after_seq {
            Some(seq) => format!("/v1/runs/{encoded_id}/events?after_seq={seq}"),
            None => format!("/v1/runs/{encoded_id}/events"),
        };

        let byte_stream = match &self.endpoint {
            ControlEndpoint::Unix { path: sock, bearer_token } => {
                self.unix_open_stream(sock, bearer_token.as_deref(), &path)
                    .await?
            }
            ControlEndpoint::Http { base_url, bearer_token } => {
                self.http_open_stream(base_url, bearer_token.as_deref(), &path)
                    .await?
            }
        };

        Ok(into_sse_event_stream(byte_stream))
    }

    pub(crate) async fn request_json<Req, Resp>(
        &self,
        method: Method,
        path_and_query: &str,
        body: Option<&Req>,
    ) -> Result<Resp>
    where
        Req: Serialize + ?Sized,
        Resp: DeserializeOwned,
    {
        let payload_bytes = match body {
            Some(b) => Some(Bytes::from(
                serde_json::to_vec(b).context("failed to serialize request body")?,
            )),
            None => None,
        };

        let resp_bytes = match &self.endpoint {
            ControlEndpoint::Unix { path, bearer_token } => {
                self.unix_request_bytes(
                    path,
                    bearer_token.as_deref(),
                    method.clone(),
                    path_and_query,
                    payload_bytes,
                )
                .await?
            }
            ControlEndpoint::Http { base_url, bearer_token } => {
                self.http_request_bytes(
                    base_url,
                    bearer_token.as_deref(),
                    method.clone(),
                    path_and_query,
                    payload_bytes,
                )
                .await?
            }
        };

        serde_json::from_slice::<Resp>(&resp_bytes).with_context(|| {
            let preview = String::from_utf8_lossy(&resp_bytes);
            format!("failed to parse JSON response from {method} {path_and_query}: {preview}")
        })
    }

    async fn unix_request_bytes(
        &self,
        socket_path: &Path,
        bearer_token: Option<&str>,
        method: Method,
        path_and_query: &str,
        payload: Option<Bytes>,
    ) -> Result<Bytes> {
        let stream = UnixStream::connect(socket_path).await.with_context(|| {
            format!(
                "failed to connect to fenod control socket at {} (is fenod running?)",
                socket_path.display()
            )
        })?;
        let io = TokioIo::new(stream);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
            .await
            .context("HTTP/1.1 handshake failed over Unix control socket")?;

        tokio::spawn(async move {
            let _ = conn.await;
        });

        let mut builder = Request::builder()
            .method(method.clone())
            .uri(path_and_query)
            .header(header::HOST, "localhost")
            .header(header::ACCEPT, "application/json");

        if let Some(token) = bearer_token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }

        let req_body = if let Some(bytes) = payload {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            Full::new(bytes)
        } else {
            Full::new(Bytes::new())
        };

        let req = builder
            .body(req_body)
            .context("failed to build HTTP request for Unix control socket")?;

        let resp = sender
            .send_request(req)
            .await
            .with_context(|| format!("{method} {path_and_query} failed over Unix socket"))?;

        let status = resp.status();
        let body_bytes = resp
            .into_body()
            .collect()
            .await
            .context("failed reading response body from Unix socket")?
            .to_bytes();

        if !status.is_success() {
            return Err(format_http_error(
                &method,
                path_and_query,
                status.as_u16(),
                status.canonical_reason(),
                &body_bytes,
            ));
        }

        Ok(body_bytes)
    }

    async fn unix_open_stream(
        &self,
        socket_path: &Path,
        bearer_token: Option<&str>,
        path_and_query: &str,
    ) -> Result<BoxByteStream> {
        let stream = UnixStream::connect(socket_path).await.with_context(|| {
            format!(
                "failed to connect to fenod control socket at {} (is fenod running?)",
                socket_path.display()
            )
        })?;
        let io = TokioIo::new(stream);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
            .await
            .context("HTTP/1.1 handshake failed over Unix control socket")?;

        tokio::spawn(async move {
            let _ = conn.await;
        });

        let mut builder = Request::builder()
            .method(Method::GET)
            .uri(path_and_query)
            .header(header::HOST, "localhost")
            .header(header::ACCEPT, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache");

        if let Some(token) = bearer_token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }

        let req = builder
            .body(Full::new(Bytes::new()))
            .context("failed to build SSE HTTP request")?;

        let resp = sender
            .send_request(req)
            .await
            .with_context(|| format!("GET {path_and_query} failed over Unix socket"))?;

        let status = resp.status();
        if !status.is_success() {
            let body_bytes = resp
                .into_body()
                .collect()
                .await
                .map(|c| c.to_bytes())
                .unwrap_or_default();
            return Err(format_http_error(
                &Method::GET,
                path_and_query,
                status.as_u16(),
                status.canonical_reason(),
                &body_bytes,
            ));
        }

        let incoming = resp.into_body();
        let byte_stream: BoxByteStream = Box::pin(futures_util::stream::unfold(
            incoming,
            |mut body| async move {
                loop {
                    match body.frame().await {
                        Some(Ok(frame)) => {
                            if let Ok(data) = frame.into_data()
                                && !data.is_empty()
                            {
                                return Some((Ok(data), body));
                            }
                        }
                        Some(Err(err)) => {
                            return Some((
                                Err(anyhow::Error::from(err)
                                    .context("error reading SSE chunk from Unix socket")),
                                body,
                            ));
                        }
                        None => return None,
                    }
                }
            },
        ));

        Ok(byte_stream)
    }

    async fn http_request_bytes(
        &self,
        base_url: &str,
        bearer_token: Option<&str>,
        method: Method,
        path_and_query: &str,
        payload: Option<Bytes>,
    ) -> Result<Bytes> {
        let full_url = format!("{base_url}{path_and_query}");
        let reqwest_method = reqwest::Method::from_bytes(method.as_str().as_bytes())
            .context("invalid HTTP method")?;

        let mut rb = self
            .http_client()?
            .request(reqwest_method, &full_url)
            .header(reqwest::header::ACCEPT, "application/json");

        if let Some(token) = bearer_token {
            rb = rb.bearer_auth(token);
        }

        if let Some(bytes) = payload {
            rb = rb
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(bytes);
        }

        let resp = rb
            .send()
            .await
            .with_context(|| format!("{method} {full_url} failed"))?;

        let status = resp.status();
        let code = status.as_u16();
        let reason = status.canonical_reason();
        let body_bytes = resp
            .bytes()
            .await
            .context("failed reading HTTP response body")?;

        if !status.is_success() {
            return Err(format_http_error(
                &method,
                path_and_query,
                code,
                reason,
                &body_bytes,
            ));
        }

        Ok(body_bytes)
    }

    async fn http_open_stream(
        &self,
        base_url: &str,
        bearer_token: Option<&str>,
        path_and_query: &str,
    ) -> Result<BoxByteStream> {
        let full_url = format!("{base_url}{path_and_query}");
        let mut rb = self
            .http_client()?
            .get(&full_url)
            .header(reqwest::header::ACCEPT, "text/event-stream")
            .header(reqwest::header::CACHE_CONTROL, "no-cache");

        if let Some(token) = bearer_token {
            rb = rb.bearer_auth(token);
        }

        let resp = rb
            .send()
            .await
            .with_context(|| format!("GET {full_url} failed"))?;

        let status = resp.status();
        if !status.is_success() {
            let code = status.as_u16();
            let reason = status.canonical_reason();
            let body_bytes = resp.bytes().await.unwrap_or_default();
            return Err(format_http_error(
                &Method::GET,
                path_and_query,
                code,
                reason,
                &body_bytes,
            ));
        }

        let byte_stream: BoxByteStream = Box::pin(
            resp.bytes_stream()
                .map(|res| res.context("error reading SSE chunk over HTTP")),
        );

        Ok(byte_stream)
    }
}

fn format_http_error(
    method: &Method,
    path_and_query: &str,
    status_code: u16,
    reason: Option<&str>,
    body: &[u8],
) -> anyhow::Error {
    let status_label = match reason {
        Some(r) => format!("{status_code} {r}"),
        None => status_code.to_string(),
    };

    let detail = extract_error_detail(body);
    if detail.is_empty() {
        anyhow!("{method} {path_and_query} returned HTTP {status_label}")
    } else {
        anyhow!("{method} {path_and_query} returned HTTP {status_label}: {detail}")
    }
}

fn extract_error_detail(body: &[u8]) -> String {
    if body.is_empty() {
        return String::new();
    }
    if let Ok(Value::Object(map)) = serde_json::from_slice::<Value>(body) {
        for key in ["error", "message", "detail"] {
            if let Some(Value::String(msg)) = map.get(key) {
                return msg.trim().to_string();
            }
        }
    }
    String::from_utf8_lossy(body).trim().to_string()
}

/// RFC 3986 unreserved percent-encoding for URI path segments and query parameters.
pub(crate) fn encode_uri_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_url_with_bearer_token_over_socket() {
        let ep = resolve_endpoint_with_env(
            Some(PathBuf::from("/tmp/ignored.sock")),
            Some("http://100.64.0.10:8787/".into()),
            None,
            |k| match k {
                "FENOD_CONTROL_TOKEN" => Some("secret-tok".into()),
                _ => None,
            },
        )
        .unwrap();

        assert_eq!(
            ep,
            ControlEndpoint::Http {
                base_url: "http://100.64.0.10:8787".into(),
                bearer_token: Some("secret-tok".into()),
            }
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn resolves_xdg_runtime_dir_and_fallback_socket() {
        let xdg_ep = resolve_endpoint_with_env(None, None, None, |k| match k {
            "XDG_RUNTIME_DIR" => Some("/run/user/1000/".into()),
            _ => None,
        })
        .unwrap();

        assert_eq!(
            xdg_ep,
            ControlEndpoint::Unix {
                path: PathBuf::from("/run/user/1000/feno/control.sock"),
                bearer_token: None,
            }
        );

        let fallback_ep = resolve_endpoint_with_env(None, None, None, |_| None).unwrap();
        assert_eq!(
            fallback_ep,
            ControlEndpoint::Unix {
                path: PathBuf::from(format!(
                    "/tmp/feno-{}/control.sock",
                    feno_protocol::paths::user_id()
                )),
                bearer_token: None,
            }
        );
    }

    #[test]
    fn rejects_url_without_http_scheme() {
        let err = resolve_endpoint_with_env(None, Some("127.0.0.1:8787".into()), None, |_| None)
            .unwrap_err();
        assert!(err.to_string().contains("expected 'http://' or 'https://'"));
    }
}
