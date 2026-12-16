use crate::{mcp_host::secrets as secret_file, providers::acp::probe_acp_provider, store::StateStore};
use feno_protocol::{
    AcpProviderConfig, FenoConfig, ProviderConfig, ProviderProtocol,
    paths::PlatformPaths,
    ui_api::{
        DiscoveredModelDto, ListDiscoveredModelsResponse, ModelProfileAvailability,
        ProviderModelsDiscoveryDto, TestProviderResponse,
    },
};
use futures_util::future::join_all;
use reqwest::Client;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock},
    time::{Duration, Instant},
};
use tokio::sync::Mutex as TokioMutex;

const DEFAULT_SUCCESS_TTL: Duration = Duration::from_secs(300);
const DEFAULT_ERROR_TTL: Duration = Duration::from_secs(30);
const DEFAULT_REFRESH_COOLDOWN: Duration = Duration::from_secs(5);
const HTTP_PROBE_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_DISCOVERED_MODELS: usize = 500;
const MAX_ANTHROPIC_PAGES: usize = 5;

#[derive(Clone)]
struct CachedEntry {
    fingerprint: String,
    fetched_at: Instant,
    dto: ProviderModelsDiscoveryDto,
}

/// In-memory TTL cache with per-provider single-flight request coalescing for live model discovery.
pub struct ModelDiscoveryCache {
    entries: StdRwLock<HashMap<String, CachedEntry>>,
    in_flight: StdMutex<HashMap<String, Arc<TokioMutex<()>>>>,
    success_ttl: Duration,
    error_ttl: Duration,
    refresh_cooldown: Duration,
}

impl Default for ModelDiscoveryCache {
    fn default() -> Self {
        Self::new()
    }
}

impl ModelDiscoveryCache {
    pub fn new() -> Self {
        Self {
            entries: StdRwLock::new(HashMap::new()),
            in_flight: StdMutex::new(HashMap::new()),
            success_ttl: DEFAULT_SUCCESS_TTL,
            error_ttl: DEFAULT_ERROR_TTL,
            refresh_cooldown: DEFAULT_REFRESH_COOLDOWN,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_ttls(
        success_ttl: Duration,
        error_ttl: Duration,
        refresh_cooldown: Duration,
    ) -> Self {
        Self {
            entries: StdRwLock::new(HashMap::new()),
            in_flight: StdMutex::new(HashMap::new()),
            success_ttl,
            error_ttl,
            refresh_cooldown,
        }
    }

    pub fn invalidate_all(&self) {
        self.entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    pub fn invalidate_provider(&self, provider_id: &str) {
        self.entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(provider_id);
    }

    fn provider_lock(&self, provider_id: &str) -> Arc<TokioMutex<()>> {
        let mut guard = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            guard
                .entry(provider_id.to_string())
                .or_insert_with(|| Arc::new(TokioMutex::new(()))),
        )
    }

    fn lookup_cached(
        &self,
        provider_id: &str,
        fingerprint: &str,
        force_refresh: bool,
    ) -> Option<ProviderModelsDiscoveryDto> {
        let entries = self.entries.read().unwrap_or_else(|e| e.into_inner());
        let entry = entries.get(provider_id)?;
        if entry.fingerprint != fingerprint {
            return None;
        }
        let elapsed = entry.fetched_at.elapsed();
        let ttl = if entry.dto.reachable {
            self.success_ttl
        } else {
            self.error_ttl
        };
        let still_fresh = if force_refresh {
            elapsed < self.refresh_cooldown
        } else {
            elapsed < ttl
        };
        if still_fresh {
            let mut dto = entry.dto.clone();
            dto.cached = true;
            return Some(dto);
        }
        None
    }

    /// Discovers (or serves cached) models for a single saved provider configuration.
    pub async fn discover_provider(
        &self,
        provider_id: &str,
        prov: &ProviderConfig,
        secrets: &BTreeMap<String, String>,
        paths: &PlatformPaths,
        force_refresh: bool,
    ) -> ProviderModelsDiscoveryDto {
        let resolved_key = if prov.api_key_env.trim().is_empty() {
            None
        } else {
            secret_file::resolve_value(secrets, &prov.api_key_env)
        };
        let fingerprint = provider_fingerprint(prov, resolved_key.as_deref());

        if let Some(hit) = self.lookup_cached(provider_id, &fingerprint, force_refresh) {
            return hit;
        }

        // Single-flight coalescing per provider: wait if another probe is in progress.
        let lock = self.provider_lock(provider_id);
        let _guard = lock.lock().await;

        if let Some(hit) = self.lookup_cached(provider_id, &fingerprint, force_refresh) {
            return hit;
        }

        let probe = probe_provider_models(
            prov.protocol,
            &prov.base_url,
            resolved_key.as_deref(),
            &prov.extra_headers,
            prov.acp.as_ref(),
            secrets,
            paths,
        )
        .await;

        let dto = ProviderModelsDiscoveryDto {
            provider_id: provider_id.to_string(),
            protocol: protocol_as_str(prov.protocol).to_string(),
            reachable: probe.reachable,
            status_code: probe.status_code,
            latency_ms: probe.latency_ms,
            fetched_at_ms: StateStore::now_ms(),
            cached: false,
            models: probe.discovered_models,
            error: (!probe.reachable).then_some(probe.message),
            acp_agent: probe.acp_agent,
        };

        self.entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                provider_id.to_string(),
                CachedEntry {
                    fingerprint,
                    fetched_at: Instant::now(),
                    dto: dto.clone(),
                },
            );

        dto
    }

    /// Discovers models across all configured providers concurrently and computes availability
    /// for every `[models.<id>]` profile.
    pub async fn discover_all(
        &self,
        cfg: &FenoConfig,
        secrets: &BTreeMap<String, String>,
        paths: &PlatformPaths,
        force_refresh: bool,
    ) -> ListDiscoveredModelsResponse {
        let futures = cfg.providers.iter().map(|(id, prov)| async move {
            self.discover_provider(id, prov, secrets, paths, force_refresh)
                .await
        });
        let providers = join_all(futures).await;
        let profile_availability = evaluate_profile_availability(cfg, &providers);
        ListDiscoveredModelsResponse {
            providers,
            profile_availability,
        }
    }
}

/// Evaluates whether each configured `[models.<id>]` profile's model identifier appears in its
/// provider's discovered model list.
pub fn evaluate_profile_availability(
    cfg: &FenoConfig,
    discovered: &[ProviderModelsDiscoveryDto],
) -> BTreeMap<String, ModelProfileAvailability> {
    let by_provider: HashMap<&str, &ProviderModelsDiscoveryDto> = discovered
        .iter()
        .map(|p| (p.provider_id.as_str(), p))
        .collect();

    let mut out = BTreeMap::new();
    for (profile_id, profile) in &cfg.models {
        let Some(provider_disc) = by_provider.get(profile.provider.as_str()) else {
            out.insert(profile_id.clone(), ModelProfileAvailability::Unknown);
            continue;
        };
        if !provider_disc.reachable || provider_disc.models.is_empty() {
            out.insert(profile_id.clone(), ModelProfileAvailability::Unknown);
            continue;
        }
        let target = profile.model.trim();
        let is_acp_default = cfg
            .providers
            .get(&profile.provider)
            .is_some_and(|p| p.protocol == ProviderProtocol::Acp)
            && target == "default";
        if is_acp_default || provider_disc.models.iter().any(|m| m.id == target) {
            out.insert(profile_id.clone(), ModelProfileAvailability::Available);
        } else {
            out.insert(profile_id.clone(), ModelProfileAvailability::Unavailable);
        }
    }
    out
}

/// Probes an HTTP or ACP provider endpoint for reachability and available models.
/// Used by both `GET /v1/models/discover` (via `ModelDiscoveryCache`) and
/// `POST /v1/config/providers/test`.
pub async fn probe_provider_models(
    protocol: ProviderProtocol,
    base_url: &str,
    api_key: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    acp: Option<&AcpProviderConfig>,
    secrets: &BTreeMap<String, String>,
    paths: &PlatformPaths,
) -> TestProviderResponse {
    if protocol == ProviderProtocol::Acp {
        let Some(acp_cfg) = acp else {
            return TestProviderResponse {
                reachable: false,
                status_code: None,
                latency_ms: 0,
                models: Vec::new(),
                discovered_models: Vec::new(),
                message: "protocol = 'acp' requires an [providers.<id>.acp] configuration".into(),
                acp_agent: None,
            };
        };
        return probe_acp_provider(base_url, api_key, extra_headers, acp_cfg, secrets, paths).await;
    }

    let trimmed_base = base_url.trim().trim_end_matches('/');
    if !trimmed_base.starts_with("http://") && !trimmed_base.starts_with("https://") {
        return TestProviderResponse {
            reachable: false,
            status_code: None,
            latency_ms: 0,
            models: Vec::new(),
            discovered_models: Vec::new(),
            message: "provider base_url must start with http:// or https://".into(),
            acp_agent: None,
        };
    }

    let client = match Client::builder().timeout(HTTP_PROBE_TIMEOUT).build() {
        Ok(c) => c,
        Err(err) => {
            return TestProviderResponse {
                reachable: false,
                status_code: None,
                latency_ms: 0,
                models: Vec::new(),
                discovered_models: Vec::new(),
                message: format!("Could not initialize HTTP client: {err}"),
                acp_agent: None,
            };
        }
    };

    match protocol {
        ProviderProtocol::AnthropicMessages => {
            probe_anthropic_models(&client, trimmed_base, api_key, extra_headers).await
        }
        ProviderProtocol::OpenaiChat | ProviderProtocol::OpenaiResponses => {
            probe_openai_compatible_models(&client, trimmed_base, api_key, extra_headers).await
        }
        ProviderProtocol::Acp => unreachable!("handled above"),
    }
}

async fn probe_anthropic_models(
    client: &Client,
    base_url: &str,
    api_key: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
) -> TestProviderResponse {
    let models_endpoint = if base_url.ends_with("/v1") {
        format!("{base_url}/models")
    } else {
        format!("{base_url}/v1/models")
    };

    let started = Instant::now();
    let mut after_id: Option<String> = None;
    let mut discovered: Vec<DiscoveredModelDto> = Vec::new();
    let mut last_status: Option<u16> = None;

    for _page in 0..MAX_ANTHROPIC_PAGES {
        let url = match &after_id {
            Some(cursor) => format!(
                "{models_endpoint}?limit=100&after_id={}",
                percent_encode_query(cursor)
            ),
            None => format!("{models_endpoint}?limit=100"),
        };

        let mut req = client.get(&url).header("anthropic-version", "2023-06-01");
        if let Some(key) = api_key {
            req = req.header("x-api-key", key);
        }
        req = apply_extra_headers(req, extra_headers);

        let resp = match req.send().await {
            Ok(r) => r,
            Err(err) => {
                let latency_ms = started.elapsed().as_millis() as u64;
                if discovered.is_empty() {
                    return unreachable_http_response(&models_endpoint, latency_ms, err);
                }
                break;
            }
        };

        let status = resp.status();
        last_status = Some(status.as_u16());
        let body = resp.text().await.unwrap_or_default();

        if !status.is_success() {
            let latency_ms = started.elapsed().as_millis() as u64;
            if discovered.is_empty() {
                return error_status_response(&models_endpoint, status.as_u16(), latency_ms);
            }
            break;
        }

        let (page_models, has_more, next_cursor) = parse_anthropic_models_page(&body);
        discovered.extend(page_models);
        if !has_more || next_cursor.is_none() || discovered.len() >= MAX_DISCOVERED_MODELS {
            break;
        }
        after_id = next_cursor;
    }

    let latency_ms = started.elapsed().as_millis() as u64;
    let discovered_models = normalize_discovered_models(discovered);
    build_success_http_response(last_status.unwrap_or(200), latency_ms, discovered_models)
}

async fn probe_openai_compatible_models(
    client: &Client,
    base_url: &str,
    api_key: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
) -> TestProviderResponse {
    let probe_url = format!("{base_url}/models");
    let started = Instant::now();

    let mut req = client.get(&probe_url);
    if let Some(key) = api_key {
        req = req.bearer_auth(key);
    }
    req = apply_extra_headers(req, extra_headers);

    let resp = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            return unreachable_http_response(
                &probe_url,
                started.elapsed().as_millis() as u64,
                err,
            );
        }
    };

    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();

    if status.is_success() {
        let latency_ms = started.elapsed().as_millis() as u64;
        let discovered_models = normalize_discovered_models(parse_http_models_payload(&body));
        return build_success_http_response(status.as_u16(), latency_ms, discovered_models);
    }

    // Ollama compatibility fallback: if `/models` returned 404 (e.g. base_url omitted `/v1`),
    // try `{root}/api/tags` before reporting failure.
    if status.as_u16() == 404 {
        let ollama_root = base_url.strip_suffix("/v1").unwrap_or(base_url);
        let tags_url = format!("{ollama_root}/api/tags");
        let mut tags_req = client.get(&tags_url);
        if let Some(key) = api_key {
            tags_req = tags_req.bearer_auth(key);
        }
        tags_req = apply_extra_headers(tags_req, extra_headers);
        if let Ok(tags_resp) = tags_req.send().await
            && tags_resp.status().is_success()
        {
            let tags_status = tags_resp.status().as_u16();
            let tags_body = tags_resp.text().await.unwrap_or_default();
            let parsed = normalize_discovered_models(parse_http_models_payload(&tags_body));
            if !parsed.is_empty() {
                return build_success_http_response(
                    tags_status,
                    started.elapsed().as_millis() as u64,
                    parsed,
                );
            }
        }
    }

    let latency_ms = started.elapsed().as_millis() as u64;
    error_status_response(&probe_url, status.as_u16(), latency_ms)
}

fn apply_extra_headers(
    mut req: reqwest::RequestBuilder,
    extra_headers: &BTreeMap<String, String>,
) -> reqwest::RequestBuilder {
    for (k, v) in extra_headers {
        let name = k.trim();
        if !name.is_empty() {
            req = req.header(name, v);
        }
    }
    req
}

fn unreachable_http_response(
    probe_url: &str,
    latency_ms: u64,
    err: reqwest::Error,
) -> TestProviderResponse {
    TestProviderResponse {
        reachable: false,
        status_code: None,
        latency_ms,
        models: Vec::new(),
        discovered_models: Vec::new(),
        message: format!("Could not reach {probe_url}: {err}"),
        acp_agent: None,
    }
}

fn error_status_response(probe_url: &str, code: u16, latency_ms: u64) -> TestProviderResponse {
    let message = match code {
        401 | 403 => format!(
            "Endpoint reached (HTTP {code}), but authentication failed — check your API key."
        ),
        404 => format!(
            "Endpoint reached (HTTP 404 at {probe_url}) — verify base_url includes /v1 if required."
        ),
        _ => format!("Endpoint returned HTTP {code} ({latency_ms}ms)."),
    };
    TestProviderResponse {
        reachable: false,
        status_code: Some(code),
        latency_ms,
        models: Vec::new(),
        discovered_models: Vec::new(),
        message,
        acp_agent: None,
    }
}

fn build_success_http_response(
    status_code: u16,
    latency_ms: u64,
    discovered_models: Vec<DiscoveredModelDto>,
) -> TestProviderResponse {
    let models: Vec<String> = discovered_models.iter().map(|m| m.id.clone()).collect();
    let message = if models.is_empty() {
        format!("Connected (HTTP {status_code}, {latency_ms}ms).")
    } else {
        format!(
            "Connected (HTTP {status_code}, {latency_ms}ms) — discovered {} model(s).",
            models.len()
        )
    };
    TestProviderResponse {
        reachable: true,
        status_code: Some(status_code),
        latency_ms,
        models,
        discovered_models,
        message,
        acp_agent: None,
    }
}

fn parse_anthropic_models_page(body: &str) -> (Vec<DiscoveredModelDto>, bool, Option<String>) {
    let Ok(val) = serde_json::from_str::<Value>(body) else {
        return (Vec::new(), false, None);
    };
    let mut out = Vec::new();
    if let Some(arr) = val.get("data").and_then(Value::as_array) {
        for item in arr {
            if let Some(dto) = parse_model_object(item) {
                out.push(dto);
            }
        }
    }
    let has_more = val.get("has_more").and_then(Value::as_bool).unwrap_or(false);
    let last_id = val
        .get("last_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    (out, has_more, last_id)
}

/// Parses OpenAI `/v1/models`, vLLM, llama.cpp, OpenRouter, and Ollama `/api/tags` JSON bodies
/// into rich [`DiscoveredModelDto`] entries.
pub fn parse_http_models_payload(body: &str) -> Vec<DiscoveredModelDto> {
    let Ok(val) = serde_json::from_str::<Value>(body) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    if let Some(arr) = val.get("data").and_then(Value::as_array) {
        for item in arr {
            if let Some(dto) = parse_model_object(item) {
                out.push(dto);
            }
        }
    }
    if let Some(arr) = val.get("models").and_then(Value::as_array) {
        for item in arr {
            if let Some(dto) = parse_model_object(item) {
                out.push(dto);
            }
        }
    }
    out
}

fn parse_model_object(item: &Value) -> Option<DiscoveredModelDto> {
    let id = item
        .get("id")
        .or_else(|| item.get("name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();

    let display_name = item
        .get("display_name")
        .or_else(|| item.get("name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != id)
        .map(str::to_string);

    let mut description = item
        .get("description")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mut owned_by = item
        .get("owned_by")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    // Ollama `/api/tags` puts family / parameter_size / quantization_level under `details`.
    if let Some(details) = item.get("details").and_then(Value::as_object) {
        if owned_by.is_none() {
            owned_by = details
                .get("family")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
        }
        if description.is_none() {
            let parts: Vec<&str> = [
                details.get("parameter_size").and_then(Value::as_str),
                details.get("quantization_level").and_then(Value::as_str),
            ]
            .into_iter()
            .flatten()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
            if !parts.is_empty() {
                description = Some(parts.join(" · "));
            }
        }
    }

    let context_window = positive_i64(
        item.get("context_length")
            .or_else(|| item.get("max_model_len"))
            .or_else(|| item.get("context_window"))
            .or_else(|| item.get("max_input_tokens"))
            .or_else(|| item.pointer("/top_provider/context_length"))
            .or_else(|| item.pointer("/meta/n_ctx_train")),
    );

    let max_output_tokens = positive_u32(
        item.get("max_completion_tokens")
            .or_else(|| item.get("max_output_tokens"))
            .or_else(|| item.pointer("/top_provider/max_completion_tokens"))
            .or_else(|| item.get("max_tokens")),
    );

    Some(DiscoveredModelDto {
        id,
        display_name,
        description,
        owned_by,
        context_window,
        max_output_tokens,
        is_default: false,
    })
}

fn positive_i64(val: Option<&Value>) -> Option<i64> {
    val.and_then(Value::as_i64).filter(|&n| n > 0)
}

fn positive_u32(val: Option<&Value>) -> Option<u32> {
    val.and_then(Value::as_u64)
        .filter(|&n| n > 0)
        .and_then(|n| u32::try_from(n).ok())
}

pub(crate) fn normalize_discovered_models(models: Vec<DiscoveredModelDto>) -> Vec<DiscoveredModelDto> {
    let mut seen = HashSet::new();
    let mut deduped = Vec::with_capacity(models.len());
    for m in models {
        let id = m.id.trim();
        if id.is_empty() {
            continue;
        }
        if seen.insert(id.to_string()) {
            deduped.push(DiscoveredModelDto {
                id: id.to_string(),
                ..m
            });
        }
    }
    deduped.sort_by(|a, b| {
        b.is_default
            .cmp(&a.is_default)
            .then_with(|| a.id.to_ascii_lowercase().cmp(&b.id.to_ascii_lowercase()))
            .then_with(|| a.id.cmp(&b.id))
    });
    deduped.truncate(MAX_DISCOVERED_MODELS);
    deduped
}

fn provider_fingerprint(prov: &ProviderConfig, resolved_key: Option<&str>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(protocol_as_str(prov.protocol).as_bytes());
    hasher.update(b"\0");
    hasher.update(prov.base_url.trim().as_bytes());
    hasher.update(b"\0");
    hasher.update(prov.api_key_env.trim().as_bytes());
    hasher.update(b"\0");
    if let Some(k) = resolved_key {
        // Hash secret value into fingerprint so rotating the key invalidates the cache
        // without retaining the raw secret in memory.
        hasher.update(k.as_bytes());
    }
    hasher.update(b"\0");
    for (hk, hv) in &prov.extra_headers {
        hasher.update(hk.as_bytes());
        hasher.update(b"=");
        hasher.update(hv.as_bytes());
        hasher.update(b"\0");
    }
    if let Some(ref acp) = prov.acp {
        hasher.update(acp.transport.as_str().as_bytes());
        hasher.update(b"\0");
        hasher.update(acp.effective_sandbox().as_str().as_bytes());
        hasher.update(b"\0");
        if let Some(ref cmd) = acp.command {
            hasher.update(cmd.as_bytes());
        }
        hasher.update(b"\0");
        for arg in &acp.args {
            hasher.update(arg.as_bytes());
            hasher.update(b"\0");
        }
        if let Some(ref auth) = acp.auth_method_id {
            hasher.update(auth.as_bytes());
        }
        hasher.update(b"\0");
        if let Some(ref up) = acp.upstream_url {
            hasher.update(up.as_bytes());
        }
        hasher.update(b"\0");
        hasher.update([u8::from(acp.allow_credentials_in_croft)]);
    }
    hex::encode(hasher.finalize())
}

fn protocol_as_str(protocol: ProviderProtocol) -> &'static str {
    match protocol {
        ProviderProtocol::OpenaiChat => "openai_chat",
        ProviderProtocol::OpenaiResponses => "openai_responses",
        ProviderProtocol::AnthropicMessages => "anthropic_messages",
        ProviderProtocol::Acp => "acp",
    }
}

fn percent_encode_query(input: &str) -> String {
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
    use feno_protocol::{DaemonConfig, ModelProfileConfig, ui_api::AcpAgentProbeInfo};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wiremock::{
        Mock, MockServer, Request, Respond, ResponseTemplate,
        matchers::{header, method, path, query_param},
    };

    fn test_paths() -> PlatformPaths {
        PlatformPaths::discover()
    }

    #[tokio::test]
    async fn openai_compatible_discovery_extracts_rich_metadata_and_sends_extra_headers() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .and(header("authorization", "Bearer sk-rich"))
            .and(header("x-tenant", "homelab"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {
                        "id": "Qwen3-30B-A3B",
                        "owned_by": "vllm",
                        "max_model_len": 65536
                    },
                    {
                        "id": "openrouter/claude-sonnet",
                        "name": "Claude Sonnet",
                        "description": "Balanced coding model",
                        "context_length": 200000,
                        "top_provider": { "max_completion_tokens": 8192 }
                    },
                    {
                        "id": "local-llama",
                        "meta": { "n_ctx_train": 131072 }
                    }
                ]
            })))
            .mount(&server)
            .await;

        let extra = BTreeMap::from([("x-tenant".into(), "homelab".into())]);
        let res = probe_provider_models(
            ProviderProtocol::OpenaiChat,
            &format!("{}/v1", server.uri()),
            Some("sk-rich"),
            &extra,
            None,
            &BTreeMap::new(),
            &test_paths(),
        )
        .await;

        assert!(res.reachable);
        assert_eq!(res.status_code, Some(200));
        assert_eq!(res.discovered_models.len(), 3);
        assert_eq!(res.models, vec!["local-llama", "openrouter/claude-sonnet", "Qwen3-30B-A3B"]);

        let llama = &res.discovered_models[0];
        assert_eq!(llama.id, "local-llama");
        assert_eq!(llama.context_window, Some(131_072));

        let or = &res.discovered_models[1];
        assert_eq!(or.display_name.as_deref(), Some("Claude Sonnet"));
        assert_eq!(or.description.as_deref(), Some("Balanced coding model"));
        assert_eq!(or.context_window, Some(200_000));
        assert_eq!(or.max_output_tokens, Some(8192));

        let qwen = &res.discovered_models[2];
        assert_eq!(qwen.owned_by.as_deref(), Some("vllm"));
        assert_eq!(qwen.context_window, Some(65_536));
    }

    #[tokio::test]
    async fn ollama_api_tags_fallback_when_models_returns_404() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/tags"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "models": [
                    {
                        "name": "qwen3:30b",
                        "details": {
                            "family": "qwen3",
                            "parameter_size": "30B",
                            "quantization_level": "Q4_K_M"
                        }
                    }
                ]
            })))
            .mount(&server)
            .await;

        let res = probe_provider_models(
            ProviderProtocol::OpenaiChat,
            &server.uri(),
            None,
            &BTreeMap::new(),
            None,
            &BTreeMap::new(),
            &test_paths(),
        )
        .await;

        assert!(res.reachable);
        assert_eq!(res.discovered_models.len(), 1);
        assert_eq!(res.discovered_models[0].id, "qwen3:30b");
        assert_eq!(res.discovered_models[0].owned_by.as_deref(), Some("qwen3"));
        assert_eq!(
            res.discovered_models[0].description.as_deref(),
            Some("30B · Q4_K_M")
        );
    }

    #[tokio::test]
    async fn anthropic_discovery_follows_pagination_and_parses_display_name() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .and(header("x-api-key", "sk-ant-test"))
            .and(header("anthropic-version", "2023-06-01"))
            .and(query_param("limit", "100"))
            .and(query_param("after_id", "claude-opus-4-1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    { "id": "claude-haiku-4-5", "display_name": "Claude Haiku 4.5" }
                ],
                "has_more": false,
                "last_id": "claude-haiku-4-5"
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .and(header("x-api-key", "sk-ant-test"))
            .and(header("anthropic-version", "2023-06-01"))
            .and(query_param("limit", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    { "id": "claude-opus-4-1", "display_name": "Claude Opus 4.1" }
                ],
                "has_more": true,
                "last_id": "claude-opus-4-1"
            })))
            .mount(&server)
            .await;

        let res = probe_provider_models(
            ProviderProtocol::AnthropicMessages,
            &server.uri(),
            Some("sk-ant-test"),
            &BTreeMap::new(),
            None,
            &BTreeMap::new(),
            &test_paths(),
        )
        .await;

        assert!(res.reachable);
        assert_eq!(res.models, vec!["claude-haiku-4-5", "claude-opus-4-1"]);
        assert_eq!(
            res.discovered_models[0].display_name.as_deref(),
            Some("Claude Haiku 4.5")
        );
        assert_eq!(
            res.discovered_models[1].display_name.as_deref(),
            Some("Claude Opus 4.1")
        );
    }

    struct SlowCountingResponder {
        hits: Arc<AtomicUsize>,
    }

    impl Respond for SlowCountingResponder {
        fn respond(&self, _req: &Request) -> ResponseTemplate {
            let n = self.hits.fetch_add(1, Ordering::SeqCst) + 1;
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(60))
                .set_body_json(json!({
                    "data": [{ "id": format!("model-v{n}") }]
                }))
        }
    }

    #[tokio::test]
    async fn cache_coalesces_concurrent_requests_honors_ttl_and_invalidates() {
        let server = MockServer::start().await;
        let hits = Arc::new(AtomicUsize::new(0));
        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .respond_with(SlowCountingResponder {
                hits: Arc::clone(&hits),
            })
            .mount(&server)
            .await;

        let cache = Arc::new(ModelDiscoveryCache::with_ttls(
            Duration::from_secs(60),
            Duration::from_secs(10),
            Duration::from_millis(1),
        ));
        let prov = ProviderConfig {
            protocol: ProviderProtocol::OpenaiChat,
            base_url: format!("{}/v1", server.uri()),
            api_key_env: String::new(),
            max_concurrency: 2,
            extra_headers: BTreeMap::new(),
            enable_explicit_cache_breakpoints: false,
            acp: None,
        };
        let secrets = BTreeMap::new();
        let paths = test_paths();

        // Three simultaneous calls must coalesce into a single upstream HTTP request.
        let (a, b, c) = tokio::join!(
            cache.discover_provider("local", &prov, &secrets, &paths, false),
            cache.discover_provider("local", &prov, &secrets, &paths, false),
            cache.discover_provider("local", &prov, &secrets, &paths, false),
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(a.models[0].id, "model-v1");
        assert_eq!(b.models[0].id, "model-v1");
        assert_eq!(c.models[0].id, "model-v1");

        // Subsequent non-refresh call hits cache.
        let cached = cache
            .discover_provider("local", &prov, &secrets, &paths, false)
            .await;
        assert!(cached.cached);
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Force refresh after cooldown hits upstream again.
        tokio::time::sleep(Duration::from_millis(5)).await;
        let refreshed = cache
            .discover_provider("local", &prov, &secrets, &paths, true)
            .await;
        assert!(!refreshed.cached);
        assert_eq!(refreshed.models[0].id, "model-v2");
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        // Explicit invalidation forces next call to re-fetch.
        cache.invalidate_all();
        let after_inv = cache
            .discover_provider("local", &prov, &secrets, &paths, false)
            .await;
        assert!(!after_inv.cached);
        assert_eq!(after_inv.models[0].id, "model-v3");
        assert_eq!(hits.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn evaluate_profile_availability_classifies_available_unavailable_unknown_and_acp_default() {
        let cfg = FenoConfig {
            daemon: DaemonConfig::default(),
            providers: BTreeMap::from([
                (
                    "ollama".into(),
                    ProviderConfig {
                        protocol: ProviderProtocol::OpenaiChat,
                        base_url: "http://127.0.0.1:11434/v1".into(),
                        api_key_env: String::new(),
                        max_concurrency: 2,
                        extra_headers: BTreeMap::new(),
                        enable_explicit_cache_breakpoints: false,
                        acp: None,
                    },
                ),
                (
                    "offline".into(),
                    ProviderConfig {
                        protocol: ProviderProtocol::OpenaiChat,
                        base_url: "http://127.0.0.1:9999/v1".into(),
                        api_key_env: String::new(),
                        max_concurrency: 2,
                        extra_headers: BTreeMap::new(),
                        enable_explicit_cache_breakpoints: false,
                        acp: None,
                    },
                ),
                (
                    "claude_acp".into(),
                    ProviderConfig {
                        protocol: ProviderProtocol::Acp,
                        base_url: String::new(),
                        api_key_env: String::new(),
                        max_concurrency: 1,
                        extra_headers: BTreeMap::new(),
                        enable_explicit_cache_breakpoints: false,
                        acp: Some(AcpProviderConfig::default()),
                    },
                ),
            ]),
            models: BTreeMap::from([
                (
                    "good".into(),
                    ModelProfileConfig {
                        provider: "ollama".into(),
                        model: "qwen3:30b".into(),
                        max_context_tokens: 32768,
                        max_output_tokens: 4096,
                        temperature: 0.0,
                        compaction_trigger_ratio: 0.75,
                    },
                ),
                (
                    "missing".into(),
                    ModelProfileConfig {
                        provider: "ollama".into(),
                        model: "nonexistent".into(),
                        max_context_tokens: 32768,
                        max_output_tokens: 4096,
                        temperature: 0.0,
                        compaction_trigger_ratio: 0.75,
                    },
                ),
                (
                    "unverifiable".into(),
                    ModelProfileConfig {
                        provider: "offline".into(),
                        model: "anything".into(),
                        max_context_tokens: 32768,
                        max_output_tokens: 4096,
                        temperature: 0.0,
                        compaction_trigger_ratio: 0.75,
                    },
                ),
                (
                    "acp_default".into(),
                    ModelProfileConfig {
                        provider: "claude_acp".into(),
                        model: "default".into(),
                        max_context_tokens: 200000,
                        max_output_tokens: 8192,
                        temperature: 0.0,
                        compaction_trigger_ratio: 0.75,
                    },
                ),
            ]),
            mcp_plugins: BTreeMap::new(),
            chat: Default::default(),
            agents: Vec::new(),
        };

        let discovered = vec![
            ProviderModelsDiscoveryDto {
                provider_id: "ollama".into(),
                protocol: "openai_chat".into(),
                reachable: true,
                status_code: Some(200),
                latency_ms: 5,
                fetched_at_ms: 1000,
                cached: false,
                models: vec![DiscoveredModelDto {
                    id: "qwen3:30b".into(),
                    display_name: None,
                    description: None,
                    owned_by: None,
                    context_window: None,
                    max_output_tokens: None,
                    is_default: false,
                }],
                error: None,
                acp_agent: None,
            },
            ProviderModelsDiscoveryDto {
                provider_id: "offline".into(),
                protocol: "openai_chat".into(),
                reachable: false,
                status_code: None,
                latency_ms: 10,
                fetched_at_ms: 1000,
                cached: false,
                models: Vec::new(),
                error: Some("connection refused".into()),
                acp_agent: None,
            },
            ProviderModelsDiscoveryDto {
                provider_id: "claude_acp".into(),
                protocol: "acp".into(),
                reachable: true,
                status_code: Some(200),
                latency_ms: 120,
                fetched_at_ms: 1000,
                cached: false,
                models: vec![DiscoveredModelDto {
                    id: "claude-sonnet-4-5".into(),
                    display_name: Some("Claude Sonnet 4.5".into()),
                    description: None,
                    owned_by: None,
                    context_window: None,
                    max_output_tokens: None,
                    is_default: true,
                }],
                error: None,
                acp_agent: Some(AcpAgentProbeInfo {
                    name: "claude-code".into(),
                    version: None,
                    auth_methods: Vec::new(),
                    resolved_toolchain_mounts: Vec::new(),
                    security_posture: "croft_zero_secrets".into(),
                }),
            },
        ];

        let avail = evaluate_profile_availability(&cfg, &discovered);
        assert_eq!(avail["good"], ModelProfileAvailability::Available);
        assert_eq!(avail["missing"], ModelProfileAvailability::Unavailable);
        assert_eq!(avail["unverifiable"], ModelProfileAvailability::Unknown);
        assert_eq!(avail["acp_default"], ModelProfileAvailability::Available);
    }
}
