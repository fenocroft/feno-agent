use anyhow::{Context, Result, anyhow, bail, ensure};
use feno_protocol::{McpPluginTransportKind, catalog::*};
use globset::Glob;
use reqwest::{Client, StatusCode, Url, header};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    env, fs,
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

const INDEX_URL: &str = "https://fenocroft.dev/catalog/v1/index.json";
const BOOTSTRAP: &str = include_str!("../bootstrap.json");
const TTL: Duration = Duration::from_secs(3600);
const MAX_INDEX_BYTES: usize = 8 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
struct CachedIndex {
    #[serde(rename = "_etag", default, skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    #[serde(flatten)]
    index: CatalogIndex,
}

pub(super) struct LoadedIndex {
    pub index: CatalogIndex,
    pub source: &'static str,
    pub refresh_error: Option<String>,
}

pub(super) async fn load(force: bool) -> Result<LoadedIndex> {
    let path = env::var_os("XDG_CACHE_HOME")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env::var_os("HOME").unwrap_or_default()).join(".cache"))
        .join("feno/catalog-index.json");
    let client = Client::builder()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(8))
        .build()?;
    load_from(&path, &client, INDEX_URL, force).await
}

async fn load_from(path: &Path, client: &Client, url: &str, force: bool) -> Result<LoadedIndex> {
    let cached = read_cache(path).ok();
    let fresh = fs::metadata(path)
        .and_then(|meta| meta.modified())
        .ok()
        .and_then(|modified| modified.elapsed().ok())
        .is_some_and(|age| age < TTL);
    if !force
        && fresh
        && let Some(cached) = cached
    {
        return Ok(LoadedIndex {
            index: cached.index,
            source: "cache",
            refresh_error: None,
        });
    }
    let result = refresh(client, url, cached.as_ref()).await;
    match result {
        Ok(new) => {
            let (cached, source) = match new {
                Some(index) => (index, "remote"),
                None => (
                    cached.context("catalog returned 304 without a cache")?,
                    "cache",
                ),
            };
            let save_error = write_cache(path, &cached)
                .err()
                .map(|err| format!("{err:#}"));
            Ok(LoadedIndex {
                index: cached.index,
                source,
                refresh_error: save_error,
            })
        }
        Err(err) => {
            let (index, source) = match cached {
                Some(cached) => (cached.index, "stale cache"),
                None => {
                    let index = serde_json::from_str(BOOTSTRAP)?;
                    validate(&index).context("invalid embedded plugin catalog")?;
                    (index, "embedded bootstrap")
                }
            };
            Ok(LoadedIndex {
                index,
                source,
                refresh_error: Some(format!("{err:#}")),
            })
        }
    }
}

fn read_cache(path: &Path) -> Result<CachedIndex> {
    ensure!(
        fs::metadata(path)?.len() <= MAX_INDEX_BYTES as u64,
        "catalog cache is too large"
    );
    let cached: CachedIndex = serde_json::from_slice(&fs::read(path)?)?;
    validate(&cached.index)?;
    Ok(cached)
}

fn write_cache(path: &Path, cached: &CachedIndex) -> Result<()> {
    let dir = path
        .parent()
        .context("catalog cache has no parent directory")?;
    fs::create_dir_all(dir)?;
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    serde_json::to_writer(&mut temp, cached)?;
    temp.flush()?;
    temp.persist(path)?;
    Ok(())
}

async fn refresh(
    client: &Client,
    url: &str,
    cached: Option<&CachedIndex>,
) -> Result<Option<CachedIndex>> {
    let mut request = client.get(url);
    let etag = cached.and_then(|cached| cached.etag.as_deref());
    if let Some(etag) = etag {
        request = request.header(header::IF_NONE_MATCH, etag);
    }
    let mut response = request
        .send()
        .await
        .context("could not fetch plugin catalog")?;
    if response.status() == StatusCode::NOT_MODIFIED && etag.is_some() {
        return Ok(None);
    }
    ensure!(
        response.status() == StatusCode::OK,
        "plugin catalog returned HTTP {}",
        response.status()
    );
    let etag = response
        .headers()
        .get(header::ETAG)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            bytes.len() + chunk.len() <= MAX_INDEX_BYTES,
            "plugin catalog is too large"
        );
        bytes.extend_from_slice(&chunk);
    }
    let index = serde_json::from_slice(&bytes).context("invalid catalog JSON")?;
    validate(&index)?;
    Ok(Some(CachedIndex { etag, index }))
}

fn validate(index: &CatalogIndex) -> Result<()> {
    ensure!(
        index.schema_version == 1,
        "unsupported catalog schema {}",
        index.schema_version
    );
    let mut ids = HashSet::new();
    for plugin in &index.plugins {
        let id = &plugin.id;
        ensure!(
            (2..=32).contains(&id.len())
                && id.as_bytes()[0].is_ascii_alphanumeric()
                && id
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b"_-".contains(&c))
                && !id.contains("__"),
            "invalid catalog plugin ID {id:?}"
        );
        ensure!(ids.insert(id), "duplicate catalog plugin ID {id}");
        validate_plugin(plugin).with_context(|| format!("invalid catalog entry for {id}"))?;
    }
    Ok(())
}

fn validate_plugin(plugin: &CatalogPlugin) -> Result<()> {
    if plugin.tier == CatalogTier::Official {
        ensure!(
            plugin
                .repo_slug
                .as_deref()
                .and_then(|slug| slug.strip_prefix("fenocroft/"))
                .is_some_and(safe_name),
            "official plugins require a fenocroft repository slug"
        );
    }
    let distribution = &plugin.distribution;
    let template = &plugin.config_template;
    if distribution.oci_image.is_some()
        || (distribution.kind == CatalogDistributionKind::ContainerStdio
            && !distribution.pending_first_release)
    {
        pinned_image(plugin)?;
    }
    for name in [
        &distribution.binary_name,
        &distribution.apt_package,
        &distribution.rpm_package,
    ]
    .into_iter()
    .flatten()
    {
        ensure!(safe_name(name), "invalid binary or package name {name:?}");
    }
    match distribution.kind {
        CatalogDistributionKind::NativeBinary => {
            ensure!(
                template.transport == McpPluginTransportKind::Stdio,
                "native plugins require stdio transport"
            );
            if !distribution.pending_first_release {
                ensure!(distribution.binary_name.is_some(), "missing binary_name");
                ensure!(!distribution.archives.is_empty(), "missing pinned archives");
                for archive in distribution.archives.values() {
                    https_url(&archive.url)?;
                    sha256(&archive.sha256)?;
                }
            }
        }
        CatalogDistributionKind::ContainerStdio => {
            ensure!(
                template.transport == McpPluginTransportKind::Stdio,
                "container plugins require stdio transport"
            );
        }
        CatalogDistributionKind::RemoteHttp => {
            ensure!(
                template.transport == McpPluginTransportKind::Http,
                "remote plugins require HTTP transport"
            );
            if !distribution.pending_first_release {
                https_url(
                    distribution
                        .url
                        .as_deref()
                        .or(template.url.as_deref())
                        .context("missing HTTP URL")?,
                )?;
            }
        }
    }
    for name in template
        .required_host_env
        .keys()
        .chain(template.required_host_env.values())
        .chain(&template.env_passthrough)
        .chain(&template.bearer_token_env)
    {
        ensure!(
            name.as_bytes()
                .first()
                .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
                && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'),
            "invalid environment variable name {name:?}"
        );
    }
    if let Some(platform) = template_platform(plugin) {
        ensure!(
            platform
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c)),
            "invalid chat platform {platform:?}"
        );
    } else if plugin.capabilities.roles.contains(&CatalogRole::FenoChat) {
        bail!("chat plugins require a chat platform");
    }
    let preset = &plugin.policy_preset;
    for pattern in &preset.readonly_tools {
        tool_glob(pattern)?;
    }
    let prefix = format!("mcp.{}.", plugin.id);
    for pattern in preset
        .autonomous
        .iter()
        .chain(&preset.require_approval)
        .chain(&preset.deny)
    {
        tool_glob(
            pattern
                .strip_prefix(&prefix)
                .with_context(|| format!("policy glob {pattern:?} must start with {prefix}"))?,
        )?;
    }
    for pattern in &preset.autonomous {
        ensure!(
            preset
                .readonly_tools
                .iter()
                .any(|read| pattern.strip_prefix(&prefix) == Some(read)),
            "autonomous policy glob {pattern:?} must be listed in readonly_tools"
        );
    }
    Ok(())
}

fn tool_glob(pattern: &str) -> Result<Glob> {
    ensure!(
        !pattern.is_empty() && pattern == pattern.trim() && !pattern.chars().any(char::is_control),
        "invalid tool glob {pattern:?}"
    );
    Glob::new(pattern).with_context(|| format!("invalid tool glob {pattern:?}"))
}

pub(super) fn template_platform(plugin: &CatalogPlugin) -> Option<&str> {
    plugin
        .capabilities
        .chat_platform
        .as_deref()
        .filter(|name| !name.is_empty())
}

fn safe_name(name: &str) -> bool {
    name.as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphanumeric)
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.+".contains(&c))
}

fn https_url(raw: &str) -> Result<Url> {
    let url = Url::parse(raw)?;
    ensure!(
        url.scheme() == "https"
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none(),
        "plugin URL must use HTTPS and contain no credentials"
    );
    Ok(url)
}

pub(super) fn sha256(digest: &str) -> Result<[u8; 32]> {
    let mut bytes = [0; 32];
    hex::decode_to_slice(digest, &mut bytes).context("invalid SHA-256 digest")?;
    ensure!(
        bytes != [0; 32],
        "placeholder SHA-256 digest is not installable"
    );
    Ok(bytes)
}

pub(super) fn pinned_image(plugin: &CatalogPlugin) -> Result<&str> {
    ensure!(
        plugin.distribution.kind != CatalogDistributionKind::RemoteHttp,
        "remote HTTP plugins have no container delivery"
    );
    let image = plugin
        .distribution
        .oci_image
        .as_deref()
        .context("no pinned OCI image is published")?;
    let (name, digest) = image
        .rsplit_once("@sha256:")
        .context("OCI image must end with @sha256:<digest>")?;
    ensure!(
        name.as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
            && name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"/:._-".contains(&c)),
        "invalid OCI image name"
    );
    sha256(digest)?;
    ensure!(
        digest.bytes().all(|byte| !byte.is_ascii_uppercase()),
        "OCI image digest must use lowercase hex"
    );
    if plugin.tier == CatalogTier::Official {
        let expected = format!("ghcr.io/fenocroft/feno-mcp-{}", plugin.id);
        ensure!(
            name == expected,
            "official OCI image must use {expected}@sha256:<digest>"
        );
    }
    Ok(image)
}

pub(super) fn find<'a>(index: &'a CatalogIndex, id: &str) -> Result<&'a CatalogPlugin> {
    index
        .plugins
        .iter()
        .find(|plugin| plugin.id == id)
        .ok_or_else(|| anyhow!("plugin {id:?} is not in the curated catalog"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, http::HeaderMap, response::IntoResponse, routing::get};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[test]
    fn official_container_pin_requires_canonical_repository_and_digest() {
        let index: CatalogIndex = serde_json::from_str(BOOTSTRAP).unwrap();
        let mut forgejo = index
            .plugins
            .into_iter()
            .find(|plugin| plugin.id == "forgejo")
            .unwrap();
        let name = "ghcr.io/fenocroft/feno-mcp-forgejo";
        let digest = "ab".repeat(32);
        for image in [
            format!("{name}:latest"),
            format!("{name}:v1@sha256:{digest}"),
            format!("ghcr.io/elsewhere/feno-mcp-forgejo@sha256:{digest}"),
            format!("ghcr.io/fenocroft/feno-mcp-github@sha256:{digest}"),
            format!("{name}@sha256:{}", "0".repeat(64)),
            format!("{name}@sha256:{}", digest.to_uppercase()),
        ] {
            forgejo.distribution.oci_image = Some(image);
            assert!(pinned_image(&forgejo).is_err());
        }
        forgejo.distribution.oci_image = Some(format!("{name}@sha256:{digest}"));
        assert!(pinned_image(&forgejo).is_ok());
    }

    #[tokio::test]
    async fn catalog_cache_respects_ttl_and_revalidates_etag() {
        let hits = Arc::new(AtomicUsize::new(0));
        let request_hits = hits.clone();
        let router = Router::new().route(
            "/index.json",
            get(move |headers: HeaderMap| {
                let hits = request_hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    if headers
                        .get(header::IF_NONE_MATCH)
                        .is_some_and(|etag| etag == "\"catalog-v1\"")
                    {
                        return StatusCode::NOT_MODIFIED.into_response();
                    }
                    ([(header::ETAG, "\"catalog-v1\"")], BOOTSTRAP).into_response()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/index.json", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let tmp = tempfile::tempdir().unwrap();
        let cache = tmp.path().join("catalog-index.json");
        let client = Client::builder().no_proxy().build().unwrap();

        let fetched = load_from(&cache, &client, &url, false).await.unwrap();
        assert_eq!(fetched.source, "remote");
        let cached = load_from(&cache, &client, &url, false).await.unwrap();
        assert_eq!(cached.source, "cache");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        let refreshed = load_from(&cache, &client, &url, true).await.unwrap();
        assert_eq!(refreshed.source, "cache");
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        assert_eq!(fetched.index.plugins.len(), refreshed.index.plugins.len());
        server.abort();
        let stale = load_from(&cache, &client, "http://127.0.0.1:1", true)
            .await
            .unwrap();
        assert_eq!(stale.source, "stale cache");
        assert!(stale.refresh_error.is_some());
    }
}
