//! Catalog-backed `feno skill` subcommands (`sync`, `search`, `info`, `install`, `update`,
//! `remove`) plus offline fallback for `ls` and `inspect`.

use crate::{
    cli::write_output,
    client::{ControlClient, encode_uri_component},
    knowledge::format_skills,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use clap::Subcommand;
use feno_protocol::{
    FenoConfig, RunMode, expand_path,
    paths::{PlatformPaths, is_executable_file},
    skills::{CatalogSkill, SkillManifest, SkillOrigin, SkillsCatalogIndex, is_valid_skill_slug},
};
use globset::{Glob, GlobSetBuilder};
use http::Method;
use reqwest::{Client, StatusCode, Url, header};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    env, fs,
    io::{Read, Seek, Write},
    os::unix::fs::PermissionsExt,
    path::{Component, Path, PathBuf},
    time::Duration,
};
use tokio::io::AsyncWriteExt;

const DEFAULT_SKILLS_INDEX_URL: &str = "https://fenocroft.dev/skills/v1/index.json";
const BOOTSTRAP_SKILLS_INDEX: &str = include_str!("skills_bootstrap.json");
const CACHE_TTL: Duration = Duration::from_secs(3600);
const MAX_INDEX_BYTES: usize = 8 * 1024 * 1024;
const MAX_ARCHIVE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_UNPACKED_BYTES: u64 = 512 * 1024;
const MAX_SKILL_FILES: usize = 128;
const MAX_SKILL_FILE_BYTES: usize = 32 * 1024;
const MAX_SKILL_PACK_BYTES: usize = 128 * 1024;

#[derive(Debug, Clone, Subcommand)]
pub enum SkillCommands {
    /// List discovered skills and their sandbox paths.
    Ls {
        #[arg(long)]
        agent: Option<String>,
    },
    /// Show an installed skill's instructions and bundled files.
    Inspect {
        name: String,
        #[arg(long)]
        agent: Option<String>,
    },
    /// Refresh the curated skills catalog cache.
    Sync,
    /// Search the curated skills catalog.
    Search {
        query: Option<String>,
        #[arg(long, value_parser = ["debugging", "review", "refactoring", "ops", "release"])]
        category: Option<String>,
    },
    /// Show catalog metadata, bundled scripts/references, recommended plugins, and SHA-256.
    Info { slug: String },
    /// Install a skill from the curated catalog, a local directory, or an HTTPS git repository.
    Install {
        slug_or_path_or_url: String,
        /// Install into the current repository's `.feno/skills/` instead of `~/.config/feno/skills/`.
        #[arg(long)]
        repo: bool,
    },
    /// Upgrade installed user or repo skills against the curated catalog.
    Update {
        slug: Option<String>,
        /// Update skills inside the current repository's `.feno/skills/`.
        #[arg(long)]
        repo: bool,
    },
    /// Remove an installed user or repo skill.
    #[command(visible_alias = "rm")]
    Remove {
        slug: String,
        /// Remove from the current repository's `.feno/skills/`.
        #[arg(long)]
        repo: bool,
    },
}

#[derive(Deserialize, Serialize)]
struct CachedSkillsIndex {
    #[serde(rename = "_etag", default, skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    #[serde(flatten)]
    index: SkillsCatalogIndex,
}

pub(crate) struct LoadedSkillsIndex {
    pub index: SkillsCatalogIndex,
    pub source: &'static str,
    pub refresh_error: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct LocalSkill {
    pub manifest: SkillManifest,
    pub origin: SkillOrigin,
    pub body: String,
    pub scripts: Vec<String>,
    pub references: Vec<String>,
}

impl LocalSkill {
    pub(crate) fn sandbox_path(&self) -> String {
        if self.origin == SkillOrigin::Repo {
            format!("/workspace/.feno/skills/{}", self.manifest.name)
        } else {
            format!("/run/feno/skills/{}", self.manifest.name)
        }
    }
}

pub(crate) async fn run(
    action: &SkillCommands,
    client: Option<&ControlClient>,
    config_path: Option<&Path>,
    json_mode: bool,
    out: &mut (impl Write + Send + ?Sized),
) -> Result<()> {
    let paths = PlatformPaths::discover();
    let cfg_path = config_path
        .map(|p| expand_path(&p.to_string_lossy()))
        .unwrap_or_else(|| paths.config_file());
    let cwd = env::current_dir().ok();

    match action {
        SkillCommands::Ls { agent } => {
            if let Some(client) = client {
                let mut path = "/v1/skills".to_string();
                if let Some(agent) = agent {
                    path.push_str("?agent=");
                    path.push_str(&encode_uri_component(agent));
                }
                if let Ok(value) = client.request_json::<(), Value>(Method::GET, &path, None).await {
                    write_output(out, json_mode, &value, format_skills)?;
                    out.flush()?;
                    return Ok(());
                }
            }
            let local = discover_local_skills(&paths, cwd.as_deref(), &cfg_path, agent.as_deref())?;
            let value = Value::Array(
                local
                    .values()
                    .map(|skill| {
                        json!({
                            "manifest": skill.manifest,
                            "origin": skill.origin,
                            "sandbox_path": skill.sandbox_path(),
                        })
                    })
                    .collect(),
            );
            write_output(out, json_mode, &value, format_skills)?;
        }
        SkillCommands::Inspect { name, agent } => {
            if let Some(client) = client {
                let mut path = format!("/v1/skills/{}", encode_uri_component(name));
                if let Some(agent) = agent {
                    path.push_str("?agent=");
                    path.push_str(&encode_uri_component(agent));
                }
                if let Ok(value) = client.request_json::<(), Value>(Method::GET, &path, None).await {
                    write_output(out, json_mode, &value, format_skills)?;
                    out.flush()?;
                    return Ok(());
                }
            }
            let local = discover_local_skills(&paths, cwd.as_deref(), &cfg_path, agent.as_deref())?;
            let skill = local
                .get(name)
                .ok_or_else(|| anyhow!("skill '{name}' not found"))?;
            let value = json!({
                "manifest": skill.manifest,
                "origin": skill.origin,
                "sandbox_path": skill.sandbox_path(),
                "instructions": skill.body,
                "scripts": skill.scripts,
                "references": skill.references,
                "estimated_tokens": skill.body.len().div_ceil(4),
            });
            write_output(out, json_mode, &value, format_skills)?;
        }
        SkillCommands::Sync => {
            let loaded = load_skills_index(true).await?;
            let count = loaded.index.skills.len();
            write_output(
                out,
                json_mode,
                &json!({
                    "source": loaded.source,
                    "generated_at": loaded.index.generated_at,
                    "skill_count": count,
                    "refresh_error": loaded.refresh_error,
                }),
                |_| {
                    let mut msg = format!("Skills catalog: {count} skill(s) from {}.\n", loaded.source);
                    if let Some(err) = &loaded.refresh_error {
                        msg.push_str(&format!("Refresh: {err}\n"));
                    }
                    msg
                },
            )?;
        }
        SkillCommands::Search { query, category } => {
            let loaded = load_skills_index(false).await?;
            let local = discover_local_skills(&paths, cwd.as_deref(), &cfg_path, None)?;
            let query_lc = query.as_deref().map(str::to_lowercase);
            let mut rows = Vec::new();
            for skill in &loaded.index.skills {
                if category
                    .as_deref()
                    .is_some_and(|cat| skill.category.as_str() != cat)
                {
                    continue;
                }
                if let Some(q) = query_lc.as_deref()
                    && !skill.name.to_lowercase().contains(q)
                    && !skill.description.to_lowercase().contains(q)
                    && !skill.category.as_str().contains(q)
                {
                    continue;
                }
                let installed = local
                    .get(&skill.name)
                    .map(|s| s.origin.as_str())
                    .unwrap_or("-");
                rows.push(SkillSearchRow {
                    name: &skill.name,
                    category: skill.category.as_str(),
                    modes: skill.allowed_modes.iter().map(|m| m.as_str()).collect(),
                    stage1_tokens: skill.stage1_tokens,
                    stage2_tokens: skill.stage2_tokens,
                    installed,
                    description: &skill.description,
                });
            }
            rows.sort_by_key(|r| r.name);
            write_output(out, json_mode, &rows, |rows| format_skill_search(rows))?;
        }
        SkillCommands::Info { slug } => {
            let loaded = load_skills_index(false).await?;
            let skill = loaded
                .index
                .skills
                .iter()
                .find(|s| s.name == *slug)
                .ok_or_else(|| anyhow!("skill '{slug}' is not in the skills catalog"))?;
            let local = discover_local_skills(&paths, cwd.as_deref(), &cfg_path, None)?;
            let installed_origin = local.get(slug).map(|s| s.origin.as_str());
            let missing_plugins = missing_recommended_plugins(&paths, &cfg_path, &skill.recommended_plugins);
            write_output(
                out,
                json_mode,
                &json!({
                    "skill": skill,
                    "installed": installed_origin,
                    "missing_recommended_plugins": missing_plugins,
                }),
                |_| {
                    let mut text = String::new();
                    use std::fmt::Write as _;
                    let _ = writeln!(text, "{} ({}) [{}]", skill.name, skill.version, skill.category.as_str());
                    let _ = writeln!(text, "Description: {}", skill.description);
                    let _ = writeln!(
                        text,
                        "Modes: {}",
                        skill
                            .allowed_modes
                            .iter()
                            .map(|m| m.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    );
                    let _ = writeln!(
                        text,
                        "Tokens: ~{} stage-1 / ~{} stage-2",
                        skill.stage1_tokens, skill.stage2_tokens
                    );
                    let _ = writeln!(text, "Installed: {}", installed_origin.unwrap_or("no"));
                    let _ = writeln!(
                        text,
                        "Required tools: {}",
                        if skill.required_tools.is_empty() {
                            "(none)".into()
                        } else {
                            skill.required_tools.join(", ")
                        }
                    );
                    let _ = writeln!(
                        text,
                        "Recommended plugins: {}",
                        if skill.recommended_plugins.is_empty() {
                            "(none)".into()
                        } else {
                            skill.recommended_plugins.join(", ")
                        }
                    );
                    let _ = writeln!(
                        text,
                        "Scripts: {}",
                        if skill.scripts.is_empty() {
                            "(none)".into()
                        } else {
                            skill.scripts.join(", ")
                        }
                    );
                    let _ = writeln!(
                        text,
                        "References: {}",
                        if skill.references.is_empty() {
                            "(none)".into()
                        } else {
                            skill.references.join(", ")
                        }
                    );
                    let _ = writeln!(text, "Archive: {}", skill.archive_url);
                    let _ = writeln!(text, "SHA-256: {}", skill.sha256);
                    if !missing_plugins.is_empty() {
                        let _ = writeln!(
                            text,
                            "Warning: recommended plugin(s) not installed: {} (run `feno plugin install <id>`)",
                            missing_plugins.join(", ")
                        );
                    }
                    text
                },
            )?;
        }
        SkillCommands::Install {
            slug_or_path_or_url,
            repo,
        } => {
            let result =
                install_skill(&paths, cwd.as_deref(), client, slug_or_path_or_url, *repo).await?;
            write_output(out, json_mode, &result, format_skills)?;
        }
        SkillCommands::Update { slug, repo } => {
            let report = update_skills(&paths, cwd.as_deref(), slug.as_deref(), *repo).await?;
            write_output(out, json_mode, &report, |r| {
                let mut text = String::new();
                use std::fmt::Write as _;
                for item in &r.updated {
                    let _ = writeln!(text, "Updated {} ({} -> {})", item.name, item.from, item.to);
                }
                for item in &r.up_to_date {
                    let _ = writeln!(text, "Up to date: {item}");
                }
                for item in &r.system_managed {
                    let _ = writeln!(
                        text,
                        "Shared skill '{item}' is provided by the installation at {}; `feno skill update` only updates catalog-managed user or repo skills.",
                        paths.share_dir.join("skills").join(item).display()
                    );
                }
                if text.is_empty() {
                    text.push_str("No catalog-managed skills to update.\n");
                }
                text
            })?;
        }
        SkillCommands::Remove { slug, repo } => {
            ensure!(is_valid_skill_slug(slug), "invalid skill slug '{slug}'");
            let target_root = target_skills_root(&paths, cwd.as_deref(), *repo)?;
            let target_dir = target_root.join(slug);
            if !target_dir.exists() {
                let system_dir = paths.share_dir.join("skills").join(slug);
                if system_dir.exists() {
                    bail!(
                        "skill '{slug}' is in the shared skills directory at {}; `feno skill remove` only removes user or repo skills",
                        system_dir.display()
                    );
                }
                bail!("skill '{slug}' is not installed in {}", target_root.display());
            }
            fs::remove_dir_all(&target_dir)
                .with_context(|| format!("failed removing {}", target_dir.display()))?;
            write_output(
                out,
                json_mode,
                &json!({"name": slug, "removed": target_dir}),
                |_| format!("Removed skill '{slug}' from {}.\n", target_dir.display()),
            )?;
        }
    }

    out.flush()?;
    Ok(())
}

/// Public helper reused by `feno routine install --install-deps`.
pub(crate) async fn install_catalog_skill_by_slug(
    paths: &PlatformPaths,
    slug: &str,
    repo: bool,
) -> Result<PathBuf> {
    let cwd = env::current_dir().ok();
    let target_root = target_skills_root(paths, cwd.as_deref(), repo)?;
    let loaded = load_skills_index(false).await?;
    let entry = loaded
        .index
        .skills
        .iter()
        .find(|s| s.name == slug)
        .ok_or_else(|| anyhow!("skill '{slug}' is not in the curated skills catalog"))?;
    install_catalog_archive(entry, &target_root, true).await
}

async fn install_skill(
    paths: &PlatformPaths,
    cwd: Option<&Path>,
    client: Option<&ControlClient>,
    source: &str,
    repo: bool,
) -> Result<Value> {
    let looks_like_url = source.contains("://");
    let expanded = expand_path(source);
    let looks_like_path = source.starts_with('/')
        || source.starts_with("./")
        || source.starts_with("../")
        || source.starts_with("~/")
        || expanded.exists();

    if looks_like_url || looks_like_path {
        if !repo && let Some(client) = client {
            let resolved = if looks_like_url {
                source.to_string()
            } else {
                std::path::absolute(&expanded)?.display().to_string()
            };
            if let Ok(val) = client
                .request_json(
                    Method::POST,
                    "/v1/skills/install",
                    Some(&json!({ "source": resolved })),
                )
                .await
            {
                return Ok(val);
            }
        }
        let target_root = target_skills_root(paths, cwd, repo)?;
        let installed = if looks_like_url {
            install_git_skill(source, &target_root).await?
        } else {
            install_local_dir(&expanded, &target_root, false)?
        };
        return Ok(json!({ "path": installed }));
    }

    ensure!(
        is_valid_skill_slug(source),
        "'{source}' is not a valid skill slug, local path, or HTTPS git URL"
    );
    let target_root = target_skills_root(paths, cwd, repo)?;
    let mut loaded = load_skills_index(false).await?;
    if !loaded.index.skills.iter().any(|s| s.name == source) {
        if let Ok(refreshed) = load_skills_index(true).await {
            loaded = refreshed;
        }
    }
    let entry = loaded
        .index
        .skills
        .iter()
        .find(|s| s.name == source)
        .ok_or_else(|| anyhow!("skill '{source}' is not in the skills catalog"))?;
    let installed = install_catalog_archive(entry, &target_root, true).await?;
    Ok(json!({
        "name": entry.name,
        "version": entry.version,
        "sha256": entry.sha256,
        "path": installed,
    }))
}

#[derive(Serialize)]
struct UpdatedSkill {
    name: String,
    from: String,
    to: String,
}

#[derive(Serialize)]
struct UpdateReport {
    updated: Vec<UpdatedSkill>,
    up_to_date: Vec<String>,
    system_managed: Vec<String>,
}

async fn update_skills(
    paths: &PlatformPaths,
    cwd: Option<&Path>,
    only_slug: Option<&str>,
    repo: bool,
) -> Result<UpdateReport> {
    if let Some(slug) = only_slug {
        ensure!(is_valid_skill_slug(slug), "invalid skill slug '{slug}'");
    }
    let loaded = load_skills_index(true).await?;
    let target_root = target_skills_root(paths, cwd, repo)?;
    let installed_target = scan_skills_dir(
        &target_root,
        if repo {
            SkillOrigin::Repo
        } else {
            SkillOrigin::User
        },
    );
    let installed_system = scan_skills_dir(&paths.share_dir.join("skills"), SkillOrigin::System);

    let mut report = UpdateReport {
        updated: Vec::new(),
        up_to_date: Vec::new(),
        system_managed: Vec::new(),
    };

    let targets: Vec<String> = if let Some(slug) = only_slug {
        vec![slug.to_string()]
    } else {
        let mut names: Vec<String> = installed_target.keys().cloned().collect();
        for sys_name in installed_system.keys() {
            if !installed_target.contains_key(sys_name) {
                names.push(sys_name.clone());
            }
        }
        names.sort();
        names
    };

    for name in targets {
        if let Some(local) = installed_target.get(&name) {
            let Some(catalog_entry) = loaded.index.skills.iter().find(|s| s.name == name) else {
                continue;
            };
            let current_ver = local.manifest.version.as_deref().unwrap_or("0.0.0");
            if current_ver != catalog_entry.version {
                install_catalog_archive(catalog_entry, &target_root, true).await?;
                report.updated.push(UpdatedSkill {
                    name,
                    from: current_ver.to_string(),
                    to: catalog_entry.version.clone(),
                });
            } else {
                report.up_to_date.push(name);
            }
        } else if installed_system.contains_key(&name) {
            report.system_managed.push(name);
        } else if only_slug.is_some() {
            bail!("skill '{name}' is not installed");
        }
    }
    Ok(report)
}

fn target_skills_root(paths: &PlatformPaths, cwd: Option<&Path>, repo: bool) -> Result<PathBuf> {
    if repo {
        Ok(cwd
            .context("unable to determine current working directory for --repo")?
            .join(".feno/skills"))
    } else {
        Ok(paths.config_dir.join("skills"))
    }
}

pub(crate) async fn load_skills_index(force: bool) -> Result<LoadedSkillsIndex> {
    let cache_path = cache_dir().join("skills-index.json");
    let custom_url = env::var("FENO_SKILLS_INDEX_URL")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let url = custom_url
        .as_deref()
        .unwrap_or(DEFAULT_SKILLS_INDEX_URL);
    let client = build_http_client(url, custom_url.is_some())?;
    load_skills_index_from(&cache_path, &client, url, force).await
}

pub(crate) fn cache_dir() -> PathBuf {
    env::var_os("XDG_CACHE_HOME")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env::var_os("HOME").unwrap_or_default()).join(".cache"))
        .join("feno")
}

pub(crate) fn is_loopback_http_url(raw: &str) -> bool {
    Url::parse(raw).ok().is_some_and(|u| {
        u.scheme() == "http"
            && matches!(
                u.host_str(),
                Some("127.0.0.1" | "localhost" | "[::1]" | "::1")
            )
    })
}

pub(crate) fn validate_download_url(raw: &str, allow_loopback_http: bool) -> Result<Url> {
    let url = Url::parse(raw).with_context(|| format!("invalid URL '{raw}'"))?;
    ensure!(
        url.host().is_some() && url.username().is_empty() && url.password().is_none(),
        "URL must have a host and contain no embedded credentials"
    );
    if url.scheme() == "https" {
        return Ok(url);
    }
    if allow_loopback_http && is_loopback_http_url(raw) {
        return Ok(url);
    }
    bail!("remote URL must use HTTPS: {raw}")
}

pub(crate) fn build_http_client(url: &str, allow_loopback_http: bool) -> Result<Client> {
    let loopback = allow_loopback_http && is_loopback_http_url(url);
    let mut builder = Client::builder().timeout(Duration::from_secs(15));
    if loopback {
        builder = builder.no_proxy();
    } else {
        builder = builder.https_only(true);
    }
    Ok(builder.build()?)
}

async fn load_skills_index_from(
    path: &Path,
    client: &Client,
    url: &str,
    force: bool,
) -> Result<LoadedSkillsIndex> {
    let cached = read_skills_cache(path).ok();
    let fresh = fs::metadata(path)
        .and_then(|meta| meta.modified())
        .ok()
        .and_then(|modified| modified.elapsed().ok())
        .is_some_and(|age| age < CACHE_TTL);
    if !force
        && fresh
        && let Some(cached) = cached
    {
        return Ok(LoadedSkillsIndex {
            index: cached.index,
            source: "cache",
            refresh_error: None,
        });
    }
    match refresh_skills_index(client, url, cached.as_ref()).await {
        Ok(Some(new_cached)) => {
            let save_err = write_skills_cache(path, &new_cached)
                .err()
                .map(|e| format!("{e:#}"));
            Ok(LoadedSkillsIndex {
                index: new_cached.index,
                source: "remote",
                refresh_error: save_err,
            })
        }
        Ok(None) => {
            let cached = cached.context("skills index returned 304 without a local cache")?;
            let save_err = write_skills_cache(path, &cached)
                .err()
                .map(|e| format!("{e:#}"));
            Ok(LoadedSkillsIndex {
                index: cached.index,
                source: "cache",
                refresh_error: save_err,
            })
        }
        Err(err) => {
            let (index, source) = match cached {
                Some(cached) => (cached.index, "stale cache"),
                None => {
                    let index: SkillsCatalogIndex = serde_json::from_str(BOOTSTRAP_SKILLS_INDEX)?;
                    (index, "embedded bootstrap")
                }
            };
            Ok(LoadedSkillsIndex {
                index,
                source,
                refresh_error: Some(format!("{err:#}")),
            })
        }
    }
}

fn read_skills_cache(path: &Path) -> Result<CachedSkillsIndex> {
    ensure!(
        fs::metadata(path)?.len() <= MAX_INDEX_BYTES as u64,
        "skills index cache exceeds size limit"
    );
    let cached: CachedSkillsIndex = serde_json::from_slice(&fs::read(path)?)?;
    validate_skills_index(&cached.index)?;
    Ok(cached)
}

fn write_skills_cache(path: &Path, cached: &CachedSkillsIndex) -> Result<()> {
    let dir = path.parent().context("skills cache has no parent dir")?;
    fs::create_dir_all(dir)?;
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    serde_json::to_writer(&mut temp, cached)?;
    temp.flush()?;
    temp.persist(path)?;
    Ok(())
}

async fn refresh_skills_index(
    client: &Client,
    url: &str,
    cached: Option<&CachedSkillsIndex>,
) -> Result<Option<CachedSkillsIndex>> {
    let mut req = client.get(url);
    let etag = cached.and_then(|c| c.etag.as_deref());
    if let Some(etag) = etag {
        req = req.header(header::IF_NONE_MATCH, etag);
    }
    let mut resp = req.send().await.context("could not fetch skills catalog")?;
    if resp.status() == StatusCode::NOT_MODIFIED && etag.is_some() {
        return Ok(None);
    }
    ensure!(
        resp.status() == StatusCode::OK,
        "skills catalog returned HTTP {}",
        resp.status()
    );
    let etag = resp
        .headers()
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let mut bytes = Vec::new();
    while let Some(chunk) = resp.chunk().await? {
        ensure!(
            bytes.len() + chunk.len() <= MAX_INDEX_BYTES,
            "skills catalog exceeds maximum size"
        );
        bytes.extend_from_slice(&chunk);
    }
    let index: SkillsCatalogIndex =
        serde_json::from_slice(&bytes).context("invalid skills catalog JSON")?;
    validate_skills_index(&index)?;
    Ok(Some(CachedSkillsIndex { etag, index }))
}

fn validate_skills_index(index: &SkillsCatalogIndex) -> Result<()> {
    ensure!(
        index.schema_version == 1,
        "unsupported skills catalog schema {}",
        index.schema_version
    );
    let mut seen = HashSet::new();
    let allow_loopback = env::var("FENO_SKILLS_INDEX_URL")
        .ok()
        .is_some_and(|u| is_loopback_http_url(&u));
    for skill in &index.skills {
        ensure!(
            is_valid_skill_slug(&skill.name),
            "invalid skill slug {:?}",
            skill.name
        );
        ensure!(
            seen.insert(skill.name.as_str()),
            "duplicate skill slug {}",
            skill.name
        );
        validate_download_url(&skill.archive_url, allow_loopback)?;
        parse_sha256_hex(&skill.sha256)?;
    }
    Ok(())
}

pub(crate) fn parse_sha256_hex(digest: &str) -> Result<[u8; 32]> {
    let mut bytes = [0u8; 32];
    hex::decode_to_slice(digest, &mut bytes).context("invalid SHA-256 digest")?;
    ensure!(bytes != [0u8; 32], "placeholder SHA-256 digest rejected");
    Ok(bytes)
}

async fn install_catalog_archive(
    entry: &CatalogSkill,
    target_root: &Path,
    overwrite: bool,
) -> Result<PathBuf> {
    let allow_loopback = env::var("FENO_SKILLS_INDEX_URL")
        .ok()
        .is_some_and(|u| is_loopback_http_url(&u));
    validate_download_url(&entry.archive_url, allow_loopback)?;
    let expected = parse_sha256_hex(&entry.sha256)?;
    let client = build_http_client(&entry.archive_url, allow_loopback)?;

    let mut resp = client
        .get(&entry.archive_url)
        .send()
        .await
        .with_context(|| format!("failed downloading skill archive {}", entry.archive_url))?
        .error_for_status()?;
    let mut downloaded = tokio::fs::File::from_std(tempfile::tempfile()?);
    let mut size: u64 = 0;
    let mut hasher = Sha256::new();
    while let Some(chunk) = resp.chunk().await? {
        size += chunk.len() as u64;
        ensure!(
            size <= MAX_ARCHIVE_BYTES,
            "skill archive exceeds maximum allowed size"
        );
        hasher.update(&chunk);
        downloaded.write_all(&chunk).await?;
    }
    let actual: [u8; 32] = hasher.finalize().into();
    ensure!(
        actual == expected,
        "CHECKSUM_MISMATCH: expected {}, got {}",
        entry.sha256,
        hex::encode(actual)
    );
    downloaded.flush().await?;

    let archive = downloaded.into_std().await;
    let slug = entry.name.clone();
    let target_root = target_root.to_path_buf();
    tokio::task::spawn_blocking(move || {
        extract_verified_skill_archive(archive, &slug, &target_root, overwrite)
    })
    .await?
}

fn extract_verified_skill_archive(
    mut archive: fs::File,
    slug: &str,
    target_root: &Path,
    overwrite: bool,
) -> Result<PathBuf> {
    archive.rewind()?;
    let decoder = zstd::stream::read::Decoder::new(archive)
        .context("failed decoding zstd skill archive")?;
    let mut tar = tar::Archive::new(decoder.take(MAX_UNPACKED_BYTES));

    let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut total_bytes = 0usize;

    for entry in tar.entries()? {
        let mut entry = entry?;
        let entry_type = entry.header().entry_type();
        let raw_path_bytes = entry.path_bytes();
        let raw_path = std::str::from_utf8(&raw_path_bytes)
            .map_err(|_| anyhow!("INVALID_ARCHIVE_ENTRY: non-UTF-8 path in skill archive"))?;

        if raw_path.starts_with('/')
            || raw_path.contains('\\')
            || raw_path.chars().any(char::is_control)
        {
            bail!("INVALID_ARCHIVE_ENTRY: unsafe path '{raw_path}'");
        }
        let path = Path::new(raw_path);
        for comp in path.components() {
            match comp {
                Component::Normal(_) | Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    bail!("INVALID_ARCHIVE_ENTRY: path traversal in '{raw_path}'");
                }
            }
        }
        if entry_type.is_symlink() || entry_type.is_hard_link() {
            bail!("INVALID_ARCHIVE_ENTRY: symlink/hardlink not allowed: '{raw_path}'");
        }
        if entry_type.is_dir() {
            continue;
        }
        if !entry_type.is_file() {
            bail!(
                "INVALID_ARCHIVE_ENTRY: unsupported tar entry type {:?} for '{raw_path}'",
                entry_type
            );
        }

        let cleaned = normalize_skill_entry_path(raw_path, slug)?;
        ensure!(
            files.len() < MAX_SKILL_FILES,
            "INVALID_ARCHIVE_ENTRY: skill archive exceeds {MAX_SKILL_FILES} files"
        );
        let mut buf = Vec::new();
        entry
            .by_ref()
            .take((MAX_SKILL_FILE_BYTES + 1) as u64)
            .read_to_end(&mut buf)?;
        ensure!(
            buf.len() <= MAX_SKILL_FILE_BYTES,
            "INVALID_ARCHIVE_ENTRY: file '{cleaned}' exceeds 32 KiB limit"
        );
        total_bytes += buf.len();
        ensure!(
            total_bytes <= MAX_SKILL_PACK_BYTES,
            "INVALID_ARCHIVE_ENTRY: skill archive exceeds 128 KiB unpacked limit"
        );
        ensure!(
            files.insert(cleaned.clone(), buf).is_none(),
            "INVALID_ARCHIVE_ENTRY: duplicate entry '{cleaned}'"
        );
    }

    ensure!(
        tar.into_inner().limit() > 0,
        "INVALID_ARCHIVE_ENTRY: decompressed skill archive exceeded safety cap"
    );

    let skill_md_bytes = files
        .get("SKILL.md")
        .ok_or_else(|| anyhow!("INVALID_ARCHIVE_ENTRY: archive missing SKILL.md"))?;
    let skill_md = std::str::from_utf8(skill_md_bytes)
        .context("INVALID_ARCHIVE_ENTRY: SKILL.md is not valid UTF-8")?;
    let (manifest, _) = parse_skill_markdown(skill_md)?;
    ensure!(
        manifest.name == slug,
        "INVALID_ARCHIVE_ENTRY: SKILL.md name '{}' does not match catalog slug '{}'",
        manifest.name,
        slug
    );

    write_skill_tree_atomically(target_root, slug, &files, overwrite)
}

fn normalize_skill_entry_path(raw: &str, slug: &str) -> Result<String> {
    let trimmed = raw.trim_start_matches("./");
    let rel = trimmed
        .strip_prefix(&format!("{slug}/"))
        .unwrap_or(trimmed);
    ensure!(
        !rel.is_empty()
            && !rel.starts_with('/')
            && rel
                .split('/')
                .all(|p| !p.is_empty() && p != "." && p != ".."),
        "INVALID_ARCHIVE_ENTRY: invalid relative path '{raw}'"
    );
    let allowed = rel == "SKILL.md"
        || rel == "README.md"
        || rel == "LICENSE"
        || rel.starts_with("scripts/")
        || rel.starts_with("references/");
    ensure!(
        allowed,
        "INVALID_ARCHIVE_ENTRY: unexpected skill archive path '{rel}'"
    );
    Ok(rel.to_string())
}

fn write_skill_tree_atomically(
    target_root: &Path,
    slug: &str,
    files: &BTreeMap<String, Vec<u8>>,
    overwrite: bool,
) -> Result<PathBuf> {
    fs::create_dir_all(target_root)?;
    let destination = target_root.join(slug);
    if destination.exists() && !overwrite {
        bail!("skill '{slug}' already exists at {}", destination.display());
    }
    let stage = tempfile::Builder::new()
        .prefix(".skill-stage-")
        .tempdir_in(target_root)?;
    let pack_dir = stage.path().join(slug);
    fs::create_dir(&pack_dir)?;
    for (rel, body) in files {
        let dest = pack_dir.join(rel);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&dest, body)?;
        let mode = if rel.starts_with("scripts/") {
            0o755
        } else {
            0o644
        };
        fs::set_permissions(&dest, fs::Permissions::from_mode(mode))?;
    }

    if destination.exists() {
        let backup = stage.path().join(".old");
        fs::rename(&destination, &backup)?;
        if let Err(err) = fs::rename(&pack_dir, &destination) {
            let _ = fs::rename(&backup, &destination);
            return Err(err.into());
        }
    } else {
        fs::rename(&pack_dir, &destination)?;
    }
    Ok(destination)
}

fn install_local_dir(source: &Path, target_root: &Path, overwrite: bool) -> Result<PathBuf> {
    ensure!(
        source.is_dir(),
        "local skill path is not a directory: {}",
        source.display()
    );
    let mut files = BTreeMap::new();
    let skill_md = fs::read(source.join("SKILL.md"))
        .with_context(|| format!("missing SKILL.md in {}", source.display()))?;
    let (manifest, _) = parse_skill_markdown(
        std::str::from_utf8(&skill_md).context("SKILL.md is not UTF-8")?,
    )?;
    files.insert("SKILL.md".to_string(), skill_md);
    for subdir in ["scripts", "references"] {
        let dir = source.join(subdir);
        if dir.is_dir() {
            collect_local_dir(&dir, subdir, &mut files)?;
        }
    }
    write_skill_tree_atomically(target_root, &manifest.name, &files, overwrite)
}

fn collect_local_dir(
    dir: &Path,
    prefix: &str,
    files: &mut BTreeMap<String, Vec<u8>>,
) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| anyhow!("non-UTF-8 filename in skill directory"))?;
        let meta = entry.path().symlink_metadata()?;
        let rel = format!("{prefix}/{name}");
        if meta.file_type().is_symlink() {
            bail!("symlinks are not allowed in skill directories: {rel}");
        } else if meta.is_dir() {
            collect_local_dir(&entry.path(), &rel, files)?;
        } else if meta.is_file() {
            let bytes = fs::read(entry.path())?;
            ensure!(bytes.len() <= MAX_SKILL_FILE_BYTES, "skill file exceeds 32 KiB: {rel}");
            files.insert(rel, bytes);
        }
    }
    Ok(())
}

async fn install_git_skill(source: &str, target_root: &Path) -> Result<PathBuf> {
    let url = validate_download_url(source, false)?;
    let temp = tempfile::tempdir()?;
    let checkout = temp.path().join("skill");
    let output = tokio::time::timeout(
        Duration::from_secs(60),
        tokio::process::Command::new("git")
            .env_clear()
            .env(
                "PATH",
                env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into()),
            )
            .env("HOME", temp.path())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_TERMINAL_PROMPT", "0")
            .kill_on_drop(true)
            .args([
                "-c",
                "protocol.allow=never",
                "-c",
                "protocol.https.allow=always",
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "http.followRedirects=false",
                "clone",
                "--depth=1",
                "--no-recurse-submodules",
                "--",
            ])
            .arg(url.as_str())
            .arg(&checkout)
            .output(),
    )
    .await
    .context("skill git clone timed out")??;
    ensure!(
        output.status.success(),
        "skill git clone failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    install_local_dir(&checkout, target_root, false)
}

pub(crate) fn parse_skill_markdown(raw: &str) -> Result<(SkillManifest, &str)> {
    let mut lines = raw.split_inclusive('\n');
    let delimiter = lines.next().unwrap_or_default().trim_end();
    ensure!(
        matches!(delimiter, "---" | "+++"),
        "SKILL.md requires YAML or TOML frontmatter"
    );
    let start = raw.find('\n').context("missing skill frontmatter")? + 1;
    let mut end = start;
    for line in lines {
        if line.trim_end() == delimiter {
            let header = &raw[start..end];
            let manifest: SkillManifest = if delimiter == "+++" {
                toml::from_str(header)?
            } else {
                serde_yaml::from_str(header)?
            };
            ensure!(is_valid_skill_slug(&manifest.name), "invalid skill slug");
            ensure!(
                !manifest.description.trim().is_empty(),
                "skill description must not be empty"
            );
            return Ok((manifest, &raw[end + line.len()..]));
        }
        end += line.len();
    }
    bail!("unterminated SKILL.md frontmatter")
}

pub(crate) fn discover_local_skills(
    paths: &PlatformPaths,
    workspace: Option<&Path>,
    config_path: &Path,
    agent_id: Option<&str>,
) -> Result<BTreeMap<String, LocalSkill>> {
    let mut skills = BTreeMap::new();
    for (origin, root) in [
        (SkillOrigin::System, Some(paths.share_dir.join("skills"))),
        (SkillOrigin::User, Some(paths.config_dir.join("skills"))),
        (
            SkillOrigin::Repo,
            workspace.map(|w| w.join(".feno/skills")),
        ),
    ] {
        let Some(root) = root else { continue };
        for (name, skill) in scan_skills_dir(&root, origin) {
            if origin == SkillOrigin::Repo && skills.contains_key(&name) {
                continue;
            }
            skills.insert(name, skill);
        }
    }

    if let Some(agent_id) = agent_id
        && let Ok(raw) = fs::read_to_string(config_path)
        && let Ok(cfg) = FenoConfig::from_toml_str(&raw)
        && let Some(agent) = cfg.agents.iter().find(|a| a.id == agent_id)
    {
        let mut matcher = GlobSetBuilder::new();
        for pat in &agent.skills {
            matcher.add(Glob::new(pat)?);
        }
        let matcher = matcher.build()?;
        skills.retain(|name, skill| {
            matcher.is_match(name) && (agent.allow_repo_skills || skill.origin != SkillOrigin::Repo)
        });
    }

    Ok(skills)
}

fn scan_skills_dir(root: &Path, origin: SkillOrigin) -> BTreeMap<String, LocalSkill> {
    let mut out = BTreeMap::new();
    let Ok(entries) = fs::read_dir(root) else {
        return out;
    };
    for entry in entries.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if !is_valid_skill_slug(&name) {
            continue;
        }
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let Ok(raw) = fs::read_to_string(dir.join("SKILL.md")) else {
            continue;
        };
        let Ok((manifest, body)) = parse_skill_markdown(&raw) else {
            continue;
        };
        if manifest.name != name {
            continue;
        }
        let scripts = list_rel_files(&dir.join("scripts"));
        let references = list_rel_files(&dir.join("references"));
        out.insert(
            name,
            LocalSkill {
                manifest,
                origin,
                body: body.to_string(),
                scripts,
                references,
            },
        );
    }
    out
}

fn list_rel_files(dir: &Path) -> Vec<String> {
    let mut files = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return files;
    };
    for entry in entries.flatten() {
        if entry.path().is_file()
            && let Ok(name) = entry.file_name().into_string()
        {
            files.push(name);
        }
    }
    files.sort();
    files
}

fn missing_recommended_plugins(
    paths: &PlatformPaths,
    config_path: &Path,
    recommended: &[String],
) -> Vec<String> {
    if recommended.is_empty() {
        return Vec::new();
    }
    let cfg = fs::read_to_string(config_path)
        .ok()
        .and_then(|raw| FenoConfig::from_toml_str(&raw).ok());
    let bin_dir = paths.data_dir.join("plugins/bin");
    recommended
        .iter()
        .filter(|plugin_id| {
            let in_cfg = cfg
                .as_ref()
                .is_some_and(|c| c.mcp_plugins.contains_key(plugin_id.as_str()));
            let bin_name = format!("feno-mcp-{plugin_id}");
            let has_bin = is_executable_file(&bin_dir.join(&bin_name))
                || is_executable_file(&Path::new("/usr/bin").join(&bin_name));
            !in_cfg && !has_bin
        })
        .cloned()
        .collect()
}

#[derive(Serialize)]
struct SkillSearchRow<'a> {
    name: &'a str,
    category: &'static str,
    modes: Vec<&'static str>,
    stage1_tokens: u32,
    stage2_tokens: u32,
    installed: &'static str,
    description: &'a str,
}

fn format_skill_search(rows: &[SkillSearchRow<'_>]) -> String {
    if rows.is_empty() {
        return "No matching skills found.\n".into();
    }
    let mut out = format!(
        "{:<26} {:<12} {:<18} {:<18} {:<10} {}\n",
        "NAME", "CATEGORY", "MODES", "STAGE-1 / STAGE-2", "INSTALLED", "DESCRIPTION"
    );
    for row in rows {
        out.push_str(&format!(
            "{:<26} {:<12} {:<18} {:<18} {:<10} {}\n",
            row.name,
            row.category,
            row.modes.join(","),
            format!("{} / {}", row.stage1_tokens, row.stage2_tokens),
            row.installed,
            row.description,
        ));
    }
    out
}

#[allow(dead_code)]
fn _assert_mode_used(_m: RunMode) {}
