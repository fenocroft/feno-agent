//! Blueprint-backed `feno routine` catalog subcommands (`sync`, `catalog`, `template-info`,
//! `install`, `upgrade`).

use crate::{
    cli::write_output,
    commands::skills::{
        build_http_client, cache_dir, discover_local_skills, install_catalog_skill_by_slug,
        is_loopback_http_url, parse_sha256_hex, validate_download_url,
    },
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use feno_protocol::{
    FenoConfig, expand_path,
    paths::PlatformPaths,
    playbooks::{
        CatalogPlaybook, ParsedBlueprintTemplate, PlaybooksCatalogIndex, instantiate_blueprint,
        parse_blueprint_provenance, parse_blueprint_template,
    },
    routines::parse_routine_playbook_markdown,
    skills::is_valid_skill_slug,
};
use reqwest::{Client, StatusCode, header};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    env, fs,
    io::{self, BufRead, IsTerminal, Read, Seek, Write},
    os::unix::fs::PermissionsExt,
    path::{Component, Path, PathBuf},
    time::Duration,
};
use tokio::io::AsyncWriteExt;

const DEFAULT_PLAYBOOKS_INDEX_URL: &str = "https://fenocroft.dev/playbooks/v1/index.json";
const BOOTSTRAP_PLAYBOOKS_INDEX: &str = include_str!("playbooks_bootstrap.json");
const CACHE_TTL: Duration = Duration::from_secs(3600);
const MAX_INDEX_BYTES: usize = 8 * 1024 * 1024;
const MAX_ARCHIVE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_UNPACKED_BYTES: u64 = 512 * 1024;
const MAX_TEMPLATE_BYTES: usize = 128 * 1024;

#[derive(Deserialize, Serialize)]
struct CachedPlaybooksIndex {
    #[serde(rename = "_etag", default, skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    #[serde(flatten)]
    index: PlaybooksCatalogIndex,
}

pub(crate) struct LoadedPlaybooksIndex {
    pub index: PlaybooksCatalogIndex,
    pub source: &'static str,
    pub refresh_error: Option<String>,
}

pub(crate) async fn cmd_sync(
    json_mode: bool,
    out: &mut (impl Write + Send + ?Sized),
) -> Result<()> {
    let paths = PlatformPaths::discover();
    let loaded = load_playbooks_index(&paths, true).await?;
    let count = loaded.index.playbooks.len();
    write_output(
        out,
        json_mode,
        &json!({
            "source": loaded.source,
            "generated_at": loaded.index.generated_at,
            "playbook_count": count,
            "refresh_error": loaded.refresh_error,
        }),
        |_| {
            let mut msg = format!("Playbooks catalog: {count} blueprint(s) from {}.\n", loaded.source);
            if let Some(err) = &loaded.refresh_error {
                msg.push_str(&format!("Refresh: {err}\n"));
            }
            msg
        },
    )?;
    Ok(())
}

pub(crate) async fn cmd_catalog(
    query: Option<&str>,
    category: Option<&str>,
    json_mode: bool,
    out: &mut (impl Write + Send + ?Sized),
) -> Result<()> {
    let paths = PlatformPaths::discover();
    let loaded = load_playbooks_index(&paths, false).await?;
    let query_lc = query.map(str::to_lowercase);
    let mut rows = Vec::new();
    for pb in &loaded.index.playbooks {
        if category.is_some_and(|c| pb.category.as_str() != c) {
            continue;
        }
        if let Some(q) = query_lc.as_deref()
            && !pb.slug.to_lowercase().contains(q)
            && !pb.name.to_lowercase().contains(q)
            && !pb.description.to_lowercase().contains(q)
            && !pb.category.as_str().contains(q)
        {
            continue;
        }
        rows.push(CatalogRow {
            slug: &pb.slug,
            category: pb.category.as_str(),
            mode: pb.mode.as_str(),
            triggers: pb.triggers_summary.join(", "),
            plugins_and_skills: format_deps(&pb.required_plugins, &pb.recommended_skills),
            summary: &pb.description,
        });
    }
    rows.sort_by_key(|r| r.slug);
    write_output(out, json_mode, &rows, |rows| format_catalog(rows))?;
    Ok(())
}

pub(crate) async fn cmd_template_info(
    slug: &str,
    json_mode: bool,
    out: &mut (impl Write + Send + ?Sized),
) -> Result<()> {
    let paths = PlatformPaths::discover();
    let loaded = load_playbooks_index(&paths, false).await?;
    let pb = loaded
        .index
        .playbooks
        .iter()
        .find(|p| p.slug == slug)
        .ok_or_else(|| anyhow!("playbook blueprint '{slug}' not found in catalog or local templates"))?;
    write_output(out, json_mode, pb, |pb| {
        use std::fmt::Write as _;
        let mut text = String::new();
        let _ = writeln!(text, "{} ({}) [{}]", pb.slug, pb.version, pb.category.as_str());
        let _ = writeln!(text, "Name: {}", pb.name);
        let _ = writeln!(text, "Description: {}", pb.description);
        let _ = writeln!(text, "Mode: {}", pb.mode.as_str());
        let _ = writeln!(text, "Triggers: {}", pb.triggers_summary.join(", "));
        let _ = writeln!(
            text,
            "Storm policy: concurrency={:?}, debounce_ms={}",
            pb.concurrency, pb.debounce_ms
        );
        let _ = writeln!(
            text,
            "Required plugins: {}",
            if pb.required_plugins.is_empty() {
                "(none)".into()
            } else {
                pb.required_plugins.join(", ")
            }
        );
        let _ = writeln!(
            text,
            "Recommended skills: {}",
            if pb.recommended_skills.is_empty() {
                "(none)".into()
            } else {
                pb.recommended_skills.join(", ")
            }
        );
        if !pb.vars.is_empty() {
            let _ = writeln!(text, "\nVariables (--set KEY=VAL):");
            for (k, v) in &pb.vars {
                let req = if v.required { "required" } else { "optional" };
                let choices = if v.values.is_empty() {
                    String::new()
                } else {
                    format!(" [{}]", v.values.join("|"))
                };
                let def = v
                    .default
                    .as_deref()
                    .map(|d| format!(" (default={d:?})"))
                    .unwrap_or_default();
                let _ = writeln!(
                    text,
                    "  --set {k}=<{}> ({req}{choices}{def}): {}",
                    v.var_type.as_str(),
                    v.description
                );
            }
        }
        text
    })?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn cmd_install(
    slug_or_path: &str,
    instance_id: Option<&str>,
    agent_id: Option<&str>,
    set_pairs: &[String],
    paused: bool,
    install_deps: bool,
    dry_run: bool,
    force: bool,
    config_path: Option<&Path>,
    json_mode: bool,
    out: &mut (impl Write + Send + ?Sized),
) -> Result<()> {
    let paths = PlatformPaths::discover();
    let cfg_path = config_path
        .map(|p| expand_path(&p.to_string_lossy()))
        .unwrap_or_else(|| paths.config_file());

    let raw_template = resolve_blueprint_template(&paths, slug_or_path).await?;
    let parsed = parse_blueprint_template(&raw_template)?;

    let cfg = read_optional_config(&cfg_path)?;
    let resolved_agent_id = resolve_agent_id(agent_id, cfg.as_ref())?;
    let resolved_instance_id = instance_id.unwrap_or(&parsed.header.slug);

    let mut provided = parse_set_pairs(set_pairs)?;
    prompt_missing_required_vars(&parsed, &mut provided)?;

    let instantiated = instantiate_blueprint(
        &parsed,
        resolved_instance_id,
        &resolved_agent_id,
        !paused,
        &provided,
    )?;

    // Preflight dependency check against fenod.toml & installed skills.
    if !dry_run {
        run_preflight_checks(
            &paths,
            &cfg_path,
            cfg.as_ref(),
            &resolved_agent_id,
            &instantiated.resolved_required_plugins,
            &instantiated.spec.execution.preload_skills,
            &parsed.header.recommended_skills,
            paused,
            install_deps,
            force,
        )
        .await?;
    }

    if dry_run {
        if json_mode {
            write_output(
                out,
                true,
                &json!({
                    "dry_run": true,
                    "id": instantiated.spec.id,
                    "agent_id": instantiated.spec.agent_id,
                    "mode": instantiated.spec.mode.as_str(),
                    "required_plugins": instantiated.resolved_required_plugins,
                    "markdown": instantiated.markdown,
                }),
                |_| String::new(),
            )?;
        } else {
            write!(out, "{}", instantiated.markdown)?;
        }
        return Ok(());
    }

    let routines_dir = resolve_routines_dir(&paths, cfg.as_ref());
    PlatformPaths::ensure_private_dir(&routines_dir)?;
    let dest = routines_dir.join(format!("{resolved_instance_id}.md"));
    write_atomic_0600(&dest, instantiated.markdown.as_bytes())?;

    write_output(
        out,
        json_mode,
        &json!({
            "id": instantiated.spec.id,
            "blueprint": format!("{}@{}", parsed.header.slug, parsed.header.version),
            "agent_id": instantiated.spec.agent_id,
            "enabled": instantiated.spec.enabled,
            "path": dest,
        }),
        |_| {
            format!(
                "Installed routine '{}' from {}@{} to {} (enabled={}).\n",
                instantiated.spec.id,
                parsed.header.slug,
                parsed.header.version,
                dest.display(),
                instantiated.spec.enabled
            )
        },
    )?;
    Ok(())
}

pub(crate) async fn cmd_upgrade(
    instance_id: Option<&str>,
    assume_yes: bool,
    config_path: Option<&Path>,
    json_mode: bool,
    out: &mut (impl Write + Send + ?Sized),
) -> Result<()> {
    let paths = PlatformPaths::discover();
    let cfg_path = config_path
        .map(|p| expand_path(&p.to_string_lossy()))
        .unwrap_or_else(|| paths.config_file());
    let cfg = read_optional_config(&cfg_path)?;
    let routines_dir = resolve_routines_dir(&paths, cfg.as_ref());

    if !routines_dir.is_dir() {
        write_output(out, json_mode, &json!({"upgraded": []}), |_| {
            "No installed blueprint routines found.\n".into()
        })?;
        return Ok(());
    }

    let mut targets = Vec::new();
    if let Some(id) = instance_id {
        let p = routines_dir.join(format!("{id}.md"));
        ensure!(p.is_file(), "routine file not found: {}", p.display());
        targets.push(p);
    } else {
        for entry in fs::read_dir(&routines_dir)? {
            let p = entry?.path();
            if p.extension().is_some_and(|e| e == "md") {
                targets.push(p);
            }
        }
        targets.sort();
    }

    let loaded = load_playbooks_index(&paths, true).await?;
    let mut upgraded = Vec::new();

    for path in targets {
        let current_raw = fs::read_to_string(&path)?;
        let Some((slug, current_ver, bound_vars)) = parse_blueprint_provenance(&current_raw) else {
            continue;
        };
        let Some(latest) = loaded.index.playbooks.iter().find(|p| p.slug == slug) else {
            continue;
        };
        if latest.version == current_ver {
            continue;
        }
        let current_spec = parse_routine_playbook_markdown(&current_raw)?;
        let raw_tmpl = resolve_blueprint_template(&paths, &slug).await?;
        let parsed = parse_blueprint_template(&raw_tmpl)?;
        let next = instantiate_blueprint(
            &parsed,
            &current_spec.id,
            &current_spec.agent_id,
            current_spec.enabled,
            &bound_vars,
        )?;
        let diff = simple_unified_diff(&path.display().to_string(), &current_raw, &next.markdown);
        if !json_mode {
            writeln!(out, "{diff}")?;
        }
        let apply = if assume_yes {
            true
        } else if io::stdin().is_terminal() {
            eprint!("Apply upgrade for '{}' ({} -> {})? [y/N]: ", current_spec.id, current_ver, latest.version);
            let mut line = String::new();
            io::stdin().lock().read_line(&mut line)?;
            matches!(line.trim().to_ascii_lowercase().as_str(), "y" | "yes")
        } else {
            false
        };
        if apply {
            write_atomic_0600(&path, next.markdown.as_bytes())?;
            upgraded.push(json!({
                "id": current_spec.id,
                "slug": slug,
                "from": current_ver,
                "to": latest.version,
                "path": path,
            }));
        }
    }

    write_output(
        out,
        json_mode,
        &json!({ "upgraded": upgraded }),
        |_| {
            if upgraded.is_empty() {
                "No routine blueprints upgraded.\n".into()
            } else {
                format!("Upgraded {} routine blueprint(s).\n", upgraded.len())
            }
        },
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_preflight_checks(
    paths: &PlatformPaths,
    cfg_path: &Path,
    cfg: Option<&FenoConfig>,
    agent_id: &str,
    required_plugins: &[String],
    preload_skills: &[String],
    recommended_skills: &[String],
    paused: bool,
    install_deps: bool,
    force: bool,
) -> Result<()> {
    if let Some(cfg) = cfg {
        let agent = cfg.agents.iter().find(|a| a.id == agent_id);
        if agent.is_none() && !force {
            bail!(
                "agent '{agent_id}' is not configured in {}; pass --agent <id> or --force",
                cfg_path.display()
            );
        }
        if let Some(agent) = agent {
            let mut missing_plugins = Vec::new();
            for plugin in required_plugins {
                let defined = cfg.mcp_plugins.contains_key(plugin);
                let attached = agent.mcp.iter().any(|m| m.plugin == *plugin)
                    || agent.mcp_events.iter().any(|e| e.plugin == *plugin);
                if !defined || !attached {
                    missing_plugins.push(plugin.as_str());
                }
            }
            if !missing_plugins.is_empty() && !paused && !force {
                let hints: Vec<String> = missing_plugins
                    .iter()
                    .map(|p| format!("feno plugin install {p} && feno plugin enable {p} --agent {agent_id}"))
                    .collect();
                bail!(
                    "missing required MCP plugin(s) [{}] for agent '{agent_id}'. Remediate with:\n  {}\n(or pass --paused / --force to install dormant)",
                    missing_plugins.join(", "),
                    hints.join("\n  ")
                );
            }
        }
    }

    let mut skills_needed = Vec::new();
    let mut seen = HashSet::new();
    for slug in preload_skills.iter().chain(recommended_skills.iter()) {
        if seen.insert(slug.as_str()) {
            skills_needed.push(slug.as_str());
        }
    }
    if !skills_needed.is_empty() {
        let local_skills = discover_local_skills(paths, None, cfg_path, None)?;
        let missing: Vec<&str> = skills_needed
            .into_iter()
            .filter(|slug| !local_skills.contains_key(*slug))
            .collect();
        if !missing.is_empty() {
            if install_deps {
                for slug in &missing {
                    install_catalog_skill_by_slug(paths, slug, false).await?;
                }
            } else if !paused && !force {
                let hints: Vec<String> = missing
                    .iter()
                    .map(|s| format!("feno skill install {s}"))
                    .collect();
                bail!(
                    "missing required skill(s) [{}]. Install them with:\n  {}\n(or pass --install-deps / --paused)",
                    missing.join(", "),
                    hints.join("\n  ")
                );
            }
        }
    }
    Ok(())
}

async fn resolve_blueprint_template(paths: &PlatformPaths, slug_or_path: &str) -> Result<String> {
    let expanded = expand_path(slug_or_path);
    if expanded.is_file() {
        return fs::read_to_string(&expanded)
            .with_context(|| format!("failed reading blueprint file {}", expanded.display()));
    }
    if expanded.is_dir() && expanded.join("playbook.md.tmpl").is_file() {
        return fs::read_to_string(expanded.join("playbook.md.tmpl")).with_context(|| {
            format!(
                "failed reading blueprint template in {}",
                expanded.display()
            )
        });
    }

    ensure!(
        is_valid_skill_slug(slug_or_path),
        "'{slug_or_path}' is neither a local blueprint path nor a valid blueprint slug"
    );

    let local_system = paths
        .share_dir
        .join("playbooks")
        .join(slug_or_path)
        .join("playbook.md.tmpl");
    let loaded = load_playbooks_index(paths, false).await;
    let catalog_entry = loaded
        .as_ref()
        .ok()
        .and_then(|l| l.index.playbooks.iter().find(|p| p.slug == slug_or_path));

    if local_system.is_file() {
        let local_raw = fs::read_to_string(&local_system)?;
        if let Some(entry) = catalog_entry {
            let offline = loaded
                .as_ref()
                .ok()
                .is_none_or(|l| l.refresh_error.is_some());
            if let Ok(parsed) = parse_blueprint_template(&local_raw)
                && (parsed.header.version == entry.version || offline)
            {
                return Ok(local_raw);
            }
        } else {
            return Ok(local_raw);
        }
    }

    let entry = catalog_entry.ok_or_else(|| {
        anyhow!("playbook blueprint '{slug_or_path}' not found in catalog or /usr/share/feno/playbooks/")
    })?;
    download_and_extract_blueprint(entry).await
}

async fn download_and_extract_blueprint(entry: &CatalogPlaybook) -> Result<String> {
    let allow_loopback = env::var("FENO_PLAYBOOKS_INDEX_URL")
        .ok()
        .is_some_and(|u| is_loopback_http_url(&u));
    validate_download_url(&entry.archive_url, allow_loopback)?;
    let expected = parse_sha256_hex(&entry.sha256)?;
    let client = build_http_client(&entry.archive_url, allow_loopback)?;

    let mut resp = client
        .get(&entry.archive_url)
        .send()
        .await
        .with_context(|| format!("failed downloading playbook archive {}", entry.archive_url))?
        .error_for_status()?;
    let mut downloaded = tokio::fs::File::from_std(tempfile::tempfile()?);
    let mut size: u64 = 0;
    let mut hasher = Sha256::new();
    while let Some(chunk) = resp.chunk().await? {
        size += chunk.len() as u64;
        ensure!(
            size <= MAX_ARCHIVE_BYTES,
            "playbook archive exceeds maximum allowed size"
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
    let slug = entry.slug.clone();
    tokio::task::spawn_blocking(move || extract_verified_playbook_archive(archive, &slug)).await?
}

fn extract_verified_playbook_archive(mut archive: fs::File, slug: &str) -> Result<String> {
    archive.rewind()?;
    let decoder = zstd::stream::read::Decoder::new(archive)
        .context("failed decoding zstd playbook archive")?;
    let mut tar = tar::Archive::new(decoder.take(MAX_UNPACKED_BYTES));

    let mut template_bytes: Option<Vec<u8>> = None;
    for entry in tar.entries()? {
        let mut entry = entry?;
        let entry_type = entry.header().entry_type();
        let raw_bytes = entry.path_bytes();
        let raw_path = std::str::from_utf8(&raw_bytes)
            .map_err(|_| anyhow!("INVALID_ARCHIVE_ENTRY: non-UTF-8 path in playbook archive"))?;

        if raw_path.starts_with('/')
            || raw_path.contains('\\')
            || raw_path.chars().any(char::is_control)
        {
            bail!("INVALID_ARCHIVE_ENTRY: unsafe path '{raw_path}'");
        }
        for comp in Path::new(raw_path).components() {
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
            bail!("INVALID_ARCHIVE_ENTRY: unsupported tar entry type for '{raw_path}'");
        }

        let trimmed = raw_path.trim_start_matches("./");
        let rel = trimmed
            .strip_prefix(&format!("{slug}/"))
            .unwrap_or(trimmed);
        if rel == "playbook.md.tmpl" {
            ensure!(
                template_bytes.is_none(),
                "INVALID_ARCHIVE_ENTRY: duplicate playbook.md.tmpl"
            );
            let mut buf = Vec::new();
            entry
                .by_ref()
                .take((MAX_TEMPLATE_BYTES + 1) as u64)
                .read_to_end(&mut buf)?;
            ensure!(
                buf.len() <= MAX_TEMPLATE_BYTES,
                "INVALID_ARCHIVE_ENTRY: playbook.md.tmpl exceeds size cap"
            );
            template_bytes = Some(buf);
        } else if !matches!(rel, "README.md" | "LICENSE") {
            bail!("INVALID_ARCHIVE_ENTRY: unexpected playbook archive entry '{rel}'");
        }
    }
    ensure!(
        tar.into_inner().limit() > 0,
        "INVALID_ARCHIVE_ENTRY: decompressed playbook archive exceeded safety cap"
    );
    let bytes = template_bytes
        .ok_or_else(|| anyhow!("INVALID_ARCHIVE_ENTRY: archive missing playbook.md.tmpl"))?;
    String::from_utf8(bytes).context("INVALID_ARCHIVE_ENTRY: playbook.md.tmpl is not UTF-8")
}

async fn load_playbooks_index(paths: &PlatformPaths, force: bool) -> Result<LoadedPlaybooksIndex> {
    let cache_path = cache_dir().join("playbooks-index.json");
    let custom_url = env::var("FENO_PLAYBOOKS_INDEX_URL")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let url = custom_url
        .as_deref()
        .unwrap_or(DEFAULT_PLAYBOOKS_INDEX_URL);

    let cached = read_playbooks_cache(&cache_path).ok();
    let fresh = fs::metadata(&cache_path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|m| m.elapsed().ok())
        .is_some_and(|age| age < CACHE_TTL);
    if !force
        && fresh
        && let Some(cached) = cached
    {
        return Ok(LoadedPlaybooksIndex {
            index: cached.index,
            source: "cache",
            refresh_error: None,
        });
    }

    let refresh_res = match build_http_client(url, custom_url.is_some()) {
        Ok(client) => refresh_playbooks_index(&client, url, cached.as_ref()).await,
        Err(err) => Err(err),
    };
    match refresh_res {
        Ok(Some(new_cached)) => {
            let save_err = write_playbooks_cache(&cache_path, &new_cached)
                .err()
                .map(|e| format!("{e:#}"));
            Ok(LoadedPlaybooksIndex {
                index: new_cached.index,
                source: "remote",
                refresh_error: save_err,
            })
        }
        Ok(None) => {
            let cached = cached.context("playbooks index returned 304 without a local cache")?;
            let save_err = write_playbooks_cache(&cache_path, &cached)
                .err()
                .map(|e| format!("{e:#}"));
            Ok(LoadedPlaybooksIndex {
                index: cached.index,
                source: "cache",
                refresh_error: save_err,
            })
        }
        Err(err) => {
            if let Some(cached) = cached {
                return Ok(LoadedPlaybooksIndex {
                    index: cached.index,
                    source: "stale cache",
                    refresh_error: Some(format!("{err:#}")),
                });
            }
            let local_index = scan_local_system_playbooks(&paths.share_dir.join("playbooks"));
            if !local_index.playbooks.is_empty() {
                return Ok(LoadedPlaybooksIndex {
                    index: local_index,
                    source: "local system templates",
                    refresh_error: Some(format!("{err:#}")),
                });
            }
            let index: PlaybooksCatalogIndex = serde_json::from_str(BOOTSTRAP_PLAYBOOKS_INDEX)?;
            Ok(LoadedPlaybooksIndex {
                index,
                source: "embedded bootstrap",
                refresh_error: Some(format!("{err:#}")),
            })
        }
    }
}

fn scan_local_system_playbooks(dir: &Path) -> PlaybooksCatalogIndex {
    let mut playbooks = Vec::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let tmpl = entry.path().join("playbook.md.tmpl");
            let Ok(raw) = fs::read_to_string(&tmpl) else {
                continue;
            };
            let Ok(parsed) = parse_blueprint_template(&raw) else {
                continue;
            };
            let mut example_vars = BTreeMap::new();
            for (k, v) in &parsed.header.vars {
                if let Some(val) = v.default.as_ref().or(v.example.as_ref()) {
                    example_vars.insert(k.clone(), val.clone());
                }
            }
            let instantiated = instantiate_blueprint(
                &parsed,
                &parsed.header.slug,
                "example-agent",
                true,
                &example_vars,
            );
            let (mode, concurrency, debounce_ms, triggers_summary) = match instantiated {
                Ok(inst) => (
                    inst.spec.mode,
                    inst.spec.execution.concurrency,
                    inst.spec.execution.debounce_ms,
                    inst.spec
                        .triggers
                        .iter()
                        .map(|t| format!("{t:?}"))
                        .collect(),
                ),
                Err(_) => (
                    feno_protocol::RunMode::Readonly,
                    feno_protocol::ConcurrencyMode::Queue,
                    0,
                    Vec::new(),
                ),
            };
            playbooks.push(CatalogPlaybook {
                slug: parsed.header.slug,
                name: parsed.header.name,
                tier: feno_protocol::catalog::CatalogTier::Official,
                version: parsed.header.version,
                category: parsed.header.category,
                description: parsed.header.description,
                mode,
                triggers_summary,
                concurrency,
                debounce_ms,
                required_plugins: parsed.header.required_plugins,
                recommended_skills: parsed.header.recommended_skills,
                vars: parsed.header.vars,
                archive_url: String::new(),
                sha256: String::new(),
            });
        }
    }
    playbooks.sort_by(|a, b| a.slug.cmp(&b.slug));
    PlaybooksCatalogIndex {
        schema_version: 1,
        generated_at: "local".into(),
        playbooks,
    }
}

fn read_playbooks_cache(path: &Path) -> Result<CachedPlaybooksIndex> {
    ensure!(
        fs::metadata(path)?.len() <= MAX_INDEX_BYTES as u64,
        "playbooks index cache exceeds size limit"
    );
    let cached: CachedPlaybooksIndex = serde_json::from_slice(&fs::read(path)?)?;
    validate_playbooks_index(&cached.index)?;
    Ok(cached)
}

fn write_playbooks_cache(path: &Path, cached: &CachedPlaybooksIndex) -> Result<()> {
    let dir = path.parent().context("playbooks cache has no parent dir")?;
    fs::create_dir_all(dir)?;
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    serde_json::to_writer(&mut temp, cached)?;
    temp.flush()?;
    temp.persist(path)?;
    Ok(())
}

async fn refresh_playbooks_index(
    client: &Client,
    url: &str,
    cached: Option<&CachedPlaybooksIndex>,
) -> Result<Option<CachedPlaybooksIndex>> {
    let mut req = client.get(url);
    let etag = cached.and_then(|c| c.etag.as_deref());
    if let Some(etag) = etag {
        req = req.header(header::IF_NONE_MATCH, etag);
    }
    let mut resp = req
        .send()
        .await
        .context("could not fetch playbooks catalog")?;
    if resp.status() == StatusCode::NOT_MODIFIED && etag.is_some() {
        return Ok(None);
    }
    ensure!(
        resp.status() == StatusCode::OK,
        "playbooks catalog returned HTTP {}",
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
            "playbooks catalog exceeds maximum size"
        );
        bytes.extend_from_slice(&chunk);
    }
    let index: PlaybooksCatalogIndex =
        serde_json::from_slice(&bytes).context("invalid playbooks catalog JSON")?;
    validate_playbooks_index(&index)?;
    Ok(Some(CachedPlaybooksIndex { etag, index }))
}

fn validate_playbooks_index(index: &PlaybooksCatalogIndex) -> Result<()> {
    ensure!(
        index.schema_version == 1,
        "unsupported playbooks catalog schema {}",
        index.schema_version
    );
    let allow_loopback = env::var("FENO_PLAYBOOKS_INDEX_URL")
        .ok()
        .is_some_and(|u| is_loopback_http_url(&u));
    let mut seen = HashSet::new();
    for pb in &index.playbooks {
        ensure!(
            is_valid_skill_slug(&pb.slug),
            "invalid playbook slug {:?}",
            pb.slug
        );
        ensure!(
            seen.insert(pb.slug.as_str()),
            "duplicate playbook slug {}",
            pb.slug
        );
        validate_download_url(&pb.archive_url, allow_loopback)?;
        parse_sha256_hex(&pb.sha256)?;
    }
    Ok(())
}

fn read_optional_config(path: &Path) -> Result<Option<FenoConfig>> {
    match fs::read_to_string(path) {
        Ok(raw) => Ok(Some(FenoConfig::from_toml_str(&raw)?)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("failed reading {}", path.display())),
    }
}

fn resolve_agent_id(explicit: Option<&str>, cfg: Option<&FenoConfig>) -> Result<String> {
    if let Some(id) = explicit {
        return Ok(id.to_string());
    }
    if let Some(cfg) = cfg
        && cfg.agents.len() == 1
    {
        return Ok(cfg.agents[0].id.clone());
    }
    bail!("specify --agent <agent_id> (auto-selection requires fenod.toml with exactly 1 agent)")
}

fn resolve_routines_dir(paths: &PlatformPaths, cfg: Option<&FenoConfig>) -> PathBuf {
    cfg.and_then(|c| c.daemon.routines_dir.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(expand_path)
        .unwrap_or_else(|| paths.config_dir.join("routines"))
}

fn parse_set_pairs(pairs: &[String]) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    for pair in pairs {
        let Some((k, v)) = pair.split_once('=') else {
            bail!("invalid --set argument '{pair}' (expected KEY=VALUE)");
        };
        let key = k.trim();
        ensure!(!key.is_empty(), "empty variable key in --set '{pair}'");
        out.insert(key.to_string(), v.to_string());
    }
    Ok(out)
}

fn prompt_missing_required_vars(
    parsed: &ParsedBlueprintTemplate,
    provided: &mut BTreeMap<String, String>,
) -> Result<()> {
    let interactive = io::stdin().is_terminal() && io::stderr().is_terminal();
    if !interactive {
        return Ok(());
    }
    for (name, spec) in &parsed.header.vars {
        if spec.required && spec.default.is_none() && !provided.contains_key(name) {
            eprint!("Enter value for {name} ({}): ", spec.description);
            let mut line = String::new();
            io::stdin().lock().read_line(&mut line)?;
            let trimmed = line.trim_end_matches(['\r', '\n']).to_string();
            provided.insert(name.clone(), trimmed);
        }
    }
    Ok(())
}

fn write_atomic_0600(dest: &Path, bytes: &[u8]) -> Result<()> {
    let parent = dest.parent().context("routine file has no parent dir")?;
    let mut temp = tempfile::NamedTempFile::new_in(parent)?;
    temp.as_file()
        .set_permissions(fs::Permissions::from_mode(0o600))?;
    temp.write_all(bytes)?;
    temp.as_file().sync_all()?;
    temp.persist(dest)?;
    Ok(())
}

fn simple_unified_diff(label: &str, old: &str, new: &str) -> String {
    let mut out = format!("--- a/{label}\n+++ b/{label}\n");
    let old_lines: Vec<&str> = old.lines().collect();
    let new_lines: Vec<&str> = new.lines().collect();
    let max_len = old_lines.len().max(new_lines.len());
    for i in 0..max_len {
        match (old_lines.get(i), new_lines.get(i)) {
            (Some(a), Some(b)) if a == b => {}
            (Some(a), Some(b)) => {
                out.push_str(&format!("-{a}\n+{b}\n"));
            }
            (Some(a), None) => out.push_str(&format!("-{a}\n")),
            (None, Some(b)) => out.push_str(&format!("+{b}\n")),
            (None, None) => {}
        }
    }
    out
}

#[derive(Serialize)]
struct CatalogRow<'a> {
    slug: &'a str,
    category: &'static str,
    mode: &'static str,
    triggers: String,
    plugins_and_skills: String,
    summary: &'a str,
}

fn format_deps(plugins: &[String], skills: &[String]) -> String {
    let mut parts = Vec::new();
    if !plugins.is_empty() {
        parts.push(format!("plugins:{}", plugins.join(",")));
    }
    if !skills.is_empty() {
        parts.push(format!("skills:{}", skills.join(",")));
    }
    if parts.is_empty() {
        "-".into()
    } else {
        parts.join(" ")
    }
}

fn format_catalog(rows: &[CatalogRow<'_>]) -> String {
    if rows.is_empty() {
        return "No matching routine blueprints found.\n".into();
    }
    let mut out = format!(
        "{:<28} {:<10} {:<10} {:<24} {:<30} {}\n",
        "SLUG", "CATEGORY", "MODE", "TRIGGERS", "PLUGINS + SKILLS", "SUMMARY"
    );
    for r in rows {
        out.push_str(&format!(
            "{:<28} {:<10} {:<10} {:<24} {:<30} {}\n",
            r.slug, r.category, r.mode, r.triggers, r.plugins_and_skills, r.summary
        ));
    }
    out
}
