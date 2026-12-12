use super::{
    index::{pinned_image, template_platform},
    install::native_path,
};
use anyhow::{Context, Result, bail, ensure};
use feno_protocol::{
    FenoConfig, McpPluginConfig, TOOL_UPSERT_STATUS,
    catalog::{CatalogDistributionKind, CatalogPlugin},
};
use std::{
    collections::{BTreeSet, HashSet},
    env, fs,
    io::{ErrorKind, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};
use toml_edit::{Array, ArrayOfTables, DocumentMut, Item, Table, TableLike, value};

pub(super) fn read(path: &Path) -> Result<Option<FenoConfig>> {
    match fs::read_to_string(path) {
        Ok(raw) => FenoConfig::from_toml_str(&raw).map(Some),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("could not read {}", path.display())),
    }
}

pub(super) fn edit<T>(
    path: &Path,
    f: impl FnOnce(&mut DocumentMut) -> Result<T>,
) -> Result<(T, FenoConfig)> {
    let path = path
        .canonicalize()
        .with_context(|| format!("could not locate {}", path.display()))?;
    // Lock a separate file so the lock remains valid across the atomic rename.
    let lock = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path.with_extension("toml.lock"))?;
    lock.lock()?;
    let raw = fs::read_to_string(&path)?;
    FenoConfig::from_toml_str(&raw)?;
    let mut doc = raw.parse::<DocumentMut>()?;
    let result = f(&mut doc)?;
    let edited = doc.to_string();
    let config =
        FenoConfig::from_toml_str(&edited).context("edited daemon configuration is invalid")?;
    if edited != raw {
        let dir = path.parent().context("config has no parent directory")?;
        let mut temp = tempfile::NamedTempFile::new_in(dir)?;
        temp.as_file()
            .set_permissions(fs::metadata(&path)?.permissions())?;
        temp.write_all(edited.as_bytes())?;
        temp.as_file().sync_all()?;
        temp.persist(&path)?;
    }
    Ok((result, config))
}

pub(super) fn preview(plugin: &CatalogPlugin, bin_dir: &Path) -> Result<String> {
    let mut doc = DocumentMut::new();
    let mut agent = Table::new();
    agent.insert("id", value("<agent-id>"));
    let mut agents = ArrayOfTables::new();
    agents.push(agent);
    doc.insert("agents", Item::ArrayOfTables(agents));
    enable(&mut doc, plugin, "<agent-id>", bin_dir, true)?;
    Ok(doc.to_string())
}

pub(super) fn enable(
    doc: &mut DocumentMut,
    plugin: &CatalogPlugin,
    agent_id: &str,
    bin_dir: &Path,
    preview: bool,
) -> Result<()> {
    let plugins = table(doc.as_table_mut(), "mcp_plugins")?;
    if !plugins.contains_key(&plugin.id) {
        let definition = definition(plugin, bin_dir, preview)?;
        plugins.insert(&plugin.id, Item::Table(definition));
    }
    let agent = agent(doc, agent_id)?;
    let preset = &plugin.policy_preset;
    let prefix = format!("mcp.{}.", plugin.id);
    let approval_globs: Vec<_> = preset
        .require_approval
        .iter()
        .filter_map(|glob| glob.strip_prefix(&prefix))
        .collect();
    let readonly: Vec<_> = preset
        .readonly_tools
        .iter()
        .map(String::as_str)
        .filter(|read| {
            !approval_globs
                .iter()
                .any(|write| globs_may_overlap(read, write))
        })
        .collect();
    let autonomous = preset.autonomous.iter().map(String::as_str).filter(|glob| {
        glob.strip_prefix(&prefix)
            .is_some_and(|glob| readonly.contains(&glob))
    });
    let mut attachment = Table::new();
    attachment.insert("plugin", value(&plugin.id));
    attachment.insert("readonly_tools", value(strings(readonly.iter().copied())));
    // Keep uncataloged tools hidden even when the user has broad autonomous globs.
    let mut exposed: Vec<_> = readonly.iter().copied().chain(approval_globs).collect();
    if exposed.is_empty() {
        // Reserved system tools are always excluded from the LLM tool list.
        exposed.push(TOOL_UPSERT_STATUS);
    }
    attachment.insert("expose_tools", value(strings(exposed)));
    attach(agent, &plugin.id, attachment)?;
    let policy = table(agent, "policy")?;
    merge(policy, "autonomous", autonomous)?;
    merge(
        policy,
        "require_approval",
        preset.require_approval.iter().map(String::as_str),
    )?;
    merge(policy, "deny", preset.deny.iter().map(String::as_str))?;
    Ok(())
}

// Literal prefixes can prove disjointness even for complex globs. When in doubt,
// do not classify a potentially mutating tool as read-only.
fn globs_may_overlap(a: &str, b: &str) -> bool {
    fn prefix(pattern: &str) -> &str {
        pattern
            .split(['*', '?', '[', '{', '\\'])
            .next()
            .unwrap_or_default()
    }
    let left = prefix(a);
    let right = prefix(b);
    if left == a && right == b {
        return a == b;
    }
    left.starts_with(right) || right.starts_with(left)
}

fn definition(plugin: &CatalogPlugin, bin_dir: &Path, preview: bool) -> Result<Table> {
    let template = &plugin.config_template;
    let dist = &plugin.distribution;
    let mut result = Table::new();
    match dist.kind {
        CatalogDistributionKind::NativeBinary => {
            let binary = match native_path(dist, bin_dir) {
                Some(binary) => std::path::absolute(binary)?,
                None if preview => {
                    bin_dir.join(dist.binary_name.as_deref().context("missing binary name")?)
                }
                None if dist.pending_first_release => bail!(
                    "{}: first release is pending and no local binary is installed",
                    plugin.id
                ),
                None => bail!(
                    "{} is not installed; run `feno plugin install {}` first",
                    plugin.id,
                    plugin.id
                ),
            };
            result.insert("transport", value("stdio"));
            result.insert(
                "command",
                value(binary.to_str().context("plugin path is not UTF-8")?),
            );
            result.insert(
                "args",
                value(strings(template.args.iter().map(String::as_str))),
            );
            result.insert(
                "env_passthrough",
                value(strings(template.env_passthrough.iter().map(String::as_str))),
            );
        }
        CatalogDistributionKind::ContainerStdio => {
            ensure!(
                preview || !dist.pending_first_release,
                "{}: first release is pending",
                plugin.id
            );
            let image = pinned_image(dist)?;
            let mut args: Vec<_> = [
                "run",
                "--rm",
                "-i",
                "--pull=never",
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges",
                "--http-proxy=false",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect();
            for key in template.required_host_env.keys() {
                args.push(format!("--env={key}"));
            }
            args.extend(["--".to_owned(), image.to_owned()]);
            args.extend(dist.container_args.iter().chain(&template.args).cloned());
            result.insert("transport", value("stdio"));
            result.insert("command", value("podman"));
            result.insert("args", value(strings(args.iter().map(String::as_str))));
            // Podman needs the daemon user's directories; only explicit --env keys reach the plugin.
            result.insert(
                "env_passthrough",
                value(strings(
                    [
                        "PATH",
                        "HOME",
                        "XDG_RUNTIME_DIR",
                        "XDG_CONFIG_HOME",
                        "XDG_DATA_HOME",
                    ]
                    .into_iter()
                    .chain(template.env_passthrough.iter().map(String::as_str)),
                )),
            );
        }
        CatalogDistributionKind::RemoteHttp => {
            ensure!(
                preview || !dist.pending_first_release,
                "{}: first release is pending",
                plugin.id
            );
            result.insert("transport", value("http"));
            let url = dist
                .url
                .as_deref()
                .or(template.url.as_deref())
                .context("no HTTP endpoint is published")?;
            result.insert("url", value(url));
            if let Some(key) = &template.bearer_token_env {
                result.insert("bearer_token_env", value(key));
            }
            if !template.extra_headers.is_empty() {
                let mut headers = Table::new();
                for (key, header) in &template.extra_headers {
                    headers.insert(key, value(header));
                }
                result.insert("extra_headers", Item::Table(headers));
            }
        }
    }
    if let Some(platform) = template_platform(plugin) {
        result.insert("chat_platform", value(platform));
    }
    result.insert(
        "supports_live_edits",
        value(plugin.capabilities.supports_live_edits),
    );
    if dist.kind != CatalogDistributionKind::RemoteHttp && !template.required_host_env.is_empty() {
        let mut env = Table::new();
        for (child, host) in &template.required_host_env {
            env.insert(child, value(host));
        }
        result.insert("env_from_host", Item::Table(env));
    }
    Ok(result)
}

pub(super) fn missing_env(config: &McpPluginConfig) -> Vec<&str> {
    config
        .env_from_host
        .values()
        .chain(&config.bearer_token_env)
        .map(String::as_str)
        .filter(|key| env::var_os(key).is_none_or(|val| val.is_empty()))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn agent<'a>(doc: &'a mut DocumentMut, id: &str) -> Result<&'a mut dyn TableLike> {
    let agents = doc.get_mut("agents").context("config has no agents")?;
    let found: Option<&mut dyn TableLike> = match agents {
        Item::ArrayOfTables(tables) => tables
            .iter_mut()
            .find(|agent| field(*agent, "id") == Some(id))
            .map(|agent| agent as &mut dyn TableLike),
        Item::Value(toml_edit::Value::Array(array)) => array
            .iter_mut()
            .filter_map(toml_edit::Value::as_inline_table_mut)
            .find(|agent| field(*agent, "id") == Some(id))
            .map(|agent| agent as &mut dyn TableLike),
        _ => bail!("agents must be an array of tables"),
    };
    found.with_context(|| format!("no agent named {id:?} in daemon configuration"))
}

fn table<'a>(parent: &'a mut dyn TableLike, key: &str) -> Result<&'a mut dyn TableLike> {
    if !parent.contains_key(key) {
        parent.insert(key, Item::Table(Table::new()));
    }
    parent
        .get_mut(key)
        .and_then(Item::as_table_like_mut)
        .with_context(|| format!("{key} must be a table"))
}

fn field<'a>(table: &'a dyn TableLike, key: &str) -> Option<&'a str> {
    table.get(key).and_then(Item::as_str)
}

fn attach(agent: &mut dyn TableLike, id: &str, attachment: Table) -> Result<()> {
    if !agent.contains_key("mcp") {
        agent.insert("mcp", Item::ArrayOfTables(ArrayOfTables::new()));
    }
    match agent.get_mut("mcp").context("missing MCP attachments")? {
        Item::ArrayOfTables(tables) => {
            if !tables
                .iter()
                .any(|table| field(table, "plugin") == Some(id))
            {
                tables.push(attachment);
            }
        }
        Item::Value(toml_edit::Value::Array(array)) => {
            if !array.iter().any(|entry| {
                entry
                    .as_inline_table()
                    .is_some_and(|table| field(table, "plugin") == Some(id))
            }) {
                array.push(attachment.into_inline_table());
            }
        }
        _ => bail!("agent mcp must be an array of tables"),
    }
    Ok(())
}

pub(super) fn disable(doc: &mut DocumentMut, id: &str, agent_id: &str) -> Result<bool> {
    let agent = agent(doc, agent_id)?;
    match agent.get_mut("mcp") {
        Some(Item::ArrayOfTables(tables)) => {
            let pos = tables
                .iter()
                .position(|table| field(table, "plugin") == Some(id));
            if let Some(pos) = pos {
                tables.remove(pos);
            }
            Ok(pos.is_some())
        }
        Some(Item::Value(toml_edit::Value::Array(array))) => {
            let pos = array.iter().position(|entry| {
                entry
                    .as_inline_table()
                    .is_some_and(|table| field(table, "plugin") == Some(id))
            });
            if let Some(pos) = pos {
                array.remove(pos);
            }
            Ok(pos.is_some())
        }
        None => Ok(false),
        _ => bail!("agent mcp must be an array of tables"),
    }
}

fn strings<'a>(entries: impl IntoIterator<Item = &'a str>) -> Array {
    let mut seen = HashSet::new();
    entries
        .into_iter()
        .filter(|entry| seen.insert(*entry))
        .collect()
}

fn merge<'a>(
    policy: &mut dyn TableLike,
    key: &str,
    globs: impl Iterator<Item = &'a str>,
) -> Result<()> {
    let globs = strings(globs);
    if globs.is_empty() {
        return Ok(());
    }
    if !policy.contains_key(key) {
        policy.insert(key, value(globs));
        return Ok(());
    }
    let current = policy
        .get_mut(key)
        .and_then(Item::as_array_mut)
        .with_context(|| format!("agents.policy.{key} must be an array"))?;
    for addition in globs.iter().filter_map(toml_edit::Value::as_str) {
        if !current
            .iter()
            .any(|existing| existing.as_str().is_some_and(|s| s.trim() == addition))
        {
            current.push(addition);
        }
    }
    Ok(())
}
