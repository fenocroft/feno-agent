use super::{
    index::{pinned_image, template_platform},
    install::{Availability, Delivery, EnableMethod, ensure_rootless, native_paths},
};
use anyhow::{Context, Result, bail, ensure};
use feno_protocol::{
    FenoConfig, McpPluginConfig, McpPluginTransportKind, TOOL_UPSERT_STATUS,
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

const PODMAN_ENV: [&str; 5] = [
    "PATH",
    "HOME",
    "XDG_RUNTIME_DIR",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
];

pub(super) fn read(path: &Path) -> Result<Option<FenoConfig>> {
    match fs::read_to_string(path) {
        Ok(raw) => FenoConfig::from_toml_str(&raw).map(Some),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("could not read {}", path.display())),
    }
}

pub(super) fn edit<T>(
    path: &Path,
    f: impl FnOnce(&mut DocumentMut, &FenoConfig) -> Result<T>,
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
    let current = FenoConfig::from_toml_str(&raw)?;
    let mut doc = raw.parse::<DocumentMut>()?;
    let result = f(&mut doc, &current)?;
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

pub(super) fn preview(
    plugin: &CatalogPlugin,
    bin_dir: &Path,
    available: &Availability,
    delivery: Delivery,
) -> Result<String> {
    let mut doc = DocumentMut::new();
    let mut agent = Table::new();
    agent.insert("id", value("<agent-id>"));
    let mut agents = ArrayOfTables::new();
    agents.push(agent);
    doc.insert("agents", Item::ArrayOfTables(agents));
    let launch = definition(plugin, bin_dir, available, delivery)?;
    table(doc.as_table_mut(), "mcp_plugins")?.insert(&plugin.id, Item::Table(launch));
    attach_and_merge(&mut doc, plugin, "<agent-id>")?;
    Ok(doc.to_string())
}

pub(super) fn enable(
    doc: &mut DocumentMut,
    existing: Option<&McpPluginConfig>,
    plugin: &CatalogPlugin,
    agent_id: &str,
    bin_dir: &Path,
    available: &Availability,
    method: EnableMethod,
) -> Result<Delivery> {
    let delivery = if let Some(existing) = existing {
        let configured = configured_delivery(Some(plugin), existing, bin_dir);
        if method != EnableMethod::Auto {
            let requested = available.select(plugin, method)?;
            ensure!(
                requested == configured,
                "{} is already configured as {} in [mcp_plugins.{}]; cannot enable as {} without changing that shared definition",
                plugin.id,
                configured.label(),
                plugin.id,
                requested.label()
            );
            if requested == Delivery::Container {
                ensure!(
                    existing.args == container_args(plugin)?
                        && existing.env_passthrough == PODMAN_ENV
                        && existing.env_from_host == plugin.config_template.required_host_env,
                    "{} has a different image or custom Podman settings in [mcp_plugins.{}]; the shared definition was not changed",
                    plugin.id,
                    plugin.id
                );
            }
        }
        configured
    } else {
        let chosen = available.select(plugin, method)?;
        match chosen {
            Delivery::Binary if available.binary.is_none() => {
                if plugin.distribution.pending_first_release {
                    bail!(
                        "{}: first release is pending and no local binary is installed",
                        plugin.id
                    );
                }
                bail!(
                    "{} binary is not installed; run `feno plugin install {}` first",
                    plugin.id,
                    plugin.id
                );
            }
            Delivery::Container => {
                ensure_rootless()?;
                ensure!(
                    !plugin.distribution.pending_first_release,
                    "{}: first release is pending",
                    plugin.id
                );
                pinned_image(plugin)?;
                // Container-only entries have always supported configuring before pulling.
                let container_only_auto = method == EnableMethod::Auto
                    && plugin.distribution.kind == CatalogDistributionKind::ContainerStdio;
                ensure!(
                    available.container || container_only_auto,
                    "{} image is not installed; run `feno plugin install {} --method container` first",
                    plugin.id,
                    plugin.id
                );
            }
            Delivery::Remote => ensure!(
                !plugin.distribution.pending_first_release,
                "{}: first release is pending",
                plugin.id
            ),
            _ => {}
        }
        let launch = definition(plugin, bin_dir, available, chosen)?;
        table(doc.as_table_mut(), "mcp_plugins")?.insert(&plugin.id, Item::Table(launch));
        chosen
    };
    if delivery == Delivery::Container {
        ensure_rootless()?;
    }
    attach_and_merge(doc, plugin, agent_id)?;
    Ok(delivery)
}

fn attach_and_merge(doc: &mut DocumentMut, plugin: &CatalogPlugin, agent_id: &str) -> Result<()> {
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

pub(super) fn configured_delivery(
    plugin: Option<&CatalogPlugin>,
    config: &McpPluginConfig,
    bin_dir: &Path,
) -> Delivery {
    if config.transport == McpPluginTransportKind::Http {
        return Delivery::Remote;
    }
    if config.command.as_deref() == Some("podman")
        && config.args.first().is_some_and(|arg| arg == "run")
    {
        return Delivery::Container;
    }
    if let Some(plugin) = plugin
        && config.command.as_deref().is_some_and(|command| {
            native_paths(&plugin.distribution, bin_dir)
                .is_some_and(|paths| paths.iter().any(|path| path == Path::new(command)))
        })
    {
        return Delivery::Binary;
    }
    Delivery::Custom
}

fn container_args(plugin: &CatalogPlugin) -> Result<Vec<String>> {
    let image = pinned_image(plugin)?;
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
    if plugin.tier == feno_protocol::catalog::CatalogTier::Official {
        args.push("--read-only".to_owned());
    }
    for key in plugin.config_template.required_host_env.keys() {
        // These mappings are visible to Podman as well as to the container.
        ensure!(
            !["HOME", "PATH", "TMPDIR"].contains(&key.as_str())
                && !["LD_", "DYLD_", "CONTAINER", "_CONTAINER", "PODMAN", "XDG_"]
                    .iter()
                    .any(|prefix| key.starts_with(prefix)),
            "container environment mapping {key} would affect the host launcher"
        );
        args.push(format!("--env={key}"));
    }
    args.extend(["--".to_owned(), image.to_owned()]);
    args.extend(
        plugin
            .distribution
            .container_args
            .iter()
            .chain(&plugin.config_template.args)
            .cloned(),
    );
    Ok(args)
}

fn definition(
    plugin: &CatalogPlugin,
    bin_dir: &Path,
    available: &Availability,
    delivery: Delivery,
) -> Result<Table> {
    let template = &plugin.config_template;
    let dist = &plugin.distribution;
    let mut result = Table::new();
    match delivery {
        Delivery::Binary => {
            let binary = available
                .binary
                .clone()
                .or_else(|| native_paths(dist, bin_dir).map(|[local, _]| local))
                .context("missing binary name")?;
            result.insert("transport", value("stdio"));
            result.insert(
                "command",
                value(binary.to_str().context("plugin path is not UTF-8")?),
            );
            result.insert(
                "args",
                value(template.args.iter().map(String::as_str).collect::<Array>()),
            );
            result.insert(
                "env_passthrough",
                value(strings(template.env_passthrough.iter().map(String::as_str))),
            );
        }
        Delivery::Container => {
            let args = container_args(plugin)?;
            result.insert("transport", value("stdio"));
            result.insert("command", value("podman"));
            result.insert(
                "args",
                value(args.iter().map(String::as_str).collect::<Array>()),
            );
            // Podman needs the daemon user's directories; only explicit --env keys reach the plugin.
            result.insert("env_passthrough", value(strings(PODMAN_ENV)));
        }
        Delivery::Remote => {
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
        Delivery::Custom => bail!("no catalog preview for a custom plugin definition"),
    }
    if let Some(platform) = template_platform(plugin) {
        result.insert("chat_platform", value(platform));
    }
    result.insert(
        "supports_live_edits",
        value(plugin.capabilities.supports_live_edits),
    );
    if delivery != Delivery::Remote && !template.required_host_env.is_empty() {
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
