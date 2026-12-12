use feno_protocol::FenoConfig;
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Command, Output},
};

const EXAMPLE: &str = include_str!("../../../config/fenod.example.toml");

fn feno(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_feno"))
        .env("HOME", root)
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env("FENO_DATA_DIR", root.join("data"))
        .env("FENOD_CONFIG", root.join("fenod.toml"))
        .env("HTTPS_PROXY", "http://127.0.0.1:1")
        .env("https_proxy", "http://127.0.0.1:1")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env_remove("FENO_TEST_FORGEJO_TOKEN")
        .arg("plugin")
        .args(args)
        .output()
        .unwrap()
}

fn success(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn plugin_enable_preserves_comments_and_policy_test() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let config_path = root.join("fenod.toml");
    let original = EXAMPLE.replace(
        "deny = [\"git.remote.force_push\", \"scm.merge_pull_request\"]",
        "deny = [\"git.remote.force_push\", \"scm.merge_pull_request\", \"mcp.forgejo.post_comment\"] # preserve stricter rule",
    );
    fs::write(&config_path, &original).unwrap();
    fs::set_permissions(&config_path, fs::Permissions::from_mode(0o640)).unwrap();
    let binary = root.join("data/plugins/bin/feno-mcp-forgejo");
    fs::create_dir_all(binary.parent().unwrap()).unwrap();
    fs::write(&binary, b"test fixture is never executed").unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o755)).unwrap();
    let cache = root.join("cache/feno");
    fs::create_dir_all(&cache).unwrap();
    fs::write(cache.join("catalog-index.json"), serde_json::to_vec(&json!({
        "schema_version": 1,
        "generated_at": "2026-12-11T00:00:00Z",
        "plugins": [{
            "id": "forgejo",
            "name": "Forgejo",
            "tier": "official",
            "repo_slug": "fenocroft/feno-mcp-forgejo",
            "description": "Fixture MCP tools and events",
            "capabilities": {"roles": ["tools", "mcp_events"], "events": ["issue.updated"]},
            "distribution": {"kind": "native_binary", "binary_name": "feno-mcp-forgejo", "pending_first_release": true},
            "config_template": {"transport": "stdio", "required_host_env": {"FORGEJO_TOKEN": "FENO_TEST_FORGEJO_TOKEN"}},
            "policy_preset": {
                "readonly_tools": ["get_*", "post_preview"],
                "autonomous": ["mcp.forgejo.get_*", "mcp.forgejo.post_preview"],
                "require_approval": ["mcp.forgejo.create_*", "mcp.forgejo.post_*"],
                "deny": ["mcp.forgejo.delete_*"]
            }
        }]
    })).unwrap()).unwrap();

    let args = ["enable", "forgejo", "--agent", "core-maintainer"];
    let output = success(feno(root, &args));
    assert!(output.contains("[ ] FENO_TEST_FORGEJO_TOKEN"));
    let updated = fs::read_to_string(&config_path).unwrap();
    for comment in original
        .lines()
        .filter_map(|line| line.split_once('#').map(|(_, comment)| comment))
    {
        assert!(
            updated.contains(&format!("#{comment}")),
            "lost comment: {comment}"
        );
    }
    assert_eq!(
        fs::metadata(&config_path).unwrap().permissions().mode() & 0o777,
        0o640
    );
    let parsed = FenoConfig::from_toml_str(&updated).unwrap();
    assert_eq!(
        parsed.mcp_plugins["forgejo"].command.as_deref(),
        binary.to_str()
    );
    let agent = &parsed.agents[0];
    assert_eq!(agent.mcp.len(), 1);
    assert_eq!(agent.mcp[0].readonly_tools, ["get_*"]);
    assert_eq!(agent.mcp[0].expose_tools, ["get_*", "create_*", "post_*"]);
    assert!(!agent.mcp[0].trust_readonly_annotations);
    assert!(
        agent
            .policy
            .autonomous
            .contains(&"mcp.forgejo.get_*".into())
    );
    assert!(
        !agent
            .policy
            .autonomous
            .contains(&"mcp.forgejo.post_preview".into())
    );
    assert!(
        agent
            .policy
            .require_approval
            .contains(&"mcp.forgejo.post_*".into())
    );
    assert!(
        agent
            .policy
            .deny
            .contains(&"mcp.forgejo.post_comment".into())
    );
    assert!(agent.policy.deny.contains(&"mcp.forgejo.delete_*".into()));

    success(feno(root, &args));
    assert_eq!(fs::read_to_string(&config_path).unwrap(), updated);
    let listed = success(feno(root, &["ls"]));
    assert!(
        listed
            .lines()
            .any(|line| line.contains("forgejo") && line.contains("core-maintainer"))
    );

    fs::remove_file(cache.join("catalog-index.json")).unwrap();
    success(feno(
        root,
        &["disable", "forgejo", "--agent", "core-maintainer"],
    ));
    let disabled = FenoConfig::load_from_path(&config_path).unwrap();
    assert!(disabled.agents[0].mcp.is_empty());
    assert_eq!(disabled.agents[0].policy.deny, agent.policy.deny);
    assert!(disabled.mcp_plugins.contains_key("forgejo"));
}

#[test]
fn bootstrap_official_plugins_coexist_without_granting_unreviewed_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let config = root.join("fenod.toml");
    fs::write(&config, EXAMPLE).unwrap();
    let bin = root.join("data/plugins/bin");
    fs::create_dir_all(&bin).unwrap();
    let index: Value =
        serde_json::from_str(include_str!("../src/commands/bootstrap.json")).unwrap();
    let official: Vec<_> = index["plugins"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["tier"] == "official")
        .collect();
    for plugin in &official {
        let id = plugin["id"].as_str().unwrap();
        let file = bin.join(plugin["distribution"]["binary_name"].as_str().unwrap());
        fs::write(&file, b"offline fixture").unwrap();
        fs::set_permissions(file, fs::Permissions::from_mode(0o755)).unwrap();
        success(feno(root, &["enable", id, "--agent", "core-maintainer"]));
    }
    let cfg = FenoConfig::load_from_path(&config).unwrap();
    cfg.validate().unwrap();
    let agent = &cfg.agents[0];
    assert_eq!(agent.mcp.len(), official.len());
    for plugin in official {
        let id = plugin["id"].as_str().unwrap();
        let attachment = agent.mcp.iter().find(|a| a.plugin == id).unwrap();
        assert!(!attachment.expose_tools.is_empty());
        for mutation in plugin["policy_preset"]["require_approval"]
            .as_array()
            .unwrap()
        {
            let name = mutation.as_str().unwrap();
            assert!(agent.policy.require_approval.iter().any(|p| p == name));
            assert!(!agent.policy.autonomous.iter().any(|p| p == name));
            let remote = name.strip_prefix(&format!("mcp.{id}.")).unwrap();
            assert!(!attachment.readonly_tools.iter().any(|p| p == remote));
        }
    }
}

#[test]
fn plugin_search_and_install_pending_offline() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let sync = success(feno(root, &["sync", "--json"]));
    let sync: Value = serde_json::from_str(&sync).unwrap();
    assert_eq!(sync["source"], "embedded bootstrap");
    assert!(sync["plugin_count"].as_u64().unwrap() >= 20);

    let search = success(feno(
        root,
        &[
            "search", "forgejo", "--role", "events", "--tier", "official", "--json",
        ],
    ));
    let search: Value = serde_json::from_str(&search).unwrap();
    assert_eq!(search.as_array().unwrap().len(), 1);
    assert_eq!(search[0]["id"], "forgejo");
    let info = success(feno(root, &["info", "forgejo"]));
    assert!(info.contains("issue.updated"));
    assert!(info.contains("[mcp_plugins.forgejo]"));

    let search = success(feno(
        root,
        &["search", "atlassian", "--tier", "verified", "--json"],
    ));
    let search: Value = serde_json::from_str(&search).unwrap();
    assert_eq!(search[0]["id"], "atlassian");
    assert_eq!(search[0]["install_status"], "pending release");
    assert!(search[0]["tools"].is_null());
    assert!(search[0]["tokens"].is_null());
    let failure = feno(root, &["install", "atlassian"]);
    assert!(!failure.status.success());
    assert!(String::from_utf8_lossy(&failure.stderr).contains("first release is pending"));
    assert!(!root.join("data/plugins/bin").exists());
}
