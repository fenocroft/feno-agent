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
    let path = std::env::join_paths([root.join("bin")].into_iter().chain(std::env::split_paths(
        &std::env::var_os("PATH").unwrap_or_default(),
    )))
    .unwrap();
    Command::new(env!("CARGO_BIN_EXE_feno"))
        .env("HOME", root)
        .env("PATH", path)
        .env("FENO_TEST_FORGEJO_URL", "https://secret.example.test")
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

fn failure(output: Output, expected: &str) {
    assert!(
        !output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(expected), "{stderr}");
}

fn write_index(root: &Path, plugin: Value) {
    let cache = root.join("cache/feno");
    fs::create_dir_all(&cache).unwrap();
    fs::write(
        cache.join("catalog-index.json"),
        serde_json::to_vec(&json!({
            "schema_version": 1,
            "generated_at": "2026-12-11T00:00:00Z",
            "plugins": [plugin],
        }))
        .unwrap(),
    )
    .unwrap();
}

fn executable(path: &Path, contents: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, contents).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn dual_plugin() -> (Value, String) {
    let sha = "ab".repeat(32);
    let image = format!("ghcr.io/fenocroft/feno-mcp-forgejo@sha256:{sha}");
    (
        json!({
            "id": "forgejo",
            "name": "Forgejo",
            "tier": "official",
            "repo_slug": "fenocroft/feno-mcp-forgejo",
            "description": "Forgejo fixture",
            "capabilities": {"roles": ["tools"]},
            "distribution": {
                "kind": "native_binary",
                "pending_first_release": false,
                "binary_name": "feno-mcp-forgejo",
                "oci_repository": "ghcr.io/fenocroft/feno-mcp-forgejo",
                "oci_image": image,
                "container_args": ["--label", "a", "--label", "b"],
                "archives": {"x86_64-unknown-linux-musl": {"url": "https://example.test/archive.tar.zst", "sha256": sha}}
            },
            "config_template": {
                "transport": "stdio",
                "args": ["--stdio"],
                "env_passthrough": ["EXTRA_HOST_VAR"],
                "required_host_env": {"FORGEJO_URL": "FENO_TEST_FORGEJO_URL", "FORGEJO_TOKEN": "FENO_TEST_FORGEJO_TOKEN"}
            },
            "policy_preset": {
                "readonly_tools": ["get_issue"],
                "autonomous": ["mcp.forgejo.get_issue"],
                "require_approval": ["mcp.forgejo.post_comment"],
                "deny": ["mcp.forgejo.delete_issue"]
            }
        }),
        image,
    )
}

fn mock_podman(root: &Path, image: &str) {
    executable(
        &root.join("bin/podman"),
        &format!(
            r#"#!/bin/sh
printf '%s\n' "$*" >> "$HOME/podman.log"
case "$*" in
  "pull -- {image}")
    [ ! -e "$HOME/fail-pull" ] || exit 42
    : > "$HOME/pulled-image"
    ;;
  "image exists -- {image}")
    test -f "$HOME/pulled-image"
    ;;
  *) exit 99 ;;
esac
"#
        ),
    );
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

#[test]
fn dual_delivery_uses_pulled_image_and_preserves_shared_config() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (plugin, image) = dual_plugin();
    write_index(root, plugin);
    mock_podman(root, &image);
    let install = ["install", "forgejo", "--method", "container"];
    if feno_protocol::paths::user_id() == 0 {
        failure(feno(root, &install), "rootless Podman");
        assert!(!root.join("podman.log").exists());
        return;
    }
    let path = root.join("fenod.toml");
    let original = EXAMPLE.replace(
        "scm.merge_pull_request\"]",
        "scm.merge_pull_request\", \"mcp.forgejo.delete_specific\"] # local policy",
    );
    fs::write(&path, &original).unwrap();
    let enable = ["enable", "forgejo", "--agent", "core-maintainer"];
    let explicit = [&enable[..], &["--method", "container"]].concat();
    failure(feno(root, &explicit), "image is not installed");
    fs::write(root.join("fail-pull"), "").unwrap();
    failure(feno(root, &install), "podman pull failed");
    assert!(!root.join("pulled-image").exists());
    assert_eq!(fs::read_to_string(&path).unwrap(), original);

    fs::remove_file(root.join("fail-pull")).unwrap();
    assert!(success(feno(root, &install)).contains(&image));
    let output = success(feno(root, &enable));
    assert!(output.contains("(container)"));
    assert!(output.contains("[ ] FENO_TEST_FORGEJO_TOKEN"));
    assert!(!output.contains("[ ] FENO_TEST_FORGEJO_URL"));
    let container_toml = fs::read_to_string(&path).unwrap();
    assert!(container_toml.contains("# local policy"));
    assert!(!container_toml.contains("https://secret.example.test"));
    let container = FenoConfig::from_toml_str(&container_toml).unwrap();
    let launch = &container.mcp_plugins["forgejo"];
    assert_eq!(launch.command.as_deref(), Some("podman"));
    assert_eq!(
        launch.args,
        [
            "run",
            "--rm",
            "-i",
            "--pull=never",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--http-proxy=false",
            "--read-only",
            "--env=FORGEJO_TOKEN",
            "--env=FORGEJO_URL",
            "--",
            &image,
            "--label",
            "a",
            "--label",
            "b",
            "--stdio",
        ]
    );
    assert_eq!(
        launch.env_from_host["FORGEJO_TOKEN"],
        "FENO_TEST_FORGEJO_TOKEN"
    );
    assert_eq!(launch.env_from_host["FORGEJO_URL"], "FENO_TEST_FORGEJO_URL");
    assert!(
        !launch
            .env_passthrough
            .iter()
            .any(|key| key == "EXTRA_HOST_VAR")
    );
    assert!(
        container.agents[0]
            .policy
            .deny
            .contains(&"mcp.forgejo.delete_specific".to_owned())
    );
    assert_eq!(container.agents[0].mcp[0].readonly_tools, ["get_issue"]);
    assert!(
        container.agents[0]
            .policy
            .require_approval
            .contains(&"mcp.forgejo.post_comment".to_owned())
    );

    let binary = root.join("data/plugins/bin/feno-mcp-forgejo");
    executable(&binary, "offline fixture");
    success(feno(root, &explicit));
    assert!(success(feno(root, &enable)).contains("(container)"));
    let binary_enable = [&enable[..], &["--method", "binary"]].concat();
    failure(
        feno(root, &binary_enable),
        "already configured as container",
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), container_toml);
    let list: Value = serde_json::from_str(&success(feno(root, &["ls", "--json"]))).unwrap();
    assert_eq!(list[0]["installed_methods"], json!(["binary", "container"]));
    assert_eq!(list[0]["configured_method"], "container");

    fs::write(&path, &original).unwrap();
    assert!(success(feno(root, &enable)).contains("(binary)"));
    let binary_toml = fs::read_to_string(&path).unwrap();
    let native = FenoConfig::from_toml_str(&binary_toml).unwrap();
    assert_eq!(
        native.mcp_plugins["forgejo"].command.as_deref(),
        binary.to_str()
    );
    assert_eq!(native.agents[0].mcp, container.agents[0].mcp);
    assert_eq!(native.agents[0].policy, container.agents[0].policy);
    success(feno(root, &binary_enable));
    failure(feno(root, &explicit), "already configured as binary");
    let info: Value = serde_json::from_str(&success(feno(
        root,
        &["info", "forgejo", "--method", "container", "--json"],
    )))
    .unwrap();
    assert_eq!(info["configured_method"], "binary");
    assert_eq!(info["preview_method"], "container");
    assert!(info["toml"].as_str().unwrap().contains(&image));
    assert_eq!(fs::read_to_string(&path).unwrap(), binary_toml);

    let custom = binary_toml.replace(binary.to_str().unwrap(), "/opt/custom-forgejo");
    fs::write(&path, &custom).unwrap();
    failure(feno(root, &explicit), "already configured as custom");
    assert_eq!(fs::read_to_string(&path).unwrap(), custom);

    fs::write(&path, original).unwrap();
    assert!(success(feno(root, &explicit)).contains("(container)"));
    assert_eq!(fs::read_to_string(&path).unwrap(), container_toml);
}

#[test]
fn container_only_auto_and_repository_without_a_pin() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (mut plugin, image) = dual_plugin();
    let path = root.join("fenod.toml");
    fs::write(&path, EXAMPLE).unwrap();
    plugin["distribution"]["kind"] = json!("container_stdio");
    write_index(root, plugin.clone());
    mock_podman(root, &image);
    if feno_protocol::paths::user_id() != 0 {
        assert!(
            success(feno(
                root,
                &["enable", "forgejo", "--agent", "core-maintainer"]
            ))
            .contains("(container)")
        );
        success(feno(root, &["install", "forgejo"]));
        fs::remove_file(root.join("podman.log")).unwrap();
    }

    plugin["distribution"]["kind"] = json!("native_binary");
    plugin["distribution"]
        .as_object_mut()
        .unwrap()
        .remove("oci_image");
    write_index(root, plugin.clone());
    let info: Value = serde_json::from_str(&success(feno(
        root,
        &["info", "forgejo", "--method", "container", "--json"],
    )))
    .unwrap();
    assert_eq!(
        info["plugin"]["distribution"]["oci_repository"],
        "ghcr.io/fenocroft/feno-mcp-forgejo"
    );
    assert_eq!(info["toml_unavailable"], "no pinned OCI image is published");
    failure(
        feno(root, &["install", "forgejo", "--method", "container"]),
        "no pinned OCI image",
    );
    assert!(!root.join("podman.log").exists());
    plugin["distribution"]["pending_first_release"] = json!(true);
    write_index(root, plugin);
    failure(
        feno(root, &["install", "forgejo", "--method", "container"]),
        "first release is pending",
    );
    assert!(!root.join("podman.log").exists());
}
