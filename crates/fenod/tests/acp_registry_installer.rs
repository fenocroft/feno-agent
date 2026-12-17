use axum::{Router, http::HeaderMap, routing::get};
use feno_protocol::{paths::PlatformPaths, ui_api::AcpInstallMethod};
use fenod::{
    croft::acp_mounts::resolve_acp_toolchain_mounts_with,
    providers::acp::registry::{install_acp_agent, list_acp_registry},
};
use flate2::{Compression, write::{DeflateEncoder, GzEncoder}};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{io::Write, os::unix::fs::PermissionsExt};

fn build_tar_gz(entry_path: &str, content: &[u8]) -> Vec<u8> {
    let mut tar_builder = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_gnu();
    header.set_size(content.len() as u64);
    header.set_mode(0o755);
    header.set_cksum();
    tar_builder.append_data(&mut header, entry_path, content).unwrap();
    let tar_bytes = tar_builder.into_inner().unwrap();

    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    gz.write_all(&tar_bytes).unwrap();
    gz.finish().unwrap()
}

/// Builds a minimal valid single-file DEFLATE-compressed ZIP archive with Unix `0o755` permissions.
fn build_deflate_zip(entry_name: &str, content: &[u8]) -> Vec<u8> {
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(content).unwrap();
    let compressed = encoder.finish().unwrap();

    let name_bytes = entry_name.as_bytes();
    let mut buf = Vec::new();

    // Local File Header
    let lfh_offset = 0u32;
    buf.extend_from_slice(&[0x50, 0x4b, 0x03, 0x04]); // signature
    buf.extend_from_slice(&20u16.to_le_bytes()); // version needed
    buf.extend_from_slice(&0u16.to_le_bytes()); // flags
    buf.extend_from_slice(&8u16.to_le_bytes()); // method = DEFLATE
    buf.extend_from_slice(&0u16.to_le_bytes()); // mod time
    buf.extend_from_slice(&0u16.to_le_bytes()); // mod date
    buf.extend_from_slice(&0u32.to_le_bytes()); // crc32 (not checked strictly)
    buf.extend_from_slice(&(compressed.len() as u32).to_le_bytes());
    buf.extend_from_slice(&(content.len() as u32).to_le_bytes());
    buf.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes()); // extra len
    buf.extend_from_slice(name_bytes);
    buf.extend_from_slice(&compressed);

    // Central Directory Header
    let cd_offset = buf.len() as u32;
    buf.extend_from_slice(&[0x50, 0x4b, 0x01, 0x02]); // signature
    buf.extend_from_slice(&0x031eu16.to_le_bytes()); // version made by (Unix)
    buf.extend_from_slice(&20u16.to_le_bytes()); // version needed
    buf.extend_from_slice(&0u16.to_le_bytes()); // flags
    buf.extend_from_slice(&8u16.to_le_bytes()); // method = DEFLATE
    buf.extend_from_slice(&0u16.to_le_bytes()); // mod time
    buf.extend_from_slice(&0u16.to_le_bytes()); // mod date
    buf.extend_from_slice(&0u32.to_le_bytes()); // crc32
    buf.extend_from_slice(&(compressed.len() as u32).to_le_bytes());
    buf.extend_from_slice(&(content.len() as u32).to_le_bytes());
    buf.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes()); // extra len
    buf.extend_from_slice(&0u16.to_le_bytes()); // comment len
    buf.extend_from_slice(&0u16.to_le_bytes()); // disk start
    buf.extend_from_slice(&0u16.to_le_bytes()); // internal attrs
    let ext_attrs: u32 = (0o100755u32) << 16;
    buf.extend_from_slice(&ext_attrs.to_le_bytes()); // external attrs (Unix 0755)
    buf.extend_from_slice(&lfh_offset.to_le_bytes());
    buf.extend_from_slice(name_bytes);

    let cd_size = (buf.len() as u32) - cd_offset;

    // End of Central Directory
    buf.extend_from_slice(&[0x50, 0x4b, 0x05, 0x06]); // signature
    buf.extend_from_slice(&0u16.to_le_bytes()); // disk num
    buf.extend_from_slice(&0u16.to_le_bytes()); // cd start disk
    buf.extend_from_slice(&1u16.to_le_bytes()); // entries on disk
    buf.extend_from_slice(&1u16.to_le_bytes()); // total entries
    buf.extend_from_slice(&cd_size.to_le_bytes());
    buf.extend_from_slice(&cd_offset.to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes()); // comment len

    buf
}

fn current_platform_key() -> &'static str {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => "linux-x86_64",
        ("linux", "aarch64") => "linux-aarch64",
        ("macos", "aarch64") => "darwin-aarch64",
        ("macos", "x86_64") => "darwin-x86_64",
        _ => "linux-x86_64",
    }
}

#[tokio::test]
async fn acp_registry_fetch_cache_sha256_and_install_tar_gz_and_zip() {
    let script_tar = b"#!/bin/sh\necho tar-adapter-ok\n";
    let tar_bytes = build_tar_gz("claude-agent-acp", script_tar);
    let tar_sha = hex::encode(Sha256::digest(&tar_bytes));

    let mut tampered_tar = tar_bytes.clone();
    let last = tampered_tar.len() - 1;
    tampered_tar[last] ^= 0xff;

    let script_zip = b"#!/bin/sh\necho zip-adapter-ok\n";
    let zip_bytes = build_deflate_zip("zip-agent-acp", script_zip);
    let zip_sha = hex::encode(Sha256::digest(&zip_bytes));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let platform_key = current_platform_key().to_string();

    let registry_json = json!({
        "version": "1.0.0",
        "agents": [
            {
                "id": "claude-acp",
                "name": "Claude Agent",
                "version": "0.25.0",
                "description": "Official Claude Agent ACP adapter",
                "license": "Apache-2.0",
                "distribution": {
                    "binary": {
                        platform_key.clone(): {
                            "archive": format!("http://{addr}/claude.tar.gz"),
                            "cmd": "./claude-agent-acp",
                            "args": ["--stdio"],
                            "sha256": tar_sha
                        }
                    }
                }
            },
            {
                "id": "tampered-acp",
                "name": "Tampered Agent",
                "version": "1.0.0",
                "description": "Archive with intentionally broken checksum",
                "distribution": {
                    "binary": {
                        platform_key.clone(): {
                            "archive": format!("http://{addr}/tampered.tar.gz"),
                            "cmd": "./claude-agent-acp",
                            "sha256": tar_sha
                        }
                    }
                }
            },
            {
                "id": "zip-acp",
                "name": "Zip Agent",
                "version": "2.0.0",
                "description": "ZIP-packaged ACP adapter",
                "distribution": {
                    "binary": {
                        platform_key: {
                            "archive": format!("http://{addr}/zip-agent.zip"),
                            "cmd": "./zip-agent-acp",
                            "sha256": zip_sha
                        }
                    }
                }
            }
        ]
    })
    .to_string();

    let reg_body = registry_json.clone();
    let tar_body = tar_bytes.clone();
    let tampered_body = tampered_tar.clone();
    let zip_body = zip_bytes.clone();

    let app = Router::new()
        .route(
            "/registry.json",
            get(move || {
                let body = reg_body.clone();
                async move {
                    let mut headers = HeaderMap::new();
                    headers.insert("etag", "\"v1-test\"".parse().unwrap());
                    headers.insert("content-type", "application/json".parse().unwrap());
                    (headers, body)
                }
            }),
        )
        .route("/claude.tar.gz", get(move || async move { tar_body }))
        .route(
            "/tampered.tar.gz",
            get(move || async move { tampered_body }),
        )
        .route("/zip-agent.zip", get(move || async move { zip_body }));

    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    // SAFETY: This test runs in its own integration test binary with no concurrent env mutations.
    unsafe {
        std::env::set_var("FENO_ACP_REGISTRY_URL", format!("http://{addr}/registry.json"));
    }

    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path();
    let paths = PlatformPaths {
        config_dir: home.join(".config/feno"),
        data_dir: home.join(".local/share/feno"),
        socket_dir: home.join(".cache/feno/sock"),
        share_dir: home.join(".local/share/feno-shared"),
    };

    // 1. Initial fetch comes from remote and attaches preset hints for claude-acp.
    let first = list_acp_registry(&paths, false).await.unwrap();
    assert_eq!(first.source, "remote");
    assert_eq!(first.agents.len(), 3);
    let claude = first.agents.iter().find(|a| a.id == "claude-acp").unwrap();
    assert!(!claude.installed);
    assert_eq!(claude.supported_methods, vec!["binary"]);
    assert_eq!(claude.default_command.as_deref(), Some("claude-agent-acp"));
    assert_eq!(claude.default_args, vec!["--stdio"]);
    assert_eq!(
        claude
            .preset_hint
            .as_ref()
            .and_then(|h| h.upstream_url.as_deref()),
        Some("https://api.anthropic.com")
    );

    // 2. Second fetch hits TTL cache.
    let second = list_acp_registry(&paths, false).await.unwrap();
    assert_eq!(second.source, "cache");

    // 3. Tampered archive must fail SHA-256 verification and leave no install dir behind.
    let err = install_acp_agent(&paths, "tampered-acp", AcpInstallMethod::Auto)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("CHECKSUM_MISMATCH"),
        "expected CHECKSUM_MISMATCH, got: {err}"
    );
    assert!(!paths.data_dir.join("acp/tampered-acp/1.0.0").exists());

    // 4. Valid .tar.gz install succeeds, sets 0o755, executes, and auto-mounts safely into croft.
    let installed = install_acp_agent(&paths, "claude-acp", AcpInstallMethod::Auto)
        .await
        .unwrap();
    assert_eq!(installed.method, "binary");
    assert_eq!(installed.args, vec!["--stdio"]);
    assert_eq!(
        installed.suggested_api_key_env.as_deref(),
        Some("ANTHROPIC_API_KEY")
    );
    let mode = std::fs::metadata(&installed.command)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o755);

    let out = std::process::Command::new(&installed.command)
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "tar-adapter-ok");

    // Verify croft toolchain auto-mount mounts ONLY `<data_dir>/acp/claude-acp/0.25.0`.
    let mounts = resolve_acp_toolchain_mounts_with(
        &installed.command,
        &[],
        Some("/usr/bin:/bin"),
        Some(home),
        &paths,
    )
    .unwrap();
    assert_eq!(mounts.ro_mounts.len(), 1);
    assert_eq!(
        mounts.ro_mounts[0].0,
        paths.data_dir.join("acp/claude-acp/0.25.0")
    );

    // Subsequent listing shows `installed: true`.
    let after = list_acp_registry(&paths, false).await.unwrap();
    let claude_after = after.agents.iter().find(|a| a.id == "claude-acp").unwrap();
    assert!(claude_after.installed);
    assert_eq!(
        claude_after.installed_command.as_deref(),
        Some(installed.command.as_str())
    );

    // 5. Valid DEFLATE .zip install succeeds via pure-Rust unzipper.
    let zip_installed = install_acp_agent(&paths, "zip-acp", AcpInstallMethod::Binary)
        .await
        .unwrap();
    let zip_out = std::process::Command::new(&zip_installed.command)
        .output()
        .unwrap();
    assert!(zip_out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&zip_out.stdout).trim(),
        "zip-adapter-ok"
    );

    server.abort();
}

#[test]
fn default_distribution_invocation_extracts_binary_and_package_command_and_args() {
    use fenod::providers::acp::registry::default_distribution_invocation;
    use feno_protocol::{AcpBinaryTarget, AcpPackageTarget, AcpRegistryAgent, AcpRegistryDistribution};
    use std::collections::BTreeMap;

    let mut binary = BTreeMap::new();
    let target_key = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => "linux-x86_64",
        ("linux", "aarch64") => "linux-aarch64",
        ("macos", "aarch64") => "darwin-aarch64",
        ("macos", "x86_64") => "darwin-x86_64",
        ("windows", "x86_64") => "windows-x86_64",
        ("windows", "aarch64") => "windows-aarch64",
        _ => "linux-x86_64",
    };
    binary.insert(
        target_key.to_string(),
        AcpBinaryTarget {
            archive: "https://example.invalid/cli.tar.gz".into(),
            cmd: "./antigravity".into(),
            args: vec!["acp".into(), "--process-per-session".into()],
            env: BTreeMap::new(),
            sha256: None,
        },
    );
    let antigravity = AcpRegistryAgent {
        id: "antigravity-acp".into(),
        name: "Antigravity".into(),
        version: "1.0.0".into(),
        description: "Google Antigravity ACP agent".into(),
        repository: None,
        website: None,
        authors: vec![],
        license: None,
        license_url: None,
        icon: None,
        distribution: AcpRegistryDistribution {
            binary,
            npx: None,
            uvx: None,
        },
    };
    let (cmd, args, _env) = default_distribution_invocation(&antigravity);
    assert_eq!(cmd.as_deref(), Some("antigravity"));
    assert_eq!(args, vec!["acp", "--process-per-session"]);

    let npx_agent = AcpRegistryAgent {
        id: "gemini".into(),
        name: "Gemini CLI".into(),
        version: "0.3.0".into(),
        description: "Gemini CLI".into(),
        repository: None,
        website: None,
        authors: vec![],
        license: None,
        license_url: None,
        icon: None,
        distribution: AcpRegistryDistribution {
            binary: BTreeMap::new(),
            npx: Some(AcpPackageTarget {
                package: "@google/gemini-cli@0.3.0".into(),
                args: vec!["--acp".into()],
                env: BTreeMap::new(),
            }),
            uvx: None,
        },
    };
    let (npx_cmd, npx_args, _env) = default_distribution_invocation(&npx_agent);
    assert_eq!(npx_cmd.as_deref(), Some("gemini-cli"));
    assert_eq!(npx_args, vec!["--acp"]);
}

#[tokio::test]
#[ignore = "requires live internet access to cdn.agentclientprotocol.com"]
async fn live_official_acp_registry_fetch_and_managed_install() {
    // Ensure no test override is set.
    unsafe {
        std::env::remove_var("FENO_ACP_REGISTRY_URL");
    }

    let tmp = tempfile::tempdir().unwrap();
    let paths = PlatformPaths {
        config_dir: tmp.path().join("config"),
        data_dir: tmp.path().join("data"),
        socket_dir: tmp.path().join("sock"),
        share_dir: tmp.path().join("share"),
    };

    let listing = list_acp_registry(&paths, true)
        .await
        .expect("live ACP registry fetch should succeed");
    println!(
        "Fetched official ACP Registry v{} ({} agents)",
        listing.version,
        listing.agents.len()
    );
    assert!(listing.agents.len() >= 20);
    assert!(listing.agents.iter().any(|a| a.id == "claude-acp"));
    assert!(listing.agents.iter().any(|a| a.id == "codex-acp"));
    assert!(listing.agents.iter().any(|a| a.id == "opencode"));
    assert!(listing.agents.iter().any(|a| a.id == "gemini"));

    // Install the official `codex-acp` (or `claude-acp` if codex-acp lacks a binary target) prebuilt binary.
    let target_id = ["codex-acp", "claude-acp", "opencode"]
        .into_iter()
        .find(|id| {
            listing
                .agents
                .iter()
                .any(|a| a.id == *id && a.supported_methods.iter().any(|m| m == "binary"))
        })
        .expect("expected at least one major agent with a prebuilt binary on this platform");

    println!("Installing live binary adapter from official ACP registry: {target_id}");
    let installed = install_acp_agent(&paths, target_id, AcpInstallMethod::Binary)
        .await
        .expect("live binary install should succeed");
    println!(
        "Installed {} v{} -> {} (args={:?})",
        installed.id, installed.version, installed.command, installed.args
    );
    assert!(std::path::Path::new(&installed.command).is_file());

    // Confirm croft toolchain resolution safely mounts only the managed version directory.
    let mounts = resolve_acp_toolchain_mounts_with(
        &installed.command,
        &[],
        Some("/usr/bin:/bin"),
        Some(tmp.path()),
        &paths,
    )
    .unwrap();
    assert_eq!(
        mounts.ro_mounts[0].0,
        paths
            .data_dir
            .join("acp")
            .join(&installed.id)
            .join(&installed.version)
    );
}

#[tokio::test]
#[ignore = "requires local ~/.codex login, npm, bwrap, feno-croft binary, and live internet access"]
async fn live_codex_acp_full_orchestrator_run_in_croft() {
    use async_trait::async_trait;
    use feno_protocol::{
        AcpConfigMount, AcpProviderConfig, AcpSandboxMode, AcpTransportKind, AgentConfig,
        CroftConfig, CroftKind, FenoConfig, ModelProfileConfig, NetworkMode, PolicyConfig,
        ProviderConfig, ProviderProtocol, RunMode, ToolSpec,
    };
    use fenod::{
        ContextProvider, DocSearchHit, RepoSnapshotInfo, ToolCallContext, ToolRouter,
        croft::PodmanCroftManager,
        orchestrator::Orchestrator,
        providers::build_provider_registry_with_secrets,
        store::StateStore,
    };
    use reqwest::Client as HttpClient;
    use serde_json::Value;
    use std::{collections::BTreeMap, path::{Path, PathBuf}, sync::Arc, time::Duration};
    use tokio::sync::Notify;
    use tokio_util::sync::CancellationToken;

    struct MinimalContext;
    #[async_trait]
    impl ContextProvider for MinimalContext {
        async fn refresh_repo(
            &self,
            _agent_id: &str,
            _repo: &feno_protocol::RepoConfig,
        ) -> anyhow::Result<Option<RepoSnapshotInfo>> {
            Ok(None)
        }
        async fn current_repomap(&self, _agent_id: &str) -> anyhow::Result<String> {
            Ok("README.md".into())
        }
        async fn checkout_readonly_worktree(
            &self,
            _repo_id: &str,
            _run_id: &str,
        ) -> anyhow::Result<(PathBuf, String)> {
            anyhow::bail!("unused")
        }
        async fn cleanup_readonly_worktree(
            &self,
            _repo_id: &str,
            _worktree_path: &Path,
        ) -> anyhow::Result<()> {
            Ok(())
        }
        async fn ensure_primary_workspace(
            &self,
            _agent_id: &str,
            _workspace_dir: &Path,
        ) -> anyhow::Result<Option<String>> {
            Ok(None)
        }
        async fn search_docs(
            &self,
            _agent_id: &str,
            _repo_id: Option<&str>,
            _query: &str,
            _limit: usize,
        ) -> anyhow::Result<Vec<DocSearchHit>> {
            Ok(Vec::new())
        }
    }

    struct MinimalRouter;
    #[async_trait]
    impl ToolRouter for MinimalRouter {
        async fn tool_specs(&self, _agent_id: &str, _mode: RunMode) -> anyhow::Result<Vec<ToolSpec>> {
            Ok(vec![])
        }
        async fn dispatch(
            &self,
            _ctx: &ToolCallContext,
            _tool_name: &str,
            _args: &Value,
        ) -> anyhow::Result<String> {
            anyhow::bail!("no host tools needed")
        }
    }

    // 1. Isolate FenoCroft runtime dirs inside a temp directory while preserving real $HOME (~/.codex).
    let tmp = tempfile::tempdir().unwrap();
    let feno_data = tmp.path().join("data");
    let feno_cfg = tmp.path().join("config");
    let feno_sock = tmp.path().join("sock");
    std::fs::create_dir_all(&feno_data).unwrap();
    std::fs::create_dir_all(&feno_cfg).unwrap();
    std::fs::create_dir_all(&feno_sock).unwrap();

    unsafe {
        std::env::remove_var("FENO_ACP_REGISTRY_URL");
        std::env::set_var("FENO_DATA_DIR", &feno_data);
        std::env::set_var("FENO_CONFIG_DIR", &feno_cfg);
        std::env::set_var("FENO_SOCKET_DIR", &feno_sock);
    }

    let paths = PlatformPaths::discover();
    assert_eq!(paths.data_dir, feno_data);

    // 2. Fetch the live ACP Registry and install `codex-acp` via managed `npx` installer.
    let installed = install_acp_agent(&paths, "codex-acp", AcpInstallMethod::Auto)
        .await
        .expect("managed install of codex-acp from official ACP registry should succeed");
    println!(
        "Installed {} v{} ({}) -> {} (args={:?})",
        installed.id, installed.version, installed.method, installed.command, installed.args
    );

    // 3. Create a real workspace directory with a verification marker file.
    let worktree_root = tmp.path().join("worktrees");
    let agent_ws = worktree_root.join("codex-e2e").join("workspace");
    std::fs::create_dir_all(&agent_ws).unwrap();
    std::fs::write(
        agent_ws.join("README.md"),
        "# FenoCroft Live Codex ACP E2E\n\nMarker: FENOCROFT-ACP-42\n",
    )
    .unwrap();

    let state_db = feno_data.join("state.db");
    let store = StateStore::open(&state_db).await.unwrap();

    // 4. Configure a full FenoCroft agent backed by `codex-acp` inside a `bwrap` croft
    //    with explicit opt-in `~/.codex` config mount (`allow_credentials_in_croft = true`).
    let cfg = FenoConfig {
        daemon: feno_protocol::DaemonConfig {
            state_db: state_db.display().to_string(),
            mirror_dir: feno_data.join("mirrors").display().to_string(),
            worktree_dir: worktree_root.display().to_string(),
            socket_dir: feno_sock.display().to_string(),
            routines_dir: None,
            ..Default::default()
        },
        providers: BTreeMap::from([(
            "codex_acp".into(),
            ProviderConfig {
                protocol: ProviderProtocol::Acp,
                base_url: String::new(),
                api_key_env: String::new(),
                max_concurrency: 1,
                extra_headers: BTreeMap::new(),
                enable_explicit_cache_breakpoints: false,
                acp: Some(AcpProviderConfig {
                    transport: AcpTransportKind::Stdio,
                    sandbox: Some(AcpSandboxMode::Croft),
                    command: Some(installed.command.clone()),
                    args: installed.args.clone(),
                    allow_credentials_in_croft: true,
                    config_mounts: vec![AcpConfigMount {
                        host_path: "~/.codex".into(),
                        guest_path: String::new(),
                        readonly: false,
                    }],
                    expose_mcp_bridge: Some(true),
                    startup_timeout_ms: 30_000,
                    prompt_timeout_ms: 180_000,
                    ..Default::default()
                }),
            },
        )]),
        models: BTreeMap::from([(
            "codex_primary".into(),
            ModelProfileConfig {
                provider: "codex_acp".into(),
                model: "default".into(),
                max_context_tokens: 200_000,
                max_output_tokens: 4096,
                temperature: 0.0,
                compaction_trigger_ratio: 0.75,
            },
        )]),
        mcp_plugins: BTreeMap::new(),
        chat: Default::default(),
        agents: vec![AgentConfig {
            id: "codex-e2e".into(),
            system_prompt_file: feno_cfg.join("prompt.md").display().to_string(),
            gate_model: "codex_primary".into(),
            worker_model: "codex_primary".into(),
            compactor_model: None,
            escalation_model: None,
            escalation_failure_threshold: 3,
            heartbeat_interval: "20m".into(),
            max_steps_per_wake: 5,
            lease_ms: 60_000,
            watch_dirs: vec![],
            croft: CroftConfig {
                kind: CroftKind::Native,
                oci_runtime: None,
                image: String::new(),
                cpus: 2,
                memory_mb: 1024,
                max_ephemeral_workers: 1,
                network_mode: NetworkMode::Unrestricted,
                allowed_domains: vec![],
            },
            repos: vec![],
            mcp: vec![],
            mcp_events: vec![],
            routines: vec![],
            skills: vec![],
            allow_repo_skills: false,
            memory: Default::default(),
            chat: Default::default(),
            policy: PolicyConfig {
                autonomous: vec!["fs.*".into(), "shell.exec".into()],
                require_approval: vec![],
                deny: vec![],
                approval_ttl_ms: 60_000,
                notify_webhooks: vec![],
            },
        }],
    };
    cfg.validate().expect("Codex ACP FenoConfig must validate");

    store
        .upsert_agent("codex-e2e", "codex-e2e", CroftKind::Native, None, None)
        .await
        .unwrap();

    let croft_mgr = Arc::new(PodmanCroftManager::from_config(&cfg).unwrap());
    let providers =
        build_provider_registry_with_secrets(&cfg, HttpClient::new(), &BTreeMap::new()).unwrap();
    let wake = Arc::new(Notify::new());
    let orchestrator = Arc::new(
        Orchestrator::from_config(
            store.clone(),
            &cfg,
            &providers,
            Arc::new(MinimalContext),
            croft_mgr.clone(),
            Arc::new(MinimalRouter),
            HttpClient::new(),
            Arc::clone(&wake),
        )
        .unwrap(),
    );

    // 5. Enqueue a real run and let the Orchestrator execute it via Codex ACP inside `bwrap`.
    let run_id = store
        .create_run_with_initial_turn(
            "codex-e2e",
            None,
            RunMode::Readonly,
            "Read README.md and return the verification marker",
            None,
            "Read /workspace/README.md (or README.md in the current directory) and reply with ONLY the exact marker string starting with FENOCROFT-ACP-.",
        )
        .await
        .unwrap();
    println!("Created run {run_id}; starting Orchestrator...");

    let shutdown = CancellationToken::new();
    let orch_handle = tokio::spawn(Arc::clone(&orchestrator).serve(shutdown.clone()));
    orchestrator.notify();

    let final_state = tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let run = store.get_run_summary(&run_id).await.unwrap().unwrap();
            let pending = store.list_pending_approvals(Some(&run_id)).await.unwrap();
            for appr in pending {
                println!(
                    "Auto-approving ACP permission request: tool={} risk={}",
                    appr.tool_name, appr.risk_summary
                );
                store
                    .record_approval_decision(
                        &appr.id,
                        feno_protocol::ApprovalDecisionValue::Approved,
                        "e2e-test",
                        Some("approved by test"),
                    )
                    .await
                    .unwrap();
                orchestrator.notify();
            }
            if matches!(run.state.as_str(), "COMPLETED" | "FAILED" | "CANCELLED") {
                return run.state;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("Codex ACP run should finish within 120s");

    shutdown.cancel();
    let _ = orch_handle.await;

    let steps = store.load_active_steps(&run_id).await.unwrap();
    println!("Run {run_id} finished with state={final_state}, steps={}", steps.len());
    for s in &steps {
        println!("  step #{}: kind={} turn={:?}", s.seq, s.kind, s.turn);
    }

    assert_eq!(
        final_state, "COMPLETED",
        "Codex ACP run should complete cleanly"
    );
    let combined_text: String = steps
        .iter()
        .map(|s| format!("{:?}", s.turn))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        combined_text.contains("FENOCROFT-ACP-42"),
        "expected Codex ACP response to contain workspace marker FENOCROFT-ACP-42; steps:\n{combined_text}"
    );
}
