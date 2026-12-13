use axum::{Router, routing::get};
use feno_protocol::{RunMode, routines::parse_routine_playbook_markdown};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Command, Output},
};
use tempfile::TempDir;

const EXAMPLE_FENOD_TOML: &str = include_str!("../../../config/fenod.example.toml");

fn build_tar_zst(entries: &[(&str, &[u8], u32)]) -> Vec<u8> {
    let mut tar = tar::Builder::new(Vec::new());
    for (path, data, mode) in entries {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(*mode);
        header.set_mtime(0);
        header.set_uid(0);
        header.set_gid(0);
        header.set_cksum();
        tar.append_data(&mut header, path, *data).unwrap();
    }
    let raw = tar.into_inner().unwrap();
    zstd::encode_all(raw.as_slice(), 3).unwrap()
}

fn build_traversal_tar_zst() -> Vec<u8> {
    let mut tar = tar::Builder::new(Vec::new());
    let data = b"#!/bin/sh\necho pwned\n";
    let mut header = tar::Header::new_gnu();
    header.set_size(data.len() as u64);
    header.set_mode(0o755);
    // Write raw header bytes directly so tar::Builder doesn't reject `..`.
    let path_bytes = b"../escaped.sh";
    header.as_gnu_mut().unwrap().name[..path_bytes.len()].copy_from_slice(path_bytes);
    header.set_cksum();
    tar.append(&header, &data[..]).unwrap();
    let raw = tar.into_inner().unwrap();
    zstd::encode_all(raw.as_slice(), 3).unwrap()
}

fn build_symlink_tar_zst() -> Vec<u8> {
    let mut tar = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_gnu();
    header.set_entry_type(tar::EntryType::Symlink);
    header.set_size(0);
    header.set_mode(0o777);
    header.set_link_name("/etc/passwd").unwrap();
    tar.append_data(&mut header, "test-skill/references/evil.md", &[][..])
        .unwrap();
    let raw = tar.into_inner().unwrap();
    zstd::encode_all(raw.as_slice(), 3).unwrap()
}

fn run_feno(root: &Path, args: &[&str], extra_env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_feno"));
    cmd.env("HOME", root)
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env("FENO_CONFIG_DIR", root.join("config"))
        .env("FENO_DATA_DIR", root.join("data"))
        .env("FENO_SHARE_DIR", root.join("share"))
        .env("FENO_SOCKET", root.join("missing.sock"))
        .env("FENOD_CONFIG", root.join("config/fenod.toml"))
        .args(args);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

// ============================================================================
// WP-21 Done Criterion #3: SHA-256 & Tar-Slip Defense Test
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn feno_skill_install_security_test() {
    let skill_md = b"---\n\
name: diff-security-audit\n\
version: 0.1.0\n\
category: review\n\
description: Audit git diffs for high-risk sinks and verify exploit paths.\n\
allowed_modes: [\"readonly\"]\n\
required_tools: [\"fs.read_range\"]\n\
recommended_plugins: [\"sentry\"]\n\
---\n\n\
1. Scan diff.\n";
    let helper_sh = b"#!/bin/sh\nset -eu\necho ok\n";

    let valid_zst = build_tar_zst(&[
        ("diff-security-audit/SKILL.md", skill_md, 0o644),
        ("diff-security-audit/scripts/scan.sh", helper_sh, 0o755),
    ]);
    let valid_sha = hex::encode(Sha256::digest(&valid_zst));

    let mut tampered_zst = valid_zst.clone();
    let last = tampered_zst.len() - 1;
    tampered_zst[last] ^= 1;

    let traversal_zst = build_traversal_tar_zst();
    let traversal_sha = hex::encode(Sha256::digest(&traversal_zst));

    let symlink_zst = build_symlink_tar_zst();
    let symlink_sha = hex::encode(Sha256::digest(&symlink_zst));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");

    let index_json = json!({
        "schema_version": 1,
        "generated_at": "2026-12-12T00:00:00Z",
        "skills": [
            {
                "name": "diff-security-audit",
                "tier": "official",
                "version": "0.1.0",
                "category": "review",
                "description": "Audit git diffs for high-risk sinks.",
                "allowed_modes": ["readonly"],
                "required_tools": ["fs.read_range"],
                "recommended_plugins": ["sentry"],
                "stage1_tokens": 12,
                "stage2_tokens": 20,
                "scripts": ["scripts/scan.sh"],
                "references": [],
                "archive_url": format!("{base}/packages/valid.tar.zst"),
                "sha256": valid_sha
            },
            {
                "name": "tampered-skill",
                "tier": "official",
                "version": "0.1.0",
                "category": "review",
                "description": "Tampered skill archive test.",
                "allowed_modes": ["readonly"],
                "required_tools": [],
                "recommended_plugins": [],
                "stage1_tokens": 10,
                "stage2_tokens": 10,
                "scripts": [],
                "references": [],
                "archive_url": format!("{base}/packages/tampered.tar.zst"),
                "sha256": valid_sha
            },
            {
                "name": "traversal-skill",
                "tier": "official",
                "version": "0.1.0",
                "category": "review",
                "description": "Traversal skill archive test.",
                "allowed_modes": ["readonly"],
                "required_tools": [],
                "recommended_plugins": [],
                "stage1_tokens": 10,
                "stage2_tokens": 10,
                "scripts": [],
                "references": [],
                "archive_url": format!("{base}/packages/traversal.tar.zst"),
                "sha256": traversal_sha
            },
            {
                "name": "test-skill",
                "tier": "official",
                "version": "0.1.0",
                "category": "review",
                "description": "Symlink skill archive test.",
                "allowed_modes": ["readonly"],
                "required_tools": [],
                "recommended_plugins": [],
                "stage1_tokens": 10,
                "stage2_tokens": 10,
                "scripts": [],
                "references": [],
                "archive_url": format!("{base}/packages/symlink.tar.zst"),
                "sha256": symlink_sha
            }
        ]
    })
    .to_string();

    let router = Router::new()
        .route("/skills/v1/index.json", get(move || async move { index_json }))
        .route("/packages/valid.tar.zst", get(move || async move { valid_zst }))
        .route("/packages/tampered.tar.zst", get(move || async move { tampered_zst }))
        .route("/packages/traversal.tar.zst", get(move || async move { traversal_zst }))
        .route("/packages/symlink.tar.zst", get(move || async move { symlink_zst }));

    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let tmp = TempDir::new().unwrap();
    let idx_url = format!("{base}/skills/v1/index.json");
    let env = [("FENO_SKILLS_INDEX_URL", idx_url.as_str())];

    // 1. Tampered archive -> CHECKSUM_MISMATCH
    let out = run_feno(tmp.path(), &["skill", "install", "tampered-skill"], &env);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("CHECKSUM_MISMATCH"), "stderr={stderr}");
    assert!(!tmp.path().join("config/skills").exists());

    // 2. Path traversal archive (`../escaped.sh`) -> INVALID_ARCHIVE_ENTRY
    let out = run_feno(tmp.path(), &["skill", "install", "traversal-skill"], &env);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("INVALID_ARCHIVE_ENTRY"), "stderr={stderr}");
    assert!(!tmp.path().join("config/skills").exists());

    // 3. External symlink archive -> INVALID_ARCHIVE_ENTRY
    let out = run_feno(tmp.path(), &["skill", "install", "test-skill"], &env);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("INVALID_ARCHIVE_ENTRY"), "stderr={stderr}");
    assert!(!tmp.path().join("config/skills").exists());

    // 4. Valid archive installs cleanly with 0755 on scripts/*
    let out = run_feno(tmp.path(), &["skill", "install", "diff-security-audit"], &env);
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let script = tmp.path().join("config/skills/diff-security-audit/scripts/scan.sh");
    assert!(script.is_file());
    assert_eq!(fs::metadata(&script).unwrap().permissions().mode() & 0o777, 0o755);

    // 5. `feno skill info` warns about missing recommended plugin `sentry`
    let info_out = run_feno(tmp.path(), &["skill", "info", "diff-security-audit"], &env);
    assert!(info_out.status.success());
    let stdout = String::from_utf8_lossy(&info_out.stdout);
    assert!(stdout.contains("Warning: recommended plugin(s) not installed: sentry"), "stdout={stdout}");

    // 6. `feno skill ls` works completely offline!
    let ls_out = run_feno(tmp.path(), &["skill", "ls"], &[]);
    assert!(ls_out.status.success());
    assert!(String::from_utf8_lossy(&ls_out.stdout).contains("diff-security-audit"));

    server.abort();
}

// ============================================================================
// WP-22 Done Criterion #2: TOML Injection & Escaping Security Test
// ============================================================================

#[test]
fn blueprint_var_toml_injection_defense_test() {
    let tmp = TempDir::new().unwrap();
    let tmpl_path = tmp.path().join("pr-security-review.md.tmpl");
    fs::write(
        &tmpl_path,
        r#"+++
[blueprint]
slug = "pr-security-review"
name = "Automated Read-Only PR Security Review"
version = "0.1.0"
category = "review"
description = "Audit non-draft PR pushes for security regressions."
required_plugins = ["[[ forge_plugin ]]"]
recommended_skills = []
author = "Fenocroft Maintainers"
license = "Apache-2.0 OR MIT"

[blueprint.vars.forge_plugin]
type = "enum"
values = ["github", "forgejo", "gitlab"]
default = "github"
description = "Git forge plugin."

[blueprint.vars.repository]
type = "repo_slug"
required = true
example = "fenocroft/feno-agent"
description = "Target repo."

[blueprint.vars.base_branch]
type = "string"
default = "main"
description = "Base branch."

[blueprint.vars.notify_channel]
type = "channel"
default = ""
description = "Optional channel."

[blueprint.computed.pr_event_name]
from = "forge_plugin"
map = { github = "pull_request.updated", forgejo = "pull_request.updated", gitlab = "merge_request.updated" }

# --- WP-10 Routine Fields ---
id = "[[ instance_id ]]"
name = "PR Security Review ([[ repository ]])"
agent_id = "[[ agent_id ]]"
enabled = [[ enabled ]]
mode = "readonly"

[[triggers]]
kind = "mcp_event"
plugin = "[[ forge_plugin ]]"
event = "[[ pr_event_name ]]"

[filter]
triage = "skip"
predicates = [
  { path = "data.repo", op = "eq", value = "[[ repository ]]" },
  { path = "data.base_branch", op = "eq", value = "[[ base_branch ]]" },
  { path = "data.draft", op = "eq", value = false }
]

[execution]
partition_key = "pr:{{ event.data.pr_number }}"
debounce_ms = 45000
max_batch_wait_ms = 180000
concurrency = "cancel_previous"
max_steps = 14
worktree_ref = "{{ event.data.head_sha }}"

[policy_override]
allow_only = ["fs.read_range", "mcp.[[ forge_plugin ]].get_pr_diff"]
notify_channels = [[ notify_channels_array ]]
+++

Audit PR #{{ event.data.pr_number }} in `[[ repository ]]`.
"#,
    )
    .unwrap();

    let tmpl = tmpl_path.to_str().unwrap();

    // Invalid enum value must be hard-rejected.
    let bad_enum = run_feno(
        tmp.path(),
        &[
            "routine",
            "install",
            tmpl,
            "--agent",
            "core",
            "--set",
            "forge_plugin=evil",
            "--set",
            "repository=fenocroft/feno-agent",
            "--dry-run",
        ],
        &[],
    );
    assert!(!bad_enum.status.success());

    // Invalid repo_slug traversal must be hard-rejected.
    let bad_repo = run_feno(
        tmp.path(),
        &[
            "routine",
            "install",
            tmpl,
            "--agent",
            "core",
            "--set",
            "repository=../../etc/passwd",
            "--dry-run",
        ],
        &[],
    );
    assert!(!bad_repo.status.success());

    // Adversarial string breakout attempt must remain safely escaped & mode must stay readonly.
    let inject = run_feno(
        tmp.path(),
        &[
            "routine",
            "install",
            tmpl,
            "--agent",
            "core",
            "--set",
            "repository=fenocroft/feno-agent",
            "--set",
            "base_branch=main\"\nmode = \"mutating\nfoo=\"",
            "--dry-run",
        ],
        &[],
    );
    assert!(
        inject.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&inject.stderr)
    );
    let rendered = String::from_utf8(inject.stdout).unwrap();
    let spec = parse_routine_playbook_markdown(&rendered).unwrap();
    assert_eq!(spec.mode, RunMode::Readonly);
    assert_eq!(
        spec.filter.predicates[1].value,
        json!("main\"\nmode = \"mutating\nfoo=\"")
    );
}

// ============================================================================
// WP-22 Done Criterion #4: Preflight & `--install-deps` Auto-Install Test
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn routine_install_preflight_and_skill_autoinstall_test() {
    let skill_md = b"---\n\
name: crash-root-cause\n\
version: 0.1.0\n\
category: debugging\n\
description: Correlate production exception frames against recent git commits.\n\
allowed_modes: [\"readonly\", \"mutating\"]\n\
required_tools: [\"shell.exec\"]\n\
---\n\n\
1. Inspect Sentry frames.\n";
    let skill_zst = build_tar_zst(&[("crash-root-cause/SKILL.md", skill_md, 0o644)]);
    let skill_sha = hex::encode(Sha256::digest(&skill_zst));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");

    let skills_index = json!({
        "schema_version": 1,
        "generated_at": "2026-12-12T00:00:00Z",
        "skills": [{
            "name": "crash-root-cause",
            "tier": "official",
            "version": "0.1.0",
            "category": "debugging",
            "description": "Correlate production exception frames against recent git commits.",
            "allowed_modes": ["readonly", "mutating"],
            "required_tools": ["shell.exec"],
            "recommended_plugins": ["sentry"],
            "stage1_tokens": 12,
            "stage2_tokens": 20,
            "scripts": [],
            "references": [],
            "archive_url": format!("{base}/skills/v1/packages/crash-root-cause-0.1.0.tar.zst"),
            "sha256": skill_sha
        }]
    })
    .to_string();

    let router = Router::new()
        .route("/skills/v1/index.json", get(move || async move { skills_index }))
        .route(
            "/skills/v1/packages/crash-root-cause-0.1.0.tar.zst",
            get(move || async move { skill_zst }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let tmp = TempDir::new().unwrap();
    let cfg_dir = tmp.path().join("config");
    fs::create_dir_all(&cfg_dir).unwrap();
    let cfg_path = cfg_dir.join("fenod.toml");
    // Use example config (which has `core-maintainer` agent, no `sentry` plugin).
    fs::write(&cfg_path, EXAMPLE_FENOD_TOML).unwrap();

    let bp_dir = tmp.path().join("share/playbooks/sentry-regression-watch");
    fs::create_dir_all(&bp_dir).unwrap();
    fs::write(
        bp_dir.join("playbook.md.tmpl"),
        r#"+++
[blueprint]
slug = "sentry-regression-watch"
name = "Sentry Regression Watch"
version = "0.1.0"
category = "triage"
description = "Correlate Sentry regressions against recent commits."
required_plugins = ["sentry"]
recommended_skills = ["crash-root-cause"]
author = "Fenocroft Maintainers"
license = "Apache-2.0 OR MIT"

[blueprint.vars.sentry_project]
type = "identifier"
required = true
example = "fenocroft-api"
description = "Sentry project slug."

[blueprint.vars.notify_channel]
type = "channel"
required = true
example = "slack:C06INCIDENTS"
description = "Notification channel."

# --- WP-10 Routine Fields ---
id = "[[ instance_id ]]"
name = "Sentry Watch ([[ sentry_project ]])"
agent_id = "[[ agent_id ]]"
enabled = [[ enabled ]]
mode = "readonly"

[[triggers]]
kind = "mcp_event"
plugin = "sentry"
event = "issue.regression"

[execution]
partition_key = "sentry:{{ event.data.issue_id }}"
debounce_ms = 30000
max_batch_wait_ms = 180000
concurrency = "forbid"
max_steps = 12
preload_skills = ["crash-root-cause"]

[policy_override]
notify_channels = [[ notify_channels_array ]]
+++

Correlate Sentry regression in `[[ sentry_project ]]`.
"#,
    )
    .unwrap();

    let skills_url = format!("{base}/skills/v1/index.json");
    let env = [("FENO_SKILLS_INDEX_URL", skills_url.as_str())];

    // 1. Missing `[mcp_plugins.sentry]` -> exits non-zero with `feno plugin install sentry` hint!
    let missing_plugin = run_feno(
        tmp.path(),
        &[
            "routine",
            "install",
            "sentry-regression-watch",
            "--agent",
            "core-maintainer",
            "--set",
            "sentry_project=api",
            "--set",
            "notify_channel=slack:C06INCIDENTS",
        ],
        &env,
    );
    assert!(!missing_plugin.status.success());
    let stderr = String::from_utf8_lossy(&missing_plugin.stderr);
    assert!(
        stderr.contains("feno plugin install sentry"),
        "expected exact plugin remediation hint; stderr={stderr}"
    );

    // 2. Add `[mcp_plugins.sentry]` + attach to `core-maintainer`, then run with `--install-deps`.
    let with_sentry = format!(
        "{EXAMPLE_FENOD_TOML}\n\
[mcp_plugins.sentry]\n\
transport = \"stdio\"\n\
command = \"/usr/bin/feno-mcp-sentry\"\n\
args = []\n\
\n\
[[agents.mcp]]\n\
plugin = \"sentry\"\n"
    );
    fs::write(&cfg_path, with_sentry).unwrap();

    let ok = run_feno(
        tmp.path(),
        &[
            "routine",
            "install",
            "sentry-regression-watch",
            "--agent",
            "core-maintainer",
            "--set",
            "sentry_project=api",
            "--set",
            "notify_channel=slack:C06INCIDENTS",
            "--install-deps",
        ],
        &env,
    );
    assert!(
        ok.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&ok.stderr)
    );
    assert!(
        tmp.path()
            .join("config/skills/crash-root-cause/SKILL.md")
            .is_file(),
        "crash-root-cause skill must be auto-installed via --install-deps"
    );
    let routine_file = tmp.path().join("config/routines/sentry-regression-watch.md");
    assert!(routine_file.is_file());
    let raw = fs::read_to_string(&routine_file).unwrap();
    assert!(raw.contains("# feno-blueprint: sentry-regression-watch@0.1.0"));
    let spec = parse_routine_playbook_markdown(&raw).unwrap();
    assert_eq!(spec.execution.preload_skills, vec!["crash-root-cause"]);

    server.abort();
}

// ============================================================================
// WP-22 Done Criterion #5: SHA-256 & Tar-Slip Rejection for Playbooks
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn playbook_archive_integrity_test() {
    let dummy_pb = build_tar_zst(&[("bad-pb/playbook.md.tmpl", b"+++\n+++\n", 0o644)]);
    let valid_sha = hex::encode(Sha256::digest(&dummy_pb));
    let mut corrupted = dummy_pb.clone();
    let end = corrupted.len() - 1;
    corrupted[end] ^= 1;

    let traversal = build_traversal_tar_zst();
    let traversal_sha = hex::encode(Sha256::digest(&traversal));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");

    let index = json!({
        "schema_version": 1,
        "generated_at": "2026-12-12T00:00:00Z",
        "playbooks": [
            {
                "slug": "corrupted-pb",
                "name": "Corrupted",
                "tier": "official",
                "version": "0.1.0",
                "category": "ops",
                "description": "Corrupted test.",
                "mode": "readonly",
                "triggers_summary": [],
                "concurrency": "forbid",
                "debounce_ms": 0,
                "required_plugins": [],
                "recommended_skills": [],
                "vars": {},
                "archive_url": format!("{base}/playbooks/v1/packages/corrupted.tar.zst"),
                "sha256": valid_sha
            },
            {
                "slug": "traversal-pb",
                "name": "Traversal",
                "tier": "official",
                "version": "0.1.0",
                "category": "ops",
                "description": "Traversal test.",
                "mode": "readonly",
                "triggers_summary": [],
                "concurrency": "forbid",
                "debounce_ms": 0,
                "required_plugins": [],
                "recommended_skills": [],
                "vars": {},
                "archive_url": format!("{base}/playbooks/v1/packages/traversal.tar.zst"),
                "sha256": traversal_sha
            }
        ]
    })
    .to_string();

    let router = Router::new()
        .route("/playbooks/v1/index.json", get(move || async move { index }))
        .route(
            "/playbooks/v1/packages/corrupted.tar.zst",
            get(move || async move { corrupted }),
        )
        .route(
            "/playbooks/v1/packages/traversal.tar.zst",
            get(move || async move { traversal }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let tmp = TempDir::new().unwrap();
    let idx_url = format!("{base}/playbooks/v1/index.json");
    let env = [("FENO_PLAYBOOKS_INDEX_URL", idx_url.as_str())];

    let out1 = run_feno(
        tmp.path(),
        &["routine", "install", "corrupted-pb", "--agent", "core"],
        &env,
    );
    assert!(!out1.status.success());
    let stderr1 = String::from_utf8_lossy(&out1.stderr);
    assert!(stderr1.contains("CHECKSUM_MISMATCH"), "stderr1={stderr1}");
    assert!(!tmp.path().join("config/routines").exists());

    let out2 = run_feno(
        tmp.path(),
        &["routine", "install", "traversal-pb", "--agent", "core"],
        &env,
    );
    assert!(!out2.status.success());
    let stderr2 = String::from_utf8_lossy(&out2.stderr);
    assert!(
        stderr2.contains("INVALID_ARCHIVE_ENTRY"),
        "stderr2={stderr2}"
    );
    assert!(!tmp.path().join("config/routines").exists());

    server.abort();
}
