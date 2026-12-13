+++
title = "Skills and memory"
description = "Load skill instructions on demand and curate persistent facts safely."
weight = 70
[taxonomies]
topics = ["automation", "security"]
+++

## Skills

Keep a `SKILL.md` manifest in each skill directory. System packs are shared, user packs live under your config directory's `skills/`, and repo packs live under `.feno/skills/`. User packs override system packs; repo packs cannot shadow either.

```markdown
---
name: build-check
description: Verify the build and summarize test results.
allowed_modes: ["readonly", "mutating"]
required_tools: ["shell.exec"]
---
Run the bundled check script in the croft and summarize the output.
```

### Author and verify a skill

Create a directory containing `SKILL.md`; optional `scripts/` and `references/` directories travel with it. The manifest description is the short catalog entry, and the Markdown body gives instructions loaded when the skill is activated.

```sh
mkdir -p build-check/scripts
cat > build-check/SKILL.md <<'EOF'
---
name: build-check
description: Verify the Rust workspace and summarize test results.
allowed_modes: ["readonly", "mutating"]
required_tools: ["shell.exec"]
---
Run `scripts/check.sh` in the croft and summarize the test results.
EOF
cat > build-check/scripts/check.sh <<'EOF'
#!/bin/sh
set -eu
cargo test --workspace
EOF
chmod +x build-check/scripts/check.sh
feno skill install ./build-check
feno skill ls --agent core-maintainer
feno skill inspect build-check
```

Local install copies the pack and never runs its scripts. Catalog installs remain available through `feno skill search` and `feno skill install <catalog-slug>`, preserving catalog signature/hash verification. Shared installation skills are read-only to these user/repo management commands; `feno skill update` only updates catalog-managed user or repo skills. FenoCroft does not install host OS packages for a skill: scripts run in the configured croft, so use tools present there or provide them in a custom OCI image. Agents load full instructions with `skills.activate`; only the manifest catalog enters the static prefix. Installed scripts execute in the croft from read-only mounts on Linux. Repo skills use the existing workspace sandbox and are untrusted. Set `allow_repo_skills = false` to disable them. `skills.propose` stages a candidate and asks an operator to review its diff before installing it.

## Three kinds of memory

1. **Core facts:** Trusted, pinned facts are snapshotted into the prefix at run start. Changes take effect on future runs.
2. **Archival facts:** `memory.search` finds active, trusted facts across available scopes. Replacements preserve a version history.
3. **Episodes:** `memory.search_episodes` recalls past compaction checkpoints and completed-run outcomes.

Writes from untrusted runs go to quarantine without superseding trusted facts. Review these entries from the CLI:

```sh
feno memory ls --quarantined
feno memory approve <ID>
feno memory pin <ID>
feno memory history agent:core-maintainer build-command
```

`feno memory reject <ID>` discards a proposed fact from review, and `unpin` removes a trusted fact from future core prompts while leaving it searchable. Databases upgraded from the legacy notes table preserve those notes in quarantine for review.
