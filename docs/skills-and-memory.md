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

Use `feno skill install ./build-check`, `feno skill ls --agent core-maintainer`, and `feno skill inspect build-check`. Agents load full instructions with `skills.activate`; only the manifest catalog enters the static prefix. Installed scripts execute in the croft from read-only mounts on Linux. Repo skills use the existing workspace sandbox and are untrusted. Set `allow_repo_skills = false` to disable them. `skills.propose` stages a candidate and asks an operator to review its diff before installing it.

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
