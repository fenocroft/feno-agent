+++
title = "Routine playbooks"
description = "Schedule repeatable work or dispatch it from filtered event batches."
weight = 60
[taxonomies]
topics = ["automation"]
+++

Drop a Markdown playbook into the config directory's `routines/` folder, or configure it under `[[agents.routines]]`. The TOML frontmatter is parsed as a routine spec; the Markdown body becomes its prompt. Static playbooks reload when saved. For example:

```sh
mkdir -p ~/.config/feno/routines
cat > ~/.config/feno/routines/weekday-audit.md <<'EOF'
+++
id = "weekday-audit"
agent_id = "core-maintainer"
name = "Weekday audit"
mode = "readonly"

[[triggers]]
kind = "cron"
expr = "0 9 * * MON-FRI"
tz = "America/New_York"
+++
Summarize failing tests and link the affected source files.
EOF

feno routine ls
feno routine inspect weekday-audit
feno routine fire weekday-audit --dry-run
```

The dry run checks the parsed routine and renders its prompt without starting an agent run. Use `feno routine fire weekday-audit` only when you intend to run it.

Custom Markdown files are direct, editable routine definitions. Curated **blueprints** are parameterized catalog templates: inspect one with `feno routine template-info <slug>`, then use `feno routine install <slug> --agent core-maintainer --set KEY=VALUE` to render a customized Markdown instance into the routines directory. Blueprints are optional scaffolding, not a different runtime format; edit the generated `.md` file like any other custom routine.

## Event sources and concurrency

Routines can run on cron, an interval after completion, a one-shot timestamp, built-in events, or MCP events. JSON dot-path predicates run before model or sandbox work. A partition key and bounded debounce window can collect a burst of related events into one run. Use `queue`, `forbid`, `steer_active`, `cancel_previous`, or read-only `parallel` to control overlap.

Use `policy_override.allow_only` to narrow the parent agent's tools. External payloads stay marked as untrusted, and an inbound event's mode ceiling still applies. Agent-proposed routines require approval; cursors staged by `routines.set_cursor` advance only after a successful run.
