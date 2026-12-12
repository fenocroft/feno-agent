+++
title = "Routine playbooks"
description = "Schedule repeatable work or dispatch it from filtered event batches."
weight = 60
[taxonomies]
topics = ["automation"]
+++

Drop a Markdown playbook into the config directory's `routines/` folder, or configure it under `[[agents.routines]]`. Static playbooks reload when saved. A minimal scheduled example:

```toml
+++
id = "weekday-audit"
agent_id = "core-maintainer"
name = "Weekday audit"
mode = "readonly"
triggers = [{ kind = "cron", expr = "0 9 * * MON-FRI", tz = "America/New_York" }]
+++
Summarize failing tests and link the affected source files.
```

Try it before running it:

```sh
feno routine ls
feno routine inspect weekday-audit
feno routine fire weekday-audit --dry-run
```

## Event sources and concurrency

Routines can run on cron, an interval after completion, a one-shot timestamp, built-in events, or MCP events. JSON dot-path predicates run before model or sandbox work. A partition key and bounded debounce window can collect a burst of related events into one run. Use `queue`, `forbid`, `steer_active`, `cancel_previous`, or read-only `parallel` to control overlap.

Use `policy_override.allow_only` to narrow the parent agent's tools. External payloads stay marked as untrusted, and an inbound event's mode ceiling still applies. Agent-proposed routines require approval; cursors staged by `routines.set_cursor` advance only after a successful run.
