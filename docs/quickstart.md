+++
title = "Quickstart"
description = "Install FenoCroft, configure a model, and launch your first read-only run."
weight = 10
[taxonomies]
topics = ["getting started"]
+++

## Start the daemon and finish setup in the UI

Choose an [installation method](/#install) for Linux x86-64 or ARM64. Use a normal user account for setup and for the daemon.

`fenod` automatically bootstraps a minimal `~/.config/feno/fenod.toml` on first launch, so you no longer need to edit TOML files by hand before starting:

- **Desktop app (`feno-desktop`):** launch `feno-desktop`, click **Start local daemon**, and follow the guided **Setup wizard** to verify host sandboxes, connect an AI provider (Ollama, vLLM, Anthropic, OpenAI, or custom), and create your first agent.
- **Browser UI (one command):**

```sh
feno ui
```

`feno ui` starts `fenod.service` if needed, enables the loopback listener (`127.0.0.1:9470`), mints a scoped admin token, and prints a one-click pairing URL (`http://127.0.0.1:9470/#token=...`). Open it in your browser and follow the **Setup wizard** (or **Settings → Providers & models / Agents & repos**). Changes to providers, models, agents, repositories, secrets, and chat RBAC hot-reload live without restarting `fenod`.

- **Headless / CLI setup:**

```sh
feno setup
```

`feno setup` bootstraps configuration if needed, enables and starts `fenod.service`, and runs preflight host checks (`feno setup --web` also prints a browser pairing link). To scaffold a starter `fenod.toml` manually for file-driven configuration, `feno init` and `feno doctor` remain available.

## Croft backends

Choose `native` for a Linux `bubblewrap` workspace (zero container image required), `podman` for a rootless OCI image (`ghcr.io/fenocroft/feno-croft:latest`), or `microvm` for a KVM workload with `krun`. The in-UI **Setup wizard** and **Settings → Overview & doctor** automatically detect and recommend the best available backend on your machine.

On a system without `systemd --user`, run `fenod` as your regular user and leave it running while using the UI or `feno` in another terminal.

## Start a run

Open **Agent console** in the web or desktop UI, or trigger a run from the terminal:

```sh
feno trigger workstation --mode readonly "Summarize the repository layout."
feno runs --agent workstation
feno logs -f <RUN_ID>
```

`feno tui` shows your agents, runs, logs, and approvals in one terminal. Use `feno approvals`, `feno approve <APPROVAL_ID>`, or `feno deny <APPROVAL_ID>` to review a paused action. Read [Croft security](@/docs/croft-security.md) before enabling network access or attaching host tools.

See [Web and desktop UI](@/docs/user-interface.md) for remote SSH/HTTPS connections and daily workflows, and the [Configuration reference](@/docs/configuration.md) for all `fenod.toml` fields.
