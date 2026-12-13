+++
title = "Quickstart"
description = "Install FenoCroft, configure a model, and launch your first read-only run."
weight = 10
[taxonomies]
topics = ["getting started"]
+++

## Install and configure

Choose an [installation method](/#install) for Linux x86-64 or ARM64. Use a normal user account for setup and for the daemon:

```sh
feno init
```

Edit `~/.config/feno/fenod.toml`. Point `[providers.local_vllm]` at your inference server and set `models.local_primary.model` to the exact model identifier the server exposes. See [Local models](@/docs/local-models.md). Add any repos you want FenoCroft to maintain under `[[agents.repos]]`.

## Pick a croft and start the daemon

Choose `native` for a Linux `bubblewrap` workspace, `podman` for a rootless OCI image, or `microvm` for a KVM workload with `krun`. A package or static bundle already includes `feno-croft`; for Podman, set `agents.croft.image` to `ghcr.io/fenocroft/feno-croft:latest` or an appropriate local image. Pull or build OCI images as your daemon user.

```sh
feno doctor
feno service install --enable
feno status
```

On a system without `systemd --user`, run `fenod` as your regular user and leave it running while using `feno` in another terminal.

## Start a run

```sh
feno trigger core-maintainer --mode readonly "Summarize the repository layout."
feno runs --agent core-maintainer
feno logs -f <RUN_ID>
```

`feno tui` shows your agents, runs, logs, and approvals in one terminal. Use `feno approvals`, `feno approve <APPROVAL_ID>`, or `feno deny <APPROVAL_ID>` to review a paused action. Read [Croft security](@/docs/croft-security.md) before enabling network access or attaching host tools.

Prefer a graphical interface? Follow [Web and desktop UI](@/docs/user-interface.md) to connect a browser or desktop app, launch runs, and review approvals. See the [Configuration reference](@/docs/configuration.md) for daemon settings.
