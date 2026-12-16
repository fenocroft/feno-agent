+++
title = "Web and desktop UI"
description = "Connect to FenoCroft and work with runs, approvals, skills, routines, plugins, and credentials."
weight = 12
[taxonomies]
topics = ["getting started"]
+++

Use the **browser** to work with one daemon without installing a client. Choose the **desktop app** to connect over a local socket or SSH, switch between daemons, or review all their approvals in one inbox.

Both interfaces need a running `fenod`. If you're setting up your first agent, follow the [Quickstart](@/docs/quickstart.md). See the [Configuration reference](@/docs/configuration.md) for `fenod.toml` settings.

## On this page

- [Install and connect](#install-and-connect)
- [Sign in and roles](#sign-in-and-roles)
- [Desktop connections and multiple daemons](#desktop-connections-and-multiple-daemons)
- [Daily workflows](#daily-workflows)
  - [Approvals](#approvals) and [runs and console](#runs-and-console)
  - [Skills and memory](#skills-and-memory) and [routines and playbooks](#routines-and-playbooks)
  - [Plugins](#plugins) and [settings and credentials](#settings-and-credentials)
- [Troubleshooting](#troubleshooting)

## Install and connect

### Browser on the daemon host

1. Install FenoCroft on a supported Linux host as described in the [Quickstart](@/docs/quickstart.md).
2. Run a single command as your regular user to bootstrap minimal config (if needed), start `fenod.service`, enable loopback TCP (`127.0.0.1:9470`), and mint a scoped browser token:

   ```sh
   feno ui
   ```

   Pass `--role approver`, `--bind 127.0.0.1:9470`, or `--open` as needed. Open the printed pairing URL (`http://127.0.0.1:9470/#token=...`) in your browser and click **Sign in**.
3. On a fresh daemon, the UI prompts you with the **Setup wizard** to run live host diagnostics, test and save an AI model provider (API keys are stored write-only in `secrets.env`), and create your first agent.

If you prefer manual setup, configure `control_tcp_bind = "127.0.0.1:9470"` under `[daemon]` (or toggle it under **Settings → Daemon & network**), mint a token with `feno token create laptop --role approver --expires-in 24h`, restart `fenod`, and open `http://127.0.0.1:9470/`. Even loopback TCP requires authentication.

Tagged Linux agent releases embed the matching UI. A source build without the UI bundle serves a minimal status page instead. To build the full interface with sibling checkouts, use Node 24+, pnpm 10.32.1 and Rust:

```sh
cargo run -p xtask -- export-ui-types --out ../feno-ui/packages/ui/src/api/feno-api-types.ts
(cd ../feno-ui && pnpm install --frozen-lockfile && pnpm --filter @fenocroft/ui build)
FENO_UI_DIST_DIR="$PWD/../feno-ui/packages/ui/dist" cargo build --release -p fenod
```

### Remote browser

Place the daemon behind a trusted HTTPS reverse proxy; preserve `Host`, set `X-Forwarded-Proto: https`, and disable buffering for `/v1/events/stream` so live updates work. Open the HTTPS URL served by that proxy and sign in with a token issued by that daemon. Do not expose unauthenticated HTTP to an untrusted network. The browser exchanges the token for an HttpOnly session cookie; mutations also use same-origin and CSRF protections.

### Desktop app

With the FenoCroft package repository configured, run `sudo apt install feno-desktop` on Debian or Ubuntu, or `sudo dnf install feno-desktop` on Fedora. You can also download an amd64 or arm64 Linux package from [feno-ui releases](https://github.com/fenocroft/feno-ui/releases). For source builds, see [feno-ui](https://github.com/fenocroft/feno-ui).

Launch `feno-desktop`. If `fenod` is installed locally but not yet running, click **Start local daemon** on the welcome screen to bootstrap minimal config, enable `fenod.service`, and connect automatically over `$XDG_RUNTIME_DIR/feno/control.sock`. For a remote daemon, click **Manage connections** to add an SSH or HTTPS profile—you do not need a daemon running on your desktop.

The Flatpak uses the SSH agent and reads the host's `~/.ssh/config` and `~/.ssh/known_hosts`, not arbitrary private keys or SSH Include files. Use a native package if your SSH setup depends on those files.

## Sign in and roles

Tokens have cumulative roles: `viewer` can inspect; `operator` can also launch and steer; `approver` can also decide approval gates; `admin` can also author content, change plugins, write secrets and manage tokens. Choose the least privilege needed. Local socket access is checked against the daemon user's UID; SSH uses the remote user's socket access. HTTPS uses a token.

Browser **Sign out** ends the browser session. If a token expires or is revoked, obtain another from an administrator. Revoke a lost token from a trusted admin connection, for example `feno token revoke <TOKEN_ID>`; `feno token ls` lists token metadata. Treat tokens and pairing URLs as credentials.

## Desktop connections and multiple daemons

Open **Manage connections**, enter a **Label**, choose a **Connection**, fill its fields and select **Connect daemon**:

- **Local socket**: leave **Socket path (optional)** empty for discovery, or enter an absolute socket path.
- **SSH socket**: first connect from a terminal to verify the host key and load your key into the SSH agent. Enter `user@host` as **SSH destination**. If necessary supply **Remote socket path (optional)**, such as `/run/user/1000/feno/control.sock`. An SSH URI such as `ssh://user@host:22?socket=/run/user/1000/feno/control.sock` is also supported. The remote daemon only needs its Unix listener; SSH forwards it.
- **HTTPS**: enter an `https://` address, optionally a **Custom CA path (optional)**, and provide a scoped daemon token in the native prompt. Unlock the OS credential store. Connection metadata lives separately in `~/.config/feno/desktop-profiles.toml`.

The daemon rail selects a connection; **Unified inbox** aggregates approvals across connected daemons. Check the selected daemon before performing a mutation: agents, runs, credentials, and configuration belong to that daemon. In **Manage connections**, use **Reauthenticate** for an HTTPS token change, or **Remove** then **Confirm removal** to remove a profile. **Keep running in system tray** controls the desktop's tray behavior.

Use the workspace navigation or **Find a workspace**. Press **Ctrl+K** (or **Command+K**) to open it, type to filter, and use arrow keys and Enter to select a workspace.

## Daily workflows

### Approvals

1. Open **Approval inbox**, select an item in **Queue**, and verify its daemon and details. Inspect exact tool arguments and any patch or version comparison before deciding.
2. Choose **Approve** or **Deny**; enter a reason and submit where prompted. Approval authorizes the displayed action, so review the actual content rather than only the title. The unified view helps triage multiple daemons, but the decision applies to the item's originating daemon.

With the queue focused, use `j` and `k` to move between entries, `a` to approve, and `d` to deny an approval request.

### Runs and console

To start a read-only investigation, open **Agent console** and under **Launch a session** select an **Agent**, **Readonly Explore**, repository and optional branch/ref. Optionally select installed skills under **Preload skills**, enter a prompt such as “Summarize the repository layout”, and select **Launch run**. Use **Mutating Worktree** only when changes are intended; repository and branch choices are more restricted in that mode. Follow the conversation and any approval request, send a note to steer an active run, or cancel it when needed. **Recent sessions** reopens a run; **Continue from this run** starts a follow-up.

![Agent console with the workstation agent selected in Readonly Explore mode](/assets/docs/console.webp)

Open **Activity** to browse the **Run ledger** and select a run for the inspector. **Timeline** shows steps and live output; **Diff** shows worktree changes when available. Inspect the run before approving changes or sending further instructions.

### Skills and memory

In **Skill Studio**, choose an **Agent workspace**. Under **Catalog**, search or filter by category and tier, review required tools and token estimates, then choose **Install to User** or **Install to Repo**. Repo installation targets the selected agent's primary workspace. Under **Installed & Authoring**, select a skill or enter a slug and choose **New skill**; edit its files, check live validation, save, and test scripts after saving. **Memory Explorer** lets you search memory, inspect history and review entries. Skill installation or authoring does not bypass daemon policy or role checks.

![Skill Studio showing catalog filters and the Install to User and Install to Repo actions](/assets/docs/skills.webp)

### Ask an agent to create a skill, playbook or plugin

Install the relevant authoring skill from **Catalog**, then open **Console** and select it under **Preload skills** for a new session. Try one of these requests:

| Preload | Example request |
| --- | --- |
| `fenocroft-skill-author` | Propose a skill that checks a pull request for missing documentation and returns a checklist. |
| `fenocroft-playbook-author` | Propose a read-only playbook for this agent to summarize documentation changes on Mondays at 09:00 UTC. |
| `fenocroft-plugin-author` | Draft a stdio MCP plugin that converts Unix timestamps to UTC. Include tests and a sample configuration. |

For skill and routine proposals, open **Approvals** to review the files or schedule before activation. If a proposal tool is unavailable, the agent can return a draft instead. A plugin draft is source code: review and test it before you [attach it to an agent](@/docs/mcp-plugins.md). See the [authoring guide](/authoring/) for CLI installation and more examples.

### Routines and playbooks

In **Playbook & Routine Studio**, choose a blueprint in **Blueprint Gallery**, select **Configure & Instantiate**, fill its parameters and agent, then instantiate it. In **Active Routines & Editor**, select a routine to inspect the playbook, schedule, predicates, cursor and recent runs. Use the inspector's preview and dry-run tools to check behavior before saving changes. **Pause**, **Resume**, and **Fire Now** operate on the selected routine's row; a pending approval cannot be fired. File- and TOML-defined routines have different mutability restrictions from runtime-created routines.

![Blueprint gallery with required plugins and a Configure and Instantiate button for each playbook](/assets/docs/routines.webp)

To write your own files, follow [Create skills and playbooks](/authoring/).

### Plugins

Open **Plugins** to inspect **Agent context budgets** and search the **Plugin catalog** by role or tier. Expand **Connection details** to inspect health and discovery. An administrator can choose **Enable for agent**, then **Install & enable for agent** or **Enable for agent** as offered. Check the resulting connection status and required credentials; attaching a host plugin gives an agent access to host-side capabilities subject to policy.

### Settings and credentials

In **Daemon settings**, an administrator can configure the daemon without editing `fenod.toml` by hand:

- **Overview & doctor:** inspect daemon version, platform, and live host diagnostics (`git`, `rg`, `bwrap`, `podman`, `krun`, `feno-croft`, providers, and routines), launch the **Setup wizard**, or restart a systemd-supervised daemon when bind settings change.
- **Providers & models:** add, edit, or test AI providers (Ollama, vLLM, llama.cpp, Anthropic, OpenAI, [ACP coding agents](@/docs/acp-providers.md), or custom endpoints), browse and install adapters from the collapsible **Official ACP Registry**, review ACP security posture badges, discover models automatically, store write-only API keys in `secrets.env`, and manage model profiles. Changes hot-reload live.
- **Agents & repos:** create or edit agents, assign gate/worker/escalation models, configure croft backends and network egress modes, edit system prompts, adjust tool approval globs, and attach Git repositories. Changes hot-reload live.
- **Daemon & network:** toggle the embedded browser UI TCP listener (`127.0.0.1:9470`), configure webhook URLs and routines directory, and manage chat approval RBAC (`approvers`, `steerers`, `viewers`).
- **Secrets vault:** set or rotate write-only secrets for AI providers, repositories, webhooks, and enabled MCP plugins. Values are write-only: do not expect to retrieve them after saving.
- **Access tokens:** in the browser, create a named token with an appropriate role, copy it or scan its pairing QR code, and revoke compromised or unneeded tokens. For an expiry, use the CLI `--expires-in` option. These credentials belong to the selected daemon, not all desktop connections.

## Troubleshooting

- **Minimal status page instead of the UI:** use a release with the embedded bundle or rebuild `fenod` with `FENO_UI_DIST_DIR` as above.
- **Cannot connect:** check that `fenod` is running as the expected user, the socket path or TCP bind is correct, and the proxy reaches the daemon. Run `feno status` and `feno doctor` on the daemon host.
- **Token rejected or action forbidden:** check expiry, revocation, the daemon that issued it, and its role. Use **Reauthenticate** for a desktop HTTPS profile or sign in again in the browser. A role may permit viewing but not the requested action.
- **SSH fails:** verify the host key and login in a terminal, load the key with `ssh-add`, and check the remote socket path and permissions. For Flatpak, check the SSH file restrictions above.
- **HTTPS fails:** verify the URL, certificate trust, optional CA path and unlocked OS credential store. Do not work around certificate errors by sending tokens over insecure HTTP.
- **Stale live updates:** check daemon connectivity and reverse-proxy buffering on `/v1/events/stream`; retry after restoring the connection.
- **Wayland rendering issues:** try `FENO_DESKTOP_SAFE_RENDER=1 feno-desktop`.
