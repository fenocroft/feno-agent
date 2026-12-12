# `WP-13` — Project Website (`fenocroft.dev` / `fenocroft.sh`) & Signed APT/RPM GitHub Pages Repository

This document describes the original WP-13 layout. WP-14 moves website and
package publishing to the [separate Pages repository](https://github.com/fenocroft/fenocroft.github.io).

## 1. Objective & Architectural Context

Build the official static project website, universal installer script, and **GPG-signed APT (`.deb`) and DNF/YUM (`.rpm`) package repositories** for **`github.com/fenocroft/feno-agent`**, hosted entirely on **GitHub Pages** behind the registered **`fenocroft.*`** domain family with zero servers to maintain and zero Git history bloat.

### Canonical Domain Architecture (`fenocroft.*`)
| Domain | Role | Mechanism |
| :--- | :--- | :--- |
| **`https://fenocroft.dev`** | **Canonical Primary Origin** (Docs, `/apt`, `/rpm`, `/install.sh`, `/gpg.key`, `/skills`) | GitHub Pages `CNAME` (`site/static/CNAME` = `fenocroft.dev`). `.dev` is HSTS-preloaded globally, guaranteeing HTTPS on all `apt`/`dnf` transports. |
| **`https://fenocroft.sh`** | **CLI Installer Vanity Shortcut** (`curl -fsSL https://fenocroft.sh \| sh`) | DNS/Registrar/Cloudflare redirect rule: `https://fenocroft.sh/` -> `302/301` to `https://fenocroft.dev/install.sh`, and `https://fenocroft.sh/*` -> `https://fenocroft.dev/$1`. |
| **`https://fenocroft.com`** | **Web Discovery Redirect** | 301 Permanent Redirect -> `https://fenocroft.dev/$1`. |
| **`https://fenocroft.host`** | **Reserved** (Future managed webhook relay / tunnel service) | Redirect root `https://fenocroft.host` -> `https://fenocroft.dev` until needed. |
| **`dev.fenocroft.*`** | **Reverse-DNS Namespace** | Update macOS LaunchAgent ID in `WP-11` from `dev.feno.fenod` to **`dev.fenocroft.fenod`** (`dev.fenocroft.fenod.plist`) and OCI image annotations to `org.opencontainers.image.source="https://github.com/fenocroft/feno-agent"`. |

### Solving the GitHub Pages 1 GB Limit (Rolling-Window Ephemeral Artifact Strategy)
1. **NEVER commit `.deb` or `.rpm` binaries to any Git branch (`main` or `gh-pages`).**
2. **GitHub Releases (`github.com/fenocroft/feno-agent/releases`)** acts as the permanent, unlimited binary archive for every historical version.
3. **Ephemeral Pages Deployment (`actions/upload-pages-artifact` + `actions/deploy-pages`):** Whenever `site/**` changes on `main` OR a new `v*.*.*` release finishes publishing, the `deploy-pages.yml` workflow:
   * Builds the static site via **Zola** (pure single-binary Rust SSG—zero Node/npm dependencies in the repository).
   * Queries the GitHub Releases API for `fenocroft/feno-agent` and downloads `.deb` and `.rpm` assets for the **latest 2 releases only** (`ROLLING_RELEASE_COUNT=2`, ~60–90 MB total, well below GitHub Pages' 1 GB artifact ceiling).
   * Signs RPMs and generates GPG-signed APT (`dists/stable/InRelease`) and RPM (`repodata/repomd.xml.asc`) metadata inside the ephemeral CI workspace, then deploys directly to GitHub Pages.

### Hard Invariants (MUST NOT Be Violated)
1. **Modern Keyring & Repo Security Only:**
   * **Debian/Ubuntu:** Use modern **DEB822** `/etc/apt/sources.list.d/feno.sources` pinned via `Signed-By: /usr/share/keyrings/feno-archive-keyring.gpg`. NEVER instruct users or `install.sh` to run deprecated `apt-key add`.
   * **Fedora 42/43+ (`dnf5`) & RHEL 9/10 (`dnf4`):** Provide `/etc/yum.repos.d/feno.repo` with **both** `gpgcheck=1` (package payload signature) and `repo_gpgcheck=1` (repodata `repomd.xml.asc` signature), installed via `curl -fsSL https://fenocroft.dev/rpm/feno.repo -o /etc/yum.repos.d/feno.repo` so instructions work identically across `dnf5` and `dnf4`.
2. **Strict `install.sh` Hygiene:** `install.sh` MUST pass `shellcheck -s sh` (POSIX `sh`), wrap the entire script inside `main() { ... }; main "$@"` so a truncated `curl | sh` connection can never execute a partial command, verify `SHA256SUMS` on tarball fallbacks, and never execute `podman` as `root`.
3. **Immutable Subkey Signing in CI:** CI uses a dedicated passwordless/passphrase-protected GPG **signing subkey** (`FENO_GPG_PRIVATE_KEY` + `FENO_GPG_PASSPHRASE` GitHub Actions Secrets, keep master cert key offline) and verifies every signature (`gpgv` / `rpm -K`) *before* calling `actions/upload-pages-artifact`.

---

## 2. File Ownership Boundaries

* **Depends On:** `WP-11` (`packaging/nfpm.yaml` & `.github/workflows/release.yml` artifact naming conventions).
* **Files Created / Modified:**
  * `site/config.toml` — Zola configuration (`base_url = "https://fenocroft.dev"`, syntax highlighting, search index, markdown taxonomies).
  * `site/static/CNAME` — Contains `fenocroft.dev`.
  * `site/static/.nojekyll` — Empty marker ensuring GitHub Pages serves all paths untouched.
  * `site/static/install.sh` — POSIX `sh` multi-distro / multi-arch installer (`apt`, `dnf`, `pacman`/AUR hint, `nix`, rootless `.tar.zst` fallback).
  * `site/static/apt/feno.sources` — DEB822 APT repository descriptor.
  * `site/static/rpm/feno.repo` — YUM/DNF repository descriptor (`gpgcheck=1`, `repo_gpgcheck=1`).
  * `site/templates/{base.html,index.html,page.html,section.html}` & `site/static/css/feno.css` — Fast, zero-JS-framework cottage-industrial dark/light UI with interactive OS install tabs (`Fedora / RHEL`, `Debian / Ubuntu`, `Arch / Nix`, `Tarball`, `macOS (Planned)`) and an inline SVG diagram of `fenod` <-> `feno-croft`.
  * `site/content/_index.md` & `site/content/docs/{quickstart,architecture,croft-security,local-models,mcp-plugins,routines,skills-and-memory}.md` — Complete user documentation matching `WP-1` through `WP-12`.
  * `packaging/repo/build-pages-repos.sh` — Reproducible CI script generating signed `/apt` and `/rpm` trees from release assets + public keys (`/gpg.key`, `/feno.gpg`).
  * `.github/workflows/pages.yml` — Triggered on `push` to `main` (`site/**`, `packaging/repo/**`) and `workflow_run` / `release` published events from `release.yml`.
  * *Cross-WP String Update (`WP-11`):* Set `homepage: "https://fenocroft.dev"`, `GITHUB_REPOSITORY` defaults to `fenocroft/feno-agent`, OCI image path to `ghcr.io/fenocroft/feno-croft`, and macOS plist to `packaging/macos/dev.fenocroft.fenod.plist`.

---

## 3. Published URL Map on `https://fenocroft.dev`

```text
https://fenocroft.dev/
├── CNAME                                         # fenocroft.dev
├── index.html                                    # Hero, OS install tabs, architecture overview
├── install.sh                                    # POSIX installer (also target of https://fenocroft.sh)
├── gpg.key                                       # ASCII-armored GPG public key (RPM / human inspection)
├── feno.gpg                                      # Binary dearmored GPG keyring (APT Signed-By)
├── docs/
│   ├── quickstart/index.html
│   ├── architecture/index.html
│   ├── croft-security/index.html
│   ├── local-models/index.html                   # vLLM / llama.cpp / Ollama KV-cache tuning
│   ├── mcp-plugins/index.html                    # Trackers (WP-7), ChatOps (WP-8), Events (WP-9)
│   ├── routines/index.html                       # Playbooks & concurrency (WP-10)
│   └── skills-and-memory/index.html              # SKILL.md & Taint-safe memory (WP-12)
├── apt/
│   ├── feno.sources                              # DEB822 config
│   ├── pool/main/f/feno/
│   │   ├── feno_<ver>_amd64.deb
│   │   └── feno_<ver>_arm64.deb
│   └── dists/stable/
│       ├── Release
│       ├── Release.gpg                           # Detached GPG signature
│       ├── InRelease                             # Clearsigned Release metadata
│       └── main/
│           ├── binary-amd64/{Packages,Packages.gz}
│           └── binary-arm64/{Packages,Packages.gz}
└── rpm/
    ├── feno.repo                                 # DNF4 / DNF5 / YUM repo file
    ├── Packages/
    │   ├── feno-<ver>-1.x86_64.rpm               # Header/payload signed via rpmsign
    │   └── feno-<ver>-1.aarch64.rpm
    └── repodata/
        ├── repomd.xml
        ├── repomd.xml.asc                        # Detached GPG signature (enables repo_gpgcheck=1)
        └── repomd.xml.key
```

---

## 4. Exact Repository Configuration & Signing Specifications

### 4.1 APT DEB822 Descriptor (`site/static/apt/feno.sources`)
```debian
Types: deb
URIs: https://fenocroft.dev/apt
Suites: stable
Components: main
Architectures: amd64 arm64
Signed-By: /usr/share/keyrings/feno-archive-keyring.gpg
```

### 4.2 DNF / YUM Descriptor (`site/static/rpm/feno.repo`)
```ini
[feno]
name=FenoCroft Stable Repository (fenocroft.dev)
baseurl=https://fenocroft.dev/rpm/
enabled=1
gpgcheck=1
repo_gpgcheck=1
gpgkey=https://fenocroft.dev/gpg.key
metadata_expire=300
```

### 4.3 Signed Repo Builder (`packaging/repo/build-pages-repos.sh`)
Given `$PUBLIC_DIR` (`site/public`, generated by `zola build`) and `$ASSETS_DIR` (containing `.deb` and `.rpm` files from the latest 2 GitHub Releases of `fenocroft/feno-agent`):

1. **Export Public Keys:**
   * `gpg --armor --export "$GPG_KEY_ID" > "$PUBLIC_DIR/gpg.key"`
   * `gpg --export "$GPG_KEY_ID" > "$PUBLIC_DIR/feno.gpg"`
2. **Build & Sign APT Repository (`apt-ftparchive`):**
   * Copy `*.deb` into `$PUBLIC_DIR/apt/pool/main/f/feno/`.
   * For `arch` in `amd64` `arm64`:
     * Run `(cd "$PUBLIC_DIR/apt" && apt-ftparchive --arch "$arch" packages pool/main > "dists/stable/main/binary-$arch/Packages")`
     * `gzip -9kf "$PUBLIC_DIR/apt/dists/stable/main/binary-$arch/Packages"`
   * Generate `Release` header (`Origin: Fenocroft`, `Label: FenoCroft`, `Suite: stable`, `Codename: stable`, `Architectures: amd64 arm64`, `Components: main`) + `apt-ftparchive release dists/stable >> dists/stable/Release`.
   * Sign both ways:
     * `gpg --batch --yes --pinentry-mode loopback --passphrase-fd 0 -u "$GPG_KEY_ID" -abs -o dists/stable/Release.gpg dists/stable/Release`
     * `gpg --batch --yes --pinentry-mode loopback --passphrase-fd 0 -u "$GPG_KEY_ID" --clearsign -o dists/stable/InRelease dists/stable/Release`
3. **Sign RPMs & Build RPM Repository (`rpmsign` + `createrepo_c`):**
   * Configure `~/.rpmmacros` (`%_signature gpg`, `%_gpg_name $GPG_KEY_ID`) and run `rpmsign --addsign "$PUBLIC_DIR/rpm/Packages/"*.rpm` (if not already signed during `release.yml`).
   * Run `createrepo_c --database --compress-type=zstd "$PUBLIC_DIR/rpm"`.
   * Sign `repomd.xml`:
     * `gpg --batch --yes --pinentry-mode loopback --passphrase-fd 0 -u "$GPG_KEY_ID" --detach-sign --armor "$PUBLIC_DIR/rpm/repodata/repomd.xml"`
     * `cp "$PUBLIC_DIR/gpg.key" "$PUBLIC_DIR/rpm/repodata/repomd.xml.key"`
4. **Size Budget Guardrail:**
   * Assert `du -sm "$PUBLIC_DIR"` is `< 750` MB before uploading to GitHub Pages; fail loudly if violated so deployments never hit silent CDN errors.

---

## 5. Universal POSIX Installer (`site/static/install.sh`)

Supports `curl -fsSL https://fenocroft.dev/install.sh | sh` (and `curl -fsSL https://fenocroft.sh | sh`) with flags `--method auto|apt|dnf|tarball`, `--prefix ~/.local`, and `--no-sudo`:

1. Detect OS (`uname -s`) and CPU architecture (`x86_64` -> `amd64`/`x86_64`; `aarch64`/`arm64` -> `arm64`/`aarch64`).
   * If `Darwin`: print a clear friendly message explaining macOS support is tracked on `github.com/fenocroft/feno-agent` (with optional `--cli-only` hint once remote client builds publish) and exit `0` cleanly rather than failing mid-script.
2. On Linux (`--method auto`):
   * If `--no-sudo` is NOT set and `/etc/debian_version` exists (`apt-get` available): configure `/usr/share/keyrings/feno-archive-keyring.gpg` + `/etc/apt/sources.list.d/feno.sources` via `sudo`, run `sudo apt-get update && sudo apt-get install -y feno`.
   * Else if `--no-sudo` is NOT set and `dnf` is available: install `/etc/yum.repos.d/feno.repo` via `sudo`, run `sudo dnf install -y feno`.
   * Else (non-root user, immutable distro, SteamOS, Unraid, or `--no-sudo`): query `https://api.github.com/repos/fenocroft/feno-agent/releases/latest`, download `feno-<ver>-<arch>-unknown-linux-musl.tar.zst` + `SHA256SUMS` (+ `.sig` check if `gpg`/key present), verify `sha256sum`, extract `feno` and `fenod` into `~/.local/bin/` and `feno-croft` into `~/.local/libexec/feno/feno-croft`.
3. Print clean unprivileged post-install instructions (never run `feno init` inside `sudo`!):
   ```text
   FenoCroft installed successfully!
   Next steps (run as your regular user, NOT sudo):
     1. feno init
     2. feno doctor
     3. feno service install --enable
   ```

---

## 6. Website Structure & Design Guidelines (`site/`)

* **Generator:** Zola (`v0.19+`), zero client-side tracking scripts, zero external Google Fonts CDN calls (self-host `Inter` / `JetBrains Mono` WOFF2 subsets or system monospace stack for privacy and <50 KB page loads).
* **Landing Page (`site/templates/index.html`):**
  1. **Header:** FenoCroft logo and wordmark, GitHub link (`github.com/fenocroft/feno-agent`), and Docs nav.
  2. **Interactive Install Switcher:** 5 tabs (*Fedora / RHEL*, *Debian / Ubuntu*, *Universal Script (`fenocroft.sh`)*, *NixOS / Arch*, *Rootless Tarball*) with 1-click copy buttons.
  3. **Architecture Split Diagram (Inline SVG):** Clearly shows Host `fenod` (SQLite WAL, Policy Gate, MCP Trackers/ChatOps/Events, Routines, Taint-Safe Memory) talking over Unix/VSOCK RPC & SNI Egress Proxy to unprivileged `feno-croft` (zero secrets, read-only mounts, `pasta` private-IP blackhole).
  4. **Feature Cards:** *BYOM KV-Cache First* (Strix Halo / vLLM / llama.cpp), *4-Tier Croft Egress*, *ChatOps Approvals in Slack/Discord/WhatsApp*, *Playbook Routines & `SKILL.md`*.

---

## 7. Verification & Acceptance Tests (`Done Criteria`)

Coding agents implementing `WP-13` MUST include a containerized repo-verification script (`packaging/repo/test-repo-e2e.sh`) exercised in CI and pass all five checks:

1. **Zola Build & Broken-Link Check (`site_build_and_link_test`):**
   Run `zola --root site build` and `zola --root site check`. Assert `site/public/CNAME` equals `fenocroft.dev`, `site/public/install.sh`, `site/public/apt/feno.sources`, and `site/public/rpm/feno.repo` exist, and internal markdown links have zero 404s.
2. **POSIX `shellcheck` & Tarball Checksum Test (`install_sh_lint_and_tarball_test`):**
   Run `shellcheck -s sh site/static/install.sh` with zero warnings. Test `install.sh --method tarball --prefix /tmp/feno-test` against a local mock release server and assert `/tmp/feno-test/bin/feno`, `/tmp/feno-test/bin/fenod`, and `/tmp/feno-test/libexec/feno/feno-croft` install with `0755` permissions and abort with non-zero exit if `SHA256SUMS` is tampered with.
3. **End-to-End Signed APT Install Test (`apt_repo_gpg_e2e_test`):**
   Generate an ephemeral test GPG key, build dummy `feno_0.1.0_amd64.deb`, run `build-pages-repos.sh`, serve `site/public` over a local HTTPS/HTTP test server into a `debian:12` container configured with `Signed-By: /usr/share/keyrings/feno-archive-keyring.gpg`, and assert `apt-get update && apt-get install -y feno` succeeds cleanly—and **fails** if `InRelease` is modified post-signing.
4. **End-to-End Signed DNF5 (`fedora:43`) & DNF4 (`rockylinux:9`) Test (`rpm_repo_dnf4_dnf5_e2e_test`):**
   Against the same generated `site/public/rpm` directory with `gpgcheck=1` and `repo_gpgcheck=1`, run `dnf install -y feno` inside both `fedora:43` (`dnf5`) and `rockylinux:9` (`dnf4`) containers and assert both verify `repomd.xml.asc` AND package RPM GPG headers without `--nogpgcheck`.
5. **Empty-Release Bootstrap Resilience (`pages_bootstrap_without_releases_test`):**
   Run `build-pages-repos.sh` when `fenocroft/feno-agent` has **0** published GitHub Releases yet (pre-`v0.1.0`). Assert the Zola docs website still builds and deploys cleanly to `https://fenocroft.dev` with valid empty signed `Packages` / `repodata` metadata so the landing page can go live before cutting `v0.1.0`.
