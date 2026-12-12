# `WP-11` — Packaging, Release Distribution & macOS Readiness (`feno` / `fenod` / `feno-croft`)

## 1. Objective & Architectural Context

Build a unified, reproducible packaging and distribution pipeline for FenoCroft across Linux (**`.rpm`**, **`.deb`**, **Arch `.pkg.tar.zst`**, **static `.tar.zst`**, **Fedora COPR**, **AUR**, and **Nix Flake / Home Manager**), while embedding clean cross-platform abstractions (`PlatformPaths`, `notify` file watching, and cross-ABI guest binary bundling) so future **macOS (`aarch64-apple-darwin`)** support via Homebrew and `launchd` requires zero architectural refactoring.

### The Core Packaging Twist: Host-Injected Static `feno-croft`
Unlike single-binary Rust tools, FenoCroft ships two **host** binaries (`feno` CLI and `fenod` daemon) alongside one **in-sandbox Linux guest** binary (`feno-croft`).
1. `feno-croft` MUST always be compiled as a **100% static `*-unknown-linux-musl` binary** and installed on the host at `/usr/libexec/feno/feno-croft` (or `<brew_prefix>/libexec/feno-croft` on macOS later).
2. When `fenod` launches any Podman container (`localhost/feno-croft:latest`, `rust:1.94`, `fedora:43`, etc.), it bind-mounts the host's `/usr/libexec/feno/feno-croft` read-only to `/run/feno/bin/feno-croft:ro` and invokes it directly.
3. **Payoff:** System `.rpm`/`.deb` upgrades (`dnf upgrade feno` / `apt upgrade feno`) immediately upgrade `feno-croft` across every sandbox with **zero `podman pull` calls inside root `%post`/`postinst` scripts**, full offline/air-gapped compatibility, and guaranteed MCP wire-version lockstep between `fenod` and `feno-croft`.

### Hard Invariants (MUST NOT Be Violated)
1. **Zero Container/Network Operations in Root Package Scripts:** `.rpm` `%post` and `.deb` `postinst` scripts run as `root`, whereas `fenod` and rootless Podman run under unprivileged user accounts. Package scripts MUST NEVER run `podman pull`, `podman build`, or touch `/root/.config` / `/home/*`. Only run `systemctl --global daemon-reload >/dev/null 2>&1 || true`.
2. **glibc Floor Pinning (`2.34`) & Zero OpenSSL `.so` Dependencies:** Host Linux `.rpm`/`.deb` binaries (`feno`, `fenod`) MUST link solely against `rustls` and bundled SQLite (`sqlx` bundled sqlite) and compile against `glibc 2.34` via `cargo-zigbuild` so a single `.deb` or `.rpm` runs across RHEL/Alma/Rocky 9+, Debian 12+, Ubuntu 22.04/24.04/26.04+, and Fedora 42/43+.
3. **Soft Runtime Dependencies (`Recommends`, Not Hard `Depends`):** Container/VM engines (`podman`, `passt`, `uidmap`, `git`, `ripgrep`) MUST be declared under `Recommends:` (with `crun-krun` / `cloud-hypervisor` under `Suggests:`), never hard `Requires:`/`Depends:`. This allows installing `feno` alone on a thin client laptop to steer a remote homelab `fenod` over Tailscale without pulling in container engines.
4. **macOS-Safe Host Abstractions Today:**
   * File watching across `fenod` (`routines/loader.rs` and `ingress/schedulers.rs`) MUST use the cross-platform `notify` crate (`inotify` on Linux, `FSEvents` on macOS)—never raw `libc::inotify_*` syscalls.
   * All filesystem, runtime socket, and `libexec` lookups MUST go through `feno_protocol::paths::PlatformPaths` (no hardcoded `/run/user/1000` or `/usr/libexec` literals scattered across crates).
   * Linux-only sandbox mechanics (`AF_VSOCK`, `pasta` netns helpers, Unix `process_group`) MUST be cleanly gated behind `#[cfg(target_os = "linux")]` with trait boundaries so `cargo check -p feno-protocol -p feno --target aarch64-apple-darwin` succeeds in CI today.

---

## 2. File Ownership Boundaries

* **Depends On:** `WP-1` (`feno-protocol`), `WP-2` (`feno-croft`), `WP-4` (`croft/podman.rs`), `WP-6` (`feno` CLI).
* **Files Created / Modified:**
  * `crates/feno-protocol/src/paths.rs` — `PlatformPaths` resolver (XDG on Linux, `~/Library` & `$TMPDIR` fallbacks on macOS, `FENO_*` env overrides, `feno-croft` `libexec` locator).
  * `crates/fenod/src/croft/podman.rs` — Bind-mounts resolved `guest_binary_path` (`:ro` -> `/run/feno/bin/feno-croft`) as container entrypoint when present on host.
  * `crates/feno/src/cli.rs` & `crates/feno/src/commands/{init.rs,doctor.rs,service.rs}` — Extracts clap `CommandFactory` into `cli.rs` for manpage/completion generation; adds `feno init`, `feno doctor`, and `feno service install|status`.
  * `xtask/Cargo.toml` & `xtask/src/main.rs` — Workspace build helper (`cargo run -p xtask -- dist-assets`) generating shell completions (`bash`, `zsh`, `fish`), `man1` pages (`feno.1`, `fenod.1`) via `clap_complete` & `clap_mangen`, and staging FHS release trees.
  * `packaging/nfpm.yaml` — Unified declarative spec generating `.deb`, `.rpm`, and Arch `.pkg.tar.zst`.
  * `packaging/scripts/postinstall.sh` & `packaging/scripts/preremove.sh` — Safe `systemctl --global daemon-reload` hooks + first-install onboarding banner.
  * `packaging/fedora/feno.spec` — Native source RPM spec for Fedora COPR builds.
  * `packaging/aur/PKGBUILD.bin` — Template for automated `feno-bin` AUR updates.
  * `packaging/homebrew/feno.rb.tmpl` — Pre-wired Homebrew Tap formula template (ready to activate once macOS sandbox backend lands, or usable on Linuxbrew immediately).
  * `packaging/macos/dev.feno.fenod.plist` — Reference `launchd` LaunchAgent plist embedded in `feno service install`.
  * `flake.nix` — NixOS package + `homeManagerModules.feno` declarative user service module.
  * `.github/workflows/release.yml` — Multi-arch (`x86_64`, `aarch64`) build, package, OCI base image (`ghcr.io/<org>/feno-croft`), checksum, and release pipeline.

---

## 3. Cross-Platform Path & Onboarding Design

### 3.1 `PlatformPaths` Resolver (`crates/feno-protocol/src/paths.rs`)

All path resolution follows strict precedence (`Explicit TOML config` -> `FENO_* Env Var` -> `OS Convention`):

| Resource | Env Override | Linux Default | Future macOS Default (`cfg(target_os = "macos")`) |
| :--- | :--- | :--- | :--- |
| **Config Dir** | `FENO_CONFIG_DIR` | `$XDG_CONFIG_HOME/feno` (`~/.config/feno`) | `~/Library/Application Support/feno` *(or `~/.config/feno` if exists)* |
| **Data Dir** | `FENO_DATA_DIR` | `$XDG_DATA_HOME/feno` (`~/.local/share/feno`) | `~/Library/Application Support/feno/data` |
| **Socket Dir** | `FENO_SOCKET_DIR` | `$XDG_RUNTIME_DIR/feno` (fallback `/tmp/feno-$UID`, `0700`) | `$TMPDIR/feno-$UID` (enforced `0700` & `<104` byte `SUN_LEN` check!) |
| **`feno-croft` Guest** | `FENO_CROFT_BIN` | 1. `<exe_dir>/../libexec/feno/feno-croft`<br>2. `/usr/libexec/feno/feno-croft`<br>3. `<exe_dir>/feno-croft` | 1. `<exe_dir>/../libexec/feno/feno-croft-linux-<arch>`<br>2. `/opt/homebrew/libexec/feno/feno-croft-linux-aarch64` |
| **Share Assets** | `FENO_SHARE_DIR` | `<exe_dir>/../share/feno` -> `/usr/share/feno` | `<exe_dir>/../share/feno` -> `/opt/homebrew/share/feno` |

*(Critical macOS/BSD Unix Socket Note: `sockaddr_un.sun_path` is capped at **104 bytes** on macOS vs 108 on Linux, and macOS `$TMPDIR` paths like `/var/folders/zz/.../T/` are ~50 chars long. `PlatformPaths::validate_socket_path()` MUST assert `path.as_os_str().len() < 100` and fall back to `/tmp/feno-$UID` (`0700`, UID-owned check) if `$TMPDIR` would overflow `SUN_LEN`.)*

### 3.2 First-Run CLI UX (`feno init`, `feno doctor`, `feno service`)

Because system packages install to `/usr` as `root` without touching user home directories, `feno` provides three zero-friction user commands:

1. **`feno init`:**
   * Creates `~/.config/feno/routines/`, `~/.config/feno/prompts/`, and `~/.local/share/feno/{mirrors,worktrees}` (`0700`).
   * Copies `/usr/share/feno/fenod.example.toml` (or compiled-in `include_str!` fallback for `cargo install` users) to `~/.config/feno/fenod.toml` if absent (`0600`).
   * Prints next steps (`$EDITOR ~/.config/feno/fenod.toml`, `feno doctor`, `feno service install`).
2. **`feno doctor`:**
   Runs pre-flight environment diagnostics and prints pass/warn/fail checks with remediation commands:
   * `[OK]` Config syntax valid (`~/.config/feno/fenod.toml`)
   * `[OK]` Static `feno-croft` guest payload found (`/usr/libexec/feno/feno-croft`, version matches `fenod`)
   * `[OK]` Rootless Podman operational (`podman info --format json`, subuid/subgid configured)
   * `[OK]` `pasta` (`passt`) binary found on `$PATH` (required if any agent uses `network_mode = "public_only"`)
   * `[OK]` Base sandbox image `localhost/feno-croft:latest` or `ghcr.io/<org>/feno-croft:<ver>` present (offers `feno croft pull` or local `podman build -f /usr/share/feno/Containerfile.croft` if missing)
   * `[WARN]` Headless server check: if `$SSH_CONNECTION` is set and `loginctl show-user $USER -p Linger` is `Linger=no`, suggests `sudo loginctl enable-linger $USER` so `fenod` survives SSH logout.
3. **`feno service install [--enable]`:**
   * **Linux:** Checks if `/usr/lib/systemd/user/fenod.service` exists; if installed via tarball/`cargo install`, writes `~/.config/systemd/user/fenod.service` pointing `ExecStart` to `current_exe()`'s sibling `fenod`. Runs `systemctl --user daemon-reload && systemctl --user enable --now fenod.service`.
   * **macOS (`cfg(target_os = "macos")` stubbed & ready):** Writes `~/Library/LaunchAgents/dev.feno.fenod.plist` and prints/executes `launchctl bootstrap gui/$UID ~/Library/LaunchAgents/dev.feno.fenod.plist`.

---

## 4. Linux Package Filesystem Layout & Metadata

### 4.1 Canonical FHS Staging Tree (`target/dist/<arch>/rootfs/`)
`cargo run -p xtask -- stage-rootfs --target <triple> --croft-bin <musl_bin>` assembles:

```text
usr/
├── bin/
│   ├── feno                                          # 0755 (gnu.2.34)
│   └── fenod                                         # 0755 (gnu.2.34)
├── lib/
│   └── systemd/
│       └── user/
│           └── fenod.service                         # 0644
├── libexec/
│   └── feno/
│       └── feno-croft                                # 0755 (static musl!)
└── share/
    ├── bash-completion/completions/feno              # 0644
    ├── fish/vendor_completions.d/feno.fish           # 0644
    ├── zsh/site-functions/_feno                      # 0644
    ├── man/man1/
    │   ├── feno.1.gz                                 # 0644
    │   └── fenod.1.gz                                # 0644
    ├── doc/feno/
    │   └── LICENSE                                   # 0644
    └── feno/
        ├── fenod.example.toml                        # 0644
        └── Containerfile.croft                       # 0644
```

### 4.2 Declarative `nFPM` Config (`packaging/nfpm.yaml`)

```yaml
name: "feno"
arch: "${NFPM_ARCH}" # amd64 | arm64
platform: "linux"
version: "${FENO_VERSION}"
release: "1"
section: "devel"
priority: "optional"
maintainer: "FenoCroft contributors <fenocroft@users.noreply.github.com>"
description: |
  Self-hosted always-on coding and automation agent daemon with isolated rootless sandboxes.
homepage: "https://github.com/${GITHUB_REPOSITORY}"
license: "Apache-2.0"

depends:
  - ca-certificates

recommends:
  - podman
  - passt
  - git
  - ripgrep

suggests:
  - uidmap

 rpm:
  group: "Development/Tools"
  compression: "zstd"

deb:
  compression: "zstd"

contents:
  - src: "./target/dist/${RUST_TARGET}/rootfs/usr/bin/feno"
    dst: "/usr/bin/feno"
    file_info: { mode: 0755 }
  - src: "./target/dist/${RUST_TARGET}/rootfs/usr/bin/fenod"
    dst: "/usr/bin/fenod"
    file_info: { mode: 0755 }
  - src: "./target/dist/${RUST_TARGET}/rootfs/usr/libexec/feno/feno-croft"
    dst: "/usr/libexec/feno/feno-croft"
    file_info: { mode: 0755 }
  - src: "./target/dist/${RUST_TARGET}/rootfs/usr/lib/systemd/user/fenod.service"
    dst: "/usr/lib/systemd/user/fenod.service"
    file_info: { mode: 0644 }
  - src: "./target/dist/${RUST_TARGET}/rootfs/usr/share/"
    dst: "/usr/share/"

scripts:
  postinstall: "./packaging/scripts/postinstall.sh"
  preremove: "./packaging/scripts/preremove.sh"
```

### 4.3 Package Maintainer Scripts (`packaging/scripts/`)
* **`postinstall.sh`:**
  ```sh
  #!/bin/sh
  set -e
  if command -v systemctl >/dev/null 2>&1; then
      systemctl --global daemon-reload >/dev/null 2>&1 || true
  fi
  if [ "$1" = "configure" ] || [ "$1" = "1" ]; then
      echo "feno installed. Get started as your regular user with:"
      echo "  feno init && feno doctor && systemctl --user enable --now fenod"
  fi
  ```
* **`preremove.sh`:** Reloads global user daemon units on final uninstall without killing active user processes mid-upgrade (`systemctl --user try-restart fenod` is left under user control or `Unattended-Upgrade` opt-in).

### 4.4 NixOS & Home Manager Flake (`flake.nix`)
Expose:
* `packages.{x86_64-linux,aarch64-linux}.default`: Builds `feno` + `fenod` (host) and `pkgsStatic.feno-croft` (`musl`), installing `feno-croft` to `$out/libexec/feno/feno-croft` and wrapping `fenod` with optional `PATH` fallbacks for `podman`, `passt`, `git`, and `ripgrep`.
* `homeManagerModules.feno`: Typed Nix options (`services.feno.enable`, `services.feno.settings` serialized via `pkgs.formats.toml` to `xdg.configFile."feno/fenod.toml"`, and `systemd.user.services.fenod`).

### 4.5 Homebrew Formula Template (`packaging/homebrew/feno.rb.tmpl`)
Prepared for Linuxbrew immediately and macOS Apple Silicon (`on_macos` / `on_arm`) once the macOS VM transport lands:
* Installs `feno` and `fenod` into `bin`.
* On macOS (`on_macos`), downloads the matching release's `feno-croft-linux-{arm64|amd64}` static binary resource and installs it to `libexec/"feno/feno-croft-linux-#{arch}"`!
* Declares Homebrew `service do run [opt_bin/"fenod"]; keep_alive true; log_path var/"log/fenod.log" end` so `brew services start feno` manages `launchd` natively.

---

## 5. GitHub Actions Release Pipeline (`.github/workflows/release.yml`)

Triggered on `v*.*.*` git tags (and `workflow_dispatch` dry-runs):

1. **`macos-compile-gate` Job (`ubuntu-latest` or `macos-15`):**
   Runs `cargo check -p feno-protocol -p feno --target aarch64-apple-darwin` on every PR and tag so Linux-specific syscalls never accidentally leak outside `#[cfg(target_os = "linux")]`.
2. **`build-matrix` Job (`x86_64` & `aarch64`):**
   * Installs Rust `1.94`, Zig, `cargo-zigbuild`, and `nfpm`.
   * Builds static guest: `cargo zigbuild --release -p feno-croft --target {x86_64,aarch64}-unknown-linux-musl`.
   * Builds host tools: `cargo zigbuild --release -p feno -p fenod --target {x86_64,aarch64}-unknown-linux-gnu.2.34`.
   * Builds pure-static portable tarball bundle (`feno-{ver}-{arch}-unknown-linux-musl.tar.zst`) + `cargo-binstall` metadata in `Cargo.toml` (`[package.metadata.binstall]`).
   * Runs `cargo run -p xtask -- stage-rootfs ...` and `nfpm package -f packaging/nfpm.yaml -p deb`, `-p rpm`, and `-p archlinux`.
3. **`oci-croft-image` Job:**
   Builds multi-arch (`linux/amd64`, `linux/arm64`) `Containerfile.croft` (containing `feno-croft`, `git`, `ripgrep`, `ca-certificates`, non-root user `1000:1000`) and pushes `ghcr.io/<org>/feno-croft:{version,latest}`.
4. **`publish-release` Job:**
   Generates `SHA256SUMS` (and Cosign / GPG signatures), uploads `.deb`, `.rpm`, `.pkg.tar.zst`, `.tar.zst`, and standalone `feno-croft-linux-{amd64,arm64}` binaries to GitHub Releases.

---

## 6. Verification & Acceptance Tests (`Done Criteria`)

Coding agents implementing `WP-11` MUST verify all six acceptance checks:

1. **`xtask` Asset & FHS Staging Test (`xtask_dist_assets_test`):**
   Run `cargo run -p xtask -- dist-assets` and assert non-empty `feno.1`, `fenod.1`, `feno.bash`, `_feno`, and `feno.fish` files generate cleanly from `feno::cli::command()`.
2. **Static `musl` & `glibc 2.34` ABI Verification (`binary_abi_audit`):**
   * Run `file` / `ldd` (or `readelf -d`) on `feno-croft` (`*-linux-musl`) and assert `statically linked` with zero dynamic `.so` entries.
   * Run `objdump -T` / `readelf --version-info` on `fenod` (`*-linux-gnu.2.34`) and assert no symbol requires `GLIBC_2.35` or newer and `libssl.so` is absent.
3. **Host-Injected `feno-croft` Bind-Mount Test (`podman_host_injected_croft_test`):**
   Launch a stock `alpine:latest` container (which does **not** have `feno-croft` pre-installed inside the image) via `PodmanCroftManager` with `guest_binary_path` pointing to the compiled static `feno-croft`. Assert `fenod` bind-mounts `/run/feno/bin/feno-croft:ro`, connects over `rpc.sock`, and succeeds on `ping` and `tools/list`.
4. **Containerized `.deb` & `.rpm` Clean-Install Smoke Test (`package_install_smoke_test`):**
   * In a clean `debian:12` container: `apt-get install -y ./feno_*.deb` -> assert `/usr/bin/feno`, `/usr/bin/fenod`, `/usr/libexec/feno/feno-croft`, and `/usr/lib/systemd/user/fenod.service` exist, `feno --version` runs, and zero files were created under `/root/.config`.
   * In a clean `fedora:43` container: `dnf install -y ./feno-*.rpm` -> assert identical file layout, permissions, and `feno init` creating `~/.config/feno/fenod.toml` as an unprivileged user.
5. **macOS Cross-Target Compile Gate (`darwin_cfg_hygiene_test`):**
   Run `rustup target add aarch64-apple-darwin && cargo check -p feno-protocol -p feno --target aarch64-apple-darwin` (plus unit tests on `PlatformPaths` verifying `<100`-byte `SUN_LEN` socket fallback when `$TMPDIR` is artificially lengthened to 95 chars).
6. **`notify` Crate Audit (`no_raw_inotify_test`):**
   Assert `rg 'inotify' crates/` returns zero direct `inotify` crate or `libc::inotify` dependencies in `Cargo.toml` / `*.rs` (only comments or cross-platform `notify::RecommendedWatcher` usage).
