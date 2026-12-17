%{!?feno_version:%global feno_version 0.6.0}
%global debug_package %{nil}
%global _build_id_links none
Name:           feno
Version:        %{feno_version}
Release:        1%{?dist}
Summary:        Self-hosted background agent daemon and CLI with rootless sandboxes
License:        Apache-2.0
URL:            https://fenocroft.dev
Source0:        https://github.com/fenocroft/feno-agent/archive/refs/tags/v%{version}.tar.gz#/feno-agent-%{version}.tar.gz
Source1:        https://github.com/fenocroft/feno-agent/releases/download/v%{version}/feno-%{version}-vendor.tar.zst
Source2:        https://github.com/fenocroft/feno-agent/releases/download/v%{version}/feno-croft-linux-amd64
Source3:        https://github.com/fenocroft/feno-agent/releases/download/v%{version}/feno-croft-linux-arm64
Source4:        https://github.com/fenocroft/feno-ui/releases/download/v%{version}/feno-ui-dist.tar.zst#/feno-ui-%{version}.tar.zst
Source5:        https://github.com/fenocroft/feno-ui/releases/download/v%{version}/SHA256SUMS#/feno-ui-%{version}.sha256

ExclusiveArch:  x86_64 aarch64
BuildRequires:  cargo >= 1.94
BuildRequires:  rust >= 1.94
BuildRequires:  gcc
BuildRequires:  zig
BuildRequires:  zstd
BuildRequires:  binutils
Requires:       ca-certificates
Recommends:     podman
Recommends:     passt
Recommends:     shadow-utils-subid
Recommends:     git
Recommends:     ripgrep
Suggests:       crun-krun
Suggests:       cloud-hypervisor

%description
Run and monitor background agents with rootless containers or native sandboxes.
The static musl guest from the matching upstream release is bundled for ABI
compatibility with sandbox images. The host programs are rebuilt from source.

%prep
%autosetup -n feno-agent-%{version}
tar --zstd -xf %{SOURCE1}
mkdir ui-dist
digest=$(awk '$2 == "feno-ui-dist.tar.zst" {print $1}' "%{SOURCE5}")
test "${#digest}" -eq 64
echo "$digest  %{SOURCE4}" | sha256sum -c -
tar --zstd -xf "%{SOURCE4}" -C ui-dist
test -s ui-dist/index.html

%build
triple=%{_arch}-unknown-linux-gnu
cat > feno-zig-cc <<'SH'
#!/bin/bash
args=()
for arg in "$@"; do
    case "$arg" in --target=*) ;; *) args+=("$arg") ;; esac
done
exec zig cc -target %{_arch}-linux-gnu.2.34 "${args[@]}"
SH
chmod 0755 feno-zig-cc
export CARGO_PROFILE_RELEASE_STRIP=true
export FENO_UI_DIST_DIR="$PWD/ui-dist"
env "CC_%{_arch}_unknown_linux_gnu=$PWD/feno-zig-cc" \
    CFLAGS=-fstack-protector-strong CXXFLAGS=-fstack-protector-strong CPPFLAGS= LDFLAGS= \
    "CARGO_TARGET_$(echo "$triple" | tr '[:lower:]-' '[:upper:]_')_LINKER=$PWD/feno-zig-cc" \
    cargo build --frozen --release --target "$triple" -p feno -p fenod
cargo build --frozen --release -p xtask

%install
%ifarch aarch64
guest=%{SOURCE3}
%else
guest=%{SOURCE2}
%endif
triple=%{_arch}-unknown-linux-gnu
sh packaging/audit-abi.sh static "$guest"
sh packaging/audit-abi.sh gnu "target/$triple/release/feno" "target/$triple/release/fenod"
target/release/xtask stage-rootfs --target "$triple" --croft-bin "$guest" --out-dir "%{buildroot}"

%post
if command -v systemctl >/dev/null 2>&1; then
    systemctl --global daemon-reload >/dev/null 2>&1 || true
fi
if [ "$1" = 1 ]; then
    echo 'As your regular user, run: feno init && feno doctor'
fi

%preun
if [ "$1" = 0 ] && command -v systemctl >/dev/null 2>&1; then
    systemctl --global daemon-reload >/dev/null 2>&1 || true
fi

%files
%{_bindir}/feno
%{_bindir}/fenod
%dir %{_libexecdir}/feno
%{_libexecdir}/feno/feno-croft
/usr/lib/systemd/user/fenod.service
%{_datadir}/bash-completion/completions/feno
%{_datadir}/fish/vendor_completions.d/feno.fish
%{_datadir}/zsh/site-functions/_feno
%{_mandir}/man1/feno.1*
%{_mandir}/man1/fenod.1*
%{_datadir}/feno/
%{_docdir}/feno/

%changelog
* Thu Dec 17 2026 feno contributors <fenocroft@users.noreply.github.com> - 0.6.0-1
- Expose Official ACP Registry default command, arguments, and environment metadata, improve host PATH detection (including Antigravity agy CLI), and fix host stdio ACP model discovery with isolated fallback HOME and session/new diagnostics.

* Wed Dec 16 2026 feno contributors <fenocroft@users.noreply.github.com> - 0.5.0-1
- Add live model discovery with TTL caching across OpenAI-compatible, Ollama, Anthropic, and ACP providers, GET /v1/models/discover and GET /v1/config/providers/{id}/models endpoints, feno models CLI, and model availability verification in doctor.

* Wed Dec 16 2026 feno contributors <fenocroft@users.noreply.github.com> - 0.4.0-1
- Add Agent Client Protocol (ACP) provider support (stdio in croft/host, HTTP+SSE, WebSocket), Host MCP & credential-injecting upstream proxies, opt-in croft config mounts, Official ACP Registry managed adapter installer, and feno acp CLI.

* Mon Dec 14 2026 feno contributors <fenocroft@users.noreply.github.com> - 0.3.1-1
- Auto-bootstrap minimal fenod config, add live config hot-reload APIs, live doctor endpoint, and one-step feno setup and feno ui commands.

* Sun Dec 13 2026 feno contributors <fenocroft@users.noreply.github.com> - 0.3.0-1
- Add official authoring skills to the bootstrap catalog and remove obsolete shared skill and playbook lookup.

* Sun Dec 13 2026 feno contributors <fenocroft@users.noreply.github.com> - 0.2.0-1
- Add authenticated UI control plane, run streaming and authoring APIs.

* Fri Dec 11 2026 feno contributors <fenocroft@users.noreply.github.com> - 0.1.0-1
- Initial package.
