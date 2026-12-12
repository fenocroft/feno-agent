#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)

prepare_fixtures() {
    local work=$1 primary arch asset epoch
    local passphrase='test-only passphrase'
    mkdir -m 0700 "$work/primary" "$work/subkeys"
    export GNUPGHOME="$work/primary"
    export FENO_GPG_PASSPHRASE=$passphrase
    gpg --batch --pinentry-mode loopback --passphrase "$passphrase" \
        --quick-generate-key 'FenoCroft Pages fixture <pages@example.invalid>' rsa2048 cert 0
    primary=$(gpg --batch --with-colons --list-secret-keys | awk -F: '$1 == "fpr" {print $10; exit}')
    gpg --batch --pinentry-mode loopback --passphrase "$passphrase" \
        --quick-add-key "$primary" rsa2048 sign 0
    export GPG_KEY_ID
    GPG_KEY_ID=$(gpg --batch --with-colons --with-subkey-fingerprint --list-secret-keys |
        awk -F: '$1 == "ssb" { subkey = 1 } subkey && $1 == "fpr" { print $10 }')
    gpg --batch --pinentry-mode loopback --passphrase "$passphrase" \
        --export-secret-subkeys "$GPG_KEY_ID!" |
        GNUPGHOME="$work/subkeys" gpg --batch --import
    gpgconf --kill gpg-agent
    export GNUPGHOME="$work/subkeys"
    # shellcheck source=packaging/repo/signing.sh
    source "$root/packaging/repo/signing.sh"

    mkdir -p "$work/pkg/DEBIAN" "$work/pkg/usr/bin" "$work/rpmbuild/SPECS" "$work/assets"
    printf '#!/bin/sh\nprintf "feno repo fixture\\n"\n' > "$work/pkg/usr/bin/feno"
    chmod 0755 "$work/pkg/usr/bin/feno"
    for arch in amd64 arm64; do
        cat > "$work/pkg/DEBIAN/control" <<EOF
Package: feno
Version: 0.1.0
Architecture: $arch
Maintainer: FenoCroft Pages fixture <pages@example.invalid>
Description: FenoCroft package repository test fixture
EOF
        dpkg-deb --root-owner-group --build "$work/pkg" "$work/assets/feno_0.1.0_$arch.deb"
    done
    cat > "$work/rpmbuild/SPECS/feno.spec" <<'EOF'
Name: feno
Version: 0.1.0
Release: 1
Summary: FenoCroft package repository test fixture
License: MIT
AutoReqProv: no

%description
Test only.

%install
/usr/bin/install -d %{buildroot}%{_bindir}
cat > %{buildroot}%{_bindir}/feno <<'BIN'
#!/bin/sh
printf 'feno repo fixture\n'
BIN
chmod 0755 %{buildroot}%{_bindir}/feno

%files
%{_bindir}/feno
EOF
    for arch in x86_64 aarch64; do
        rpmbuild --define "_topdir $work/rpmbuild" --target "$arch" -bb "$work/rpmbuild/SPECS/feno.spec"
        cp -- "$work/rpmbuild/RPMS/$arch/"*.rpm "$work/assets/"
    done

    cp -a -- "$root/site/public/." "$work/http/full/"
    cp -a -- "$root/site/public/." "$work/http/empty/"
    mkdir "$work/empty-assets"
    ASSETS_DIR="$work/assets" PUBLIC_DIR="$work/http/full" bash "$root/packaging/repo/build-pages-repos.sh"
    ASSETS_DIR="$work/empty-assets" PUBLIC_DIR="$work/http/empty" bash "$root/packaging/repo/build-pages-repos.sh"

    for arch in amd64 arm64; do
        index="apt/dists/stable/main/binary-$arch/Packages"
        test "$(grep '^Architecture:' "$work/http/full/$index")" = "Architecture: $arch"
        test -f "$work/http/empty/$index"
        test ! -s "$work/http/empty/$index"
    done
    test -s "$work/http/empty/rpm/repodata/repomd.xml.asc"
    test -s "$work/http/empty/apt/dists/stable/InRelease"

    cp -a -- "$work/http/full/apt" "$work/http/apt-tampered"
    sed -i 's/^Label: .*$/Label: Changed after signing/' "$work/http/apt-tampered/dists/stable/InRelease"
    cp -a -- "$work/http/full/rpm" "$work/http/rpm-tampered"
    printf '\n<!-- changed after signing -->\n' >> "$work/http/rpm-tampered/repodata/repomd.xml"
    mkdir -p "$work/http/rpm-unsigned/Packages"
    cp -- "$work/assets/"*.rpm "$work/http/rpm-unsigned/Packages/"
    epoch=$(date +%s)
    createrepo_c --revision="$epoch" "$work/http/rpm-unsigned"
    asset="$work/http/rpm-unsigned/repodata/repomd.xml"
    sign_with_gpg --armor --detach-sign --output "$asset.asc" "$asset"

    mkdir -p "$work/bundle/usr/bin" "$work/bundle/usr/libexec/feno" "$work/http/releases/v0.1.0"
    cp "$work/pkg/usr/bin/feno" "$work/bundle/usr/bin/feno"
    cp "$work/pkg/usr/bin/feno" "$work/bundle/usr/bin/fenod"
    cp "$work/pkg/usr/bin/feno" "$work/bundle/usr/libexec/feno/feno-croft"
    for arch in x86_64 aarch64; do
        tar --zstd -cf "$work/http/releases/v0.1.0/feno-0.1.0-$arch-unknown-linux-musl.tar.zst" \
            -C "$work/bundle" usr
    done
    (
        cd "$work/http/releases/v0.1.0"
        sha256sum -- *.tar.zst > SHA256SUMS
        sign_with_gpg --detach-sign --output SHA256SUMS.sig SHA256SUMS
    )
    printf '{\n  "tag_name": "v0.1.0",\n  "assets": [{"name": "SHA256SUMS.sig"}]\n}\n' > "$work/http/latest"
    gpgconf --kill gpg-agent
}

if [[ ${1:-} == --prepare-fixtures ]]; then
    prepare_fixtures "$2"
    exit 0
fi

if command -v podman >/dev/null; then
    engine=${CONTAINER_ENGINE:-podman}
else
    engine=${CONTAINER_ENGINE:-docker}
fi
work=$(mktemp -d)
server_pid=''
cleanup() {
    if [[ -n $server_pid ]]; then
        kill "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
    fi
    rm -rf -- "$work"
}
trap cleanup EXIT
mkdir "$work/http" "$work/http/full" "$work/http/empty"

cd "$root"
zola --root site build
zola --root site check
test "$(cat site/public/CNAME)" = fenocroft.dev
for path in install.sh apt/feno.sources rpm/feno.repo docs/index.html skills/index.html; do
    test -f "site/public/$path"
done
shellcheck -s sh site/static/install.sh

if [[ -n ${FENO_REPO_BUILD_IMAGE:-} ]]; then
    "$engine" run --rm --security-opt label=disable \
        -v "$root:/src:ro" -v "$work:/work" "$FENO_REPO_BUILD_IMAGE" bash -ec '
            apt-get update -qq
            apt-get install -y --no-install-recommends apt-utils createrepo-c file gnupg rpm zstd >/dev/null
            bash /src/packaging/repo/test-repo-e2e.sh --prepare-fixtures /work
        '
else
    prepare_fixtures "$work"
fi

python3 - "$work" <<'PY' &
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import sys

work = Path(sys.argv[1])
with ThreadingHTTPServer(
    ("127.0.0.1", 0), partial(SimpleHTTPRequestHandler, directory=work / "http")
) as server:
    (work / "port").write_text(str(server.server_port))
    server.serve_forever()
PY
server_pid=$!
for ((attempt=0; attempt<100; attempt++)); do
    [[ ! -s $work/port ]] || break
    kill -0 "$server_pid"
    sleep 0.05
done
base="http://127.0.0.1:$(cat "$work/port")"

export FENO_RELEASE_API="$base/latest"
export FENO_RELEASE_DOWNLOAD_BASE="$base/releases"
export FENO_RELEASE_KEYRING="$work/http/full/feno.gpg"
sh site/static/install.sh --method tarball --no-sudo --prefix "$work/installed"
for file in bin/feno bin/fenod libexec/feno/feno-croft; do
    test "$(stat -c %a "$work/installed/$file")" = 755
    test "$("$work/installed/$file")" = 'feno repo fixture'
done
sums="$work/http/releases/v0.1.0/SHA256SUMS"
cp "$sums" "$work/original-sums"
sed 's/^[[:xdigit:]]/5/' "$work/original-sums" > "$sums"
if cmp -s "$sums" "$work/original-sums"; then
    sed 's/^5/6/' "$work/original-sums" > "$sums"
fi
if sh site/static/install.sh --method tarball --no-sudo --prefix "$work/bad-signature"; then
    echo 'Installer accepted a tampered signed manifest' >&2
    exit 1
fi
printf '{\n  "tag_name": "v0.1.0",\n  "assets": []\n}\n' > "$work/http/latest"
awk '{ printf "%064d  %s\n", 0, $2 }' "$work/original-sums" > "$sums"
if sh site/static/install.sh --method tarball --no-sudo --prefix "$work/bad-checksum"; then
    echo 'Installer accepted a tampered checksum' >&2
    exit 1
fi
test ! -e "$work/bad-signature" && test ! -e "$work/bad-checksum"

# These commands expand inside the disposable test containers.
# shellcheck disable=SC2016
"$engine" run --rm --network host --security-opt label=disable \
    -v "$work/http/full/feno.gpg:/usr/share/keyrings/feno-archive-keyring.gpg:ro" \
    docker.io/library/debian:12 sh -ec '
        base=$1
        source_file=/etc/apt/sources.list.d/feno.sources
        select_repo() {
            cat > "$source_file" <<EOF
Types: deb
URIs: $base/$1
Suites: stable
Components: main
Architectures: $(dpkg --print-architecture)
Signed-By: /usr/share/keyrings/feno-archive-keyring.gpg
EOF
        }
        apt() {
            apt-get -o Dir::Etc::sourcelist="$source_file" -o Dir::Etc::sourceparts=- \
                -o APT::Update::Error-Mode=any "$@"
        }
        select_repo empty/apt
        apt update
        select_repo full/apt
        apt update
        apt install -y feno
        test "$(feno)" = "feno repo fixture"
        select_repo apt-tampered
        if apt update >/tmp/apt-tampered.log 2>&1; then
            echo "APT accepted a tampered InRelease" >&2
            exit 1
        fi
        grep -Ei "BADSIG|signature" /tmp/apt-tampered.log
    ' sh "$base"

for image in registry.fedoraproject.org/fedora:43 docker.io/rockylinux/rockylinux:9; do
    # shellcheck disable=SC2016
    "$engine" run --rm --network host --security-opt label=disable \
        "$image" sh -ec '
            base=$1
            mkdir /tmp/feno-repos
            select_repo() {
                cat > /tmp/feno-repos/feno.repo <<EOF
[$2]
name=FenoCroft test repo
baseurl=$base/$1/
enabled=1
gpgcheck=1
repo_gpgcheck=1
gpgkey=$base/full/gpg.key
skip_if_unavailable=false
EOF
            }
            repo_dnf() {
                dnf -y --setopt=reposdir=/tmp/feno-repos "$@"
            }
            select_repo empty/rpm feno-empty
            repo_dnf makecache
            select_repo full/rpm feno
            repo_dnf install feno
            test "$(feno)" = "feno repo fixture"
            select_repo rpm-tampered feno-tampered
            if repo_dnf makecache >/tmp/rpm-tampered.log 2>&1; then
                echo "DNF accepted tampered repository metadata" >&2
                exit 1
            fi
            grep -Ei "GPG|signature" /tmp/rpm-tampered.log
            rpm -e feno
            select_repo rpm-unsigned feno-unsigned
            if repo_dnf install feno >/tmp/rpm-unsigned.log 2>&1; then
                echo "DNF accepted an unsigned RPM" >&2
                exit 1
            fi
            grep -Ei "GPG|signature|not signed" /tmp/rpm-unsigned.log
        ' sh "$base"
done

printf '%s\n' 'Passed site, installer, empty repository, APT, DNF5, and DNF4 checks.'
