#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C TZ=UTC
umask 022

# shellcheck source=packaging/repo/signing.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/signing.sh"

public=$(realpath -- "${PUBLIC_DIR:?set PUBLIC_DIR to the built Zola site}")
assets=$(realpath -- "${ASSETS_DIR:?set ASSETS_DIR to the directory of verified release packages}")
if [[ ! -f $public/apt/feno.sources || ! -f $public/rpm/feno.repo || ! -d $assets ]]; then
    echo 'Expected a built site with both repository descriptors and an asset directory' >&2
    exit 1
fi
check_signing_subkey

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
epoch=${SOURCE_DATE_EPOCH:-$(date +%s)}
release_date=$(date -u -d "@$epoch" -R)

gpg --batch --armor --export "$GPG_KEY_ID" > "$work/gpg.key"
gpg --batch --export "$GPG_KEY_ID" > "$work/feno.gpg"
test -s "$work/gpg.key" && test -s "$work/feno.gpg"
mkdir -m 0700 "$work/verify"
printf '%s\n' "${FENO_GPG_PASSPHRASE:-}" > "$work/passphrase"
chmod 0600 "$work/passphrase"

mkdir -p "$work/apt/pool/main/f/feno" "$work/rpm/Packages"
shopt -s nullglob
for deb in "$assets"/*.deb; do
    name=$(dpkg-deb --field "$deb" Package)
    version=$(dpkg-deb --field "$deb" Version)
    arch=$(dpkg-deb --field "$deb" Architecture)
    if [[ $name != feno || ! $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ||
        ! $arch =~ ^(amd64|arm64)$ || ${deb##*/} != "feno_${version}_${arch}.deb" ]]; then
        echo "Unexpected Debian asset: $deb" >&2
        exit 1
    fi
    cp -- "$deb" "$work/apt/pool/main/f/feno/"
done

(
    cd "$work/apt"
    for arch in amd64 arm64; do
        index="dists/stable/main/binary-$arch"
        mkdir -p "$index"
        apt-ftparchive --arch "$arch" packages pool/main > "$index/Packages"
        gzip -9n -c "$index/Packages" > "$index/Packages.gz"
    done
    apt-ftparchive \
        -o "APT::FTPArchive::Release::Date=$release_date" \
        -o APT::FTPArchive::Release::Origin=Fenocroft \
        -o APT::FTPArchive::Release::Label=FenoCroft \
        -o APT::FTPArchive::Release::Suite=stable \
        -o APT::FTPArchive::Release::Codename=stable \
        -o 'APT::FTPArchive::Release::Architectures=amd64 arm64' \
        -o APT::FTPArchive::Release::Components=main \
        release dists/stable > "$work/Release"
    mv -- "$work/Release" dists/stable/Release

    sign_with_gpg --armor --detach-sign --output dists/stable/Release.gpg dists/stable/Release
    sign_with_gpg --clearsign --output dists/stable/InRelease dists/stable/Release
    gpgv --homedir "$work/verify" --keyring "$work/feno.gpg" dists/stable/Release.gpg dists/stable/Release
    gpgv --homedir "$work/verify" --keyring "$work/feno.gpg" \
        --output "$work/InRelease.verified" dists/stable/InRelease
    cmp dists/stable/Release "$work/InRelease.verified"
)

mkdir "$work/rpmdb"
rpm --dbpath "$work/rpmdb" --initdb
rpmkeys --dbpath "$work/rpmdb" --import "$work/gpg.key"
for rpm in "$assets"/*.rpm; do
    read -r name version release arch < <(rpm -qp --qf '%{NAME} %{VERSION} %{RELEASE} %{ARCH}\n' "$rpm")
    if [[ $name != feno || ! $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ || $release != 1 ||
        ! $arch =~ ^(x86_64|aarch64)$ || ${rpm##*/} != "feno-$version-$release.$arch.rpm" ]]; then
        echo "Unexpected RPM asset: $rpm" >&2
        exit 1
    fi
    package="$work/rpm/Packages/${rpm##*/}"
    cp -- "$rpm" "$package"
    rpmsign --define "__gpg $(command -v gpg)" --define '_signature gpg' --define '_openpgp_sign gpg' \
        --define "_gpg_name $GPG_KEY_ID!" --define "_openpgp_sign_id $GPG_KEY_ID!" \
        --define '_gpg_digest_algo sha256' \
        --define "_gpg_sign_cmd_extra_args --batch --pinentry-mode loopback --passphrase-file '$work/passphrase'" \
        --resign "$package"
    verification=$(rpmkeys --dbpath "$work/rpmdb" --checksig --verbose "$package")
    if ! grep -Eiq 'signature.*: OK' <<< "$verification"; then
        printf 'Missing verified RPM signature:\n%s\n' "$verification" >&2
        exit 1
    fi
done

compression=gz
createrepo_c --help > "$work/createrepo-help"
if grep -q 'Supported values:.*zstd' "$work/createrepo-help"; then
    compression=zstd
fi
createrepo_c --database --compress-type="$compression" \
    --revision="$epoch" --set-timestamp-to-revision "$work/rpm"
repomd="$work/rpm/repodata/repomd.xml"
sign_with_gpg --armor --detach-sign --output "$repomd.asc" "$repomd"
gpgv --homedir "$work/verify" --keyring "$work/feno.gpg" "$repomd.asc" "$repomd"
cp -- "$work/gpg.key" "$repomd.key"

# Replace only the generated repository paths; keep the Pages site and its descriptors.
for path in apt/pool apt/dists rpm/Packages rpm/repodata; do
    rm -rf -- "${public:?}/$path"
    mv -- "$work/$path" "$public/$path"
done
install -m 0644 "$work/gpg.key" "$work/feno.gpg" "$public/"
read -r bytes _ < <(du -sb -- "$public")
if (( bytes >= 750 * 1024 * 1024 )); then
    echo "Pages artifact exceeds the 750 MiB budget ($bytes bytes)" >&2
    exit 1
fi
printf 'Verified both repositories; Pages tree: %s bytes\n' "$bytes"
