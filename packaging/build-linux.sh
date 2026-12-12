#!/usr/bin/env bash
set -euo pipefail

arch=${1:?pass x86_64 or aarch64}
case "$arch" in
    x86_64) export NFPM_ARCH=amd64 ;;
    aarch64) export NFPM_ARCH=arm64 ;;
    *) echo "Unsupported architecture: $arch" >&2; exit 2 ;;
esac
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-"$PWD/target"}
export SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH:-$(git log -1 --format=%ct)}
export FENO_VERSION
FENO_VERSION=$(cargo metadata --locked --no-deps --format-version=1 |
    jq -er '.packages[] | select(.name == "feno") | .version')
if [[ ${GITHUB_REF_TYPE:-} == tag && ${GITHUB_REF_NAME:-} != "v$FENO_VERSION" ]]; then
    echo "Git tag must match Cargo workspace version v$FENO_VERSION" >&2
    exit 1
fi
export CARGO_PROFILE_RELEASE_STRIP=true

gnu="$arch-unknown-linux-gnu"
musl="$arch-unknown-linux-musl"
out="$CARGO_TARGET_DIR/dist/releases/$arch"
guest="$CARGO_TARGET_DIR/$musl/release/feno-croft"
export FENO_ROOTFS="$CARGO_TARGET_DIR/dist/$gnu/rootfs"
portable="$CARGO_TARGET_DIR/dist/$musl/rootfs"

cargo zigbuild --locked --release -p feno-croft -p feno -p fenod --target "$musl"
cargo zigbuild --locked --release -p feno -p fenod --target "$gnu.2.34"
sh packaging/audit-abi.sh static "$guest" "$CARGO_TARGET_DIR/$musl/release/feno" "$CARGO_TARGET_DIR/$musl/release/fenod"
sh packaging/audit-abi.sh gnu "$CARGO_TARGET_DIR/$gnu/release/feno" "$CARGO_TARGET_DIR/$gnu/release/fenod"

cargo run --locked -p xtask -- stage-rootfs --target "$gnu" --croft-bin "$guest" --out-dir "$FENO_ROOTFS"
cargo run --locked -p xtask -- stage-rootfs --target "$musl" --croft-bin "$guest" --out-dir "$portable"

mkdir -p "$out"
nfpm_config="$CARGO_TARGET_DIR/dist/$gnu/nfpm.yaml"
cp packaging/nfpm.yaml "$nfpm_config"
printf '\nmtime: "%s"\n' "$(date -u -d "@$SOURCE_DATE_EPOCH" +%FT%TZ)" >> "$nfpm_config"
install -m 0755 "$guest" "$out/feno-croft-linux-$NFPM_ARCH"
nfpm package --config "$nfpm_config" --packager deb --target "$out/feno_${FENO_VERSION}_${NFPM_ARCH}.deb"
nfpm package --config "$nfpm_config" --packager rpm --target "$out/feno-${FENO_VERSION}-1.$arch.rpm"
nfpm package --config "$nfpm_config" --packager archlinux --target "$out/feno-${FENO_VERSION}-1-$arch.pkg.tar.zst"
tar --sort=name --mtime="@$SOURCE_DATE_EPOCH" --owner=0 --group=0 --numeric-owner \
    --zstd -cf "$out/feno-$FENO_VERSION-$musl.tar.zst" -C "$portable" usr
