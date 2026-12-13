#!/usr/bin/env bash
set -euo pipefail
# Run from the workspace root before compiling either target.
tag=${1:?pass the matching feno-ui tag}
[[ $tag =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$ ]]
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
gh release download "$tag" --repo fenocroft/feno-ui --dir "$stage" \
    -p feno-ui-dist.tar.zst -p feno-api-types.ts -p SHA256SUMS
(
    cd "$stage"
    for asset in feno-ui-dist.tar.zst feno-api-types.ts; do
        hash=$(awk -v name="$asset" '$2 == name { print $1 }' SHA256SUMS)
        [[ $hash =~ ^[0-9a-f]{64}$ ]]
        echo "$hash  $asset" | sha256sum -c -
    done
)
cargo run --locked -p xtask -- export-ui-types --out "$stage/expected.ts"
cmp "$stage/expected.ts" "$stage/feno-api-types.ts"
mkdir -p target
dist=$(mktemp -d "$PWD/target/ui.XXXXXXXX")
tar --zstd --no-same-owner -xf "$stage/feno-ui-dist.tar.zst" -C "$dist"
test -s "$dist/index.html"
echo "FENO_UI_DIST_DIR=$dist" >> "${GITHUB_ENV:-/dev/stdout}"
