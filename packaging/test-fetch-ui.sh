#!/usr/bin/env bash
set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
export GITHUB_ENV="$work/github-env"
export PATH="$work:$PATH"
export FIXTURE_TYPES="$PWD/xtask/feno-api-types.ts"
cat > "$work/gh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
[[ $1 == release && $2 == download && $3 == "$EXPECTED_TAG" ]]
[[ $4 == --repo && $5 == fenocroft/feno-ui && $6 == --dir ]]
cd "$7"
echo '<!doctype html>' > index.html
tar --zstd -cf feno-ui-dist.tar.zst index.html
cp "$FIXTURE_TYPES" feno-api-types.ts
sha256sum feno-api-types.ts feno-ui-dist.tar.zst > SHA256SUMS
if [[ ${TAMPER:-} == yes ]]; then echo bad >> feno-ui-dist.tar.zst; fi
EOF
chmod +x "$work/gh"
for tag in v1.2.3 v1.2.3-rc.1; do
    EXPECTED_TAG=$tag bash packaging/fetch-ui.sh "$tag"
    dist=$(tail -1 "$GITHUB_ENV")
    [[ $dist == "FENO_UI_DIST_DIR=$PWD/target/ui."* ]]
    test -s "${dist#*=}/index.html"
    rm -r -- "${dist#*=}"
done
if TAMPER=yes EXPECTED_TAG=v1.2.3 bash packaging/fetch-ui.sh v1.2.3; then
    echo 'Tampered UI distribution accepted' >&2
    exit 1
fi
