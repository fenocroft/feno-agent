#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

repository=${GITHUB_REPOSITORY:-fenocroft/feno-agent}
count=${ROLLING_RELEASE_COUNT:-2}
if [[ $count != 2 ]]; then
    echo 'The Pages repository window must be two releases' >&2
    exit 1
fi
mkdir -p -- "${ASSETS_DIR:?set ASSETS_DIR for the packaged release assets}"
destination=$(realpath -- "$ASSETS_DIR")
temporary=$(mktemp -d)
trap 'rm -rf -- "$temporary"' EXIT

tags=$(
    gh api --paginate "repos/$repository/releases?per_page=100" |
        jq -sr --argjson count "$count" '
            [.[][] | select(.draft == false and .prerelease == false and
                            (.tag_name | test("^v[0-9]+\\.[0-9]+\\.[0-9]+$")))]
            | sort_by(.published_at) | reverse | .[:$count][] | .tag_name
        '
)
if [[ -z $tags ]]; then
    echo 'No stable releases; building signed empty repositories.'
    exit 0
fi

while IFS= read -r tag; do
    version=${tag#v}
    stage="$temporary/$tag"
    mkdir "$stage"
    files=(
        "feno_${version}_amd64.deb"
        "feno_${version}_arm64.deb"
        "feno-$version-1.x86_64.rpm"
        "feno-$version-1.aarch64.rpm"
    )
    patterns=(--pattern SHA256SUMS)
    for file in "${files[@]}"; do
        patterns+=(--pattern "$file")
    done
    gh release download "$tag" --repo "$repository" --dir "$stage" "${patterns[@]}"
    (
        cd "$stage"
        for file in "${files[@]}"; do
            # Check only canonical asset names, never paths supplied by the manifest.
            digest=$(awk -v file="$file" '
                NF == 2 && ($2 == file || $2 == "*" file) && length($1) == 64 &&
                    $1 !~ /[^0-9a-fA-F]/ { digest = $1; count++ }
                END { if (count != 1) exit 1; print digest }
            ' SHA256SUMS)
            printf '%s  %s\n' "$digest" "$file" | sha256sum -c -
        done
        for file in "${files[@]}"; do
            mv -- "$file" "$destination/"
        done
    )
done <<< "$tags"
