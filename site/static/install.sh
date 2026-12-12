#!/bin/sh

main() {
    set -eu
    umask 077

    die() {
        printf 'FenoCroft installer: %s\n' "$*" >&2
        exit 1
    }

    fetch() {
        case $1 in
            https://*) protocols='=https' ;;
            http://127.0.0.1:*|http://localhost:*) protocols='=http,https' ;;
            *) die "unsupported download URL: $1" ;;
        esac
        curl -fsSL --proto "$protocols" --proto-redir '=https' --connect-timeout 15 --retry 2 \
            --output "$2" "$1"
    }

    as_root() {
        if [ "$uid" -eq 0 ]; then
            "$@"
        else
            sudo -- "$@"
        fi
    }

    method=auto
    prefix=''
    no_sudo=false
    while [ "$#" -gt 0 ]; do
        case $1 in
            --method)
                [ "$#" -ge 2 ] || die '--method needs auto, apt, dnf, or tarball'
                method=$2
                shift
                ;;
            --prefix)
                [ "$#" -ge 2 ] || die '--prefix needs a directory'
                prefix=$2
                case $prefix in
                    /*) ;;
                    *) die '--prefix must be an absolute path' ;;
                esac
                shift
                ;;
            --no-sudo) no_sudo=true ;;
            --help|-h)
                printf '%s\n' 'Usage: install.sh [--method auto|apt|dnf|tarball] [--prefix /absolute/path] [--no-sudo]'
                return 0
                ;;
            *) die "unknown argument: $1" ;;
        esac
        shift
    done

    case $method in auto|apt|dnf|tarball) ;; *) die "unknown method: $method" ;; esac
    case $(uname -s) in
        Linux) ;;
        Darwin)
            printf '%s\n' 'macOS distribution is planned. Follow https://github.com/fenocroft/feno-agent/releases for updates.'
            return 0
            ;;
        *) die 'this installer currently supplies Linux binaries' ;;
    esac
    case $(uname -m) in
        x86_64|amd64) arch=x86_64 ;;
        aarch64|arm64) arch=aarch64 ;;
        *) die "unsupported CPU architecture: $(uname -m)" ;;
    esac

    uid=$(id -u)
    can_elevate=false
    if [ "$no_sudo" = false ] && { [ "$uid" -eq 0 ] || command -v sudo >/dev/null 2>&1; }; then
        can_elevate=true
    fi
    if [ "$method" = auto ]; then
        if [ -n "$prefix" ] || [ "$can_elevate" = false ] || [ -e /run/ostree-booted ]; then
            method=tarball
        elif [ -f /etc/debian_version ] && command -v apt-get >/dev/null 2>&1; then
            method=apt
        elif command -v dnf >/dev/null 2>&1; then
            method=dnf
        else
            method=tarball
        fi
    fi
    if [ "$method" != tarball ]; then
        [ -z "$prefix" ] || die '--prefix is only supported by the tarball method'
        [ "$can_elevate" = true ] || die 'system package installation needs root or sudo; use --method tarball'
    fi

    command -v curl >/dev/null 2>&1 || die 'curl is required'
    temp=$(mktemp -d "${TMPDIR:-/tmp}/feno-install.XXXXXXXX")
    trap 'rm -rf -- "$temp"' EXIT
    trap 'exit 1' HUP INT TERM

    case $method in
        apt)
            command -v apt-get >/dev/null 2>&1 || die 'apt-get is unavailable'
            fetch https://fenocroft.dev/feno.gpg "$temp/feno.gpg"
            fetch https://fenocroft.dev/apt/feno.sources "$temp/feno.sources"
            as_root install -m 0644 "$temp/feno.gpg" /usr/share/keyrings/feno-archive-keyring.gpg
            as_root install -m 0644 "$temp/feno.sources" /etc/apt/sources.list.d/feno.sources
            as_root apt-get update
            as_root apt-get install -y feno
            ;;
        dnf)
            command -v dnf >/dev/null 2>&1 || die 'dnf is unavailable'
            fetch https://fenocroft.dev/rpm/feno.repo "$temp/feno.repo"
            as_root install -m 0644 "$temp/feno.repo" /etc/yum.repos.d/feno.repo
            as_root dnf install -y feno
            ;;
        tarball)
            for tool in sha256sum tar zstd; do
                command -v "$tool" >/dev/null 2>&1 || die "$tool is required for tarball installation"
            done
            if command -v pacman >/dev/null 2>&1 || command -v nix >/dev/null 2>&1; then
                printf '%s\n' 'Arch packages and Nix install instructions are also available at https://fenocroft.dev/#install.'
            fi
            prefix=${prefix:-${HOME:?HOME is required for the default prefix}/.local}
            # These overrides also let mirrors and local verification serve the release assets.
            repository=https://github.com/fenocroft/feno-agent
            api=${FENO_RELEASE_API:-https://api.github.com/repos/fenocroft/feno-agent/releases/latest}
            downloads=${FENO_RELEASE_DOWNLOAD_BASE:-$repository/releases/download}
            fetch "$api" "$temp/release.json" || die 'could not find a published FenoCroft release'
            tag=$(sed -n 's/^[[:space:]]*"tag_name"[[:space:]]*:[[:space:]]*"\(v[0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\)"[[:space:]]*[,}]*[[:space:]]*$/\1/p' "$temp/release.json")
            [ -n "$tag" ] || die 'the release API did not return a stable vX.Y.Z tag'
            archive="feno-${tag#v}-$arch-unknown-linux-musl.tar.zst"
            fetch "$downloads/$tag/SHA256SUMS" "$temp/SHA256SUMS"

            if command -v gpgv >/dev/null 2>&1 &&
                grep -Eq '"name"[[:space:]]*:[[:space:]]*"SHA256SUMS\.sig"' "$temp/release.json"; then
                fetch "$downloads/$tag/SHA256SUMS.sig" "$temp/SHA256SUMS.sig"
                if [ -n "${FENO_RELEASE_KEYRING:-}" ]; then
                    cp "$FENO_RELEASE_KEYRING" "$temp/feno.gpg"
                else
                    fetch https://fenocroft.dev/feno.gpg "$temp/feno.gpg"
                fi
                mkdir "$temp/gnupg"
                gpgv --homedir "$temp/gnupg" --keyring "$temp/feno.gpg" \
                    "$temp/SHA256SUMS.sig" "$temp/SHA256SUMS"
            fi

            digest=$(awk -v file="$archive" '
                NF == 2 && ($2 == file || $2 == "*" file) && length($1) == 64 &&
                    $1 !~ /[^0-9a-fA-F]/ { digest = $1; count++ }
                END { if (count != 1) exit 1; print digest }
            ' "$temp/SHA256SUMS") || die "SHA256SUMS has no unique digest for $archive"
            fetch "$downloads/$tag/$archive" "$temp/$archive"
            (cd "$temp" && printf '%s  %s\n' "$digest" "$archive" | sha256sum -c -) \
                || die 'release checksum verification failed'

            mkdir "$temp/unpacked"
            tar --zstd -xf "$temp/$archive" -C "$temp/unpacked" --no-same-owner --no-same-permissions
            for file in bin/feno bin/fenod libexec/feno/feno-croft; do
                source="$temp/unpacked/usr/$file"
                if [ ! -f "$source" ] || [ -L "$source" ]; then
                    die "archive is missing a regular $file"
                fi
            done
            for file in bin/feno bin/fenod libexec/feno/feno-croft; do
                install -d -m 0755 "$prefix/${file%/*}"
                install -m 0755 "$temp/unpacked/usr/$file" "$prefix/$file"
            done
            if [ -d "$temp/unpacked/usr/share" ]; then
                install -d -m 0755 "$prefix/share"
                cp -R "$temp/unpacked/usr/share/." "$prefix/share/"
            fi
            printf 'Installed in %s; add %s/bin to PATH if needed.\n' "$prefix" "$prefix"
            ;;
    esac

    printf '\n%s\n' 'FenoCroft installed successfully!' \
        'Next steps (as your regular user):' \
        '  1. feno init' \
        '  2. Configure your model endpoint, then run feno doctor' \
        '  3. feno service install --enable'
}
main "$@"
