#!/usr/bin/env bash
# Shared by the Pages repository builder and the release checksum signer.

import_distribution_subkey() {
    local private_key=${FENO_GPG_PRIVATE_KEY:?set the ASCII-armored signing subkey secret}
    unset FENO_GPG_PRIVATE_KEY
    printf '%s\n' "$private_key" | gpg --batch --import
    check_signing_subkey
}

check_signing_subkey() {
    local fingerprint
    fingerprint=${GPG_KEY_ID:?set GPG_KEY_ID to the signing subkey fingerprint}
    fingerprint=${fingerprint%!}
    if [[ ! $fingerprint =~ ^([[:xdigit:]]{40}|[[:xdigit:]]{64})$ ]]; then
        echo "GPG_KEY_ID must be a full signing subkey fingerprint" >&2
        return 1
    fi
    GPG_KEY_ID=${fingerprint^^}
    if ! gpg --batch --with-colons --with-subkey-fingerprint --list-secret-keys "$GPG_KEY_ID" |
        awk -F: -v fingerprint="$GPG_KEY_ID" '
            $1 == "sec" { offline_primary = ($15 == "#"); subkey = 0 }
            $1 == "ssb" { subkey = ($12 ~ /s/ && $15 != "#") }
            $1 == "fpr" && subkey && $10 == fingerprint && offline_primary { found = 1 }
            END { exit !found }
        '; then
        echo "Import an available signing subkey with the primary secret key removed (gpg --export-secret-subkeys)" >&2
        return 1
    fi
}

sign_with_gpg() {
    printf '%s\n' "${FENO_GPG_PASSPHRASE:-}" |
        gpg --batch --yes --pinentry-mode loopback --passphrase-fd 0 \
            --local-user "$GPG_KEY_ID!" --digest-algo SHA256 "$@"
}
