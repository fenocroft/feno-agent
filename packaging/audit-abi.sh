#!/bin/sh
set -eu

static_binary() {
    if readelf -lW "$1" | grep -q 'INTERP' ||
        readelf -dW "$1" | grep -q '(NEEDED)'; then
        echo "Expected a statically linked executable: $1" >&2
        exit 1
    fi
}

gnu_binary() {
    needed=$(readelf -dW "$1")
    if printf '%s\n' "$needed" | grep -Eq 'lib(ssl|crypto|sqlite3)\.so'; then
        echo "Unexpected TLS/SQLite shared library in $1" >&2
        exit 1
    fi
    versions=$(readelf -VW "$1")
    if ! printf '%s\n' "$versions" | awk '
        {
            for (i = 1; i <= NF; i++) {
                if ($i ~ /^GLIBC_[0-9]+\.[0-9]+/) {
                    split(substr($i, 7), version, ".")
                    if (version[1] > 2 || (version[1] == 2 && version[2] > 34)) exit 1
                }
            }
        }
    '; then
        echo "GLIBC newer than 2.34 required by $1" >&2
        exit 1
    fi
}

case "$1" in
    static) shift; for binary do static_binary "$binary"; done ;;
    gnu) shift; for binary do gnu_binary "$binary"; done ;;
    *) echo "Usage: $0 static|gnu BINARY..." >&2; exit 2 ;;
esac
