#!/bin/sh
set -e
case "${1-}" in
    remove|0)
        if command -v systemctl >/dev/null 2>&1; then
            systemctl --global daemon-reload >/dev/null 2>&1 || true
        fi
        ;;
esac
