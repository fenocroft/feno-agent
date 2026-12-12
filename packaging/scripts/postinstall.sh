#!/bin/sh
set -e
if command -v systemctl >/dev/null 2>&1; then
    systemctl --global daemon-reload >/dev/null 2>&1 || true
fi
case "${1-}:${2-}" in
    configure:|1:)
        echo 'As your regular user, run: feno init && feno doctor'
        echo 'Then start the service with: feno service install --enable'
        ;;
esac
