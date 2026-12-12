#!/bin/sh
set -eu
deb=$(realpath "${1:?path to .deb}")
rpm=$(realpath "${2:?path to .rpm}")
engine=${CONTAINER_ENGINE:-podman}

smoke() {
    image=$1
    package=$2
    installer=$3
    # The script arguments and environment are resolved inside the container.
    # shellcheck disable=SC2016
    "$engine" run --rm --security-opt label=disable \
        -v "$package:/feno.pkg.$installer:ro" "$image" sh -euc '
        case "$1" in
            deb)
                apt-get update
                apt-get install -y --no-install-recommends /feno.pkg.deb
                ;;
            rpm)
                dnf install -y --setopt=install_weak_deps=False util-linux /feno.pkg.rpm
                ;;
        esac
        for bin in /usr/bin/feno /usr/bin/fenod /usr/libexec/feno/feno-croft; do
            test "$(stat -c "%a:%u" "$bin")" = 755:0
            "$bin" --version
        done
        test "$(stat -c "%a:%u" /usr/lib/systemd/user/fenod.service)" = 644:0
        test ! -e /root/.config
        useradd -m smoke
        su - smoke -c "feno init && test -r \"\$HOME/.config/feno/fenod.toml\""
        test "$(stat -c "%a" /home/smoke/.config/feno/fenod.toml)" = 600
        test ! -e /root/.config
    ' sh "$installer"
}

smoke docker.io/library/debian:12 "$deb" deb
smoke registry.fedoraproject.org/fedora:43 "$rpm" rpm
