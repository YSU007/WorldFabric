#!/bin/sh
set -eu

studio_tmp=$(mktemp -d)
studio_pid=''
cleanup() {
    if [ -n "$studio_pid" ]; then
        kill "$studio_pid" 2>/dev/null || true
        wait "$studio_pid" 2>/dev/null || true
    fi
    rm -rf "$studio_tmp"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${GO:-go}" build -o "$studio_tmp/studiod" ./cmd/studiod
"${NPM:-npm}" --prefix web/studio ci
"$studio_tmp/studiod" -sandbox -scenario mmo-seamless &
studio_pid=$!
"${NPM:-npm}" --prefix web/studio run dev
