#!/bin/sh
set -eu

case "$(docker info --format '{{.Architecture}}')" in
    aarch64|arm64) ;;
    *) echo "The isolated clock test requires an ARM64 Docker engine." >&2; exit 1 ;;
esac

umask 077
work=$(mktemp -d "${TMPDIR:-/tmp}/worldfabric-trace-clock.XXXXXXXX")
printf 'Clock skew evidence: %s\n' "$work"
studio_pid=
cleanup() {
    if [ -n "$studio_pid" ]; then
        kill "$studio_pid" 2>/dev/null || true
        wait "$studio_pid" 2>/dev/null || true
    fi
    if [ -s "$work/container-id" ]; then
        container=$(cat "$work/container-id")
        docker logs --timestamps "$container" >"$work/guest.log" 2>&1 || true
        docker rm -f "$container" >/dev/null 2>&1 || true
    fi
    if [ -s "$work/etcd-image-container" ]; then
        docker rm "$(cat "$work/etcd-image-container")" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

base=debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
etcd=quay.io/coreos/etcd:v3.7.1@sha256:3c66a5191d37a11af19f50ad49beed162a988bd1752eabc9fe6b164f7ee443e5
cp deployments/mesh/config.json "$work/mesh.json"
cp tools/studio-trace-clock-vm.sh "$work/bootstrap.sh"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 "${GO:-go}" build -o "$work/" ./cmd/worldd ./cmd/coordinatord
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 "${GO:-go}" build -o "$work/relay" tools/studio-trace-clock-relay.go
docker create --platform linux/arm64 "$etcd" >"$work/etcd-image-container"
docker cp "$(cat "$work/etcd-image-container"):/usr/local/bin/etcd" "$work/etcd"
docker run -d --cidfile "$work/container-id" --platform linux/arm64 --memory=1200m --cpus=3 \
    -v "$work:/experiment" -p 127.0.0.1::8251 -p 127.0.0.1::8341 -p 127.0.0.1::8342 \
    "$base" sh /experiment/bootstrap.sh >/dev/null

container=$(cat "$work/container-id")
west_game=http://$(docker port "$container" 8251/tcp)
west_management=http://$(docker port "$container" 8341/tcp)
east_management=http://$(docker port "$container" 8342/tcp)
await_url() {
    trials=$1
    endpoint=$2
    while [ "$trials" -gt 0 ]; do
        if curl -fsS --max-time 1 "$endpoint" >/dev/null 2>&1; then
            return 0
        fi
        if [ "$(docker inspect --format '{{.State.Running}}' "$container")" != true ]; then
            break
        fi
        trials=$((trials - 1))
        sleep 1
    done
    printf 'Timed out waiting for %s. Evidence: %s\n' "$endpoint" "$work" >&2
    return 1
}
await_url 180 "$west_management/management/v1/capabilities"
await_url 45 "$east_management/management/v1/capabilities"

# Let the kernel allocate a test port. It is used only by this local Studio.
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
web/studio/.build/studiod -listen "127.0.0.1:$port" -runtime "$west_management" -runtime "$east_management" >"$work/studio.log" 2>&1 &
studio_pid=$!
origin="http://127.0.0.1:$port"
await_url 15 "$origin/studio/v1/capabilities"

WF_STUDIO_TRACE_CLOCK_ORIGIN="$origin" WF_STUDIO_TRACE_CLOCK_WEST="$west_game" \
    WF_STUDIO_TRACE_CLOCK_ARTIFACTS="$work" "${NPM:-npm}" --prefix web/studio run e2e
