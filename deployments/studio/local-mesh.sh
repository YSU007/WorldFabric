#!/bin/sh
set -eu

if ! command -v etcd >/dev/null; then
    printf '%s\n' 'Install etcd and put it on PATH.' >&2
    exit 1
fi

work_dir=$(mktemp -d)
pids=''
cleanup() {
    for pid in $pids; do
        kill "$pid" 2>/dev/null || true
    done
    for pid in $pids; do
        wait "$pid" 2>/dev/null || true
    done
    rm -rf "$work_dir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

studio_port=${STUDIO_MESH_PORT:-8090}
coordinator=http://127.0.0.1:8240
storage=http://127.0.0.1:8239
storage_peer=http://127.0.0.1:8241
west=http://127.0.0.1:8251
east=http://127.0.0.1:8252
config=${WF_STUDIO_MESH_CONFIG:-deployments/mesh/config.json}
motion_flag=''
if [ "${WF_STUDIO_MANAGEMENT_MOTION:-0}" = 1 ]; then
    motion_flag='-management-motion-events'
fi
trace_flag=''
if [ "${WF_STUDIO_MANAGEMENT_TRACES:-0}" = 1 ]; then
    trace_flag='-management-traces'
fi

# The script supplies its own temporary data and never attaches to servers
# already using these ports.
for port in "$studio_port" 8239 8240 8241 8251 8252 8261 8262 8263 8264 8270; do
    if nc -z -w 1 127.0.0.1 "$port" 2>/dev/null; then
        printf 'Studio mesh port %s is already in use\n' "$port" >&2
        exit 1
    fi
done

for command in coordinatord worldd gatewayd; do
    "${GO:-go}" build -o "$work_dir/$command" "./cmd/$command"
done
start() {
    label=$1
    shift
    "$@" >"$work_dir/$label.log" 2>&1 &
    latest_pid=$!
    pids="$latest_pid $pids"
}
ready() {
    label=$1
    endpoint=$2
    pid=$3
    tries=0
    until curl --silent --fail --max-time 1 "$endpoint" >/dev/null; do
        tries=$((tries + 1))
        if ! kill -0 "$pid" 2>/dev/null || [ "$tries" -ge 60 ]; then
            cat "$work_dir/$label.log" >&2
            exit 1
        fi
        sleep .25
    done
}
start etcd etcd --name studio --data-dir "$work_dir/etcd" --log-level warn \
    --listen-client-urls "$storage" --advertise-client-urls "$storage" \
    --listen-peer-urls "$storage_peer" --initial-advertise-peer-urls "$storage_peer" \
    --initial-cluster "studio=$storage_peer"
ready etcd "$storage/health" "$latest_pid"
start coordinator "$work_dir/coordinatord" -config "$config" -listen "${coordinator#http://}" -id-file "$work_dir/entity-id" \
    -management-listen 127.0.0.1:8264 ${trace_flag:+"$trace_flag"}
ready coordinator "$coordinator/healthz" "$latest_pid"

start west "$work_dir/worldd" -mesh "$config" -node west -listen "${west#http://}" \
    -directory "$coordinator" -store "$storage" -management-listen 127.0.0.1:8261 ${trace_flag:+"$trace_flag"} ${motion_flag:+"$motion_flag"}
west_pid=$latest_pid
start east "$work_dir/worldd" -mesh "$config" -node east -listen "${east#http://}" \
    -directory "$coordinator" -store "$storage" -management-listen 127.0.0.1:8262 ${trace_flag:+"$trace_flag"} ${motion_flag:+"$motion_flag"}
ready west "$west/readyz" "$west_pid"
ready east "$east/readyz" "$latest_pid"

start gateway "$work_dir/gatewayd" -mesh "$config" -worlds "$west,$east" -listen 127.0.0.1:8270 \
    -join-token worldfabric-studio-local -npc="${WF_STUDIO_MESH_NPC:-true}" -retain-remote-regions -management-listen 127.0.0.1:8263 ${trace_flag:+"$trace_flag"}
ready gateway http://127.0.0.1:8270/healthz "$latest_pid"
start studio web/studio/.build/studiod -listen "127.0.0.1:$studio_port" \
    -runtime http://127.0.0.1:8261 -runtime http://127.0.0.1:8262 \
    -gateway-management http://127.0.0.1:8263 -coordinator-management http://127.0.0.1:8264
ready studio "http://127.0.0.1:$studio_port/studio/v1/capabilities" "$latest_pid"
printf 'Studio http://127.0.0.1:%s\nGame Gateway http://127.0.0.1:8270\n' "$studio_port"
wait "$latest_pid"
