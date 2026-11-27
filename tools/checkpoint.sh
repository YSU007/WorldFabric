#!/bin/sh
set -eu
umask 077

usage() {
    cat >&2 <<'USAGE'
Usage:
  tools/checkpoint.sh save ENDPOINT NEW_CHECKPOINT_DIR
  tools/checkpoint.sh verify SNAPSHOT
  tools/checkpoint.sh restore SNAPSHOT NEW_DATA_DIR NAME PEER_URLS INITIAL_CLUSTER CLUSTER_TOKEN [--bump-revision N]
USAGE
    exit 2
}

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

work=
reserved=
cleanup() {
    if [ -n "$work" ]; then
        rm -rf "$work"
    fi
    if [ -n "$reserved" ]; then
        rmdir "$reserved" 2>/dev/null || :
    fi
}
trap cleanup 0
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

ctl=${ETCDCTL:-etcdctl}
utl=${ETCDUTL:-etcdutl}

absolute_path() {
    [ -n "$1" ] || fail 'A nonempty path is required.'
    case "$1" in
        /*) supplied=$1 ;;
        *) supplied=$PWD/$1 ;;
    esac
    base=$(basename "$supplied")
    case "$base" in
        .|..|/) fail 'Use a named path within an existing parent directory.' ;;
    esac
    # Keep publish and staging directories on the same filesystem.
    parent=$(CDPATH= cd -P "$(dirname "$supplied")" && pwd -P) ||
        fail "Parent directory does not exist: $supplied"
    printf '%s/%s\n' "$parent" "$base"
}

require_new() {
    [ ! -e "$1" ] && [ ! -L "$1" ] || fail "Destination already exists: $1"
}

require_snapshot() {
    [ -f "$1" ] && [ -r "$1" ] || fail "Readable snapshot required: $1"
}

verify_into() {
    "$utl" snapshot status "$1" --write-out=json > "$2/status.json"
    # Restoring into disposable offline storage verifies the snapshot hash.
    "$utl" snapshot restore "$1" --data-dir="$2/verification"
}

[ "$#" -gt 0 ] || usage
action=$1
shift
case "$action" in
    save)
        [ "$#" -eq 2 ] || usage
        endpoint=$1
        case "$endpoint" in
            *,*) fail 'Snapshot save requires one etcd client endpoint.' ;;
            http://?*|https://?*) ;;
            *) fail 'An http(s) etcd client endpoint is required.' ;;
        esac
        target=$(absolute_path "$2")
        require_new "$target"
        work=$(mktemp -d "$(dirname "$target")/.dwe-checkpoint.XXXXXX")
        "$ctl" --endpoints="$endpoint" --dial-timeout=5s \
            --command-timeout="${CHECKPOINT_TIMEOUT:-5m}" snapshot save "$work/snapshot.db"
        verify_into "$work/snapshot.db" "$work"
        mkdir -m 700 "$target"
        reserved=$target
        mv "$work/status.json" "$target/status.json"
        mv "$work/snapshot.db" "$target/snapshot.db"
        reserved=
        printf '%s\n' "$target/snapshot.db"
        ;;
    verify)
        [ "$#" -eq 1 ] || usage
        snapshot=$(absolute_path "$1")
        require_snapshot "$snapshot"
        work=$(mktemp -d "${TMPDIR:-/tmp}/dwe-checkpoint.XXXXXX")
        verify_into "$snapshot" "$work"
        cat "$work/status.json"
        ;;
    restore)
        [ "$#" -eq 6 ] || [ "$#" -eq 8 ] || usage
        snapshot=$(absolute_path "$1")
        target=$(absolute_path "$2")
        name=$3
        peers=$4
        cluster=$5
        token=$6
        shift 6
        require_snapshot "$snapshot"
        require_new "$target"
        [ -n "$name" ] && [ -n "$peers" ] && [ -n "$cluster" ] && [ -n "$token" ] ||
            fail 'NAME, PEER_URLS, INITIAL_CLUSTER and CLUSTER_TOKEN are required.'
        if [ "$#" -ne 0 ]; then
            [ "$1" = --bump-revision ] || usage
            case "$2" in
                ''|*[!0-9]*) fail 'Revision bump must be a positive integer.' ;;
                *[1-9]*) ;;
                *) fail 'Revision bump must be a positive integer.' ;;
            esac
            set -- "--bump-revision=$2" --mark-compacted
        fi
        work=$(mktemp -d "$(dirname "$target")/.dwe-restore.XXXXXX")
        "$utl" snapshot restore "$snapshot" --data-dir="$work/data" \
            --name="$name" --initial-advertise-peer-urls="$peers" \
            --initial-cluster="$cluster" --initial-cluster-token="$token" "$@"
        [ -d "$work/data/member/wal" ] && [ -f "$work/data/member/snap/db" ] ||
            fail 'Restore did not create expected member data.'
        mkdir -m 700 "$target"
        reserved=$target
        mv "$work/data/member" "$target/member"
        reserved=
        printf '%s\n' "$target"
        ;;
    *)
        usage
        ;;
esac
