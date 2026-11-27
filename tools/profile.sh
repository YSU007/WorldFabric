#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    printf 'Usage: %s NEW_OUTPUT_DIR\n' "$0" >&2
    exit 2
fi

case "$1" in
    "") printf 'An output directory is required.\n' >&2; exit 2 ;;
    /*) requested=$1 ;;
    *) requested="$(pwd -P)/$1" ;;
esac

repo=$(CDPATH= cd "$(dirname "$0")/.." && pwd -P)
cd "$repo"
bench=${DWE_PROFILE_BENCHTIME:-1s}
trace_bench=${DWE_TRACE_BENCHTIME:-250ms}
revision=$(git rev-parse HEAD)
source_status=$(git --no-optional-locks status --porcelain)
umask 077
if ! mkdir "$requested"; then
    printf 'Use a new output directory whose parent already exists.\n' >&2
    exit 1
fi
output=$(CDPATH= cd "$requested" && pwd -P)
binary="$output/world.test"
benchmarks='^Benchmark(StableAOI|Tick1024Movers)$'

{
    date -u '+utc=%Y-%m-%dT%H:%M:%SZ'
    uname -srm
    go version
    printf 'commit=%s\nbench=%s\ntrace_bench=%s\npattern=%s\n' "$revision" "$bench" "$trace_bench" "$benchmarks"
    printf 'working_tree_status:\n%s\n' "$source_status"
} > "$output/metadata.txt"

go test -c -o "$binary" ./engine/world

run_profile() {
    name=$1
    shift
    "$binary" -test.run='^$' -test.bench="$benchmarks" -test.benchtime="$bench" \
        -test.benchmem "$@" > "$output/$name.bench.txt"
    go tool pprof -top "$binary" "$output/$name.pprof" > "$output/$name.top.txt"
}

run_profile cpu -test.cpuprofile="$output/cpu.pprof"
run_profile heap -test.memprofilerate=1 -test.memprofile="$output/heap.pprof"
run_profile mutex -test.mutexprofilefraction=1 -test.mutexprofile="$output/mutex.pprof"
run_profile block -test.blockprofilerate=1 -test.blockprofile="$output/block.pprof"

"$binary" -test.run='^$' -test.bench="$benchmarks" -test.benchtime="$trace_bench" \
    -test.benchmem -test.trace="$output/runtime.trace" > "$output/trace.bench.txt"
go tool trace -pprof=sched "$output/runtime.trace" > "$output/scheduler.pprof"
go tool pprof -top "$binary" "$output/scheduler.pprof" > "$output/scheduler.top.txt"
printf 'Profiles and decoded summaries saved in %s\n' "$output"
