#!/bin/sh
set -eu

# At the standard cadence the ring can replace this trace before the time
# limit. Pace the isolated workload to verify the time limit independently.
config=$(mktemp "${TMPDIR:-/tmp}/worldfabric-trace-retention.XXXXXXXX")
trap 'rm -f "$config"' EXIT
node - "$config" <<'JS'
const { readFileSync, writeFileSync } = require('node:fs')
const mesh = JSON.parse(readFileSync('deployments/mesh/config.json', 'utf8'))
mesh.tick_interval = 2_000_000_000
writeFileSync(process.argv[2], JSON.stringify(mesh), { mode: 0o600 })
JS
WF_STUDIO_MESH_CONFIG="$config" WF_STUDIO_MESH_E2E=1 WF_STUDIO_TRACE_RETENTION_E2E=1 \
    "${NPM:-npm}" --prefix web/studio run e2e
