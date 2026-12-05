#!/bin/sh
set -eu

umask 077
work=$(mktemp -d "${TMPDIR:-/tmp}/worldfabric-production-e2e.XXXXXXXX")
pids=""
cleanup() {
  code=$?
  trap - EXIT HUP INT TERM
  for child in $pids; do kill "$child" 2>/dev/null || true; done
  for child in $pids; do wait "$child" 2>/dev/null || true; done
  if [ "$code" -ne 0 ]; then
    for log in "$work"/*.log; do
      if [ -f "$log" ]; then tail -n 50 "$log" >&2; fi
    done
  fi
  rm -rf "$work"
  exit "$code"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

cat >"$work/authority.cnf" <<'OPENSSL'
[req]
distinguished_name = authority_name
x509_extensions = authority
[authority_name]
CN = WorldFabric-test-CA
[authority]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash
OPENSSL
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -x509 -sha256 -days 1 \
  -config "$work/authority.cnf" -subj /CN=WorldFabric-test-CA -keyout "$work/ca.key" -out "$work/ca.pem" 2>"$work/tls.log"
cat >"$work/extensions" <<'OPENSSL'
[server]
subjectAltName = IP:127.0.0.1
extendedKeyUsage = serverAuth
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
authorityKeyIdentifier = keyid,issuer
[peer]
extendedKeyUsage = clientAuth
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
authorityKeyIdentifier = keyid,issuer
OPENSSL
for leaf in server operator viewer tester maintainer administrator quota-operator quota-viewer upstream; do
  usage=peer
  if [ "$leaf" = server ]; then usage=server; fi
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$leaf" \
    -keyout "$work/$leaf.key" -out "$work/$leaf.req" 2>>"$work/tls.log"
  openssl x509 -req -sha256 -days 1 -CA "$work/ca.pem" -CAkey "$work/ca.key" -CAcreateserial \
    -extfile "$work/extensions" -extensions "$usage" -in "$work/$leaf.req" -out "$work/$leaf.pem" 2>>"$work/tls.log"
done

a_port=${WF_STUDIO_PRODUCTION_ALPHA_PORT:-8094}
b_port=${WF_STUDIO_PRODUCTION_BETA_PORT:-8095}
studio_port=${WF_STUDIO_PRODUCTION_PORT:-8096}
c_port=${WF_STUDIO_PRODUCTION_GAMMA_PORT:-8097}
node - "$work" "$a_port" "$b_port" "$c_port" <<'JS'
const fs = require('node:fs')
const { createHash, randomBytes, X509Certificate } = require('node:crypto')
const [directory, alphaPort, betaPort, gammaPort] = process.argv.slice(2)
const file = (name) => directory + '/' + name
const save = (name, data) => fs.writeFileSync(file(name), typeof data === 'string' ? data : JSON.stringify(data))
// Give the quota scenario its own upstream request budget on the same Runtime.
const endpoints = [
  ['alpha', 'Alpha Runtime', alphaPort, 'example'],
  ['beta', 'Beta Runtime', betaPort, 'example'],
  ['gamma', 'Gamma Runtime', gammaPort, 'gamma-world'],
  ['quota', 'Quota Runtime', alphaPort, 'example'],
]
const access = new Map()
const connections = endpoints.map(([id, label, port, world]) => {
  const token = randomBytes(32).toString('hex')
  save(id + '.token', token)
  const endpoint = id === 'quota' ? 'alpha' : id
  const principals = access.get(endpoint) ?? []
  principals.push({ id, role: 'Developer', tokenSha256: createHash('sha256').update(token).digest('hex'), worlds: [world] })
  access.set(endpoint, principals)
  return { id, label, origin: 'https://127.0.0.1:' + port, tokenFile: file(id + '.token'),
    caFile: file('ca.pem'), certFile: file('upstream.pem'), keyFile: file('upstream.key') }
})
for (const [endpoint, principals] of access) {
  save(endpoint + '.access', { principals })
}

const roles = {
  operator: 'Developer', viewer: 'Viewer', tester: 'Tester', maintainer: 'Operator', administrator: 'Administrator',
  'quota-operator': 'Operator', 'quota-viewer': 'Viewer',
}
const readConnections = {
  operator: ['alpha', 'beta', 'gamma'],
  'quota-operator': ['quota'], 'quota-viewer': ['quota'],
}
const principals = Object.entries(roles).map(([id, role]) => ({
  id, role,
  certificateSha256: new X509Certificate(fs.readFileSync(file(id + '.pem'))).fingerprint256.replaceAll(':', ''),
  connections: readConnections[id] ?? ['alpha'],
}))
save('studio.json', { certFile: file('server.pem'), keyFile: file('server.key'), clientCaFile: file('ca.pem'), connections, principals })
JS

"${GO:-go}" build -o "$work/worldd" ./cmd/worldd
start() {
  log=$1
  shift
  "$@" > "$work/$log.log" 2>&1 &
  child=$!
  pids="$pids $child"
}
wait_https() {
  check_url=$1
  identity=$2
  attempts=0
  while kill -0 "$child" 2>/dev/null && [ "$attempts" -lt 120 ]; do
    if curl -fsS --cacert "$work/ca.pem" --cert "$work/$identity.pem" --key "$work/$identity.key" "$check_url" >/dev/null 2>&1; then
      return
    fi
    attempts=$((attempts + 1))
    sleep 0.1
  done
  return 1
}

start alpha "$work/worldd" -management-listen "127.0.0.1:$a_port" -management-mode production \
  -management-access-file "$work/alpha.access" -management-cert-file "$work/server.pem" \
  -management-key-file "$work/server.key" -management-client-ca-file "$work/ca.pem"
start beta "$work/worldd" -management-listen "127.0.0.1:$b_port" -management-mode production \
  -management-access-file "$work/beta.access" -management-cert-file "$work/server.pem" \
  -management-key-file "$work/server.key" -management-client-ca-file "$work/ca.pem"
start gamma "$work/worldd" -example-world gamma-world -management-listen "127.0.0.1:$c_port" -management-mode production \
  -management-access-file "$work/gamma.access" -management-cert-file "$work/server.pem" \
  -management-key-file "$work/server.key" -management-client-ca-file "$work/ca.pem"
start studio web/studio/.build/studiod -listen "127.0.0.1:$studio_port" -production-config "$work/studio.json"
origin="https://127.0.0.1:$studio_port"
wait_https "$origin/studio/v1/capabilities?connection=alpha" operator
wait_https "$origin/studio/v1/capabilities?connection=beta" operator
wait_https "$origin/studio/v1/capabilities?connection=gamma" operator
if curl -fsS --cacert "$work/ca.pem" "$origin/studio/v1/capabilities" > /dev/null 2>&1; then
  printf '%s\n' 'Production Studio accepted a connection without a client certificate' >&2
  exit 1
fi
external_query() {
  "${PYTHON:-python3}" examples/management_client/query.py "$1" --ca "$work/ca.pem" \
    --cert "$work/upstream.pem" --key "$work/upstream.key" --bearer-file "$2"
}
external_query "https://127.0.0.1:$a_port" "$work/alpha.token" >"$work/alpha-external.json"
external_query "https://127.0.0.1:$b_port" "$work/beta.token" >"$work/beta-external.json"
external_query "https://127.0.0.1:$c_port" "$work/gamma.token" >"$work/gamma-external.json"
if external_query "https://127.0.0.1:$b_port" "$work/alpha.token" >"$work/cross-external.out" 2>"$work/cross-external.json"; then
  printf '%s\n' 'Management accepted the other instance credential' >&2
  exit 1
fi
"${PYTHON:-python3}" - "$work" <<'PYTHON'
import json
from pathlib import Path
import sys

directory = Path(sys.argv[1])
reports = [json.loads((directory / f"{label}-external.json").read_text()) for label in ("alpha", "beta", "gamma")]
for report in reports:
    scope = report["capabilities"]
    snapshot = report["snapshot"]
    assert snapshot["instanceId"] == scope["instanceId"]
    assert snapshot["worldId"] == scope["worldId"]
    assert snapshot["entities"] and all(row["id"].isdecimal() for row in snapshot["entities"])
    if scope.get("eventSources"):
        assert report["events"]["sourceId"] == scope["eventSources"][0]
scopes = [report["capabilities"] for report in reports]
assert len({scope["instanceId"] for scope in scopes}) == len(scopes)
assert [scope["worldId"] for scope in scopes] == ["example", "example", "gamma-world"]
refusal = json.loads((directory / "cross-external.json").read_text())
assert refusal["status"] == 401 and refusal["failure"]["code"] == "unauthenticated"
print("External Python client verified independent mTLS Runtime scopes and instance credential rejection")
PYTHON
WF_STUDIO_PRODUCTION_FIXTURE="$work" WF_STUDIO_PRODUCTION_ORIGIN="$origin" \
  "${NPM:-npm}" --prefix web/studio run e2e
