#!/bin/sh
set -eu

umask 077
work=$(mktemp -d)
network=wf-studio-remote-$(basename "$work" | tr -cd '[:alnum:]')
runtime="$network-runtime"
studio="$network-studio"
viewer="$network-viewer"
containers=''
network_created=false
cleanup() {
    status=$?
    trap - EXIT INT TERM
    for container in $containers; do
        if [ "$status" -ne 0 ]; then
            docker exec "$container" cat /tmp/studio-service.log >&2 2>/dev/null || true
        fi
        docker rm -f "$container" >/dev/null 2>&1 || true
    done
    if [ "$network_created" = true ]; then
        docker network rm "$network" >/dev/null 2>&1 || true
    fi
    rm -rf "$work"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

image=python:3.13-alpine
arch=$(docker image inspect --format '{{.Architecture}}' "$image")
case "$arch" in
    amd64|arm64) ;;
    *) printf 'Unsupported Docker image architecture %s\n' "$arch" >&2; exit 1 ;;
esac
mkdir "$work/runtime" "$work/studio" "$work/viewer"
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 "${GO:-go}" build -trimpath -o "$work/runtime/worldd" ./cmd/worldd
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 "${GO:-go}" build -trimpath -o "$work/studio/studiod" ./cmd/studiod
cp -R web/studio/dist "$work/studio/dist"

docker network create --internal "$network" >/dev/null
network_created=true
for container in "$runtime" "$studio" "$viewer"; do
    created=$(docker run -d --pull=never --network "$network" --cap-drop=ALL --security-opt=no-new-privileges \
        --user "$(id -u):$(id -g)" --name "$container" "$image" sleep 180)
    containers="$containers $created"
done
address() {
    docker inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"
}
runtime_ip=$(address "$runtime")
studio_ip=$(address "$studio")
viewer_ip=$(address "$viewer")

openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 \
    -subj /CN=WorldFabric-remote-fixture -addext basicConstraints=critical,CA:TRUE \
    -addext keyUsage=critical,keyCertSign,cRLSign -addext subjectKeyIdentifier=hash -keyout "$work/ca.key" -out "$work/ca.pem" 2>"$work/tls.log"
leaf() {
    file=$1
    usage=$2
    cert_name=$(basename "$file")
    printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=%s\nauthorityKeyIdentifier=keyid,issuer\n' "$usage" >"$work/ext"
    if [ "$#" -eq 3 ]; then printf 'subjectAltName=IP:%s\n' "$3" >>"$work/ext"; fi
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$cert_name" \
        -keyout "$file.key" -out "$work/leaf.csr" 2>>"$work/tls.log"
    openssl x509 -req -sha256 -days 1 -CA "$work/ca.pem" -CAkey "$work/ca.key" -CAcreateserial \
        -in "$work/leaf.csr" -extfile "$work/ext" -out "$file.pem" 2>>"$work/tls.log"
}
leaf "$work/runtime/server" serverAuth "$runtime_ip"
leaf "$work/studio/server" serverAuth "$studio_ip"
leaf "$work/studio/upstream" clientAuth
leaf "$work/viewer/viewer" clientAuth
for role in runtime studio viewer; do cp "$work/ca.pem" "$work/$role/ca.pem"; done

python3 - "$work" "$runtime_ip" <<'PY'
import hashlib
import json
import secrets
import ssl
import sys
from pathlib import Path

root, runtime_ip = Path(sys.argv[1]), sys.argv[2]
token = secrets.token_hex(32)
(root / 'studio/upstream.token').write_text(token)
access = {'principals': [{'id': 'upstream', 'role': 'Viewer', 'worlds': ['example'],
                          'tokenSha256': hashlib.sha256(token.encode()).hexdigest()}]}
(root / 'runtime/access.json').write_text(json.dumps(access))
viewer_der = ssl.PEM_cert_to_DER_cert((root / 'viewer/viewer.pem').read_text())
config = {'certFile': '/fixture/server.pem', 'keyFile': '/fixture/server.key',
          'clientCaFile': '/fixture/ca.pem',
          'connections': [{'id': 'remote', 'label': 'Remote Runtime',
                           'origin': f'https://{runtime_ip}:8443', 'caFile': '/fixture/ca.pem',
                           'tokenFile': '/fixture/upstream.token', 'certFile': '/fixture/upstream.pem',
                           'keyFile': '/fixture/upstream.key'}],
          'principals': [{'id': 'viewer', 'role': 'Viewer', 'connections': ['remote'],
                          'certificateSha256': hashlib.sha256(viewer_der).hexdigest()}]}
(root / 'studio/studio.json').write_text(json.dumps(config))
PY
for role in runtime studio viewer; do
    docker cp -a "$work/$role" "$network-$role:/fixture"
done
docker exec -d "$runtime" sh -c 'exec /fixture/worldd -management-listen "$1:8443" -management-mode production \
    -management-access-file /fixture/access.json -management-cert-file /fixture/server.pem \
    -management-key-file /fixture/server.key -management-client-ca-file /fixture/ca.pem >/tmp/studio-service.log 2>&1' remote "$runtime_ip"
docker exec -d "$studio" sh -c 'exec /fixture/studiod -listen "$1:8444" -assets /fixture/dist \
    -production-config /fixture/studio.json >/tmp/studio-service.log 2>&1' remote "$studio_ip"
docker exec -i "$viewer" python3 - "$runtime_ip" "$studio_ip" "$viewer_ip" <<'PY'
import ipaddress
import json
import ssl
import sys
import time
import urllib.error
import urllib.request

runtime_ip, studio_ip, viewer_ip = sys.argv[1:]
addresses = {ipaddress.ip_address(ip) for ip in (runtime_ip, studio_ip, viewer_ip)}
assert len(addresses) == 3 and all(not ip.is_loopback for ip in addresses)

def client(identity):
    tls = ssl.create_default_context(cafile='/fixture/ca.pem')
    if identity:
        tls.load_cert_chain('/fixture/viewer.pem', '/fixture/viewer.key')
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=tls))

def expect_status(http, request, status):
    try:
        with http.open(request, timeout=3) as response:
            raise AssertionError(f'Request unexpectedly returned {response.status}')
    except urllib.error.HTTPError as error:
        assert error.code == status, (error.code, status)

origin = f'https://{studio_ip}:8444'
capabilities_url = f'{origin}/studio/v1/capabilities?connection=remote'
authenticated = client(True)
deadline = time.monotonic() + 20
while True:
    try:
        with authenticated.open(capabilities_url, timeout=3) as response:
            capabilities = json.load(response)
        break
    except urllib.error.URLError as error:
        if isinstance(error.reason, ssl.SSLCertVerificationError) or time.monotonic() >= deadline:
            raise
        time.sleep(.2)
assert capabilities['studioMode'] == 'production' and capabilities['connectionId'] == 'remote'
assert capabilities['worldId'] == 'example' and capabilities['instanceId']
with authenticated.open(origin, timeout=3) as response:
    assert b'assets/index-' in response.read()
expect_status(authenticated, urllib.request.Request(f'{origin}/studio/v1/chaos/run?connection=remote',
              data=b'{}', headers={'Origin': origin, 'Content-Type': 'application/json'}), 403)
expect_status(authenticated, f'https://{runtime_ip}:8443/management/v1/capabilities', 401)
try:
    with client(False).open(capabilities_url, timeout=3):
        raise AssertionError('Studio accepted a client without a certificate')
except (ssl.SSLError, urllib.error.URLError) as error:
    tls_error = error.reason if isinstance(error, urllib.error.URLError) else error
    assert isinstance(tls_error, ssl.SSLError) and tls_error.reason == "TLSV13_ALERT_CERTIFICATE_REQUIRED", error
print('Remote Production verified across three isolated non-loopback containers')
print('Viewer read the packaged application and real Runtime capabilities; Chaos, missing upstream bearer, and missing browser certificate were rejected')
PY
