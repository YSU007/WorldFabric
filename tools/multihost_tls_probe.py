#!/usr/bin/env python3
"""Audit the TLS roles on the disposable local multi-host test bridge."""

import argparse
from io import StringIO
import json
from pathlib import Path
import re
import socket
import ssl
import subprocess
import tempfile
import time
from urllib.error import URLError
from urllib.parse import urlsplit
from uuid import uuid4

from gateway_recovery_acceptance import Client, ZERO, read_private, timed_probe, verify_gateway_scope
from multihost_tls_fixture import HOST_FAULT_GROUPS, HOST_GROUP_GATEWAYS
from remote_acceptance import (
    StoreAudit, Worker, base_url, cell_center, endpoint_ips, positive_int, proxyless_env, request,
    verify_metrics_identity, witness,
)


AUDIT = Path("/audit")
BIN = Path("/fixture/bin")
SUFFIX = ".dwe.example"
STORES = tuple(f"https://etcd-{letter}{SUFFIX}:2379" for letter in "abc")
CELLS = {"west": "west", "east": "east", "spare-west": "west"}
HTTP_CA = AUDIT / "http-ca.pem"
STORE_CA = AUDIT / "store-ca.pem"
RAFT_CA = AUDIT / "raft-ca.pem"
CLIENT_CERT = AUDIT / "store-client.pem"
CLIENT_KEY = AUDIT / "store-client.key"
CERTIFICATE_ALERTS = {
    "SSLV3_ALERT_HANDSHAKE_FAILURE", "SSLV3_ALERT_BAD_CERTIFICATE",
    "TLSV1_ALERT_CERTIFICATE_REQUIRED", "TLSV13_ALERT_CERTIFICATE_REQUIRED",
}
MAX_UINT64 = (1 << 64) - 1


class ProbeError(ValueError):
    """A probe rejection with a locally generated diagnostic."""


def diagnostic(error):
    if isinstance(error, URLError):
        reason = error.reason
        if isinstance(reason, ssl.SSLCertVerificationError):
            return f"TLS certificate verification code {reason.verify_code}"
        if isinstance(reason, OSError):
            return type(reason).__name__
    return str(error) if isinstance(error, ProbeError) else type(error).__name__


def origin(role, port=8443):
    return f"https://{role}{SUFFIX}:{port}"


def parse_stores(value):
    endpoints = tuple(value.split(","))
    if not 2 <= len(endpoints) <= len(STORES) or len(set(endpoints)) != len(endpoints) or set(endpoints) - set(STORES):
        raise argparse.ArgumentTypeError("expected two or three distinct fixture etcd client origins")
    return endpoints


def resolved(endpoints):
    result = {}
    used = set()
    for endpoint in endpoints:
        ips = endpoint_ips(endpoint, local=False)
        if len(ips) != 1:
            raise ProbeError("a fixture role does not have one address")
        ip, = ips
        if ip.version != 4 or not ip.is_private or ip in used:
            raise ProbeError("fixture roles must use distinct private bridge IPv4 addresses")
        used.add(ip)
        result[endpoint] = str(ip)
    return result


def etcdctl(endpoints, action, timeout):
    cmd = [
        str(BIN / "etcdctl"), "--endpoints=" + ",".join(endpoints), "--cacert=" + str(STORE_CA),
        "--cert=" + str(CLIENT_CERT), "--key=" + str(CLIENT_KEY), "--write-out=json",
        "--dial-timeout=2s", "--command-timeout=3s", "endpoint", action,
    ]
    done = subprocess.run(cmd, env=proxyless_env(), capture_output=True, timeout=min(timeout, 5))
    if done.returncode or len(done.stdout) > 256 << 10:
        raise ProbeError(f"authenticated etcdctl endpoint {action} failed")
    return json.loads(done.stdout)


def uint64(value):
    return positive_int(value) and value <= MAX_UINT64


def exact_endpoints(rows, field, endpoints):
    if not isinstance(rows, list) or len(rows) != len(endpoints) or any(not isinstance(row, dict) for row in rows):
        raise ProbeError("incomplete endpoint evidence")
    names = [row.get(field) for row in rows]
    if any(not isinstance(name, str) for name in names) or set(names) != set(endpoints):
        raise ProbeError("endpoint evidence does not match the fixture addresses")
    return {row[field]: row for row in rows}


def quorum_result(endpoints, statuses, health, addresses):
    by_address = exact_endpoints(statuses, "Endpoint", endpoints)
    checks = exact_endpoints(health, "endpoint", endpoints)
    members = {}
    clusters = set()
    leaders = set()
    for endpoint in endpoints:
        if checks[endpoint].get("health") is not True or checks[endpoint].get("error"):
            raise ProbeError("a listed voter does not serve linearizable health")
        status = by_address[endpoint]["Status"]
        header = status["header"]
        cluster, member, leader = header["cluster_id"], header["member_id"], status["leader"]
        if not all(uint64(value) for value in (cluster, member, leader)) or status.get("isLearner", False) is not False:
            raise ProbeError("invalid etcd voter status")
        clusters.add(cluster)
        leaders.add(leader)
        if member in members:
            raise ProbeError("distinct etcd endpoints reported the same member")
        members[member] = endpoint
    if len(clusters) != 1 or len(leaders) != 1:
        raise ProbeError("etcd voters disagree about cluster or current leader")
    cluster, = clusters
    leader, = leaders
    if leader not in members:
        raise ProbeError("the observed leader is absent from the listed live voters")
    return {"cluster_id": str(cluster), "leader_id": str(leader), "leader_endpoint": members[leader],
            "endpoints": list(endpoints), "member_ids": {endpoint: str(member) for member, endpoint in members.items()},
            "resolved": addresses, "linearizable_health": list(endpoints)}


def wait_for(label, check, duration=20):
    deadline = time.monotonic() + duration
    last = "deadline reached"
    while time.monotonic() < deadline:
        try:
            return check(deadline)
        except (OSError, URLError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
            last = diagnostic(error)
        if time.monotonic() + 0.2 >= deadline:
            break
        time.sleep(0.2)
    raise ProbeError(f"{label} did not converge ({last})")


def remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError("audit deadline reached")
    return seconds


def quorum(endpoints):
    def check(deadline):
        addresses = resolved(endpoints)
        health = etcdctl(endpoints, "health", remaining(deadline))
        statuses = etcdctl(endpoints, "status", remaining(deadline))
        return quorum_result(endpoints, statuses, health, addresses)

    return wait_for("authenticated etcd quorum", check)


def connect_tls(endpoint, ip, ca, *, server_name=None, identity=None, tls12=False):
    origin_url = urlsplit(endpoint)
    tls = ssl.create_default_context(cafile=str(ca))
    if tls12:
        tls.minimum_version = tls.maximum_version = ssl.TLSVersion.TLSv1_2
    if identity is not None:
        tls.load_cert_chain(*map(str, identity))
    with socket.create_connection((ip, origin_url.port), timeout=2) as raw:
        with tls.wrap_socket(raw, server_hostname=server_name or origin_url.hostname) as secure:
            return secure.version()


def require_client_cert(endpoint, ip, ca):
    try:
        connect_tls(endpoint, ip, ca, tls12=True)
    except ssl.SSLCertVerificationError:
        raise ProbeError(f"server CA or TLS hostname did not verify at {endpoint}") from None
    except ssl.SSLError as error:
        if error.reason in CERTIFICATE_ALERTS:
            return error.reason
        raise ProbeError(f"no-client TLS probe failed for a different reason at {endpoint}") from None
    raise ProbeError(f"authority listener accepted TLS without a client certificate at {endpoint}")


def require_dns_san(endpoint, ip):
    try:
        connect_tls(endpoint, ip, HTTP_CA, server_name=ip)
    except ssl.SSLCertVerificationError as error:
        # OpenSSL distinguishes hostname/IP mismatch from untrusted issuers.
        if error.verify_code in (62, 64):
            return True
        raise ProbeError(f"direct-IP TLS verification failed for a reason other than SAN at {endpoint}") from None
    raise ProbeError(f"DNS-only ingress certificate accepted its direct IP as a SAN at {endpoint}")


def preflight(mesh, workers, join_token, deadline):
    assignments = {item["node"]: (item["cell"], item["bounds"], item.get("zone", ""))
                   for item in mesh["assignments"]}
    expected = {worker.node: (worker.cell, worker.endpoint) for worker in workers}
    snapshot = None
    for worker in workers:
        request(worker.endpoint, "/readyz", limit=4096, timeout=min(2, remaining(deadline)))
        discovery = json.loads(request(worker.endpoint, "/internal/v3/discover", mesh["secret"], {},
                                       limit=1 << 20, timeout=min(2, remaining(deadline))))
        topology = discovery["topology"]
        if (not positive_int(topology.get("version")) or topology.get("bounds") != mesh["bounds"]
                or topology.get("durable_sticky_ownership", False) is not False
                or len(topology["assignments"]) != len(assignments)
                or {item["node"]: (item["cell"], item["bounds"], item.get("zone", ""))
                    for item in topology["assignments"]} != assignments):
            raise ProbeError("live geometry or active assignments do not match the isolated fixture")
        members = discovery["members"]
        if len(members) != len(expected) or {item["node"]: (item["cell"], base_url(item["endpoint"]))
                                             for item in members} != expected:
            raise ProbeError("live mesh roster does not match the active and standby aliases")
        current = {"topology_version": topology["version"], "members": {}}
        for item in members:
            boot = item["incarnation"]
            if not isinstance(boot, str) or not boot:
                raise ProbeError("missing live Worker incarnation")
            current["members"][item["node"]] = {"cell": item["cell"], "endpoint": base_url(item["endpoint"]),
                                                "incarnation": boot}
        if snapshot is not None and snapshot != current:
            raise ProbeError("Workers disagree about current mesh membership")
        snapshot = current
        metrics = request(worker.ops, "/metrics", limit=2 << 20, timeout=min(2, remaining(deadline))).decode()
        verify_metrics_identity(metrics, {"world": mesh["world"], "space": mesh["space"], "node": worker.node,
                                          "cell": worker.cell, "incarnation": current["members"][worker.node]["incarnation"]},
                                required=True)
    gateway = origin("gateway")
    request(gateway, "/healthz", limit=4096, timeout=min(2, remaining(deadline)))
    scope = verify_gateway_scope(gateway, join_token, mesh, min(2, remaining(deadline)))
    metrics = request(origin("gateway", 9443), "/metrics", limit=2 << 20, timeout=min(2, remaining(deadline))).decode()
    values = [line for line in metrics.splitlines() if line.startswith("dwe_gateway_sessions ")]
    if len(values) != 1 or not re.fullmatch(r"dwe_gateway_sessions [0-9]+", values[0]):
        raise ProbeError("Gateway native HTTPS diagnostics lack a unique session gauge")
    return {"mesh": snapshot, "gateway_scope": scope, "gateway_sessions": int(values[0].split()[1])}


def mesh_probe():
    mesh = json.loads(read_private(AUDIT / "mesh.json", 1 << 20))
    active = {"west": "west", "east": "east"}
    if (mesh.get("durable_sticky_ownership", False) is not False
            or len(mesh["assignments"]) != len(active)
            or {item["node"]: item["cell"] for item in mesh["assignments"]} != active
            or mesh.get("standby") != [{"cell": "west", "node": "spare-west"}]):
        raise ProbeError("expected coupled ownership and the isolated active/standby layout")
    join_token = read_private(AUDIT / "join-token", 4096).decode().strip()
    if not join_token or any(char.isspace() for char in join_token):
        raise ProbeError("invalid fixture join token file")
    workers = [Worker(node, cell, origin(node), origin(node, 9443), "") for node, cell in CELLS.items()]
    report = quorum(STORES)
    addresses = resolved((*STORES, *(worker.endpoint for worker in workers), origin("gateway")))
    before = wait_for("native HTTPS mesh and Gateway", lambda until: preflight(mesh, workers, join_token, until))
    client_auth = {}
    for endpoint in STORES:
        ip = addresses[endpoint]
        if connect_tls(endpoint, ip, STORE_CA, identity=(CLIENT_CERT, CLIENT_KEY), tls12=True) != "TLSv1.2":
            raise ProbeError("etcd client certificate positive control did not negotiate TLS 1.2")
        peer = endpoint.removesuffix(":2379") + ":2380"
        client_auth[endpoint] = require_client_cert(endpoint, ip, STORE_CA)
        client_auth[peer] = require_client_cert(peer, ip, RAFT_CA)
    san_rejected = {endpoint: require_dns_san(endpoint, addresses[endpoint])
                    for endpoint in (*(worker.endpoint for worker in workers), origin("gateway"))}
    audit = StoreAudit(BIN / "worldctl", {endpoint: [addresses[endpoint]] for endpoint in STORES},
                       ("-store-ca-file", str(STORE_CA), "-store-cert-file", str(CLIENT_CERT),
                        "-store-key-file", str(CLIENT_KEY)))
    with tempfile.TemporaryDirectory(prefix="dwe-native-tls-witness-") as temp:
        handoff = witness(mesh, workers, Path(temp), audit)
    after = preflight(mesh, workers, join_token, time.monotonic() + 10)
    if after != before:
        raise ProbeError("TLS witness changed the live topology, original processes, or Gateway session count")
    return {"quorum": report, "resolved": addresses, "preflight": before, "postflight": after,
            "absent_client_certificate": client_auth, "wrong_hostname_rejected": san_rejected, "witness": handoff}


def gateway_input(role, cell):
    mesh = json.loads(read_private(AUDIT / "mesh.json", 1 << 20))
    join_token = read_private(AUDIT / "join-token", 4096).decode().strip()
    if {row["cell"] for row in mesh["assignments"]} != {roles[1] for roles in HOST_FAULT_GROUPS.values()}:
        raise ProbeError("expected the isolated three-group Gateway fixture")
    return gateway_input_at(origin(role), cell, mesh, join_token)


def gateway_input_at(endpoint, cell, mesh, join_token, timeout=4):
    assignments = {row["cell"]: row for row in mesh["assignments"]}
    if not join_token or any(char.isspace() for char in join_token):
        raise ProbeError("expected a single Gateway join credential")
    scope = wait_for("authenticated Gateway ingress", lambda deadline: verify_gateway_scope(
        endpoint, join_token, mesh, min(2, timeout, remaining(deadline))), duration=8)
    nonce = uuid4().hex
    position = cell_center(assignments[cell]["bounds"])
    reply = json.loads(request(endpoint, "/v1/join", join_token,
                               {"name": "host-loss-" + nonce[:12], "position": position}, limit=4096, timeout=timeout))
    entity, session = reply["entity"], reply["token"]
    if not uint64(entity) or not isinstance(session, str) or len(session) != 43:
        raise ProbeError("Gateway did not issue an independent test session")
    joined = time.monotonic_ns()
    client = Client(endpoint, session, entity)
    inputs = [nonce + "-walk", nonce + "-hold"]
    client.input(inputs[0], {"X": 1, "Y": 0}, timeout)
    client.input(inputs[1], ZERO, timeout)
    return {"endpoint": endpoint, "scope": scope, "entity": entity, "cell": cell, "input_ids": inputs,
            "joined_monotonic_ns": joined, "input_ack_monotonic_ns": time.monotonic_ns()}


def gateway_offline(role):
    return gateway_offline_at(origin(role))


def gateway_offline_at(endpoint):
    with StringIO() as samples:
        status, _ = timed_probe(lambda: request(endpoint, "/healthz", limit=4096, timeout=2), "gateway_health", samples)
        if status != "transport_unavailable":
            raise ProbeError("killed Gateway still accepted a transport connection")
        return {"endpoint": endpoint, **json.loads(samples.getvalue())}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    stores = modes.add_parser("quorum", help="identify the live leader and check all specified etcd voters")
    stores.add_argument("--stores", type=parse_stores, required=True)
    modes.add_parser("mesh", help="verify all native HTTPS roles and an exact cross-Cell receipt")
    gateway_input_cli = modes.add_parser("gateway-input", help="create an independent session and submit two inputs")
    gateway_input_cli.add_argument("--gateway", choices=tuple(HOST_GROUP_GATEWAYS.values()), required=True)
    gateway_input_cli.add_argument("--cell", choices=tuple(roles[1] for roles in HOST_FAULT_GROUPS.values()), required=True)
    gateway_offline_cli = modes.add_parser("gateway-offline", help="require transport loss of a stopped Gateway")
    gateway_offline_cli.add_argument("--gateway", choices=tuple(HOST_GROUP_GATEWAYS.values()), required=True)
    args = parser.parse_args(argv)
    try:
        match args.mode:
            case "quorum":
                result = quorum(args.stores)
            case "mesh":
                result = mesh_probe()
            case "gateway-input":
                result = gateway_input(args.gateway, args.cell)
            case "gateway-offline":
                result = gateway_offline(args.gateway)
    except (OSError, URLError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as error:
        # Do not retain exception strings from network or file decoders.
        parser.exit(1, f"TLS fixture {args.mode} audit failed ({diagnostic(error)})\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
