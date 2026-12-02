#!/usr/bin/env python3
"""Record the original voting membership during a three-voter etcd outage drill."""

import argparse
import errno
import ipaddress
import json
from pathlib import Path
import socket
import subprocess
import sys
from urllib.parse import urlsplit

from multihost_tls_probe import ProbeError, quorum_result, uint64
from remote_acceptance import base_url, proxyless_env, utcnow


SCOPE = "etcd_client_endpoint_observations"
OUTPUT_LIMIT = 256 << 10
UNREACHABLE = {errno.ECONNREFUSED, errno.ETIMEDOUT, errno.EHOSTUNREACH, errno.EHOSTDOWN, errno.ENETUNREACH}


def https_origin(value):
    origin = base_url(value)
    if not origin.startswith("https://"):
        raise ProbeError("etcd client and peer origins must use HTTPS")
    return origin


def member_table(response, cluster, serving_member):
    header, rows = response["header"], response["members"]
    if (not uint64(header["cluster_id"]) or not uint64(header["member_id"])
            or str(header["cluster_id"]) != cluster or str(header["member_id"]) != serving_member):
        raise ProbeError("membership response came from a different cluster or serving voter")
    if not isinstance(rows, list) or len(rows) != 3:
        raise ProbeError("membership must contain exactly three voters")
    table = {}
    for row in rows:
        member_id, name = row["ID"], row["name"]
        if (not uint64(member_id) or not isinstance(name, str) or not name.strip()
                or row.get("isLearner", False) is not False):
            raise ProbeError("membership includes an invalid or non-voting member")
        client, = row["clientURLs"]
        peer, = row["peerURLs"]
        origin = https_origin(client)
        table[origin] = {"id": str(member_id), "name": name, "peer": https_origin(peer)}
    if len(table) != 3 or any(len({member[key] for member in table.values()}) != 3
                              for key in ("id", "name", "peer")):
        raise ProbeError("voters must have distinct member IDs, names, client origins and peer origins")
    return table


def verify_samples(samples, stores, failed=None, baseline=None):
    live = tuple(origin for origin in stores if origin != failed)
    if not isinstance(samples, dict) or set(samples) != set(live):
        raise ProbeError("missing or unexpected surviving endpoint evidence")
    rows = [samples[endpoint] for endpoint in live]
    # A one-endpoint invocation must report exactly that endpoint for each probe.
    for endpoint, row in zip(live, rows):
        if ([item["Endpoint"] for item in row["status"]] != [endpoint]
                or [item["endpoint"] for item in row["health"]] != [endpoint]):
            raise ProbeError("etcdctl changed endpoints during a direct check")
    live_quorum = quorum_result(live, [row["status"][0] for row in rows], [row["health"][0] for row in rows], {})
    cluster, member_ids = live_quorum["cluster_id"], live_quorum["member_ids"]
    tables = [member_table(samples[endpoint]["membership"], cluster, member_ids[endpoint]) for endpoint in live]
    table = tables[0]
    if set(table) != set(stores) or any(other != table for other in tables[1:]):
        raise ProbeError("voters disagree about the configured membership")
    if {origin: table[origin]["id"] for origin in live} != member_ids:
        raise ProbeError("serving voters differ from the announced member identities")
    if baseline is not None and (table != baseline["members"] or cluster != baseline["cluster_id"]):
        raise ProbeError("the original voting membership or cluster identity changed")
    return {"cluster_id": cluster, "leader_id": live_quorum["leader_id"], "members": table, "live_members": member_ids}


def read_etcdctl(args, endpoint, *command):
    cli = [args.etcdctl, f"--endpoints={endpoint}", f"--cacert={args.ca}",
           f"--cert={args.cert}", f"--key={args.key}", "--write-out=json", "--dial-timeout=2s",
           "--command-timeout=3s", *command]
    env = {key: value for key, value in proxyless_env().items() if not key.startswith("ETCDCTL_")}
    result = subprocess.run(cli, env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=5)
    if result.returncode or len(result.stdout) > OUTPUT_LIMIT:
        raise ProbeError(f"authenticated {' '.join(command)} failed for {endpoint}")
    return json.loads(result.stdout)


def resolve_stores(stores):
    result = {}
    for origin in stores:
        parts = urlsplit(origin)
        addresses = socket.getaddrinfo(parts.hostname, parts.port or 443, type=socket.SOCK_STREAM)
        result[origin] = sorted({str(ipaddress.ip_address(record[4][0])) for record in addresses})
        if not result[origin]:
            raise ProbeError("an etcd client origin did not resolve to an address")
    return result


def observe_unreachable(origin, addresses):
    port = urlsplit(origin).port or 443
    results = {}
    for ip in addresses:
        try:
            conn = socket.create_connection((ip, port), timeout=1)
        except TimeoutError:
            results[ip] = "timed_out"
        except OSError as error:
            if error.errno not in UNREACHABLE:
                raise
            results[ip] = errno.errorcode[error.errno]
        else:
            conn.close()
            raise ProbeError("the selected unavailable endpoint still accepts TCP connections")
    return {"observed_at": utcnow(), "addresses": results}


def audit(args):
    stores = tuple(map(https_origin, args.store))
    failed = https_origin(args.failed) if args.failed else None
    if len(set(stores)) != 3 or (failed is not None and failed not in stores):
        raise ProbeError("supply three distinct client origins and select one of them as the failed endpoint")
    if bool(failed) != bool(args.before):
        raise ProbeError("--failed and --before must be supplied together")

    baseline = None
    unreachable = []
    if failed:
        with args.before.open("rb") as handle:
            data = handle.read(OUTPUT_LIMIT + 1)
        if len(data) > OUTPUT_LIMIT:
            raise ProbeError("the baseline exceeds the evidence budget")
        report = json.loads(data)
        if (report["scope"] != SCOPE or report["failed"] is not None or set(report["resolved"]) != set(stores)):
            raise ProbeError("the baseline must describe the same three endpoints with all voters live")
        baseline = verify_samples(report["samples"], stores)
        if report["quorum"] != baseline:
            raise ProbeError("baseline quorum summary disagrees with its raw observations")
        # Probe the address from before the fault. DNS for the missing host may disappear.
        missing_ips = tuple(str(ipaddress.ip_address(ip)) for ip in report["resolved"][failed])
        if not missing_ips or len(set(missing_ips)) != len(missing_ips):
            raise ProbeError("the baseline needs distinct network addresses for the missing voter")
        resolved = resolve_stores(endpoint for endpoint in stores if endpoint != failed)
        if any(addresses != report["resolved"][endpoint] for endpoint, addresses in resolved.items()):
            raise ProbeError("a surviving endpoint's addresses changed since the baseline")
        unreachable.append(observe_unreachable(failed, missing_ips))
    else:
        resolved = resolve_stores(stores)

    samples = {origin: {"health": read_etcdctl(args, origin, "endpoint", "health"),
                        "status": read_etcdctl(args, origin, "endpoint", "status"),
                        "membership": read_etcdctl(args, origin, "member", "list", "--consistency=l")}
               for origin in resolved}
    quorum = verify_samples(samples, stores, failed, baseline)
    if failed:
        unreachable.append(observe_unreachable(failed, missing_ips))
    return {"scope": SCOPE, "physical_host_verification": "not_observed", "recorded_at": utcnow(),
            "failed": failed, "resolved": resolved, "unreachable": unreachable, "samples": samples, "quorum": quorum}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--store", nargs=3, required=True, metavar="HTTPS_ORIGIN")
    parser.add_argument("--ca", type=Path, required=True)
    parser.add_argument("--cert", type=Path, required=True)
    parser.add_argument("--key", type=Path, required=True)
    parser.add_argument("--etcdctl", default="etcdctl")
    parser.add_argument("--failed", help="client origin of the unavailable voter")
    parser.add_argument("--before", type=Path, help="JSON recorded with all voters available")
    args = parser.parse_args()
    try:
        result = audit(args)
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as error:
        print(str(error) if isinstance(error, ProbeError) else type(error).__name__, file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
