#!/usr/bin/env python3
"""Verify all three domain-outage rounds and optional signed facility evidence."""

import argparse
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from verify_gateway_recovery import EVIDENCE_LIMITS, decode, read_evidence, require
from verify_host_loss_acceptance import verify_run


DOMAINS = {"a", "b", "c"}
FACILITY_NAMESPACE = "dwe-host-loss-v1"
PHYSICAL_ACTIONS = {"power_off", "all_external_links_disconnected"}
PERMIT_FILE = "gateway-fault/fault-permit.json"


def digest(raw):
    return sha256(raw).hexdigest()


def read_json(path):
    return decode(read_evidence(path.parent, path.name, limit=1 << 20))


def utc(value):
    timestamp = datetime.fromisoformat(value)
    require(timestamp.utcoffset() == timedelta(0), "facility and capture timestamps must be in UTC")
    return timestamp


def load_rounds(inputs):
    require(len(inputs) == len(DOMAINS), "provide exactly three outage rounds")
    rounds, captures = {}, {}
    layout = None
    permit_digests = set()
    for root, topology_path, mesh_path in inputs:
        topology, mesh = read_json(topology_path), read_json(mesh_path)
        result = verify_run(root, topology, mesh)
        domain = result["failed_domain"]
        require(domain not in rounds, f"duplicate outage round for domain {domain}")
        current = {
            "domains": topology["domains"],
            "assignments": sorted(mesh["assignments"], key=lambda row: row["cell"]),
            "standby": sorted(mesh["standby"], key=lambda row: row["cell"]),
        }
        require(layout is None or layout == current, "rounds do not share the same role, address and Cell layout")
        layout = current
        permit = result["sha256"][PERMIT_FILE]
        require(permit not in permit_digests, "rounds reused a fault permit")
        permit_digests.add(permit)

        rounds[domain] = result
        report_bytes = read_evidence(root, "host-loss.json", limit=1 << 20)
        armed_bytes = read_evidence(root, "quorum-armed.json", limit=1 << 20)
        permit_bytes = read_evidence(root, PERMIT_FILE, limit=EVIDENCE_LIMITS["fault-permit.json"])
        require(digest(report_bytes) == result["sha256"]["host-loss.json"] and
                digest(armed_bytes) == result["sha256"]["quorum-armed.json"] and digest(permit_bytes) == permit,
                "capture bytes changed during matrix verification")
        report, armed, permit_record = map(decode, (report_bytes, armed_bytes, permit_bytes))
        armed_at = utc(armed["recorded_at"])
        finished_at = utc(report["finished_at"])
        outages = [utc(sample["observed_at"]) for sample in report["target_roles_tcp_at_fault"]["samples"].values()]
        require(armed_at <= min(outages) <= max(outages) <= finished_at,
                f"TCP observations for domain {domain} fall outside the captured fault window")
        permit_at = None
        if "permit_recorded_at" in permit_record:
            permit_at = utc(permit_record["permit_recorded_at"])
            reachable = [utc(sample["observed_at"]) for sample in report["target_workers_tcp_armed"].values()]
            require(all(armed_at <= at <= permit_at for at in reachable) and armed_at <= permit_at <= min(outages),
                    f"permit timestamp for domain {domain} falls outside the reachable and unreachable observations")
        captures[domain] = (permit_at, min(outages), finished_at)
    require(set(rounds) == DOMAINS, "one independently verified round is required for each domain")
    return layout, rounds, captures


def observe_facility(directory, signers, principal, layout, rounds, captures):
    raw = read_evidence(directory, "facility.json", limit=64 << 10)
    signature = read_evidence(directory, "facility.json.sig", limit=8 << 10)
    trusted = read_evidence(signers.parent, signers.name, limit=64 << 10)
    # Verify the captured signature and trust bytes that the result hashes.
    with TemporaryDirectory(prefix="dwe-facility-") as temporary:
        signature_path = Path(temporary) / "facility.sig"
        signers_path = Path(temporary) / "allowed_signers"
        signature_path.write_bytes(signature)
        signers_path.write_bytes(trusted)
        verified = subprocess.run(
            ["ssh-keygen", "-Y", "verify", "-f", str(signers_path), "-I", principal,
             "-n", FACILITY_NAMESPACE, "-s", str(signature_path)],
            input=raw, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10,
        )
    require(verified.returncode == 0, "facility evidence signature was not accepted for the configured principal")
    record = decode(raw)
    hosts, events = record["hosts"], record["rounds"]
    require(type(record["version"]) is int and record["version"] == 1 and isinstance(hosts, dict)
            and isinstance(events, dict) and set(hosts) == set(events) == DOMAINS,
            "facility record must describe each of the three domains once")
    for field in ("asset_id", "failure_domain"):
        values = [host[field] for host in hosts.values()]
        require(all(isinstance(value, str) and value.strip() and value == value.strip() for value in values)
                and len(set(values)) == len(DOMAINS), f"facility record must attest distinct {field} values")
    ids = [event["event_id"] for event in events.values()]
    require(all(isinstance(value, str) and value.strip() for value in ids) and len(set(ids)) == len(DOMAINS),
            "facility record must identify three distinct isolation events")
    records, intervals = {}, []
    for domain, event in sorted(events.items()):
        host, result = hosts[domain], rounds[domain]
        permit_at, unreachable, finished = captures[domain]
        require(permit_at is not None, f"facility event {domain} requires a UTC permit timestamp in the original capture")
        require(host["ipv4"] == layout["domains"][domain]["ipv4"] and event["asset_id"] == host["asset_id"] and
                event["action"] in PHYSICAL_ACTIONS and
                event["permit_sha256"] == result["sha256"][PERMIT_FILE],
                f"facility event {domain} does not bind the physical asset, action and original fault permit")
        isolated_at, restored_at = utc(event["isolated_at"]), utc(event["restored_at"])
        require(permit_at <= isolated_at <= unreachable <= finished <= restored_at,
                f"facility event {domain} does not cover the witnessed outage and write window")
        evidence = read_evidence(directory, f"{domain}.log", limit=8 << 20)
        require(evidence.strip() and event["record_sha256"] == digest(evidence),
                f"facility event {domain} is missing the signed source record")
        records[domain] = event
        intervals.append((isolated_at, restored_at))
    intervals.sort()
    require(all(previous[1] <= current[0] for previous, current in zip(intervals, intervals[1:])),
            "facility isolation windows must not overlap")
    return {"principal": principal, "hosts": hosts, "events": records,
            "manifest_sha256": digest(raw), "signature_sha256": digest(signature), "allowed_signers_sha256": digest(trusted)}


def verify_matrix(inputs, facility=None):
    layout, rounds, captures = load_rounds(inputs)
    result = {"status": "verified", "scope": "three_domain_endpoint_outage_rotation",
              "physical_host_verification": "not_observed", "layout": layout, "rounds": rounds}
    if facility is not None:
        result["facility_evidence"] = observe_facility(*facility, layout, rounds, captures)
        result["physical_host_verification"] = "attested_by_configured_facility_signer"
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--round", action="append", nargs=3, type=Path, required=True,
                        metavar=("RUN", "TOPOLOGY", "MESH"))
    parser.add_argument("--facility", nargs=3, metavar=("DIRECTORY", "ALLOWED_SIGNERS", "PRINCIPAL"))
    args = parser.parse_args()
    facility = None
    if args.facility:
        directory, signers, principal = args.facility
        facility = (Path(directory), Path(signers), principal)
    try:
        result = verify_matrix(args.round, facility)
    except (OSError, ValueError, KeyError, TypeError, IndexError, RecursionError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Host loss rotation evidence: {error}\n")
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
