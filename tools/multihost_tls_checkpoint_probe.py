#!/usr/bin/env python3
"""Seed, inspect and resume checkpoint receipts on the disposable TLS test bridge."""

import argparse
import json
from pathlib import Path
import re
import ssl
import subprocess
import sys

from gateway_recovery_acceptance import read_private
from multihost_tls_probe import (
    AUDIT, BIN, CLIENT_CERT, CLIENT_KEY, MAX_UINT64, STORES, STORE_CA, ProbeError, connect_tls,
    diagnostic, origin, remaining, resolved, uint64, wait_for,
)
from remote_acceptance import StoreAudit, Worker, cell_center, inspect_witness, proxyless_env, request


RETIRED = Path("/retired-audit")
PHASES = ("before", "after")
CLIENT_ALERTS = {
    "TLSV1_ALERT_UNKNOWN_CA", "SSLV3_ALERT_BAD_CERTIFICATE", "SSLV3_ALERT_CERTIFICATE_UNKNOWN",
    "TLSV1_ALERT_CERTIFICATE_REQUIRED", "TLSV13_ALERT_CERTIFICATE_REQUIRED",
}
UNTRUSTED_ISSUER = {18, 19, 20, 21}
TLS_ARGS = ("-store-ca-file", str(STORE_CA), "-store-cert-file", str(CLIENT_CERT), "-store-key-file", str(CLIENT_KEY))
WORKERS = tuple(Worker(node, node, origin(node), origin(node, 9443), "") for node in ("west", "east"))


def entity_id(value):
    if not re.fullmatch(r"[1-9][0-9]{0,19}", value) or not uint64(int(value)):
        raise argparse.ArgumentTypeError("expected a nonzero decimal uint64 entity ID")
    return int(value)


def receipt_entities(value):
    parts = value.split(",")
    if len(parts) != len(PHASES):
        raise argparse.ArgumentTypeError("expected BEFORE,AFTER entity IDs")
    entities = tuple(entity_id(part) for part in parts)
    if len(set(entities)) != len(PHASES):
        raise argparse.ArgumentTypeError("checkpoint entities must be distinct")
    return entities


def command_id(phase):
    return "tls-checkpoint-" + phase


def scoped_mesh():
    mesh = json.loads(read_private(AUDIT / "mesh.json", 1 << 20))
    if (not isinstance(mesh, dict)
            or any(not isinstance(mesh.get(key), str) or not mesh[key] for key in ("world", "space", "secret", "client_token"))
            or mesh.get("durable_sticky_ownership", False) is not False
            or len(mesh.get("assignments", [])) != len(WORKERS)
            or {item["node"]: item["cell"] for item in mesh["assignments"]} != {worker.node: worker.cell for worker in WORKERS}):
        raise ProbeError("checkpoint fixture requires coupled west/east and a scoped mesh")
    return mesh


def worldctl(mesh, operation, *args):
    command = [str(BIN / "worldctl"), operation, "-world", mesh["world"], "-space", mesh["space"],
               "-store", ",".join(STORES), "-timeout", "5s", *TLS_ARGS, *args]
    done = subprocess.run(command, env=proxyless_env(), capture_output=True, timeout=7)
    if done.returncode or not done.stdout or len(done.stdout) > 64 << 10:
        raise ProbeError(f"worldctl {operation} failed without bounded evidence")
    return done.stdout


def audit_receipts(mesh, entities):
    selection = []
    for entity, phase in zip(entities, PHASES, strict=True):
        selection.extend(("-receipt", f"{entity}:command:{command_id(phase)}"))
    return worldctl(mesh, "inspect-receipts", *selection)


def worker_incarnations(mesh):
    expected = {worker.node: worker for worker in WORKERS}
    assignments = {item["node"]: (item["cell"], item["bounds"]) for item in mesh["assignments"]}

    def check(deadline):
        for worker in WORKERS:
            request(worker.endpoint, "/readyz", limit=4096, timeout=min(2, remaining(deadline)))
        data = json.loads(request(WORKERS[0].endpoint, "/internal/v3/discover", mesh["secret"], {},
                                  limit=1 << 20, timeout=min(2, remaining(deadline))))
        topology = data["topology"]
        if (topology["bounds"] != mesh["bounds"] or topology.get("durable_sticky_ownership", False) is not False
                or len(topology["assignments"]) != len(assignments)
                or {item["node"]: (item["cell"], item["bounds"]) for item in topology["assignments"]} != assignments):
            raise ProbeError("checkpoint fixture topology changed")
        incarnations = {}
        for member in data["members"]:
            worker = expected.get(member["node"])
            if worker is None:
                continue
            boot = member["incarnation"]
            if (worker.node in incarnations or member["cell"] != worker.cell or member["endpoint"] != worker.endpoint
                    or not isinstance(boot, str) or not boot):
                raise ProbeError("invalid west/east Worker incarnation or assignment")
            incarnations[worker.node] = boot
        if incarnations.keys() != expected.keys():
            raise ProbeError("missing checkpoint Worker incarnation")
        return incarnations

    return wait_for("checkpoint bridge Workers", check)


def observe_from_west(mesh, entity, destination):
    def check(deadline):
        raw = request(WORKERS[0].endpoint, "/v1/query", mesh["client_token"], {"Min": destination, "Max": destination},
                      timeout=min(2, remaining(deadline)))
        views = [view for view in json.loads(raw) or [] if view["ID"] == entity]
        if len(views) != 1 or views[0]["Position"] != destination:
            raise ProbeError("one co-located entity was not visible from west ingress")
        return destination

    return wait_for("checkpoint east position through west ingress", check, duration=8)


def matches_authority(row, worker, entity, epoch, boot):
    return (uint64(row.get("entity")) and row["entity"] == entity and uint64(row.get("epoch")) and row["epoch"] == epoch
            and row.get("node") == worker.node and row.get("cell") == worker.cell and row.get("endpoint") == worker.endpoint
            and row.get("incarnation") == boot)


def seed(mesh, phase, audit, incarnations):
    source, target = WORKERS
    bounds = {item["node"]: item["bounds"] for item in mesh["assignments"]}
    start, finish = (cell_center(bounds[worker.node]) for worker in WORKERS)
    token = mesh["client_token"]
    old = json.loads(request(source.endpoint, "/v1/spawn", token,
                             {"Kind": "tls-checkpoint-witness", "Position": start}, timeout=5))
    entity, epoch = old["entity"], old["epoch"]
    if not matches_authority(old, source, entity, epoch, incarnations[source.node]):
        raise ProbeError("spawn did not bind the ready west Worker")
    move = command_id(phase)
    receipt_id = "command:" + move
    before, missing = inspect_witness(audit, mesh, entity, receipt_id, source, epoch, start)
    if missing != {"id": receipt_id, "found": False} or missing["found"] is not False:
        raise ProbeError("checkpoint witness receipt was present before its move")
    command = {"id": move, "command": {"Target": entity, "Kind": 1, "Vector": finish}}
    new = json.loads(request(source.endpoint, "/v2/command", token, command, timeout=8))
    if not matches_authority(new, target, entity, epoch + 1, incarnations[target.node]):
        raise ProbeError("checkpoint witness did not commit to east at the next Epoch")
    visible = observe_from_west(mesh, entity, finish)
    after, receipt = inspect_witness(audit, mesh, entity, receipt_id, target, epoch + 1, finish)
    if (receipt.get("found") is not True or receipt.get("outcome") != "applied" or receipt.get("owner") != target.node
            or receipt.get("epoch") != after["epoch"] or not uint64(receipt.get("revision"))
            or not before["record_revision"] < receipt["revision"] <= after["record_revision"]
            or receipt.get("version") != after["version"] or receipt.get("view_version") != after["view_version"]):
        raise ProbeError("checkpoint witness lacks an applied receipt for the exact east authority")
    return {"entity": entity, "operation": receipt_id, "command_id": move, "phase": phase,
            "world": mesh["world"], "space": mesh["space"], "source_epoch": epoch, "target_epoch": epoch + 1,
            "source_worker_incarnation": incarnations[source.node], "target_worker_incarnation": incarnations[target.node],
            "observed_from_source": visible, "record_revision": after["record_revision"], "receipt": receipt}


def retained_entity(mesh, entity):
    target = WORKERS[1]
    finish = cell_center(next(item["bounds"] for item in mesh["assignments"] if item["node"] == target.node))
    visible = observe_from_west(mesh, entity, finish)
    operation = "command:" + command_id("before")
    row = json.loads(worldctl(mesh, "inspect-operations", "-entity", str(entity), "-operation", operation))
    entries = row["receipts"]
    if (row["entity"] != entity or row["node"] != target.node or row["cell"] != target.cell or row["deleted"] is not False
            or row["position"] != finish or not uint64(row["epoch"]) or not uint64(row["record_revision"])
            or len(entries) != 1):
        raise ProbeError("retained entity does not match the original east position and authority")
    receipt = entries[0]
    if (receipt.get("id") != operation or receipt.get("owner") != target.node
            or receipt.get("found") is not True or receipt.get("outcome") != "applied"
            or not uint64(receipt.get("epoch")) or receipt["epoch"] > row["epoch"]
            or not uint64(receipt.get("revision")) or receipt["revision"] > row["record_revision"]):
        raise ProbeError("retained east entity lacks the checkpoint receipt")
    return {"entity": entity, "owner": row["node"], "cell": row["cell"], "epoch": row["epoch"],
            "record_revision": row["record_revision"], "observed_from_source": visible, "receipt": receipt}


def reserve(mesh, floor):
    reserved = json.loads(worldctl(mesh, "reserve-entity-ids", "-floor", str(floor)))["entity_id_floor"]
    if not uint64(reserved) or not floor <= reserved < MAX_UINT64:
        raise ProbeError("restored entity allocation floor was not reserved")
    return {"requested_floor": floor, "reserved_floor": reserved}


def resume(mesh, audit, incarnations, floor, retained=None):
    kept = retained_entity(mesh, retained) if retained is not None else None
    result = seed(mesh, "resumed", audit, incarnations)
    if result["entity"] <= floor:
        raise ProbeError("restored Worker reused an entity ID from the retired timeline")
    result["requested_floor"] = floor
    if kept is not None:
        result["retained"] = kept
    return result


def retired_credentials(addresses):
    proof = {}
    for endpoint in STORES:
        ip = addresses[endpoint]
        current = CLIENT_CERT, CLIENT_KEY
        retired = RETIRED / "store-client.pem", RETIRED / "store-client.key"
        if connect_tls(endpoint, ip, STORE_CA, identity=current, tls12=True) != "TLSv1.2":
            raise ProbeError("current authority identity did not negotiate TLS 1.2")
        try:
            connect_tls(endpoint, ip, STORE_CA, identity=retired, tls12=True)
        except ssl.SSLCertVerificationError:
            raise ProbeError(f"wrong failure when testing the retired client certificate at {endpoint}") from None
        except ssl.SSLError as error:
            if error.reason not in CLIENT_ALERTS:
                raise ProbeError(f"retired client certificate failed for a non-certificate TLS reason at {endpoint}") from None
            retired_alert = error.reason
        else:
            raise ProbeError(f"retired client certificate accepted at {endpoint}")
        try:
            connect_tls(endpoint, ip, RETIRED / "store-ca.pem", identity=current, tls12=True)
        except ssl.SSLCertVerificationError as error:
            if error.verify_code not in UNTRUSTED_ISSUER:
                raise ProbeError(f"retired CA failed for a reason other than unknown issuer at {endpoint}") from None
            retired_verify = error.verify_code
        else:
            raise ProbeError(f"retired CA trusted the new endpoint at {endpoint}")
        proof[endpoint] = {"current_identity_authenticated": True, "retired_client_rejected": True,
                           "retired_client_alert": retired_alert, "retired_ca_rejected": True,
                           "retired_ca_verify_code": retired_verify}
    return {"endpoints": proof}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    prepare = modes.add_parser("seed", help="commit a named cross-Cell command before or after the snapshot")
    prepare.add_argument("--phase", choices=PHASES, required=True)
    audit_mode = modes.add_parser("audit", help="emit the unchanged worldctl report for both selected receipts")
    audit_mode.add_argument("--entities", type=receipt_entities, required=True)
    reservation = modes.add_parser("reserve", help="reserve the retired ID floor before starting restored Workers")
    reservation.add_argument("--floor", type=entity_id, required=True)
    recovery = modes.add_parser("resume", help="prove command progress above the reserved floor after restore")
    recovery.add_argument("--floor", type=entity_id, required=True)
    recovery.add_argument("--retained", type=entity_id, help="also verify the pre-checkpoint entity through the new Workers")
    modes.add_parser("retired-credentials", help="test rejection of the retired CA and client identity")
    args = parser.parse_args(argv)
    try:
        if args.mode == "retired-credentials":
            result = retired_credentials(resolved(STORES))
        else:
            mesh = scoped_mesh()
            if args.mode == "audit":
                resolved(STORES)
                sys.stdout.buffer.write(audit_receipts(mesh, args.entities))
                return
            if args.mode in ("reserve", "resume") and args.floor == MAX_UINT64:
                raise ProbeError("the retired ID floor must allow a new allocation")
            if args.mode == "resume" and args.retained is not None and args.retained > args.floor:
                raise ProbeError("the retired ID floor must cover the retained entity and allow a new allocation")
            if args.mode == "reserve":
                resolved(STORES)
                result = reserve(mesh, args.floor)
            else:
                addresses = resolved((*STORES, *(worker.endpoint for worker in WORKERS)))
                audit = StoreAudit(BIN / "worldctl", {endpoint: [addresses[endpoint]] for endpoint in STORES}, TLS_ARGS)
                incarnations = worker_incarnations(mesh)
                if args.mode == "seed":
                    result = seed(mesh, args.phase, audit, incarnations)
                else:
                    result = resume(mesh, audit, incarnations, args.floor, args.retained)
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as error:
        parser.exit(1, f"TLS checkpoint {args.mode} failed ({diagnostic(error)})\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
