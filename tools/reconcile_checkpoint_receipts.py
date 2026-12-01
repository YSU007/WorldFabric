#!/usr/bin/env python3
"""Reconcile selected durable receipts against the saved etcd checkpoint cut."""

import argparse
import json
import os
from pathlib import Path
import re
import stat


MAX_INPUT_BYTES = 1 << 20
MAX_SELECTION = 16  # Matches worldctl's MaxInspectedOperations.
MAX_INT64 = (1 << 63) - 1
MAX_UINT64 = (1 << 64) - 1
ETCD_ID = re.compile(r"[1-9][0-9]{0,19}")
DIGEST = re.compile(r"[0-9a-f]{64}")
SCOPE_FIELDS = {"world", "space", "cluster_id", "snapshot_revision", "receipts"}
KEY_FIELDS = {"entity", "id", "found"}
LEGACY_FIELDS = KEY_FIELDS | {"digest", "revision", "outcome"}
PRESENT_FIELDS = LEGACY_FIELDS | {"owner", "epoch", "version", "view_version"}


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def invalid_constant(_):
    raise ValueError("invalid JSON constant")


def read_json(path, label):
    try:
        # Opening a FIFO read-only without O_NONBLOCK could wait forever.
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise ValueError(f"{label} must be a regular file")
            with os.fdopen(fd, "rb", closefd=False) as handle:
                raw = handle.read(MAX_INPUT_BYTES + 1)
        finally:
            os.close(fd)
    except OSError:
        raise ValueError(f"cannot read {label}") from None
    if len(raw) > MAX_INPUT_BYTES:
        raise ValueError(f"{label} exceeds the input size limit")
    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object, parse_constant=invalid_constant)
    except (ValueError, RecursionError):
        raise ValueError(f"{label} must be valid UTF-8 JSON with unique fields") from None


def positive_int(value, limit):
    return type(value) is int and 1 <= value <= limit


def valid_store_identity(value):
    return isinstance(value, str) and ETCD_ID.fullmatch(value) is not None and int(value) <= MAX_UINT64


def valid_name(value):
    if not isinstance(value, str) or not value:
        return False
    try:
        return len(value.encode("utf-8")) <= 256
    except UnicodeEncodeError:
        return False


def valid_receipt(row, horizon):
    if (not isinstance(row, dict) or not KEY_FIELDS <= row.keys()
            or not positive_int(row["entity"], MAX_UINT64) or not valid_name(row["id"])
            or type(row["found"]) is not bool):
        return False
    if not row["found"]:
        return row.keys() == KEY_FIELDS
    if (not LEGACY_FIELDS <= row.keys() or not positive_int(row["revision"], horizon)
            or not isinstance(row["digest"], str) or not DIGEST.fullmatch(row["digest"])):
        return False
    if row["outcome"] == "legacy":
        return row.keys() == LEGACY_FIELDS
    return (
        row.keys() == PRESENT_FIELDS and row["outcome"] in ("applied", "skipped") and valid_name(row["owner"])
        and positive_int(row["epoch"], MAX_UINT64) and positive_int(row["version"], MAX_UINT64)
        and positive_int(row["view_version"], row["version"])
    )


def validate_scope(report, label, cut):
    if (not isinstance(report, dict) or report.keys() - {"member_id"} != SCOPE_FIELDS
            or not valid_name(report["world"]) or not valid_name(report["space"])
            or not valid_store_identity(report["cluster_id"])
            or ("member_id" in report and not valid_store_identity(report["member_id"]))
            or not positive_int(report["snapshot_revision"], MAX_INT64)
            or not isinstance(report["receipts"], list) or not 1 <= len(report["receipts"]) <= MAX_SELECTION):
        raise ValueError(f"{label} has invalid scope, store identity, revision, or selection")
    if report["snapshot_revision"] < cut:
        raise ValueError(f"{label} precedes the saved checkpoint revision")
    entries = {}
    for index, row in enumerate(report["receipts"], 1):
        if not valid_receipt(row, report["snapshot_revision"]):
            raise ValueError(f"{label} has invalid receipt at selection {index}")
        key = (row["entity"], row["id"])
        if key in entries:
            raise ValueError(f"{label} repeats a receipt key at selection {index}")
        entries[key] = row
    return entries


def reconcile(checkpoint, source, restored):
    if not isinstance(checkpoint, dict) or not positive_int(checkpoint.get("revision"), MAX_INT64):
        raise ValueError("checkpoint status must contain a positive etcdutl revision")
    cut = checkpoint["revision"]
    prior = validate_scope(source, "source receipt report", cut)
    after = validate_scope(restored, "restored receipt report", cut)
    if (source["world"], source["space"]) != (restored["world"], restored["space"]):
        raise ValueError("source and restored reports must name the same world and space")
    if source["cluster_id"] == restored["cluster_id"]:
        raise ValueError("source and restored reports must come from distinct clusters")
    if prior.keys() != after.keys():
        raise ValueError("source and restored receipt key selections differ")

    retained = 0
    post_cut = []
    for index, (key, receipt) in enumerate(prior.items(), 1):
        if not receipt["found"]:
            raise ValueError(f"source receipt is missing at selection {index}")
        revision = receipt["revision"]
        target = after[key]
        if revision <= cut:
            if target != receipt:
                raise ValueError(f"checkpoint receipt is missing or changed at selection {index}")
            retained += 1
        else:
            if target["found"]:
                raise ValueError(f"post-cut receipt is present after restore at selection {index}")
            post_cut.append({"entity": key[0], "id": key[1], "revision": revision})
    return {
        "status": "verified",
        "world": source["world"],
        "space": source["space"],
        "checkpoint_revision": cut,
        "source_cluster_id": source["cluster_id"],
        "restored_cluster_id": restored["cluster_id"],
        "acknowledged_before_restore": len(prior),
        "retained": retained,
        "missing_after_cut": len(post_cut),
        "post_cut_receipts": sorted(post_cut, key=lambda row: (row["revision"], row["entity"], row["id"])),
        "evidence_scope": "selected_receipts",
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint_status", type=Path, help="status.json published by tools/checkpoint.sh save")
    parser.add_argument("source_receipts", type=Path, help="receipt selection captured from the source cluster")
    parser.add_argument("restored_receipts", type=Path, help="the same receipt selection captured after restore")
    args = parser.parse_args(argv)
    try:
        report = reconcile(
            read_json(args.checkpoint_status, "checkpoint status"),
            read_json(args.source_receipts, "source receipts"),
            read_json(args.restored_receipts, "restored receipts"),
        )
    except ValueError as err:
        parser.exit(1, f"checkpoint receipts: {err}\n")
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
