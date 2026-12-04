"""Measure live durable keys in a disposable capacity namespace."""

import base64
import json
import time
from urllib.request import Request, urlopen

PAGE_ROWS = 256
MAX_ROWS = 100_000
MAX_PAGE_BYTES = 8 << 20
KEY_FAMILIES = ("records", "receipts", "migrations")


def b64(value):
    return base64.b64encode(value).decode("ascii")


def durable_inventory(origin, world, space):
    """Return a revision-pinned aggregate without exporting keys or values."""
    world = world.encode()
    scope = str(len(world)).encode() + b":" + world + b":" + space.encode()
    prefix = b"authority/" + base64.urlsafe_b64encode(scope).rstrip(b"=") + b"/"
    deadline = time.monotonic() + 15

    def get_range(key, end, **params):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ValueError("durable inventory exceeded its sampling deadline")
        body = json.dumps({"key": b64(key), "range_end": b64(end), **params}).encode()
        req = Request(origin + "/v3/kv/range", body, {"Content-Type": "application/json"})
        with urlopen(req, timeout=min(remaining, 3)) as response:
            data = response.read(MAX_PAGE_BYTES + 1)
        if len(data) > MAX_PAGE_BYTES:
            raise ValueError("durable inventory exceeded its page byte limit")
        return json.loads(data)

    end = prefix[:-1] + b"0"
    initial = get_range(prefix, end, count_only=True)
    revision = int(initial["header"]["revision"])
    families = {}
    remaining_rows = MAX_ROWS
    for family in KEY_FAMILIES:
        start = prefix + family.encode() + b"/"
        end = start[:-1] + b"0"
        options = {"revision": str(revision)}
        count = int(get_range(start, end, count_only=True, **options).get("count", 0))
        if count > remaining_rows:
            raise ValueError("durable inventory exceeded its row limit")
        rows = key_bytes = value_bytes = 0
        key = start
        while rows < count:
            page = get_range(key, end, limit=str(PAGE_ROWS), sort_order="ASCEND", sort_target="KEY", **options)
            entries = page.get("kvs", [])
            if not entries or len(entries) > PAGE_ROWS or rows + len(entries) > count:
                raise ValueError("durable inventory returned an invalid page")
            for item in entries:
                current = base64.b64decode(item["key"], validate=True)
                if current < key or not current.startswith(start):
                    raise ValueError("durable inventory returned an unordered or foreign key")
                key = current + b"\x00"
                key_bytes += len(current)
                value_bytes += len(base64.b64decode(item.get("value", ""), validate=True))
                rows += 1
            if bool(page.get("more")) != (rows < count):
                raise ValueError("durable inventory pagination differs from the independent count")
        remaining_rows -= rows
        families[family] = {"rows": rows, "keyBytes": key_bytes, "valueBytes": value_bytes}
    return {"revision": revision, "namespaceRows": int(initial.get("count", 0)), "families": families}
