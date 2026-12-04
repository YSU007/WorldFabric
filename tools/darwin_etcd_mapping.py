"""Read resident backend pages for one disposable etcd process on macOS."""

import os
import subprocess

VM_MAP = "/usr/bin/vmmap"


def parse_backend_pages(text, backend_path, page_size):
    result = {"virtual_bytes": 0, "resident_bytes": 0, "dirty_bytes": 0, "swapped_bytes": 0}
    count = 0
    for line in text.splitlines():
        if not (line.startswith("mapped file ") and line.rstrip().endswith(" " + str(backend_path))):
            continue
        before, _, fields = line.partition("[")
        pages, _, _ = fields.partition("]")
        region = before.split()[-1]
        lo, hi = (int(address, 16) for address in region.split("-"))
        values = tuple(map(int, pages.split()))
        if len(values) != 4 or not 0 <= values[1] <= values[0] or any(value < 0 for value in values):
            raise ValueError("invalid etcd backend mapping page counts")
        if hi - lo != values[0] * page_size:
            raise ValueError("mapping address span differs from reported page count")
        for field, value in zip(result, values, strict=True):
            result[field] += value * page_size
        count += 1
    if not count:
        raise ValueError("etcd backend file did not appear in the process map")
    return {"regions": count, "page_size_bytes": page_size, **result}


def sample(target):
    if target.process.poll() is not None or target.backend_path is None:
        raise ValueError("owned etcd process or backend file is unavailable")
    raw = subprocess.run([VM_MAP, "-wide", "-pages", str(target.process.pid)],
                         capture_output=True, text=True, timeout=3, check=True).stdout
    if len(raw) > 8 << 20 or target.process.poll() is not None:
        raise ValueError("etcd process map exceeded the sample budget or process ended")
    return parse_backend_pages(raw, target.backend_path.resolve(), os.sysconf("SC_PAGE_SIZE"))
