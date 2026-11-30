"""Sample native benchmark children when the sandbox blocks the ps executable."""

import ctypes
import errno
from functools import cache
import os


class _UsageV0(ctypes.Structure):
    # RUSAGE_INFO_V0 from the Darwin SDK's <sys/resource.h>.
    _fields_ = [
        ("uuid", ctypes.c_uint8 * 16),
        ("user_time", ctypes.c_uint64),
        ("system_time", ctypes.c_uint64),
        ("idle_wakeups", ctypes.c_uint64),
        ("interrupt_wakeups", ctypes.c_uint64),
        ("pageins", ctypes.c_uint64),
        ("wired_bytes", ctypes.c_uint64),
        ("resident_bytes", ctypes.c_uint64),
        ("footprint_bytes", ctypes.c_uint64),
        ("start_abstime", ctypes.c_uint64),
        ("exit_abstime", ctypes.c_uint64),
    ]


@cache
def _reader():
    proc_pid_rusage = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True).proc_pid_rusage
    proc_pid_rusage.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.POINTER(_UsageV0))
    proc_pid_rusage.restype = ctypes.c_int
    return proc_pid_rusage


def process_metrics(targets):
    records, missing = [], []
    read = _reader()
    for target in targets:
        child = target.process
        if child.poll() is not None:
            missing.append(target.name)
            continue
        usage = _UsageV0()
        succeeded = read(child.pid, 0, ctypes.byref(usage)) == 0
        error = ctypes.get_errno() if not succeeded else 0
        if child.poll() is not None or error == errno.ESRCH:
            missing.append(target.name)
            continue
        if not succeeded:
            raise OSError(error, os.strerror(error))
        records.append({"name": target.name, "role": target.role, "pid": child.pid,
                        "cpu_time_ns": usage.user_time + usage.system_time, "rss_bytes": usage.resident_bytes})
    return {"sample_source": "darwin_libproc", "processes": records, "missing": missing}
