"""Read cumulative CPU time and resident bytes for owned Darwin subprocesses."""

import ctypes
import errno
import os


SAMPLE_SOURCE = "darwin_proc_pid_rusage_v2"
_RUSAGE_INFO_V2 = 2


class _RUsageInfoV2(ctypes.Structure):
    # The complete rusage_info_v2 layout in the Darwin SDK's sys/resource.h.
    _fields_ = [("ri_uuid", ctypes.c_uint8 * 16)] + [
        ("ri_" + name, ctypes.c_uint64) for name in (
            "user_time", "system_time", "pkg_idle_wkups", "interrupt_wkups", "pageins", "wired_size",
            "resident_size", "phys_footprint", "proc_start_abstime", "proc_exit_abstime", "child_user_time",
            "child_system_time", "child_pkg_idle_wkups", "child_interrupt_wkups", "child_pageins",
            "child_elapsed_abstime", "diskio_bytesread", "diskio_byteswritten",
        )
    ]


class _MachTimebaseInfo(ctypes.Structure):
    _fields_ = [("numer", ctypes.c_uint32), ("denom", ctypes.c_uint32)]


class _ProcessSampler:
    def __init__(self):
        if ctypes.sizeof(_RUsageInfoV2) != 160 or _RUsageInfoV2.ri_proc_start_abstime.offset != 80:
            raise ValueError("Darwin libproc rusage_info_v2 ABI differs from the expected layout")
        library = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        system = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        try:
            self.read_usage = library.proc_pid_rusage
            timebase = system.mach_timebase_info
        except AttributeError as error:
            raise ValueError("Darwin libproc or Mach timebase symbol is unavailable") from error
        self.read_usage.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.POINTER(_RUsageInfoV2))
        self.read_usage.restype = ctypes.c_int
        timebase.argtypes = (ctypes.POINTER(_MachTimebaseInfo),)
        timebase.restype = ctypes.c_int
        ratio = _MachTimebaseInfo()
        if timebase(ctypes.byref(ratio)) != 0 or not ratio.numer or not ratio.denom:
            raise ValueError("Darwin Mach timebase is unavailable")
        self.numer, self.denom = ratio.numer, ratio.denom

    def sample(self, child):
        # Poll the owned Popen on both sides of the PID lookup. In particular,
        # discard data returned for a reused PID after the original child exited.
        if child.poll() is not None:
            return None
        usage = _RUsageInfoV2()
        ctypes.set_errno(0)
        result = self.read_usage(child.pid, _RUSAGE_INFO_V2, ctypes.byref(usage))
        error = ctypes.get_errno()
        if child.poll() is not None:
            return None
        if result != 0:
            if error == errno.ESRCH:
                return None
            error = error or errno.EIO
            raise OSError(error, f"proc_pid_rusage({child.pid}): {os.strerror(error)}")
        if usage.ri_proc_exit_abstime:
            return None
        if not usage.ri_proc_start_abstime:
            raise ValueError(f"Darwin libproc returned no process start time for PID {child.pid}")
        # libproc CPU counters use Mach absolute units. RSS is already in bytes.
        cpu_ticks = usage.ri_user_time + usage.ri_system_time
        return cpu_ticks * self.numer // self.denom, usage.ri_resident_size


def process_records(live):
    """Return process records for the supplied PID-to-ResourceTarget mapping."""
    sampler = _ProcessSampler()
    records = []
    for pid, target in live.items():
        sample = sampler.sample(target.process)
        if sample is not None:
            cpu_ns, rss_bytes = sample
            records.append({"name": target.name, "role": target.role, "pid": pid,
                            "cpu_time_ns": cpu_ns, "rss_bytes": rss_bytes})
    return records
