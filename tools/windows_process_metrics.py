"""CPU time and working set for child processes on Windows."""

import ctypes
from ctypes import wintypes
from functools import cache


class ProcessMemoryCounters(ctypes.Structure):
    _fields_ = [
        ("cb", wintypes.DWORD), ("page_fault_count", wintypes.DWORD),
        *[(name, ctypes.c_size_t) for name in (
            "peak_working_set", "working_set", "quota_peak_paged_pool", "quota_paged_pool",
            "quota_peak_nonpaged_pool", "quota_nonpaged_pool", "pagefile", "peak_pagefile",
        )],
    ]


@cache
def system_calls():
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    kernel.GetProcessTimes.argtypes = (wintypes.HANDLE, *([ctypes.POINTER(wintypes.FILETIME)] * 4))
    kernel.K32GetProcessMemoryInfo.argtypes = (
        wintypes.HANDLE, ctypes.POINTER(ProcessMemoryCounters), wintypes.DWORD,
    )
    return kernel


def filetime_ns(value):
    return ((value.dwHighDateTime << 32) + value.dwLowDateTime) * 100


def process_records(live):
    kernel = system_calls()
    records = []
    for pid, target in live.items():
        # Limited query access suffices for GetProcessTimes and working set on Windows 10+.
        handle = kernel.OpenProcess(0x1000, False, pid)
        if not handle:
            if target.process.poll() is not None:
                continue
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            creation, exit_time, cpu_kernel, cpu_user = (wintypes.FILETIME() for _ in range(4))
            memory = ProcessMemoryCounters()
            memory.cb = ctypes.sizeof(memory)
            if not (kernel.GetProcessTimes(handle, ctypes.byref(creation), ctypes.byref(exit_time),
                                           ctypes.byref(cpu_kernel), ctypes.byref(cpu_user))
                    and kernel.K32GetProcessMemoryInfo(handle, ctypes.byref(memory), memory.cb)):
                if target.process.poll() is not None:
                    continue
                raise ctypes.WinError(ctypes.get_last_error())
            if target.process.poll() is None:
                records.append({
                    "name": target.name, "role": target.role, "pid": pid,
                    "cpu_time_ns": filetime_ns(cpu_kernel) + filetime_ns(cpu_user),
                    "rss_bytes": memory.working_set,
                })
        finally:
            kernel.CloseHandle(handle)
    return records
