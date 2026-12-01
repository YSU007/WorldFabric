"""Scoped preflight and evidence checks for native Windows test storage."""

import base64
import json
import os
from pathlib import Path, PureWindowsPath
import re
import stat
import subprocess

from verify_wal_media import require


BACKEND_DIRECTORY = re.compile(r"dwe-native-mmo-backend-[a-z0-9][a-z0-9-]{0,63}")
T_EDGE_OUTPUT = re.compile(r"dwe-native-mmo-(?:smoke|formal-10k)-t-edges-([0-9a-f]{32})")
FULL_CONTROL = 0x1F01FF


def require_backend_path(path):
    path = PureWindowsPath(path)
    require(path.parent == PureWindowsPath("I:/") and BACKEND_DIRECTORY.fullmatch(path.name),
            "backend root must be a new I:/dwe-native-mmo-backend-<token> directory")


def i_storage_roots(output):
    output = PureWindowsPath(output)
    ticket = T_EDGE_OUTPUT.fullmatch(output.name)
    require(output.is_absolute() and output.drive.upper() == "C:" and ".." not in output.parts and ticket,
            "I:/ storage requires a scoped T-edge run directory on C:/")
    drive = PureWindowsPath("I:/")
    return (drive / f"dwe-native-mmo-backend-{ticket[1]}", drive / f"dwe-native-mmo-wal-{ticket[1]}")


def require_real_directory(path):
    info = path.lstat()
    require(stat.S_ISDIR(info.st_mode) and
            not info.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT and
            path.resolve(strict=True) == path,
            f"expected a local directory without reparse points at {path}")


def powershell_json(command):
    path = Path(os.environ["SystemRoot"]) / "System32" / "WindowsPowerShell" / "v1.0" / "powershell.exe"
    command = "$ErrorActionPreference = 'Stop'\n" + command
    encoded = base64.b64encode(command.encode("utf-16-le")).decode("ascii")
    output = subprocess.check_output(
        [str(path), "-NoLogo", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded], timeout=30,
    )
    return json.loads(output)


def disk_inventory():
    return validate_disks(powershell_json(r"""
$result = @{}
foreach ($letter in 'C', 'I') {
    $partitions = @(Get-Partition -DriveLetter ([char]$letter))
    if ($partitions.Count -ne 1) { throw "Expected one fixed partition for $letter" }
    $partition = $partitions[0]
    $disk = Get-Disk -Number $partition.DiskNumber
    $volume = Get-Volume -DriveLetter ([char]$letter)
    $result["${letter}:"] = @{
        disk_number = [int]$disk.Number
        partition_number = [int]$partition.PartitionNumber
        filesystem = [string]$volume.FileSystem
        bus = [string]$disk.BusType
        read_only = [bool]$disk.IsReadOnly
    }
}
$result | ConvertTo-Json -Compress
"""))


def validate_disks(disks):
    require(disks.keys() == {"C:", "I:"}, "missing physical C/I disk mapping")
    for row in disks.values():
        require(type(row["disk_number"]) is int and row["disk_number"] >= 0 and
                type(row["partition_number"]) is int and row["partition_number"] > 0 and
                row["filesystem"] == "NTFS" and row["bus"].lower() == "nvme" and row["read_only"] is False,
                "storage disks must be writable NTFS partitions on local NVMe")
    require(disks["C:"]["disk_number"] != disks["I:"]["disk_number"],
            "C and I must resolve to separate physical disks")
    return disks


def validate_i_storage_disks(disks):
    validate_disks(disks)
    require(disks["I:"]["disk_number"] == 0, "colocated storage requires the measured I: disk 0")


def ps_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def directory_acls(output, backend, sid, *, journals=None):
    paths = {"C:": output, "I:": backend}
    if journals is not None:
        paths = {"output": output, "backend": backend, "wal": journals}
    names = "\n    ".join(f"{ps_string(role)} = {ps_string(path)}" for role, path in paths.items())
    return validate_acls(powershell_json(f"""
$sid = {ps_string(sid)}
$paths = @{{
    {names}
}}
$result = @{{}}
foreach ($role in $paths.Keys) {{
    $path = $paths[$role]
    $acl = Get-Acl -LiteralPath $path
    $records = @($acl.GetAccessRules($true, $true, [System.Security.Principal.SecurityIdentifier]) |
        ForEach-Object {{
            @{{
                current_user = $_.IdentityReference.Value -eq $sid
                inherited = [bool]$_.IsInherited
                rights = [int]$_.FileSystemRights
                access = [int]$_.AccessControlType
                inheritance = [int]$_.InheritanceFlags
                propagation = [int]$_.PropagationFlags
            }}
        }})
    $result[$role] = @{{
        protected = [bool]$acl.AreAccessRulesProtected
        rules = $records
    }}
}}
$result | ConvertTo-Json -Depth 5 -Compress
"""), colocated=journals is not None)


def validate_acls(acls, *, colocated=False):
    names = {"output", "backend", "wal"} if colocated else {"C:", "I:"}
    require(acls.keys() == names, "missing independent storage root ACL evidence")
    for row in acls.values():
        require(row["protected"] is True and row["rules"] == [{
            "current_user": True, "inherited": False, "rights": FULL_CONTROL, "access": 0,
            "inheritance": 3, "propagation": 0,
        }], "expected a separate protected ACL granting only the current account inherited child access")
    return acls
