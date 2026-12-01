"""Stage disposable network-namespace smoke inputs from the Linux deployment assets."""

import configparser
from dataclasses import dataclass
from ipaddress import IPv4Network
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import subprocess
from tempfile import TemporaryDirectory


@dataclass(frozen=True)
class Role:
    name: str
    alias: str
    address: str
    env_file: Path
    config_dir: Path
    container_config: str
    argv: tuple[str, ...]


@dataclass(frozen=True)
class _Issuer:
    certificate: Path
    key: Path


HOST_FAULT_GROUPS = {
    "a": ("etcd-a", "west", "spare-east"),
    "b": ("etcd-b", "middle", "spare-west"),
    "c": ("etcd-c", "east", "spare-middle"),
}
HOST_GROUP_GATEWAYS = {group: f"gateway-{group}" for group in HOST_FAULT_GROUPS}
_GROUP_CELLS = ("west", "middle", "east")

_HOSTS = (
    ("etcd-a", 11, "etcd", "etcd"),
    ("etcd-b", 12, "etcd", "etcd"),
    ("etcd-c", 13, "etcd", "etcd"),
    ("west", 21, "worker", "worldd"),
    ("east", 22, "worker", "worldd"),
    ("spare-west", 23, "worker", "worldd"),
    ("gateway", 31, "gateway", "gatewayd"),
)


def _write(path: Path, data: bytes) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as output:
        output.write(data)


def _openssl(output: Path, *arguments: str | Path) -> None:
    result = subprocess.run(
        ["openssl", *(str(value) for value in arguments)],
        stdin=subprocess.DEVNULL, capture_output=True, timeout=15,
    )
    if result.returncode:
        raise RuntimeError(f"openssl {arguments[0]} failed: {result.stderr.decode(errors='replace').strip()}")
    _write(output, result.stdout)


def _key(path: Path) -> None:
    _openssl(path, "genpkey", "-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-256")


def _new_issuer(directory: Path, name: str) -> _Issuer:
    issuer = _Issuer(directory / f"{name}.pem", directory / f"{name}.key")
    _key(issuer.key)
    _openssl(
        issuer.certificate, "req", "-new", "-x509", "-sha256", "-days", "2",
        "-config", os.devnull, "-key", issuer.key, "-subj", f"/CN=DWE fixture {name}",
        "-addext", "basicConstraints=critical,CA:TRUE,pathlen:0",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        "-addext", "subjectKeyIdentifier=hash",
    )
    return issuer


def _issue(certificate: Path, key: Path, issuer: _Issuer, name: str, purpose: str,
           names: tuple[str, ...] = ()) -> None:
    _key(key)
    with TemporaryDirectory(prefix="request-", dir=issuer.certificate.parent) as request_dir:
        request = Path(request_dir) / "request.pem"
        extensions = request.parent / "extensions.cnf"
        policy = (
            "[leaf]\n"
            "basicConstraints=critical,CA:FALSE\n"
            "keyUsage=critical,digitalSignature\n"
            "subjectKeyIdentifier=hash\n"
            "authorityKeyIdentifier=keyid:always\n"
            f"extendedKeyUsage={purpose}\n"
        )
        if names:
            policy += f"subjectAltName={','.join(names)}\n"
        _write(extensions, policy.encode())
        _openssl(request, "req", "-new", "-sha256", "-config", os.devnull, "-key", key, "-subj", f"/CN={name}")
        _openssl(
            certificate, "x509", "-req", "-sha256", "-days", "1", "-in", request,
            "-CA", issuer.certificate, "-CAkey", issuer.key, "-set_serial", f"0x{secrets.token_hex(16)}",
            "-extfile", extensions, "-extensions", "leaf",
        )


def _stage_role(assets: Path, scratch: Path, name: str, kind: str, binary: str,
                subnet: IPv4Network, offset: int, tag: str, *,
                example_name: str | None = None, overrides: dict[str, str] | None = None) -> Role:
    env = {}
    example = assets / "examples" / f"{example_name or name}.env"
    for line in example.read_text().splitlines():
        key, separator, value = line.partition("=")
        # Deployment examples use plain assignments, shared by systemd and Docker.
        if (separator != "=" or key in env or not re.fullmatch(r"[A-Z_][A-Z0-9_]*", key)
                or not re.fullmatch(r"[A-Za-z0-9:/.,_=+-]+", value)):
            raise ValueError(f"unsupported fixture environment in {example}")
        env[key] = re.sub(r"(?<![0-9])192\.0\.2\.(\d{1,3})\b", lambda ip: str(subnet[int(ip[1])]), value)
    if kind == "etcd":
        if env.get("ETCD_INITIAL_CLUSTER_TOKEN") != "REPLACE_CLUSTER_TOKEN":
            raise ValueError(f"missing cluster token placeholder in {example}")
        env["ETCD_INITIAL_CLUSTER_TOKEN"] = tag
    if overrides is not None:
        env.update(overrides)

    container_config = f"/etc/dwe/{kind}"
    unit = configparser.ConfigParser(interpolation=None)
    unit_path = assets / "units" / f"dwe-{binary}.service"
    unit.read_string(re.sub(r"\\\n[ \t]*", " ", unit_path.read_text()))
    service = unit["Service"]
    env_name = f"{kind}.env"
    if service["EnvironmentFile"] != f"{container_config}/{env_name}":
        raise ValueError(f"unexpected EnvironmentFile in {unit_path}")

    argv = []
    for argument in shlex.split(service["ExecStart"]):
        variable = re.fullmatch(r"\${([A-Z_][A-Z0-9_]*)}", argument)
        if variable:
            argv.append(env[variable[1]])
        elif "$" in argument or "%" in argument:
            raise ValueError(f"unsupported ExecStart substitution in {unit_path}")
        else:
            argv.append(argument)
    if not argv or argv[0] != f"/usr/local/bin/{binary}":
        raise ValueError(f"unexpected executable in {unit_path}")

    config_dir = scratch / name
    config_dir.mkdir(mode=0o700)
    env_file = config_dir / env_name
    _write(env_file, "".join(f"{key}={value}\n" for key, value in env.items()).encode())
    return Role(name, f"{name}.dwe.example", str(subnet[offset]), env_file, config_dir, container_config, tuple(argv))


def _stage_tls(role: Role, store: _Issuer, raft: _Issuer, mesh: _Issuer, gateway: _Issuer) -> None:
    tls = role.config_dir / "tls"
    tls.mkdir(mode=0o700)
    dns = (f"DNS:{role.alias}",)
    if role.container_config == "/etc/dwe/etcd":
        names = (*dns, f"IP:{role.address}")
        _issue(tls / "client-listener.crt", tls / "client-listener.key",
               store, role.alias, "serverAuth,clientAuth", names)
        _issue(tls / "peer.crt", tls / "peer.key", raft, role.alias, "serverAuth,clientAuth", names)
        _write(tls / "client-ca.crt", store.certificate.read_bytes())
        _write(tls / "peer-ca.crt", raft.certificate.read_bytes())
        return

    is_gateway = role.container_config == "/etc/dwe/gateway"
    _issue(tls / "server.crt", tls / "server.key", gateway if is_gateway else mesh, role.alias, "serverAuth", dns)
    _write(tls / "mesh-ca.crt", mesh.certificate.read_bytes())
    if not is_gateway:
        _issue(tls / "store-client.crt", tls / "store-client.key", store, role.alias, "clientAuth")
        _write(tls / "store-ca.crt", store.certificate.read_bytes())


def _configure_load(mesh: dict, side: int) -> None:
    if type(side) is not int or not 0 < side <= 2**53:
        raise ValueError("load world size must be a positive integer no greater than 2^53")
    world_bounds = mesh["bounds"]
    bounds_to_resize = [world_bounds, *(assignment["bounds"] for assignment in mesh["assignments"])]
    for axis in ("X", "Y"):
        low, high = world_bounds["Min"][axis], world_bounds["Max"][axis]
        center = (low + high) / 2
        scale = side / (high - low)
        for bounds in bounds_to_resize:
            for corner in ("Min", "Max"):
                bounds[corner][axis] = center + (bounds[corner][axis] - center) * scale

    # Match the MMO settings in loaded_recovery_fixture without changing the systemd topology.
    mesh.update(
        chunk_size=16, index_size=16, history_limit=256, cache_limit=512, cache_max_age=150_000_000,
        scoped_work_index=True, revisioned_work_index=True, fused_work_tick_read=True,
        revision_hinted_work_tick_read=True, durable_tick_parallelism=8, durable_handoff_batch=True,
        durable_target_commit=True, durable_motion_batch_size=94,
    )


def _stage_host_group_roles(assets: Path, scratch: Path, subnet: IPv4Network, tag: str, *,
                            gateway_per_group: bool) -> tuple[Role, ...]:
    stores = tuple(_stage_role(assets, scratch, name, kind, binary, subnet, offset, tag)
                   for name, offset, kind, binary in _HOSTS if kind == "etcd")
    workers = []
    names = (*_GROUP_CELLS, *(f"spare-{cell}" for cell in _GROUP_CELLS))
    for offset, name in enumerate(names, start=21):
        address = subnet[offset]
        overrides = {"DWE_NODE": name, "DWE_LISTEN": f"{address}:8443",
                     "DWE_ADVERTISE": f"https://{name}.dwe.example:8443", "DWE_OPS_LISTEN": f"{address}:9443"}
        workers.append(_stage_role(assets, scratch, name, "worker", "worldd", subnet, offset, tag,
                                   example_name="west", overrides=overrides))
    gateway_names = tuple(HOST_GROUP_GATEWAYS.values()) if gateway_per_group else ("gateway",)
    gateways = []
    for i, name in enumerate(gateway_names):
        offset = 31 + i
        ingress = (*_GROUP_CELLS[i:], *_GROUP_CELLS[:i])
        overrides = {"DWE_LISTEN": f"{subnet[offset]}:8443", "DWE_OPS_LISTEN": f"{subnet[offset]}:9443",
                     "DWE_WORLD_ENDPOINTS": ",".join(f"https://{node}.dwe.example:8443" for node in ingress)}
        gateways.append(_stage_role(assets, scratch, name, "gateway", "gatewayd", subnet, offset, tag,
                                    example_name="gateway", overrides=overrides))
    return (*stores, *workers, *gateways)


def _configure_host_groups(mesh: dict) -> None:
    mesh["bounds"] = {"Min": {"X": -48, "Y": -32}, "Max": {"X": 48, "Y": 32}}
    mesh["assignments"] = [
        {"cell": name, "node": name,
         "bounds": {"Min": {"X": -48 + i * 32, "Y": -32}, "Max": {"X": -16 + i * 32, "Y": 32}}}
        for i, name in enumerate(_GROUP_CELLS)
    ]
    mesh["standby"] = [{"cell": name, "node": f"spare-{name}"} for name in _GROUP_CELLS]
    mesh.update(durable_sticky_ownership=True, scoped_work_index=True, revisioned_work_index=True,
                sticky_motion_pages=True, sticky_motion_marker_delta=True)


def stage(source: Path, scratch: Path, subnet: IPv4Network, tag: str, *,
          world: str | None = None, load_world_size: int | None = None,
          host_fault_groups: bool = False, gateway_per_group: bool = False) -> tuple[dict, tuple[Role, ...]]:
    """Generate disposable role credentials and one of the supported test topologies."""
    if not isinstance(subnet, IPv4Network) or subnet.prefixlen != 24:
        raise ValueError("fixture requires an IPv4 /24")
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", tag):
        raise ValueError("invalid fixture tag")
    if gateway_per_group and not host_fault_groups:
        raise ValueError("grouped Gateway roles require the host-fault topology")

    if world is None:
        world = tag
    if not isinstance(world, str) or not world:
        raise ValueError("invalid fixture World ID")

    assets = source / "deployments/ha/multi-host"
    mesh = json.loads((assets / "examples" / "mesh.base.json").read_text())
    mesh.update(world=world, secret=secrets.token_urlsafe(32), client_token=secrets.token_urlsafe(32))
    if host_fault_groups:
        if load_world_size is not None:
            raise ValueError("host-group faults use their own fixed topology")
        _configure_host_groups(mesh)
    elif load_world_size is not None:
        _configure_load(mesh, load_world_size)
    mesh_bytes = (json.dumps(mesh, indent=2) + "\n").encode()
    join = (secrets.token_urlsafe(32) + "\n").encode()

    scratch = scratch.resolve()
    scratch.mkdir(mode=0o700, parents=True, exist_ok=True)
    if host_fault_groups:
        roles = _stage_host_group_roles(assets, scratch, subnet, tag, gateway_per_group=gateway_per_group)
    else:
        roles = tuple(
            _stage_role(assets, scratch, name, kind, binary, subnet, offset, tag)
            for name, offset, kind, binary in _HOSTS
        )
    audit = scratch / "audit"
    audit.mkdir(mode=0o700)
    _write(audit / "mesh.json", mesh_bytes)
    _write(audit / "join-token", join)

    with TemporaryDirectory(prefix=".issuer-", dir=scratch) as issuer_dir:
        keys = Path(issuer_dir)
        store = _new_issuer(keys, "Authority")
        raft = _new_issuer(keys, "Raft")
        mesh_ca = _new_issuer(keys, "Mesh")
        gateway = _new_issuer(keys, "Gateway")
        for role in roles:
            _stage_tls(role, store, raft, mesh_ca, gateway)
            if role.container_config != "/etc/dwe/etcd":
                _write(role.config_dir / "mesh.json", mesh_bytes)
            if role.container_config == "/etc/dwe/gateway":
                _write(role.config_dir / "join-token", join)
        _write(audit / "http-ca.pem", mesh_ca.certificate.read_bytes() + gateway.certificate.read_bytes())
        _write(audit / "store-ca.pem", store.certificate.read_bytes())
        _write(audit / "raft-ca.pem", raft.certificate.read_bytes())
        _issue(audit / "store-client.pem", audit / "store-client.key", store, "DWE fixture audit", "clientAuth")
    return mesh, roles
