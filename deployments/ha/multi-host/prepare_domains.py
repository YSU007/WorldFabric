#!/usr/bin/env python3
"""Prepare a private configuration bundle for three independent Linux domains."""

import argparse
from ipaddress import IPv4Address
import json
import os
from pathlib import Path
import re
import secrets
from tempfile import TemporaryDirectory


ASSETS = Path(__file__).resolve().parent
DOMAINS = {"a": ("west", "spare-east"), "b": ("middle", "spare-west"), "c": ("east", "spare-middle")}
CELL_NAMES = tuple(primary for primary, _ in DOMAINS.values())
DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
WORLD_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}")


def write_private(path, value):
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8") as handle:
        handle.write(value)


def json_text(value):
    return json.dumps(value, indent=2) + "\n"


def write_role(path, kind, environment):
    (path / "tls").mkdir(mode=0o700, parents=True)
    write_private(path / f"{kind}.env", "".join(f"{key}={value}\n" for key, value in environment.items()))


def env_template(name):
    sample = ASSETS / "examples" / f"{name}.env"
    return dict(line.split("=", 1) for line in sample.read_text().splitlines())


def mesh_settings(world):
    mesh = json.loads((ASSETS / "examples/mesh.base.json").read_text())
    mesh.update(json.loads((ASSETS / "examples/mesh.three-domain.json").read_text()))
    mesh.update(world=world, secret=secrets.token_urlsafe(32), client_token=secrets.token_urlsafe(32))
    return mesh


def render(output, addresses, dns_suffix, world):
    def origin(role, port):
        return f"https://{role}.{dns_suffix}:{port}"

    stores = ",".join(origin(f"etcd-{domain}", 2379) for domain in DOMAINS)
    peers = ",".join(f"etcd-{domain}={origin(f'etcd-{domain}', 2380)}" for domain in DOMAINS)
    cluster_token = secrets.token_urlsafe(32)
    join = secrets.token_urlsafe(32) + "\n"
    mesh = mesh_settings(world)
    settings = json_text(mesh)
    output.mkdir(mode=0o700)
    manifest = {"world": world, "space": mesh["space"], "domains": {}}
    for domain, ip in zip(DOMAINS, addresses):
        voter, gateway = f"etcd-{domain}", f"gateway-{domain}"
        primary, standby = DOMAINS[domain]
        directory = output / domain / "etc/dwe"
        etcd = env_template("etcd-a")
        etcd.update(ETCD_NAME=voter, ETCD_LISTEN_CLIENT_URLS=f"https://{ip}:2379",
                    ETCD_ADVERTISE_CLIENT_URLS=origin(voter, 2379), ETCD_LISTEN_PEER_URLS=f"https://{ip}:2380",
                    ETCD_INITIAL_ADVERTISE_PEER_URLS=origin(voter, 2380), ETCD_INITIAL_CLUSTER=peers,
                    ETCD_INITIAL_CLUSTER_TOKEN=cluster_token)
        write_role(directory / "etcd", "etcd", etcd)

        workers = {}
        for node, port in ((primary, 8443), (standby, 8444)):
            api_url, ops_url = origin(node, port), origin(node, port + 1000)
            path = directory / "worker" / node
            write_role(path, "worker", dict(DWE_NODE=node, DWE_LISTEN=f"{ip}:{port}", DWE_ADVERTISE=api_url,
                                           DWE_OPS_LISTEN=f"{ip}:{port + 1000}", DWE_STORE_ENDPOINTS=stores))
            write_private(path / "mesh.json", settings)
            workers[node] = {"api": api_url, "ops": ops_url}

        seeds = (primary, *(node for node in CELL_NAMES if node != primary))
        path = directory / "gateway"
        write_role(path, "gateway", dict(DWE_LISTEN=f"{ip}:8445", DWE_OPS_LISTEN=f"{ip}:9445",
                                        DWE_WORLD_ENDPOINTS=",".join(origin(node, 8443) for node in seeds)))
        write_private(path / "mesh.json", settings)
        write_private(path / "join-token", join)
        manifest["domains"][domain] = {
            "ipv4": str(ip), "store": origin(voter, 2379), "peer": origin(voter, 2380), "workers": workers,
            "gateway": {"api": origin(gateway, 8445), "ops": origin(gateway, 9445)},
        }
    write_private(output / "topology.json", json_text(manifest))


def prepare(output, addresses, dns_suffix, world):
    addresses = tuple(IPv4Address(value) for value in addresses)
    if len(addresses) != 3 or len(set(addresses)) != 3 or any(
        ip.is_unspecified or ip.is_loopback or ip.is_multicast or ip.is_link_local or ip.is_reserved for ip in addresses
    ):
        raise ValueError("provide distinct IPv4 unicast addresses on the three domain networks")
    dns_suffix = dns_suffix.lower()
    if len(dns_suffix) > 230 or not all(DNS_LABEL.fullmatch(label) for label in dns_suffix.split(".")):
        raise ValueError("provide a DNS suffix composed of valid DNS labels")
    if not WORLD_ID.fullmatch(world):
        raise ValueError("provide a test World ID using letters, numbers, dots, underscores or hyphens")

    if output.exists() or output.is_symlink():
        raise FileExistsError(f"configuration already exists at {output}")
    with TemporaryDirectory(prefix=".dwe-domains-", dir=output.parent) as work:
        bundle = Path(work) / "bundle"
        render(bundle, addresses, dns_suffix, world)
        if output.exists() or output.is_symlink():
            raise FileExistsError(f"configuration already exists at {output}")
        bundle.rename(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--addresses", required=True, nargs=3, metavar=("IP_A", "IP_B", "IP_C"))
    parser.add_argument("--dns-suffix", default="dwe.example")
    parser.add_argument("--world", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        prepare(args.output, args.addresses, args.dns_suffix, args.world)
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
