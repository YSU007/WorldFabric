#!/usr/bin/env python3
"""Forward Windows fixture TCP ports to Mac SSH listeners without terminating TLS."""

import argparse
import asyncio
from contextlib import AsyncExitStack
from functools import partial
from ipaddress import IPv4Address

UPSTREAM = "host.docker.internal"
PORTS = {12379: 39279, 12380: 39280, 18443: 39243, 19443: 39244}


async def copy(reader, writer):
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()
    writer.write_eof()


async def forward(reader, writer, *, upstream_port):
    peer = None
    streams = []
    try:
        source, peer = await asyncio.wait_for(asyncio.open_connection(UPSTREAM, upstream_port), 4)
        streams = [asyncio.create_task(copy(reader, peer)), asyncio.create_task(copy(source, writer))]
        await asyncio.gather(*streams)
    except (OSError, TimeoutError):
        pass
    finally:
        for stream in streams:
            stream.cancel()
        writer.close()
        if peer is not None:
            peer.close()
        await asyncio.gather(*streams, return_exceptions=True)


async def serve(address):
    async with AsyncExitStack() as stack:
        servers = []
        for port, upstream_port in PORTS.items():
            handler = partial(forward, upstream_port=upstream_port)
            server = await asyncio.start_server(handler, address, port)
            servers.append(await stack.enter_async_context(server))
        print(f"Windows TCP relay listening on {address}", flush=True)
        await asyncio.gather(*(server.serve_forever() for server in servers))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("address", type=IPv4Address, help="Windows advertised IPv4 in the dedicated Docker network")
    args = parser.parse_args()
    if args.address.is_unspecified or args.address.is_loopback or not args.address.is_private:
        parser.error("use the Windows advertised private IPv4 assigned to this container")
    asyncio.run(serve(str(args.address)))


if __name__ == "__main__":
    main()
