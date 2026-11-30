import asyncio
from functools import partial
import socket
import unittest
from unittest.mock import patch

import relay


class RelayTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch.object(relay, "UPSTREAM", "127.0.0.1"))

    async def listen(self, callback):
        return await asyncio.start_server(callback, "127.0.0.1", 0)

    async def test_streams_bytes_and_half_close_in_both_directions(self):
        data = b"\x16\x03\x01\x00\xff" * 30000
        received = asyncio.get_running_loop().create_future()

        async def backend(reader, writer):
            try:
                writer.write(b"ready")
                await writer.drain()
                payload = await reader.read()
                received.set_result(payload)
                writer.write(payload)
                await writer.drain()
                writer.write_eof()
            finally:
                writer.close()
                await writer.wait_closed()

        async with await self.listen(backend) as upstream:
            callback = partial(relay.forward, upstream_port=upstream.sockets[0].getsockname()[1])
            async with await self.listen(callback) as proxy:
                reader, writer = await asyncio.open_connection("127.0.0.1", proxy.sockets[0].getsockname()[1])
                try:
                    self.assertEqual(await asyncio.wait_for(reader.readexactly(5), 5), b"ready")
                    writer.write(data)
                    await writer.drain()
                    writer.write_eof()
                    self.assertEqual(await asyncio.wait_for(reader.read(), 5), data)
                    self.assertEqual(received.result(), data)
                finally:
                    writer.close()
                    await writer.wait_closed()

    async def test_refused_upstream_closes_client(self):
        with socket.socket() as unused:
            unused.bind(("127.0.0.1", 0))
            callback = partial(relay.forward, upstream_port=unused.getsockname()[1])
            async with await self.listen(callback) as proxy:
                reader, writer = await asyncio.open_connection("127.0.0.1", proxy.sockets[0].getsockname()[1])
                try:
                    self.assertEqual(await asyncio.wait_for(reader.read(), 5), b"")
                finally:
                    writer.close()
                    await writer.wait_closed()


if __name__ == "__main__":
    unittest.main()
