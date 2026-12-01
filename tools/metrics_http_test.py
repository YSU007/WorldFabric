import contextlib
from http.client import HTTPException, IncompleteRead
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import unittest

from metrics_http import LoopbackMetrics


@contextlib.contextmanager
def endpoint(*replies):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            self.server.requests.append((self.path, self.client_address))
            reply = self.server.replies.pop(0)
            if reply == "abort":
                self.close_connection = True
                return
            body = b"" if reply == "status" else b"data"
            self.send_response(503 if reply == "status" else 200)
            if reply == "close":
                self.send_header("Connection", "close")
            if reply == "chunked":
                self.send_header("Transfer-Encoding", "chunked")
                body = b"4\r\ndata\r\n0\r\n\r\n"
            elif reply not in {"eof", "timeout", "chunked"}:
                self.send_header("Content-Length", 9 if reply == "truncated" else len(body))
            self.end_headers()
            if reply in {"eof", "truncated"}:
                self.close_connection = True
            if reply == "timeout":
                self.server.timed_out.wait(1)
            else:
                self.wfile.write(body)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.requests = []
        server.replies = list(replies)
        server.timed_out = threading.Event()
        runner = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        runner.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", server.requests
        finally:
            server.timed_out.set()
            server.shutdown()
            runner.join()


def read(sampler, url, limit=4):
    return sampler.read(url, limit, response_label="test metrics", size_error="test response exceeded limit")


class LoopbackMetricsTest(unittest.TestCase):
    def test_single_connection_with_complete_chunked_and_fixed_length_bodies(self):
        with endpoint("normal", "chunked", "normal") as (url, requests):
            with LoopbackMetrics(1) as sampler:
                self.assertEqual(read(sampler, url), b"data")
                self.assertEqual(sampler.last_connection, "fresh")
                connection = sampler.connections[url]
                self.assertEqual(read(sampler, url), b"data")
                self.assertEqual(sampler.last_connection, "reused")
                self.assertEqual(read(sampler, url), b"data")
                self.assertIs(sampler.connections[url], connection)
                self.assertEqual({path for path, _ in requests}, {"/metrics"})
                self.assertEqual(len({address for _, address in requests}), 1)
            self.assertIsNone(connection.sock)
            self.assertFalse(sampler.connections)

    def test_known_server_close_or_eof_delimited_body_uses_fresh_connection_next_time(self):
        with endpoint("close", "eof", "normal") as (url, requests), LoopbackMetrics(1) as sampler:
            for _ in range(3):
                self.assertEqual(read(sampler, url), b"data")
                self.assertEqual(sampler.last_connection, "fresh")
            self.assertEqual(len({address for _, address in requests}), 3)

    def test_failed_sample_remains_failed_without_any_automatic_resend(self):
        for reply, match in (("abort", None), ("status", "HTTP 503"), ("truncated", None), ("timeout", None),
                             ("normal", "exceeded limit")):
            with self.subTest(reply=reply), endpoint("normal", reply, "normal") as (url, requests):
                with LoopbackMetrics(0.2) as sampler:
                    self.assertEqual(read(sampler, url), b"data")
                    if reply == "truncated":
                        with self.assertRaises(IncompleteRead):
                            read(sampler, url, limit=10)
                    elif match:
                        with self.assertRaisesRegex(ValueError, match):
                            read(sampler, url, limit=3 if reply == "normal" else 4)
                    else:
                        with self.assertRaises((HTTPException, OSError)):
                            read(sampler, url)
                    self.assertEqual(sampler.last_connection, "reused")
                    self.assertNotIn(url, sampler.connections)
                    self.assertEqual(len(requests), 2)
                    self.assertEqual(requests[0][1], requests[1][1])
                    self.assertEqual(read(sampler, url), b"data")
                    self.assertEqual(sampler.last_connection, "fresh")
                    self.assertEqual(len(requests), 3)
                    self.assertNotEqual(requests[0][1], requests[2][1])

    def test_only_exact_loopback_targets_and_independent_sockets_per_endpoint(self):
        with endpoint("normal", "normal") as (first, first_requests):
            with endpoint("normal", "normal") as (second, second_requests), LoopbackMetrics(1) as sampler:
                for url in (None, "http://localhost:1", "https://127.0.0.1:1", "http://127.0.0.1:0008",
                            "http://127.0.0.1:65536", "http://127.0.0.1:8/a", "http://127.0.0.2:8"):
                    with self.subTest(url=url), self.assertRaisesRegex(ValueError, "exact private IPv4 loopback"):
                        read(sampler, url)
                for expected in ("fresh", "reused"):
                    for url in (first, second):
                        self.assertEqual(read(sampler, url), b"data")
                        self.assertEqual(sampler.last_connection, expected)
                self.assertEqual(len(sampler.connections), 2)
                self.assertEqual(len(first_requests), 2)
                self.assertEqual(len(second_requests), 2)


if __name__ == "__main__":
    unittest.main()
