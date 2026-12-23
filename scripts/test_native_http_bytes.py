"""Raw plaintext HTTP accounting controls using local socket pairs."""
import errno
import socket
import threading
import time
import unittest
from types import SimpleNamespace

from native_silo import CountedStream, Handler, RequestBudget


class KeepAliveHandler(Handler):
    protocol_version = "HTTP/1.1"


class FakeBucket:
    def __init__(self):
        self.lock = threading.Lock()
        self.request_budget = RequestBudget()
        self.wire_handler_iterations = 0
        self.wire_operations = {}
        self.transport_failures = {}
        self.transport_failure_events = []
        self.transport_failure_total = 0

    def exchange(self, method, path, headers, body, charged=False):
        return 200, [("Content-Length", "3")], b"abc"

    def transport_failure(self, kind, method, path=None, status=None):
        self.transport_failures.setdefault(kind, {})[method] = 1
        self.transport_failure_total += 1
        event = {"sequence": self.transport_failure_total, "kind": kind, "method": method}
        if path is not None:
            event["path"] = path.rsplit("/", 1)[-1]
        if status is not None:
            event["status"] = status
        self.transport_failure_events.append(event)


def exchange_wire(requests):
    bucket = FakeBucket()
    client, server = socket.socketpair()
    client.settimeout(5)
    def serve():
        try:
            KeepAliveHandler(server, ("local", 0), SimpleNamespace(bucket=bucket))
        finally:
            server.close()
    thread = threading.Thread(target=serve)
    thread.start()
    with client:
        client.sendall(requests)
        try:
            client.shutdown(socket.SHUT_WR)
        except OSError as error:
            if error.errno != errno.ENOTCONN:
                raise
        data = b""
        while chunk := client.recv(65536):
            data += chunk
    thread.join(timeout=5)
    if thread.is_alive():
        raise AssertionError("handler did not stop")
    return bucket, data


class HttpBytesTests(unittest.TestCase):
    def test_raw_header_whitespace_keepalive_and_response_bytes(self):
        first = b"GET /bucket/key HTTP/1.1\r\nHost:  localhost\r\nX-Test:\tvalue  \r\n\r\n"
        second = b"GET /bucket/other HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        bucket, response = exchange_wire(first + second)
        counts = bucket.wire_operations["GET"]
        self.assertEqual(counts, {"requests": 2, "request_bytes": len(first + second),
                                  "response_bytes": len(response), "incomplete": 0})
        self.assertEqual(response.count(b"HTTP/1.1 200"), 2)
        self.assertEqual(bucket.wire_handler_iterations, 0)

    def test_truncated_request_is_incomplete(self):
        request = b"PUT /bucket/key HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\nabc"
        bucket, response = exchange_wire(request)
        self.assertEqual(response, b"")
        self.assertEqual(bucket.wire_operations["PUT"], {"requests": 1, "request_bytes": len(request),
                                                          "response_bytes": 0, "incomplete": 1})
        self.assertEqual(bucket.transport_failures, {"incomplete_request": {"PUT": 1}})

    def test_unsupported_request_is_unclassified_and_incomplete(self):
        bucket, _ = exchange_wire(b"PATCH /bucket/key HTTP/1.1\r\nHost: localhost\r\n\r\n")
        self.assertEqual(bucket.wire_operations["UNKNOWN"]["incomplete"], 1)

    def test_idle_keepalive_counts_handler_iteration_at_boundary(self):
        bucket = FakeBucket()
        client, server = socket.socketpair()
        client.settimeout(5)
        def serve():
            try:
                KeepAliveHandler(server, ("local", 0), SimpleNamespace(bucket=bucket))
            finally:
                server.close()
        thread = threading.Thread(target=serve)
        thread.start()
        with client:
            client.sendall(b"GET /bucket/key HTTP/1.1\r\nHost: localhost\r\n\r\n")
            response = b""
            while not response.endswith(b"\r\n\r\nabc"):
                response += client.recv(65536)
            deadline = time.monotonic() + 5
            while True:
                with bucket.lock:
                    observed = (bucket.wire_operations.get("GET", {}).get("requests"),
                                bucket.wire_handler_iterations)
                if observed == (1, 1):
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError(f"missing idle handler: {observed}")
                time.sleep(.001)
            client.shutdown(socket.SHUT_WR)
            while client.recv(65536):
                pass
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(bucket.wire_handler_iterations, 0)

    def test_failed_response_has_unknown_delivery(self):
        class Broken:
            def write(self, data):
                raise BrokenPipeError("unknown delivered prefix")
        wrapped = CountedStream(Broken())
        with self.assertRaises(BrokenPipeError):
            wrapped.write(b"response")
        self.assertTrue(wrapped.failed)
        self.assertEqual(wrapped.bytes, 0)
        class Short:
            def write(self, data):
                return len(data) - 1
        short = CountedStream(Short())
        with self.assertRaisesRegex(OSError, "partial HTTP write"):
            short.write(b"response")
        self.assertTrue(short.failed)
        self.assertEqual(short.bytes, 0)

    def test_disconnect_before_response_fails_closed(self):
        bucket = FakeBucket()
        arrived, resume = threading.Event(), threading.Event()
        def exchange(*args):
            arrived.set()
            if not resume.wait(5):
                raise AssertionError("response not released")
            return 200, [("Content-Length", "3")], b"abc"
        bucket.exchange = exchange
        client, server = socket.socketpair()
        def serve():
            try:
                KeepAliveHandler(server, ("local", 0), SimpleNamespace(bucket=bucket))
            finally:
                server.close()
        thread = threading.Thread(target=serve)
        thread.start()
        client.sendall(b"GET /bucket/key HTTP/1.1\r\nHost: localhost\r\n\r\n")
        self.assertTrue(arrived.wait(5))
        with bucket.lock:
            self.assertEqual(bucket.wire_handler_iterations, 1)
            self.assertEqual(bucket.wire_operations, {})
        client.close()
        resume.set()
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(bucket.wire_operations["GET"]["incomplete"], 1)
        self.assertEqual(bucket.transport_failures, {"delivery_failure": {"GET": 1}})


if __name__ == "__main__":
    unittest.main()
