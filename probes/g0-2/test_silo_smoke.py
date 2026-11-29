import subprocess
import sys
import time
import unittest
import http.client
import http.server
import threading
from types import SimpleNamespace

from silo_smoke import expect_negative, wait_for_ready
from transport_fault import SingleFaultProxy


class ReadinessTests(unittest.TestCase):
    def run_child(self, code, timeout):
        process = subprocess.Popen(
            [sys.executable, "-c", code], stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        try:
            started = time.monotonic()
            line, stderr = wait_for_ready(process, timeout)
            return line, stderr, time.monotonic() - started
        finally:
            process.kill()
            process.communicate(timeout=5)

    def test_partial_stdout_obeys_deadline(self):
        line, _, elapsed = self.run_child(
            "import sys,time; sys.stdout.write('REA'); sys.stdout.flush(); time.sleep(5)",
            0.25,
        )
        self.assertIsNone(line)
        self.assertLess(elapsed, 2)

    def test_stderr_is_drained_before_ready(self):
        line, stderr, _ = self.run_child(
            "import sys,time; sys.stderr.write('x' * 262144); sys.stderr.flush(); "
            "sys.stdout.write('READY\\n'); sys.stdout.flush(); time.sleep(5)",
            5,
        )
        self.assertEqual(line, b"READY\n")
        self.assertTrue(stderr)
        self.assertLessEqual(len(stderr), 65536)


class NegativeControlTests(unittest.TestCase):
    def test_unrelated_assertion_is_not_the_expected_fault(self):
        marker = b"negative-control: double-apply count mismatch"
        with self.assertRaises(AssertionError):
            expect_negative(SimpleNamespace(returncode=1, stderr=b"assertion failed in setup"), marker, "control")
        expect_negative(SimpleNamespace(returncode=1, stderr=marker), marker, "control")
        with self.assertRaises(AssertionError):
            expect_negative(SimpleNamespace(returncode=0, stderr=marker), marker, "control")


class TransportFaultTests(unittest.TestCase):
    def test_proxy_records_upstream_status_and_suppresses_client_response(self):
        for drop_response, status in ((True, 200), (True, 412), (False, 200)):
            with self.subTest(drop_response=drop_response, status=status):
                received = []

                class Origin(http.server.BaseHTTPRequestHandler):
                    def log_message(self, *_):
                        pass

                    def do_PUT(self):
                        received.append(self.rfile.read(int(self.headers["Content-Length"])))
                        self.send_response(status)
                        self.send_header("Content-Length", "0")
                        self.end_headers()

                server = http.server.HTTPServer(("127.0.0.1", 0), Origin)
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    proxy = SingleFaultProxy(server.server_port, "/root", drop_response)
                    with proxy as endpoint:
                        port = int(endpoint.rsplit(":", 1)[1])
                        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                        try:
                            connection.request("PUT", "/root", b"value", {"If-Match": '"v1"'})
                            with self.assertRaises((http.client.RemoteDisconnected, ConnectionResetError)):
                                connection.getresponse()
                        finally:
                            connection.close()
                    self.assertEqual(proxy.result, ("response", status) if drop_response else ("request", None))
                    self.assertEqual(received, [b"value"] if drop_response else [])
                finally:
                    server.shutdown()
                    thread.join(timeout=5)
                    server.server_close()


if __name__ == "__main__":
    unittest.main()
