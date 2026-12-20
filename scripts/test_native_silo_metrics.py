"""Small independent checks for proxy accounting without starting a server."""
import io
import threading
import unittest
from types import SimpleNamespace

from native_silo import Bucket, Handler, object_class


class Metrics(unittest.TestCase):
    def test_stats_snapshot_copies_nested_statuses(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.error = None
        bucket.objects = {}
        bucket.counts = {}
        bucket.operations = {"GET": {"statuses": {"404": 1}}}
        bucket.operations_by_class = {"wal": {"GET": {"statuses": {"404": 1}}}}
        bucket.transport_failures = {}
        bucket.wire_operations = {"GET": {"requests": 1, "request_bytes": 20}}
        bucket.wire_handler_iterations = 0
        bucket.operations_inflight = 0
        bucket.compactions_capture_incomplete = False
        snapshot = bucket.stats()
        bucket.operations["GET"]["statuses"]["404"] = 2
        bucket.operations_by_class["wal"]["GET"]["statuses"]["404"] = 2
        bucket.wire_operations["GET"]["request_bytes"] = 40
        self.assertEqual(snapshot["operations"]["GET"]["statuses"]["404"], 1)
        self.assertEqual(snapshot["operations_by_class"]["wal"]["GET"]["statuses"]["404"], 1)
        self.assertEqual(snapshot["wire_operations"]["GET"]["request_bytes"], 20)

    def test_incomplete_request_and_response_are_recorded(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.transport_failures = {}
        handler = Handler.__new__(Handler)
        handler.server = SimpleNamespace(bucket=bucket)
        handler.command = "PUT"
        handler.path = "/bucket/key"
        handler.headers = {"Content-Length": "4"}
        handler.rfile = io.BytesIO(b"abc")
        handler.forward()
        self.assertEqual(bucket.transport_failures, {"incomplete_request": {"PUT": 1}})

        handler.headers = {"Content-Length": "0"}
        handler.rfile = io.BytesIO()
        bucket.exchange = lambda *_: (200, [], b"data")
        handler.send_response_only = lambda *_: None
        handler.end_headers = lambda: None

        class FailedWrite:
            def write(self, _):
                raise ConnectionResetError("client disconnected")

        handler.wfile = FailedWrite()
        handler.forward()
        self.assertEqual(bucket.transport_failures["delivery_failure"], {"PUT": 1})

    def test_operation_status_and_payloads(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.operations = {}
        bucket.operations_by_class = {}
        bucket.operations_inflight = 0
        replies = iter([(200, [], b"abcd"), (403, [], b"no"), None, (404, [], b"missing"), (503, [], b"error")])
        bucket._exchange = lambda *_: next(replies)
        bucket.exchange("GET", "/bucket?list-type=2", {}, b"")
        bucket.exchange("POST", "/bucket?delete", {}, b"abc")
        bucket.exchange("PUT", "/bucket/key", {}, b"12345")
        bucket.exchange("GET", "/bucket/db/wal/missing.sst", {}, b"")
        bucket.exchange("GET", "/bucket/db/wal/busy.sst", {}, b"")
        self.assertEqual(bucket.operations["LIST"], {
            "requests": 1, "request_bytes": 0, "response_bytes": 4,
            "success": 1, "failed": 0, "lost": 0, "statuses": {"200": 1},
        })
        self.assertEqual(bucket.operations["MULTI_DELETE"], {
            "requests": 1, "request_bytes": 3, "response_bytes": 2,
            "success": 0, "failed": 1, "lost": 0, "statuses": {"403": 1},
        })
        self.assertEqual(bucket.operations["PUT"], {
            "requests": 1, "request_bytes": 5, "response_bytes": 0,
            "success": 0, "failed": 0, "lost": 1, "statuses": {},
        })
        self.assertEqual(bucket.operations_by_class["shared"]["LIST"]["statuses"], {"200": 1})
        self.assertEqual(bucket.operations_by_class["other/mixed"]["MULTI_DELETE"]["statuses"], {"403": 1})
        self.assertEqual(bucket.operations["GET"]["statuses"], {"404": 1, "503": 1})
        self.assertEqual(bucket.operations_by_class["wal"]["GET"]["statuses"], {"404": 1, "503": 1})

    def test_upstream_exception_counts_lost(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.operations = {}
        bucket.operations_by_class = {}
        bucket.operations_inflight = 0

        def fail(*_):
            raise ConnectionError("upstream lost")

        bucket._exchange = fail
        with self.assertRaises(ConnectionError):
            bucket.exchange("GET", "/bucket/key", {}, b"")
        self.assertEqual(bucket.operations["GET"]["lost"], 1)
        self.assertEqual(bucket.operations["GET"]["success"], 0)
        self.assertEqual(bucket.operations["GET"]["failed"], 0)

    def test_inflight_request_has_no_partial_completed_counters(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.operations = {}
        bucket.operations_by_class = {}
        bucket.operations_inflight = 0
        started, release = threading.Event(), threading.Event()

        def exchange(*_):
            started.set()
            assert release.wait(5)
            return (200, [], b"abcd")

        bucket._exchange = exchange
        thread = threading.Thread(target=bucket.exchange, args=("PUT", "/bucket/key", {}, b"123"))
        thread.start()
        try:
            self.assertTrue(started.wait(5))
            with bucket.lock:
                self.assertEqual(bucket.operations_inflight, 1)
                self.assertEqual(bucket.operations["PUT"]["requests"], 0)
                self.assertEqual(bucket.operations["PUT"]["request_bytes"], 0)
        finally:
            release.set()
            thread.join(5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(bucket.operations_inflight, 0)
        self.assertEqual(bucket.operations["PUT"]["requests"], 1)
        self.assertEqual(bucket.operations["PUT"]["request_bytes"], 3)
        self.assertEqual(bucket.operations["PUT"]["response_bytes"], 4)

    def test_object_classes_and_mixed_deletes(self):
        self.assertEqual(object_class("GET", "db/wal/1.sst", b""), "wal")
        self.assertEqual(object_class("PUT", "db/compacted/1.sst", b""), "sst")
        self.assertEqual(object_class("GET", "db/manifest/1.manifest", b""), "manifest")
        self.assertEqual(object_class("GET", "db/compactions/1.compactions", b""), "compaction_metadata")
        self.assertEqual(object_class("GET", "", b""), "shared")
        mixed = b"<Delete><Object><Key>db/wal/1.sst</Key></Object><Object><Key>db/compacted/1.sst</Key></Object></Delete>"
        self.assertEqual(object_class("POST", "", mixed), "other/mixed")
        self.assertEqual(object_class("POST", "", b"bad xml"), "other/mixed")
        one = b"<Delete><Object><Key>db/wal/1.sst</Key></Object></Delete>"
        self.assertEqual(object_class("POST", "", one), "wal")
        self.assertEqual(object_class("POST", "", b"<NotDelete><Object><Key>db/wal/1.sst</Key></Object></NotDelete>"),
                         "other/mixed")
        self.assertEqual(object_class("POST", "", b"<Delete><Object/><Object><Key>db/wal/1.sst</Key></Object></Delete>"),
                         "other/mixed")

    def test_lost_compaction_response_marks_capture_incomplete(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.operations = {}
        bucket.operations_by_class = {}
        bucket.operations_inflight = 0
        bucket.compactions_capture = lambda *_: None
        bucket.compactions_capture_incomplete = False
        bucket._exchange = lambda *_: None
        self.assertIsNone(bucket.exchange("PUT", "/bucket/db/compactions/1.compactions", {}, b"bytes"))
        self.assertTrue(bucket.compactions_capture_incomplete)


if __name__ == "__main__":
    unittest.main()
