"""Small independent checks for proxy accounting without starting a server."""
import io
import subprocess
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from native_silo import (
    BYTE_STOP,
    CLEANUP_RESERVE,
    CONTROL_LIMIT,
    OBJECT_STOP,
    PRODUCT_LIMIT,
    Bucket,
    Handler,
    RequestBudget,
    fixture_ulid,
    gc_cutoff_ms,
    object_class,
    ulid_timestamp_ms,
)
from silo_smoke import request as signed_request


class Metrics(unittest.TestCase):
    def test_expired_fixture_deadline_refuses_before_product_request(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.deadline = time.monotonic() - 1
        bucket.request_budget = RequestBudget()
        bucket.error = None
        with self.assertRaisesRegex(AssertionError, "fixture wall-clock deadline"):
            bucket.exchange("GET", "/fixture/key", {}, b"")
        self.assertEqual(bucket.request_budget.stats()["product"], 0)

    def test_fixture_containment_stops_a_put_before_object_or_byte_ceiling(self):
        for existing, path, body in (
            ({f"sst-{i}": 1 for i in range(OBJECT_STOP - 1)}, "/fixture/new", b"x"),
            ({"large": BYTE_STOP - 1}, "/fixture/new", b"x"),
        ):
            bucket = Bucket.__new__(Bucket)
            bucket.lock = threading.Lock()
            bucket.name = "fixture"
            bucket.objects = existing
            bucket.pending_puts = {}
            bucket.next_reservation = 0
            bucket.counts = {"containment_stops": 0, "requests": 0, "peak_inflight": 0}
            bucket.inflight = 0
            bucket.fault = None
            bucket.hit = threading.Event()
            bucket.error = None
            with self.assertRaisesRegex(AssertionError, "fixture containment stop"):
                bucket._exchange("PUT", path, {}, body)
            self.assertEqual(bucket.inflight, 0)
            self.assertEqual(bucket.counts["containment_stops"], 1)
            self.assertEqual(bucket.objects, existing)

    def test_durable_put_with_lost_response_keeps_reserve_until_full_list(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.name = "fixture"
        bucket.upstream = 9000
        bucket.objects = {}
        bucket.pending_puts = {}
        bucket.unresolved_puts = set()
        bucket.next_reservation = 0
        bucket.counts = {
            "requests": 0, "peak_count": 0, "peak_bytes": 0,
            "peak_inflight": 0, "containment_stops": 0,
        }
        bucket.inflight = 0
        bucket.fault = None
        bucket.hit = threading.Event()
        bucket.error = None
        actual = {}

        class DurableThenLost:
            def request(self, method, path, body, headers):
                self.asserted = (method, path, headers)
                actual["ambiguous"] = len(body)

            def getresponse(self):
                raise ConnectionResetError("Silo committed but its response was lost")

            def close(self):
                pass

        with patch("native_silo.HTTPConnection", return_value=DurableThenLost()):
            with self.assertRaises(ConnectionResetError):
                bucket._exchange("PUT", "/fixture/ambiguous", {"Content-Length": "7"}, b"payload")
        self.assertEqual(actual, {"ambiguous": 7})
        self.assertEqual(bucket.objects, {})
        self.assertEqual(bucket.pending_puts, {0: ("ambiguous", 7)})
        self.assertEqual(bucket.unresolved_puts, {"ambiguous"})

        bucket.request_budget = RequestBudget()
        with self.assertRaisesRegex(AssertionError, "full LIST reconciliation"):
            bucket.exchange("PUT", "/fixture/next", {}, b"next")
        self.assertEqual(bucket.request_budget.stats()["product"], 0)
        self.assertEqual(bucket.counts["containment_stops"], 1)

        bucket.reconcile_unresolved(actual)
        self.assertEqual(bucket.objects, actual)
        self.assertEqual(bucket.pending_puts, {})
        self.assertEqual(bucket.unresolved_puts, set())
        self.assertEqual(bucket.counts["peak_count"], 1)
        self.assertEqual(bucket.counts["peak_bytes"], 7)

    def test_durable_put_with_5xx_keeps_reserve_until_full_list(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.name = "fixture"
        bucket.upstream = 9000
        bucket.objects = {}
        bucket.pending_puts = {}
        bucket.unresolved_puts = set()
        bucket.next_reservation = 0
        bucket.counts = {
            "requests": 0, "peak_count": 0, "peak_bytes": 0,
            "peak_inflight": 0, "containment_stops": 0,
        }
        bucket.inflight = 0
        bucket.fault = None
        bucket.hit = threading.Event()
        actual = {}

        class ServerError:
            status = 500
            length = 0

            def close(self):
                pass

            def read(self, _):
                return b"ambiguous"

            def getheaders(self):
                return []

        class DurableThen500:
            def request(self, method, path, body, headers):
                actual["ambiguous"] = len(body)

            def getresponse(self):
                return ServerError()

            def close(self):
                pass

        with patch("native_silo.HTTPConnection", return_value=DurableThen500()):
            result = bucket._exchange("PUT", "/fixture/ambiguous", {"Content-Length": "7"}, b"payload")
        self.assertEqual(result[0], 500)
        self.assertEqual(actual, {"ambiguous": 7})
        self.assertEqual(bucket.objects, {})
        self.assertEqual(bucket.pending_puts, {0: ("ambiguous", 7)})
        self.assertEqual(bucket.unresolved_puts, {"ambiguous"})

    def test_request_that_passed_outer_check_is_blocked_after_ambiguous_put(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.name = "fixture"
        bucket.upstream = 9000
        bucket.deadline = None
        bucket.objects = {}
        bucket.pending_puts = {}
        bucket.unresolved_puts = set()
        bucket.next_reservation = 0
        bucket.counts = {
            "requests": 0, "peak_count": 0, "peak_bytes": 0,
            "peak_inflight": 0, "containment_stops": 0,
        }
        bucket.inflight = 0
        bucket.fault = None
        bucket.hit = threading.Event()
        bucket.error = None
        bucket.request_budget = RequestBudget()
        bucket.operations = {}
        bucket.operations_by_class = {}
        bucket.operations_inflight = 0
        bucket.compactions_capture = None
        bucket.compactions_capture_incomplete = False
        actual = {}

        class DurableThenLost:
            def request(self, method, path, body, headers):
                actual[path.rsplit("/", 1)[-1]] = len(body)

            def getresponse(self):
                raise ConnectionResetError("Silo committed but its response was lost")

            def close(self):
                pass

        original = bucket._exchange
        entered, release = threading.Event(), threading.Event()

        def delayed(method, path, headers, body):
            if path.endswith("/later"):
                entered.set()
                if not release.wait(5):
                    raise TimeoutError("test ordering timed out")
            return original(method, path, headers, body)

        bucket._exchange = delayed
        outcome = []

        def later_request():
            try:
                bucket.exchange("PUT", "/fixture/later", {"Content-Length": "5"}, b"later")
            except Exception as error:  # noqa: BLE001 - collect the expected containment stop
                outcome.append(error)

        with patch("native_silo.HTTPConnection", return_value=DurableThenLost()):
            thread = threading.Thread(target=later_request)
            thread.start()
            self.assertTrue(entered.wait(5))
            with self.assertRaises(ConnectionResetError):
                bucket.exchange("PUT", "/fixture/ambiguous", {"Content-Length": "7"}, b"payload")
            release.set()
            thread.join(5)

        self.assertFalse(thread.is_alive())
        self.assertEqual(actual, {"ambiguous": 7})
        self.assertEqual(bucket.unresolved_puts, {"ambiguous"})
        self.assertEqual(len(outcome), 1)
        self.assertRegex(str(outcome[0]), "full LIST reconciliation")
        self.assertEqual(bucket.counts["containment_stops"], 1)

    def test_stats_snapshot_copies_nested_statuses(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.request_budget = RequestBudget()
        bucket.error = None
        bucket.objects = {}
        bucket.counts = {}
        bucket.operations = {"GET": {"statuses": {"404": 1}}}
        bucket.operations_by_class = {"wal": {"GET": {"statuses": {"404": 1}}}}
        bucket.fault_events = [{"fault": "list503", "request": 1, "path": "/bucket?list-type=2"}]
        bucket.transport_failures = {}
        bucket.transport_failure_events = []
        bucket.transport_failure_total = 0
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
        bucket.request_budget = RequestBudget()
        bucket.transport_failures = {}
        bucket.transport_failure_events = []
        bucket.transport_failure_total = 0
        handler = Handler.__new__(Handler)
        handler.server = SimpleNamespace(bucket=bucket)
        handler.command = "PUT"
        handler.path = "/bucket/key"
        handler.headers = {"Content-Length": "4"}
        handler.rfile = io.BytesIO(b"abc")
        handler.forward()
        self.assertEqual(bucket.transport_failures, {"incomplete_request": {"PUT": 1}})
        self.assertEqual(bucket.transport_failure_events[0]["path"], "key")
        self.assertNotIn("bucket", bucket.transport_failure_events[0]["path"])
        self.assertEqual(bucket.request_budget.stats()["product"], 1)

        handler.headers = {"Content-Length": "0"}
        handler.rfile = io.BytesIO()
        bucket.exchange = lambda *_: (200, [], b"data")
        handler.send_response_only = lambda *_: None
        handler.send_header = lambda *_: None
        handler.end_headers = lambda: None

        class FailedWrite:
            def write(self, _):
                raise ConnectionResetError("client disconnected")

        handler.wfile = FailedWrite()
        handler.forward()
        self.assertEqual(bucket.transport_failures["delivery_failure"], {"PUT": 1})
        self.assertEqual(bucket.transport_failure_events[1]["status"], 200)
        self.assertEqual(bucket.request_budget.stats()["product"], 2)

    def test_exhausted_product_budget_stops_before_reading_request_body(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.request_budget = RequestBudget()
        bucket.error = None
        for _ in range(PRODUCT_LIMIT):
            self.assertTrue(bucket.request_budget.product_request())

        class Body:
            read_count = 0

            def read(self, _):
                self.read_count += 1
                return b"data"

        body = Body()
        handler = Handler.__new__(Handler)
        handler.server = SimpleNamespace(bucket=bucket)
        handler.command = "PUT"
        handler.path = "/bucket/key"
        handler.headers = {"Content-Length": "4"}
        handler.rfile = body
        handler.forward()
        self.assertEqual(body.read_count, 0)
        self.assertIsInstance(bucket.error, AssertionError)
        self.assertEqual(bucket.request_budget.stats()["product"], PRODUCT_LIMIT)
        self.assertEqual(bucket.request_budget.stats()["refused"], 1)

    def test_malformed_and_unsupported_wire_requests_consume_product_budget(self):
        for wire in (b"incomplete", b"BREW /bucket/key HTTP/1.1\r\nHost: x\r\n\r\n"):
            bucket = Bucket.__new__(Bucket)
            bucket.lock = threading.Lock()
            bucket.request_budget = RequestBudget()
            bucket.error = None
            bucket.wire_operations = {}
            bucket.wire_handler_iterations = 0
            handler = Handler.__new__(Handler)
            handler.server = SimpleNamespace(bucket=bucket)
            handler.rfile = io.BytesIO(wire)
            handler.wfile = io.BytesIO()
            handler.close_connection = True
            Handler.handle_one_request(handler)
            self.assertEqual(bucket.request_budget.stats()["product"], 1)
            self.assertEqual(sum(op["requests"] for op in bucket.wire_operations.values()), 1)
            self.assertEqual(sum(op["incomplete"] for op in bucket.wire_operations.values()), 1)

    def test_signed_request_sends_bounded_binary_payload_on_stdin(self):
        output = b"HTTP/1.1 200 OK\r\nETag: \"fixture\"\r\n\r\n"
        with patch(
            "silo_smoke.subprocess.run",
            return_value=subprocess.CompletedProcess([], 0, output, b""),
        ) as run:
            result = signed_request("PUT", "/object", b"\0\xffpayload", base="http://127.0.0.1/bucket")
        self.assertEqual(result[0:3], (200, '"fixture"', b""))
        command = run.call_args.args[0]
        self.assertEqual(command[command.index("--data-binary") + 1], "@-")
        self.assertEqual(run.call_args.kwargs["input"], b"\0\xffpayload")

    def test_fixture_ulid_uses_canonical_crockford_encoding(self):
        value = 0x0123456789ABCDEF0123456789ABCDEF
        expected = "014D2PF2DBSQQG28T5CY4TQKFF"
        self.assertEqual(fixture_ulid(value), expected)
        self.assertLessEqual(fixture_ulid(value)[0], "7")
        self.assertEqual(fixture_ulid()[:10], "0000000000")
        timestamp = 17_000
        timed = fixture_ulid((timestamp << 80) | 1)
        self.assertEqual(ulid_timestamp_ms(timed), timestamp)
        with self.assertRaisesRegex(ValueError, "out of range"):
            fixture_ulid(1 << 128)

    def test_gc_cutoff_requires_completed_compaction_and_uses_tightest_barrier(self):
        gc = {
            "min_age_ms": 1000,
            "compaction_low_watermark_ms": 5000,
            "newest_l0_ms": 6000,
            "compactions": [{"status": "Completed"}],
        }
        self.assertEqual(gc_cutoff_ms(gc, 7000), 5000)
        self.assertEqual(gc_cutoff_ms(gc, 1500), 500)
        gc["compactions"] = [{"status": "Running"}]
        self.assertIsNone(gc_cutoff_ms(gc, 7000))

    def test_operation_status_and_payloads(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.operations = {}
        bucket.operations_by_class = {}
        bucket.operations_inflight = 0
        bucket.request_budget = RequestBudget()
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
        bucket.request_budget = RequestBudget()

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
        bucket.request_budget = RequestBudget()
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
        bucket.request_budget = RequestBudget()
        bucket._exchange = lambda *_: None
        self.assertIsNone(bucket.exchange("PUT", "/bucket/db/compactions/1.compactions", {}, b"bytes"))
        self.assertTrue(bucket.compactions_capture_incomplete)

    def test_concurrent_last_product_slot_is_charged_once_and_cleanup_is_reserved(self):
        budget = RequestBudget()
        for _ in range(PRODUCT_LIMIT - 1):
            self.assertTrue(budget.product_request())
        start = threading.Barrier(3)
        result = []

        def charge():
            start.wait(timeout=5)
            result.append(budget.product_request())

        threads = [threading.Thread(target=charge) for _ in range(2)]
        for thread in threads:
            thread.start()
        start.wait(timeout=5)
        for thread in threads:
            thread.join(timeout=5)
        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual(sorted(result), [False, True])
        state = budget.stats()
        self.assertEqual(state["product"], PRODUCT_LIMIT)
        self.assertTrue(state["product_stopped"])
        for _ in range(CONTROL_LIMIT - CLEANUP_RESERVE):
            self.assertTrue(budget.control_request())
        self.assertFalse(budget.control_request())
        for _ in range(CLEANUP_RESERVE):
            self.assertTrue(budget.control_request(cleanup=True))
        self.assertFalse(budget.control_request(cleanup=True))
        state = budget.stats()
        self.assertEqual(state["total"], 8192)
        self.assertEqual(state["control"], CONTROL_LIMIT)
        self.assertEqual(state["cleanup"], CLEANUP_RESERVE)
        self.assertEqual(state["refused"], 3)

    def test_denied_product_request_never_reaches_the_endpoint(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.error = None
        bucket.request_budget = RequestBudget()
        for _ in range(PRODUCT_LIMIT):
            self.assertTrue(bucket.request_budget.product_request())
        dispatched = []
        bucket._exchange = lambda *args: dispatched.append(args)
        with self.assertRaisesRegex(AssertionError, "product request budget"):
            bucket.exchange("GET", "/bucket/key", {}, b"")
        self.assertEqual(dispatched, [])
        self.assertEqual(bucket.request_budget.stats()["total"], PRODUCT_LIMIT)

    def test_direct_control_requests_are_charged_before_dispatch(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.error = None
        bucket.base = "http://127.0.0.1:9000/native-test"
        bucket.request_budget = RequestBudget()
        calls = []
        with patch("native_silo.request", side_effect=lambda *args, **kwargs: calls.append(args)):
            for _ in range(CONTROL_LIMIT - CLEANUP_RESERVE):
                bucket.control_request("GET")
            with self.assertRaisesRegex(AssertionError, "control request budget"):
                bucket.control_request("GET")
            self.assertEqual(len(calls), CONTROL_LIMIT - CLEANUP_RESERVE)
            for _ in range(CLEANUP_RESERVE):
                bucket.control_request("GET", cleanup=True)
            with self.assertRaisesRegex(AssertionError, "control request budget"):
                bucket.control_request("GET", cleanup=True)
            self.assertEqual(len(calls), CONTROL_LIMIT)


if __name__ == "__main__":
    unittest.main()
