"""Offline MS-106 diagnostic controls, with no live store or database."""
import json
from pathlib import Path
import socket
import sys
import threading
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from native_read_profile import ReadLedger, list_class, report
from native_silo import Handler, RequestBudget


def reply(token=None):
    extra = "" if token is None else f"<NextContinuationToken>{token}</NextContinuationToken>"
    flag = "false" if token is None else "true"
    return (f'<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f"<IsTruncated>{flag}</IsTruncated>{extra}</ListBucketResult>").encode()


def wire(rows):
    result = {}
    for _, _, method, _, _, incoming, outgoing in rows:
        counts = result.setdefault(method, {"requests": 0, "request_bytes": 0, "response_bytes": 0})
        counts["requests"] += 1
        counts["request_bytes"] += incoming
        counts["response_bytes"] += outgoing
    return result


def classes(rows):
    result = {}
    for _, _, method, cls, status, *_ in rows:
        counts = result.setdefault(cls, {}).setdefault(method, {"statuses": {}})["statuses"]
        counts[str(status)] = counts.get(str(status), 0) + 1
    return result


def mark(name, end, rows):
    return name, end, wire(rows), 0


LIST = "/bucket/?list-type=2&prefix=fixture%2Fmanifest%2F"
NEXT = LIST + "&continuation-token=hidden%2Btoken"


class ReadProfileTests(unittest.TestCase):
    def test_socket_read_classes_and_wire_totals_without_identifiers(self):
        ledger = ReadLedger(10)
        bucket = SimpleNamespace(lock=threading.Lock(), wire_handler_iterations=0, wire_operations={},
                                 request_budget=RequestBudget(), read_trace=[], read_ledger=ledger, error=None)
        cases = [
            ("/bucket/fixture/manifest/0002.manifest", 404, b"private"),
            ("/bucket/fixture/gc/manifest.boundary", 304, b""),
            ("/bucket/fixture/compactions/0002.compactions", 404, b"private"),
            ("/bucket/fixture/gc/compactions.boundary", 200, b"12345"),
            (LIST, 200, reply("hidden+token")), (NEXT, 200, reply()),
        ]
        for path, status, data in cases:
            bucket.exchange = lambda *args: (status, [("Content-Length", str(len(data)))], data)
            client, server = socket.socketpair()
            with client, server:
                client.settimeout(1)
                conditional = "if-none-match: private-tag\r\n" if path.endswith("boundary") else ""
                client.sendall(f"GET {path} HTTP/1.0\r\n{conditional}\r\n".encode())
                Handler(server, None, SimpleNamespace(bucket=bucket))
                self.assertIn(str(status).encode(), client.recv(4096))
        self.assertIsNone(bucket.error)
        rows = bucket.read_trace
        self.assertEqual(wire(rows), {method: {key: val for key, val in counts.items() if key != "incomplete"}
                                      for method, counts in bucket.wire_operations.items()})
        phases = [("both", rows[-1][1], bucket.wire_operations, 0)]
        out = report(ledger, rows, [], phases, classes(rows), [])
        self.assertEqual([d[:2] for d in out["details"]], [
            ("manifest_version", False), ("manifest_boundary", True),
            ("compactions_version", False), ("compactions_boundary", True),
            ("manifest", False), ("manifest", False)])
        self.assertEqual(out["pages_per_traversal"], {1: 2})
        self.assertEqual(sum(g[7] for g in out["groups"]), 6)
        self.assertTrue(all(g[5] == "unknown" for g in out["groups"]))
        for secret in ("hidden", "fixture", "private", "0002", "12345", "IsTruncated"):
            self.assertNotIn(secret, json.dumps(out))

    def test_interleaved_prefixes_and_continuations(self):
        ledger = ReadLedger(8)
        self.assertEqual([list_class(p) for p in ("", "a/wal/", "a/compacted", "a/compactions/", "a/other")],
                         ["root", "wal", "sst", "compactions", "unknown"])
        a = ledger.observe(LIST, {}, 200, reply("hidden+token"))
        b = ledger.observe(LIST.replace("manifest", "wal"), {}, 200, reply("hidden+token"))
        self.assertNotEqual(a[2], b[2])
        c = ledger.observe(NEXT, {}, 200, reply())
        d = ledger.observe(NEXT.replace("manifest", "wal"), {}, 200, reply())
        self.assertEqual((c[2:], d[2:]), ((a[2], 2), (b[2], 2)))
        ledger.finish_worker()

    def test_missing_or_ambiguous_list_evidence_fails_closed(self):
        ledger = ReadLedger(3)
        with self.assertRaisesRegex(AssertionError, "orphan"):
            ledger.observe(NEXT, {}, 200, reply())
        ledger.observe(LIST, {}, 200, reply("hidden+token"))
        with self.assertRaisesRegex(AssertionError, "missing"):
            ledger.finish_worker()
        with self.assertRaisesRegex(AssertionError, "ambiguous"):
            ledger.observe(LIST, {}, 200, reply("hidden+token"))
        for body in (b"bad", b"<ListBucketResult/>", reply().replace(b"false", b"true"),
                     reply().replace(b"ListBucketResult", b"Other"),
                     reply().replace(b"</ListBucketResult>", b"<IsTruncated>true</IsTruncated></ListBucketResult>"),
                     b'<?xml version="1.0" encoding="synthetic-marker"?>' + reply()):
            with self.assertRaises(AssertionError) as failed:
                ledger.observe(LIST, {}, 200, body)
            self.assertNotIn("synthetic-marker", str(failed.exception))

    def test_terminal_page_cannot_disappear_even_if_wire_sample_is_recomputed(self):
        ledger = ReadLedger(4)
        ledger.details.append(ledger.observe(LIST, {}, 200, reply("hidden+token")))
        ledger.observe(NEXT, {}, 200, reply())
        rows = [(1, 3, "LIST", "shared", 200, 10, 20)]
        with self.assertRaisesRegex(AssertionError, "missing LIST page"):
            report(ledger, rows, [], [mark("startup", 5, rows)], classes(rows), [])

    def test_completion_phase_crossings_and_reconciliation_controls(self):
        rows = [(1, 5, "GET", "manifest", 404, 10, 20), (6, 12, "GET", "other/mixed", 304, 11, 12)]
        ledger = ReadLedger(2)
        ledger.details = [("manifest_version", False, None, None), ("manifest_boundary", True, None, None)]
        marks = [mark("startup", 10, rows[:1]), mark("shutdown", 15, rows)]
        spans = [("commit", 0, 7), ("inventory", 8, 15)]
        out = report(ledger, rows, spans, marks, classes(rows), [])
        self.assertEqual(out["contexts"], [(0, 0, False), (1, None, True)])
        self.assertEqual(out["groups"][1][5], "crossing")
        with self.assertRaisesRegex(AssertionError, "class/status"):
            report(ledger, rows, spans, marks, {}, [])
        ledger.details.reverse()
        with self.assertRaisesRegex(AssertionError, "GET class"):
            report(ledger, rows, spans, marks, classes(rows), [])
        ledger.details.reverse()
        marks[0][2]["GET"]["response_bytes"] += 1
        with self.assertRaisesRegex(AssertionError, "wire mismatch"):
            report(ledger, rows, spans, marks, classes(rows), [])
        ledger.details.pop()
        with self.assertRaisesRegex(AssertionError, "missing read"):
            report(ledger, rows, spans, marks, classes(rows), [])

    def test_inventory_sweep_and_pressure_turns_with_unknown_background_work(self):
        spans = [("retention", 1, 2), ("collection", 2, 8), ("inventory", 8, 10),
                 ("retention", 12, 13), ("inventory", 13, 15),
                 ("retention", 18, 19), ("inventory", 19, 21), ("collection", 21, 27),
                 ("inventory", 27, 29)]
        starts = [3, 8, 13, 19, 23, 28, 32]
        unit = 10_000_000
        rows = [(t * unit, (t + 1) * unit, "LIST", "shared", 200, 15, 20) for t in starts]
        ledger = ReadLedger(10)
        ledger.details = [ledger.observe(LIST, {}, 200, reply()) for _ in starts]
        # The first command finishes before 60 ms but sampling is 1 ns over.
        # The second read hits exactly 60 ms and its command starts after the tick.
        windows = [{"commands_ns": [[("snapshot", 0, 5 * unit)], [("snapshot", 16 * unit, 17 * unit)]],
                    "snapshot_schedule": [(0, 0), (.12, .12)],
                    "read_responses": [(1, 0, 6 * unit + 1), (2, 0, 18 * unit)],
                    "elapsed_seconds": .4, "event_receipt_monotonic_ns": [(1, 1), (2, 2)]}]
        phases = [mark("before", 0, []), mark("workload", 40 * unit, rows)]
        report(ledger, rows, [(k, a * unit, b * unit) for k, a, b in spans], phases, classes(rows), windows)
        activity = windows[0]["read_activity"]
        self.assertEqual(activity["list_pages_outside_single_owner_span"], 1)
        self.assertEqual(activity["monitor_turns"][1]["overlapping_batches"], [1])
        self.assertEqual(activity["rates"]["LIST_requests"]["per_change"], 3.5)
        self.assertEqual([(t["kind"], t["contained_list_pages"], t["over_60ms"]) for t in activity["monitor_turns"]],
                         [("collection", 2, [0]), ("inventory_only", 1, []), ("pressure_collection", 3, [])])


if __name__ == "__main__":
    unittest.main()
