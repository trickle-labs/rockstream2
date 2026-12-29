"""Negative controls for the historical MS-106 archive replay."""
from pathlib import Path
import unittest
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
sys.path.insert(0, str(ROOT / 'evidence/ms106'))
from benchmark_native_overlap import list_balance, require_cold_spans
from native_silo import Bucket

from reconcile_lists import archives, explain, replay, wire


class ListAccounting(unittest.TestCase):
    def test_cold_worker_requires_whole_monitor_turns(self):
        for count in (1, 2, 5):
            reads = ["read"] * (count + 1)
            stages = ["stats", *reads, "retention", "collection", "inventory",
                      "admission", "commit", *reads, "retention", "inventory"]
            spans = [(name, i, i + 1) for i, name in enumerate(stages)]
            require_cold_spans(spans, count, False)
            tail = len(stages)
            require_cold_spans(spans + [("stats", tail, tail + 1)], count, True)
            for i, name in enumerate(stages):
                with self.subTest(count=count, stage=name, index=i), self.assertRaises(AssertionError):
                    require_cold_spans(spans[:i] + spans[i + 1:], count, False)

    def test_marker_uses_locked_wire_sample(self):
        with patch.object(Bucket, "control_request", return_value=(200,)), patch.object(Bucket, "start"):
            bucket = Bucket(1)
        self.assertNotIn("read_sample_ns", bucket.stats())
        bucket.read_trace = []

        def clock(_):
            self.assertTrue(bucket.lock.locked())
            return 10

        with patch("native_silo.time.clock_gettime_ns", side_effect=clock):
            sample = bucket.stats()
        first = ("before", sample["read_sample_ns"], sample["wire_operations"], 0)
        second = ("steady", 25, {"LIST": {"requests": 1, "request_bytes": 2, "response_bytes": 3}}, 0)
        spans = [("stats", 11, 14)]
        proxy = [(11, 13, "LIST", "shared", 200, 2, 3)]
        rows = list_balance(spans, proxy, [first, second])["phases"]
        self.assertEqual([(r["crossing_pages"], r["residual_pages"]) for r in rows], [(0, 0), (0, 0)])
        with self.assertRaisesRegex(AssertionError, "invalid LIST completion"):
            list_balance(spans, proxy, [("before", 15, {}, 0), second])

    def test_phase_models_and_signed_residuals(self):
        def mark(name, end, pages):
            return name, end, {"LIST": {"requests": pages, "request_bytes": 2 * pages,
                                         "response_bytes": 3 * pages}}, 0

        spans = [("admission", 0, 2), ("retention", 2, 3), ("collection", 3, 10), ("inventory", 10, 11),
                 ("retention", 11, 12), ("inventory", 12, 13), ("stats", 13, 14),
                 ("admin_collection", 14, 21), ("stats", 21, 22),
                 ("retention", 22, 23), ("inventory", 23, 24), ("collection", 24, 31), ("inventory", 31, 32)]
        proxy = [(i - 1, i, "LIST", "shared", 200, 2, 3) for i in range(2, 33) if i not in (3, 12, 23)]
        # An extra page from an earlier traversal completes during recovery.
        proxy.append((31, 33, "LIST", "shared", 200, 2, 3))
        phases = [mark("workload", 11, 9), mark("steady", 14, 11), mark("drain", 22, 19),
                  mark("shutdown", 32, 28), mark("cold_recovery", 35, 29)]
        rows = list_balance(spans, proxy, phases)["phases"]
        self.assertEqual([r["single_page_model"] for r in rows], [9, 2, 8, 9, 0])
        self.assertEqual([r["residual_pages"] for r in rows], [0, 0, 0, 0, 1])
        self.assertEqual(rows[-1]["crossing_pages"], 1)
        self.assertEqual(rows[3]["completed_stages"]["inventory"], 2)
        split = [mark("workload", 7, 5), mark("drain", 35, 29)]
        rows = list_balance(spans, proxy, split)["phases"]
        self.assertEqual([r["residual_pages"] for r in rows], [4, -3])
        self.assertEqual(rows[1]["crossing_stages"], 1)
        with self.assertRaisesRegex(AssertionError, "invalid LIST phase"):
            list_balance(spans, proxy[:-1], phases)
        phases[1][2]["LIST"]["request_bytes"] += 1
        with self.assertRaisesRegex(AssertionError, "byte mismatch"):
            list_balance(spans, proxy, phases)

    def test_all_archived_windows(self):
        pairs, totals, gaps = replay(archives(ROOT / 'evidence/ms106'))
        self.assertEqual(sum(pairs.values()), 267)
        self.assertEqual(sum(pairs[i, 241, 40] for i in range(3)), 23)
        self.assertEqual(totals, {843: 5, 851: 80, 859: 4})
        self.assertEqual(gaps, [("http-byte-comparison", (0, 0, 1), 2, "admin_", 1, 21225, 39)])

    def test_one_phase_crossing(self):
        self.assertEqual(explain(40, 0, 39, 21225, 480, 2), (5, 1))
        with self.assertRaisesRegex(ValueError, "phase difference"):
            explain(40, 0, 39, 21225, 480, 0)

    def test_extra_wire_page(self):
        with self.assertRaisesRegex(ValueError, "phase difference"):
            explain(40, 0, 41, 22209, 480, 2)

    def test_bytes_can_disprove_a_count_fit(self):
        self.assertEqual(explain(233, 97, 233, 120357, 480, 0), (17, 0))
        # Same count, one WAL request replaced by a root, or one entire
        # seven-prefix scan replaced by seven roots.
        for missing in (67, 501):
            with self.assertRaises(ValueError):
                explain(233, 97, 233, 120357 - missing, 480, 0)

    def test_incomplete_wire(self):
        with self.assertRaisesRegex(ValueError, "incomplete"):
            wire({"worker_proxy_http": {"LIST": {"incomplete": 1}}}, "")


if __name__ == "__main__":
    unittest.main()
