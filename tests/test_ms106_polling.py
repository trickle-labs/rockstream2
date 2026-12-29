"""Deterministic controls for MS-106 reader timing and exact-cut coverage."""
from pathlib import Path
import sys
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import benchmark_native_overlap as bench


class PollingTests(unittest.TestCase):
    def test_phase_changes_origin_only(self):
        for offset in (0, 50, 100, 150):
            origin = 10 + bench.snapshot_phase(5, offset, 125)
            self.assertEqual(origin, 10 + offset / 1000)
            bench.require_snapshot_schedule(origin, 5, [(origin, origin), (origin + .2, origin + .21)])
            with self.assertRaisesRegex(AssertionError, "missed"):
                bench.require_snapshot_schedule(origin, 5, [(origin, origin + .101)])
        for args in ((5, -1, 0), (5, 200, 0), (10, 100, 0), (10, 0, 101), (5, 0, -1)):
            with self.assertRaises(ValueError):
                bench.snapshot_phase(*args)

    def test_hint_already_received_and_lost_wakeup(self):
        process = SimpleNamespace(event_lock=threading.Condition(), latest_cut=4, event_error=[])
        wait = bench.wait_for_publication
        self.assertEqual(wait(process, 3, 10, 0), "disabled")
        self.assertEqual(wait(process, 3, 10, 125), "ready")
        with patch.object(bench, "monotonic_seconds", return_value=10.1):
            with patch.object(process.event_lock, "wait_for", return_value=False) as blocked:
                self.assertEqual(wait(process, 4, 10, 125), "timeout")
                self.assertAlmostEqual(blocked.call_args.args[1], .025)
                self.assertEqual(wait(process, 4, 10, 50), "timeout")
                blocked.assert_called_once()

    def test_spurious_wake_rechecks_cut_and_trace_failure_aborts(self):
        process = SimpleNamespace(event_lock=threading.Condition(), latest_cut=4, event_error=[])
        hints = iter([4, 6])

        def wake(timeout):
            process.latest_cut = next(hints)

        with patch.object(process.event_lock, "wait", side_effect=wake) as blocked:
            self.assertEqual(bench.wait_for_publication(process, 4, bench.monotonic_seconds(), 125), "woken")
            self.assertEqual(blocked.call_count, 2)
        process.event_error.append("duplicate event")
        with self.assertRaisesRegex(AssertionError, "duplicate event"):
            bench.wait_for_publication(process, 4, 10, 125)

    def test_coverage_does_not_credit_superseding_or_repeated_reads(self):
        # Two one-cut openings separated by an unsampled clear state.
        oracle = [([[["West", 1, cents]]], []) for cents in ("1100", "1000", "1200", "900")]
        events = [(10, 15), (20, 32), (30, 58), (40, 72)]
        commits = [(cut, i, 1000 + t - 10) for i, (cut, t) in enumerate(events)]
        schedule = [(t / 1e9, a / 1e9) for t, a in [(0, 0), (10, 10), (30, 30), (40, 45), (70, 70)]]
        dispatches = [("timeout", 2), ("woken", 16), ("timeout", 36), ("woken", 59), ("ready", 73)]
        responses = [(cut, 1000 + t, t, 0) for cut, t in [(1, 5), (10, 25), (10, 44), (30, 65), (40, 81)]]
        observed = bench.measured_reads(commits, responses, [1000])
        self.assertEqual(observed[1][3], 1065)  # At-or-beyond includes 20.
        result = bench.polling_summary(1, oracle, events, schedule, responses, dispatches, observed)
        self.assertEqual(result["published"], 4)
        self.assertEqual(result["matched"], 3)
        self.assertEqual(result["skipped_cut_ids"], [20])
        self.assertEqual((result["west_openings"], result["missed_west_openings"]), (2, 1))
        self.assertEqual(result["prior_response_past_target"], 1)
        self.assertEqual(result["outcomes"], {"woken": 2, "timeout": 2, "disabled": 0, "ready": 1})
        intervals = result["intervals_ns"]
        self.assertEqual(intervals["trace_to_poll"]["p50"], -5)
        self.assertEqual(intervals["trace_to_dispatch"]["p50"], 1)
        self.assertEqual(intervals["trace_to_completion"]["p95"], 10)
        self.assertEqual(intervals["commit_to_completion"]["p95"], 20)
        self.assertEqual(intervals["dispatch_to_completion"]["max"], 9)
        self.assertEqual(intervals["poll_to_dispatch"]["max"], 14)
        for bad in (dispatches[:-1], [("timeout", 6)] + dispatches[1:]):
            with self.assertRaises(AssertionError):
                bench.polling_summary(1, oracle, events, schedule, responses, bad, observed)

    def test_newer_hint_cannot_validate_stale_rows_or_wrong_cut(self):
        rows = [["West", 1, "1100"]]
        orders = bench.checks.active_orders(10, [])
        for sale in (bench.checks.active_sales(9, rows), bench.checks.active_sales(10, [])):
            with self.assertRaises(AssertionError):
                bench.verify_read([sale], orders, 10, ([rows], []))
