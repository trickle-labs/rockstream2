import json
import socket
import time
import unittest
from unittest.mock import patch

from benchmark_native_overlap import (
    access_delta,
    check_diagnostic_lateness,
    check_snapshot_lateness,
    class_delta,
    delta,
    measure_first_cold_update,
    measured_reads,
    percentile,
    read_snapshot,
    receive_datagram,
    require_commit_bracket,
    require_event_cuts,
    require_latency_samples,
    require_snapshot_schedule,
    retry_cold_samples,
    retry_sample,
    snapshot_period,
    timed_request,
    workload_and_trace_time,
)


class MeasurementTests(unittest.TestCase):
    def test_snapshot_helper_preserves_distinct_result_definitions(self):
        expected = {
            "sales": {"cut": 9, "rows": [["North", 2, "3000"]]},
            "r2": {"cut": 9, "rows": [["North", 2]]},
            "r3": {"cut": 9, "rows": [["North", "3000"]]},
            "r4": {"cut": 9, "rows": [["North", 1]]},
            "r5": {"cut": 9, "rows": [["North", "100"]]},
            "orders": {"cut": 9, "rows": []},
        }
        values, orders, _ = read_snapshot(lambda command: {"ok": True} if command in ("begin", "end")
                                         else expected[command], 5)
        self.assertEqual(values, [expected[name] for name in ("sales", "r2", "r3", "r4", "r5")])
        self.assertEqual(orders, expected["orders"])

    def test_diagnostic_schedule_keeps_gate_and_original_failure(self):
        check_diagnostic_lateness(1, 1.099, dict)
        with self.assertRaisesRegex(AssertionError, "snapshot read schedule missed"):
            check_diagnostic_lateness(1, 1.1, lambda: 1 / 0)
        timings = []
        with self.assertRaisesRegex(ValueError, "injected"):
            timed_request(lambda _: (_ for _ in ()).throw(ValueError("injected")), "sales", timings)
        self.assertEqual(len(timings), 1)
        self.assertEqual(timings[0][0], "sales")
        self.assertLessEqual(timings[0][1], timings[0][2])

    def test_injected_snapshot_delay_is_localized_to_command(self):
        next_read = time.monotonic() + .2
        values = {"cut": 9, "rows": []}
        delayed = False
        def delayed_ask(command):
            nonlocal delayed
            if command == "sales":
                if not delayed:
                    delayed = True
                    time.sleep(.35)
                return values
            if command == "orders":
                return values
            return {"ok": True}

        _, _, previous_stages = read_snapshot(delayed_ask, 1)
        with self.assertRaisesRegex(AssertionError, "snapshot read schedule missed") as caught:
            check_diagnostic_lateness(next_read, time.monotonic(), lambda: previous_stages)
        detail = json.loads(str(caught.exception).split(": ", 1)[1])
        commands = detail["context"]["commands_ns"]
        self.assertEqual([row[0] for row in commands], ["begin", "sales", "sales", "sales", "sales", "sales", "orders", "end"])
        sales_delay = commands[1][2] - commands[1][1]
        self.assertGreaterEqual(sales_delay, 300_000_000)
        self.assertLessEqual(detail["lateness"] * 1_000_000_000, sales_delay)

    def test_retry_samples_require_both_nonnegative_counters(self):
        value = {"scheduled_object": 1, "scheduled_multipart": 0}
        self.assertEqual(retry_sample({"retry_notifications": value}), value)
        for bad in ({}, {"scheduled_object": 1},
                    {"scheduled_object": -1, "scheduled_multipart": 0},
                    {"scheduled_object": True, "scheduled_multipart": 0}):
            with self.assertRaises(AssertionError):
                retry_sample({"retry_notifications": bad})
        ready = {"retry_notifications": value}
        final = {"retry_notifications": {"scheduled_object": 2, "scheduled_multipart": 0}}
        self.assertEqual(retry_cold_samples(ready, final),
                         {"ready": value, "final": final["retry_notifications"]})
        with self.assertRaises(ValueError):
            retry_cold_samples(final, ready)

    def test_cold_commit_must_fall_within_clock_adjusted_bracket(self):
        start = (1_000_000, 2_000_000, 10)
        feedback = (2_000_000, 3_000_000, 10)
        verified = (3_000_000, 4_000_000, 10)
        require_commit_bracket(2_500_000, start, feedback, verified)
        for invalid in (1_900_000, 3_100_000):
            with self.assertRaisesRegex(AssertionError, 'outside start/feedback'):
                require_commit_bracket(invalid, start, feedback, verified)
        with self.assertRaisesRegex(AssertionError, 'clock offset'):
            require_commit_bracket(2_500_000, start, feedback, (3_000_000, 15_000_001, 10))

    def test_cold_update_requires_correct_result_and_commit_timestamp(self):
        clocks = [(100, 1100, 2), (200, 1200, 2), (300, 1300, 2)]
        with patch('benchmark_native_overlap.clock_pair', side_effect=clocks), \
                patch('benchmark_native_overlap.source_commit', return_value=(10, 7)), \
                patch('benchmark_native_overlap.checks.drain') as drain, \
                patch('benchmark_native_overlap.verify') as verify:
            result = measure_first_cold_update(lambda _: '1', object(), 2)
            self.assertEqual(result['commit_to_verified_ns'], 300)
            self.assertEqual(result['start_to_verified_ns'], 200)
            drain.assert_called_once()
            verify.assert_called_once()
        with patch('benchmark_native_overlap.clock_pair', side_effect=clocks), \
                patch('benchmark_native_overlap.source_commit', return_value=(10, 7)), \
                patch('benchmark_native_overlap.checks.drain'), \
                patch('benchmark_native_overlap.verify', side_effect=AssertionError('wrong result')):
            with self.assertRaisesRegex(AssertionError, 'wrong result'):
                measure_first_cold_update(lambda _: '1', object(), 2)
        with patch('benchmark_native_overlap.clock_pair', side_effect=clocks), \
                patch('benchmark_native_overlap.source_commit', return_value=(10, 7)), \
                patch('benchmark_native_overlap.checks.drain'), \
                patch('benchmark_native_overlap.verify'):
            with self.assertRaisesRegex(AssertionError, 'missing cold-update'):
                measure_first_cold_update(lambda _: '', object(), 2)

    def test_snapshot_profiles_keep_fixed_lateness_gate(self):
        self.assertEqual(snapshot_period(5), .2)
        self.assertEqual(snapshot_period(10), .1)
        for invalid in (0, 6, 20):
            with self.assertRaises(ValueError):
                snapshot_period(invalid)
        check_snapshot_lateness(0, .099)
        with self.assertRaises(AssertionError):
            check_snapshot_lateness(0, .1)

    def test_snapshot_schedule_rejects_missing_regression_and_wrong_cadence(self):
        require_snapshot_schedule(10, 5, [(10, 10.001), (10.2, 10.201)])
        long_uptime = 100_000_000.0
        require_snapshot_schedule(long_uptime, 10,
                                  [(long_uptime + i * .1, long_uptime + i * .1) for i in range(200)])
        for samples in ([], [(10, 10.001), (10.1, 10.101)],
                        [(10, 10.001), (10.2, 10.199)], [(10, 10.101)]):
            with self.assertRaises(AssertionError):
                require_snapshot_schedule(10, 5, samples)

    def test_delayed_trace_does_not_inflate_workload_duration(self):
        self.assertEqual(workload_and_trace_time(1, 3, 12), (2, 9))
        with self.assertRaises(AssertionError):
            workload_and_trace_time(1, 3, 2)

    def test_measured_reads_delay_missing_duplicates_and_clock_step(self):
        commits = [(10, 1, 100), (20, 2, 150)]
        responses = [(20, 300, 50)]
        self.assertEqual([row[4] for row in measured_reads(commits, responses, [0, 1])], [200, 150])
        delayed = [(20, 500, 50)]
        self.assertEqual(measured_reads(commits, delayed, [0])[0][4], 400)
        for bad_commits, bad_responses, offsets in (
            ([(10, 1, None)], responses, [0]),
            ([(10, 1, 100), (20, 1, 150)], responses, [0]),
            ([(10, 1, 100), (10, 2, 150)], responses, [0]),
            (commits, [(10, 110, 30)], [0]),
            (commits, [(20, 300, 50), (10, 400, 60)], [0]),
            (commits, responses, [0, 10_000_001]),
            ([(10, 1, 400)], responses, [0]),
        ):
            with self.assertRaises(AssertionError):
                measured_reads(bad_commits, bad_responses, offsets)

    def test_latency_samples_reject_missing_duplicate_and_invalid(self):
        require_latency_samples({10, 20}, [(10, .1), (20, .2)])
        for samples in ([(10, .1)], [(10, .1), (10, .2)], [(10, .1), (20, float("nan"))],
                        [(10, -.1), (20, .2)]):
            with self.assertRaises(AssertionError):
                require_latency_samples({10, 20}, samples)

    def test_datagram_timeout_does_not_end_reader(self):
        receiver, sender = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
        with receiver, sender:
            receiver.settimeout(.01)
            self.assertIsNone(receive_datagram(receiver))
            sender.send(b"MS106_COMMIT 12")
            self.assertEqual(receive_datagram(receiver), b"MS106_COMMIT 12")

    def test_event_cuts_reject_missing_and_extra_events(self):
        require_event_cuts({10, 20}, {10: 1.0, 20: 2.0})
        with self.assertRaises(AssertionError):
            require_event_cuts({10}, {10: 1.0, 20: 2.0})
        with self.assertRaises(AssertionError):
            require_event_cuts({10, 20}, {10: 1.0})

    def test_object_class_delta_rejects_missing_class(self):
        self.assertEqual(class_delta({"wal": {"PUT": {"requests": 1}}},
                                     {"wal": {"PUT": {"requests": 3}}})["wal"]["PUT"]["requests"], 2)
        with self.assertRaises(ValueError):
            class_delta({"wal": {}}, {})

    def test_access_delta_tracks_engines_and_rejects_regression(self):
        before = {"instrumented": True, "source_map_accesses": 3, "result_map_accesses": {"sales": 8},
                  "unfiltered": {"probes": 4}, "filtered": {"probes": 2}}
        after = {"instrumented": True, "source_map_accesses": 4, "result_map_accesses": {"sales": 10},
                 "unfiltered": {"probes": 7}, "filtered": {"probes": 3}}
        for name in ("read_state_rows", "read_copied_rows", "recovery_source_rows",
                     "recovery_result_rows", "head_serialized_bytes"):
            before[name], after[name] = 0, 1
        self.assertEqual(access_delta(before, after)["unfiltered"]["probes"], 3)
        with self.assertRaises(ValueError):
            access_delta(after, before)
        after["filtered"] = None
        with self.assertRaises(ValueError):
            access_delta(before, after)

    def test_counter_delta_and_missing_class(self):
        self.assertEqual(delta({"GET": {"requests": 3}},
                               {"GET": {"requests": 5}, "PUT": {"requests": 1}}),
                         {"GET": {"requests": 2}, "PUT": {"requests": 1}})
        with self.assertRaises(ValueError):
            delta({"GET": {"requests": 3}}, {"GET": {"requests": 2}})
        with self.assertRaises(ValueError):
            delta({"GET": {"requests": 3}}, {})
        before = {"GET": {"statuses": {"200": 2}}}
        after = {"GET": {"statuses": {"200": 3, "404": 1, "503": 2}}}
        self.assertEqual(delta(before, after)["GET"]["statuses"], {"200": 1, "404": 1, "503": 2})
        with self.assertRaises(ValueError):
            delta({"GET": {"statuses": {"200": 2}}}, {"GET": {"statuses": {"200": 1}}})
        with self.assertRaises(ValueError):
            delta({"GET": {"statuses": {"200": 1}}}, {"GET": {"statuses": {}}})

    def test_tail_uses_nearest_rank(self):
        self.assertEqual(percentile([3, 1, 2], 0.5), 2)
        self.assertEqual(percentile([3, 1, 2], 0.99), 3)
        with self.assertRaises(ValueError):
            percentile([], 0.99)


if __name__ == "__main__":
    unittest.main()
