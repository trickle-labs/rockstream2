import socket
import unittest
from unittest.mock import patch

from benchmark_native_overlap import (
    access_delta,
    check_read_schedule,
    class_delta,
    delta,
    diagnostic_result,
    measured_reads,
    percentile,
    receive_datagram,
    require_event_cuts,
    require_latency_samples,
    timed_request,
    workload_and_trace_time,
)


class MeasurementTests(unittest.TestCase):
    def test_timed_request_records_each_command_even_on_failure(self):
        timings = []
        with patch("benchmark_native_overlap.time.monotonic_ns", side_effect=[100, 250, 300, 600]):
            self.assertEqual(timed_request(lambda command: command, "sales", timings), "sales")
            with self.assertRaises(ZeroDivisionError):
                timed_request(lambda _: 1 / 0, "orders", timings)
        self.assertEqual(timings, [("sales", 100, 250), ("orders", 300, 600)])

    def test_delayed_read_reports_failure_without_relaxing_schedule(self):
        check_read_schedule(10.0, 10.099, {"completed_reads": 9})
        with self.assertRaisesRegex(AssertionError, '"completed_reads": 9'):
            check_read_schedule(10.0, 10.101, {"completed_reads": 9})

    def test_diagnostic_failure_does_not_mask_schedule_failure(self):
        def fail():
            raise RuntimeError("diagnostic failed")

        context = {"capture": diagnostic_result(fail)}
        with self.assertRaisesRegex(AssertionError, 'snapshot read schedule missed.*RuntimeError'):
            check_read_schedule(10.0, 10.101, context)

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
