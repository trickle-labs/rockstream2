import socket
import unittest

from benchmark_native_overlap import (
    access_delta,
    class_delta,
    delta,
    percentile,
    receive_datagram,
    require_event_cuts,
    require_latency_samples,
)


class MeasurementTests(unittest.TestCase):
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
