import json
import socket
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from native_silo import Handler
from benchmark_native_overlap import (
    access_delta,
    check_diagnostic_lateness,
    check_snapshot_lateness,
    class_delta,
    clock_pair,
    delta,
    http_rates,
    measure_first_cold_update,
    measured_reads,
    monotonic_seconds,
    percentile,
    profile_reads,
    read_snapshot,
    read_summary,
    receive_datagram,
    record_span,
    require_commit_bracket,
    require_cold_spans,
    require_event_cuts,
    require_latency_samples,
    require_maintenance,
    require_snapshot_schedule,
    retry_cold_samples,
    retry_sample,
    snapshot_period,
    timed_request,
    verify_read,
    window_baseline,
    workload,
    workload_and_trace_time,
)


class MeasurementTests(unittest.TestCase):
    def test_cold_profile_needs_both_result_checks_and_complete_monitor_turns(self):
        stages = ["stats", "read", "read", "retention", "collection", "inventory",
                  "admission", "commit", "read", "read"]
        spans = [(stage, i, i + 1) for i, stage in enumerate(stages)]
        require_cold_spans(spans, 1, False)
        require_cold_spans(spans + [("stats", 10, 11)], 1, True)
        for i in range(len(stages)):
            with self.subTest(stage=stages[i]), self.assertRaises(AssertionError):
                require_cold_spans(spans[:i] + spans[i+1:], 1, False)

    def test_each_window_requires_monitor_inventory_collection_and_periodic_flush(self):
        phases, spans = [], [("stats", 0, 0)]
        for i in range(3):
            start = 100 * i
            phases.extend([("before", start), ("workload", start + 50)])
            stages = ["retention", "collection", "inventory", "retention", "inventory",
                      "retention", "inventory", "flush", "flush", "flush"]
            spans.extend((stage, start + j, start + j + 1) for j, stage in enumerate(stages))
            admin = ["stats", "admin_flush", "admin_collection", "stats", "admin_collection", "stats"]
            spans.extend((stage, start + 60 + j, start + 61 + j) for j, stage in enumerate(admin))
        require_maintenance(spans, phases, 48, True)
        for missing in {stage for stage, _, _ in spans}:
            i = next(i for i, row in enumerate(spans) if row[0] == missing)
            with self.subTest(missing=missing), self.assertRaises(AssertionError):
                require_maintenance(spans[:i] + spans[i + 1:], phases, 48, True)
        with self.assertRaises(AssertionError):
            require_maintenance(spans, phases, 48, False)

    def test_schedule_and_clock_pairs_share_the_worker_clock_even_with_an_epoch_offset(self):
        with (patch("time.monotonic", return_value=12345),
              patch("time.monotonic_ns", return_value=12345_000_000_000),
              patch("time.clock_gettime_ns", return_value=7_000_000_000) as clock):
            start = monotonic_seconds()
            _, _, stages = read_snapshot(lambda _: [{}] * 6, 5, True)
            end, _, _ = clock_pair()
            self.assertEqual((start, end), (7, 7_000_000_000))
            self.assertEqual(stages["commands_ns"], [("snapshot", end, end)])
            clock.assert_called_with(time.CLOCK_MONOTONIC)

    def test_one_round_trip_matches_eight_including_padding(self):
        rows = {name: {"cut": 2, "rows": [[name]]} for name in ("sales", "r2", "r3", "r4", "r5", "orders")}
        for count in (1, 2, 5):
            calls = []

            def ask(command):
                calls.append(command)
                return rows.get(command, {"ok": True})

            values, orders, original = read_snapshot(ask, count)
            self.assertEqual(len(original["commands_ns"]), 8)
            reply = [rows[cmd] for cmd in calls[1:-1]]
            actual, paired, single = read_snapshot(lambda cmd: reply if cmd == "snapshot" else None, count, True)
            self.assertEqual((actual, paired), (values, orders))
            self.assertEqual(len(single["commands_ns"]), 1)
        for bad in ({"error": "expired"}, reply[:-1], reply):
            with self.assertRaises(AssertionError):
                read_snapshot(lambda _: bad, 1, True)

    def test_repeated_cut_requires_exact_typed_rows_and_active_paired_result(self):
        sales = {"cut": 5, "definition": 1, "status": "active", "rows": [["North", 1, "100"]]}
        orders = dict(sales, rows=[], failed=None, error_code=None)
        oracle = ([sales["rows"]], [])
        verify_read([sales], orders, 5, oracle)
        for bad in (dict(sales, cut=4), dict(sales, rows=[["North", 1, 100]]), dict(sales, status="stale")):
            with self.assertRaises(AssertionError):
                verify_read([bad], orders, 5, oracle)
        with self.assertRaises(AssertionError):
            verify_read([sales], dict(orders, failed=5), 5, oracle)

    def test_workload_and_inventory_controls(self):
        self.assertEqual(workload(48, 2.5) * 48, workload(96, 5) * 96)
        self.assertEqual(workload(48, 5), .2)
        with self.assertRaises(ValueError):
            workload(96, 2.5)
        calls = []
        for previous in [{"access": i} for i in range(3)]:
            self.assertIs(window_baseline(calls.append, previous, True), previous)
        self.assertEqual(calls, [])
        window_baseline(calls.append, previous, False)
        self.assertEqual(calls, ["stats"])
        rates = http_rates({"LIST": {"requests": 6, "request_bytes": 5, "response_bytes": 15}}, 2, 4)
        self.assertEqual(rates["LIST"], {"requests_per_second": 3, "bytes_per_second": 10,
                                         "requests_per_change": 1.5, "bytes_per_change": 5})

    def test_read_tail_handles_coalescing_and_half_open_boundaries(self):
        result = read_summary([(1, 1), (2, 2)], [(1, 0, 1_100_000_000), (4, 0, 2_010_000_000)],
                              [(2, 1_000_000_000), (3, 1_030_000_000), (5, 2_010_000_000)])
        self.assertEqual(result, {"p95_ns": 100_000_000, "p99_ns": 100_000_000, "over_60ms": 1,
                                  "newer_receipt_during_read": 1, "samples": 2})

    def test_profiles_join_dispatch_and_overlaps_and_reject_missing_evidence(self):
        spans = []
        for event in (b"admission 5 10", b"commit 11 14", b"read 15 17", b"inventory 18 22"):
            record_span(b"MS106_SPAN " + event, spans)
        for event in (b"read 23 22", b"retention 20 22", b"unknown 23 24"):
            with self.assertRaises(ValueError):
                record_span(b"MS106_SPAN " + event, spans)
        window = {"commands_ns": [[("snapshot", 10, 19)]], "event_receipt_monotonic_ns": [(1, 14)],
                  "snapshot_schedule": [(1e-8, 1e-8)], "read_responses": [(1, 0, 19)]}
        proxy = [(4, 10, "GET", "other/mixed", 304, 4, 5), (18, 23, "LIST", "shared", 200, 6, 7)]
        totals = {m: {"requests": 1, "request_bytes": a, "response_bytes": b} for _, _, m, _, _, a, b in proxy}
        profile_reads([window], spans, proxy, totals)
        self.assertEqual(window["request_to_dispatch_ns"], [5])
        self.assertEqual(window["overlapping_batches"], {"admission": [], "commit": [0], "inventory": [0],
                                                         "read": [0], "GET": [], "LIST": [0]})
        for incomplete in (spans[1:], spans[:2]):
            with self.assertRaises(AssertionError):
                profile_reads([window], incomplete, proxy, totals)
        with self.assertRaises(AssertionError):
            profile_reads([window], spans, proxy[:-1], totals)

    def test_proxy_trace_reconciles_on_the_wire_without_recording_keys(self):
        bucket = SimpleNamespace(lock=threading.Lock(), read_trace=[], wire_handler_iterations=0,
                                 wire_operations={}, request_budget=SimpleNamespace(product_request=lambda: True),
                                 exchange=lambda *args: (404, [], b"missing"))
        for path in ("/fixture/private/42.manifest", "/fixture/?list-type=2"):
            client, server = socket.socketpair()
            with client, server:
                client.settimeout(1)
                client.sendall(f"GET {path} HTTP/1.0\r\n\r\n".encode())
                Handler(server, None, SimpleNamespace(bucket=bucket))
                self.assertIn(b"404", client.recv(4096))
        profile_reads([], [], bucket.read_trace, bucket.wire_operations)
        self.assertEqual([r[2:5] for r in bucket.read_trace], [("GET", "manifest", 404), ("LIST", "shared", 404)])
        self.assertNotIn("private", repr(bucket.read_trace))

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
