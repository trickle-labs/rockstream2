import unittest
from contextlib import redirect_stdout
import io
from pathlib import Path
import tempfile
import time
from unittest.mock import patch

from native_ms151_compare import (
    EXTRA_CUSTOMERS,
    DirectClient,
    HARDCODED_ROWS,
    READ_OFFSETS_NS,
    assert_rows,
    close_app_resources,
    marker_value,
    estimate_canonical_source_bytes,
    paired_order,
    seed_unmatched_customers_sql,
    self_check,
    unit_without_oracle,
    verify_pilot,
    verify_direct_display,
    verify_hardcoded,
)


class Ms151ComparisonTests(unittest.TestCase):
    def test_exact_result_and_negative_controls(self):
        self.assertEqual(self_check(), {
            "positive_exact_cut": True,
            "rejected": {"wrong_cents": True, "stale": True, "partial": True},
        })
        self.assertEqual(len(READ_OFFSETS_NS), 7)
        self.assertEqual(verify_hardcoded(list(HARDCODED_ROWS[4].values()), 4, "small"),
                         HARDCODED_ROWS[4])

    def test_large_cohort_preserves_existing_limits_and_pattern(self):
        sql = seed_unmatched_customers_sql(EXTRA_CUSTOMERS)
        self.assertEqual(sql.count("West-CH-Region-Unmatched-"), 1_019)
        self.assertIn("(9, 'West-CH-Region-Unmatched-0000009')", sql)
        self.assertIn("(1027, 'West-CH-Region-Unmatched-0001027')", sql)
        self.assertLessEqual(estimate_canonical_source_bytes(EXTRA_CUSTOMERS), 65_536)

    def test_pair_order_is_counterbalanced_within_each_cell(self):
        for cohort in ("small", "large"):
            for demand in (1, 8):
                orders = [paired_order(cohort, demand, repeat, 0) for repeat in (1, 2, 3)]
                self.assertEqual(orders[0], orders[2])
                self.assertNotEqual(orders[0], orders[1])
                self.assertIn(sum(order[0] == "A" for order in orders), (1, 2))

    def test_pilot_gate_stops_on_an_incomplete_arm(self):
        with self.assertRaisesRegex(AssertionError, "pilot pair is incomplete"):
            verify_pilot([{"status": "incomplete"}])

    def test_delivery_timeout_keeps_elapsed_time(self):
        class Client:
            def frame(self, _value):
                raise AssertionError("current response must not reach the client")

        class Sub:
            token = "before"
            client = Client()

            def pull(self, _ask, _token):
                return {"status": "current"}

        output = io.StringIO()
        with redirect_stdout(output), self.assertRaisesRegex(TimeoutError, "elapsed_ns="):
            unit_without_oracle(Sub(), None, 2, 14, 7, deadline_ns=time.monotonic_ns() - 1)
        self.assertIn('"event": "delivery_timeout"', output.getvalue())

    def test_source_ack_markers_are_strict(self):
        self.assertEqual(marker_value("__MS151_START__ 0/1A", "START"), "0/1A")
        self.assertEqual(marker_value("__MS151_ACK__", "ACK"), "")
        with self.assertRaisesRegex(RuntimeError, "expected __MS151_ACK__"):
            marker_value("unexpected", "ACK")

    def test_native_unit_rejects_wrong_cut_before_display(self):
        class Client:
            def frame(self, value):
                return value["token"] if value["kind"] == "end" else None

        class Sub:
            token = "before"
            client = Client()

            def __init__(self, cut, pending=0):
                self.frames = ([{"status": "current"}] * pending) + [
                    {"kind": "rows", "sequence": 2, "cut": cut, "xid": 7,
                     "snapshot": False, "ordinal": 1, "member": "sales", "token": "row"},
                    {"kind": "end", "sequence": 2, "cut": cut, "xid": 7,
                     "snapshot": False, "token": "complete"},
                ]

            def pull(self, _ask, _token):
                return self.frames.pop(0)

        sub = Sub(14)
        self.assertEqual(unit_without_oracle(sub, None, 2, 14, 7), "complete")
        sub = Sub(14, pending=2)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(unit_without_oracle(sub, None, 2, 14, 7), "complete")
        self.assertEqual(sub.frames, [])
        with self.assertRaisesRegex(AssertionError, "wrong-cut"):
            unit_without_oracle(Sub(13), None, 2, 14, 7)

    def test_row_mismatch_is_not_accepted(self):
        with self.assertRaisesRegex(AssertionError, "complete result differs"):
            assert_rows({"sales": [["North", 1, "1001"]]},
                        {"sales": [["North", 1, "1000"]]}, "wrong cents")

    def test_direct_display_checks_the_bag_it_actually_fetched(self):
        class Client:
            last_bag = {("West", 2, "3000"): 1}

        verify_direct_display(Client(), 1)
        Client.last_bag = {("West", 2, "3001"): 1}
        with self.assertRaisesRegex(AssertionError, "direct display cut 1"):
            verify_direct_display(Client(), 1)

    def test_client_constructor_closes_process_when_readiness_fails(self):
        class Process:
            def __init__(self):
                self.stdin = io.StringIO()
                self.stderr = io.StringIO()
                self.returncode = 0
                self.waited = False

            def poll(self):
                return self.returncode if self.waited else None

            def wait(self, timeout):
                self.waited = True
                return self.returncode

        process = Process()
        with patch("native_ms151_compare.subprocess.Popen", return_value=process), \
             patch.object(DirectClient, "_query", side_effect=RuntimeError("readiness failed")):
            with self.assertRaisesRegex(RuntimeError, "readiness failed"):
                DirectClient(Path("/private/tmp"))
        self.assertTrue(process.waited)
        self.assertIn("\\q", process.stdin.getvalue())

    def test_app_directory_is_removed_on_partial_setup_or_close_failure(self):
        class FailedSubscription:
            def close(self):
                raise RuntimeError("close failed")

        with tempfile.TemporaryDirectory() as scratch:
            app_dir = Path(scratch) / "app"
            app_dir.mkdir()
            (app_dir / "partial.sqlite3").write_text("partial")
            close_app_resources(None, app_dir)
            self.assertFalse(app_dir.exists())

            app_dir.mkdir()
            (app_dir / "partial.sqlite3").write_text("partial")
            with self.assertRaisesRegex(RuntimeError, "close failed"):
                close_app_resources(FailedSubscription(), app_dir)
            self.assertFalse(app_dir.exists())


if __name__ == "__main__":
    unittest.main()
