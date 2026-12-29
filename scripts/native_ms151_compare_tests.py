import unittest
from contextlib import redirect_stdout
import io

from native_ms151_compare import (
    EXTRA_CUSTOMERS,
    HARDCODED_ROWS,
    READ_OFFSETS_NS,
    assert_rows,
    estimate_canonical_source_bytes,
    paired_order,
    seed_unmatched_customers_sql,
    self_check,
    unit_without_oracle,
    verify_pilot,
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


if __name__ == "__main__":
    unittest.main()
