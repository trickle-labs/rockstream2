"""Offline controls for the MS-120 process-test oracle; no PostgreSQL required."""
import json
import unittest
from collections import Counter
from copy import deepcopy

from native_lifecycle_oracle import snapshot, verify_view


def bags(customers, orders):
    """Evaluate raw rows independently, including unmatched rows and duplicates."""
    counts, positive = Counter(), Counter()
    for customer_id, region in customers:
        for _, order_customer, amount in orders:
            if customer_id == order_customer:
                counts[region] += 1
                if amount > 0:
                    positive[region] += 1
    return dict(counts), dict(positive)


class OracleTests(unittest.TestCase):
    def test_snapshot_and_predicate_control(self):
        customers = [(1, "North"), (2, "South")]
        orders = [(1, 1, 1), (2, 1, 0), (3, 2, -1), (4, 9, 1)]
        counts, positive = bags(customers, orders)
        self.assertEqual(counts, {"North": 2, "South": 1})
        self.assertEqual(positive, {"North": 1})

        def sql(query):
            self.assertEqual(query.count("WHERE o.amount > 0"), 1)
            self.assertEqual(query.count("GROUP BY c.region"), 2)
            return json.dumps([counts, positive])

        self.assertEqual(snapshot(sql), (counts, positive))
        view = {"generation": 7, "plan": "indexed", "cut": 30,
                "sequence": 3, "rows": counts}
        verify_view(view, generation=7, plan="indexed", cut=30, sequence=3, counts=counts)
        with self.assertRaises(AssertionError):
            verify_view(view, generation=7, plan="indexed", cut=30, sequence=3, counts=positive)

    def test_equal_rows_do_not_prove_continuation(self):
        customers = [(1, "North")]
        first = [(1, 1, 1), (2, 9, 1)]
        second = [(1, 1, 1), (2, 10, 1)]
        self.assertEqual(bags(customers, first), bags(customers, second))
        after = customers + [(9, "South")]
        self.assertNotEqual(bags(after, first), bags(after, second))

    def test_view_identity_and_types(self):
        expected = dict(generation=7, plan="scan", cut=30, sequence=3, counts={"North": 2})
        view = {"generation": 7, "plan": "scan", "cut": 30,
                "sequence": 3, "rows": {"North": 2}}
        verify_view(view, **expected)
        verify_view({"error": "absent"}, generation=None, plan=None, cut=None,
                    sequence=None, counts=None)
        for key, wrong in (("generation", 8), ("generation", True), ("plan", "indexed"),
                           ("cut", 29), ("cut", 30.0), ("sequence", 2),
                           ("sequence", True), ("rows", {"North": 2.0}),
                           ("rows", {"North": True}), ("rows", {"North": 0})):
            with self.subTest(key=key, wrong=wrong):
                bad = deepcopy(view)
                bad[key] = wrong
                with self.assertRaises(AssertionError):
                    verify_view(bad, **expected)
        for bad in ({**view, "extra": 1}, {k: v for k, v in view.items() if k != "cut"},
                    {"error": "absent"}):
            with self.assertRaises(AssertionError):
                verify_view(bad, **expected)
        with self.assertRaises(AssertionError):
            verify_view({"error": "absent", "generation": 7}, generation=None, plan=None,
                        cut=None, sequence=None, counts=None)

    def test_snapshot_rejects_invalid_bags(self):
        for value in ([{}, {"x": True}], [{"x": 1.0}, {}], [{}, {"x": 0}], [{}]):
            with self.subTest(value=value), self.assertRaises(AssertionError):
                snapshot(lambda _: json.dumps(value))


if __name__ == "__main__":
    unittest.main()
