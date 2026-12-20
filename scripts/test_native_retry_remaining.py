import unittest

from benchmark_native_retry_remaining import COMPLETED, FAILED, remaining


class RemainingTests(unittest.TestCase):
    def test_only_unattempted_arms_and_order(self):
        records = [{"repetition": rep, "unrelated_pairs": extra, "results": count}
                   for rep, extra, count in COMPLETED]
        arms = remaining(records)
        self.assertEqual(len(arms), 12)
        self.assertEqual(arms[0], (1, 0, 1))
        self.assertEqual(arms[-1], (2, 8, 5))
        self.assertTrue(set(arms).isdisjoint([*COMPLETED, FAILED]))
        with self.assertRaises(ValueError):
            remaining(records[:-1])
        with self.assertRaises(ValueError):
            remaining(records + [records[-1]])


if __name__ == "__main__":
    unittest.main()
