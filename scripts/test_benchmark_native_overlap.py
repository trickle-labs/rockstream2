import unittest

from benchmark_native_overlap import delta, percentile


class MeasurementTests(unittest.TestCase):
    def test_counter_delta_and_missing_class(self):
        self.assertEqual(delta({"GET": {"requests": 3}},
                               {"GET": {"requests": 5}, "PUT": {"requests": 1}}),
                         {"GET": {"requests": 2}, "PUT": {"requests": 1}})
        with self.assertRaises(ValueError):
            delta({"GET": {"requests": 3}}, {"GET": {"requests": 2}})
        with self.assertRaises(ValueError):
            delta({"GET": {"requests": 3}}, {})

    def test_tail_uses_nearest_rank(self):
        self.assertEqual(percentile([3, 1, 2], 0.5), 2)
        self.assertEqual(percentile([3, 1, 2], 0.99), 3)
        with self.assertRaises(ValueError):
            percentile([], 0.99)


if __name__ == "__main__":
    unittest.main()
