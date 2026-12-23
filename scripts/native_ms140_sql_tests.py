"""Offline semantic controls for the MS-140 SQL matrix."""
import unittest
from collections import Counter

import native_ms140_sql as matrix


class OracleTests(unittest.TestCase):
    def test_numeric_scale_rounding_and_sign(self):
        self.assertEqual(matrix.average(201, 2), '1.00500000000000000000')
        self.assertEqual(matrix.average(-201, 2), '-1.00500000000000000000')
        self.assertEqual(matrix.average(100, 3), '0.33333333333333333333')
        self.assertEqual(matrix.average(200, 3), '0.66666666666666666667')
        self.assertEqual(matrix.average(0, 3), '0.00000000000000000000')

    def test_not_in_empty_match_and_null_witness(self):
        customers = [[0, 'Null'], [1, 'A'], [2, 'B']]
        result = lambda orders: matrix.raw_bag(10, customers, orders)
        self.assertEqual(result([]), Counter({('Null',): 1, ('A',): 1, ('B',): 1}))
        self.assertEqual(result([[10, 9, 100]]), Counter({('A',): 1, ('B',): 1}))
        self.assertEqual(result([[10, 9, 100], [11, 2, 100]]), Counter({('A',): 1}))
        self.assertEqual(result([[10, 9, 100], [12, 0, 100]]), Counter())
        self.assertEqual(result([[10, 9, 100]]), Counter({('A',): 1, ('B',): 1}))

    def test_regional_sales_and_average(self):
        customers = [[1, 'North'], [2, 'South']]
        orders = [[1, 1, 100], [2, 1, 101], [3, 9, 999]]
        self.assertEqual(matrix.raw_bag(8, customers, orders), Counter({('North', 2, '201'): 1}))
        self.assertEqual(matrix.raw_bag(9, customers, orders), Counter({('North', '1.00500000000000000000'): 1}))

    def test_bad_view_and_selection_rejected(self):
        with self.assertRaises(ValueError):
            matrix.exercise(None, None, None, 11, False)
        state = {'cut': 1, 'sequence': 1}
        value = {'generation': 2, 'plan': 'indexed', 'cut': 1, 'sequence': 1, 'query': 10,
                 'types': ['text'], 'scale': 2, 'rows': [[['A'], 1], [['A'], 1]]}
        with self.assertRaisesRegex(AssertionError, 'duplicate'):
            matrix.verify_view(value, 10, state, Counter({('A',): 2}), 2, 'indexed')


if __name__ == '__main__':
    unittest.main()
