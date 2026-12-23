"""Offline semantic controls for the MS-140 SQL matrix."""
import unittest
import json
from types import SimpleNamespace
from unittest.mock import patch

from native_ms130_driver_tests import FakeRun as PriorRun
from native_lifecycle_fixture import base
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


class MatrixRun(PriorRun):
    def bag(self):
        return matrix.raw_bag(self.query, [[k, v] for k, v in self.customers.items()],
                              [[k, *v] for k, v in self.orders.items()])

    def sql(self, statement):
        rows = [list(row) for row, weight in self.bag().items() for _ in range(weight)]
        return json.dumps([list(matrix.TYPES[self.query - 1]), rows,
                           [[k, v] for k, v in self.customers.items()],
                           [[k, *v] for k, v in self.orders.items()]])

    def view(self):
        if self.generation is None:
            return {'error': 'absent'}
        return dict(generation=self.generation, plan=self.plan, cut=self.cut, sequence=self.sequence,
                    query=self.query, types=list(matrix.TYPES[self.query - 1]), scale=2,
                    rows=[[list(row), weight] for row, weight in self.bag().items()])

    def change(self, prior, statement, keys, freeze=False):
        if "region='West'" in statement:
            assert prior == self.state()
            self.customers[1] = 'West'
            self.orders[106] = [9, 1100]
            del self.orders[102], self.orders[105]
            self.customers[3] = 'Green'
            self.cut += 1
            self.sequence += 1
            return self.state()
        return super().change(prior, statement, keys, freeze)


class MatrixDriverTests(unittest.TestCase):
    def test_all_cdc_definitions_recover_and_continue(self):
        for query in range(1, 11):
            with self.subTest(query=query):
                run = MatrixRun(query)
                def require(condition, message):
                    if not condition:
                        raise AssertionError(message)
                proof = SimpleNamespace(record=lambda *a, **k: None, require=require,
                                        verify_inspection=lambda value, state, count: base.equal(value, state),
                                        drain_process=lambda *a, **k: None)
                with patch.object(matrix.time, 'sleep'):
                    matrix.exercise(run, base, proof, query, False)
                self.assertEqual(run.ms140_target, 'view')
                self.assertEqual(run.ms140_sql, matrix.SQL[query - 1])
                self.assertEqual(run.processes, [('init', 'manual', True), ('resume', 'manual', False)])
                self.assertEqual(run.generation, 2)


if __name__ == '__main__':
    unittest.main()
