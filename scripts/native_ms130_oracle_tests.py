import json
import unittest
from collections import Counter
from copy import deepcopy

from native_ms130_oracle import SQL, TYPES, raw_bag, snapshot, verify_view
from native_ms130_compare import compare


class OracleTests(unittest.TestCase):
    def test_seven_raw_bags_and_empty_scalar(self):
        customers = [[0, 'same'], [1, 'same'], [2, 'other']]
        orders = [[10, 0, 0], [11, 0, 200], [12, 1, 100], [13, 1, 100], [14, 1, 300]]
        expected = [
            Counter({(0, 'same', 0): 1, (0, 'same', 200): 1, (1, 'same', 100): 2, (1, 'same', 300): 1, (2, 'other', None): 1}),
            Counter({(0, 'same', None): 1, (1, 'same', 100): 2, (1, 'same', 300): 1, (2, 'other', None): 1}),
            Counter({(None,): 1, (1,): 1}), Counter({('same',): 1}),
            Counter({('same',): 1, ('other',): 1}),
            Counter({(None, 200, 200): 1, (1, 100, 300): 1}), Counter({(100, 300): 1}),
        ]
        for i, bag in enumerate(expected, 1):
            self.assertEqual(raw_bag(i, customers, orders), bag)
        self.assertEqual(raw_bag(7, [], []), Counter({(None, None): 1}))
        self.assertEqual(raw_bag(6, [], [[1, 0, 0]]), Counter({(None, None, None): 1}))
        self.assertEqual(raw_bag(7, customers, orders[1:2] + orders[3:]), Counter({(100, 300): 1}))
        self.assertEqual(raw_bag(7, customers, orders[1:2] + orders[4:]), Counter({(200, 300): 1}))

    def test_paired_hidden_histories_have_equal_then_distinguishable_bags(self):
        customers = [[0, 'South'], [1, 'South'], [2, 'South']]
        orders = [[101, 1, 1000], [102, 1, 2500], [103, 2, 700],
                  [104, 2, 400], [105, 0, 0], [106, 0, 400]]
        for query in range(1, 8):
            hidden = [107, 9 if query in (1, 2) else 1, 2000]
            self.assertEqual(raw_bag(query, customers, orders), raw_bag(query, customers, orders + [hidden]))
            if query in (1, 2):
                after_customers, after_orders = customers + [[9, 'North']], orders
            else:
                after_customers = customers
                after_orders = [row for row in orders if row[0] not in (101, 102)]
            self.assertNotEqual(raw_bag(query, after_customers, after_orders),
                                raw_bag(query, after_customers, after_orders + [hidden]))

    def test_snapshot_checks_postgres_types_and_raw_bags(self):
        def sql(statement):
            self.assertIn(SQL[1][:-1], statement)
            return json.dumps([list(TYPES[1]), [[0, 'x', None]], [[0, 'x']], [[1, 0, 100]]])
        self.assertEqual(snapshot(sql, 2), Counter({(0, 'x', None): 1}))
        with self.assertRaises(AssertionError):
            snapshot(lambda _: json.dumps([['integer', 'text', 'numeric'], [], [], []]), 2)
        with self.assertRaises(AssertionError):
            snapshot(lambda _: json.dumps([list(TYPES[1]), [[0, 'x', 100]], [[0, 'x']], [[1, 0, 100]]]), 2)

    def test_pair_comparison_rejects_missing_mixed_and_equal_continuations(self):
        def events(history, bucket, final):
            pin = dict(event='fixture_pin', case='ms130-1', source_revision='a',
                       source_tree_sha256='b', binary_sha256='c', postgresql_settings_sha256='d',
                       postgresql_version='180007', silo_image='image', bucket=bucket)
            start = dict(event='scenario_start', site='w5', query=1, history=history)
            equal = dict(event='ms130_equal_endpoint', query=1, history=history,
                         cut=10, sequence=1, rows=[[[1, 'x', None], 1]])
            next_ = dict(event='ms130_distinguished_endpoint', query=1, history=history,
                         cut=11, sequence=2, rows=final)
            return [pin, start, equal, next_, dict(event='cleanup_verified')]
        present = events('present', 'one', [[[1, 'x', 100], 1]])
        absent = events('absent', 'two', [[[1, 'x', None], 1]])
        self.assertEqual(compare(present, absent), 'ms130-1')
        for bad in (absent[:-1], events('absent', 'one', [[[1, 'x', None], 1]]),
                    events('absent', 'two', [[[1, 'x', 100], 1]]),
                    absent + [dict(event='failure')]):
            with self.assertRaises(ValueError):
                compare(present, bad)

    def test_operator_specific_faults_are_detected(self):
        cases = [
            (1, Counter({(1, 'x', 100): 1}), [[[1, 'x', None], 1]]),
            (2, Counter({(0, 'x', None): 1}), [[[0, 'x', 100], 1]]),
            (3, Counter({(None,): 1}), [[[None], 2]]),
            (4, Counter({('x',): 1}), []),
            (5, Counter(), [[['x'], 1]]),
            (6, Counter({(1, 200, 300): 1}), [[[1, 100, 300], 1]]),
            (7, Counter({(200, 300): 1}), [[[100, 300], 1]]),
        ]
        for query, bag, wrong_rows in cases:
            value = dict(generation=1, plan='scan', cut=1, sequence=1, query=query,
                         types=list(TYPES[query-1]), scale=2, rows=wrong_rows)
            with self.subTest(query=query), self.assertRaises(AssertionError):
                verify_view(value, query=query, generation=1, plan='scan', cut=1, sequence=1, bag=bag)

    def test_identity_shape_bag_and_negative_controls(self):
        bag = Counter({(0, 'x', None): 1, (1, 'x', 100): 2})
        value = dict(generation=1, plan='scan', cut=12, sequence=3, query=2,
                     types=list(TYPES[1]), scale=2, rows=[[[0, 'x', None], 1], [[1, 'x', 100], 2]])
        def check(v):
            verify_view(v, query=2, generation=1, plan='scan', cut=12, sequence=3, bag=bag)
        check(value)
        mutations = [lambda v: v.update(query=1), lambda v: v.update(cut=11),
                     lambda v: v.update(types=['bigint', 'text', 'bigint']),
                     lambda v: v['rows'][0][0].__setitem__(2, 0),
                     lambda v: v['rows'][1].__setitem__(1, 1),
                     lambda v: v['rows'].append([[1, 'x', 100], 1]),
                     lambda v: v['rows'][0][0].__setitem__(0, True)]
        for mutate in mutations:
            candidate = deepcopy(value)
            mutate(candidate)
            with self.assertRaises(AssertionError):
                check(candidate)


if __name__ == '__main__':
    unittest.main()
