"""Offline semantic controls for the MS-140 SQL matrix."""
import io
import unittest
import json
from types import SimpleNamespace
from contextlib import contextmanager
from unittest.mock import patch

from native_ms130_driver_tests import FakeRun as PriorRun
from native_lifecycle_fixture import base
from collections import Counter

import native_ms140_sql as matrix


class OracleTests(unittest.TestCase):
    def test_inspection_reply_and_exit_share_twenty_seconds(self):
        from contextlib import nullcontext
        for extra in (0, 1):
            child = SimpleNamespace(stdout=io.StringIO('{}\n'), wait=lambda timeout: self.assertEqual(timeout, 5) or 0)
            run = SimpleNamespace(worker=lambda mode: nullcontext(child), drain=lambda: None)
            proof = SimpleNamespace(require=self.assertTrue, record=lambda *a, **k: None)
            times = [0, 15_000_000_000, 20_000_000_000 + extra]
            with patch.object(matrix.time, 'monotonic_ns', side_effect=times):
                if extra:
                    with self.assertRaisesRegex(AssertionError, 'cold inspection deadline'):
                        matrix.cold_inspection(run, base, proof)
                else:
                    self.assertEqual(matrix.cold_inspection(run, base, proof), {})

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
    ms140_credentials = ['fixture']

    @contextmanager
    def worker(self, mode):
        assert mode == 'inspect-stale'
        cut = self.pin['cut']
        protection = dict(pin_cut=cut, cuts=[cut], acknowledged=[cut, None, None])
        value = dict(self.state(), view=self.view(), lifecycle=dict(status='active', protection=protection))
        yield SimpleNamespace(stdout=io.StringIO(json.dumps(value) + '\n'), wait=lambda timeout: 0)

    def state(self):
        state = super().state()
        state['lineage']['receipt'] = [self.cut, 1, []]
        return state

    def ask(self, command=None):
        if command == 'protect 1':
            self.pin = dict(status='protected', id=1, cut=self.cut, sequence=self.sequence, xid=1,
                            logical=1, physical=2, mapping=1, rows=[[*r, n] for r, n in self.bag().items()])
            return self.pin
        if command == 'protected 1':
            return self.pin
        if command == 'release 1':
            return dict(status='released', id=1)
        if command == 'grant 0 1 1':
            return dict(status='granted', revision=1)
        return super().ask(command)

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
                with patch.object(matrix, 'ViewSubscription') as subscription, patch.object(matrix.time, 'sleep'):
                    client = subscription.return_value
                    client.call.return_value = {'status': 'cancelled'}
                    matrix.exercise(run, base, proof, query, False)
                self.assertEqual(run.ms140_target, 'view')
                self.assertEqual(run.ms140_sql, matrix.SQL[query - 1])
                self.assertEqual(run.processes, [('init', 'manual', True), ('resume', 'manual', False)])
                self.assertEqual(run.generation, 2)
                self.assertEqual([c[0] for c in client.method_calls],
                                 ['register', 'unit', 'ack', 'unit', 'ack', 'call', 'record', 'close'])
                self.assertEqual(client.register.call_args.args[1], query)
                self.assertEqual(client.unit.call_args_list[0].kwargs, {'snapshot': True})
                self.assertNotEqual(*[c.args[2] for c in client.unit.call_args_list])


class DirectRun(MatrixRun):
    def __init__(self, query):
        super().__init__(query)
        self.side = MatrixRun(query)
        self.customers, self.orders = {}, {}
        self.cut = self.sequence = 1
        self.writes = 0

    def sql(self, statement):
        if statement.startswith('WITH q('):
            return self.side.sql(statement)
        return json.dumps([[[k, v] for k, v in self.side.customers.items()],
                           [[k, *v] for k, v in self.side.orders.items()]])

    def sql_commit(self, sql, statement):
        if ' IN (101,103,106)' in statement:
            statement = ''.join(f'DELETE FROM orders WHERE order_id={i};' for i in (101, 103, 106))
        import re
        keys = []
        for clause in statement.split(';'):
            clause = clause.strip()
            if not clause:
                continue
            match = re.search(r'(?:VALUES \((\d+)|(?:customer_id|order_id)=(\d+)$)', clause)
            if match:
                key = int(match.group(1) or match.group(2))
                tag = 'C' if 'customers' in clause else 'O'
                if (tag, key) not in keys:
                    keys.append((tag, key))
        self.side.change(self.side.state(), statement, keys)

    def ask(self, command=None):
        if command is None:
            return {'ready': self.cut, 'generation_token': 'g1.test'}
        if command.startswith('direct status '):
            return {'generation_token': 'g1.test', 'floor': self.writes,
                    'cut': self.cut, 'last_token': 'w1.test'}
        if command.startswith('direct write '):
            _, _, token, number, changes = command.split(' ', 4)
            if int(number) == self.writes:
                if command != self.last_request:
                    return {'error': 'conflicting identity'}
                return {'status': 'accepted', 'cut': self.cut, 'token': 'w1.test', 'replayed': True}
            assert token == 'g1.test' and int(number) == self.writes + 1
            self.last_request = command
            for item in json.loads(changes):
                table = self.customers if item['table'] == 'customers' else self.orders
                key = item['id']
                if item['op'] == 'delete':
                    del table[key]
                elif item['table'] == 'customers':
                    table[key] = item['region']
                else:
                    table[key] = [item['customer_id'], item['amount']]
            self.writes += 1
            self.cut += 1
            self.sequence += 1
            return {'status': 'accepted', 'cut': self.cut, 'token': 'w1.test'}
        return super().ask(command)

    @contextmanager
    def process(self, mode='resume', fault=None, kill=False):
        self.processes.append((mode, fault, kill))
        yield self.ask, None


class DirectMatrixTests(unittest.TestCase):
    def test_all_direct_definitions_recover_and_continue(self):
        for query in range(1, 11):
            with self.subTest(query=query):
                run = DirectRun(query)
                def require(condition, message):
                    if not condition:
                        raise AssertionError(message)
                proof = SimpleNamespace(record=lambda *a, **k: None, require=require,
                                        drain_process=lambda *a, **k: None)
                with patch.object(matrix, 'ViewSubscription') as subscription, patch.object(matrix.time, 'sleep'), patch.object(base, 'commit', run.sql_commit):
                    client = subscription.return_value
                    client.call.return_value = {'status': 'cancelled'}
                    matrix.exercise(run, base, proof, query, True)
                self.assertTrue(run.ms140_direct)
                self.assertEqual(run.generation, 2)
                self.assertEqual([c[0] for c in client.method_calls],
                                 ['register', 'unit', 'ack', 'unit', 'ack', 'call', 'record', 'close'])
                self.assertEqual(client.register.call_args.args[1], query)
                self.assertEqual(client.unit.call_args_list[0].kwargs, {'snapshot': True})
                self.assertNotEqual(*[c.args[2] for c in client.unit.call_args_list])


if __name__ == '__main__':
    unittest.main()
