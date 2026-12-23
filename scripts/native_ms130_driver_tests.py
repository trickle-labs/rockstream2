"""Offline W5 driver smoke tests with fake source and lifecycle process."""
import importlib.util
import io
import json
import os
import re
import sys
import unittest
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

SCRIPTS = Path(os.environ.get('MS130_DRIVER_DIR', Path(__file__).resolve().parent)).resolve()
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location('ms130_driver', SCRIPTS / 'check-native-ms130.py')
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)
from native_lifecycle_fixture import base
from native_ms130_oracle import TYPES, raw_bag
import native_lifecycle_costs


class FakeRun:
    count = 5

    def __init__(self, query):
        self.query = query
        self.customers = {1: 'North', 2: 'South'}
        self.orders = {101: [1, 1000], 102: [1, 2000], 103: [2, 700]}
        self.cut = 10
        self.sequence = 1
        self.generation = None
        self.plan = None
        self.pending = None
        self.verified = None
        self.pin = None
        self.commands = []
        self.processes = []
        self.failures = 0
        self.bucket = SimpleNamespace(inventory=lambda: {})

    def images(self):
        return ([{'C': [key, value]} for key, value in self.customers.items()]
                + [{'O': [key, *value]} for key, value in self.orders.items()])

    def state(self):
        return {'cut': self.cut, 'sequence': self.sequence, 'lineage': {'images': self.images()}}

    def snapshot(self):
        return self.state()

    def bag(self):
        return raw_bag(self.query, [[key, value] for key, value in self.customers.items()],
                       [[key, *value] for key, value in self.orders.items()])

    def sql(self, statement):
        if not statement.startswith('WITH q('):
            raise AssertionError(f'unexpected SQL: {statement}')
        rows = [list(row) for row, weight in self.bag().items() for _ in range(weight)]
        return json.dumps([list(TYPES[self.query - 1]), rows,
                           [[key, value] for key, value in self.customers.items()],
                           [[key, *value] for key, value in self.orders.items()]])

    def change(self, prior, statement, keys, freeze=False):
        assert prior == self.state()
        changed = []
        for clause in statement.split(';'):
            clause = clause.strip()
            if not clause:
                continue
            if m := re.fullmatch(r"INSERT INTO customers VALUES \((\d+),'([^']+)'\)", clause):
                key = int(m[1]); assert key not in self.customers
                self.customers[key] = m[2]; changed.append(('C', key))
            elif m := re.fullmatch(r'INSERT INTO orders VALUES \((\d+),(\d+),(-?\d+)\)', clause):
                key = int(m[1]); assert key not in self.orders
                self.orders[key] = [int(m[2]), int(m[3]) * 100]; changed.append(('O', key))
            elif m := re.fullmatch(r"UPDATE customers SET region='([^']+)' WHERE customer_id=(\d+)", clause):
                key = int(m[2]); assert key in self.customers
                self.customers[key] = m[1]; changed.append(('C', key))
            elif m := re.fullmatch(r'UPDATE orders SET (amount|customer_id)=(\d+) WHERE order_id=(\d+)', clause):
                key = int(m[3]); assert key in self.orders
                self.orders[key][1 if m[1] == 'amount' else 0] = int(m[2]) * (100 if m[1] == 'amount' else 1)
                changed.append(('O', key))
            elif m := re.fullmatch(r'DELETE FROM (customers|orders) WHERE (?:customer_id|order_id)=(\d+)', clause):
                key = int(m[2]); table = self.customers if m[1] == 'customers' else self.orders
                del table[key]; changed.append(('C' if m[1] == 'customers' else 'O', key))
            else:
                raise AssertionError(f'unexpected change: {clause}')
        assert changed == keys
        self.cut += 1
        self.sequence += 1
        if freeze:
            self.failures += 1
        return self.state()

    def observe(self, ask, state):
        assert state == self.state()

    def view(self):
        if self.pin is not None:
            return self.pin
        if self.generation is None:
            return {'error': 'absent'}
        rows = [[list(row), weight] for row, weight in self.bag().items()]
        if self.cut == 13:
            rows.reverse()
        return dict(generation=self.generation, plan=self.plan, cut=self.cut, sequence=self.sequence,
                    query=self.query, types=list(TYPES[self.query - 1]), scale=2, rows=rows)

    def ask(self, command=None):
        if command is None:
            return {'ready': self.cut}
        self.commands.append(command)
        if command == 'view': return self.view()
        if command == 'status': return {'access': {}}
        if command == 'begin': self.pin = self.view(); return {'ok': True}
        if command == 'end': self.pin = None; return {'ok': True}
        if command == 'maintain': return {}
        if command == 'collect': return {'objects': 1}
        words = command.split(); operation = words[0]; number = int(words[1])
        if operation == 'build':
            self.pending = number; self.verified = None; return {'status': 'pending'}
        if operation == 'step': return {'status': 'pending'}
        if operation == 'verify':
            assert self.pending == number
            self.verified = self.cut; return {'status': 'verified'}
        if operation == 'activate':
            if self.pending != number or self.verified != self.cut or int(words[2]) != self.cut:
                return {'status': 'rejected'}
            self.generation, self.plan = number, 'indexed' if number == 2 else 'scan'
            self.pending = None; return {'status': 'active'}
        if operation == 'cancel':
            assert self.pending == number
            self.pending = None; return {'status': 'cancelled'}
        if operation == 'drop':
            self.generation = None; self.plan = None; return {'status': 'dropped'}
        raise AssertionError(f'unexpected command: {command}')

    @contextmanager
    def process(self, mode='resume', fault=None, kill=False):
        self.processes.append((mode, fault, kill))
        yield self.ask, None

    @contextmanager
    def worker(self, mode):
        assert mode == 'inspect-stale'
        output = dict(self.state(), view=self.view(), lifecycle={'status': 'active'})
        yield SimpleNamespace(stdout=io.StringIO(json.dumps(output) + '\n'), wait=lambda timeout: 0)

    def drain(self): pass


class DriverTests(unittest.TestCase):
    def test_w5_both_histories_reach_all_phases(self):
        for query in range(1, 8):
            for history in ('present', 'absent'):
                with self.subTest(query=query, history=history):
                    run = FakeRun(query)
                    events = []
                    def require(condition, message):
                        if not condition: raise AssertionError(message)
                    def inspect(value, expected, count):
                        base.equal(value, expected)
                        base.equal(count, 5)
                    proof = SimpleNamespace(record=lambda event, **values: events.append(event),
                                            require=require, verify_inspection=inspect,
                                            drain_process=lambda *a, **kw: ({}, {'continuation': 'Low'}))
                    with (patch.object(driver.time, 'sleep'),
                          patch.object(native_lifecycle_costs, 'settle', create=True) as settle):
                        driver.exercise(run, base, proof, query, history)
                    settle.assert_called_once()
                    self.assertEqual(run.processes, [('init', 'manual', True), ('resume', 'manual', False)])
                    self.assertEqual(run.failures, 1)
                    self.assertIn('ms130_equal_endpoint', events)
                    self.assertIn('ms130_distinguished_endpoint', events)
                    self.assertIn('ms130_cold', events)
                    self.assertIn('cancel 3', run.commands)
                    self.assertTrue(any(command.startswith('drop 4 2 ') for command in run.commands))
                    self.assertIn('view', run.commands[-2:])
                    self.assertIsNone(run.generation)


if __name__ == '__main__':
    unittest.main()
