"""Pure end-to-end control and replay test; no processes or services."""
import importlib.util
import io
import json
import unittest
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from native_ms130_driver_tests import FakeRun as PriorRun
from native_ms140_oracle import sales

spec = importlib.util.spec_from_file_location('ms140_driver', Path(__file__).with_name('check-native-ms140.py'))
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)


class FakeRun(PriorRun):
    def __init__(self):
        super().__init__(1)
        self.ms140_credentials = ['secret0', 'secret1', 'secret2']
        self.grants = {}
        self.history = [self.state()]
        self.subs = {}
        self.tokens = {}
        self.next_token = 0
        self.bucket = SimpleNamespace(marker=None, marker_puts=[], inventory=lambda: {})

    def state(self):
        state = super().state()
        state['lineage']['receipt'] = [self.cut, 0 if self.sequence == 1 else self.sequence, []]
        totals = {}
        for customer, amount in self.orders.values():
            if customer in self.customers:
                region = self.customers[customer]
                count, cents = totals.get(region, (0, 0))
                totals[region] = count + 1, cents + amount
        state['sales'] = {'rows': [[region, count, str(cents)]
                                   for region, (count, cents) in sorted(totals.items())]}
        return state

    def change(self, prior, statement, keys, freeze=False):
        state = super().change(prior, statement, keys, freeze)
        self.history.append(state)
        if len(self.history) == 2:
            self.bucket.marker_puts.append(('obsolete', True, 200))
        return state

    def issue(self, principal, position, offset, snapshot):
        self.next_token += 1
        token = f't{self.next_token}'
        self.tokens[token] = (principal, position, offset, snapshot)
        return token

    def ask(self, command=None):
        if command and command.startswith('grant '):
            _, slot, revision, mask = command.split()
            slot, revision, mask = int(slot), int(revision), int(mask)
            self.grants[slot] = mask
            if not mask and slot in self.subs: self.subs[slot]['active'] = False
            return {'status': 'granted', 'revision': revision}
        if not command or not command.startswith('app '):
            if command == 'references':
                return {'head': {'compacted': [{'id': 1}]}, 'gc': {'compactions': [
                    {'status': 'Completed', 'destination': 1}]}, 'highwaters': {}}
            return super().ask(command)
        parts = command.split()
        principal, generation, request = int(parts[1]), int(parts[3]), int(parts[4])
        op = parts[5]
        if parts[2] != self.ms140_credentials[principal] or self.grants.get(principal) != 1:
            return {'error': 'denied'}
        if op == 'register':
            self.subs[principal] = {'acked': None, 'request': 1, 'active': True}
            return {'status': 'registered', 'generation': 1,
                    'token': self.issue(principal, 0, 0, True), 'binding': 'binding'}
        sub = self.subs[principal]
        if generation != 1 or not sub['active']:
            return {'error': 'denied'}
        if op in ('revoke', 'cancel'):
            sub['active'] = False
            return {'status': 'revoked' if op == 'revoke' else 'cancelled'}
        info = self.tokens.get(parts[6])
        if info is None or info[0] != principal:
            return {'error': 'denied'}
        _, position, offset, snapshot = info
        if op == 'ack':
            if offset != 3 or request != sub['request'] + 1:
                return {'error': 'denied'}
            sub['acked'], sub['request'] = position, request
            return {'status': 'acked'}
        if sub['acked'] is not None and len(self.history) - 1 - sub['acked'] > 3:
            return {'error': 'RS_CURSOR_EXPIRED'}
        if offset == 3:
            position += 1
            offset, snapshot = 0, False
        state = self.history[position]
        current = sales(state)
        old = {} if snapshot else sales(self.history[position - 1])
        rows = [list(key) + [current.get(key, 0) - old.get(key, 0)]
                for key in sorted(current.keys() | old.keys()) if current.get(key, 0) != old.get(key, 0)]
        kind = ('begin', 'rows', 'end')[offset]
        return {'kind': kind, 'snapshot': snapshot, 'sequence': state['sequence'], 'cut': state['cut'],
                'xid': state['lineage']['receipt'][1], 'ordinal': offset,
                'rows': rows if kind == 'rows' else [],
                'token': self.issue(principal, position, offset + 1, snapshot),
                'binding': 'binding', 'member': 'sales' if kind == 'rows' else None, 'last': kind == 'rows'}

    @contextmanager
    def worker(self, mode):
        value = dict(self.state(), view=self.view(), lifecycle={'status': 'active'})
        yield SimpleNamespace(stdout=io.StringIO(json.dumps(value) + '\n'), wait=lambda timeout: 0)


class DriverTests(unittest.TestCase):
    def test_recovery_expiry_and_survivor(self):
        run = FakeRun()
        def require(condition, message):
            if not condition:
                raise AssertionError(message)
        proof = SimpleNamespace(require=require, record=lambda *a, **k: None,
                                verify_inspection=lambda *a: None, drain_process=lambda *a, **k: None,
                                check_id_highwater_sample=lambda refs: None,
                                reference_keys=lambda *a: set())
        from native_lifecycle_fixture import base
        with patch.object(driver.native_lifecycle_costs, 'settle'):
            driver.exercise(run, base, proof)
        self.assertEqual(run.processes, [('init', 'manual', True), ('resume', 'manual', False),
                                          ('resume', 'manual', False)])
        self.assertFalse(run.subs[1]['active'])
        self.assertTrue(any(c.startswith('build 2 ') for c in run.commands))


class CampaignTests(unittest.TestCase):
    def test_schedule_has_exact_source_cross_product_and_interleaved_repetitions(self):
        prior = driver.schedule('predecessors')
        self.assertEqual([(name, args) for name, _, args in prior],
                         [('w5-0', ()), ('w5-5', ()), ('publication', ('publication',)),
                          ('cancel-durable', ('cancel-durable', 1))])
        sql = driver.schedule('sql')
        self.assertEqual([args for _, _, args in sql],
                         [(i, direct) for i in range(1, 11) for direct in (False, True)])
        self.assertEqual([args for _, _, args in driver.schedule('paired')],
                         [(q, h) for q in range(1, 8) for h in ('present', 'absent')])
        econom = driver.schedule('economics')
        self.assertEqual(len(econom), 24)
        self.assertEqual(len(set(name for name, _, _ in econom)), 24)
        self.assertIn('w19', [name for name, _, _ in driver.schedule('application')])
        import native_ms140_cdc as cdc
        limits = driver.schedule('limits')
        self.assertEqual([name for name, _, _ in limits],
                         ['handoff', 'accepted-32', 'mutations', 'bytes', 'socket-auth'])
        self.assertTrue(all(execute is cdc.exercise_limits for _, execute, _ in limits))
        self.assertEqual([params for _, _, params in limits], [(name,) for name in cdc.LIMIT_CASES])
        self.assertEqual([name for name, _, _ in driver.schedule('application')][2:], list(cdc.CASES))
        with self.assertRaises(ValueError):
            driver.schedule('other')


if __name__ == '__main__':
    unittest.main()
