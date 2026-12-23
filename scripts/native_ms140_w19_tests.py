"""Offline group fixture and client fault controls."""
import json
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from native_ms130_driver_tests import FakeRun as PriorRun
from native_lifecycle_fixture import base
import native_ms140_w19 as w19


class FakeRun(PriorRun):
    def __init__(self):
        super().__init__(1)
        self.ms140_credentials = ['secret0', 'secret1', 'secret2']
        self.mapping = 1
        self.history = [self.state()]
        self.grants = [0, 0, 0]
        self.revisions = [0, 0, 0]
        self.subs = {}
        self.tokens = {}
        self.corrupt = None

    def state(self):
        state = super().state()
        state['lineage']['mapping'] = self.mapping
        state['lineage']['receipt'] = [self.cut, 0 if self.sequence == 1 else self.sequence, []]
        return state

    def sql(self, statement):
        assert 'sum(amount)' in statement
        orders = [[key, *value] for key, value in self.orders.items()]
        totals = {}
        for _, customer, amount in orders:
            totals[customer] = totals.get(customer, 0) + amount
        return json.dumps([orders, [[key, str(value)] for key, value in totals.items()]])

    def change(self, prior, statement, keys, freeze=False, mapping=1):
        ddl = 'ALTER TABLE orders ADD COLUMN note text COLLATE "C";'
        assert statement.startswith(ddl) == (mapping != self.mapping)
        state = super().change(prior, statement.removeprefix(ddl), keys, freeze)
        self.mapping = state['lineage']['mapping'] = mapping
        self.history.append(state)
        return state

    def issue(self, slot, generation, position, offset, snapshot, stage='h'):
        payload = f'{slot:02x}{generation:016x}{position:016x}{offset:02x}{int(snapshot):02x}'
        token = stage + payload.rjust(64, '0')
        self.tokens[token] = (slot, generation, position, offset, snapshot)
        return token

    def raw(self, state):
        orders = [r['O'] for r in state['lineage']['images'] if 'O' in r]
        totals = {}
        for _, customer, amount in orders:
            totals[customer] = totals.get(customer, 0) + amount
        return ({tuple(r): 1 for r in orders}, {(k, str(v)): 1 for k, v in totals.items()})

    def ask(self, command=None):
        if command is None:
            return {'ready': self.cut}
        words = command.split()
        if words[0] == 'grant':
            slot, revision, mask = map(int, words[1:])
            assert revision == self.revisions[slot] + 1
            self.revisions[slot] = revision
            self.grants[slot] = mask
            if slot in self.subs:
                self.subs[slot]['active'] = False
            return {'status': 'granted', 'revision': revision}
        assert words[0] == 'app'
        slot, credential, generation, request, operation = int(words[1]), words[2], int(words[3]), int(words[4]), words[5]
        if credential != self.ms140_credentials[slot] or self.grants[slot] != 3:
            return {'error': 'denied'}
        sub = self.subs.get(slot, {'generation': 0, 'request': 0, 'active': False})
        if operation == 'register':
            assert generation == sub['generation'] and request == sub['request'] + 1
            generation += 1
            self.subs[slot] = {'generation': generation, 'request': request, 'active': True}
            return {'status': 'registered', 'generation': generation,
                    'token': self.issue(slot, generation, len(self.history)-1, 0, True, 'h'),
                    'binding': f'v1.orders-balances.b{slot}-{generation}'}
        if not sub['active'] or generation != sub['generation']:
            return {'error': 'denied'}
        info = self.tokens.get(words[6])
        if info is None or info[:2] != (slot, generation):
            return {'error': 'denied'}
        _, _, position, offset, snapshot = info
        if operation == 'ack':
            if offset != 4 or request != sub['request'] + 1:
                return {'error': 'denied'}
            sub['request'] = request
            sub['acked'] = position
            return {'status': 'acked'}
        if sub.get('acked') is not None and len(self.history)-1-sub['acked'] > 3:
            return {'error': 'RS_CURSOR_EXPIRED', 'sqlstate': '55000',
                    'last': self.history[sub['acked']]['sequence'], 'earliest': self.history[-1]['sequence'], 'resnapshot': True}
        if offset == 4:
            position += 1
            offset, snapshot = 0, False
        current = self.raw(self.history[position])
        old = ({}, {}) if snapshot else self.raw(self.history[position-1])
        kind = ('begin', 'rows', 'rows', 'end')[offset]
        member = (None, 'orders', 'balances', None)[offset]
        rows = []
        if member:
            index = offset-1
            rows = [list(k) + [current[index].get(k, 0)-old[index].get(k, 0)]
                    for k in sorted(current[index].keys() | old[index].keys())
                    if current[index].get(k, 0) != old[index].get(k, 0)]
        if self.corrupt == 'missing_retraction' and position == 1 and member == 'orders':
            rows = [row for row in rows if row[-1] > 0]
        if self.corrupt == 'missing_balance' and position == 1 and member == 'balances':
            member = 'orders'
        state = self.history[position]
        return dict(kind=kind, snapshot=snapshot, sequence=state['sequence'], cut=state['cut'],
                    xid=state['lineage']['receipt'][1], ordinal=offset, rows=rows,
                    token=self.issue(slot, generation, position, offset+1, snapshot,
                                     'A' if kind == 'begin' else 'e' if kind == 'end'
                                     else chr(ord('A') + offset)), member=member,
                    binding='wrong' if self.corrupt == 'wrong_binding' else f'v1.orders-balances.b{slot}-{generation}',
                    last=kind == 'rows')


class W19Tests(unittest.TestCase):
    @patch('native_ms140_w19.sleep')
    def test_exercise_and_negative_control(self, wait):
        records = []
        proof = SimpleNamespace(record=lambda *a, **kw: records.append((a, kw)))
        run = FakeRun()
        w19.exercise(run, base, proof)
        wait.assert_called_once()
        self.assertEqual(run.ms140_target, 'group')
        self.assertEqual(run.mapping, 2)
        self.assertEqual([v['frames_before_revocation'] for n, v in records
                          if n == ('ms140_group_replay_denied',)], [0, 2])
        self.assertEqual(len([r for r in records if r[0] == ('ms140_group_applied',)]), 18)
        self.assertNotIn('secret', repr(records))
        broken = FakeRun()
        broken.corrupt = 'missing_balance'
        with self.assertRaises(ValueError):
            w19.exercise(broken, base, proof)
        broken = FakeRun()
        broken.corrupt = 'wrong_binding'
        with self.assertRaises(ValueError):
            w19.exercise(broken, base, proof)
        broken = FakeRun()
        broken.corrupt = 'missing_retraction'
        with self.assertRaises(AssertionError):
            w19.exercise(broken, base, proof)


    def test_register_rejects_wrong_schema_or_handle_before_opening_client(self):
        sub = w19.Subscription(0, 'credential', 'directory', lambda *args, **kwargs: None)
        for binding, stage in [('v1.sales.tag', 'h'), ('v1.orders-balances.tag', 'e')]:
            with self.assertRaisesRegex(AssertionError, 'registration failed'):
                sub.register(lambda _: dict(status='registered', generation=1, token=stage+'1'*64, binding=binding))
            self.assertIsNone(sub.client)

    def test_pending_mutation_does_not_advance_shared_request(self):
        events = []
        sub = w19.Subscription(0, 'credential', 'directory', lambda *args, **kwargs: events.append(kwargs))
        sub.generation, sub.request = 3, 7
        self.assertEqual(sub.call(lambda command: {'status': 'pending'}, 'ack', 'cursor', mutation=True),
                         {'status': 'pending'})
        self.assertEqual(sub.request, 7)
        self.assertTrue(events[-1]['pending'])
        self.assertFalse(events[-1]['success'])
        self.assertEqual(sub.call(lambda command: {'status': 'acked'}, 'ack', 'cursor', mutation=True),
                         {'status': 'acked'})
        self.assertEqual(sub.request, 8)

    def test_oracles_disagree(self):
        run = FakeRun()
        run.sql = lambda _: '[[], []]'
        with self.assertRaises(AssertionError):
            w19.bags(run, run.state())


if __name__ == '__main__':
    unittest.main()
