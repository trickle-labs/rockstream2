"""Offline controls for the MS-140 combined recovery driver."""
import importlib.util
import io
import json
import unittest
import unittest.mock
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

from native_lifecycle_fixture import base
from native_ms130_driver_tests import FakeRun as PriorRun
from native_ms140_oracle import boundary, sales

spec = importlib.util.spec_from_file_location(
    'ms140_combined', Path(__file__).with_name('native_ms140_combined.py'))
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)


class FakeBucket:
    def __init__(self, run):
        self.run = run
        self.fault = None
        self.hit = False
        self.suppress = False
        self.actions = []

    def arm(self, fault):
        if self.fault is not None or fault != 'stall':
            raise AssertionError('invalid fault arm')
        self.fault, self.hit = fault, False

    def stats(self):
        return dict(wal_count=self.actions.count('lose'), wal_bytes=100*self.actions.count('lose'))

    def wait(self):
        if not self.hit:
            raise AssertionError('WAL PUT fault did not fire')

    def active(self):
        return int(self.hit and (self.fault == 'stall' or self.actions == ['lose']))

    def release(self, action):
        if not self.hit or action not in ('drop', 'lose'):
            raise AssertionError('invalid fault resolution')
        self.actions.append(action)
        if action == 'lose':
            self.run.publish(self.run.pending)
        self.fault = None


class FakeRun(PriorRun):
    def __init__(self, *, suppress_fault=False, corrupt=None):
        super().__init__(1)
        self.ms140_credentials = ['cred0', 'cred1', 'cred2']
        self.generation = None
        self.plan = None
        self.build = None
        self.verified = None
        self.grants = [0, 0, 0]
        self.grant_revisions = [0, 0, 0]
        self.subs = {}
        self.tokens = {}
        self.corrupt = corrupt
        self.processes = []
        self.pending = None
        self.head = self.state()
        self.states = [self.head]
        self.feedback_cut = self.head['cut']
        self.bucket = FakeBucket(self)
        self.bucket.suppress = suppress_fault

    def state(self):
        state = super().state()
        state['lineage']['receipt'] = [self.cut, 0 if self.sequence == 1 else self.sequence, []]
        totals = {}
        customers = {row['C'][0]: row['C'][1]
                     for row in state['lineage']['images'] if 'C' in row}
        for image in state['lineage']['images']:
            if 'O' in image:
                _, customer, amount = image['O']
                if customer in customers:
                    region = customers[customer]
                    count, cents = totals.get(region, (0, 0))
                    totals[region] = count + 1, cents + amount
        state['sales'] = {'rows': [[region, count, str(cents)]
                                   for region, (count, cents) in sorted(totals.items())]}
        return state

    def publish(self, state):
        if state is None:
            raise AssertionError('missing committed state')
        if state['cut'] != self.head['cut']:
            self.head = state
            self.states.append(state)
            if hasattr(self, 'deliveries') and self.generation is not None:
                self.deliveries.append(state)

    def change(self, prior, statement, keys, freeze=False):
        state = super().change(prior, statement, keys, freeze)
        if self.bucket.fault == 'stall':
            self.pending = state
            if not self.bucket.suppress:
                self.bucket.hit = True
        else:
            self.publish(state)
        return state

    def observe(self, ask, state):
        if state['cut'] != self.head['cut']:
            self.publish(state)
        if state['cut'] != self.head['cut']:
            raise AssertionError('observation did not select state')
        self.feedback_cut = state['cut']

    def snapshot(self):
        return self.state()

    def view(self):
        rows = [[list(row), weight] for row, weight in sorted(sales(self.head).items())]
        return {'generation': self.generation, 'plan': self.plan, 'cut': self.head['cut'],
                'sequence': self.head['sequence'], 'query': 8,
                'types': ['text', 'bigint', 'numeric'], 'scale': 2, 'rows': rows}

    def issue(self, slot, generation, position, offset, snapshot, stage='h'):
        payload = f'{slot:02x}{generation:016x}{position:016x}{offset:02x}{int(snapshot):02x}'
        token = stage + payload.rjust(64, '0')
        self.tokens[token] = (slot, generation, position, offset, snapshot)
        return token

    def ask(self, command=None):
        if command is None:
            return {'ready': self.head['cut']}
        if command == 'stats':
            return {'delivery_live': sum(int(s['active']) for s in self.subs.values())}
        if command == 'view':
            return self.view()
        if command.startswith('build '):
            _, generation, parent, cut = command.split()
            if int(parent) != (0 if self.generation is None else self.generation) or int(cut) != self.head['cut']:
                return {'status': 'rejected'}
            self.build = int(generation)
            self.verified = None
            return {'status': 'pending'}
        if command.startswith('verify '):
            generation = int(command.split()[1])
            if self.build != generation:
                return {'status': 'rejected'}
            self.verified = self.head['cut']
            return {'status': 'verified'}
        if command.startswith('activate '):
            _, generation, cut = command.split()
            generation, cut = int(generation), int(cut)
            if self.build != generation or self.verified != cut or cut != self.head['cut']:
                return {'status': 'rejected'}
            self.generation = generation
            self.plan = 'scan' if generation == 1 else 'indexed'
            self.build = None
            if not self.states or (len(self.states) == 1 and not hasattr(self, 'deliveries')):
                self.deliveries = [self.head]
            elif not hasattr(self, 'deliveries'):
                self.deliveries = [self.head]
            return {'status': 'active'}
        if command.startswith('protect '):
            number = int(command.split()[1])
            rows = [[*row, weight] for row, weight in sorted(sales(self.head).items())]
            self.pin = {'status': 'protected', 'id': number, 'cut': self.head['cut'],
                        'logical': 1, 'physical': 1, 'sequence': self.head['sequence'],
                        'xid': self.head['lineage']['receipt'][1], 'mapping': 1, 'rows': rows}
            return self.pin
        if command.startswith('protected '):
            number = int(command.split()[1])
            pin = getattr(self, 'pin', None)
            return pin if pin is not None and pin.get('id') == number else {'error': 'RS_SNAPSHOT_EXPIRED'}
        if command.startswith('release '):
            number = int(command.split()[1])
            if getattr(self, 'pin', {}).get('id') != number:
                return {'error': 'RS_SNAPSHOT_EXPIRED'}
            self.pin = None
            return {'status': 'released', 'id': number}
        if command.startswith('grant '):
            _, slot, revision, mask = command.split()
            slot, revision, mask = int(slot), int(revision), int(mask)
            if revision != self.grant_revisions[slot] + 1:
                return {'error': 'denied'}
            self.grant_revisions[slot], self.grants[slot] = revision, mask
            return {'status': 'granted', 'revision': revision}
        if command.startswith('app '):
            return self.application(command)
        raise AssertionError(f'unexpected command: {command}')

    def application(self, command):
        words = command.split()
        slot, credential, generation, request = int(words[1]), words[2], int(words[3]), int(words[4])
        operation = words[5]
        if credential != self.ms140_credentials[slot] or self.grants[slot] != 1:
            return {'error': 'denied'}
        sub = self.subs.get(slot, {'generation': 0, 'request': 0, 'active': False})
        if operation == 'register':
            if generation != sub['generation'] or request != sub['request'] + 1:
                return {'error': 'denied'}
            generation += 1
            sub = {'generation': generation, 'request': request, 'active': True,
                   'acked': None, 'position': len(self.deliveries) - 1}
            self.subs[slot] = sub
            position = sub['position']
            return {'status': 'registered', 'generation': generation,
                    'token': self.issue(slot, generation, position, 0, True, 'h'),
                    'binding': f'v1.view.8.b{slot}-{generation}'}
        if not sub['active'] or generation != sub['generation']:
            return {'error': 'denied'}
        if operation == 'cancel' and request == sub['request'] + 1:
            sub['active'] = False
            return {'status': 'cancelled'}
        token = words[6] if len(words) > 6 else None
        info = self.tokens.get(token)
        if info is None or info[:2] != (slot, generation):
            return {'error': 'denied'}
        _, _, position, offset, snapshot = info
        if operation == 'ack':
            if offset != 3 or request != sub['request'] + 1:
                return {'error': 'denied'}
            sub['request'], sub['acked'] = request, position
            return {'status': 'acked'}
        if operation != 'pull':
            return {'error': 'denied'}
        if offset == 3:
            position += 1
            offset, snapshot = 0, False
        if position >= len(self.deliveries):
            return {'error': 'no successor'}
        current = self.deliveries[position]
        now = sales(current)
        old = {} if snapshot else sales(self.deliveries[position - 1])
        edits = [[*row, now.get(row, 0) - old.get(row, 0)]
                 for row in sorted(now.keys() | old.keys()) if now.get(row, 0) != old.get(row, 0)]
        kind = ('begin', 'rows', 'end')[offset]
        rows = edits if kind == 'rows' else []
        if self.corrupt == 'missing_move' and current['cut'] == self.states[-1]['cut'] and not snapshot and kind == 'rows':
            rows = []
        value = {'kind': kind, 'snapshot': snapshot, 'sequence': current['sequence'],
                 'cut': current['cut'], 'xid': current['lineage']['receipt'][1],
                 'ordinal': offset, 'rows': rows,
                 'token': self.issue(slot, generation, position, offset + 1, snapshot,
                                     'A' if kind == 'begin' else 'e' if kind == 'end'
                                     else chr(ord('A') + offset)),
                 'member': 'view' if kind == 'rows' else None, 'last': kind == 'rows',
                 'binding': f'v1.view.8.b{slot}-{generation}'}
        return value

    @contextmanager
    def process(self, mode='resume', fault=None, kill=False, delayed=False):
        self.processes.append((mode, fault, kill, delayed))
        from unittest.mock import patch
        with patch.object(driver.select, "select", return_value=([], [], [])):
            yield self.ask, SimpleNamespace(poll=lambda: None, stdin=io.StringIO(), stdout=io.StringIO())

    @contextmanager
    def worker(self, mode):
        if mode != 'inspect-stale':
            raise AssertionError('unexpected inspection mode')
        value = dict(self.head, view=self.view(), lifecycle={'status': 'active'}, epoch=1)
        cut = self.pin['cut']
        value['lifecycle']['protection'] = {
            'pin_cut': cut, 'cuts': [s['cut'] for s in self.states if s['cut'] >= cut],
            'acknowledged': [cut, None, None]}
        yield SimpleNamespace(stdout=io.StringIO(json.dumps(value) + '\n'),
                              wait=lambda timeout: 0)

    def slot_status(self):
        return {'confirmed': self.feedback_cut}

    def drain(self):
        return None


class CombinedTests(unittest.TestCase):
    def setUp(self):
        pause = unittest.mock.patch.object(driver.time, 'sleep')
        pause.start()
        self.addCleanup(pause.stop)

    def proof(self, records):
        def verify_inspection(actual, expected, count):
            self.assertEqual(count, 5)
            self.assertEqual(actual.pop('epoch'), 1)
            self.assertEqual(actual, expected)

        def require(condition, message):
            if not condition:
                raise AssertionError(message)

        return SimpleNamespace(record=lambda event, **values: records.append((event, values)),
                               require=require, verify_inspection=verify_inspection,
                               drain_process=lambda run, **kw: records.append(('offline-drain',kw)))

    def test_both_histories_and_remote_commit_outcomes(self):
        for history in ('A', 'B'):
            for committed in (False, True):
                with self.subTest(history=history, committed=committed):
                    records = []
                    run = FakeRun()
                    driver.exercise(run, base, self.proof(records), history, committed)
                    self.assertEqual(run.bucket.actions, ['lose' if committed else 'drop'])
                    self.assertEqual([v for k,v in records if k == 'offline-drain'],
                                     [dict(expected_files=0, expected_continuation='Low',
                                           expected_ready_tail=896, allow_prior_expiring=True)])
                    recovered = [values for event, values in records
                                 if event == 'ms140_combined_recovered']
                    self.assertEqual(len(recovered), 1)
                    self.assertEqual(sum(k == 'ms140_combined_remote_held' for k, _ in records), int(committed))
                    self.assertEqual(recovered[0]['prepublication_invisible'], not committed)
                    self.assertEqual(recovered[0]['complete_child_selected'], committed)
                    self.assertEqual(run.subs[0]['acked'], len(run.deliveries) - 1)
                    self.assertIsNone(getattr(run, 'pin', None))
                    self.assertNotIn('cred', repr(records))

    def test_missing_stall_is_not_reported_as_a_pass(self):
        run = FakeRun(suppress_fault=True)
        with self.assertRaisesRegex(AssertionError, 'WAL PUT fault did not fire'):
            driver.exercise(run, base, self.proof([]), 'A', False)

    def test_missing_move_delta_is_detected(self):
        run = FakeRun(corrupt='missing_move')
        with self.assertRaisesRegex(AssertionError, 'client view differs'):
            driver.exercise(run, base, self.proof([]), 'A', True)

    def test_invalid_history_or_outcome_is_rejected(self):
        for history, committed in (('C', True), ('A', 1)):
            with self.subTest(history=history, committed=committed):
                with self.assertRaises(ValueError):
                    driver.exercise(FakeRun(), base, self.proof([]), history, committed)


if __name__ == '__main__':
    unittest.main()
