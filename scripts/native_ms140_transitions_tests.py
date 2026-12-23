"""Offline controls for MS-140 lifecycle and delivery transitions."""
import io
import json
import unittest
from unittest.mock import patch
from contextlib import contextmanager
from types import SimpleNamespace

from native_lifecycle_fixture import base
from native_ms140_combined_tests import FakeRun as CombinedRun
from native_ms140_oracle import sales
import native_ms140_transitions as transitions


class FakeRun(CombinedRun):
    def __init__(self):
        super().__init__()
        self.bucket.mutation_events = []
        self.bucket.inventory = lambda: {'wal': 1}
        self.operation = 0
        self.phase = 'absent'
        self.parent = 0
        self.dropped = False

    def view(self):
        if self.dropped:
            return {'error': 'absent'}
        return super().view()

    def lifecycle(self):
        active = None if self.generation is None else {
            'generation': self.generation, 'plan': self.plan}
        return {'status': self.phase, 'operation': self.operation,
                'parent': self.parent, 'active': active}

    def ask(self, command=None):
        if command in ('maintain', 'collect'):
            return {}
        if command == 'stats':
            return dict(objects=len(self.bucket.inventory()), bytes=sum(self.bucket.inventory().values()),
                        wal=1, delivery_live=sum(int(s['active']) for s in self.subs.values()),
                        cut=self.head['cut'])
        if command == 'status':
            return self.lifecycle()
        if command == 'view' and self.dropped:
            self.commands.append(command)
            return {'error': 'absent'}
        if command and command.startswith('build '):
            _, generation, parent, cut = command.split()
            if self.dropped and any(s.get('active') for s in self.subs.values()):
                self.commands.append(command)
                return {'status': 'rejected'}
            result = super().ask(command)
            if result.get('status') == 'pending':
                self.operation, self.parent, self.phase = int(generation), int(parent), 'pending'
                self.dropped = False
            return result
        if command and command.startswith('step '):
            self.commands.append(command)
            return {'status': 'pending', 'copied': 4, 'applied': 0}
        if command and command.startswith('verify '):
            result = super().ask(command)
            if result.get('status') == 'verified':
                self.phase = 'verified'
            return result
        if command and command.startswith('activate '):
            previous_plan = self.plan
            result = super().ask(command)
            if result.get('status') == 'active':
                self.phase = 'active'
                self.operation = int(command.split()[1])
                self.plan = 'scan' if previous_plan != 'scan' else 'indexed'
                self.dropped = False
            return result
        if command and command.startswith('drop '):
            self.commands.append(command)
            _, operation, parent, cut = command.split()
            if (self.generation != int(parent) or self.head['cut'] != int(cut)
                    or int(operation) != self.operation + 1):
                return {'status': 'rejected'}
            self.operation, self.parent = int(operation), int(parent)
            self.generation, self.plan, self.phase, self.dropped = None, None, 'dropped', True
            return {'status': 'dropped'}
        if command and command.startswith('cancel '):
            self.commands.append(command)
            if int(command.split()[1]) != self.operation or self.phase not in ('pending', 'cancelled'):
                return {'status': 'rejected'}
            self.build, self.verified, self.phase = None, None, 'cancelled'
            return {'status': 'cancelled'}
        if command and command.startswith('app ') and command.split()[5] == 'cancel':
            words = command.split()
            slot, credential, generation, request = int(words[1]), words[2], int(words[3]), int(words[4])
            sub = self.subs.get(slot)
            if (credential != self.ms140_credentials[slot] or self.grants[slot] != 1
                    or sub is None or not sub['active'] or generation != sub['generation']
                    or request != sub['request'] + 1):
                self.commands.append(command)
                return {'error': 'denied'}
            sub['active'], sub['request'] = False, request
            self.commands.append(command)
            return {'status': 'cancelled'}
        if command and command.startswith('app '):
            words = command.split()
            if words[5] == 'ack' and self.phase in ('pending', 'verified'):
                self.commands.append(command)
                return {'status': 'pending'}
            if words[5] == 'pull' and self.dropped:
                token = words[6]
                info = self.tokens.get(token)
                if info and info[2] == len(self.deliveries) - 1 and info[3] == 3:
                    self.commands.append(command)
                    return {'status': 'end'}
        return super().ask(command)

    @contextmanager
    def worker(self, mode):
        if mode != 'inspect-stale':
            raise AssertionError('unexpected inspection mode')
        value = dict(self.head, view=self.view(), lifecycle=self.lifecycle())
        yield SimpleNamespace(stdout=io.StringIO(json.dumps(value) + '\n'),
                              wait=lambda timeout: 0)


class TransitionTests(unittest.TestCase):
    def setUp(self):
        pause = patch.object(transitions.time, 'sleep')
        pause.start()
        self.addCleanup(pause.stop)

    def proof(self, events):
        def verify_inspection(actual, expected, count):
            base.equal(actual, expected)
            base.equal(count, 5)

        def require(condition, message):
            if not condition:
                raise AssertionError(message)

        return SimpleNamespace(record=lambda event, **values: events.append((event, values)),
                               require=require, verify_inspection=verify_inspection,
                               drain_process=lambda run, **kw: events.append(("offline-drain",kw)))

    def test_capacity_refusal_cannot_pass_as_retirement(self):
        run = FakeRun()
        run.bucket.inventory = lambda: {str(i): 1 for i in range(27)}
        with self.assertRaisesRegex(AssertionError, 'insufficient admission margin'):
            transitions.exercise(run, base, self.proof([]), 'replacement-drop')
        run = FakeRun()
        run.bucket.inventory = lambda: {str(i): 1 for i in range(25 if run.operation == 2 else 8)}
        with self.assertRaisesRegex(AssertionError, 'insufficient admission margin'):
            transitions.exercise(run, base, self.proof([]), 'cancel-cold')

    def test_replacement_drop_end_and_recreate(self):
        run, events = FakeRun(), []
        transitions.exercise(run, base, self.proof(events), 'replacement-drop')
        self.assertEqual(run.processes, [('init', 'manual', True, False),
                                         ('resume', 'manual', False, False)])
        self.assertEqual(run.phase, 'active')
        self.assertEqual((run.generation, run.plan), (4, 'scan'))
        self.assertIsNone(run.pin)
        self.assertTrue(any(name == 'ms140_transition_drop' and data['boundary'][0] > 0
                            for name, data in events))
        self.assertTrue(any(name == 'ms140_transition_recreated'
                            and data['stale_cursor_rejected'] for name, data in events))
        pin_event = next(data for name, data in events
                         if name == 'ms140_transition_pin_observation')
        self.assertTrue(pin_event['generation_and_lineage_returned'])
        self.assertTrue({'logical', 'physical', 'sequence', 'xid', 'mapping'}
                        <= set(pin_event['response_fields']))
        self.assertEqual(sum(command.startswith('build 4 0 ') for command in run.commands), 1)

    def test_pending_backfill_survives_cold_cancel_and_sibling_delivery(self):
        run, events = FakeRun(), []
        transitions.exercise(run, base, self.proof(events), 'cancel-cold')
        self.assertEqual(run.processes, [('init', 'manual', True, False),
                                         ('resume', 'manual', False, False)])
        self.assertEqual((run.generation, run.plan), (3, 'indexed'))
        self.assertTrue(any(name == 'ms140_transition_backfill_interrupted'
                            and data['pending_ack'] for name, data in events))
        self.assertTrue(any(name == 'ms140_transition_cold_cancelled'
                            and data['healthy_subscriber_after_cancel'] for name, data in events))
        self.assertIn('cancel 2', run.commands)

    def test_unknown_case_is_rejected_before_open(self):
        run = FakeRun()
        with self.assertRaises(ValueError):
            transitions.exercise(run, base, self.proof([]), 'missing')
        self.assertEqual(run.processes, [])


if __name__ == '__main__':
    unittest.main()
