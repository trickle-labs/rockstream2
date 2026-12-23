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
        self.mapping = 1
        super().__init__()
        self.bucket.mutation_events = []
        self.bucket.inventory = lambda: {'wal': 1}
        self.operation = 0
        self.phase = 'absent'
        self.parent = 0
        self.dropped = False
        self.auto_steps = 0
        self.transition_commands = []
        self.deferred_acks = {}
        self.queued_d = None
        self.cancelled_before_d = False
        self.cancel_reason = 'capacity'
        self.defer_input_with_ack = False
        self.keep_volatile_verify = False
        self.unsafe_unverified_activate = False

    def state(self):
        state = super().state()
        state['lineage']['mapping'] = self.mapping
        return state

    @contextmanager
    def process(self, mode='resume', fault=None, kill=False, delayed=False):
        with super().process(mode, fault=fault, kill=kill, delayed=delayed) as channel:
            yield channel
        if (self.phase == 'verified' and self.build is not None
                and not self.keep_volatile_verify):
            self.phase, self.verified = 'pending', None

    def auto_tick(self):
        automatic = bool(self.processes and self.processes[-1][1] is None)
        if automatic and self.build is not None and self.phase == 'pending' and self.operation >= 2:
            self.auto_steps += 1
            if self.auto_steps >= 2:
                self.phase = 'verified'
                self.verified = self.head['cut']

    def slot_lag(self, sub):
        cursor = sub['acked'] if sub.get('acked') is not None else sub['position']
        return len(self.deliveries) - 1 - cursor

    def slot_expired(self, sub):
        return sub.get('active', False) and self.slot_lag(sub) > 3

    def publish(self, state):
        super().publish(state)
        if self.queued_d is not None and state['cut'] == self.queued_d['cut']:
            self.queued_d = None
        if self.build is not None and self.phase in ('pending', 'verified'):
            self.phase, self.verified, self.auto_steps = 'pending', None, 0

    def change(self, prior, statement, keys, freeze=False, mapping=1):
        ddl = 'ALTER TABLE orders ADD COLUMN note text COLLATE "C";'
        if statement.startswith(ddl) != (mapping != self.mapping):
            raise AssertionError('additive note mapping and DDL do not agree')
        defer_d = (self.defer_input_with_ack and self.phase == 'pending'
                   and any(self.slot_lag(self.subs[slot]) >= 3
                           for slot in self.deferred_acks if slot in self.subs))
        state = super(CombinedRun, self).change(
            prior, statement.removeprefix(ddl), keys, freeze)
        self.mapping = mapping
        state['lineage']['mapping'] = mapping
        if defer_d:
            self.queued_d = state
            self.phase, self.build, self.verified = 'cancelled', None, None
            self.reason = self.cancel_reason
            self.cancelled_before_d = True
            # before_input settles deferred acknowledgements before returning to the command loop.
            for slot, generation, request, token in self.deferred_acks.values():
                self.subs[slot].update(request=request, acked=self.tokens[token][2])
        else:
            self.publish(state)
        return state

    def view(self):
        if self.dropped:
            return {'error': 'absent'}
        return super().view()

    def lifecycle(self):
        active = None if self.generation is None else {
            'generation': self.generation, 'plan': self.plan}
        return {'status': self.phase, 'operation': self.operation,
                'parent': self.parent, 'active': active,
                'reason': getattr(self, 'reason', None),
                'protection': {
                    'pin_cut': None if self.pin is None else self.pin['cut'],
                    'cuts': [state['cut'] for state in self.deliveries
                             if self.pin is None or state['cut'] >= self.pin['cut']],
                    'acknowledged': [
                        (self.deliveries[sub['acked']]['cut']
                         if (sub := self.subs.get(slot)) is not None
                         and sub.get('acked') is not None else None)
                        for slot in range(3)],
                }}

    def ask(self, command=None):
        if command is not None:
            self.transition_commands.append(command)
        self.auto_tick()
        if command in ('maintain', 'collect'):
            return {}
        if command == 'stats':
            return dict(objects=len(self.bucket.inventory()), bytes=sum(self.bucket.inventory().values()),
                        wal=1, delivery_live=sum(int(s['active'] and not self.slot_expired(s))
                                                 for s in self.subs.values()),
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
                self.reason, self.auto_steps = None, 0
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
            if self.unsafe_unverified_activate and self.phase == 'pending':
                self.verified = int(command.split()[2])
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
            self.reason = 'Operator'
            self.deferred_acks.clear()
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
            slot, credential, generation, request = int(words[1]), words[2], int(words[3]), int(words[4])
            operation = words[5]
            if operation == 'status':
                sub = self.subs.get(slot)
                if (credential != self.ms140_credentials[slot] or self.grants[slot] != 1
                        or sub is None or not sub['active'] or generation != sub['generation']):
                    return {'error': 'denied'}
                if self.slot_expired(sub):
                    return {'error': 'RS_CURSOR_EXPIRED', 'sqlstate': '55000',
                            'last': sub['acked'], 'earliest': 1, 'resnapshot': True}
                return {'status': 'Tail' if sub['acked'] is not None else 'Snapshot',
                        'generation': sub['generation'], 'request': sub['request'],
                        'last': None if sub['acked'] is None else self.deliveries[sub['acked']]['sequence']}
            if operation == 'ack' and self.phase in ('pending', 'verified'):
                self.commands.append(command)
                self.deferred_acks[slot] = (slot, generation, request, words[6])
                return {'status': 'pending'}
            if operation == 'pull':
                sub = self.subs.get(slot)
                if sub is not None and self.slot_expired(sub):
                    return {'error': 'RS_CURSOR_EXPIRED', 'sqlstate': '55000',
                            'last': sub['acked'], 'earliest': 1, 'resnapshot': True}
            if operation == 'ack' and self.deferred_acks.get(slot) == (slot, generation, request, words[6]):
                result = ({'status': 'acked'} if request == self.subs[slot]['request']
                          else super().ask(command))
                if result.get('status') == 'acked':
                    self.deferred_acks.pop(slot)
                return result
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

    def test_automatic_replacement_progresses_without_manual_step_or_verify(self):
        run, events = FakeRun(), []
        transitions.exercise(run, base, self.proof(events), 'auto-progress')
        self.assertEqual(run.processes, [('init', None, False, False)])
        self.assertIsNone(run.pin)
        self.assertFalse(any(sub['active'] for sub in run.subs.values()))
        self.assertFalse(any(command in ('step 2', 'verify 2')
                             for command in run.transition_commands))
        self.assertTrue(any(name == 'ms140_transition_auto_started'
                            and data['fault_unset'] and data['operation'] == 2
                            for name, data in events))
        self.assertTrue(any(name == 'ms140_transition_auto_verified'
                            and data['manual_progress_commands'] == 0
                            for name, data in events))
        self.assertTrue(any(name == 'ms140_transition_auto_update'
                            and data['indexed_view_verified'] and data['protected_pin']
                            for name, data in events))

    def test_queued_input_waits_for_ack_grace_and_expires_only_disconnected_slot(self):
        run, events = FakeRun(), []
        run.defer_input_with_ack = True
        transitions.exercise(run, base, self.proof(events), 'lag-grace')
        self.assertEqual(run.processes, [('init', 'manual', True, False)])
        self.assertTrue(run.cancelled_before_d)
        self.assertIsNone(run.queued_d)
        self.assertEqual(len(run.subs), 3)
        pending = next(data for name, data in events
                       if name == 'ms140_transition_lag_pending')
        terminal = next(data for name, data in events
                        if name == 'ms140_transition_lag_cancelled')
        result = next(data for name, data in events
                      if name == 'ms140_transition_lag_result')
        self.assertEqual((pending['operation'], pending['snapshot_ack_status'],
                          pending['grace_ack_status'], pending['disconnected_slot']),
                         (2, 'pending', 'pending', 1))
        self.assertEqual((terminal['status'], terminal['reason']), ('cancelled', 'capacity'))
        self.assertEqual((terminal['snapshot_status_before_retry'],
                          terminal['snapshot_request_before_retry'],
                          terminal['snapshot_last_before_retry']), ('Tail', 2, 1))
        self.assertEqual((terminal['grace_status_before_retry'],
                          terminal['grace_request_before_retry'],
                          terminal['grace_last_before_retry']), ('Tail', 3, 2))
        self.assertEqual((terminal['snapshot_request_after_s'],
                          terminal['snapshot_last_after_s'],
                          terminal['snapshot_request_after_a'],
                          terminal['snapshot_last_after_a'],
                          terminal['grace_request_after_a'],
                          terminal['grace_last_after_a']),
                         (2, 1, 3, 2, 3, 2))
        self.assertEqual((result['slot0_status'], result['slot0_request'], result['slot0_last'],
                          result['slot2_status'], result['slot2_request'], result['slot2_last'],
                          result['slot1_error']),
                         ('Tail', 6, 5, 'Tail', 6, 5, 'RS_CURSOR_EXPIRED'))
        self.assertLessEqual(terminal['response_elapsed_ms'], 2000)
        self.assertLessEqual(result['effective_objects'], 26)
        self.assertFalse(any(sub['active'] and not run.slot_expired(sub)
                             for sub in run.subs.values()))
        self.assertTrue(result['only_disconnected_expired'])
        self.assertFalse(any(command == 'step 2' for command in run.transition_commands))

    def test_verified_replacement_cold_reopens_pending_then_catches_up_b(self):
        run, events = FakeRun(), []
        with patch.object(transitions.time, 'sleep') as pause:
            transitions.exercise(run, base, self.proof(events), 'verified-cold')
        self.assertIn(2.3, [call.args[0] for call in pause.call_args_list])
        self.assertEqual(run.processes, [('init', 'manual', True, False),
                                         ('resume', 'manual', False, False)])
        self.assertEqual((run.generation, run.plan, run.mapping), (2, 'indexed', 2))
        self.assertIsNone(run.pin)
        self.assertFalse(any(sub['active'] for sub in run.subs.values()))
        before = next(data for name, data in events
                      if name == 'ms140_transition_verified_before_crash')
        cold = next(data for name, data in events
                    if name == 'ms140_transition_verified_cold')
        rejected = next(data for name, data in events
                        if name == 'ms140_transition_verified_reject_unverified')
        protection = next(data for name, data in events
                          if name == 'ms140_transition_verified_protection')
        catchup = next(data for name, data in events
                       if name == 'ms140_transition_verified_catchup')
        active = next(data for name, data in events
                      if name == 'ms140_transition_verified_active')
        self.assertEqual((before['active_generation'], before['active_plan']), (1, 'scan'))
        self.assertEqual(before['ack_status'], 'pending')
        self.assertLess(before['pin_boundary'][0], before['boundary'][0])
        self.assertTrue(cold['volatile_verification_invalidated'])
        self.assertEqual((cold['status'], cold['active_generation'], cold['active_plan']),
                         ('pending', 1, 'scan'))
        self.assertEqual(cold['pin_boundary'], before['pin_boundary'])
        self.assertEqual(cold['boundary'], before['boundary'])
        self.assertEqual(cold['protection'], {
            'pin_cut': before['pin_boundary'][1],
            'cuts': [before['pin_boundary'][1], before['boundary'][1]],
            'acknowledged': [before['pin_boundary'][1], None, None],
        })
        self.assertEqual(protection['pin']['cut'], before['pin_boundary'][1])
        self.assertEqual(protection['inspected_boundary'], before['boundary'])
        self.assertEqual((rejected['status'], rejected['active_generation']), ('rejected', 1))
        self.assertEqual(catchup['mapping'], 2)
        self.assertTrue(catchup['distinct_from_a'])
        self.assertEqual((active['generation'], active['plan']), (2, 'indexed'))
        self.assertLessEqual(active['elapsed_ms'], 20_000)

    def test_verified_candidate_must_lose_volatile_verification_on_cold_open(self):
        run = FakeRun()
        run.keep_volatile_verify = True
        with self.assertRaisesRegex(AssertionError, 'cold reopen changed the pending candidate'):
            transitions.exercise(run, base, self.proof([]), 'verified-cold')

    def test_unverified_activation_after_cold_open_is_a_schedule_failure(self):
        run = FakeRun()
        run.unsafe_unverified_activate = True
        with self.assertRaisesRegex(AssertionError, 'unverified candidate activated after resume'):
            transitions.exercise(run, base, self.proof([]), 'verified-cold')

    def test_automatic_stall_is_not_reported_as_verified(self):
        clock = iter((0.0, 0.0, 21.0))
        with patch.object(transitions.time, 'monotonic', side_effect=lambda: next(clock)):
            with self.assertRaisesRegex(AssertionError, 'did not verify within 20 seconds'):
                transitions._automatic_verified(
                    lambda command: {'status': 'pending', 'operation': 2},
                    2, self.proof([]).require)

    def test_wrong_input_cancellation_reason_cannot_pass_lag_schedule(self):
        run = FakeRun()
        run.defer_input_with_ack = True
        run.cancel_reason = 'Timeout'
        with self.assertRaises(AssertionError):
            transitions.exercise(run, base, self.proof([]), 'lag-grace')

    def test_unknown_case_is_rejected_before_open(self):
        run = FakeRun()
        with self.assertRaises(ValueError):
            transitions.exercise(run, base, self.proof([]), 'missing')
        self.assertEqual(run.processes, [])


if __name__ == '__main__':
    unittest.main()
