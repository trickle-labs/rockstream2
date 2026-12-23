"""Offline exercise of MS-140 application-control fault schedules."""
import io
import json
import unittest
import time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from native_lifecycle_fixture import base
from native_ms130_driver_tests import FakeRun as SourceRun
from native_ms130_oracle import TYPES
import native_ms140_faults as faults
from native_ms140_oracle import boundary, sales


class FakeClock:
    def __init__(self):
        self.now_ms = 1_000_000

    def time_ns(self):
        return self.now_ms * 1_000_000

    def sleep(self, seconds):
        self.now_ms += max(1, round(seconds * 1000))


class FakeBucket:
    def __init__(self, run):
        self.run = run
        self.marker = None
        self.mutation_events = []
        self.pending = None
        self.inflight = 0
        self.action = None

    def arm(self, fault):
        if fault != 'stall' or self.pending is not None or self.inflight:
            raise AssertionError('invalid fake fault arm')
        self.action = 'stall'

    def submit(self, command):
        if self.action != 'stall' or self.pending is not None:
            raise AssertionError('request did not meet the armed stall')
        words = command.split()
        action = {'register': 'Register', 'ack': 'Ack', 'renew': 'Renew', 'cancel': 'Cancel'}[words[5]]
        marker_body = f'{{"request":{words[4]},"action":"{action}"}}'.encode()
        if self.marker not in marker_body:
            raise AssertionError('stalled mutation missed its exact slot request marker')
        self.pending = command
        self.inflight = 1
        self.mutation_events.append({'method': 'PUT', 'marker': True, 'outcome': 'pending',
                                     'status': None, 'started_ns': time.monotonic_ns()})
        self.run.lifecycle.append('put-stalled')

    def wait(self):
        if self.pending is None or self.inflight != 1:
            raise AssertionError('no stalled mutation')

    def active(self):
        return self.inflight

    def release(self, action):
        self.wait()
        command = self.pending
        event = self.mutation_events[-1]
        if action == 'lose':
            result = self.run.ask(command)
            if 'error' in result:
                raise AssertionError('lost request was not durably selected')
            event.update(outcome='ambiguous', status=200)
        elif action == 'drop':
            event.update(outcome='not_sent', status=None)
        else:
            raise AssertionError('unsupported fake stall resolution')
        self.pending = None
        self.inflight = 0
        self.action = None
        self.run.lifecycle.append(f'fault-{action}')


class Stdin:
    def __init__(self, bucket):
        self.bucket = bucket
        self.command = ''

    def write(self, value):
        self.command += value

    def flush(self):
        if not self.command.endswith('\n'):
            raise AssertionError('incomplete control command')
        self.bucket.submit(self.command.rstrip('\n'))


class FakeRun(SourceRun):
    count = 5

    def __init__(self, clock):
        super().__init__(1)
        self.ms140_credentials = ['secret0', 'secret1', 'secret2']
        self.ms140_target = 'sales'
        self.ms140_direct = False
        self.history = [self.state()]
        self.delivery = [self._empty_slot() for _ in range(3)]
        self.frame_tokens = {}
        self.clock = clock
        self.bucket = FakeBucket(self)
        self.lifecycle = []
        self.drain_count = 0
        self.last_drain_reconciled = False
        self.worker_count = 0
        self.grants = {}

    @staticmethod
    def _empty_slot():
        return {'generation': 0, 'request': 0, 'action': 'None', 'status': 'Vacant',
                'selected': 0, 'cursor': 0, 'acknowledged': False, 'created': 0,
                'renewed': 0, 'responses': {}}

    def state(self):
        state = super().state()
        state['sequence'] = self.sequence
        state['lineage']['receipt'] = [self.cut, 0 if self.sequence == 1 else self.sequence, []]
        totals = {}
        for customer, amount in self.orders.values():
            region = self.customers[customer]
            count, cents = totals.get(region, (0, 0))
            totals[region] = count + 1, cents + amount
        state['sales'] = {'rows': [[region, count, str(cents)]
                                   for region, (count, cents) in sorted(totals.items())]}
        return state

    def change(self, prior, statement, keys, freeze=False):
        state = super().change(prior, statement, keys, freeze)
        self.history.append(state)
        return state

    def observe(self, ask, state):
        if state != self.state():
            raise AssertionError('test state changed outside the source harness')

    def _view(self):
        if self.generation is None:
            return {'error': 'absent'}
        return {'generation': self.generation, 'plan': self.plan, 'cut': self.cut,
                'sequence': self.sequence, 'query': 1, 'types': list(TYPES[0]), 'scale': 2,
                'rows': [[list(row), weight] for row, weight in sorted(self.bag().items())]}

    def _new_token(self, slot, sequence, snapshot, offset):
        generation = self.delivery[slot]['generation']
        value = f'f{slot}-{generation}-{sequence}-{int(snapshot)}-{offset}'
        self.frame_tokens[value] = (slot, sequence, snapshot, offset)
        return value

    def _response(self, slot, action, result):
        slot['responses'][(slot['request'], action)] = result
        return result

    def _expired(self, slot):
        if slot['status'] not in ('Snapshot', 'Tail'):
            return slot['status'] == 'Expired'
        now = self.clock.now_ms
        return now - slot['created'] >= 120_000 or now - max(slot['renewed'], slot['created']) >= 60_000

    def _application(self, words):
        slot_id, credential = int(words[1]), words[2]
        generation, request = int(words[3]), int(words[4])
        operation = words[5]
        token = words[6] if len(words) == 7 else None
        if (credential != self.ms140_credentials[slot_id]
                or self.grants.get(slot_id) != 1):
            return {'error': 'denied'}
        slot = self.delivery[slot_id]
        action = {'register': 'Register', 'ack': 'Ack', 'renew': 'Renew',
                  'cancel': 'Cancel'}.get(operation, 'None')
        if operation == 'status':
            if generation != slot['generation']:
                return {'error': 'denied'}
            if self._expired(slot):
                slot['status'] = 'Expired'
            return {'status': slot['status'], 'generation': slot['generation'],
                    'request': slot['request'],
                    'last': slot['cursor'] if slot['acknowledged'] else None}
        if operation == 'pull':
            return self._pull(slot_id, generation, token)

        if request == slot['request'] and action == slot['action']:
            retry_generation_ok = generation + 1 == slot['generation'] if action == 'Register' else generation == slot['generation']
            if retry_generation_ok:
                return slot['responses'].get((request, action), {'error': 'denied'})
        if generation != slot['generation'] or request != slot['request'] + 1:
            return {'error': 'denied'}

        expired = self._expired(slot)
        if expired and action != 'Register':
            slot['status'] = 'Expired'
            return {'error': 'RS_CURSOR_EXPIRED'}
        now = self.clock.now_ms
        if operation == 'register':
            if slot['status'] in ('Snapshot', 'Tail') and not expired:
                return {'error': 'denied'}
            if slot['generation'] and now - slot['created'] < 5_000:
                return {'error': 'denied'}
            slot['generation'] += 1
            slot['request'] = request
            slot['action'] = action
            slot['status'] = 'Snapshot'
            slot['selected'] = self.sequence
            slot['cursor'] = self.sequence
            slot['acknowledged'] = False
            slot['created'] = now
            slot['renewed'] = 0
            token_value = self._new_token(slot_id, self.sequence, True, 0)
            result = {'status': 'registered', 'generation': slot['generation'],
                      'token': token_value, 'binding': f'private-binding-{slot_id}-{slot["generation"]}'}
            return self._response(slot, action, result)
        if operation == 'ack':
            info = self.frame_tokens.get(token)
            if (slot['status'] not in ('Snapshot', 'Tail') or info is None
                    or info[0] != slot_id or info[3] != 3):
                return {'error': 'denied'}
            position = info[1]
            if slot['status'] == 'Tail' and position != slot['cursor'] + 1:
                return {'error': 'denied'}
            if slot['status'] == 'Snapshot' and position != slot['selected']:
                return {'error': 'denied'}
            slot['cursor'] = position
            slot['acknowledged'] = True
            slot['status'] = 'Tail'
            slot['request'] = request
            slot['action'] = action
            return self._response(slot, action, {'status': 'acked'})
        if operation == 'renew':
            if slot['status'] not in ('Snapshot', 'Tail') or (slot['renewed'] and now - slot['renewed'] < 5_000):
                return {'error': 'denied'}
            slot['renewed'] = now
            slot['request'] = request
            slot['action'] = action
            return self._response(slot, action, {'status': 'renewed'})
        if operation == 'cancel':
            if slot['status'] not in ('Snapshot', 'Tail'):
                return {'error': 'denied'}
            slot['status'] = 'Cancelled'
            slot['request'] = request
            slot['action'] = action
            return self._response(slot, action, {'status': 'cancelled'})
        return {'error': 'denied'}

    def _pull(self, slot_id, generation, token):
        slot = self.delivery[slot_id]
        if generation != slot['generation']:
            return {'error': 'denied'}
        if self._expired(slot):
            slot['status'] = 'Expired'
            return {'error': 'RS_CURSOR_EXPIRED'}
        if slot['status'] not in ('Snapshot', 'Tail'):
            return {'error': 'inactive'}
        token_info = self.frame_tokens.get(token)
        if token_info is None or token_info[0] != slot_id:
            return {'error': 'denied'}
        if slot['status'] == 'Snapshot':
            sequence, snapshot, offset = slot['selected'], True, token_info[3]
            if token_info[1] != sequence or token_info[2] is not True:
                return {'error': 'denied'}
        else:
            if token_info[2] is False and token_info[1] == slot['cursor'] + 1:
                sequence, snapshot, offset = token_info[1], False, token_info[3]
            elif token_info[1] == slot['cursor'] and token_info[3] == 3:
                sequence, snapshot, offset = slot['cursor'] + 1, False, 0
            else:
                return {'error': 'denied'}
            if sequence > self.sequence:
                return {'status': 'current'}
        if offset > 2:
            return {'error': 'denied'}
        state = self.history[sequence - 1]
        current = sales(state)
        previous = {} if snapshot else sales(self.history[sequence - 2])
        edits = [list(key) + [current.get(key, 0) - previous.get(key, 0)]
                 for key in sorted(current.keys() | previous.keys())
                 if current.get(key, 0) != previous.get(key, 0)]
        kind = ('begin', 'rows', 'end')[offset]
        next_token = self._new_token(slot_id, sequence, snapshot, offset + 1)
        return {'kind': kind, 'snapshot': snapshot, 'sequence': sequence,
                'cut': state['cut'], 'xid': state['lineage']['receipt'][1],
                'ordinal': offset, 'rows': edits if kind == 'rows' else [],
                'token': next_token, 'member': 'sales' if kind == 'rows' else None,
                'binding': f'private-binding-{slot_id}-{slot["generation"]}',
                'last': kind == 'rows'}

    def ask(self, command=None):
        if command is None:
            return {'ready': self.cut}
        self.commands.append(command)
        if command == 'view':
            return self._view()
        words = command.split()
        if words[0] == 'grant':
            slot, revision, mask = int(words[1]), int(words[2]), int(words[3])
            self.grants[slot] = mask
            return {'status': 'granted', 'revision': revision}
        if words[0] == 'build':
            self.pending = int(words[1])
            return {'status': 'pending'}
        if words[0] == 'verify':
            self.verified = self.cut
            return {'status': 'verified'}
        if words[0] == 'activate':
            self.generation, self.plan, self.pending = int(words[1]), 'scan', None
            return {'status': 'active'}
        if words[0] == 'app':
            return self._application(words)
        raise AssertionError(f'unexpected fake command: {command}')

    @contextmanager
    def process(self, *args, **kwargs):
        self.processes.append((args, kwargs))
        self.lifecycle.append('process-enter')
        child = SimpleNamespace(stdin=Stdin(self.bucket), stdout=io.BytesIO())
        try:
            yield self.ask, child
        finally:
            self.lifecycle.append('process-exit')
            if not kwargs.get('delayed', False):
                self.drain()

    @contextmanager
    def worker(self, mode):
        if mode != 'inspect-stale':
            raise AssertionError('unexpected cold worker mode')
        self.worker_count += 1
        self.lifecycle.append('cold-worker')
        output = dict(self.state(), view=self._view(), lifecycle={'status': 'active'})
        child = SimpleNamespace(stdout=io.StringIO(json.dumps(output) + '\n'),
                                wait=lambda timeout: 0)
        yield child

    def drain(self):
        if self.bucket.active():
            raise AssertionError('predecessor was not excluded before drain')
        self.drain_count += 1
        self.last_drain_reconciled = True
        self.lifecycle.append('drain')

    def check_budget(self, *args):
        return None


class Proof:
    def __init__(self):
        self.events = []

    def record(self, name, **values):
        self.events.append((name, values))

    @staticmethod
    def require(condition, message):
        if not condition:
            raise AssertionError(message)

    @staticmethod
    def verify_inspection(value, expected, count):
        if value != expected or count != 5:
            raise AssertionError('cold inspection differs from exact source state')

    @staticmethod
    def drain_process(*args, **kwargs):
        return {}, {'continuation': 'Low'}


def outcome_events(proof, event):
    return [values for name, values in proof.events if name == event]


class FaultScheduleTests(unittest.TestCase):
    def run_case(self, case):
        clock = FakeClock()
        run = FakeRun(clock)
        proof = Proof()
        with (patch.object(faults.time, 'time_ns', clock.time_ns),
              patch.object(faults.time, 'sleep', clock.sleep),
              patch.object(faults.select, 'select', return_value=([], [], []))):
            faults.exercise(run, base, proof, case)
        self.assertGreaterEqual(run.worker_count, 1)
        self.assertGreaterEqual(run.drain_count, 1)
        self.assertEqual(run.bucket.active(), 0)
        hits = outcome_events(proof, 'ms140_fault_hit')
        resolved = outcome_events(proof, 'ms140_fault_resolved')
        self.assertEqual(len(hits), 1)
        self.assertTrue(hits[0]['withheld_reply'])
        self.assertEqual(hits[0]['in_flight'], 1)
        self.assertEqual(len(resolved), 1)
        self.assertTrue(resolved[0]['marker'])
        self.assertEqual(run.bucket.mutation_events[0]['method'], 'PUT')
        self.assertTrue(run.bucket.mutation_events[0]['marker'])
        self.assertIn('cold-worker', run.lifecycle)
        self.assertLess(run.lifecycle.index('process-exit'), run.lifecycle.index('cold-worker'))
        self.assertGreaterEqual(len(outcome_events(proof, 'ms140_fault_cold_worker')), 1)
        return run, proof

    def test_lost_registration_commits_once_and_exact_retry_reuses_it(self):
        run, proof = self.run_case('register-lost')
        status = run.delivery[0]
        self.assertEqual((status['generation'], status['request'], status['status']), (1, 3, 'Tail'))
        self.assertTrue(outcome_events(proof, 'ms140_fault_retry')[0]['selected_before_retry'])

    def test_dropped_registration_does_not_select_until_exact_retry(self):
        run, proof = self.run_case('register-dropped')
        self.assertEqual((run.delivery[0]['generation'], run.delivery[0]['request']), (1, 3))
        self.assertEqual(run.bucket.mutation_events[0]['outcome'], 'not_sent')
        self.assertFalse(outcome_events(proof, 'ms140_fault_retry')[0]['selected_before_retry'])

    def test_snapshot_handoff_ack_is_retried_after_selection(self):
        run, proof = self.run_case('ack-snapshot-lost')
        self.assertEqual((run.delivery[0]['request'], run.delivery[0]['cursor']), (3, 2))
        self.assertEqual(outcome_events(proof, 'ms140_fault_retry')[0]['request'], 2)

    def test_live_ack_replays_the_same_complete_boundary(self):
        run, proof = self.run_case('ack-live-lost')
        self.assertEqual((run.delivery[0]['request'], run.delivery[0]['cursor']), (4, 3))
        self.assertEqual(outcome_events(proof, 'ms140_fault_retry')[0]['request'], 3)

    def test_expiry_renewal_and_unacknowledged_replay(self):
        run, proof = self.run_case('expiry-renew-replay')
        self.assertEqual((run.delivery[0]['generation'], run.delivery[0]['status']), (2, 'Tail'))
        self.assertTrue(outcome_events(proof, 'ms140_expiry_renewal_won'))
        self.assertTrue(outcome_events(proof, 'ms140_expiry_renewal_lost'))
        self.assertEqual(outcome_events(proof, 'ms140_fault_resolved')[0]['operation'], 'renew')

    def test_cancel_lost_cold_retry_keeps_healthy_slot_advancing(self):
        run, proof = self.run_case('cancel-live-lost')
        self.assertEqual((run.delivery[0]['status'], run.delivery[0]['request']), ('Cancelled', 3))
        self.assertEqual(run.delivery[1]['cursor'], 3)
        self.assertTrue(outcome_events(proof, 'ms140_fault_retry')[0]['healthy_slot'])


if __name__ == '__main__':
    unittest.main()
