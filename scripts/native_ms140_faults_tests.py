"""Offline controls for the supervised MS-140 app-control fault schedules."""
import io
import json
import time
import unittest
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
        self.monotonic_ns = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        self.now_ms = 1_800_000_000_000

    def clock_gettime_ns(self, clock_id):
        if clock_id != time.CLOCK_MONOTONIC:
            raise AssertionError('unexpected clock')
        return self.monotonic_ns

    def sleep(self, seconds):
        delta_ns = max(1_000_000, round(seconds * 1_000_000_000))
        self.monotonic_ns += delta_ns
        self.now_ms += max(1, round(delta_ns / 1_000_000))


class FakeBucket:
    def __init__(self, run):
        self.run = run
        self.marker = None
        self.fault = None
        self.pending = None
        self.events = []
        self.inflight = 0

    @property
    def mutation_events(self):
        return self.events

    def arm(self, fault):
        if fault != 'stall' or self.fault is not None or self.inflight:
            raise AssertionError('invalid fault arm')
        self.fault = fault

    def submit(self, command):
        words = command.split()
        if self.fault != 'stall' or self.pending is not None:
            raise AssertionError('control did not reach the armed storage stall')
        action = {'register': 'Register', 'ack': 'Ack', 'renew': 'Renew', 'cancel': 'Cancel'}[words[5]]
        body = f'{{"request":{words[4]},"action":"{action}"}}'.encode()
        marker = self.marker is not None and self.marker in body
        key = 'ms140-v2/installation/wal/01TEST00000000000000000000'
        self.pending = command
        self.inflight = 1
        self.run.trace.append('fault-held')
        self.events.append({'started_ns': self.run.clock.monotonic_ns - 200_000_000_000_000, 'ended_ns': None,
                            'method': 'PUT', 'keys': [key], 'request_bytes': len(body), 'marker': marker,
                            'before': {key: None}, 'after': {key: None},
                            'status': None, 'delivery': 'unobserved', 'outcome': 'pending'})

    def wait(self):
        if self.pending is None or self.inflight != 1:
            raise AssertionError('expected one in-flight mutation')

    def active(self):
        return self.inflight

    def release(self, action):
        self.wait()
        event = self.events[-1]
        if action == 'lose':
            result = self.run.ask(self.pending)
            if 'error' in result:
                raise AssertionError(f'lost control was not selected: {result}')
            key = event['keys'][0]
            event['after'][key] = 2048
            event.update(outcome='ambiguous', status=200, ended_ns=time.monotonic_ns())
        elif action == 'drop':
            event.update(outcome='not_sent', status=None, ended_ns=time.monotonic_ns())
        else:
            raise AssertionError('unknown fault resolution')
        self.pending = None
        self.inflight = int(action == 'lose')
        self.fault = None
        self.run.trace.append(f'fault-{action}')


class FakeStdin:
    def __init__(self, bucket):
        self.bucket, self.body = bucket, ''

    def write(self, body):
        self.body += body

    def flush(self):
        if not self.body.endswith('\n'):
            raise AssertionError('incomplete control line')
        self.bucket.submit(self.body.rstrip('\n'))


class FakeRun(SourceRun):
    count = 5

    def __init__(self, clock):
        super().__init__(1)
        self.clock = clock
        self.deadline = time.monotonic() + 180
        self.ms140_origin = clock.now_ms - clock.monotonic_ns // 1_000_000
        self.ms140_credentials = ['credential0', 'credential1', 'credential2']
        self.ms140_target = 'sales'
        self.ms140_direct = False
        self.history = [self.state()]
        self.slots = [self.empty_slot() for _ in range(3)]
        self.tokens = {}
        self.grants = {}
        self.bucket = FakeBucket(self)
        self.processes = []
        self.worker_modes = []
        self.trace = []
        self.drains = 0
        self.last_drain_reconciled = False
        self.drain_process_calls = 0
        self.generation = None
        self.plan = None

    @staticmethod
    def empty_slot():
        return {'generation': 0, 'request': 0, 'action': 'None', 'status': 'Vacant',
                'selected': 0, 'cursor': 0, 'acknowledged': False, 'created': 0,
                'renewed': 0, 'results': {}}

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

    def snapshot(self):
        if 'snapshot' in self.trace:
            raise AssertionError('cannot rebootstrap a resumed installation')
        self.trace.append('snapshot')
        return self.state()

    def change(self, prior, statement, keys, freeze=False):
        state = super().change(prior, statement, keys, freeze)
        self.history.append(state)
        return state

    def observe(self, ask, state):
        if state != self.state():
            raise AssertionError('source moved outside the supervised worker')

    def view(self):
        if self.generation is None:
            return {'error': 'absent'}
        return {'generation': self.generation, 'plan': self.plan, 'cut': self.cut,
                'sequence': self.sequence, 'query': 1, 'types': list(TYPES[0]), 'scale': 2,
                'rows': [[list(row), weight] for row, weight in sorted(self.bag().items())]}

    def token(self, slot, sequence, snapshot, offset):
        stage = {0: 'h', 1: 'A', 2: 'B', 3: 'e'}.get(offset)
        if stage is None:
            raise AssertionError('fake cursor exceeded the protocol stages')
        payload = f'{slot:02x}{self.slots[slot]["generation"]:016x}{sequence:016x}{int(snapshot):02x}{offset:02x}'
        value = stage + payload.rjust(64, '0')
        self.tokens[value] = (slot, sequence, snapshot, offset)
        return value

    def expired_result(self, slot):
        now = self.clock.now_ms
        last = slot['cursor'] if slot['acknowledged'] else None
        return {'error': 'RS_CURSOR_EXPIRED', 'sqlstate': '55000', 'last': last,
                'earliest': self.history[0]['sequence'], 'resnapshot': True}

    def is_expired(self, slot):
        if slot['status'] == 'Expired':
            return True
        if slot['status'] not in ('Snapshot', 'Tail'):
            return False
        now = self.clock.now_ms
        return (now - slot['created'] >= 120_000
                or now - max(slot['renewed'], slot['created']) >= 60_000)

    @staticmethod
    def app_error(message):
        return {'error': message}

    def app(self, words):
        index, credential = int(words[1]), words[2]
        generation, request, operation = int(words[3]), int(words[4]), words[5]
        token = words[6] if len(words) == 7 else None
        if credential != self.ms140_credentials[index] or self.grants.get(index) != 1:
            return self.app_error('denied')
        slot = self.slots[index]
        action = {'register': 'Register', 'ack': 'Ack', 'renew': 'Renew',
                  'cancel': 'Cancel'}.get(operation, 'None')
        retry = request != 0 and request == slot['request'] and action == slot['action']
        expected_generation = slot['generation'] - 1 if retry and action == 'Register' else slot['generation']
        if generation != expected_generation:
            return self.app_error('invalid identity')
        expired = self.is_expired(slot)
        if expired and (action != 'Register' or retry):
            result = self.expired_result(slot)
            if operation == 'status':
                result.update(generation=slot['generation'], request=slot['request'])
            return result
        if operation == 'status':
            return {'status': slot['status'],
                    'generation': slot['generation'], 'request': slot['request'],
                    'last': slot['cursor'] if slot['acknowledged'] else None}
        if operation == 'pull':
            return self.pull(index, token, expired)
        if retry:
            return slot['results'].get((request, action), self.app_error('invalid identity'))
        if request != slot['request'] + 1:
            return self.app_error('invalid request sequence')
        now = self.clock.now_ms
        if expired and action != 'Register':
            return self.expired_result(slot)
        if operation == 'register':
            if slot['status'] in ('Snapshot', 'Tail') and not expired:
                return self.app_error('invalid transition')
            if slot['generation'] and now - slot['created'] < 5_000:
                return {'error': 'throttled', 'retry_at_ms': slot['created'] + 5_000}
            slot.update(generation=slot['generation'] + 1, request=request,
                        action=action, status='Snapshot', selected=self.sequence,
                        cursor=self.sequence, acknowledged=False, created=now, renewed=0)
            result = {'status': 'registered', 'generation': slot['generation'],
                      'token': self.token(index, self.sequence, True, 0),
                      'binding': f'binding-{index}-{slot["generation"]}'}
            slot['results'][(request, action)] = result
            return result
        if operation == 'ack':
            info = self.tokens.get(token)
            if info is None or info[0] != index or info[3] != 3:
                return self.app_error('invalid acknowledgement')
            position = info[1]
            if slot['status'] == 'Snapshot':
                if position != slot['selected']:
                    return self.app_error('invalid acknowledgement')
            elif slot['status'] == 'Tail':
                if position != slot['cursor'] + 1:
                    return self.app_error('invalid acknowledgement')
            else:
                return self.app_error('invalid acknowledgement')
            slot.update(request=request, action=action, status='Tail', cursor=position,
                        acknowledged=True)
            result = {'status': 'acked'}
            slot['results'][(request, action)] = result
            return result
        if operation == 'renew':
            if slot['status'] not in ('Snapshot', 'Tail'):
                return self.app_error('invalid transition')
            if slot['renewed'] and now - slot['renewed'] < 5_000:
                return {'error': 'throttled', 'retry_at_ms': slot['renewed'] + 5_000}
            slot.update(request=request, action=action, renewed=now)
            result = {'status': 'renewed'}
            slot['results'][(request, action)] = result
            return result
        if operation == 'cancel':
            if slot['status'] not in ('Snapshot', 'Tail'):
                return self.app_error('invalid transition')
            slot.update(request=request, action=action, status='Cancelled')
            result = {'status': 'cancelled'}
            slot['results'][(request, action)] = result
            return result
        return self.app_error('invalid operation')

    def pull(self, index, token, expired=False):
        slot = self.slots[index]
        if expired:
            return self.expired_result(slot)
        if slot['status'] not in ('Snapshot', 'Tail'):
            return self.app_error('inactive')
        info = self.tokens.get(token)
        if info is None or info[0] != index:
            return self.app_error('invalid cursor')
        if slot['status'] == 'Snapshot':
            sequence, snapshot, offset = slot['selected'], True, info[3]
            if info[1] != sequence or info[2] is not True:
                return self.app_error('invalid cursor')
        else:
            if info[2] is False and info[1] == slot['cursor'] + 1:
                sequence, snapshot, offset = info[1], False, info[3]
            elif info[1] == slot['cursor'] and info[3] == 3:
                sequence, snapshot, offset = slot['cursor'] + 1, False, 0
            else:
                return self.app_error('invalid cursor')
            if sequence > self.sequence:
                return {'status': 'current'}
        state = self.history[sequence - 1]
        current = sales(state)
        previous = {} if snapshot else sales(self.history[sequence - 2])
        delta = [list(row) + [current.get(row, 0) - previous.get(row, 0)]
                 for row in sorted(current.keys() | previous.keys())
                 if current.get(row, 0) != previous.get(row, 0)]
        if offset > 2:
            return self.app_error('invalid frame')
        kind = ('begin', 'rows', 'end')[offset]
        return {'kind': kind, 'snapshot': snapshot, 'sequence': state['sequence'],
                'cut': state['cut'], 'xid': state['lineage']['receipt'][1],
                'ordinal': offset, 'rows': delta if kind == 'rows' else [],
                'token': self.token(index, sequence, snapshot, offset + 1),
                'member': 'sales' if kind == 'rows' else None, 'last': kind == 'rows',
                'binding': f'binding-{index}-{slot["generation"]}'}

    def ask(self, command=None):
        if command is None:
            self.trace.append('ready')
            return {'ready': self.cut}
        if command == 'view':
            return self.view()
        words = command.split()
        if words[0] == 'grant':
            _, index, revision, mask = words
            index, revision, mask = int(index), int(revision), int(mask)
            self.grants[index] = mask
            return {'status': 'granted', 'revision': revision}
        if words[0] == 'build':
            return {'status': 'pending'}
        if words[0] == 'verify':
            return {'status': 'verified'}
        if words[0] == 'activate':
            self.generation, self.plan = int(words[1]), 'scan'
            return {'status': 'active'}
        if words[0] == 'app':
            return self.app(words)
        raise AssertionError(f'unexpected command {command}')

    @contextmanager
    def process(self, mode='resume', fault=None, kill=False, delayed=False):
        self.processes.append((mode, fault, kill, delayed))
        self.trace.append(f'process-{mode}-start')
        child = SimpleNamespace(poll=lambda: None, stdin=FakeStdin(self.bucket), stdout=io.BytesIO())
        try:
            yield self.ask, child
        finally:
            self.trace.append(f'process-{mode}-end')
            if not delayed:
                self.drain()

    @contextmanager
    def worker(self, mode):
        self.worker_modes.append(mode)
        self.trace.append(f'worker-{mode}')
        if mode != 'inspect-stale':
            raise AssertionError('unexpected inspection worker mode')
        output = dict(self.state(), view=self.view(), lifecycle={'status': 'active'})
        yield SimpleNamespace(stdout=io.StringIO(json.dumps(output) + '\n'),
                              wait=lambda timeout: 0)

    def drain(self):
        if self.trace[-1] == 'process-init-end' and 'fault-lose' in self.trace:
            self.bucket.inflight = 0
        if self.bucket.active():
            raise AssertionError('cannot drain while a request is held')
        self.drains += 1
        self.last_drain_reconciled = True
        self.trace.append('drain')

    def check_budget(self, reserve_seconds=0):
        if time.monotonic() + reserve_seconds >= self.deadline:
            raise AssertionError('fixture margin exhausted')


class Proof:
    def __init__(self):
        self.events = []
        self.drain_calls = 0

    def record(self, name, **values):
        self.events.append((name, values))

    @staticmethod
    def require(condition, message):
        if not condition:
            raise AssertionError(message)

    @staticmethod
    def verify_inspection(actual, expected, count):
        if actual != expected or count != 5:
            raise AssertionError('cold inspection differs from the selected source state')

    def stop_at_idle(self, child, bucket, *, held_wal):
        self.require(held_wal and bucket.active() == 1, 'incorrect stalled WAL count')
        self.record('ms140_held_stop')

    def drain_process(self, run, **kwargs):
        self.drain_calls += 1
        if kwargs != {'expected_files': 0, 'expected_continuation': 'Low',
                      'expected_ready_tail': 896, 'allow_prior_expiring': True}:
            raise AssertionError('wrong offline Low drain request')
        return {}, {'continuation': 'Low', 'ready_tail': 709}


def events(proof, name):
    return [values for event, values in proof.events if event == name]


class FaultScheduleTests(unittest.TestCase):
    def run_case(self, case):
        clock = FakeClock()
        run = FakeRun(clock)
        proof = Proof()
        with (patch.object(faults.time, 'clock_gettime_ns', clock.clock_gettime_ns),
              patch.object(faults.time, 'sleep', clock.sleep),
              patch.object(faults.select, 'select', return_value=([], [], []))):
            faults.exercise(run, base, proof, case)
        self.assertEqual(run.processes, [('init', 'manual', True, True),
                                         ('resume', 'manual', False, False)])
        self.assertLess(run.trace.index('ready'), run.trace.index('snapshot'))
        self.assertLess(run.trace.index('process-init-start'), run.trace.index('fault-held'))
        self.assertLess(run.trace.index('fault-held'), run.trace.index('process-init-end'))
        fault_end = run.trace.index('fault-lose') if case != 'register-dropped' else run.trace.index('fault-drop')
        if case == 'register-dropped':
            self.assertLess(run.trace.index('process-init-end'), fault_end)
        else:
            self.assertLess(fault_end, run.trace.index('process-init-end'))
            self.assertEqual(len(events(proof, 'ms140_fault_remote_held')), 1)
        self.assertEqual(len(events(proof, 'ms140_held_stop')), 1)
        first_drain = run.trace.index('drain')
        inspect = run.trace.index('worker-inspect-stale')
        second_drain = run.trace.index('drain', first_drain + 1)
        self.assertLess(fault_end, first_drain)
        self.assertLess(first_drain, inspect)
        self.assertLess(inspect, second_drain)
        self.assertLess(second_drain, run.trace.index('process-resume-start'))
        self.assertEqual(run.drains, 3)
        self.assertEqual(run.worker_modes, ['inspect-stale'])
        self.assertEqual(proof.drain_calls, 1)
        self.assertEqual(len(events(proof, 'ms140_fault_negative')), 1)
        self.assertEqual(len(events(proof, 'ms140_fault_cold_worker')), 1)
        self.assertEqual(len(events(proof, 'ms140_fault_offline_drain')), 1)
        self.assertEqual(len(events(proof, 'ms140_fault_resume')), 1)
        self.assertLess([name for name, _ in proof.events].index('ms140_fault_offline_drain'),
                        [name for name, _ in proof.events].index('ms140_fault_resume'))
        self.assertEqual(run.bucket.active(), 0)
        hit = events(proof, 'ms140_fault_hit')
        resolved = events(proof, 'ms140_fault_resolved')
        self.assertEqual(len(hit), 1)
        self.assertEqual(len(resolved), 1)
        self.assertTrue(hit[0]['withheld_reply'])
        self.assertIn('/wal/', hit[0]['key'])
        self.assertTrue(resolved[0]['marker'])
        self.assertEqual(run.bucket.events[0]['marker'], True)
        self.assertEqual(run.bucket.events[0]['method'], 'PUT')
        self.assertEqual(len(run.bucket.events[0]['keys']), 1)
        self.assertEqual(events(proof, 'ms140_fault_offline_drain')[0]['after_tail'], 709)
        return run, proof

    def test_registration_lost_commits_once_then_exact_retry(self):
        run, proof = self.run_case('register-lost')
        self.assertEqual((run.slots[0]['generation'], run.slots[0]['request'],
                          run.slots[0]['status']), (1, 3, 'Tail'))
        self.assertTrue(events(proof, 'ms140_fault_retry')[0]['selected_before_retry'])

    def test_registration_drop_leaves_vacant_then_exact_retry(self):
        run, proof = self.run_case('register-dropped')
        self.assertEqual((run.slots[0]['generation'], run.slots[0]['request']), (1, 3))
        self.assertEqual(run.bucket.events[0]['outcome'], 'not_sent')
        self.assertFalse(events(proof, 'ms140_fault_retry')[0]['selected_before_retry'])

    def test_snapshot_ack_loss_retries_same_boundary(self):
        run, proof = self.run_case('ack-snapshot-lost')
        self.assertEqual((run.slots[0]['request'], run.slots[0]['cursor']), (3, 2))
        self.assertEqual(events(proof, 'ms140_fault_retry')[0]['request'], 2)

    def test_live_ack_loss_retries_then_applies_distinct_update(self):
        run, proof = self.run_case('ack-live-lost')
        self.assertEqual((run.slots[0]['request'], run.slots[0]['cursor']), (4, 3))
        self.assertEqual(sales(run.history[-1]),
                         {('North', 2, '3600'): 1, ('South', 1, '700'): 1})
        self.assertTrue(events(proof, 'ms140_fault_retry')[0]['distinct_update'])

    def test_ineffective_renewal_cannot_pass(self):
        original = FakeRun.app
        def forget(run, words):
            result = original(run, words)
            if words[5] == 'renew':
                run.slots[int(words[1])]['renewed'] = 0
            return result
        with patch.object(FakeRun, 'app', forget):
            with self.assertRaises(AssertionError):
                self.run_case('expiry-renew-replay')

    def test_expired_status_must_identify_the_last_request(self):
        original = FakeRun.app
        def lose_request(run, words):
            result = original(run, words)
            if words[5] == 'status' and result.get('error') == 'RS_CURSOR_EXPIRED':
                result.pop('request')
            return result
        with patch.object(FakeRun, 'app', lose_request):
            with self.assertRaisesRegex(AssertionError, 'last committed request'):
                self.run_case('expiry-renew-replay')

    def test_renewal_replay_expiry_and_resnapshot(self):
        run, proof = self.run_case('expiry-renew-replay')
        self.assertEqual((run.slots[0]['generation'], run.slots[0]['status']), (2, 'Tail'))
        applied = events(proof, 'ms140_fault_applied')
        self.assertTrue(any(not item['replay'] for item in applied))
        self.assertTrue(any(item['replay'] for item in applied))
        won = events(proof, 'ms140_expiry_renewal_won')[0]
        lost = events(proof, 'ms140_expiry_renewal_lost')[0]
        self.assertLess(won['renewed_at_upper_ms'], won['registration_floor_ms'] + faults.LEASE_MS)
        self.assertEqual(lost['expiry_wait_ms'], lost['expired_at_upper_ms'] + faults.CLOCK_UNCERTAINTY_MS)

    def test_cancel_loss_does_not_stop_healthy_sibling(self):
        run, proof = self.run_case('cancel-live-lost')
        self.assertEqual((run.slots[0]['status'], run.slots[0]['request']), ('Cancelled', 3))
        self.assertEqual(run.slots[1]['cursor'], 3)
        self.assertTrue(events(proof, 'ms140_fault_retry')[0]['healthy_slot'])

    def test_missing_marker_does_not_count_as_a_fault(self):
        run = FakeRun(FakeClock())
        proof = Proof()
        with patch.object(faults, '_marker', return_value=b'no-matching-slot-action'), \
             patch.object(faults.select, 'select', return_value=([], [], [])):
            with self.assertRaisesRegex(AssertionError, 'exactly one native_silo marker event'):
                faults.exercise(run, base, proof, 'register-lost')
        self.assertFalse(events(proof, 'ms140_fault_resolved'))

    def test_invalid_case_rejected_before_worker(self):
        run = FakeRun(FakeClock())
        with self.assertRaises(ValueError):
            faults.exercise(run, base, Proof(), 'unknown')
        self.assertEqual(run.processes, [])


if __name__ == '__main__':
    unittest.main()
