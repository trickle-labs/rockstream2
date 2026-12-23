"""Offline controls for the MS-140 source-lineage schedule."""
import io
import json
import unittest
from contextlib import contextmanager
from unittest.mock import patch

from native_lifecycle_fixture import base
import native_ms140_lineage as lineage


class FakeSubscription:
    def __init__(self, principal, credential, record):
        self.principal = principal
        self.credential = credential
        self.record = record
        self.generation = 0
        self.token = None
        self.client = object()

    def register(self, ask):
        value = ask('app register')
        if value.get('status') != 'registered':
            raise AssertionError('registration did not complete')
        self.generation = value['generation']
        self.token = value['token']

    def unit(self, ask, state, snapshot=False):
        if not snapshot or state['cut'] != 10:
            raise AssertionError('expected the one initial snapshot')
        ask('app pull snapshot')
        self.token = 'cursor-opaque-test-value'

    def ack(self, ask):
        if ask('app ack') != {'status': 'acked'}:
            raise AssertionError('acknowledgement failed')


class Child:
    def __init__(self, value):
        self.stdout = io.StringIO(json.dumps(value) + '\n')

    @staticmethod
    def wait(timeout):
        if timeout != 20:
            raise AssertionError('unexpected inspect deadline')
        return 0


class FakeRun:
    count = 5
    slot = 'wfslot'

    def __init__(self, invalidate=True):
        self.ms140_target = 'sales'
        self.ms140_direct = False
        self.ms140_credentials = ['credential0', 'credential1', 'credential2']
        self.bucket = type('Bucket', (), {'name': 'isolated-test-installation'})()
        self.cut = 10
        self.insert = 20
        self.reason = None
        self.setting = '0'
        self.invalidate = invalidate
        self.processes = []
        self.rejections = []
        self.drain_calls = 0

    def state(self):
        return {
            'cut': self.cut,
            'source': 'test-source-identity',
            'sequence': 1,
            'lineage': {
                'images': [{'C': [1, 'North']}, {'O': [101, 1, 1000]}, {'O': [102, 1, 2000]}],
                'receipt': [self.cut, 1, []],
                'mapping': 1,
            },
            'sales': {'rows': [['North', 2, '3000']]},
        }

    def snapshot(self):
        return self.state()

    def observe(self, ask, state):
        if state != self.state():
            raise AssertionError('snapshot changed during initialization')

    @contextmanager
    def process(self, name, **options):
        self.processes.append((name, options))
        if name != 'init':
            raise AssertionError('the schedule must keep one init owner')

        def ask(command=None):
            if command is None:
                return {'ready': self.cut}
            if command.startswith('build '):
                return {'status': 'pending', 'extra': 'allowed'}
            if command == 'verify 1':
                return {'status': 'verified', 'extra': 'allowed'}
            if command.startswith('activate '):
                return {'status': 'active', 'extra': 'allowed'}
            if command == 'view':
                return {'view': 'active'}
            if command == 'grant 0 1 1':
                return {'status': 'granted', 'revision': 1}
            if command == 'app register':
                return {'status': 'registered', 'generation': 1, 'token': 'opaque', 'binding': 'bind'}
            if command == 'app pull snapshot':
                return {'status': 'frame'}
            if command == 'app ack':
                return {'status': 'acked'}
            raise AssertionError(f'unexpected init command: {command}')

        yield ask, None

    def sql(self, statement):
        if "FROM pg_replication_slots WHERE slot_name='wfslot'" in statement:
            return json.dumps({'inactive': True, 'since': 'time', 'reason': self.reason,
                               'status': 'lost' if self.reason else 'reserved',
                               'confirmed': self.cut, 'insert': self.insert})
        if statement == 'SELECT pg_reload_conf()':
            return 't'
        if statement == 'SHOW idle_replication_slot_timeout':
            return self.setting
        if statement.startswith('ALTER SYSTEM SET idle_replication_slot_timeout'):
            self.setting = '1s'
            return ''
        if statement == 'ALTER SYSTEM RESET idle_replication_slot_timeout':
            self.setting = '0'
            return ''
        if statement == 'CHECKPOINT':
            self.insert += 1
            if self.invalidate and self.setting == '1s':
                self.reason = 'idle_timeout'
            return ''
        raise AssertionError(f'unexpected SQL: {statement}')

    def reject(self, reason):
        expected = 'replication slot invalid: idle_timeout (last committed cut 10)'
        if reason != expected or self.reason != 'idle_timeout':
            raise AssertionError('owner did not reject at the invalidated source cut')
        self.rejections.append(reason)

    def drain(self):
        self.drain_calls += 1

    @contextmanager
    def worker(self, mode):
        if mode != 'inspect-stale':
            raise AssertionError('unexpected worker mode')
        observed = dict(self.state(), epoch=7, lifecycle={'status': 'active'}, view={'old': 'head'})
        yield Child(observed)


class Proof:
    images = staticmethod(lambda sql: [])
    def __init__(self, ready_tail=709):
        self.ready_tail = ready_tail
        self.events = []
        self.drains = []

    @staticmethod
    def require(value, message):
        if not value:
            raise AssertionError(message)

    def record(self, name, **values):
        self.events.append((name, values))

    def drain_process(self, run, **options):
        self.drains.append(options)
        return None, {'continuation': 'Low', 'ready_tail': self.ready_tail}

    @staticmethod
    def verify_inspection(value, expected, count):
        if count != 5 or value != dict(expected, epoch=7):
            raise AssertionError('inspection differed from the selected old head')
        return value['epoch']


def execute(run, proof=None):
    proof = proof or Proof()
    with (patch.object(base, 'commit', return_value=11),
          patch.object(base, 'line', side_effect=lambda stream: stream.readline()),
          patch('native_ms130_oracle.snapshot', side_effect=[{'expected': 'old'}, {'new': 'after-gap'}]),
          patch('native_ms130_oracle.verify_view') as verify,
          patch.object(lineage.time, 'sleep')):
        result = lineage.exercise(run, base, proof, lineage.CASES[0], FakeSubscription)
    if [call.kwargs['bag'] for call in verify.call_args_list] != [{'expected': 'old'}] * 2:
        raise AssertionError('stale comparison crossed the gap')
    return proof, result


class LineageTests(unittest.TestCase):
    def test_idle_timeout_fails_closed_and_inspects_the_old_head(self):
        run = FakeRun()
        proof, result = execute(run)
        self.assertEqual(run.rejections, [
            'replication slot invalid: idle_timeout (last committed cut 10)'])
        self.assertEqual([name for name, _ in run.processes], ['init'])
        self.assertEqual(proof.drains, [{
            'expected_files': 0, 'expected_continuation': 'Low', 'expected_ready_tail': 896,
            'allow_prior_expiring': True,
        }])
        self.assertEqual(result['old_cursor'], 'cursor-opaque-test-value')
        self.assertEqual(result['identity'], {
            'installation': 'isolated-test-installation', 'source': 'test-source-identity',
            'slot': 'wfslot', 'boundary': (1, 10, 1), 'generation': 1,
        })
        names = [name for name, _ in proof.events]
        self.assertLess(names.index('ms140_lineage_fault_hit'), names.index('ms140_lineage_old_head'))
        self.assertNotIn('cursor-opaque-test-value', repr(proof.events))

    def test_missing_idle_timeout_fault_stops_before_owner_rejection(self):
        run = FakeRun(invalidate=False)
        with self.assertRaisesRegex(AssertionError, 'idle_timeout fault was not observed'):
            execute(run)
        self.assertEqual(run.rejections, [])

    def test_null_feedback_cannot_be_replaced_after_loss(self):
        run = FakeRun()
        original = run.sql
        def sql(statement):
            value = original(statement)
            if 'FROM pg_replication_slots' in statement and run.reason and not run.rejections:
                return json.dumps(dict(json.loads(value), confirmed=None))
            return value
        with patch.object(run, 'sql', side_effect=sql), self.assertRaises(AssertionError):
            execute(run)
        self.assertEqual(len(run.rejections), 1)

    def test_wrong_low_sentinel_result_is_rejected(self):
        run = FakeRun()
        with self.assertRaisesRegex(AssertionError, 'Low/896 sentinel drain did not reach Low/709'):
            execute(run, Proof(ready_tail=708))
        self.assertEqual(run.rejections, [
            'replication slot invalid: idle_timeout (last committed cut 10)'])

    def test_explicit_bootstrap_refuses_reused_installation_or_mismatched_images(self):
        cases = lineage.schedule(FakeSubscription)
        self.assertEqual([name for name, _, _ in cases],
                         ['idle_timeout', 'idle_timeout-new-source', 'wal_removed', 'wal_removed-new-source'])
        run = FakeRun()
        _, prior = execute(run)
        with self.assertRaisesRegex(AssertionError, 'reused installation'):
            lineage.successor(run, base, Proof(), prior, FakeSubscription)
        run.bucket.name = 'other'
        prior['images'] = [{'C': [1, 'West']}]
        with patch.object(base, 'commit', return_value=11), self.assertRaises(AssertionError):
            lineage.successor(run, base, Proof(), prior, FakeSubscription)
        self.assertEqual(len(run.processes), 1)

    def test_successor_requires_a_new_snapshot_and_rejects_the_old_cursor(self):
        run = FakeRun()
        state = run.state()
        state['source'] = 'pg:fixture:new'
        proof = Proof()
        proof.images = lambda sql: state['lineage']['images']
        prior = {'identity': {'generation': 1, 'source': 'pg:fixture:old', 'installation': 'old'},
                 'images': proof.images(None), 'old_cursor': 'old', 'case': 'idle_timeout'}
        following = dict(run.state(), cut=11, sequence=2, sales={'rows': [['North', 2, '3700']]})
        following['lineage']['images'][2] = {'O': [102, 1, 2700]}
        calls = []

        class NewSubscription(FakeSubscription):
            def unit(self, ask, value, snapshot=False):
                calls.append(('unit', snapshot, value['cut']))
                self.token = 'new'

            def pull(self, ask, token):
                calls.append(('pull', token))
                return {'error': 'invalid cursor'} if token == 'old' else {'status': 'current'}

            def mutate(self, ask, action):
                calls.append(action)
                return {'status': 'cancelled'}

        run.snapshot = lambda: state
        run.observe = lambda ask, value: calls.append(('observe', value['cut']))
        run.change = lambda *args: following
        with patch.object(base, 'commit', return_value=11):
            lineage.successor(run, base, proof, prior, NewSubscription)
        self.assertEqual(calls, [('observe', 10), ('unit', True, 10), ('pull', 'old'),
                                 ('pull', 'new'), ('observe', 11), ('unit', False, 11), 'cancel'])
        self.assertEqual(proof.events[-1][0], 'ms140_lineage_rebootstrap')

    def test_checkpoint_lag_requires_reported_wal_loss(self):
        run = FakeRun()
        def sql(statement):
            if statement.startswith('ALTER SYSTEM') or statement.startswith('SELECT pg_logical_emit'):
                run.setting = '0' if 'RESET' in statement else '1MB'
                return ''
            if statement == 'SHOW wal_segment_size':
                return '16MB'
            if statement == 'SHOW max_slot_wal_keep_size':
                return '64MB' if run.setting == '0' else run.setting
            if statement == 'CHECKPOINT':
                run.reason = 'wal_removed'
                return ''
            return FakeRun.sql(run, statement)
        with patch.object(base, 'commit', return_value=11), patch.object(run, 'sql', side_effect=sql):
            self.assertEqual(lineage._invalidate(run, base, run.state(), Proof(), base.equal, 'wal_removed'), (11, 10))

    def test_unknown_case_is_rejected_before_process_start(self):
        run = FakeRun()
        with self.assertRaises(ValueError):
            lineage.exercise(run, base, Proof(), 'missing', FakeSubscription)
        self.assertEqual(run.processes, [])


if __name__ == '__main__':
    unittest.main()
