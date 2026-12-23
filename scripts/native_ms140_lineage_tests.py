"""Offline controls for the MS-140 source-lineage schedule."""
import io
import json
import os
import re
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import native_lifecycle_fixture as lifecycle_fixture
from native_lifecycle_fixture import base
import native_ms140_lineage as lineage
from native_ms130_oracle import raw_bag
from native_ms140_oracle import boundary, sales


class Budget:
    def __init__(self):
        self.total = self.control = self.product = self.cleanup = 0

    def control_request(self, cleanup=False):
        self.total += 1
        self.control += 1
        self.cleanup += int(cleanup)

    def product_request(self):
        self.total += 1
        self.product += 1

    def stats(self):
        return {'total': self.total, 'product': self.product, 'control': self.control,
                'cleanup': self.cleanup, 'refused': 0, 'product_stopped': False,
                'control_stopped': False}


class FakeBucket:
    def __init__(self, name, budget=None, predecessor=None):
        self.name = name
        self.upstream = 'fixture-silo'
        self.attestation = None
        self.request_budget = budget or Budget()
        self.request_budget.control_request()
        self.prior_count = 0 if predecessor is None else predecessor.prior_count + len(predecessor.inventory_snapshot())
        self.prior_bytes = 0 if predecessor is None else predecessor.prior_bytes + sum(predecessor.inventory_snapshot().values())
        self.deadline = None if predecessor is None else predecessor.deadline
        self.inventory_map = {}
        self.peak_count = 0
        self.peak_bytes = 0
        self.stop_observer = None
        self.trace_mutations = False
        self.mutation_events = []
        self.mutation_truncated = False
        self.marker_puts = []
        self.stopped = False

    def set_deadline(self, deadline):
        self.deadline = deadline

    def put(self, key, size=128):
        self.request_budget.product_request()
        self.inventory_map[key] = size
        self.peak_count = max(self.peak_count, len(self.inventory_map))
        self.peak_bytes = max(self.peak_bytes, sum(self.inventory_map.values()))
        if self.trace_mutations:
            self.mutation_events.append({'method': 'PUT', 'keys': [key], 'status': 200,
                                         'delivery': 'delivered', 'after': {key: size}})

    def inventory(self):
        self.request_budget.control_request()
        return dict(self.inventory_map)

    def inventory_snapshot(self):
        return dict(self.inventory_map)

    def stats(self, allow_error=False):
        return {'peak_count': self.peak_count, 'peak_bytes': self.peak_bytes,
                'request_budget': self.request_budget.stats()}

    def stop(self):
        if self.stopped:
            return
        self.stopped = True
        if self.stop_observer is not None:
            self.stop_observer(self.inventory_snapshot(), self.stats())


class FakeStore:
    def __init__(self, port, attestation=None):
        if port != 'fixture-silo' or attestation is not None:
            raise AssertionError('successor changed the isolated Silo')

    @contextmanager
    def bucket(self, request_limit=8192, cleanup_reserve=32, *, predecessor=None):
        if predecessor is None:
            raise AssertionError('same-source rebuild needs a predecessor')
        predecessor.stop()
        successor = FakeBucket('successor-installation', predecessor.request_budget, predecessor)
        try:
            yield successor
        finally:
            successor.stop()


class Child:
    def __init__(self, value):
        self.stdout = io.StringIO(json.dumps(value) + '\n')

    @staticmethod
    def wait(timeout):
        if timeout != 20:
            raise AssertionError('unexpected inspect deadline')
        return 0


class Client:
    def __init__(self):
        self.boundary = None
        self.cursor = None
        self.pending = None


class FakeSubscription:
    def __init__(self, principal, credential, record):
        self.principal = principal
        self.credential = credential
        self.record = record
        self.generation = 0
        self.token = None
        self.client = Client()

    def register(self, ask):
        value = ask('app register')
        if value.get('status') != 'registered':
            raise AssertionError('registration did not complete')
        self.generation = value['generation']
        self.token = value['token']

    def unit(self, ask, state, snapshot=False):
        if ask('app pull') != {'status': 'frame'}:
            raise AssertionError('delivery frame was not available')
        self.client.boundary = boundary(state)
        self.client.cursor = f"cursor-{self.principal}-{state['sequence']}-{state['cut']}"
        self.client.pending = None
        self.token = self.client.cursor
        self.record('ms140_applied', slot=self.principal, boundary=self.client.boundary,
                    duplicate=False, rows=[])
        self.record('ms140_unit_bytes', slot=self.principal, boundary=self.client.boundary,
                    encoded_json_bytes=128, duplicate=False, snapshot=snapshot)

    def ack(self, ask):
        if ask('app ack') != {'status': 'acked'}:
            raise AssertionError('acknowledgement failed')

    def pull(self, ask, token):
        return {'error': 'invalid cursor'} if token != self.token else {'status': 'current'}


class FakeRun:
    count = 5
    slot = 'wfslot'

    def __init__(self, *, invalidate=True, bucket_name='predecessor-installation', system='111'):
        self.temp = tempfile.TemporaryDirectory()
        self.key_path = Path(self.temp.name) / 'key'
        fd = os.open(self.key_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, 'wb') as key:
            key.write(b'k' * 32)
        info = self.key_path.lstat()
        self.ms140_key = self.key_path
        self.ms140_key_identity = info.st_dev, info.st_ino
        self.ms140_additional_key_files = []
        self.sql_calls = []
        self.slot_active = False
        self.ms140_credentials = ['credential0', 'credential1', 'credential2']
        self.ms140_target = 'sales'
        self.ms140_direct = False
        self.bucket = FakeBucket(bucket_name)
        self.deadline = 9999999999.0
        self.bucket.set_deadline(self.deadline)
        self.previous = self.bucket.stats()
        self.expected_failed_deletes = 0
        self.workers = 0
        self.last_drain_reconciled = False
        self.processes = []
        self.rejections = []
        self.drain_calls = 0
        self.db_cut = 10
        self.db_images = [{'C': [1, 'North']}, {'O': [101, 1, 1000]}, {'O': [102, 1, 2000]}]
        self.system = system
        self.confirmed = 10
        self.insert = 20
        self.slot_reason = None
        self.slot_exists = True
        self.setting = '0'
        self.invalidate = invalidate
        self.reason = None
        self.request = None
        self.app_state = self._state(10, 1)
        self.pin_cut = None
        self.acknowledged = None

    def _state(self, cut, sequence, source=None):
        source = source or (f'ms110:1:{self.system}:1:postgres:2:wfpub:3:4:wfslot:{cut}')
        state = {'cut': cut, 'source': source, 'sequence': sequence,
                 'lineage': {'images': json.loads(json.dumps(self.db_images)),
                             'receipt': [cut, sequence, []], 'mapping': 1, 'gap': None},
                 'sales': {'rows': []}}
        regions = {row['C'][0]: row['C'][1] for row in self.db_images if 'C' in row}
        totals = {}
        for row in self.db_images:
            if 'O' not in row:
                continue
            _, cid, amount = row['O']
            if cid in regions:
                count, cents = totals.get(regions[cid], (0, 0))
                totals[regions[cid]] = count + 1, cents + amount
        state['sales']['rows'] = [[region, count, str(cents)]
                                  for region, (count, cents) in sorted(totals.items())]
        return state

    def state(self):
        return self._state(self.db_cut, 1)

    def snapshot(self):
        if not self.slot_exists:
            self.slot_exists = True
            self.slot_reason = None
            self.confirmed = self.db_cut
        return self._state(self.db_cut, 1)

    def observe(self, ask, state):
        self.app_state = state
        self.confirmed = state['cut']
        self.bucket.put(f"ms140-v2/{self.bucket.name}/wal/{state['sequence']}-{state['cut']}.wal")

    def change(self, prior, dml, keys):
        cut = base.commit(self.sql, dml)
        return self._state(cut, prior['sequence'] + 1, prior['source'])

    def slot_status(self):
        return {'confirmed': self.confirmed, 'active': False}

    def process(self, name, **options):
        @contextmanager
        def context():
            self.processes.append((name, options))

            def ask(command=None):
                if command is None:
                    cut = self.db_cut if name == 'init' else self.app_state['cut']
                    return {'ready': cut}
                if command.startswith('build '):
                    return {'status': 'pending'}
                if command == 'verify 1':
                    return {'status': 'verified'}
                if command.startswith('activate '):
                    return {'status': 'active'}
                if command == 'view':
                    return {'view': 'active'}
                if command == 'grant 0 1 1':
                    return {'status': 'granted', 'revision': 1}
                if command == 'app register':
                    return {'status': 'registered', 'generation': 1, 'token': 'registration-token',
                            'binding': 'binding'}
                if command == 'app pull':
                    return {'status': 'frame'}
                if command == 'app ack':
                    self.acknowledged = boundary(self.app_state)
                    return {'status': 'acked'}
                if command == 'protect 1':
                    self.pin_cut = self.app_state['cut']
                    return {'status': 'protected', 'id': 1, 'cut': self.pin_cut,
                            'rows': [[*row] for row, weight in sorted(sales(self.app_state).items())
                                     for _ in range(weight)]}
                if command == 'protected 1':
                    return {'status': 'protected', 'id': 1, 'cut': self.pin_cut,
                            'rows': [[*row] for row, weight in sorted(sales(self.app_state).items())
                                     for _ in range(weight)]}
                raise AssertionError(f'unexpected command: {command}')

            try:
                yield ask, None
            finally:
                self.drain()
        return context()

    def sql(self, statement):
        self.sql_calls.append(statement)
        if "FROM pg_replication_slots WHERE slot_name='wfslot'" in statement:
            value = {'name': 'wfslot', 'database': 'postgres', 'plugin': 'pgoutput',
                     'slot_type': 'logical', 'temporary': False, 'two_phase': False,
                     'failover': False, 'synced': False, 'active': self.slot_active,
                     'active_pid': 100 if self.slot_active else None,
                     'inactive': not self.slot_active, 'since': 'inactive-time',
                     'reason': self.slot_reason,
                     'status': 'lost' if self.slot_reason == 'wal_removed' else 'reserved',
                     'confirmed': self.confirmed, 'insert': self.insert}
            return json.dumps(value)
        if statement == "SELECT system_identifier::text || ':' || timeline_id::text FROM pg_control_system(),pg_control_checkpoint()":
            return f'{self.system}:1'
        if statement == 'SELECT slot_name FROM pg_replication_slots ORDER BY slot_name':
            return 'wfslot' if self.slot_exists else ''
        if statement == 'SELECT current_database()':
            return 'postgres'
        if statement == 'SELECT pg_reload_conf()':
            return 't'
        if statement.startswith('ALTER SYSTEM SET '):
            self.setting = '1s' if 'idle_replication_slot_timeout' in statement else '1MB'
            return ''
        if statement.startswith('ALTER SYSTEM RESET '):
            self.setting = '0' if 'idle_replication_slot_timeout' in statement else '64MB'
            return ''
        if statement == 'SHOW idle_replication_slot_timeout':
            return self.setting
        if statement == 'SHOW max_slot_wal_keep_size':
            return self.setting
        if statement == 'SHOW wal_segment_size':
            return '16MB'
        if statement == 'CHECKPOINT':
            self.insert += 1
            if self.invalidate and self.setting in ('1s', '1MB'):
                self.slot_reason = 'idle_timeout' if self.setting == '1s' else 'wal_removed'
            return ''
        if statement.startswith('SELECT pg_logical_emit_message'):
            self.insert += 1
            return ''
        if statement == "SELECT pg_drop_replication_slot('wfslot')":
            self.slot_exists = False
            return ''
        raise AssertionError(f'unexpected SQL: {statement}')

    def reject(self, reason):
        if self.slot_reason is None or 'last committed cut' not in reason:
            raise AssertionError('owner did not reject at the invalidated source cut')
        self.rejections.append(reason)

    def drain(self):
        self.drain_calls += 1
        self.last_drain_reconciled = True
        self.bucket.request_budget.control_request()

    @contextmanager
    def worker(self, mode):
        if mode != 'inspect-stale':
            raise AssertionError('unexpected worker mode')
        protection_cuts = ([self.pin_cut, self.app_state['cut']]
                           if self.bucket.name == 'predecessor-installation'
                           and self.acknowledged is not None
                           and self.acknowledged[1] != self.app_state['cut']
                           else [self.app_state['cut']])
        protection = {'pin_cut': self.pin_cut, 'cuts': protection_cuts,
                      'acknowledged': [None if self.acknowledged is None else self.acknowledged[1],
                                       None, None]}
        observed = dict(self.app_state, epoch=7,
                        lifecycle={'status': 'active', 'protection': protection},
                        view={'view': 'active'})
        yield Child(observed)


class Proof:
    def __init__(self, run, ready_tail=709):
        self.run = run
        self.ready_tail = ready_tail
        self.events = []
        self.drains = []
        self.images = lambda sql: json.loads(json.dumps(run.db_images))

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
            raise AssertionError('inspection differed from the selected head')
        return value['epoch']


def _sql_bag(run):
    customers = [[row['C'][0], row['C'][1]] for row in run.db_images if 'C' in row]
    orders = [row['O'] for row in run.db_images if 'O' in row]
    return raw_bag(1, customers, orders)


def _commit(run, _sql, dml):
    run.db_cut += 1
    match = re.search(r'amount=(\d+)', dml)
    if match:
        amount = int(match.group(1)) * 100
        for row in run.db_images:
            if row.get('O', [None])[0] == 102:
                row['O'][2] = amount
    return run.db_cut


def execute(run, proof=None, case='idle_timeout', store=FakeStore):
    proof = proof or Proof(run)
    with (patch.object(base, 'commit', side_effect=lambda sql, dml: _commit(run, sql, dml)),
          patch.object(lineage, 'snapshot', side_effect=lambda sql, query: _sql_bag(run)),
          patch.object(lineage, 'verify_view') as verify,
          patch.object(lineage, 'Store', store),
          patch.object(lineage.time, 'sleep')):
        result = lineage.exercise(run, base, proof, case, FakeSubscription)
    if not verify.call_args_list or any(call.kwargs['query'] != 1 for call in verify.call_args_list):
        raise AssertionError('online SQL view used the wrong oracle')
    return proof, result


class LineageTests(unittest.TestCase):
    def test_idle_timeout_keeps_pending_old_head_then_rebootstraps_same_postgres(self):
        run = FakeRun()
        self.addCleanup(run.temp.cleanup)
        proof, result = execute(run)
        self.assertEqual([name for name, _ in run.processes], ['init', 'init'])
        self.assertEqual(run.rejections, [
            'replication slot invalid: idle_timeout (last committed cut 11)'])
        self.assertEqual(proof.drains, [{
            'expected_files': 0, 'expected_continuation': 'Low', 'expected_ready_tail': 896,
            'allow_prior_expiring': True,
        }])
        self.assertEqual(result['identity']['boundary'], (2, 11, 2))
        self.assertEqual(result['identity']['source'].split(':')[2], '111')
        self.assertEqual(result['old_cursor'] not in repr(proof.events), True)
        names = [name for name, _ in proof.events]
        expected = ['ms140_lineage_pending_envelope', 'ms140_lineage_before_loss',
                    'ms140_lineage_fault_hit', 'ms140_lineage_old_head',
                    'ms140_lineage_fixture_slot_disposed', 'ms140_lineage_rebootstrap']
        positions = [names.index(name) for name in expected]
        self.assertEqual(positions, sorted(positions))
        self.assertEqual(names.count('ms140_applied'), 4)
        self.assertEqual(result['system_identity'], '111:1')
        self.assertEqual(run.db_cut, 13)  # A, the gap commit, then the successor tail.
        self.assertEqual(run.slot_exists, True)  # The fresh install recreated wfslot.
        successor_key = Path(run.temp.name) / 'key-successor'
        self.assertTrue(successor_key.is_file())  # Fixture teardown still owns this key.
        self.assertIn((successor_key, (successor_key.stat().st_dev, successor_key.stat().st_ino)),
                      run.ms140_additional_key_files)
        self.assertTrue(run.ms140_successor_closed)
        close = next(values for name, values in proof.events
                     if name == 'ms140_store_close' and values.get('installation') == 'successor')
        self.assertIn('request_budget', close)
        self.assertEqual(close['mutation_cursor']['start'], 0)
        self.assertGreaterEqual(close['mutation_cursor']['end'], close['mutation_cursor']['start'])
        old = next(values for name, values in proof.events if name == 'ms140_lineage_old_head')
        self.assertEqual(old['protection'], {'pin_cut': 10, 'cuts': [10, 11],
                                             'acknowledged': [10, None, None]})
        new = next(values for name, values in proof.events
                   if name == 'ms140_lineage_rebootstrap' and values['mode'] == 'same-postgres-new-store')
        self.assertTrue(new['same_postgres_system'] and new['gap_commit_in_seed'])
        self.assertEqual(new['gap_commit'], 12)
        self.assertEqual(new['following'], (2, 13, 2))
        self.assertLessEqual(new['inspect_elapsed_ns'], 20_000_000_000)
        self.assertTrue(new['old_cursor_refused'] and new['old_key_survived'])
        self.assertEqual(new['protection'], {'pin_cut': 12, 'cuts': [13],
                                             'acknowledged': [13, None, None]})


    def test_wal_removed_reboots_same_postgres_after_fixture_slot_disposal(self):
        run = FakeRun()
        self.addCleanup(run.temp.cleanup)
        proof, result = execute(run, case='wal_removed')
        self.assertEqual(run.rejections, [
            'replication slot invalid: wal_removed (last committed cut 11)'])
        disposed = next(values for name, values in proof.events
                        if name == 'ms140_lineage_fixture_slot_disposed')
        self.assertEqual(disposed['reason'], 'wal_removed')
        self.assertEqual(disposed['system_identity'], '111:1')
        rebuilt = next(values for name, values in proof.events
                       if name == 'ms140_lineage_rebootstrap'
                       and values['mode'] == 'same-postgres-new-store')
        self.assertEqual(rebuilt['system_identity'], '111:1')
        self.assertTrue(rebuilt['gap_commit_in_seed'] and rebuilt['old_cursor_refused'])
        self.assertEqual(result['identity']['source'].split(':')[2], '111')

    def test_nonempty_remote_successor_is_rejected_before_launch(self):
        original = FakeBucket.inventory

        def inventory(bucket):
            observed = original(bucket)
            if bucket.name == 'successor-installation':
                observed['unexpected'] = 1
            return observed

        run = FakeRun()
        self.addCleanup(run.temp.cleanup)
        proof = Proof(run)
        with patch.object(FakeBucket, 'inventory', inventory), self.assertRaises(AssertionError):
            execute(run, proof)
        opening = next(values for name, values in proof.events if name == 'ms140_store_open'
                       and values.get('installation') == 'successor')
        self.assertEqual(opening['inventory'], {'unexpected': 1})
        self.assertEqual([name for name, _ in run.processes], ['init'])

    def test_failed_successor_close_keeps_identity_and_pending_mutations(self):
        class FailCloseBucket(FakeBucket):
            def stop(self):
                if self.name == 'successor-installation':
                    raise OSError('successor close LIST failed')
                super().stop()

        class FailCloseStore(FakeStore):
            @contextmanager
            def bucket(self, request_limit=8192, cleanup_reserve=32, *, predecessor=None):
                if predecessor is None:
                    raise AssertionError('same-source rebuild needs a predecessor')
                predecessor.stop()
                successor = FailCloseBucket('successor-installation', predecessor.request_budget,
                                            predecessor)
                try:
                    yield successor
                finally:
                    successor.stop()

        run = FakeRun()
        self.addCleanup(run.temp.cleanup)
        predecessor = run.bucket
        proof = Proof(run)
        with self.assertRaisesRegex(OSError, 'successor close LIST failed'):
            execute(run, proof, store=FailCloseStore)
        successor = run.ms140_successor_bucket
        self.assertIs(run.bucket, predecessor)
        self.assertEqual(successor.name, 'successor-installation')
        self.assertFalse(run.ms140_successor_closed)
        self.assertTrue(successor.mutation_events)
        opens = [values for name, values in proof.events
                 if name == 'ms140_store_open' and values['installation'] == 'successor']
        self.assertEqual(opens[0]['store'], successor.name)
        with patch.object(lifecycle_fixture.replacement, 'record') as record:
            lifecycle_fixture.record_pending_ms140(run)
        pending = [(call.kwargs['installation'], call.kwargs['store'], call.kwargs)
                   for call in record.call_args_list if call.args[0] == 'ms140_pending_mutations']
        self.assertEqual([item[0] for item in pending], ['predecessor', 'successor'])
        successor_pending = pending[1][2]
        self.assertEqual(successor_pending['mutations'], successor.mutation_events)
        self.assertEqual(successor_pending['stats']['peak_count'], successor.peak_count)

    def test_missing_idle_timeout_fault_stops_before_owner_rejection(self):
        run = FakeRun(invalidate=False)
        self.addCleanup(run.temp.cleanup)
        with self.assertRaisesRegex(AssertionError, 'idle_timeout fault was not observed'):
            execute(run)
        self.assertEqual(run.rejections, [])

    def test_null_feedback_cannot_be_replaced_after_loss(self):
        run = FakeRun()
        self.addCleanup(run.temp.cleanup)
        proof = Proof(run)
        original = run.sql

        def sql(statement):
            value = original(statement)
            if statement == 'CHECKPOINT' and run.slot_reason:
                run.confirmed = None
                return value
            if "FROM pg_replication_slots WHERE slot_name='wfslot'" in statement:
                details = json.loads(value)
                if run.rejections and run.confirmed is None:
                    details['confirmed'] = run.app_state['cut']
                return json.dumps(details)
            return value

        with (patch.object(run, 'sql', side_effect=sql),
              self.assertRaisesRegex(AssertionError, 'got .* expected')):
            execute(run, proof)
        self.assertEqual(len(run.rejections), 1)

    def test_wrong_low_sentinel_result_is_rejected(self):
        run = FakeRun()
        self.addCleanup(run.temp.cleanup)
        with self.assertRaisesRegex(AssertionError, 'Low/896 sentinel drain did not reach Low/709'):
            execute(run, Proof(run, ready_tail=708))
        self.assertEqual(run.rejections, [
            'replication slot invalid: idle_timeout (last committed cut 11)'])

    def test_slot_disposal_refuses_active_slot_without_dropping_it(self):
        run = FakeRun()
        self.addCleanup(run.temp.cleanup)
        run.last_drain_reconciled = True
        run.slot_reason = 'idle_timeout'
        run.slot_active = True
        proof = Proof(run)
        with self.assertRaises(AssertionError):
            lineage._dispose_fixture_slot(run, base, proof, 'idle_timeout', 10, '111:1')
        self.assertTrue(run.slot_exists)
        self.assertNotIn("SELECT pg_drop_replication_slot('wfslot')", run.sql_calls)

    def test_foreign_successor_rebuilds_sql_and_rejects_the_old_cursor(self):
        run = FakeRun(bucket_name='foreign-successor', system='222')
        self.addCleanup(run.temp.cleanup)
        _commit(run, None, lineage.DISCONTINUITY)
        prior_images = [dict(row) for row in run.db_images]
        prior = {'identity': {'generation': 1,
                              'source': 'ms110:1:111:1:postgres:2:wfpub:3:4:wfslot:9',
                              'installation': 'old'},
                 'images': prior_images, 'old_cursor': 'old-cursor', 'case': 'idle_timeout'}
        proof = Proof(run)
        with (patch.object(base, 'commit', side_effect=lambda sql, dml: _commit(run, sql, dml)),
              patch.object(lineage, 'snapshot', side_effect=lambda sql, query: _sql_bag(run)),
              patch.object(lineage, 'verify_view') as verify):
            lineage.successor(run, base, proof, prior, FakeSubscription)
        self.assertEqual([call.kwargs['query'] for call in verify.call_args_list], [1, 1, 1])
        event = proof.events[-1]
        self.assertEqual(event[0], 'ms140_lineage_rebootstrap')
        self.assertNotIn('gap_commit_in_seed', event[1])
        self.assertEqual(event[1]['mode'], 'foreign-postgres')
        self.assertLessEqual(event[1]['inspect_elapsed_ns'], 20_000_000_000)
        self.assertEqual(event[1]['protection'], {'pin_cut': 12, 'cuts': [13],
                                                  'acknowledged': [13, None, None]})
        self.assertEqual(sum(name == 'ms140_applied' for name, _ in proof.events), 2)

    def test_successor_refuses_reused_installation_and_mismatched_images(self):
        run = FakeRun()
        self.addCleanup(run.temp.cleanup)
        prior = {'identity': {'installation': run.bucket.name}, 'images': [],
                 'old_cursor': 'old-cursor', 'case': 'idle_timeout'}
        proof = Proof(run)
        with self.assertRaisesRegex(AssertionError, 'reused installation'):
            lineage.successor(run, base, proof, prior, FakeSubscription)
        run.bucket.name = 'different-installation'
        with patch.object(base, 'commit', return_value=11), \
                self.assertRaises(AssertionError):
            lineage.successor(run, base, proof, prior, FakeSubscription)
        self.assertEqual(run.processes, [])

    def test_unknown_case_is_rejected_before_process_start(self):
        run = FakeRun()
        self.addCleanup(run.temp.cleanup)
        with self.assertRaises(ValueError):
            lineage.exercise(run, base, Proof(run), 'missing', FakeSubscription)
        self.assertEqual(run.processes, [])


if __name__ == '__main__':
    unittest.main()
