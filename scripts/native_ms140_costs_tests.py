"""Offline schedules, W5 windows, and repeated slot generation checks."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import native_ms140_costs as costs
from native_lifecycle_fixture import base
from native_ms140_driver_tests import FakeRun as EarlierRun


class FakeRun(EarlierRun):
    def __init__(self):
        super().__init__()
        self.held = {}
        self.bucket.name = 'fake'
        self.samples = 0
        self.bucket.mutation_truncated = False
        self.bucket.mutation_events = []

    def sql(self, statement):
        if statement == 'SHOW track_commit_timestamp': return 'off'
        return super().sql(statement)

    def check_budget(self, *args):
        pass

    def ask(self, command=None):
        if command == 'references':
            self.samples += 1
            return {'head': {'l0': [{'id': 'prior', 'sst': {'id': 'prior'}}] if self.samples == 1 else [],
                             'compacted': [] if self.samples == 1 else [{'id': 1}],
                             'replay_after_wal_id': 10}, 'gc': {},
                    'inventory': {'verified_suffix_files': 0}}
        if command == 'stats': return {key: 0 for key in costs.DELIVERY_STATS}
        if command and command.startswith('protect '):
            number = int(command.split()[1])
            rows = [list(row) for row in sorted(costs.sales(self.state()))]
            self.held[number] = {'status': 'protected', 'id': number, 'cut': self.cut, 'rows': rows}
            return self.held[number]
        if command and command.startswith('protected '):
            return self.held[int(command.split()[1])]
        if command and command.startswith('release '):
            number = int(command.split()[1]); del self.held[number]
            return {'status': 'released', 'id': number}
        return super().ask(command)


class ReuseRun(FakeRun):
    def ask(self, command=None):
        if not command or not command.startswith('app '):
            return super().ask(command)
        parts = command.split()
        principal, generation, request = int(parts[1]), int(parts[3]), int(parts[4])
        operation = parts[5]
        if parts[2] != self.ms140_credentials[principal] or self.grants.get(principal) != 1:
            return {'error': 'denied'}
        sub = self.subs.get(principal, {'generation': 0, 'request': 0})
        if operation == 'register':
            assert generation == sub['generation'] and request == sub['request'] + 1
            sub = {'generation': generation + 1, 'request': request, 'acked': None}
            self.subs[principal] = sub
            return {'status': 'registered', 'generation': sub['generation'],
                    'token': self.issue(principal, len(self.history) - 1, 0, True), 'binding': 'binding'}
        if generation != sub['generation']:
            return {'error': 'denied'}
        if operation in ('cancel', 'renew'):
            assert request == sub['request'] + 1
            sub['request'] = request
            return {'status': 'cancelled' if operation == 'cancel' else 'renewed'}
        info = self.tokens.get(parts[6])
        if info is None or info[0] != principal or info[4] != generation:
            return {'error': 'denied'}
        _, position, offset, snapshot, _ = info
        if operation == 'ack':
            assert offset == 3 and request == sub['request'] + 1
            sub['acked'], sub['request'] = position, request
            return {'status': 'acked'}
        if sub['acked'] is not None and len(self.history) - 1 - sub['acked'] > 3:
            return {'error': 'RS_CURSOR_EXPIRED', 'sqlstate': '55000', 'last': 1,
                    'earliest': 2, 'resnapshot': True}
        if offset == 3:
            position, offset, snapshot = position + 1, 0, False
        state = self.history[position]
        current = costs.sales(state)
        old = {} if snapshot else costs.sales(self.history[position - 1])
        rows = [list(key) + [current.get(key, 0) - old.get(key, 0)]
                for key in sorted(current.keys() | old.keys()) if current.get(key, 0) != old.get(key, 0)]
        return {'kind': ('begin', 'rows', 'end')[offset], 'snapshot': snapshot,
                'sequence': state['sequence'], 'cut': state['cut'],
                'xid': state['lineage']['receipt'][1], 'ordinal': offset,
                'rows': rows if offset == 1 else [],
                'token': self.issue(principal, position, offset + 1, snapshot),
                'binding': 'binding', 'member': 'sales' if offset == 1 else None, 'last': offset == 1}

    def issue(self, principal, position, offset, snapshot):
        token = super().issue(principal, position, offset, snapshot)
        self.tokens[token] += (self.subs[principal]['generation'],)
        return token


class FakeSubscription:
    def __init__(self, principal, credential, record):
        self.principal, self.record, self.generation, self.request = principal, record, 0, 0
        self.token = None

    def register(self, ask):
        self.generation += 1
        self.request += 1
        self.token = 'token'

    def unit(self, ask, state, snapshot=False):
        self.record('fake_unit', slot=self.principal, boundary=costs.sales(state), snapshot=snapshot)

    def ack(self, ask):
        self.request += 1

    def pull(self, ask, token):
        return {'error': 'RS_CURSOR_EXPIRED', 'sqlstate': '55000', 'last': 1,
                    'earliest': 2, 'resnapshot': True}

    def mutate(self, ask, operation):
        return {'status': 'renewed' if operation == 'renew' else 'cancelled'}


def fake_proof(record, require, **kwargs):
    return SimpleNamespace(record=record, require=require, check_id_highwater_sample=lambda refs: {},
                           reference_keys=lambda run, refs: set(), gc_cutoff_ms=lambda gc, now: None,
                           ulid_timestamp_ms=lambda key: 0, **kwargs)


class MetadataTests(unittest.TestCase):
    def test_recovery_reserves_every_post_drain_write(self):
        with self.assertRaises(ValueError):
            costs.recovery_budget(1)
        with self.assertRaises(ValueError):
            costs.recovery_budget(2)
        self.assertEqual(costs.recovery_budget(3), 11)

    def test_only_exact_floor_suffix_and_current_revision(self):
        refs = FakeRun().ask('references')
        refs['highwaters'] = {'compactions_revision': 7}
        refs['inventory']['verified_suffix_files'] = 1
        self.assertEqual(costs.active_metadata(FakeRun(), refs),
                         {'ms140-v2/fake/' + key for key in (
                             'gc/manifest.boundary', 'gc/compactions.boundary',
                             'compactions/00000000000000000007.compactions',
                             'wal/00000000000000000010.sst', 'wal/00000000000000000011.sst')})


class CostsTests(unittest.TestCase):
    def setUp(self):
        active = patch.object(costs, 'active_metadata', return_value=set())
        active.start()
        self.addCleanup(active.stop)

    def test_watermark_requires_one_exact_observed_sst_and_completed_merge(self):
        def require(ok, message):
            if not ok: raise AssertionError(message)
        proof = fake_proof(lambda *args, **kw: None, require)
        proof.gc_cutoff_ms = lambda gc, now: 7
        proof.ulid_timestamp_ms = lambda key: 7
        key = 'ms140-v2/fake/compacted/current.sst'
        run = FakeRun()
        run.bucket.mutation_events = [dict(method='PUT', outcome='response', delivery='delivered',
                                           status=200, keys=[key], after={key: 99})]
        def read(listing, marker='current', low=8):
            commands = []
            def ask(cmd):
                commands.append(cmd)
                if cmd == 'references':
                    return dict(head=dict(l0=[], compacted=[{}]),
                                gc=dict(newest_l0_ms=7, l0_ids=[], compaction_low_watermark_ms=low))
                if cmd == 'stats': return dict(last_compacted=marker)
                if cmd == 'maintain': return {}
                return run.ask(cmd)
            result = costs.read_at_drain(run, ask, proof, 3, listing, 1, run.state())
            self.assertEqual(commands[-4:], ['protect 1', 'protected 1', 'release 1', 'maintain'])
            return result
        self.assertEqual(read({key: 99}), {key})
        for args in (({key: 99}, 'other'), ({key: 99}, None), ({key: 99}, 'current', 7),
                     ({key: 99, key+'x': 99},), ({key: 100},)):
            with self.assertRaisesRegex(AssertionError, 'watermark'):
                read(*args)

    def test_checkpoint_delay_keeps_original_collection_budget(self):
        run = FakeRun()
        run.bucket.inventory = lambda: {}
        proof = fake_proof(lambda *a, **k: None, self.assertTrue)
        times = []
        with patch.object(costs.time, 'sleep') as sleep:
            costs.settle_storage(run, lambda cmd: {'wal': 0}, proof, 1, {'a/wal/old': 1},
                                 midpoint=lambda listing: times.append(sleep.call_count))
            self.assertEqual(times, [6])
            self.assertEqual([c.args for c in sleep.call_args_list], [(0.5,)] * 9)

    def test_early_gc_needs_confirmed_window_deletion_and_survivor_loss(self):
        prior, *keys = [f'p/wal/{i:020}.sst' for i in range(6, 11)]
        def event(method, keys, size):
            return dict(method=method, status=200, outcome='response', delivery='delivered',
                        keys=keys, before=dict.fromkeys(keys, None if size else 77),
                        after=dict.fromkeys(keys, size), request_bytes=size or 0)
        puts = [event('PUT', [key], 77) for key in keys]
        removes = event('MULTI_DELETE', [prior, *keys[:-1]], None)
        def require(condition, message):
            if not condition: raise AssertionError(message)
        proof = fake_proof(record=lambda *args, **kwargs: None, require=require)
        def check(events, remaining, truncated=False):
            run = FakeRun()
            run.bucket.mutation_events = events
            run.bucket.mutation_truncated = truncated
            last = dict.fromkeys(remaining, 77)
            run.bucket.inventory = lambda: last
            with patch.object(costs, 'read_at_drain', return_value=set()), patch.object(costs.time, 'sleep') as sleep:
                costs.settle(run, lambda cmd: {'wal': len(last)}, proof, 2, ({prior: 77}, 0, 2, None))
                self.assertEqual(sleep.call_count, 9)
        check(puts + [removes], keys[-1:])
        for events, remaining, truncated in (
                (puts + [removes], keys, False),
                (puts + [removes], [prior, keys[-1]], False),
                (puts, keys[-1:], False),
                (puts + [removes], keys[-1:], True),
                (puts[:-1] + [event('PUT', keys[-1:], 0), removes], [], False),
                (puts + [dict(removes, delivery='failed')], keys[-1:], False)):
            with self.assertRaises(AssertionError):
                check(events, remaining, truncated)

    def test_schedule_has_three_interleaved_repetitions(self):
        schedule = costs.schedule()
        self.assertEqual(len(schedule), 24)
        self.assertEqual(set(schedule), {(arm, i) for arm in costs.ARMS for i in range(3)})
        self.assertNotEqual(schedule[:8], schedule[8:16])

    def test_repeated_registration_preserves_generation_and_request(self):
        commands = []
        def ask(command):
            commands.append(command)
            return {'status': 'registered', 'generation': len(commands), 'token': 'token', 'binding': 'binding'}
        client = costs.Subscription(0, 'secret', lambda *a, **kw: None)
        client.register(ask)
        client.register(ask)
        self.assertEqual(commands, ['app 0 secret 0 1 register', 'app 0 secret 1 2 register'])
        self.assertEqual(client.generation, 2)

    def test_all_arms_run_three_windows_without_bursts(self):
        for arm in costs.ARMS:
            with self.subTest(arm=arm):
                run = FakeRun()
                events = []
                now = [1_000_000_000]
                def sleep(seconds):
                    now[0] += round(seconds * 1_000_000_000)
                def require(condition, message):
                    if not condition: raise AssertionError(message)
                proof = fake_proof(record=lambda name, **values: events.append((name, values)),
                                   require=require, verify_inspection=lambda *args: None,
                                   drain_process=lambda *args, **kw: None)
                def settle(run, ask, proof, cycle, before):
                    return {}, {'objects': 0, 'bytes': 0}
                with (patch.object(costs, 'Subscription', FakeSubscription),
                      patch.object(costs, 'settle', settle),
                      patch.object(costs.time, 'monotonic_ns', side_effect=lambda: now[0]),
                      patch.object(costs.time, 'sleep', side_effect=sleep)):
                    costs.exercise(run, base, proof, arm)
                transactions = [v for name, v in events if name == 'ms140_economics_transaction']
                self.assertEqual(len(transactions), 12)
                self.assertTrue(all(b['offered_ns'] - a['offered_ns'] >= 1_000_000_000
                                    for a, b in zip(transactions, transactions[1:])))
                self.assertEqual(len([1 for name, _ in events if name == 'ms140_economics_window']), 3)
                debts = [v for name, v in events if name == 'ms140_economics_debt']
                self.assertEqual([d['object_delta'] for d in debts], [None, 0, 0])
                measures = [v for name, v in events if name == 'ms140_economics_measure']
                self.assertTrue(all('monotonic_ns' in v and 'process_roles' in v for v in measures))
                self.assertEqual(len([1 for name, _ in events if name == 'ms140_economics_delivery_state']), 16)
                self.assertEqual(len([1 for name, _ in events if name == 'ms140_economics_resnapshot']),
                                 3 if arm == 'expiry' else 0)
                self.assertEqual(len([1 for name, _ in events if name == 'ms140_economics_recovery']),
                                 1 if arm == 'recovery' else 0)
                if arm == 'recovery':
                    self.assertEqual([v['window'] for v in measures if v['phase'] == 'recovery_start'], [3])
                self.assertFalse(run.held)

    def test_expiry_replays_with_real_subscription_helper(self):
        run = ReuseRun()
        now = [1_000_000_000]
        def require(condition, message):
            if not condition: raise AssertionError(message)
        proof = fake_proof(record=lambda *args, **kw: None, require=require)
        def sleep(seconds):
            now[0] += round(seconds * 1_000_000_000)
        with (patch.object(costs, 'settle', return_value=({}, {'objects': 0, 'bytes': 0})),
              patch.object(costs.time, 'monotonic_ns', side_effect=lambda: now[0]),
              patch.object(costs.time, 'sleep', side_effect=sleep)):
            costs.exercise(run, base, proof, 'expiry')
        self.assertEqual(run.subs[0]['generation'], 4)
        self.assertEqual(run.subs[0]['request'], 9)

    def test_commit_timestamps_are_used(self):
        run = FakeRun()
        sql = run.sql
        def timestamp_sql(statement):
            if statement == 'SHOW track_commit_timestamp': return 'on'
            if 'pg_xact_commit_timestamp' in statement: return '1000000000'
            return sql(statement)
        run.sql = timestamp_sql
        events, now = [], [1_000_000_000]
        def sleep(seconds): now[0] += round(seconds * 1_000_000_000)
        def require(condition, message):
            if not condition: raise AssertionError(message)
        proof = fake_proof(record=lambda name, **values: events.append((name, values)), require=require)
        with (patch.object(costs, 'settle', return_value=({}, {})),
              patch.object(costs.time, 'monotonic_ns', side_effect=lambda: now[0]),
              patch.object(costs.time, 'time_ns', return_value=2_000_000_000),
              patch.object(costs.time, 'sleep', side_effect=sleep)):
            costs.exercise(run, base, proof, 'zero')
        transactions = [v for name, v in events if name == 'ms140_economics_transaction']
        self.assertEqual(len(transactions), 12)
        self.assertTrue(all(v['commit_to_read_ns'] == 1_000_000_000 for v in transactions))

    def test_process_sample_scopes_pid_and_marks_missing(self):
        run = SimpleNamespace(worker_pid=123, silo_id='invalid')
        with patch.object(costs.subprocess, 'run', return_value=SimpleNamespace(stdout='123 1 00:01.00 42')) as ps:
            result = costs.process_sample(run)
        self.assertEqual(result['worker']['rss_kib'], 42)
        self.assertIsNone(result['postgres_postmaster'])
        self.assertIsNone(result['silo_cgroup'])
        self.assertEqual(ps.call_count, 1)
        self.assertEqual(ps.call_args.args[0][-1], '123')

    def test_unexplained_object_or_byte_growth_stops_before_next_window(self):
        for inventories in ([{'a': 1}, {'a': 1, 'b': 1}],
                            [{'a': 1}, {'a': 2}]):
            with self.subTest(inventories=inventories):
                run = FakeRun()
                events, now = [], [1_000_000_000]
                def require(condition, message):
                    if not condition: raise AssertionError(message)
                proof = fake_proof(record=lambda name, **values: events.append((name, values)), require=require)
                def settle(run, ask, proof, cycle, before):
                    value = inventories[cycle - 1]
                    run.bucket.inventory = lambda: value
                    return value, {'objects': len(value), 'bytes': sum(value.values())}
                def sleep(seconds): now[0] += round(seconds * 1_000_000_000)
                with (patch.object(costs, 'settle', settle),
                      patch.object(costs.time, 'monotonic_ns', side_effect=lambda: now[0]),
                      patch.object(costs.time, 'sleep', side_effect=sleep)):
                    with self.assertRaisesRegex(AssertionError, 'unexplained settled debt growth'):
                        costs.exercise(run, base, proof, 'zero')
                self.assertEqual(len([1 for name, _ in events if name == 'ms140_economics_transaction']), 8)
                self.assertNotIn('ms140_economics_complete', [name for name, _ in events])

    def test_required_reference_growth_is_explained_and_missing_reference_fails(self):
        for missing in (False, True):
            with self.subTest(missing=missing):
                run = FakeRun()
                events, now = [], [1_000_000_000]
                def require(condition, message):
                    if not condition: raise AssertionError(message)
                proof = fake_proof(record=lambda name, **values: events.append((name, values)), require=require)
                proof.reference_keys = lambda run, refs: {'required'}
                def settle(run, ask, proof, cycle, before):
                    value = {} if missing else {'required': cycle, 'unreferenced': 1}
                    run.bucket.inventory = lambda: value
                    return value, {'objects': len(value), 'bytes': sum(value.values())}
                def sleep(seconds): now[0] += round(seconds * 1_000_000_000)
                with (patch.object(costs, 'settle', settle),
                      patch.object(costs.time, 'monotonic_ns', side_effect=lambda: now[0]),
                      patch.object(costs.time, 'sleep', side_effect=sleep)):
                    if missing:
                        with self.assertRaisesRegex(AssertionError, 'protected references missing'):
                            costs.exercise(run, base, proof, 'zero')
                    else:
                        costs.exercise(run, base, proof, 'zero')
                        self.assertEqual(len([1 for name, _ in events if name == 'ms140_economics_references']), 3)

    def test_pending_deletion_growth_stops_with_equal_inventory(self):
        run, now = FakeRun(), [1_000_000_000]
        def require(condition, message):
            if not condition: raise AssertionError(message)
        proof = fake_proof(record=lambda *a, **kw: None, require=require)
        def settle(run, ask, proof, cycle, before):
            value = {'a': 1, 'b': 1}
            run.bucket.inventory = lambda: value
            run.bucket.mutation_events = [{'method': 'DELETE', 'keys': ['a']}] if cycle > 1 else []
            return value, {'objects': 2, 'bytes': 2}
        def sleep(seconds): now[0] += round(seconds * 1_000_000_000)
        with (patch.object(costs, 'settle', settle),
              patch.object(costs.time, 'monotonic_ns', side_effect=lambda: now[0]),
              patch.object(costs.time, 'sleep', side_effect=sleep)):
            with self.assertRaisesRegex(AssertionError, 'pending deletion growth'):
                costs.exercise(run, base, proof, 'zero')

    def test_unknown_arm_refused(self):
        with self.assertRaises(ValueError):
            costs.exercise(None, None, None, 'other')


if __name__ == '__main__':
    unittest.main()
