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

    def sql(self, statement):
        if statement == 'SHOW track_commit_timestamp': return 'off'
        return super().sql(statement)

    def check_budget(self, *args):
        pass

    def ask(self, command=None):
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


class CostsTests(unittest.TestCase):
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
                proof = SimpleNamespace(record=lambda name, **values: events.append((name, values)),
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
                self.assertFalse(run.held)

    def test_expiry_replays_with_real_subscription_helper(self):
        run = ReuseRun()
        now = [1_000_000_000]
        def require(condition, message):
            if not condition: raise AssertionError(message)
        proof = SimpleNamespace(record=lambda *args, **kw: None, require=require)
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
        proof = SimpleNamespace(record=lambda name, **values: events.append((name, values)), require=require)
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

    def test_unknown_arm_refused(self):
        with self.assertRaises(ValueError):
            costs.exercise(None, None, None, 'other')


if __name__ == '__main__':
    unittest.main()
