"""Offline control-flow checks for the MS-140 reclamation schedule."""
import io
import json
import time
import unittest
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import patch

from native_lifecycle_fixture import base
from native_ms140_faults_tests import FakeRun as ApplicationRun, FakeClock
from native_ms140_oracle import sales
import native_ms140_reclaim as reclaim

AGED = 'ms140-v2/test/compacted/00000000010000000000000000.sst'
SURVIVOR = 'ms140-v2/test/manifest/00000000020000000000000000.manifest'
WAL = 'ms140-v2/test/wal/00000000030000000000000000.log'
SETTLED_BYTE_LIMIT = 13 * (1 << 20) // 4


class Bucket:
    def __init__(self, suppress_fault=False, include_aged=True):
        self.name = 'test'
        self.port = 9000
        self.objects = {SURVIVOR: 64, WAL: 16}
        if include_aged:
            self.objects[AGED] = 32
        self.mutation_events = []
        self.failed_deletes = 0
        self.armed = False
        self.suppress_fault = suppress_fault
        self.staged_eligible = None
        self.staged_newer = None

    def inventory(self):
        return dict(self.objects)

    def stats(self):
        return {'failed_deletes': self.failed_deletes}

    def arm(self, fault):
        if fault != 'deletes' or self.armed:
            raise AssertionError('unexpected Silo fault arm')
        self.armed = True

    def release(self):
        if not self.armed:
            raise AssertionError('delete fault was not armed')
        self.armed = False

    def active(self):
        return 0

    def drain(self):
        pass


class Run(ApplicationRun):
    def __init__(self, *, suppress_fault=False, include_aged=True):
        super().__init__(FakeClock())
        self.bucket = Bucket(suppress_fault, include_aged)
        self.ms140_target = 'sales'
        self.ms140_direct = False
        self.ms140_credentials = ['secret0', 'secret1', 'secret2']
        self.pin = None
        self.worker_calls = []

    def ask(self, command=None):
        if command == 'protect 1':
            if self.pin is None:
                rows = [[*row] for row, weight in sorted(sales(self.state()).items()) for _ in range(weight)]
                self.pin = {'status': 'protected', 'id': 1, 'cut': self.cut, 'rows': rows}
            return self.pin
        if command == 'protected 1':
            return self.pin or {'error':'RS_SNAPSHOT_EXPIRED'}
        if command == 'release 1':
            self.pin = None
            return {'status': 'released', 'id': 1}
        if command == 'maintain':
            return {}
        if command == 'references':
            return {'head': {}, 'protected': [], 'inventory': {'verified_suffix_files': 0},
                    'recovery': {'continuation': 'Low', 'ready_tail': 328}}
        if command == 'collect':
            if self.bucket.armed:
                key = self.bucket.staged_eligible
                if key is None:
                    raise AssertionError('delete fault had no staged candidate')
                status = 204 if self.bucket.suppress_fault else 403
                self.bucket.mutation_events.append({'method': 'DELETE', 'keys': [key], 'status': status})
                if self.bucket.suppress_fault:
                    self.bucket.objects.pop(key, None)
                else:
                    self.bucket.failed_deletes += 1
            return {'objects': len(self.bucket.objects)}
        return super().ask(command)

    def reject(self, reason, mode):
        if reason != 'after offline collection' or mode != 'inspect-stale':
            raise AssertionError('wrong cleanup invocation')
        if self.bucket.armed:
            self.ask('collect')
        else:
            keys = self.bucket.candidates
            self.bucket.mutation_events.append({'method':'MULTI_DELETE', 'keys':keys,
                    'before':dict.fromkeys(keys, 0), 'after':dict.fromkeys(keys),
                    'outcome':'response', 'delivery':'delivered', 'status':200})
            for key in keys:
                self.bucket.objects.pop(key)

    @contextmanager
    def worker(self, mode, fault=None):
        if mode != 'inspect-stale':
            raise AssertionError(f'unexpected worker mode: {mode}')
        self.worker_calls.append((mode, fault))
        if fault == 'owner-durable':
            child = SimpleNamespace(
                stderr=io.StringIO('OWNER_EPOCH 4\nHIT owner-durable\n'),
                kill=lambda: setattr(child, 'returncode', -9),
                wait=lambda timeout: getattr(child, 'returncode', 0), returncode=0)
            try:
                yield child
            finally:
                pass
            return
        output = dict(self.state(), view=self.view(), lifecycle={'status': 'active'})
        child = SimpleNamespace(stdout=io.StringIO(json.dumps(output) + '\n'),
                                wait=lambda timeout: 0)
        yield child


class Proof:
    def __init__(self, run, *, suppress_staged_eligible=False, drain_tail=709):
        self.run = run
        self.events = []
        self.drains = []
        self.suppress_staged_eligible = suppress_staged_eligible
        self.drain_tail = drain_tail

    def record(self, name, **values):
        self.events.append((name, values))

    @staticmethod
    def require(condition, message):
        if not condition:
            raise AssertionError(message)

    def seed_inventory(self, run, count, size, cutoff):
        b = run.bucket
        b.staged_eligible, b.staged_newer = 'fixture/old', 'fixture/new'
        b.objects[b.staged_newer] = 0
        keys = [b.staged_eligible] + [f'old/{i}' for i in range(count-len(b.objects)-1)]
        b.candidates = keys
        if not self.suppress_staged_eligible:
            b.objects.update(dict.fromkeys(keys, 0))
        return keys, b.staged_newer

    def gc_boundary(self, run, current, ask):
        # Model an eligible natural SST disappearing before the later failure is armed.
        run.bucket.objects.pop(AGED, None)
        self.record('auto_gc_removed_natural_candidate', key=AGED)
        return current, 1000

    @staticmethod
    def reference_keys(run, refs):
        return {SURVIVOR}

    @staticmethod
    def assert_failed_delete_inventory(run, before, eligible, newer):
        after = run.bucket.inventory()
        if not eligible <= after.keys() or newer not in after:
            raise AssertionError('failed-delete inventory changed')
        return after

    @staticmethod
    def verify_inspection(observed, expected, count):
        base.equal(observed, expected)
        base.equal(count, 5)

    def drain_process(self, run, **kwargs):
        self.drains.append(kwargs)
        if self.run.worker_calls[-1:] != [('inspect-stale', 'owner-durable')]:
            raise AssertionError('Low drain ran outside the owner-durable interruption boundary')
        if kwargs != {'expected_files': 2, 'expected_continuation': 'Low',
                      'expected_ready_tail': 896, 'allow_prior_expiring': True}:
            raise AssertionError('wrong Low/896 drain input')
        if run.bucket.armed or run.bucket.staged_eligible in run.bucket.inventory():
            raise AssertionError('offline drain before proven reclamation')
        return {}, {'continuation': 'Low', 'ready_tail': self.drain_tail}


class ReclaimTests(unittest.TestCase):
    def run_case(self, *, suppress_fault=False, include_aged=True,
                 suppress_staged_eligible=False, drain_tail=709, settlement_limit=None):
        run = Run(suppress_fault=suppress_fault, include_aged=include_aged)
        proof = Proof(run, suppress_staged_eligible=suppress_staged_eligible, drain_tail=drain_tail)

        def settle(target, ask, evidence, cycle, previous):
            self.assertEqual(cycle, 1)
            self.assertNotIn(target.bucket.staged_eligible, previous)
            if settlement_limit == 'objects':
                while len(target.bucket.objects) < 18:
                    target.bucket.objects[f'fixture/settlement/{len(target.bucket.objects)}'] = 0
            elif settlement_limit == 'bytes':
                others = sum(size for key, size in target.bucket.objects.items()
                             if key != target.bucket.staged_newer)
                target.bucket.objects[target.bucket.staged_newer] = SETTLED_BYTE_LIMIT - others
            inventory = target.bucket.inventory()
            return inventory, {'objects': len(inventory), 'bytes': sum(inventory.values())}

        with patch.object(reclaim, 'settle', settle), \
             patch.object(reclaim.time, 'sleep', lambda _: None):
            reclaim.exercise(run, base, proof, 'failed-aged-delete-recovery')
        return run, proof

    def test_failed_delete_and_recovery_have_ordered_low_sentinel_evidence(self):
        run, proof = self.run_case()
        names = [name for name, _ in proof.events]
        ordered = [
            'ms140_reclaim_sentinels_staged',
            'ms140_reclaim_delete_failed',
            'ms140_reclaim_cleanup',
            'ms140_reclaim_recovery_interrupted',
            'ms140_reclaim_low_drain',
            'ms140_reclaim_cold',
            'ms140_reclaim_low_reopen',
            'ms140_reclaim_first_update',
            'ms140_reclaim_settled',
        ]
        indices = [names.index(name) for name in ordered]
        self.assertEqual(indices, sorted(indices))
        low_drain = dict(proof.events)["ms140_reclaim_low_drain"]
        self.assertEqual((low_drain['ready_tail_before'], low_drain['ready_tail_after']), (896, 709))
        self.assertEqual(proof.drains, [{
            'expected_files': 2, 'expected_continuation': 'Low',
            'expected_ready_tail': 896, 'allow_prior_expiring': True,
        }])
        self.assertEqual(run.worker_calls, [('inspect-stale', 'owner-durable'), ('inspect-stale', None)])
        self.assertEqual(run.bucket.inventory(), {SURVIVOR: 64, WAL: 16, run.bucket.staged_newer: 0})
        self.assertIsNone(run.pin)

    def test_natural_candidate_can_disappear_before_staged_fault_target(self):
        run, proof = self.run_case(include_aged=True)
        events = dict(proof.events)
        self.assertIn('auto_gc_removed_natural_candidate', [name for name, _ in proof.events])
        self.assertNotIn(AGED, run.bucket.inventory())
        self.assertTrue(set(events['ms140_reclaim_delete_failed']['failed_keys']) &
                        set(events['ms140_reclaim_sentinels_staged']['eligible']))

    def test_missing_real_delete_fault_fails_closed(self):
        with self.assertRaisesRegex(AssertionError, 'real aged Silo deletion fault'):
            self.run_case(suppress_fault=True)

    def test_missing_staged_eligible_candidate_fails_before_delete_fault(self):
        run = Run()
        proof = Proof(run, suppress_staged_eligible=True)
        with patch.object(reclaim.time, 'sleep', lambda _: None):
            with self.assertRaisesRegex(AssertionError, 'staged deletion sentinel disappeared'):
                reclaim.exercise(run, base, proof, 'failed-aged-delete-recovery')
        self.assertFalse(run.bucket.armed)
        self.assertEqual(run.bucket.failed_deletes, 0)

    def test_drain_must_reach_709_after_low_896_input(self):
        with self.assertRaisesRegex(AssertionError, '709'):
            self.run_case(drain_tail=896)

    def test_settlement_object_limit_is_strict(self):
        with self.assertRaisesRegex(AssertionError, 'settlement exceeded'):
            self.run_case(settlement_limit='objects')

    def test_settlement_byte_limit_is_strict(self):
        with self.assertRaisesRegex(AssertionError, 'settlement exceeded'):
            self.run_case(settlement_limit='bytes')

    def test_disappearance_without_delivered_deletes_is_insufficient(self):
        reject = Run.reject
        def omit(run, *args, **kwargs):
            reject(run, *args, **kwargs)
            if not run.bucket.armed:
                run.bucket.mutation_events.pop()
        with patch.object(Run, 'reject', omit), self.assertRaisesRegex(AssertionError, 'offline cleanup'):
            self.run_case()

    def test_failed_cleanup_must_not_write_wal(self):
        reject = Run.reject
        def publish(run, *args, **kwargs):
            reject(run, *args, **kwargs)
            if run.bucket.armed:
                run.bucket.mutation_events.append({'method':'PUT','keys':['ms140-v2/test/wal/1.sst']})
        with patch.object(Run, 'reject', publish), self.assertRaisesRegex(AssertionError, 'cleanup wrote WAL'):
            self.run_case()

    def test_unknown_case_fails_before_fixture_use(self):
        with self.assertRaises(ValueError):
            reclaim.exercise(None, None, None, 'missing')


if __name__ == '__main__':
    unittest.main()
