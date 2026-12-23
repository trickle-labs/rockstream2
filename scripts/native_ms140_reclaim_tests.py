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


class Bucket:
    def __init__(self, suppress_fault=False):
        self.objects = {AGED: 32, SURVIVOR: 64, WAL: 16}
        self.mutation_events = []
        self.failed_deletes = 0
        self.armed = False
        self.hit = False
        self.suppress_fault = suppress_fault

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
        self.bucket = Bucket(suppress_fault)
        if not include_aged:
            self.bucket.objects.pop(AGED)
        self.ms140_target = 'sales'
        self.ms140_direct = False
        self.ms140_credentials = ['secret0', 'secret1', 'secret2']
        self.pin = None
        self.worker_faults = []

    def ask(self, command=None):
        if command == 'protect 1':
            if self.pin is None:
                rows = [[*row] for row, weight in sorted(sales(self.state()).items()) for _ in range(weight)]
                self.pin = {'status': 'protected', 'id': 1, 'cut': self.cut, 'rows': rows}
            return self.pin
        if command == 'release 1':
            self.pin = None
            return {'status': 'released', 'id': 1}
        if command == 'references':
            return {'head': {}, 'protected': []}
        if command == 'collect':
            if self.bucket.armed and not self.bucket.suppress_fault:
                self.bucket.hit = True
                self.bucket.failed_deletes += 1
                self.bucket.mutation_events.append({'method': 'DELETE', 'keys': [AGED], 'status': 403})
            elif self.bucket.armed:
                self.bucket.mutation_events.append({'method': 'DELETE', 'keys': [AGED], 'status': 204})
                self.bucket.objects.pop(AGED, None)
            return {'objects': 0}
        return super().ask(command)

    @contextmanager
    def worker(self, mode, fault=None):
        if mode != 'inspect-stale':
            raise AssertionError(f'unexpected worker mode: {mode}')
        self.worker_faults.append(fault)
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
        output = dict(self.state(), view=self._view(), lifecycle={'status': 'active'})
        child = SimpleNamespace(stdout=io.StringIO(json.dumps(output) + '\n'),
                                wait=lambda timeout: 0)
        yield child


class Proof:
    def __init__(self, aged=True):
        self.events = []
        self.drains = []
        self.aged = aged

    def record(self, name, **values):
        self.events.append((name, values))

    @staticmethod
    def require(condition, message):
        if not condition:
            raise AssertionError(message)

    @staticmethod
    def gc_boundary(run, current, ask):
        return current, 1000

    @staticmethod
    def ulid_timestamp_ms(value):
        result = 0
        alphabet = '0123456789ABCDEFGHJKMNPQRSTVWXYZ'
        for char in value[:10]:
            result = result * 32 + alphabet.index(char)
        return result

    @staticmethod
    def reference_keys(run, refs):
        return {SURVIVOR}

    @staticmethod
    def assert_failed_delete_inventory(run, before, eligible, sentinel):
        after = run.bucket.inventory()
        if not eligible <= after.keys() or sentinel not in after:
            raise AssertionError('failed-delete inventory changed')
        return after

    @staticmethod
    def verify_inspection(observed, expected, count):
        base.equal(observed, expected)
        base.equal(count, 5)

    def drain_process(self, run, **kwargs):
        self.drains.append(kwargs)
        if kwargs != {'expected_files': 0, 'expected_continuation': 'Low',
                      'expected_ready_tail': 896, 'allow_prior_expiring': True}:
            raise AssertionError('changed Low sentinel')
        return {}, {'continuation': 'Low', 'ready_tail': 896}


class ReclaimTests(unittest.TestCase):
    def run_case(self, *, suppress_fault=False, include_aged=True):
        run, proof = Run(suppress_fault=suppress_fault, include_aged=include_aged), Proof()

        def settle(target, ask, evidence, cycle, previous):
            self.assertEqual(cycle, 1)
            self.assertIn(AGED, previous)
            target.bucket.objects.pop(AGED, None)
            inventory = target.bucket.inventory()
            return inventory, {'objects': len(inventory), 'bytes': sum(inventory.values())}

        with patch.object(reclaim, 'settle', settle), \
             patch.object(reclaim.time, 'sleep', lambda _: None):
            reclaim.exercise(run, base, proof, 'failed-aged-delete-recovery')
        return run, proof

    def test_failed_aged_delete_interrupted_recovery_and_reclaim(self):
        run, proof = self.run_case()
        names = [name for name, _ in proof.events]
        self.assertIn('ms140_reclaim_delete_failed', names)
        self.assertIn('ms140_reclaim_recovery_interrupted', names)
        self.assertIn('ms140_reclaim_first_update', names)
        self.assertIn('ms140_reclaim_settled', names)
        self.assertEqual(run.worker_faults, ['owner-durable', None])
        self.assertEqual(len(proof.drains), 3)
        self.assertEqual(run.bucket.inventory(), {SURVIVOR: 64, WAL: 16})
        self.assertEqual(run.pin, None)

    def test_missing_real_delete_fault_fails_closed(self):
        with self.assertRaisesRegex(AssertionError, 'fault|aged'):
            self.run_case(suppress_fault=True)

    def test_missing_aged_candidate_fails_before_delete_fault(self):
        with self.assertRaisesRegex(AssertionError, 'aged, unreferenced'):
            self.run_case(include_aged=False)

    def test_unknown_case_fails_before_fixture_use(self):
        with self.assertRaises(ValueError):
            reclaim.exercise(None, None, None, 'missing')


if __name__ == '__main__':
    unittest.main()
