import json
import datetime as dt
import unittest
from unittest.mock import Mock, patch

import azure_trial_containers as containers
from azure_preflight import Inconclusive
from test_azure_trial_account_observe import TrialAccountObservationTests
from test_azure_trial_bootstrap import NOW, SUB


class ContainerArm:
    def __init__(self):
        self.calls = []
        self.create_status = 201
        self.wrong_lease = False

    def call(self, method, path, *, body=None, create=False, **_):
        self.calls.append((method, path, create))
        if method == 'PUT':
            resource = path.split('?')[0]
            return self.create_status, json.dumps({'id': resource, 'name': resource.rsplit('/', 1)[-1],
                    'type': 'Microsoft.Storage/storageAccounts/blobServices/containers'}).encode()
        if method == 'POST':
            value = 'wrong' if self.wrong_lease else body['proposedLeaseId']
            return 200, json.dumps({'leaseId': value}).encode()
        raise AssertionError('unexpected Azure request')


class TrialContainerTests(unittest.TestCase):
    def setUp(self):
        fixture = TrialAccountObservationTests('test_existing_accepted_empty_account_is_observed_once_with_only_gets')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.invoke()
        self.root = fixture.root
        self.run_id = fixture.config['run_id']
        self.arm = ContainerArm()
        self.verify = Mock(return_value={'result': 'empty_account_observed',
                                        'finalizer_valid_until': '2026-11-30T13:10:00Z'})

    def invoke(self):
        with patch.object(containers, 'AUTHORIZED_RUN', self.run_id):
            return containers.setup(str(self.root), SUB, self.arm, now=lambda: NOW, verify=self.verify)

    def test_exception_does_not_authorize_other_runs(self):
        with self.assertRaises(Inconclusive):
            containers.setup(str(self.root), SUB, self.arm, now=lambda: NOW, verify=self.verify)
        self.assertEqual(self.arm.calls, [])
        self.assertFalse((self.root / 'container-setup-attempt.json').exists())

    def test_exception_does_not_authorize_another_subscription(self):
        with patch.object(containers, 'AUTHORIZED_RUN', self.run_id):
            with self.assertRaises(Inconclusive):
                containers.setup(str(self.root), '00000000-0000-0000-0000-000000000000', self.arm,
                                 now=lambda: NOW, verify=self.verify)
        self.assertEqual(self.arm.calls, [])
        self.assertFalse((self.root / 'container-setup-attempt.json').exists())

    def test_creates_exact_pair_once_and_keeps_lease_private(self):
        result = self.invoke()
        self.assertEqual(result['result'], 'containers_leased')
        self.assertEqual([item[0] for item in self.arm.calls], ['PUT', 'POST', 'PUT', 'POST'])
        self.assertTrue(all(create for method, _, create in self.arm.calls if method == 'PUT'))
        private = self.root / 'container-setup-attempt.json'
        self.assertEqual(private.stat().st_mode & 0o777, 0o600)
        for lease in json.loads(private.read_text())['leases']:
            self.assertNotIn(lease, json.dumps(result))
        with self.assertRaises(FileExistsError):
            self.invoke()
        self.assertEqual(len(self.arm.calls), 4)

    def test_finalizer_failure_prevents_mutation(self):
        self.verify.side_effect = Inconclusive('not armed')
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(self.arm.calls, [])

    def test_slow_verification_cannot_consume_the_setup_margin(self):
        current = [NOW]
        plan = json.loads((self.root / 'finalizer-plan.json').read_text())
        def slow(*_args, **_kwargs):
            current[0] = containers.timestamp(plan['starts']) - dt.timedelta(minutes=29)
            return {'result': 'empty_account_observed',
                    'finalizer_valid_until': plan['starts']}
        with patch.object(containers, 'AUTHORIZED_RUN', self.run_id):
            with self.assertRaises(Inconclusive):
                containers.setup(str(self.root), SUB, self.arm, now=lambda: current[0], verify=slow)
        self.assertEqual(self.arm.calls, [])
        self.assertFalse((self.root / 'container-setup-attempt.json').exists())

    def test_ambiguous_create_and_wrong_lease_cannot_retry(self):
        self.arm.create_status = 200
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(len(self.arm.calls), 1)
        self.assertTrue((self.root / 'container-setup-attempt.json').exists())
        with self.assertRaises(FileExistsError):
            self.invoke()
        self.assertEqual(len(self.arm.calls), 1)

    def test_wrong_lease_does_not_create_the_control(self):
        self.arm.wrong_lease = True
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual([item[0] for item in self.arm.calls], ['PUT', 'POST'])
        with self.assertRaises(FileExistsError):
            self.invoke()


if __name__ == '__main__':
    unittest.main()
