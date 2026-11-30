import datetime as dt
import json
import unittest
from pathlib import Path
from unittest.mock import Mock

import azure_trial_account_observe as observe
from azure_preflight import Inconclusive
import test_azure_trial_account as fixture_module
from test_azure_trial_bootstrap import NOW, SUB


class ReadArm:
    def __init__(self, config):
        self.config = config
        self.calls = []
        group = f"/subscriptions/{SUB}/resourceGroups/{config['resource_group']}"
        self.account = group + '/providers/Microsoft.Storage/storageAccounts/' + config['account']
        self.group = {'id':group, 'name':config['resource_group'], 'type':'Microsoft.Resources/resourceGroups',
                      'location':'norwayeast', 'tags':{'purpose':'rockstream-g02', 'run':config['run_id']},
                      'properties':{'provisioningState':'Succeeded'}}
        self.item = {'id':self.account, 'name':config['account'], 'type':'Microsoft.Storage/storageAccounts',
                     'location':'norwayeast', 'kind':'StorageV2', 'sku':{'name':'Standard_ZRS'},
                     'tags':{'purpose':'rockstream-g02', 'run':config['run_id']},
                     'properties':{'provisioningState':'Succeeded', 'accessTier':'Hot',
                         'allowSharedKeyAccess':False, 'allowBlobPublicAccess':False,
                         'supportsHttpsTrafficOnly':True, 'minimumTlsVersion':'TLS1_2',
                         'primaryEndpoints':{'blob':config['primary_blob_endpoint']},
                         'creationTime':'2026-11-30T13:00:00Z'}}
        self.inventory = {'value':[{'id':self.account, 'name':config['account'],
                                    'type':'Microsoft.Storage/storageAccounts'}]}
        self.containers = {'value':[]}

    def call(self, method, path, **kwargs):
        self.calls.append((method, path))
        if method != 'GET':
            raise AssertionError('Azure mutation attempted')
        resource = path.split('?')[0]
        if resource == self.group['id']:
            item = self.group
        elif resource == self.group['id'] + '/resources':
            item = self.inventory
        elif resource == self.account:
            item = self.item
        elif resource == self.account + '/blobServices/default/containers':
            item = self.containers
        else:
            raise AssertionError(path)
        return 200, json.dumps(item).encode()


class TrialAccountObservationTests(unittest.TestCase):
    def setUp(self):
        fixture = fixture_module.TrialAccountTests('test_provisions_one_exact_account_and_cannot_repeat')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.invoke()
        self.root = Path(fixture.directory)
        (self.root / 'account-observed.json').unlink()
        self.config = fixture.config
        self.identity = fixture.identity
        self.arm = ReadArm(self.config)
        self.role = fixture.role
        self.finalizer = Mock(return_value={'verified':True})

    def invoke(self):
        return observe.observe(str(self.root), SUB, self.arm, now=lambda:NOW,
                               verify_role=self.role, verify_finalizer=self.finalizer)

    def test_existing_accepted_empty_account_is_observed_once_with_only_gets(self):
        result = self.invoke()
        self.assertEqual(result['result'], 'empty_account_observed')
        self.assertEqual(json.loads((self.root / 'account-observed.json').read_text())['state'], 'Succeeded')
        self.assertTrue(all(method == 'GET' for method, _ in self.arm.calls))
        self.assertIn('%24include=deleted', self.arm.calls[-1][1])
        with self.assertRaises(FileExistsError):
            self.invoke()

    def test_missing_or_wrong_accepted_receipt_refuses_before_azure_read(self):
        path = self.root / 'account-accepted.json'
        value = json.loads(path.read_text())
        for changed in ({**value, 'status':200}, {**value, 'id':value['id'] + 'other'}):
            path.write_text(json.dumps(changed))
            with self.assertRaises(Inconclusive):
                self.invoke()
            self.assertEqual(self.arm.calls, [])
        path.unlink()
        with self.assertRaises(OSError):
            self.invoke()
        self.assertEqual(self.arm.calls, [])

    def test_different_role_scope_same_uuid_and_dead_finalizer_refuse(self):
        original = self.role.return_value['role_definition_id']
        self.role.return_value['role_definition_id'] = '/subscriptions/other/providers/Microsoft.Authorization/roleDefinitions/' + self.identity['role_definition_id']
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(self.arm.calls, [])
        self.role.return_value['role_definition_id'] = original
        self.finalizer.side_effect = Inconclusive('schedule missing')
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(self.arm.calls, [])

    def test_account_or_inventory_mismatch_never_records_success(self):
        mutations = (
            lambda arm: arm.inventory['value'][0].update(name='other'),
            lambda arm: arm.inventory.update(nextLink='another-page'),
            lambda arm: arm.inventory['value'].append({'id':'other'}),
            lambda arm: arm.item.update(type='other'),
            lambda arm: arm.item['tags'].update(run='other'),
            lambda arm: arm.item['properties'].update(provisioningState='Failed'),
            lambda arm: arm.item['properties'].update(allowSharedKeyAccess=True),
            lambda arm: arm.item['properties'].update(creationTime='2026-11-30T12:00:00Z'),
            lambda arm: arm.containers.update(value=[{'name':'deleted'}]),
            lambda arm: arm.containers.update(nextLink='another-page'),
        )
        for mutate in mutations:
            with self.subTest(mutation=mutate):
                self.arm = ReadArm(self.config)
                mutate(self.arm)
                with self.assertRaises(Inconclusive):
                    self.invoke()
                self.assertFalse((self.root / 'account-observed.json').exists())
                self.assertTrue(all(method == 'GET' for method, _ in self.arm.calls))

    def test_expired_finalizer_stops_before_any_account_read(self):
        when = NOW + dt.timedelta(hours=5)
        with self.assertRaises(Inconclusive):
            observe.observe(str(self.root), SUB, self.arm, now=lambda:when,
                            verify_role=self.role, verify_finalizer=self.finalizer)
        self.assertEqual(self.arm.calls, [])


if __name__ == '__main__':
    unittest.main()
