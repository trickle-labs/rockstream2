import contextlib
import datetime as dt
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

import azure_trial_account as account
import azure_trial_bootstrap as bootstrap
from azure_preflight import Inconclusive
from test_azure_trial_bootstrap import AUTO, CREATED, NOW, PRINCIPAL, SUB, FakeArm


class AccountArm:
    def __init__(self, config):
        self.config = config
        self.calls = []
        self.create_status = 202
        self.availability = True
        self.states = ['Succeeded']

    def call(self, method, path, *, body=None, content_type='application/json', create=False, with_location=False):
        self.calls.append((method, path, body, create))
        if method == 'POST' and '/checkNameAvailability?' in path:
            return 200, json.dumps({'nameAvailable':self.availability}).encode()
        if method == 'PUT':
            return self.create_status, b''
        if method == 'GET':
            c=self.config
            item={'id':path.split('?')[0], 'name':c['account'], 'location':'norwayeast', 'kind':'StorageV2',
                  'tags':{'purpose':'rockstream-g02','run':c['run_id']}, 'sku':{'name':'Standard_ZRS'},
                  'properties':{'provisioningState':self.states.pop(0) if len(self.states) > 1 else self.states[0],
                                'accessTier':'Hot','allowSharedKeyAccess':False,
                                'allowBlobPublicAccess':False,'supportsHttpsTrafficOnly':True,'minimumTlsVersion':'TLS1_2',
                                'primaryEndpoints':{'blob':c['primary_blob_endpoint']},'creationTime':'2026-11-30T13:00:00Z'}}
            return 200, json.dumps(item).encode()
        raise AssertionError((method, path))


class TrialAccountTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(dir=os.path.realpath('/tmp'))
        self.addCleanup(self.tmp.cleanup)
        parent=os.path.realpath(self.tmp.name)
        fake=FakeArm()
        def role(*_):
            role_id=next(path.split('?')[0] for method,path,*_ in fake.calls if method=='PUT' and '/roleDefinitions/' in path)
            assignment=next(path.split('?')[0] for method,path,*_ in fake.calls if method=='PUT' and '/roleAssignments/' in path)
            return {'role_definition_id':role_id,'assignment_id':assignment}
        with contextlib.redirect_stdout(io.StringIO()):
            result=bootstrap.bootstrap(SUB,AUTO,PRINCIPAL,CREATED,parent,fake,2_000_000,now=lambda:NOW,
                                       verify_role=role,verify_finalizer=lambda *_:{'valid_until':'2026-11-30T13:10:00Z'})
        self.directory=result['private_receipts']
        self.identity=json.loads(Path(self.directory,'identity.json').read_text())
        self.config=json.loads(Path(self.directory,'config.json').read_text())
        self.arm=AccountArm(self.config)
        self.role=Mock(return_value={'role_definition_id':f"/subscriptions/{SUB}/providers/Microsoft.Authorization/roleDefinitions/{self.identity['role_definition_id']}",
                                     'assignment_id':self.identity['group']+'/providers/Microsoft.Authorization/roleAssignments/'+self.identity['role_assignment_id']})
        self.checked=Mock(return_value={'result':'finalizer_schedule_observed','run_id':self.config['run_id'],
                                        'empty_group_id':self.identity['group'],'valid_until':'2026-11-30T13:10:00Z'})

    def invoke(self, subscription=SUB):
        return account.provision(self.directory,self.arm,subscription,now=lambda:NOW,verify_role=self.role,
                                 verify_finalizer=self.checked,sleep=lambda _:None)

    def test_provisions_one_exact_account_and_cannot_repeat(self):
        result=self.invoke()
        self.assertEqual(result['result'],'empty_account_observed')
        puts=[c for c in self.arm.calls if c[0]=='PUT']
        self.assertEqual(len(puts),1)
        self.assertTrue(puts[0][3])
        self.assertFalse(puts[0][2]['properties']['allowSharedKeyAccess'])
        self.assertTrue(Path(self.directory,'account-accepted.json').exists())
        with self.assertRaises(FileExistsError):
            self.invoke()
        self.assertEqual(len([c for c in self.arm.calls if c[0]=='PUT']),1)

    def test_subscription_role_and_finalizer_mismatch_prevent_put(self):
        for issue in ('subscription','role','finalizer'):
            with self.subTest(issue=issue):
                if issue=='role': self.role.return_value['assignment_id'] += 'wrong'
                if issue=='finalizer': self.checked.return_value['valid_until']='2026-11-30T13:01:00Z'
                with self.assertRaises(Inconclusive):
                    self.invoke(subscription='00000000-0000-0000-0000-000000000000' if issue=='subscription' else SUB)
                self.assertFalse(any(c[0]=='PUT' for c in self.arm.calls))
                if issue=='role': self.role.return_value['assignment_id']=self.role.return_value['assignment_id'][:-5]

    def test_existing_name_and_noncreation_status_stop(self):
        self.arm.availability=False
        with self.assertRaises(Inconclusive): self.invoke()
        self.assertFalse(any(c[0]=='PUT' for c in self.arm.calls))
        self.arm.availability=True
        self.arm.create_status=200
        with self.assertRaises(Inconclusive): self.invoke()
        self.assertTrue(Path(self.directory,'account-attempt.json').exists())
        self.assertFalse(Path(self.directory,'account-accepted.json').exists())

    def test_resolving_dns_is_bounded_transient_then_succeeds(self):
        self.arm.states = ['ResolvingDNS', 'Succeeded']
        self.assertEqual(self.invoke()['result'], 'empty_account_observed')
        self.assertEqual(sum(method == 'GET' for method, *_ in self.arm.calls), 2)
        self.assertEqual(sum(method == 'PUT' for method, *_ in self.arm.calls), 1)

    def test_failed_state_does_not_claim_success(self):
        self.arm.states = ['Failed']
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertFalse(Path(self.directory, 'account-observed.json').exists())

    def test_dns_resolution_timeout_remains_inconclusive(self):
        self.arm.states = ['ResolvingDNS']
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(sum(method == 'GET' for method, *_ in self.arm.calls), 20)
        self.assertEqual(sum(method == 'PUT' for method, *_ in self.arm.calls), 1)
        self.assertFalse(Path(self.directory, 'account-observed.json').exists())


if __name__=='__main__':
    unittest.main()
