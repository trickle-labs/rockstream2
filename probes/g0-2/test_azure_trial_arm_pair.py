import datetime as dt
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import azure_trial_arm_pair as pair
from azure_preflight import Inconclusive

NOW = dt.datetime(2026, 11, 30, 15, tzinfo=dt.timezone.utc)
RUN = '8b3fbd51-4c63-46dc-8cc9-703b6e7440fe'
SUB = 'f8630753-f67d-4346-85ea-086f6f825ba4'
LEASE = '6971263c-ee8c-40eb-88b1-b4c9c2075986'
ACCOUNT = f'/subscriptions/{SUB}/resourceGroups/rockstream-g02-automation-757fe07d-1a3f-4a95-9ebe-af21a4e14b65/providers/Microsoft.Automation/automationAccounts/rsg02watch757fe07d1a3'
FINAL_ACCOUNT = f'/subscriptions/{SUB}/resourceGroups/rockstream-g02-automation-8b3fbd51-4c63-46dc-8cc9-703b6e7440fe/providers/Microsoft.Automation/automationAccounts/rsg02other8b3fbd51'


class FakeArm:
    def __init__(self):
        self.calls, self.sources = [], {}
        self.links = []
        self.failure = None
        self.publish_completes = True
        self.bad_draft = False
        self.states = {}

    def call(self, method, path, *, body=None, with_location=False, **kwargs):
        self.calls.append((method, path))
        base = path.split('?')[0]
        if method == 'GET' and base.endswith(('/runbooks', '/schedules', '/jobSchedules')):
            return 200, json.dumps({'value': self.links if base.endswith('/jobSchedules') else []}).encode()
        if method == 'GET' and ('/draft/content' in base or base.endswith('/content')):
            if self.bad_draft and '/draft/content' in base:
                return 200, b'wrong source'
            return 200, self.sources[base.split('/draft/')[0].removesuffix('/content')]
        if method == 'GET' and '/runbooks/' in base:
            return 200, json.dumps({'properties': {'state':self.states.get(base, 'New')}}).encode()
        if method == 'PUT' and '/draft/content' in base:
            self.sources[base.split('/draft/')[0]] = body
        if method == 'POST' and base.endswith('/publish') and self.publish_completes:
            self.states[base.removesuffix('/publish')] = 'Published'
        status = 500 if self.failure and self.failure in base else (201 if method == 'PUT' and '/draft/content' not in base else 200)
        if status == 200 and (base.endswith('/draft/content') or base.endswith('/publish')):
            status = 202
        return (status, b'', None) if with_location else (status, b'')


class PairTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=os.path.realpath('/tmp'))
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        inode = self.root.stat()
        group = f'/subscriptions/{SUB}/resourceGroups/rockstream-g02-{RUN}'
        self.target = group + '/providers/Microsoft.Storage/storageAccounts/rockstreamg028b3fbd514c6'
        self.reg = {'version':2, 'config':{'subscription_id':SUB, 'run_id':RUN, 'region':'norwayeast'},
                    'deadline':'2026-11-30T15:10:00Z', 'created_at':'2026-11-30T14:01:00Z',
                    'directory_device':inode.st_dev, 'directory_inode':inode.st_ino}
        def job(name, link, expires, account=ACCOUNT, principal=RUN):
            return {'automation_account_id':account, 'principal_id':principal, 'runbook':'G02'+name,
                    'schedule':'G02'+name+'Once', 'link_id':link,
                    'source_sha256':hashlib.sha256((name+'\n').encode()).hexdigest(), 'expires':expires}
        self.blob = job('Blob', LEASE, '2026-11-30T15:12:00Z')
        self.sibling = {**job('Control', '9a65bc6e-a06d-4e02-94f3-dba59896e832', '2026-11-30T15:20:00Z'),
                        'starts':'2026-11-30T15:15:00Z'}
        self.final = {**job('Final', '572b3833-d353-45df-b607-19a36934e059', '2026-11-30T16:40:00Z',
                           FINAL_ACCOUNT, LEASE), 'starts':'2026-11-30T15:40:00Z',
                      'group_created':'2026-11-30T14:00:00Z', 'account_not_before':'2026-11-30T14:00:30Z'}
        records = {'owner-plan.json':{'blob':self.blob,'finalizer':self.final}, 'sibling-plan.json':self.sibling,
                   'lease-probe.json':{}, 'blob-automation-creation.json':{'automation_account_id':ACCOUNT,
                                                 'group_created_not_before':'2026-11-30T13:00:00Z'}}
        for name, value in records.items():
            file = self.root / name
            file.write_text(json.dumps(value))
            file.chmod(0o600)
        self.arm = FakeArm()
        self.patches = [
            patch.object(pair, 'read_registration', return_value=self.reg),
            patch.object(pair, 'validate_config', return_value={'account':self.target}),
            patch.object(pair.blob_source, 'render', return_value='Blob\n'),
            patch.object(pair.sibling_source, 'render', return_value='Control\n'),
            patch.object(pair, 'render_finalizer', return_value=b'final'),
            patch.object(pair, 'verify_job', return_value={'verified':True}),
            patch.object(pair, 'verify_id'), patch.object(pair, 'observe_cleanup_authorization'),
            patch.object(pair, 'check_assignment'), patch.object(pair.sibling_check, 'verify_live_leases'),
            patch.object(pair.sibling_check, 'verify_lease_probe'),
            patch.object(pair, 'readback', return_value={'valid_until':'2026-11-30T15:08:00Z'}),
            patch.object(pair, 'fetch', side_effect=self.fetch),
        ]
        for item in self.patches:
            item.start()
            self.addCleanup(item.stop)

    def fetch(self, _sub, path, *_args):
        if '/variables/' in path:
            return {'id':path, 'properties':{'isEncrypted':True}}
        if '/providers/' not in path:
            return {'id':path, 'tags':{'purpose':'rockstream-g02-automation',
                    'run':'757fe07d-1a3f-4a95-9ebe-af21a4e14b65'}, 'properties':{'provisioningState':'Succeeded'}}
        return {'id':path,'identity':{'type':'SystemAssigned','principalId':RUN},
                'properties':{'creationTime':'2026-11-30T13:01:00Z', 'state':'Ok'}}

    def invoke(self):
        return pair.arm_pair(str(self.root), RUN, LEASE, self.arm, now=lambda: NOW, sleep=lambda _:None)

    def test_arms_both_exact_jobs_once_without_recording_leases(self):
        result = self.invoke()
        self.assertEqual(result['result'], 'cleanup_schedules_observed')
        writes = [m for m, _ in self.arm.calls if m != 'GET']
        self.assertEqual(writes, ['PUT', 'PUT', 'POST', 'PUT', 'PUT'] * 2)
        self.assertNotIn(LEASE, json.dumps(result))
        with self.assertRaises(FileExistsError):
            self.invoke()
        self.assertEqual(len([m for m, _ in self.arm.calls if m != 'GET']), 10)

    def test_existing_collision_stops_before_any_write(self):
        self.arm.links = [{'id':ACCOUNT + '/jobSchedules/' + LEASE,
                           'properties':{'runbook':{'name':'Other'},'schedule':{'name':'Other'}}}]
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertFalse(any(m != 'GET' for m, _ in self.arm.calls))

    def test_contradictory_job_link_identity_stops_before_any_write(self):
        self.arm.links = [{'id':ACCOUNT + '/jobSchedules/2f4d8f35-ecd5-44ee-a019-2382fec58fb7',
                           'properties':{'jobScheduleId':LEASE, 'runbook':{'name':'Other'},'schedule':{'name':'Other'}}}]
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertFalse(any(m != 'GET' for m, _ in self.arm.calls))

    def test_invalid_source_and_automation_lifetime_stop_before_writes(self):
        path = self.root / 'sibling-plan.json'
        sibling = json.loads(path.read_text())
        sibling['source_sha256'] = '0' * 64
        path.write_text(json.dumps(sibling))
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertFalse(any(m != 'GET' for m, _ in self.arm.calls))
        sibling['source_sha256'] = self.sibling['source_sha256']
        path.write_text(json.dumps(sibling))
        path = self.root / 'blob-automation-creation.json'
        path.write_text(json.dumps({'automation_account_id':ACCOUNT,
                                    'group_created_not_before':'2026-11-29T14:00:00Z'}))
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertFalse(any(m != 'GET' for m, _ in self.arm.calls))

    def test_partial_failure_is_recorded_and_never_replayed(self):
        self.arm.failure = '/publish'
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertTrue((self.root / 'arm-0-publish.response.json').exists())
        writes = len([m for m, _ in self.arm.calls if m != 'GET'])
        with self.assertRaises(FileExistsError):
            self.invoke()
        self.assertEqual(len([m for m, _ in self.arm.calls if m != 'GET']), writes)

    def test_unfinished_publication_never_schedules_or_retries(self):
        self.arm.publish_completes = False
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual([m for m, _ in self.arm.calls if m != 'GET'], ['PUT', 'PUT', 'POST'])
        with self.assertRaises(FileExistsError):
            self.invoke()
        self.assertEqual(len([m for m, _ in self.arm.calls if m != 'GET']), 3)

    def test_wrong_draft_never_publishes_or_retries(self):
        self.arm.bad_draft = True
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual([m for m, _ in self.arm.calls if m != 'GET'], ['PUT', 'PUT'])
        with self.assertRaises(FileExistsError):
            self.invoke()
        self.assertEqual(len([m for m, _ in self.arm.calls if m != 'GET']), 2)


if __name__ == '__main__':
    unittest.main()
