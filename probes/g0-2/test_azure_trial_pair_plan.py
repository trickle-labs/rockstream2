import datetime as dt
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import azure_trial_pair_plan as plan
from azure_preflight import Inconclusive
from test_watchdog_schedule import fixture

NOW = dt.datetime(2026, 11, 30, 14, tzinfo=dt.timezone.utc)
LEASE = '6971263c-ee8c-40eb-88b1-b4c9c2075986'
CREATED = '2026-11-29T20:40:00Z'


class PairPlanTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=os.path.realpath('/tmp'))
        self.addCleanup(self.temp.cleanup)
        self.reg_dir, self.owner_dir = (Path(self.temp.name) / name for name in ('registration', 'bootstrap'))
        self.reg_dir.mkdir(mode=0o700)
        self.owner_dir.mkdir(mode=0o700)
        config, _ = fixture(NOW)
        config.update(subscription_id=plan.SUB, run_id=plan.RUN, resource_group='rockstream-g02-' + plan.RUN,
                      container='rockstream-g02-' + plan.RUN, account='rockstreamg02' + plan.RUN.replace('-', '')[:11])
        config['primary_blob_endpoint'] = f"https://{config['account']}.blob.core.windows.net/"
        info = self.reg_dir.stat()
        self.registration = {'version':2, 'config':config, 'deadline':'2026-11-30T15:00:00Z',
                             'directory_device':info.st_dev, 'directory_inode':info.st_ino}
        receipt = self.reg_dir / 'blob-automation-creation.json'
        receipt.write_text(json.dumps({'automation_account_id':plan.AUTOMATION, 'group_created_not_before':CREATED}))
        receipt.chmod(0o600)
        final_auto = (f'/subscriptions/{plan.SUB}/resourceGroups/rockstream-g02-automation-'
                      '757fe07d-1a3f-4a95-9ebe-af21a4e14b65/providers/Microsoft.Automation/'
                      'automationAccounts/rsg02watch757fe07d1a3')
        finalizer = {'automation_account_id':final_auto, 'principal_id':LEASE, 'runbook':'G02Final',
                     'schedule':'G02FinalOnce', 'link_id':LEASE, 'source_sha256':'a'*64,
                     'starts':'2026-11-30T16:00:00Z', 'expires':'2026-11-30T17:00:00Z',
                     'group_created':'2026-11-30T13:00:00Z', 'account_not_before':'2026-11-30T13:01:00Z'}
        identity = {**{key:finalizer[key] for key in ('automation_account_id','principal_id','runbook','schedule','link_id')},
                    'run_id':plan.RUN, 'account':config['account'],
                    'group':f"/subscriptions/{plan.SUB}/resourceGroups/{config['resource_group']}"}
        for name, value in (('config.json',config), ('finalizer-plan.json',finalizer), ('identity.json',identity)):
            path = self.owner_dir / name
            path.write_text(json.dumps(value))
            path.chmod(0o600)
        self.patches = [patch.object(plan, 'read_registration', return_value=self.registration),
                        patch.object(plan, 'render_finalizer', return_value=b'final'),
                        patch.object(plan.blob_runbook, 'render', return_value='blob source'),
                        patch.object(plan.sibling_runbook, 'render', return_value='sibling source')]
        for item in self.patches:
            item.start()
            self.addCleanup(item.stop)

    def invoke(self, lease=LEASE, created=CREATED):
        return plan.prepare(str(self.reg_dir), str(self.owner_dir), lease, created, now=lambda:NOW)

    def test_plans_exact_windows_and_source_hashes_without_exposing_lease(self):
        result = self.invoke()
        self.assertEqual(result['blob_starts'], '2026-11-30T15:00:00Z')
        self.assertEqual(result['sibling_starts'], '2026-11-30T15:35:00Z')
        blob = json.loads((self.reg_dir / 'owner-plan.json').read_text())['blob']
        sibling = json.loads((self.reg_dir / 'sibling-plan.json').read_text())
        self.assertEqual(blob['expires'], '2026-11-30T15:10:00Z')
        self.assertEqual(sibling['expires'], '2026-11-30T15:45:00Z')
        self.assertEqual(blob['source_sha256'], hashlib.sha256(b'blob source').hexdigest())
        self.assertEqual(sibling['source_sha256'], hashlib.sha256(b'sibling source').hexdigest())
        self.assertNotIn(LEASE, json.dumps(blob))
        self.assertNotIn(LEASE, json.dumps(sibling))
        self.assertNotIn(LEASE, json.dumps(result))
        self.assertEqual((self.reg_dir / 'owner-plan.json').stat().st_mode & 0o777, 0o600)
        with self.assertRaises(FileExistsError):
            self.invoke()

    def test_invalid_lease_or_automation_lifetime_creates_nothing(self):
        for lease, created in (('bad', CREATED), (LEASE, '2026-11-29T14:00:00Z')):
            with self.subTest(lease=lease), self.assertRaises(Inconclusive):
                self.invoke(lease, created)
            self.assertEqual([item.name for item in self.reg_dir.iterdir()], ['blob-automation-creation.json'])

    def test_finalizer_must_leave_two_minute_margin(self):
        file = self.owner_dir / 'finalizer-plan.json'
        value = json.loads(file.read_text())
        value['starts'] = '2026-11-30T15:46:00Z'
        file.write_text(json.dumps(value))
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual([item.name for item in self.reg_dir.iterdir()], ['blob-automation-creation.json'])


if __name__ == '__main__':
    unittest.main()
