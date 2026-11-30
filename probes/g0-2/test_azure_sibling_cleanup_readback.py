import copy
import datetime as dt
import hashlib
import unittest
from unittest.mock import patch

import azure_sibling_cleanup_readback as check
from azure_preflight import Inconclusive
from test_watchdog_schedule import LEASE, RUN, fixture, stamp

NOW = dt.datetime(2026, 11, 30, 15, tzinfo=dt.timezone.utc)
AUTOMATION_RUN = "757fe07d-1a3f-4a95-9ebe-af21a4e14b65"
PRINCIPAL = "c99e4c1c-9b42-4198-a537-34fc5992e5dc"
LINK = "6971263c-ee8c-40eb-88b1-b4c9c2075986"


class SiblingScheduleTests(unittest.TestCase):
    def setUp(self):
        config, _ = fixture(NOW)
        config['max_snapshot_age_seconds'] = 600
        self.reg = {"config": config, "deadline": stamp(NOW + dt.timedelta(minutes=10)),
                    "lease_id": LEASE, "registered_at": stamp(NOW - dt.timedelta(minutes=1))}
        self.account = (f"/subscriptions/{config['subscription_id']}/resourceGroups/rockstream-g02-automation-"
                        f"{AUTOMATION_RUN}/providers/Microsoft.Automation/automationAccounts/rsg02watch757fe07d1a3")
        self.plan = {"blob": {"automation_account_id": self.account, "principal_id": PRINCIPAL,
                              "expires": stamp(NOW + dt.timedelta(minutes=12))},
                     "finalizer": {"starts": stamp(NOW + dt.timedelta(minutes=30))}}
        self.sibling = {"automation_account_id": self.account, "principal_id": PRINCIPAL,
                        "runbook": "G02Sibling", "schedule": "G02SiblingOnce", "link_id": LINK,
                        "starts": stamp(NOW + dt.timedelta(minutes=15)), "expires": stamp(NOW + dt.timedelta(minutes=20)),
                        "source_sha256": ""}
        source = check.render(self.reg, self.plan['finalizer'], self.sibling['starts'], self.sibling['expires'], LEASE)
        self.sibling['source_sha256'] = hashlib.sha256(source.encode()).hexdigest()
        self.asset = self.account + '/variables/rockstream-g02-control-lease-' + RUN

    def invoke(self, sibling=None):
        return check.observe(self.reg, self.plan, sibling or self.sibling, LEASE, {}, lambda: NOW)

    def test_verifies_independent_schedule_source_role_and_asset(self):
        with patch('azure_sibling_cleanup_readback.readback', return_value={'valid_until':stamp(NOW+dt.timedelta(minutes=5))}), \
             patch('azure_sibling_cleanup_readback.observe_cleanup_authorization', return_value={'checked':True}), \
             patch('azure_sibling_cleanup_readback.verify_lease_probe', return_value={'finished_at':stamp(NOW)}), \
             patch('azure_sibling_cleanup_readback.verify_live_leases', return_value={'checked':True}), \
             patch('azure_sibling_cleanup_readback.verify_job', return_value={'checked':True}) as job, \
             patch('azure_sibling_cleanup_readback.check_assignment', return_value={'scoped':True}) as role, \
             patch('azure_sibling_cleanup_readback.fetch', return_value={'id':self.asset,'properties':{'isEncrypted':True}}):
            result = self.invoke()
        self.assertEqual(result['result'], 'sibling_schedule_observed')
        self.assertEqual(job.call_args.args[-1], NOW + dt.timedelta(minutes=15))
        self.assertIn('/containers/rockstream-g02-control-', role.call_args.args[2])
        self.assertEqual(role.call_args.args[-1], check.DATA_ACTIONS)
        self.assertNotIn(LEASE, str(result))

    def test_rejects_wrong_principal_hash_and_schedule(self):
        for key, value in [('principal_id', 'wrong'), ('source_sha256', '0'*64),
                           ('starts', stamp(NOW + dt.timedelta(minutes=12)))]:
            sibling = {**self.sibling, key:value}
            with self.subTest(key=key), self.assertRaises((Inconclusive, ValueError)):
                self.invoke(sibling)

    def test_live_probe_binds_both_assets_executed_source_and_result(self):
        source = check.render_lease_probe(self.reg, LEASE).encode()
        self.assertNotIn(LEASE.encode(), source)
        probe = {'runbook':'G02LeaseProbe', 'job_id':LINK, 'source_sha256':hashlib.sha256(source).hexdigest()}
        book = self.account + '/runbooks/' + probe['runbook']
        job = self.account + '/jobs/' + LINK
        values = {book:{'id':book,'properties':{'state':'Published','runbookType':'Python',
                                                'runtimeEnvironment':'Python-3.10'}},
                  job:{'id':job,'properties':{'status':'Completed','runbook':{'name':probe['runbook']},
                                               'jobId':LINK,'startTime':stamp(NOW-dt.timedelta(seconds=20)),
                                               'endTime':stamp(NOW-dt.timedelta(seconds=10))}},
                  job+'/runbookContent':source,
                  job+'/output':b'{"result":"cleanup_leases_verified"}'}
        def fetch(_subscription, path, *args, **kwargs):
            return values[path]
        with patch('azure_sibling_cleanup_readback.fetch', side_effect=fetch):
            result = check.verify_lease_probe(self.reg, self.sibling, LEASE, probe, lambda: NOW)
            self.assertEqual(result['job_id'], LINK)
            values[job+'/output'] = b'{"result":"inconclusive"}'
            with self.assertRaises(Inconclusive):
                check.verify_lease_probe(self.reg, self.sibling, LEASE, probe, lambda: NOW)
            values[job+'/output'] = b'{"result":"cleanup_leases_verified"}'
            values[job+'/runbookContent'] = b'print("unrelated")'
            with self.assertRaises(Inconclusive):
                check.verify_lease_probe(self.reg, self.sibling, LEASE, probe, lambda: NOW)

    def test_live_lease_identity_is_checked_for_both_containers(self):
        def fetch(_subscription, path, *args):
            return {'id':path,'properties':{'leaseStatus':'Locked','leaseState':'Leased','leaseDuration':'Infinite'}}
        with patch('azure_sibling_cleanup_readback.read_cli_bytes', return_value=b'private-token'), \
             patch('azure_sibling_cleanup_readback.fetch', side_effect=fetch), \
             patch('azure_sibling_cleanup_readback.request', side_effect=[(200,None,LINK,b''),(200,None,LINK,b''),
                 (200,None,LINK,b'<EnumerationResults><Blobs/><NextMarker/></EnumerationResults>')]) as head:
            result = check.verify_live_leases(self.reg, LEASE)
        self.assertEqual(set(result), {'target','sibling'})
        self.assertEqual(head.call_count, 3)
        self.assertEqual(result['sibling']['empty_list_request_id'], LINK)
        self.assertNotIn(LEASE, str(result))
        for code in (403, 404, 412):
            with self.subTest(code=code), patch('azure_sibling_cleanup_readback.read_cli_bytes', return_value=b'private-token'), \
                 patch('azure_sibling_cleanup_readback.fetch', side_effect=fetch), \
                 patch('azure_sibling_cleanup_readback.request', return_value=(code,None,LINK,b'')):
                with self.assertRaisesRegex(Inconclusive, 'does not match'):
                    check.verify_live_leases(self.reg, LEASE)
        with patch('azure_sibling_cleanup_readback.read_cli_bytes', return_value=b'private-token'), \
             patch('azure_sibling_cleanup_readback.fetch', side_effect=fetch), \
             patch('azure_sibling_cleanup_readback.request', side_effect=[(200,None,LINK,b''),(200,None,LINK,b''),
                 (200,None,LINK,b'<EnumerationResults><Blobs><Blob/></Blobs><NextMarker/></EnumerationResults>')]):
            with self.assertRaisesRegex(Inconclusive, 'not proven empty'):
                check.verify_live_leases(self.reg, LEASE)


if __name__ == '__main__':
    unittest.main()
