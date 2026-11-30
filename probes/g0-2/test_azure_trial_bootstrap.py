import contextlib
import datetime as dt
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import azure_trial_bootstrap as boot
from azure_preflight import Inconclusive

SUB = 'f8630753-f67d-4346-85ea-086f6f825ba4'
PRINCIPAL = '79265984-3587-4885-86d1-29e7209a6640'
RUN = '757fe07d-1a3f-4a95-9ebe-af21a4e14b65'
AUTO = f'/subscriptions/{SUB}/resourceGroups/rockstream-g02-automation-{RUN}/providers/Microsoft.Automation/automationAccounts/rsg02watch757fe07d1a3'
NOW = dt.datetime(2026, 11, 30, 13, tzinfo=dt.timezone.utc)
CREATED = '2026-11-29T19:42:00Z'


class FakeArm:
    def __init__(self):
        self.calls = []
        self.source = None
        self.existing = False
        self.group_status = 201
        self.wrong_identity = False

    def call(self, method, path, *, body=None, content_type='application/json', create=False, with_location=False):
        self.calls.append((method, path, body, create))
        group = AUTO.split('/providers/', 1)[0]
        if method == 'GET' and path == group + '?api-version=2021-04-01':
            value = {'id':group,'tags':{'purpose':'rockstream-g02-automation','run':RUN}, 'properties':{'provisioningState':'Succeeded'}}
            return 200, json.dumps(value).encode()
        if method == 'GET' and path == AUTO + '?api-version=2024-10-23':
            value = {'id':AUTO,'identity':{'type':'SystemAssigned','principalId': 'wrong' if self.wrong_identity else PRINCIPAL},
                     'properties':{'state':'Ok','creationTime':'2026-11-29T19:42:15Z'}}
            return 200, json.dumps(value).encode()
        if method == 'GET' and ('/runbooks?' in path or '/schedules?' in path):
            return 200, b'{"value":[]}'
        if method == 'GET' and '/resourceGroups/rockstream-g02-' in path and '/providers/' not in path:
            return (200, b'{}') if self.existing else (404, b'{"error":{"code":"ResourceGroupNotFound"}}')
        if method == 'PUT' and '/resourceGroups/rockstream-g02-' in path and '/providers/' not in path:
            return self.group_status, json.dumps({'id':path.split('?')[0], **body}).encode()
        if path.endswith('/draft/content?api-version=2024-10-23') and method == 'PUT':
            self.source = body
            return (200, b'', None) if with_location else (200, b'')
        if method == 'GET' and ('/draft/content?' in path or '/content?' in path):
            return 200, self.source[:-1]
        if method == 'POST' and '/publish?' in path:
            return (200, b'', None) if with_location else (200, b'')
        if method == 'PUT':
            return 201, b'{}'
        raise AssertionError((method, path))


class BootstrapTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=os.path.realpath('/tmp'))
        self.addCleanup(self.tmp.cleanup)
        self.parent = os.path.realpath(self.tmp.name)
        self.arm = FakeArm()
        self.role = Mock(side_effect=self.verified_role)
        self.finalizer = Mock(return_value={'result':'finalizer_schedule_observed','valid_until':'2026-11-30T13:10:00Z'})

    def verified_role(self, *_args):
        role = next(path.split('?')[0] for method, path, *_ in self.arm.calls if method == 'PUT' and '/roleDefinitions/' in path)
        assignment = next(path.split('?')[0] for method, path, *_ in self.arm.calls if method == 'PUT' and '/roleAssignments/' in path)
        return {'role_definition_id':role, 'assignment_id':assignment}

    def invoke(self, automation=AUTO, created=CREATED):
        with contextlib.redirect_stdout(io.StringIO()):
            return boot.bootstrap(SUB, automation, PRINCIPAL, created, self.parent, self.arm, 2_000_000,
                                  now=lambda:NOW, verify_role=self.role, verify_finalizer=self.finalizer)

    def test_creates_only_new_group_and_matching_finalizer_with_receipts(self):
        result = self.invoke()
        path = Path(result['private_receipts'])
        identity = json.loads((path/'identity.json').read_text())
        config = json.loads((path/'config.json').read_text())
        plan = json.loads((path/'finalizer-plan.json').read_text())
        self.assertEqual(result['result'], 'finalizer_schedule_observed')
        self.assertEqual(identity['run_id'], config['run_id'])
        self.assertEqual(config['resource_group'], 'rockstream-g02-'+identity['run_id'])
        self.assertEqual(plan['principal_id'], PRINCIPAL)
        self.assertEqual((path/'group-creation.json').stat().st_mode & 0o777, 0o600)
        self.assertEqual(json.loads((path/'group-creation.json').read_text())['status'], 201)
        self.assertTrue(all(create for method, path, body, create in self.arm.calls
                            if method == 'PUT' and '/draft/content?' not in path))
        self.role.assert_called_once()
        self.finalizer.assert_called_once()

    def test_existing_group_or_wrong_automation_stops_before_mutation(self):
        for name in ('existing', 'wrong_identity'):
            arm = FakeArm()
            setattr(arm, name, True)
            with self.subTest(name=name), contextlib.redirect_stdout(io.StringIO()), self.assertRaises(Inconclusive):
                boot.bootstrap(SUB, AUTO, PRINCIPAL, CREATED, self.parent, arm, 2_000_000, now=lambda:NOW,
                               verify_role=self.role, verify_finalizer=self.finalizer)
            self.assertFalse(any(method in ('PUT', 'POST') for method, *_ in arm.calls))

    def test_unverified_group_create_never_creates_role(self):
        self.arm.group_status = 200
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertFalse(any('/roleDefinitions/' in path for _, path, *_ in self.arm.calls))

    def test_expired_automation_lifetime_stops_before_any_request(self):
        with self.assertRaises(Inconclusive):
            self.invoke(created='2026-11-29T13:00:00Z')
        self.assertEqual(self.arm.calls, [])

    def test_creation_bound_later_than_provider_creation_stops_before_mutation(self):
        with self.assertRaises(Inconclusive):
            self.invoke(created='2026-11-29T19:43:00Z')
        self.assertFalse(any(method in ('PUT', 'POST') for method, *_ in self.arm.calls))

    def test_wrong_role_readback_stops_before_runbook_creation(self):
        self.role.side_effect = None
        self.role.return_value = {'role_definition_id':'wrong','assignment_id':'wrong'}
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertFalse(any(method == 'PUT' and '/runbooks/' in path for method, path, *_ in self.arm.calls))

    def test_async_status_is_polled_without_repeating_mutation(self):
        path = AUTO + '/runbooks/G02Test/draft/content'
        location = 'https://management.azure.com' + path + '/operationResults/6971263c-ee8c-40eb-88b1-b4c9c2075986?api-version=2024-10-23'
        arm = Mock()
        arm.call.side_effect = [(202, b''), (200, b'')]
        boot.finish_operation(arm, 202, location, path, sleep=lambda _:None)
        self.assertEqual([call.args[0] for call in arm.call.call_args_list], ['GET', 'GET'])
        arm.call.reset_mock()
        with self.assertRaises(Inconclusive):
            boot.finish_operation(arm, 202, location.replace('management.azure.com', 'evil.example'), path, sleep=lambda _:None)
        arm.call.assert_not_called()
        with self.assertRaises(Inconclusive):
            boot.finish_operation(arm, 202, location.replace(SUB, '00000000-0000-0000-0000-000000000000'), path, sleep=lambda _:None)
        arm.call.assert_not_called()

    def test_failed_runbook_creation_reports_fixed_stage_without_exception_details(self):
        original = self.arm.call
        def fail_runbook(method, path, **kwargs):
            if method == 'PUT' and '/runbooks/' in path:
                return 403, b'secret-must-not-be-reported'
            return original(method, path, **kwargs)
        self.arm.call = fail_runbook
        stages = []
        with contextlib.redirect_stdout(io.StringIO()), self.assertRaises(Inconclusive):
            boot.bootstrap(SUB, AUTO, PRINCIPAL, CREATED, self.parent, self.arm, 2_000_000,
                           now=lambda: NOW, verify_role=self.role, verify_finalizer=self.finalizer,
                           mark_stage=stages.append)
        self.assertEqual(stages[-1], 'runbook_create')

    def test_cli_emits_stage_without_exception_message(self):
        def fail(*args, mark_stage, **kwargs):
            mark_stage('draft_upload')
            raise RuntimeError('secret-must-not-be-reported')
        argv = ['bootstrap', SUB, AUTO, PRINCIPAL, CREATED, self.parent, '2000000']
        output = io.StringIO()
        with patch('sys.argv', argv), patch.object(boot, 'auth_token', return_value='token'), \
             patch.object(boot, 'bootstrap', side_effect=fail), contextlib.redirect_stdout(output):
            self.assertEqual(boot.main(), 2)
        result = json.loads(output.getvalue())
        self.assertEqual(result['stage'], 'draft_upload')
        self.assertNotIn('secret-must-not-be-reported', output.getvalue())



if __name__ == '__main__':
    unittest.main()
