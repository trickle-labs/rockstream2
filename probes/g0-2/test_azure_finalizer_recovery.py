import contextlib
import datetime as dt
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

import azure_finalizer_recovery as recovery
import azure_trial_bootstrap as bootstrap
from azure_preflight import Inconclusive
from test_azure_trial_bootstrap import AUTO, CREATED, NOW, PRINCIPAL, RUN, SUB, FakeArm


class RecoveryArm:
    def __init__(self, source, plan):
        self.source, self.plan = source, plan
        self.calls = []
        self.state = 'New'
        self.publish_status = 202
        self.publish_completes = True
        self.schedule_status = 201
        self.link_status = 201
        self.schedules = []
        self.links = []
        self.draft = source
        self.published = source

    def call(self, method, path, *, body=None, create=False, **kwargs):
        self.calls.append((method, path, create))
        auto = self.plan['automation_account_id']
        book = auto + '/runbooks/' + self.plan['runbook']
        suffix = '?api-version=2024-10-23'
        if method == 'GET' and path == book + suffix:
            return 200, json.dumps({'id': book, 'properties': {'state': self.state,
                'runbookType': 'Python', 'runtimeEnvironment': 'Python-3.10'}}).encode()
        if method == 'GET' and path == book + '/draft/content' + suffix:
            return 200, self.draft
        if method == 'GET' and path == book + '/content' + suffix:
            return 200, self.published
        if method == 'GET' and path == auto + '/schedules' + suffix:
            return 200, json.dumps({'value': self.schedules}).encode()
        if method == 'GET' and path == auto + '/jobSchedules' + suffix:
            return 200, json.dumps({'value': self.links}).encode()
        if method == 'POST' and path == book + '/publish' + suffix:
            if self.publish_completes:
                self.state = 'Published'
            return self.publish_status, b''
        if method == 'PUT' and '/schedules/' in path:
            return self.schedule_status, b'{}'
        if method == 'PUT' and '/jobSchedules/' in path:
            return self.link_status, b'{}'
        raise AssertionError((method, path))


class FinalizerRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=os.path.realpath('/tmp'))
        self.addCleanup(self.temp.cleanup)
        boot_arm = FakeArm()
        def role(*_):
            role = next(p.split('?')[0] for m, p, *_ in boot_arm.calls if m == 'PUT' and '/roleDefinitions/' in p)
            assignment = next(p.split('?')[0] for m, p, *_ in boot_arm.calls if m == 'PUT' and '/roleAssignments/' in p)
            return {'role_definition_id': role, 'assignment_id': assignment}
        with contextlib.redirect_stdout(io.StringIO()):
            result = bootstrap.bootstrap(SUB, AUTO, PRINCIPAL, CREATED, os.path.realpath(self.temp.name),
                boot_arm, 2_000_000, now=lambda: NOW, verify_role=role,
                verify_finalizer=lambda *_: {'valid_until': '2026-11-30T13:10:00Z'})
        self.root = Path(result['private_receipts'])
        (self.root / 'finalizer-readback.json').unlink()
        self.config = json.loads((self.root / 'config.json').read_text())
        self.plan = json.loads((self.root / 'finalizer-plan.json').read_text())
        self.identity = json.loads((self.root / 'identity.json').read_text())
        self.arm = RecoveryArm((self.root / 'finalizer.py').read_bytes(), self.plan)
        self.role = Mock(return_value={
            'role_definition_id': f"/subscriptions/{SUB}/providers/Microsoft.Authorization/roleDefinitions/{self.identity['role_definition_id']}",
            'assignment_id': self.identity['group'] + '/providers/Microsoft.Authorization/roleAssignments/' + self.identity['role_assignment_id'],
        })
        self.final = Mock(return_value={'result': 'finalizer_schedule_observed', 'valid_until': '2026-11-30T13:10:00Z'})
        self.inventory = []
        self.wrong_principal = False

    def read(self, sub, path, version):
        auto_group = AUTO.split('/providers/', 1)[0]
        if path == auto_group:
            return {'id': auto_group, 'tags': {'purpose': 'rockstream-g02-automation', 'run': RUN},
                    'properties': {'provisioningState': 'Succeeded'}}
        if path == AUTO:
            return {'id': AUTO, 'identity': {'type': 'SystemAssigned',
                    'principalId': 'wrong' if self.wrong_principal else PRINCIPAL}, 'properties': {'state': 'Ok'}}
        if path == self.identity['group']:
            return {'id': path, 'name': self.config['resource_group'], 'type': 'Microsoft.Resources/resourceGroups',
                    'location': 'norwayeast', 'tags': {'purpose': 'rockstream-g02', 'run': self.config['run_id']},
                    'properties': {'provisioningState': 'Succeeded'}}
        if path == self.identity['group'] + '/resources':
            return {'value': self.inventory}
        raise AssertionError(path)

    def invoke(self, subscription=SUB):
        return recovery.recover(str(self.root), self.arm, subscription, now=lambda: NOW, read=self.read,
                                verify_role=self.role, verify_finalizer=self.final, sleep=lambda _: None)

    def writes(self):
        return [(m, p) for m, p, _ in self.arm.calls if m in ('PUT', 'POST')]

    def test_202_publish_and_json_wrapped_draft_create_exact_frozen_jobs_once(self):
        self.arm.draft = json.dumps(self.arm.source.decode()).encode()
        self.arm.published = json.dumps(self.arm.source[:-1].decode()).encode()
        self.assertEqual(self.invoke()['result'], 'finalizer_schedule_observed')
        self.assertEqual([m for m, _ in self.writes()], ['POST', 'PUT', 'PUT'])
        self.assertTrue(all(flag for m, _, flag in self.arm.calls if m == 'PUT'))
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(len(self.writes()), 3)

    def test_bad_draft_live_identity_and_nonempty_group_refuse_without_mutation(self):
        for fault in ('draft', 'principal', 'group', 'subscription'):
            with self.subTest(fault=fault):
                self.arm.draft = b'other source' if fault == 'draft' else self.arm.source
                self.wrong_principal = fault == 'principal'
                self.inventory = [{'id': 'unexpected'}] if fault == 'group' else []
                with self.assertRaises(Inconclusive):
                    self.invoke(subscription='other' if fault == 'subscription' else SUB)
                self.assertEqual(self.writes(), [])
                self.assertFalse((self.root / 'recovery-attempt.json').exists())

    def test_existing_link_refuses_without_publish(self):
        self.arm.links = [{'id': AUTO + '/jobSchedules/2f4d8f35-ecd5-44ee-a019-2382fec58fb7',
                           'properties': {'jobScheduleId': '2f4d8f35-ecd5-44ee-a019-2382fec58fb7',
                           'runbook': {'name': self.plan['runbook']},
                           'schedule': {'name': 'different'}}}]
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(self.writes(), [])

    def test_documented_existing_job_links_without_name_are_checked_by_id(self):
        identifier = '2f4d8f35-ecd5-44ee-a019-2382fec58fb7'
        self.arm.links = [{'id': AUTO + '/jobSchedules/' + identifier,
                           'properties': {'jobScheduleId': identifier, 'runbook': {'name': 'OtherBook'},
                                          'schedule': {'name': 'OtherSchedule'}}}]
        self.assertEqual(self.invoke()['result'], 'finalizer_schedule_observed')

    def test_job_link_id_must_belong_to_same_automation_account(self):
        self.arm.links = [{'id': AUTO + '/other/2f4d8f35-ecd5-44ee-a019-2382fec58fb7',
                           'properties': {'jobScheduleId': '2f4d8f35-ecd5-44ee-a019-2382fec58fb7',
                                          'runbook': {'name': 'OtherBook'}, 'schedule': {'name': 'OtherSchedule'}}}]
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(self.writes(), [])

    def test_duplicate_or_inconsistent_job_link_id_refuses(self):
        for identifier, claimed in ((self.plan['link_id'], self.plan['link_id']),
                                    ('2f4d8f35-ecd5-44ee-a019-2382fec58fb7', self.plan['link_id'])):
            with self.subTest(identifier=identifier):
                self.arm.links = [{'id': AUTO + '/jobSchedules/' + identifier,
                                   'properties': {'jobScheduleId': claimed, 'runbook': {'name': 'OtherBook'},
                                                  'schedule': {'name': 'OtherSchedule'}}}]
                with self.assertRaises(Inconclusive):
                    self.invoke()
                self.assertEqual(self.writes(), [])

    def test_publish_not_observed_prevents_schedule_and_retry(self):
        self.arm.publish_completes = False
        with self.assertRaises(ValueError):
            self.invoke()
        self.assertEqual([m for m, _ in self.writes()], ['POST'])
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(len(self.writes()), 1)

    def test_schedule_update_status_stops_without_linking(self):
        self.arm.schedule_status = 200
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(len(self.writes()), 2)
        self.assertTrue((self.root / 'recovery-attempt.json').exists())

    def test_link_failure_leaves_partial_state_and_cannot_be_replayed(self):
        self.arm.link_status = 500
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(len(self.writes()), 3)
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertEqual(len(self.writes()), 3)

    def test_schedule_delay_cannot_link_after_lead_time_expires(self):
        current = [NOW]
        call = self.arm.call
        def delay(method, path, **kwargs):
            response = call(method, path, **kwargs)
            if method == 'PUT' and '/schedules/' in path:
                current[0] = recovery.timestamp(self.plan['starts']) - dt.timedelta(minutes=4)
            return response
        self.arm.call = delay
        with self.assertRaises(Inconclusive):
            recovery.recover(str(self.root), self.arm, SUB, now=lambda: current[0], read=self.read,
                             verify_role=self.role, verify_finalizer=self.final, sleep=lambda _: None)
        self.assertEqual([m for m, _ in self.writes()], ['POST', 'PUT'])

    def test_source_normalization_is_exact_and_rejects_malformed(self):
        source = b'first\nsecond\n'
        for raw in (source, source[:-1], json.dumps(source.decode()).encode(), json.dumps(source[:-1].decode()).encode()):
            self.assertTrue(recovery.matches_source(raw, source))
        for raw in (b'first\r\nsecond\n', b'first\nsecond\n\n', b'"first', b'{}'):
            self.assertFalse(recovery.matches_source(raw, source))


if __name__ == '__main__':
    unittest.main()
