import contextlib
import copy
import datetime as dt
import hashlib
import io
import json
import os
import unittest
from unittest.mock import patch

import azure_containment_evidence as containment
import test_azure_schedule_readback as schedule
from azure_preflight import Inconclusive, timestamp, validate_config
from test_watchdog_schedule import RUN, stamp
from worker_allotments import _encoded

REQUEST = "6a348c00-3c27-4f3a-ab7a-7404190c7c69"
OTHER = "9a65bc6e-a06d-4e02-94f3-dba59896e832"


class ContainmentEvidenceTests(unittest.TestCase):
    def test_sibling_job_requires_bound_source_success_and_timing(self):
        scheduled = self.finalizer_start - dt.timedelta(minutes=3)
        elapsed = scheduled - dt.datetime.min.replace(tzinfo=dt.timezone.utc)
        ticks = (elapsed.days * 86400 + elapsed.seconds) * 10_000_000
        guard = {"sibling": {"link_id": "/jobschedules/" + OTHER, "starts": stamp(scheduled),
                              "expires": stamp(scheduled + dt.timedelta(minutes=1)), "source_sha256": "a" * 64}}
        result = {"job_name": f"SCH_{OTHER}_{REQUEST}_{ticks}", "job_id": REQUEST,
                  "start": stamp(scheduled), "end": stamp(scheduled + dt.timedelta(seconds=45)),
                  "source_sha256": "a" * 64, "result": "sibling_absence_observed",
                  "head_id": REQUEST, "list_id": REQUEST, "delete_id": REQUEST, "verify_id": REQUEST}
        control = scheduled - dt.timedelta(minutes=1)
        containment.check_sibling_job(result, guard, control, self.finalizer_start)
        for key, value in (("result", "inconclusive"), ("source_sha256", "b" * 64),
                           ("verify_id", "invalid"), ("end", stamp(scheduled + dt.timedelta(seconds=29))),
                           ("job_name", "wrong")):
            with self.subTest(key=key), self.assertRaises(Inconclusive):
                containment.check_sibling_job({**result, key: value}, guard, control, self.finalizer_start)

    def test_sibling_job_checks_executed_source_without_lease(self):
        scheduled = self.finalizer_start - dt.timedelta(minutes=3)
        sibling = {**self.plan["blob"], "starts": stamp(scheduled),
                   "expires": stamp(scheduled + dt.timedelta(minutes=1)),
                   "source_sha256": hashlib.sha256(b"source\n").hexdigest()}
        account = sibling["automation_account_id"]
        guard = {"sibling": {"automation_account_id": account,
                            "runbook_id": account + "/runbooks/" + sibling["runbook"],
                            "schedule_id": account + "/schedules/" + sibling["schedule"],
                            "link_id": account + "/jobSchedules/" + sibling["link_id"],
                            **{key: sibling[key] for key in ("principal_id", "source_sha256", "starts", "expires")}}}
        elapsed = scheduled - dt.datetime.min.replace(tzinfo=dt.timezone.utc)
        ticks = (elapsed.days * 86400 + elapsed.seconds) * 10_000_000
        name = f"SCH_{sibling['link_id']}_{REQUEST}_{ticks}"
        evidence = {"job_name": name, "job_id": REQUEST, "start": stamp(scheduled),
                    "end": stamp(scheduled + dt.timedelta(seconds=45))}
        output = {"result": "sibling_absence_observed", **dict.fromkeys(("head_id", "list_id", "delete_id", "verify_id"), REQUEST)}
        with patch("azure_containment_evidence.fetch", return_value=b"source"), \
             patch("azure_containment_evidence.completed_job", return_value=(evidence, output)) as completed:
            result = containment.observe_sibling_job(self.registration, self.plan, guard, sibling, name,
                                                      scheduled - dt.timedelta(minutes=1), lambda: self.now)
        self.assertEqual(result["result"], "sibling_absence_observed")
        self.assertEqual(completed.call_args.args[5], b"source\n")
        with patch("azure_containment_evidence.fetch", return_value=b"source\n"), \
             patch("azure_containment_evidence.completed_job", return_value=(evidence, {**output, "result": "inconclusive"})):
            with self.assertRaises(Inconclusive):
                containment.observe_sibling_job(self.registration, self.plan, guard, sibling, name,
                                                 scheduled - dt.timedelta(minutes=1), lambda: self.now)
        wrong = {**guard, "sibling": {**guard["sibling"], "link_id": account + "/jobSchedules/" + OTHER}}
        with patch("azure_containment_evidence.completed_job") as completed:
            with self.assertRaises(Inconclusive):
                containment.observe_sibling_job(self.registration, self.plan, wrong, sibling, name,
                                                 scheduled - dt.timedelta(minutes=1), lambda: self.now)
            completed.assert_not_called()
        with patch("azure_containment_evidence.fetch", return_value=b"wrong source"), \
             patch("azure_containment_evidence.completed_job") as completed:
            with self.assertRaisesRegex(Inconclusive, "source differs"):
                containment.observe_sibling_job(self.registration, self.plan, guard, sibling, name,
                                                 scheduled - dt.timedelta(minutes=1), lambda: self.now)
            completed.assert_not_called()

    def test_sibling_guard_binds_scope_timing_and_lease_probe(self):
        config = self.registration['config']
        plan = copy.deepcopy(self.plan)
        plan['blob']['expires'] = stamp(self.now + dt.timedelta(minutes=1))
        plan['finalizer']['starts'] = stamp(self.now + dt.timedelta(minutes=30))
        account = plan['blob']['automation_account_id']
        control = containment.validate_config(config)['account'] + '/blobServices/default/containers/rockstream-g02-control-' + RUN.replace('-', '')[:8]
        guard = {'result':'sibling_schedule_observed', 'run_id':RUN, 'observed_at':stamp(self.now),
                 'valid_until':stamp(self.now+dt.timedelta(minutes=2)),
                 'sibling':{'automation_account_id':account, 'principal_id':plan['blob']['principal_id'],
                            'starts':stamp(self.now+dt.timedelta(minutes=5)), 'expires':stamp(self.now+dt.timedelta(minutes=10)),
                            'source_sha256':'a'*64},
                 'assignment':{'scope':control, 'principal_id':plan['blob']['principal_id'],
                               'actions':['Microsoft.Storage/storageAccounts/blobServices/containers/read',
                                          'Microsoft.Storage/storageAccounts/blobServices/containers/delete'],
                               'data_actions':['Microsoft.Storage/storageAccounts/blobServices/containers/blobs/read']},
                 'lease_asset':account+'/variables/rockstream-g02-control-lease-'+RUN,
                 'live_leases':{'target':{'status':200,'request_id':REQUEST},
                                'sibling':{'status':200,'request_id':OTHER,'empty_list_request_id':REQUEST}},
                 'lease_probe':{'job_id':REQUEST,'source_sha256':'b'*64,'finished_at':stamp(self.now)}}
        containment.check_sibling_cleanup_guard(guard, self.registration, plan, self.now)
        for key, value in [('run_id', OTHER), ('valid_until', stamp(self.now)), ('lease_asset', account+'/variables/wrong')]:
            with self.subTest(key=key), self.assertRaises(Inconclusive):
                containment.check_sibling_cleanup_guard({**guard, key:value}, self.registration, plan, self.now)
        for leases in ({}, {'target':{'status':200,'request_id':REQUEST}},
                       {'target':{'status':403,'request_id':REQUEST},'sibling':{'status':200,'request_id':OTHER}},
                       {'target':{'status':200,'request_id':'bad'},'sibling':{'status':200,'request_id':OTHER}}):
            with self.subTest(leases=leases), self.assertRaises(Inconclusive):
                containment.check_sibling_cleanup_guard({**guard, 'live_leases':leases}, self.registration, plan, self.now)

    def test_trial_observation_requires_effective_false_and_provider_ids(self):
        observed = {"status": 200, "request_id": REQUEST, "client_request_id": OTHER,
                    "container_immutability": False, "account_immutability": "unknown"}
        containment.check_trial_observation(observed)
        for key, bad in (("status", 403), ("request_id", None), ("client_request_id", "bad"),
                         ("container_immutability", True), ("account_immutability", False)):
            with self.subTest(key=key), self.assertRaises(Inconclusive):
                containment.check_trial_observation({**observed, key: bad})

    def test_version_two_trial_without_head_evidence_is_not_accepted(self):
        descriptor = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            with self.assertRaises(Inconclusive):
                containment.verified_witnesses(descriptor, {**self.registration, "version": 2}, self.plan)
        finally:
            os.close(descriptor)

    def setUp(self):
        fixture = schedule.AzureScheduleReadbackTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.directory = fixture.directory
        self.registration = fixture.registration
        self.config = self.registration["config"]
        self.plan = fixture.plan
        self.primary = self.config["primary_blob_endpoint"]
        self.finalizer_start = timestamp(self.plan["finalizer"]["starts"])
        self.now = self.finalizer_start + dt.timedelta(minutes=2)
        self.job_name = f"SCH_{self.plan['finalizer']['link_id']}_{OTHER}_639315821400000000"
        blob_start = timestamp(self.registration["deadline"])
        blob_job = {
            "job_name": f"SCH_{self.plan['blob']['link_id']}_{OTHER}_639315817800000000",
            "job_id": REQUEST, "start": stamp(blob_start + dt.timedelta(seconds=3)),
            "end": stamp(blob_start + dt.timedelta(seconds=45)),
            **dict.fromkeys(("delete_request_id", "delete_client_request_id", "verification_request_id"), REQUEST),
        }
        binding = {
            key + "_sha256": hashlib.sha256(_encoded(value)).hexdigest()
            for key, value in (("registration", self.registration), ("plan", self.plan))
        }
        positive = {"run_id": RUN, "primary_endpoint": self.primary}
        self.records = {
            "cutoff-before": {**positive, "result": "before_witness_observed",
                              "observed_at": stamp(blob_start - dt.timedelta(minutes=2)),
                              "write": self.receipt(201), "read": self.receipt(200)},
            "cutoff-after": {**positive, "result": "cutoff_witness_observed",
                             "observed_at": stamp(blob_start + dt.timedelta(minutes=1)),
                             "read": self.receipt(404), "late_write": self.receipt(404), "cutoff_job": blob_job},
            "sibling-after": {**positive, "result": "sibling_after_observed", "binding": binding,
                              "observed_at": stamp(blob_start + dt.timedelta(minutes=2)),
                              "sibling": "rockstream-g02-control-" + RUN[:8],
                              "observation": {**self.receipt(200), "etag_sha256": "a" * 64},
                              "cutoff_job": blob_job},
        }
        self.records["sibling-after"]["target_witness_sha256"] = {
            phase: hashlib.sha256(_encoded(self.records[phase])).hexdigest()
            for phase in ("cutoff-before", "cutoff-after")
        }
        for name in self.records:
            self.write(name, self.records[name])
        account = validate_config(self.config)["account"]
        self.arm = {
            "result": "finalizer_absence_observed", "evidence_scope": "arm_absence_only",
            "run_id": RUN, "account_id": account, "group_id": account.split("/providers/", 1)[0],
            "finalizer_job": {
                "job_name": self.job_name, "job_id": REQUEST, "delete_status": 202, "delete_request_id": REQUEST,
                "start": stamp(self.finalizer_start + dt.timedelta(seconds=3)),
                "end": stamp(self.finalizer_start + dt.timedelta(seconds=30)),
            },
            "group_lookup": {**self.receipt(404), "absence_code": "ResourceGroupNotFound"},
            "account_lookup": {**self.receipt(404), "absence_code": "ResourceNotFound"},
            "observed_at": stamp(self.finalizer_start + dt.timedelta(minutes=1)),
        }
        patcher = patch("azure_containment_evidence.observe", return_value=self.arm)
        self.observe = patcher.start()
        self.addCleanup(patcher.stop)
        self.report_path = self.directory / f"{RUN}.containment.json"

    def receipt(self, status):
        return {"status": status, "request_id": REQUEST, "client_request_id": OTHER,
                "container_not_found": status == 404}

    def write(self, phase, record):
        target = self.directory / f"{RUN}.{phase}.json"
        target.write_bytes(_encoded(record))
        target.chmod(0o600)

    def invoke(self, *, plan=None, job_name=None):
        return containment.compose(str(self.directory), RUN, plan or self.plan,
                                   job_name or self.job_name, lambda: self.now)

    def test_links_complete_records_and_observes_exact_finalizer_once(self):
        report = self.invoke()
        self.assertEqual(report["result"], "containment_observed")
        self.assertEqual(report["evidence_scope"], "disposable_trial_containment")
        self.assertEqual(report["finalizer"], self.arm)
        self.assertEqual(report["witness_sha256"],
                         {name: hashlib.sha256(_encoded(data)).hexdigest() for name, data in self.records.items()})
        self.assertEqual(self.report_path.read_bytes(), _encoded(report))
        self.assertEqual(self.report_path.stat().st_mode & 0o777, 0o600)
        call = self.observe.call_args.args
        self.assertEqual(call[:3], (self.config, self.plan["finalizer"], self.job_name))
        with self.assertRaisesRegex(Inconclusive, "already recorded"):
            self.invoke()
        self.observe.assert_called_once()

    def test_bad_run_plan_sibling_job_or_timing_refuse_before_live_reads(self):
        before = self.records["cutoff-before"]
        after = self.records["cutoff-after"]
        sibling = self.records["sibling-after"]
        for phase, mutant in (
            ("cutoff-before", {**before, "run_id": OTHER}),
            ("cutoff-after", {**after, "primary_endpoint": "https://somewhere.invalid/"}),
            ("cutoff-after", {**after, "late_write": self.receipt(403)}),
            ("sibling-after", {**sibling, "binding": {**sibling["binding"], "plan_sha256": "b" * 64}}),
            ("sibling-after", {**sibling, "cutoff_job": {**sibling["cutoff_job"], "job_id": OTHER}}),
            ("sibling-after", {**sibling, "observed_at": stamp(self.finalizer_start)}),
        ):
            with self.subTest(phase=phase, mutant=mutant):
                self.write(phase, mutant)
                with self.assertRaises(Inconclusive):
                    self.invoke()
                self.write(phase, self.records[phase])

        changed_plan = copy.deepcopy(self.plan)
        changed_plan["finalizer"]["expires"] = stamp(self.finalizer_start + dt.timedelta(hours=1))
        with self.assertRaises(Inconclusive):
            self.invoke(plan=changed_plan)
        with self.assertRaises(Inconclusive):
            self.invoke(job_name=self.job_name.replace(self.plan["finalizer"]["link_id"], self.plan["blob"]["link_id"]))
        self.now = self.finalizer_start
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.observe.assert_not_called()
        self.assertFalse(self.report_path.exists())

    def test_same_run_target_receipt_swap_is_rejected_before_finalizer(self):
        for phase, operation in (("cutoff-before", "read"), ("cutoff-after", "late_write")):
            with self.subTest(phase=phase):
                record = copy.deepcopy(self.records[phase])
                record[operation]["request_id"] = OTHER
                self.write(phase, record)
                with self.assertRaisesRegex(Inconclusive, "target witness receipts changed"):
                    self.invoke()
                self.write(phase, self.records[phase])
        self.observe.assert_not_called()
        self.assertFalse(self.report_path.exists())

    def test_result_only_and_symlinked_records_are_refused_without_live_reads(self):
        phase = "cutoff-before"
        before = self.records[phase]
        self.write(phase, {key: before[key] for key in ("run_id", "result", "primary_endpoint", "observed_at")})
        with self.assertRaises(Inconclusive):
            self.invoke()
        original = self.directory / f"{RUN}.{phase}.json"
        moved = self.directory / "untrusted.json"
        original.rename(moved)
        original.symlink_to(moved)
        with self.assertRaises(OSError):
            self.invoke()
        self.observe.assert_not_called()

    def test_inconclusive_or_conflicting_finalizer_never_creates_positive_record(self):
        for mutation in (
            {"result": "inconclusive"}, {"group_id": self.arm["group_id"] + "-sibling"},
            {"finalizer_job": {**self.arm["finalizer_job"], "job_name": OTHER}},
            {"finalizer_job": {**self.arm["finalizer_job"], "end": self.plan["finalizer"]["expires"]}},
            {"group_lookup": {**self.arm["group_lookup"], "absence_code": "ResourceNotFound"}},
            {"account_lookup": {**self.arm["account_lookup"], "status": 403}},
            {"observed_at": stamp(self.now + dt.timedelta(minutes=1))},
        ):
            with self.subTest(mutation=mutation):
                self.observe.return_value = {**self.arm, **mutation}
                with self.assertRaises(Inconclusive):
                    self.invoke()
                self.assertFalse(self.report_path.exists())

    def test_cli_failure_prints_only_scoped_diagnostic(self):
        plan = self.directory / "plan.json"
        plan.write_text(json.dumps(self.plan))
        self.observe.return_value = {"result": "inconclusive", "unexpected_provider_bytes": "private-sample"}
        with patch("sys.argv", ["azure_containment_evidence.py", str(self.directory), RUN, str(plan), self.job_name]), \
                contextlib.redirect_stdout(io.StringIO()) as stdout:
            self.assertEqual(containment.main(), 2)
        self.assertEqual(json.loads(stdout.getvalue()), {
            "result": "inconclusive", "run_id": RUN, "reason": "typed ARM absence is inconclusive",
        })
        self.assertFalse(self.report_path.exists())


if __name__ == "__main__":
    unittest.main()
