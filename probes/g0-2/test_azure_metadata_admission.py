import copy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import unittest
from unittest.mock import patch
from urllib.parse import urlencode

import azure_metadata_admission as admission
import test_azure_containment_evidence as containment
from azure_budget import COMPONENTS, USD_LIMIT_MICRO
from azure_cost_evidence import cost_query
from azure_preflight import Inconclusive, timestamp
from test_watchdog_schedule import ACCOUNT, LEASE, RUN, fixture, stamp
from watchdog_schedule import register
from worker_allotments import _create, _encoded, create_plan

CURRENT = "137a809d-9bf0-4b25-a231-f5218d77bdc3"
WORKER = "28bee679-07a2-41aa-9b39-dcc56c7f2ca2"


def listed_target(target):
    return {"id": target, "name": target.rsplit("/", 1)[-1],
            "type": "Microsoft.Storage/storageAccounts/blobServices/containers", "properties": {}}


class MetadataAdmissionTests(unittest.TestCase):
    def test_unknown_campaign_requires_exact_container_inventory(self):
        self.budget["cleanup"]["attempts"] = 10
        self.patch("azure_metadata_admission.prior_evidence", return_value=("a" * 64, "b" * 64))
        actual = admission.read_registration
        def registration(directory, run_id):
            record = actual(directory, run_id)
            return {**record, "version": 2}
        with patch("azure_metadata_admission.read_registration", side_effect=registration), \
             patch("azure_metadata_admission.fetch", return_value={"value": [], "nextLink": None}):
            with self.assertRaisesRegex(Inconclusive, "only the target"):
                self.prepare()

    def test_unknown_campaign_binds_effective_container_observation(self):
        self.budget["cleanup"]["attempts"] = 10
        self.patch("azure_metadata_admission.prior_evidence", return_value=("a" * 64, "b" * 64))
        actual = admission.read_registration
        def registration(directory, run_id):
            record = actual(directory, run_id)
            return {**record, "version": 2}
        self.snapshots["account"]["resource"]["properties"].pop("immutableStorageWithVersioning")
        target = admission.validate_config(self.config)["container"]
        observation = {"status": 200, "request_id": WORKER, "client_request_id": CURRENT,
                       "container_immutability": False, "account_immutability": "unknown"}
        with patch("azure_metadata_admission.read_registration", side_effect=registration), \
             patch("azure_metadata_admission.fetch", return_value={"value": [listed_target(target)]}), \
             patch("azure_preflight.trial_container_observation", return_value=observation):
            prepared = self.prepare()
        evidence = json.loads(prepared.live_readback)
        self.assertEqual(evidence["effective_container"], {"source": "data-plane-head", **observation,
                                                           "observed_at": stamp(self.now)})
        self.assertEqual(evidence["container_inventory"]["target"], target)

    def test_unknown_campaign_rejects_siblings_pagination_and_consumed_trial(self):
        self.budget["cleanup"]["attempts"] = 10
        self.patch("azure_metadata_admission.prior_evidence", return_value=("a" * 64, "b" * 64))
        actual = admission.read_registration
        def registration(directory, run_id):
            record = actual(directory, run_id)
            return {**record, "version": 2}
        target = admission.validate_config(self.config)["container"]
        with patch("azure_metadata_admission.read_registration", side_effect=registration):
            for listing in ({"value": [listed_target(target), listed_target(target + "-other")]},
                            {"value": [listed_target(target)], "nextLink": "continuation"},
                            {"value": [{**listed_target(target), "properties": {"deleted": True}}]},
                            {"value": [{**listed_target(target), "type": "wrong"}]}):
                with self.subTest(listing=listing), patch("azure_metadata_admission.fetch", return_value=listing):
                    with self.assertRaises(Inconclusive):
                        self.prepare()
            Path(self.registration, f"{CURRENT}.cutoff-before.intent").touch()
            with self.assertRaisesRegex(Inconclusive, "consumed trial"):
                self.prepare()

    def test_unknown_campaign_rejects_inconclusive_target_observation(self):
        self.budget["cleanup"]["attempts"] = 10
        self.patch("azure_metadata_admission.prior_evidence", return_value=("a" * 64, "b" * 64))
        actual = admission.read_registration
        def registration(directory, run_id):
            record = actual(directory, run_id)
            return {**record, "version": 2}
        self.snapshots["account"]["resource"]["properties"].pop("immutableStorageWithVersioning")
        target = admission.validate_config(self.config)["container"]
        with patch("azure_metadata_admission.read_registration", side_effect=registration), \
             patch("azure_metadata_admission.fetch", return_value={"value": [listed_target(target)]}), \
             patch("azure_preflight.trial_container_observation", side_effect=Inconclusive("HEAD failed")):
            with self.assertRaisesRegex(Inconclusive, "HEAD failed"):
                self.prepare()

    def test_unknown_campaign_reserves_extra_head_requests(self):
        actual = admission.read_registration
        def registration(directory, run_id):
            record = actual(directory, run_id)
            return {**record, "version": 2}
        with patch("azure_metadata_admission.read_registration", side_effect=registration):
            with self.assertRaisesRegex(Inconclusive, "two additional"):
                self.prepare()

    def test_unknown_campaign_requires_unknown_capability_trial(self):
        self.budget["cleanup"]["attempts"] = 10
        actual = admission.read_registration
        def registration(directory, run_id):
            record = actual(directory, run_id)
            return {**record, "version": 2} if run_id == CURRENT else record
        with patch("azure_metadata_admission.read_registration", side_effect=registration):
            with self.assertRaisesRegex(Inconclusive, "matching trial"):
                self.prepare()

    def test_unknown_campaign_accepts_bound_matching_trial_and_cost(self):
        self.budget["cleanup"]["attempts"] = 10
        actual = admission.read_registration
        def registration(directory, run_id):
            return {**actual(directory, run_id), "version": 2}
        previous = registration(str(self.prior.directory), RUN)
        binding = {"registration_sha256": hashlib.sha256(_encoded(previous)).hexdigest(),
                   "plan_sha256": hashlib.sha256(_encoded(self.prior.plan)).hexdigest()}
        self.prior.records["cutoff-before"]["trial_observation"] = {
            "status": 200, "request_id": RUN, "client_request_id": CURRENT,
            "container_immutability": False, "account_immutability": "unknown"}
        scheduled = timestamp(self.prior.registration["deadline"]) + dt.timedelta(minutes=4)
        link = WORKER
        self.prior.records["cutoff-before"]["sibling_cleanup_guard"] = {"sibling": {
            "link_id": "/jobschedules/" + link, "starts": stamp(scheduled),
            "expires": stamp(scheduled + dt.timedelta(minutes=1)), "source_sha256": "a" * 64}}
        sibling = self.prior.records["sibling-after"]
        sibling["binding"] = binding
        sibling["target_witness_sha256"] = {
            phase: hashlib.sha256(_encoded(self.prior.records[phase])).hexdigest()
            for phase in ("cutoff-before", "cutoff-after")}
        for phase, record in self.prior.records.items():
            self.prior.write(phase, record)
        self.trial_report["binding"] = binding
        ticks = int((scheduled - dt.datetime.min.replace(tzinfo=dt.timezone.utc)).total_seconds()) * 10_000_000
        self.trial_report["sibling_cleanup"] = {
            "job_name": f"SCH_{link}_{CURRENT}_{ticks}", "job_id": RUN,
            "start": stamp(scheduled), "end": stamp(scheduled + dt.timedelta(seconds=45)),
            "source_sha256": "a" * 64, "result": "sibling_absence_observed",
            "head_id": RUN, "list_id": RUN, "delete_id": RUN, "verify_id": RUN}
        self.trial_report["witness_sha256"] = {
            phase: hashlib.sha256(_encoded(record)).hexdigest() for phase, record in self.prior.records.items()}
        self.prior.report_path.write_bytes(_encoded(self.trial_report))
        target = admission.validate_config(self.config)["container"]
        with patch("azure_metadata_admission.read_registration", side_effect=registration), \
             patch("azure_metadata_admission.fetch", return_value={"value": [listed_target(target)]}), \
             patch("azure_containment_evidence.check_sibling_cleanup_guard"):
            prepared = self.prepare()
        self.assertEqual(prepared.containment_sha256, hashlib.sha256(_encoded(self.trial_report)).hexdigest())

    def setUp(self):
        self.prior = containment.ContainmentEvidenceTests()
        self.prior.setUp()
        self.addCleanup(self.prior.doCleanups)
        self.trial_report = self.prior.invoke()
        self.now = self.prior.now + dt.timedelta(days=2)
        self.cost_path = self.prior.directory / f"{RUN}.storage-cost.json"
        prior_config = self.prior.config
        first = timestamp(self.prior.plan["finalizer"]["group_created"]).date()
        last = timestamp(self.trial_report["observed_at"]).date()
        prior_ids, cost_scope, cost_url, request = cost_query(prior_config, first, last, owner_subscription_history=True)
        self.cost = {
            "started_at": stamp(self.now - dt.timedelta(minutes=30)), "url": cost_url, "request": request,
            "status": {"result": "cost_rows_observed"},
            "response": {"id": f"{cost_scope}/providers/Microsoft.CostManagement/query/{WORKER}", "properties": {
                "columns": [{"name": name, "type": kind} for name, kind in (
                    ("PreTaxCost", "Number"), ("ResourceGroup", "String"), ("ResourceId", "String"),
                    ("UsageDate", "Number"), ("Currency", "String"),
                )],
                "rows": [[0.83, prior_config["resource_group"], prior_ids["account"],
                          int(first.strftime("%Y%m%d")), "NOK"]],
            }},
        }
        self.write_cost(self.cost)
        self.registration = self.directory("current-registration")
        self.allocations = self.directory("allocations")
        self.journal = self.directory("journal")
        config, snapshots = fixture(self.now)
        account = "rockstreamg02137a809d9bf"
        # The exact provider ownership and ARM paths are the only fixture substitutions.
        self.config, self.snapshots = (json.loads(json.dumps(value).replace(RUN, CURRENT).replace(ACCOUNT, account))
                                       for value in (config, snapshots))
        self.config["max_snapshot_age_seconds"] = 300
        self.snapshots["container"]["resource"]["properties"].update(
            leaseStatus="Locked", leaseState="Leased", leaseDuration="Infinite")
        with patch("watchdog_schedule.capture", return_value=self.snapshots):
            register(self.registration, self.config, LEASE,
                     stamp(self.now + dt.timedelta(minutes=10)), now=self.now)
        self.plan = copy.deepcopy(self.prior.plan)
        self.plan["finalizer"]["group_created"] = stamp(self.now - dt.timedelta(minutes=1))
        self.snapshots_read = self.patch("azure_metadata_admission.capture_storage_registration",
                                         return_value=self.snapshots)
        self.schedules = self.patch("azure_metadata_admission.readback", return_value={
            "result": "schedules_observed", "run_id": CURRENT,
            "observed_at": stamp(self.now), "valid_until": stamp(self.now + dt.timedelta(minutes=4)),
        })
        self.authorization = self.patch("azure_metadata_admission.observe_cleanup_authorization",
                                        return_value={"group": {"run_id": CURRENT}})
        self.worker_plan = {
            "version": 2, "run_id": CURRENT, "max_attempts": 100, "max_body_bytes": 1024,
            "max_response_bytes": 82944, "workers": [
                {"id": WORKER, "attempts": 80, "body_bytes": 512, "response_bytes_per_attempt": 1024},
            ],
        }
        self.anchor = create_plan(self.allocations, self.worker_plan)
        self.budget = {
            "version": 1, "run_id": CURRENT, "worker_id": WORKER,
            "cleanup": {"attempts": 8, "body_bytes": 64, "response_bytes": 1024},
            "estimated_micro_usd": dict.fromkeys(COMPONENTS, 1000),
        }
        start = stamp(self.now - dt.timedelta(seconds=1))
        end = stamp(self.now + dt.timedelta(minutes=2))
        self.raw_sas = urlencode({
            "sp": "rcwdl", "st": start, "se": end, "spr": "https", "sv": "2023-11-03",
            "sr": "c", "sig": "A" * 43 + "=", "skoid": WORKER, "sktid": CURRENT,
            "skt": start, "ske": end, "sks": "b", "skv": "2023-11-03",
        }).encode()
        self.sas_path = self.prior.directory / "worker.sas"
        self.sas_path.write_bytes(self.raw_sas + b"\n")
        self.sas_path.chmod(0o600)

    def patch(self, target, **kwargs):
        enrolled = patch(target, **kwargs)
        self.addCleanup(enrolled.stop)
        return enrolled.start()

    def directory(self, name):
        path = self.prior.directory / name
        path.mkdir(mode=0o700)
        return str(path)

    def write_cost(self, receipt):
        self.cost_path.write_bytes(json.dumps(receipt, separators=(",", ":")).encode())
        self.cost_path.chmod(0o600)

    def prepare(self, **kwargs):
        inputs = {
            "trial_directory": str(self.prior.directory), "trial_run_id": RUN,
            "trial_plan": self.prior.plan, "currency": "NOK", "timeout": 60,
            "allocation_directory": self.allocations, "worker_id": WORKER, "anchor": self.anchor,
            "budget": self.budget,
            "now": lambda: self.now,
        }
        return admission.prepare(self.registration, CURRENT, self.plan, **{**inputs, **kwargs})

    def grant(self, prepared, **kwargs):
        return admission.issue_grant(prepared, journal_directory=self.journal,
                                     sas_file=str(self.sas_path), binary_sha256="b" * 64,
                                     now=lambda: self.now, **{"budget": self.budget, **kwargs})

    def test_exact_prior_and_live_scope_issue_identical_grant_once(self):
        prepared = self.prepare()
        self.snapshots_read.assert_called_once()
        self.schedules.assert_called_once()
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])
        self.assertEqual(prepared.estimated_total_micro_usd, 7000)
        self.assertEqual(prepared.budget_sha256, hashlib.sha256(_encoded(self.budget)).hexdigest())
        self.assertEqual(json.loads(prepared.live_readback), {
            "storage": self.snapshots, "schedules": self.schedules.return_value,
            "cleanup_authorization": self.authorization.return_value,
        })
        payload = self.grant(prepared)
        with open(f"{self.allocations}/launch-{WORKER}.preflight.json", "rb") as preflight:
            preflight_bytes = preflight.read()
        record = json.loads(preflight_bytes)
        self.assertEqual(record["binary_sha256"], "b" * 64)
        self.assertEqual(record["registration_sha256"], prepared.registration_sha256)
        self.assertEqual(record["budget"], self.budget)
        self.assertEqual(record["readback"], json.loads(prepared.live_readback))
        self.assertEqual(json.loads(payload), {
            "version": 2, "run_id": CURRENT, "worker_id": WORKER,
            "plan_sha256": self.anchor["plan_sha256"], "allocation_directory": self.allocations,
            "directory_device": self.anchor["directory_device"], "directory_inode": self.anchor["directory_inode"],
            "journal_directory": self.journal, "journal_device": os.stat(self.journal).st_dev,
            "journal_inode": os.stat(self.journal).st_ino, "sas_file": str(self.sas_path),
            "preflight_sha256": hashlib.sha256(preflight_bytes).hexdigest(),
            "sas_sha256": hashlib.sha256(self.raw_sas).hexdigest(),
            "expires_unix": int((self.now + dt.timedelta(seconds=60)).timestamp()),
        })
        self.assertNotIn(self.raw_sas, payload)
        with open(f"{self.allocations}/grant-{WORKER}.json", "rb") as stored:
            self.assertEqual(stored.read(), payload)
        with open(f"{self.allocations}/worker-{WORKER}.ticket", "rb") as ticket:
            self.assertEqual(json.load(ticket)["worker"], self.worker_plan["workers"][0])
        with self.assertRaisesRegex(Inconclusive, "already consumed"):
            self.grant(prepared)
        self.assertEqual(os.listdir(self.journal), [])

    def test_synthetic_grant_is_frozen_and_mutually_exclusive(self):
        prepared = self.prepare()
        for options in ({"synthetic": "other"}, {"synthetic": True},
                        {"synthetic": "paired-write", "copy": {}},
                        {"synthetic": "paired-write", "crash": {}}):
            with self.subTest(options=options), self.assertRaises(Inconclusive):
                self.grant(prepared, **options)
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])
        with self.assertRaisesRegex(Inconclusive, "cannot fit worker attempt allotment"):
            self.grant(prepared, synthetic="paired-write")
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])
        self.allocations = self.directory("synthetic-too-small")
        self.worker_plan = copy.deepcopy(self.worker_plan)
        self.worker_plan["workers"][0]["attempts"] = 132
        self.worker_plan["max_attempts"] = 140
        self.worker_plan["max_response_bytes"] = 132 * 1024 + 1024
        self.anchor = create_plan(self.allocations, self.worker_plan)
        prepared = self.prepare()
        with self.assertRaisesRegex(Inconclusive, "cannot fit worker attempt allotment"):
            self.grant(prepared, synthetic="paired-write")
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])
        self.allocations = self.directory("synthetic-allocations")
        self.worker_plan["workers"][0]["attempts"] = 133
        self.worker_plan["max_attempts"] = 141
        self.worker_plan["max_response_bytes"] = 133 * 1024 + 1024
        self.anchor = create_plan(self.allocations, self.worker_plan)
        prepared = self.prepare()
        packet = self.grant(prepared, synthetic="paired-write")
        grant = json.loads(packet)
        archive = Path(self.allocations, f"launch-{WORKER}.preflight.json").read_bytes()
        record = json.loads(archive)
        self.assertEqual((grant["version"], grant["synthetic"]), (6, "paired-write"))
        self.assertEqual((record["version"], record["synthetic"]), (6, "paired-write"))
        self.assertEqual(grant["preflight_sha256"], hashlib.sha256(archive).hexdigest())
        self.assertNotIn("copy", grant)
        self.assertNotIn("crash", grant)
        with self.assertRaisesRegex(Inconclusive, "already consumed"):
            self.grant(prepared)

    def test_synthetic_reader_plan_and_sealed_grants(self):
        self.allocations = self.directory("reader-allocations")
        self.worker_plan = copy.deepcopy(self.worker_plan)
        self.worker_plan["workers"][0].update(attempts=254, body_bytes=1354)
        self.worker_plan["max_attempts"] = 262
        self.worker_plan["max_body_bytes"] = 1418
        self.worker_plan["max_response_bytes"] = 255 * 1024
        self.anchor = create_plan(self.allocations, self.worker_plan)
        prepared = self.prepare()
        phase_plan = {"write": {"attempts": 133, "body_bytes": 1154},
                      "delta": {"attempts": 116, "body_bytes": 100, "journal_directory": self.directory("delta-journal"),
                                "evidence_directory": self.directory("delta-evidence")},
                      "history": {"attempts": 5, "body_bytes": 100, "journal_directory": self.directory("history-journal"),
                                  "evidence_directory": self.directory("history-evidence")}}
        for invalid in (
            {**phase_plan, "write": {"attempts": 132, "body_bytes": 1154}},
            {**phase_plan, "write": {"attempts": 134, "body_bytes": 1154}},
            {**phase_plan, "write": {"attempts": 133, "body_bytes": 1153}},
            {**phase_plan, "delta": {**phase_plan["delta"], "attempts": 115}},
            {**phase_plan, "history": {**phase_plan["history"], "attempts": 4}},
            {**phase_plan, "delta": {**phase_plan["delta"], "body_bytes": 101}},
            {**phase_plan, "history": {**phase_plan["history"], "journal_directory": phase_plan["delta"]["journal_directory"]}},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(Inconclusive):
                self.grant(prepared, synthetic_plan=invalid)
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])
        packet = self.grant(prepared, synthetic_plan=phase_plan)
        grant = json.loads(packet)
        archive = Path(self.allocations, f"launch-{WORKER}.preflight.json").read_bytes()
        self.assertEqual(grant["version"], 7)
        self.assertEqual(grant["synthetic_role"], "write")
        self.assertNotIn("synthetic", grant)
        self.assertEqual(grant["synthetic_plan"], json.loads(archive)["synthetic_plan"])
        self.assertEqual(grant["preflight_sha256"], hashlib.sha256(archive).hexdigest())
        journal = Path(self.journal, f"{CURRENT}-{WORKER}.jsonl")
        raw = (_encoded({"version": 1, "event": "run", "run_id": CURRENT})
               + _encoded({"version": 1, "event": "dispatch", "id": WORKER, "method": "PUT",
                           "path_sha256": "a" * 64, "body_bytes": 5})
               + _encoded({"version": 1, "event": "outcome", "id": WORKER, "state": "ambiguous", "status": 201}))
        journal.write_bytes(raw)
        journal.chmod(0o600)
        stdout = b"validated writer receipt\n"
        observed = {"process": {"state": "exited", "returncode": 0},
                    "evidence": {"state": "complete", "stdout_bytes": len(stdout)},
                    "journal": {"state": "unresolved", "files": 1, "attempts": 1, "unresolved": 1,
                                "journal_sha256": hashlib.sha256(raw).hexdigest()}}
        for invalid in (
            {**observed, "process": {"state": "signaled", "returncode": -9}},
            {**observed, "process": {"state": "exited", "returncode": 1}},
            {**observed, "evidence": {"state": "complete", "stdout_bytes": 1}},
            {**observed, "journal": {**observed["journal"], "journal_sha256": "b" * 64}},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(Inconclusive):
                admission.seal_synthetic_readers(packet, invalid, stdout, lambda: self.now)
        changed = Path(phase_plan["delta"]["journal_directory"], "unexpected")
        changed.touch()
        with self.assertRaises(Inconclusive):
            admission.seal_synthetic_readers(packet, observed, stdout, lambda: self.now)
        changed.unlink()
        with self.assertRaisesRegex(Inconclusive, "expired"):
            admission.seal_synthetic_readers(packet, observed, stdout, lambda: self.now + dt.timedelta(minutes=2))
        self.assertFalse(Path(self.allocations, f"synthetic-proof-{WORKER}.json").exists())
        readers = admission.seal_synthetic_readers(packet, observed, stdout, lambda: self.now)
        proof = Path(self.allocations, f"synthetic-proof-{WORKER}.json").read_bytes()
        self.assertEqual(json.loads(proof), {"version": 1, "run_id": CURRENT, "worker_id": WORKER, "returncode": 0,
                                            "stdout_sha256": hashlib.sha256(stdout).hexdigest(),
                                            "writer_grant_sha256": hashlib.sha256(packet).hexdigest(),
                                            "journal_sha256": hashlib.sha256(raw).hexdigest()})
        for role in ("delta", "history"):
            child = json.loads(readers[role])
            self.assertEqual(child["synthetic_role"], role)
            self.assertEqual(child["synthetic_plan"], grant["synthetic_plan"])
            self.assertEqual(child["proof_sha256"], hashlib.sha256(proof).hexdigest())
            self.assertEqual(child["expires_unix"], grant["expires_unix"])
            self.assertEqual(child["journal_directory"], phase_plan[role]["journal_directory"])
            self.assertEqual(Path(self.allocations, f"synthetic-{role}-{WORKER}.json").read_bytes(), readers[role])
        with self.assertRaises(FileExistsError):
            admission.seal_synthetic_readers(packet, observed, stdout, lambda: self.now)

    def test_cold_grant_and_proof_pin_shared_partitioned_copy_claims(self):
        self.allocations = self.directory("cold-allocations")
        self.worker_plan = copy.deepcopy(self.worker_plan)
        self.worker_plan["workers"][0]["body_bytes"] = 1024
        self.worker_plan["max_body_bytes"] = 1088
        self.anchor = create_plan(self.allocations, self.worker_plan)
        prepared = self.prepare()
        claims = self.directory(CURRENT)
        phase_plan = {"write": {"attempts": 68, "body_bytes": 980},
                      "delta": {"attempts": 4, "body_bytes": 1, "journal_directory": self.directory("cold-pure"),
                                "evidence_directory": self.directory("cold-pure-output")},
                      "history": {"attempts": 8, "body_bytes": 1, "journal_directory": self.directory("cold-hybrid"),
                                  "evidence_directory": self.directory("cold-hybrid-output")},
                      "copy": {"directory": claims, "max_bytes": 12, "write_bytes": 7, "history_bytes": 5}}
        for invalid in (
            {**phase_plan, "copy": {**phase_plan["copy"], "write_bytes": 8}},
            {**phase_plan, "copy": {**phase_plan["copy"], "history_bytes": 0}},
            {**phase_plan, "copy": {**phase_plan["copy"], "max_bytes": 256 * 1024 * 1024 + 1}},
            {**phase_plan, "history": {**phase_plan["history"], "evidence_directory": claims}},
            {**phase_plan, "write": {"attempts": 69, "body_bytes": 980}},
            {**phase_plan, "write": {"attempts": 68, "body_bytes": 979}},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(Inconclusive):
                self.grant(prepared, cold_plan=invalid)
        with self.assertRaises(Inconclusive):
            self.grant(prepared, cold_plan=phase_plan, synthetic="paired-write")
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])
        packet = self.grant(prepared, cold_plan=phase_plan)
        grant = json.loads(packet)
        archive = Path(self.allocations, f"launch-{WORKER}.preflight.json").read_bytes()
        bound = phase_plan["copy"] | {"device": os.stat(claims).st_dev, "inode": os.stat(claims).st_ino}
        self.assertEqual((grant["version"], grant["cold_role"], grant["cold_copy"]), (8, "write", bound))
        self.assertEqual(grant["cold_copy"], json.loads(archive)["cold_copy"])
        self.assertEqual(grant["cold_plan"], json.loads(archive)["cold_plan"])
        self.assertEqual(grant["preflight_sha256"], hashlib.sha256(archive).hexdigest())
        journal = Path(self.journal, f"{CURRENT}-{WORKER}.jsonl")
        raw = (_encoded({"version": 1, "event": "run", "run_id": CURRENT})
               + _encoded({"version": 1, "event": "dispatch", "id": WORKER, "method": "PUT",
                           "path_sha256": "a" * 64, "body_bytes": 5})
               + _encoded({"version": 1, "event": "outcome", "id": WORKER, "state": "ambiguous", "status": 201}))
        journal.write_bytes(raw)
        journal.chmod(0o600)
        stdout = b"validated prepare receipt\n"
        observed = {"process": {"state": "exited", "returncode": 0},
                    "evidence": {"state": "complete", "stdout_bytes": len(stdout)},
                    "journal": {"state": "unresolved", "files": 1, "attempts": 1, "unresolved": 1,
                                "journal_sha256": hashlib.sha256(raw).hexdigest()}}
        previous = Path(claims + "-previous")
        Path(claims).rename(previous)
        Path(claims).mkdir(mode=0o700)
        with self.assertRaisesRegex(Inconclusive, "claims directory changed"):
            admission.seal_cold_readers(packet, observed, stdout, lambda: self.now)
        Path(claims).rmdir()
        previous.rename(claims)
        Path(claims, "claimed-object").touch()
        readers = admission.seal_cold_readers(packet, observed, stdout, lambda: self.now)
        proof = Path(self.allocations, f"cold-proof-{WORKER}.json").read_bytes()
        self.assertEqual(json.loads(proof)["writer_grant_sha256"], hashlib.sha256(packet).hexdigest())
        for role, payload in readers.items():
            child = json.loads(payload)
            self.assertEqual(child["cold_role"], role)
            self.assertEqual(child["cold_copy"], bound)
            self.assertEqual(child["expires_unix"], grant["expires_unix"])
            self.assertEqual(child["proof_sha256"], hashlib.sha256(proof).hexdigest())
            self.assertEqual(Path(self.allocations, f"cold-{role}-{WORKER}.json").read_bytes(), payload)
        with self.assertRaises(FileExistsError):
            admission.seal_cold_readers(packet, observed, stdout, lambda: self.now)

    def layout_allotment(self, name, **override):
        self.allocations = self.directory(name)
        self.worker_plan = copy.deepcopy(self.worker_plan)
        worker = self.worker_plan["workers"][0]
        worker.update({"attempts": 88, "body_bytes": 1474, "response_bytes_per_attempt": 298, **override})
        self.worker_plan.update(max_attempts=worker["attempts"] + 8, max_body_bytes=worker["body_bytes"] + 64,
                                max_response_bytes=worker["attempts"] * worker["response_bytes_per_attempt"] + 1024)
        self.anchor = create_plan(self.allocations, self.worker_plan)

    def test_layout_allotment_refuses_before_live_reads_for_each_shortfall(self):
        for name, value in (("attempts", 87), ("body_bytes", 1473), ("response_bytes_per_attempt", 297)):
            self.layout_allotment(name, **{name: value})
            with self.subTest(shortfall=name), self.assertRaisesRegex(Inconclusive, "guarded layout workload"):
                self.prepare(workload="layout")
            self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])
        self.snapshots_read.assert_not_called()
        self.schedules.assert_not_called()
        self.authorization.assert_not_called()

    def test_layout_grant_rechecks_plan_before_sas_or_intent_after_default_preparation(self):
        copy = {"directory": self.directory(CURRENT), "max_bytes": 4096}
        for name, value in (("attempts", 87), ("body_bytes", 1473), ("response_bytes_per_attempt", 297)):
            self.layout_allotment(name, **{name: value})
            prepared = self.prepare()
            with self.subTest(shortfall=name), patch("azure_metadata_admission.load_sas") as load_sas, \
                 self.assertRaisesRegex(Inconclusive, "guarded layout workload"):
                self.grant(prepared, copy=copy)
            load_sas.assert_not_called()
            self.assertFalse(Path(self.registration, f"{CURRENT}.serialized.intent").exists())
            self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])

    def test_layout_grant_refuses_unanchored_plan_before_sas_or_intent(self):
        self.layout_allotment("minimum-layout-allotment")
        prepared = self.prepare(workload="layout")
        self.worker_plan["workers"][0]["body_bytes"] += 1
        self.worker_plan["max_body_bytes"] += 1
        Path(self.allocations, "worker-plan.json").write_bytes(_encoded(self.worker_plan))
        copy = {"directory": self.directory(CURRENT), "max_bytes": 4096}
        with patch("azure_metadata_admission.load_sas") as load_sas, \
             self.assertRaisesRegex(Inconclusive, "plan changed"):
            self.grant(prepared, copy=copy)
        load_sas.assert_not_called()
        self.assertFalse(Path(self.registration, f"{CURRENT}.serialized.intent").exists())
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])

    def test_layout_grant_accepts_exact_allotment_and_binds_claim_directory(self):
        self.layout_allotment("minimum-layout-allotment")
        path = self.directory(CURRENT)
        prepared = self.prepare(workload="layout")
        self.snapshots_read.assert_called_once()
        self.schedules.assert_called_once()
        self.authorization.assert_called_once()
        payload = json.loads(self.grant(prepared, copy={"directory": path, "max_bytes": 4096}))
        archived = Path(self.allocations, f"launch-{WORKER}.preflight.json").read_bytes()
        record = json.loads(archived)
        self.assertEqual(payload["version"], 3)
        self.assertEqual(record["version"], 3)
        self.assertEqual(payload["copy"], {
            "directory": path, "device": os.stat(path).st_dev, "inode": os.stat(path).st_ino,
            "max_bytes": 4096,
        })
        self.assertEqual(record["copy"], payload["copy"])
        self.assertEqual(payload["preflight_sha256"], hashlib.sha256(archived).hexdigest())
        with self.assertRaisesRegex(Inconclusive, "already consumed"):
            self.grant(prepared)

    def test_copy_directory_or_limit_refusal_does_not_consume_run(self):
        self.layout_allotment("minimum-layout-allotment")
        prepared = self.prepare(workload="layout")
        path = self.directory(CURRENT)
        Path(path, "sentinel").touch()
        for options in (
            {"directory": path, "max_bytes": 0},
            {"directory": path, "max_bytes": True},
            {"directory": path, "max_bytes": 256 * 1024 * 1024 + 1},
            {"directory": self.journal, "max_bytes": 1},
            {"directory": path, "max_bytes": 1},
        ):
            with self.subTest(options=options), self.assertRaises(Inconclusive):
                self.grant(prepared, copy=options)
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])
        self.assertEqual(json.loads(self.grant(prepared))["version"], 2)

    def test_replaced_copy_directory_cannot_publish_grant(self):
        self.layout_allotment("minimum-layout-allotment")
        prepared = self.prepare(workload="layout")
        path = Path(self.directory(CURRENT))
        reserve = admission.reserve_worker

        def replace_after_reservation(*args, **kwargs):
            result = reserve(*args, **kwargs)
            path.rename(path.with_name("previous-claims"))
            path.mkdir(mode=0o700)
            return result

        with patch("azure_metadata_admission.reserve_worker", side_effect=replace_after_reservation), \
             self.assertRaisesRegex(Inconclusive, "claims directory changed"):
            self.grant(prepared, copy={"directory": str(path), "max_bytes": 4096})
        self.assertFalse(Path(self.allocations, f"grant-{WORKER}.json").exists())
        self.assertFalse(Path(self.allocations, f"launch-{WORKER}.preflight.json").exists())
        with self.assertRaisesRegex(Inconclusive, "already consumed"):
            self.grant(prepared)

    def test_crash_grant_partitions_ticket_and_requires_verified_kill(self):
        prepared = self.prepare()
        crash = {"publish": {"attempts": 40, "body_bytes": 256},
                 "recover": {"attempts": 40, "body_bytes": 256},
                 "journal_directory": self.directory("recover-journal"),
                 "evidence_directory": self.directory("recover-evidence")}
        oversized = {**crash, "recover": {"attempts": 81, "body_bytes": 256}}
        with self.assertRaisesRegex(Inconclusive, "exceed worker allotment"):
            self.grant(prepared, crash=oversized)
        packet = self.grant(prepared, crash=crash)
        grant = json.loads(packet)
        self.assertEqual((grant["version"], grant["role"]), (4, "publish"))
        self.assertEqual(grant["crash"]["publish"], crash["publish"])
        self.assertEqual(set(grant["crash"]), {"publish", "recover", "publish_journal", "recover_journal"})
        preflight = json.loads(Path(self.allocations, f"launch-{WORKER}.preflight.json").read_bytes())
        self.assertEqual(preflight["version"], 4)
        self.assertEqual(preflight["crash"], grant["crash"])
        evidence = {"process": {"state": "signaled", "returncode": -9},
                    "evidence": {"state": "complete", "stdout_bytes": 6},
                    "journal": {"state": "unresolved", "files": 1, "attempts": 3, "unresolved": 3,
                                "journal_sha256": "a" * 64}}
        with self.assertRaisesRegex(Inconclusive, "kill evidence"):
            admission.seal_crash_recovery(packet, evidence, b"READY\n", lambda: self.now)
        evidence["process"]["state"] = "killed_at_ready"
        recovery = admission.seal_crash_recovery(packet, evidence, b"READY\n", lambda: self.now)
        child = json.loads(recovery)
        proof = Path(self.allocations, f"crash-proof-{WORKER}.json").read_bytes()
        self.assertEqual(json.loads(proof), {
            "version": 1, "run_id": CURRENT, "worker_id": WORKER, "returncode": -9,
            "ready_sha256": hashlib.sha256(b"READY\n").hexdigest(),
            "writer_grant_sha256": hashlib.sha256(packet).hexdigest(), "journal_sha256": "a" * 64,
        })
        self.assertEqual(child["proof_sha256"], hashlib.sha256(proof).hexdigest())
        self.assertEqual(child["journal_directory"], crash["journal_directory"])
        self.assertEqual(child["role"], "recover")
        self.assertEqual(child["expires_unix"], grant["expires_unix"])
        self.assertEqual(Path(self.allocations, f"recovery-{WORKER}.json").read_bytes(), recovery)
        with self.assertRaises(FileExistsError):
            admission.seal_crash_recovery(packet, evidence, b"READY\n", lambda: self.now)

    def test_hybrid_copy_capability_is_frozen_and_rechecked_before_proof(self):
        prepared = self.prepare()
        claims = Path(self.directory(CURRENT))
        options = {"directory": str(claims), "max_bytes": admission.MAX_LAYOUT_COPY_BYTES}
        crash = {"publish": {"attempts": 40, "body_bytes": 256}, "recover": {"attempts": 40, "body_bytes": 256},
                 "journal_directory": self.directory("recover-journal"),
                 "evidence_directory": self.directory("recover-evidence"),
                 "point": "mid-apply", "recover_copy": options}
        for invalid in (
            {key: value for key, value in crash.items() if key != "recover_copy"},
            {key: value for key, value in crash.items() if key != "point"},
            {**crash, "point": "pre-cas"},
            {**crash, "recover_copy": {**options, "max_bytes": 0}},
            {**crash, "recover_copy": {**options, "max_bytes": admission.MAX_LAYOUT_COPY_BYTES + 1}},
            {**crash, "recover_copy": {**options, "max_bytes": True}},
            {**crash, "recover_copy": {**options, "device": claims.stat().st_dev}},
            {**crash, "journal_directory": str(claims)},
            {**crash, "evidence_directory": str(claims)},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(Inconclusive):
                self.grant(prepared, crash=invalid)
        packet = self.grant(prepared, crash=crash)
        grant = json.loads(packet)
        self.assertEqual(grant["version"], 5)
        self.assertNotIn("copy", grant)
        self.assertEqual(grant["crash"]["point"], "mid-apply")
        self.assertEqual(grant["crash"]["recover_copy"], {
            **options, "device": claims.stat().st_dev, "inode": claims.stat().st_ino,
        })
        archive = json.loads(Path(self.allocations, f"launch-{WORKER}.preflight.json").read_bytes())
        self.assertEqual(archive["version"], 5)
        self.assertEqual(archive["crash"], grant["crash"])
        evidence = {"process": {"state": "killed_at_ready", "returncode": -9},
                    "evidence": {"state": "complete", "stdout_bytes": 6},
                    "journal": {"state": "unresolved", "files": 1, "attempts": 3, "unresolved": 3,
                                "journal_sha256": "a" * 64}}
        original = claims.with_name("original-claims")
        claims.rename(original)
        claims.mkdir(mode=0o700)
        with self.assertRaisesRegex(Inconclusive, "claims directory changed"):
            admission.seal_crash_recovery(packet, evidence, b"READY\n", lambda: self.now)
        self.assertFalse(Path(self.allocations, f"crash-proof-{WORKER}.json").exists())
        claims.rmdir()
        original.rename(claims)
        recovery = json.loads(admission.seal_crash_recovery(packet, evidence, b"READY\n", lambda: self.now))
        self.assertEqual(recovery["version"], 5)
        self.assertEqual(recovery["role"], "recover")
        self.assertEqual(recovery["crash"], grant["crash"])
        with self.assertRaisesRegex(Inconclusive, "already consumed"):
            self.grant(prepared)

    def test_synthetic_crash_copies_only_at_publish_and_seals_against_actual_journal(self):
        self.allocations = self.directory("synthetic-crash-allocations")
        self.worker_plan = copy.deepcopy(self.worker_plan)
        self.worker_plan["workers"][0].update(attempts=124, body_bytes=1211)
        self.worker_plan.update(max_attempts=132, max_body_bytes=1275, max_response_bytes=125 * 1024)
        self.anchor = create_plan(self.allocations, self.worker_plan)
        prepared = self.prepare()
        claims = Path(self.directory(CURRENT))
        options = {"directory": str(claims), "max_bytes": 4096}
        crash = {"publish": {"attempts": 104, "body_bytes": 1099}, "recover": {"attempts": 13, "body_bytes": 112},
                 "journal_directory": self.directory("recover-journal"),
                 "evidence_directory": self.directory("recover-evidence"),
                 "point": "synthetic-replay", "publish_copy": options}
        for invalid in (
            {**crash, "recover_copy": options},
            {**{key: value for key, value in crash.items() if key != "publish_copy"}, "recover_copy": options},
            {**crash, "point": "mid-apply"},
            {**crash, "publish_copy": {**options, "max_bytes": 0}},
            {**crash, "journal_directory": str(claims)},
            {**crash, "recover": {"attempts": 21, "body_bytes": 112}},
            {**crash, "recover": {"attempts": 12, "body_bytes": 112}},
            {**crash, "publish": {"attempts": 103, "body_bytes": 1099}},
            {**crash, "publish": {"attempts": 104, "body_bytes": 1098}},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(Inconclusive):
                self.grant(prepared, crash=invalid)
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])
        packet = self.grant(prepared, crash=crash)
        grant = json.loads(packet)
        copy_bound = {**options, "device": claims.stat().st_dev, "inode": claims.stat().st_ino}
        self.assertEqual((grant["version"], grant["role"], grant["crash"]["publish_copy"]), (9, "publish", copy_bound))
        archive = json.loads(Path(self.allocations, f"launch-{WORKER}.preflight.json").read_bytes())
        self.assertEqual(archive["crash"], grant["crash"])
        self.assertNotIn("recover_copy", grant["crash"])
        (claims / "already-used").touch()
        journal = Path(self.journal, f"{CURRENT}-{WORKER}.jsonl")
        header = _encoded({"version": 1, "event": "run", "run_id": CURRENT})
        records = []
        for index in range(67):
            entry = f"28bee679-07a2-41aa-9b39-{index:012x}"
            records += [
                _encoded({"version": 1, "event": "dispatch", "id": entry, "method": "PUT",
                          "path_sha256": "a" * 64, "body_bytes": 5}),
                _encoded({"version": 1, "event": "outcome", "id": entry, "state": "ambiguous", "status": 201}),
            ]
        raw = header + b"".join(records)
        journal.write_bytes(raw.replace(b'"body_bytes":5', b'"body_bytes":6', 1))
        journal.chmod(0o600)
        observed = {"process": {"state": "killed_at_ready", "returncode": -9},
                    "evidence": {"state": "complete", "stdout_bytes": 6},
                    "journal": {"state": "unresolved", "files": 1, "attempts": 67, "unresolved": 67,
                                "journal_sha256": hashlib.sha256(raw).hexdigest()}}
        with self.assertRaisesRegex(Inconclusive, "publisher journal changed"):
            admission.seal_crash_recovery(packet, observed, b"READY\n", lambda: self.now)
        proof_path = Path(self.allocations, f"crash-proof-{WORKER}.json")
        self.assertFalse(proof_path.exists())
        journal.write_bytes(raw)
        archived_claims = claims.with_name("renamed-claims")
        claims.rename(archived_claims)
        claims.mkdir(mode=0o700)
        with self.assertRaisesRegex(Inconclusive, "publisher copy claims directory changed"):
            admission.seal_crash_recovery(packet, observed, b"READY\n", lambda: self.now)
        self.assertFalse(proof_path.exists())
        claims.rmdir()
        archived_claims.rename(claims)
        recovered = json.loads(admission.seal_crash_recovery(packet, observed, b"READY\n", lambda: self.now))
        self.assertEqual((recovered["version"], recovered["role"], recovered["expires_unix"]),
                         (9, "recover", grant["expires_unix"]))
        self.assertEqual(recovered["crash"], grant["crash"])
        self.assertEqual(recovered["proof_sha256"], hashlib.sha256(proof_path.read_bytes()).hexdigest())
        with self.assertRaises(FileExistsError):
            admission.seal_crash_recovery(packet, observed, b"READY\n", lambda: self.now)

    def test_reject_prior_scope_cost_query_rows_and_age_before_live_reads(self):
        def invalid_cost():
            with self.assertRaises(Inconclusive):
                self.prepare()
            self.snapshots_read.assert_not_called()
        for change in ("wrong url", "empty rows", "wrong date", "wrong account", "wrong currency", "future"):
            with self.subTest(change=change):
                evidence = copy.deepcopy(self.cost)
                if change == "wrong url":
                    evidence["url"] = "https://private.invalid/"
                if change == "empty rows":
                    evidence["response"]["properties"]["rows"] = []
                if change == "wrong date":
                    evidence["request"]["timePeriod"]["from"] = "2026-11-28T00:00:00Z"
                if change == "wrong account":
                    evidence["response"]["properties"]["rows"][0][2] = "sibling"
                if change == "wrong currency":
                    evidence["response"]["properties"]["rows"][0][4] = "USD"
                if change == "future":
                    evidence["started_at"] = stamp(self.now + dt.timedelta(seconds=1))
                self.write_cost(evidence)
                invalid_cost()
        self.write_cost(self.cost)
        with self.assertRaises(Inconclusive):
            self.prepare(trial_directory=self.registration, trial_run_id=CURRENT)
        self.snapshots_read.assert_not_called()
        self.schedules.assert_not_called()

    def test_changed_prior_witness_cannot_authorize_live_reads(self):
        target = self.prior.directory / f"{RUN}.cutoff-before.json"
        record = json.loads(target.read_bytes())
        record["write"]["request_id"] = WORKER
        target.write_bytes(_encoded(record))
        with self.assertRaisesRegex(Inconclusive, "target witness receipts changed"):
            self.prepare()
        self.snapshots_read.assert_not_called()

    def test_stale_current_schedule_or_snapshot_refuses_before_issuance(self):
        original = self.schedules.return_value["valid_until"]
        self.schedules.return_value["valid_until"] = stamp(self.now + dt.timedelta(seconds=59))
        with self.assertRaisesRegex(Inconclusive, "stale"):
            self.prepare()
        self.schedules.return_value["valid_until"] = original
        self.snapshots["account"]["captured_at"] = stamp(self.now - dt.timedelta(seconds=290))
        with self.assertRaisesRegex(Inconclusive, "stale"):
            self.prepare()
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])

    def test_grant_expiry_and_sas_replacement_fail_before_ticket(self):
        prepared = self.prepare()
        original_now = self.now
        self.now = prepared.deadline
        with self.assertRaisesRegex(Inconclusive, "expired"):
            self.grant(prepared)
        self.now = original_now
        self.sas_path.write_bytes(b"untrusted inputs")
        with self.assertRaises(Inconclusive):
            self.grant(prepared)
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])

    def test_v1_zero_or_multi_worker_plan_never_publishes_grant(self):
        for variant in ("v1", "zero", "multi"):
            with self.subTest(variant=variant):
                directory = self.directory(variant)
                plan = copy.deepcopy(self.worker_plan)
                if variant == "v1":
                    plan["version"] = 1
                    del plan["max_response_bytes"]
                    del plan["workers"][0]["response_bytes_per_attempt"]
                if variant == "zero":
                    plan["workers"][0]["response_bytes_per_attempt"] = 0
                if variant == "multi":
                    plan["workers"] += [{"id": LEASE, "attempts": 1, "body_bytes": 1, "response_bytes_per_attempt": 1}]
                    plan["max_response_bytes"] += 1
                anchor = create_plan(directory, plan)
                with self.assertRaises(Inconclusive):
                    self.prepare(allocation_directory=directory, anchor=anchor)
                self.assertEqual(os.listdir(directory), ["worker-plan.json"])
                self.snapshots_read.assert_not_called()

    def test_invalid_frozen_spend_or_cleanup_budget_precedes_live_reads(self):
        for budget in (
            {**self.budget, "estimated_micro_usd": {**self.budget["estimated_micro_usd"], "other": USD_LIMIT_MICRO}},
            {**self.budget, "cleanup": {**self.budget["cleanup"], "attempts": 100}},
        ):
            with self.subTest(budget=budget), self.assertRaises(Inconclusive):
                self.prepare(budget=budget)
        self.snapshots_read.assert_not_called()
        self.schedules.assert_not_called()
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])

    def test_grant_persistence_failure_keeps_worker_consumed(self):
        prepared = self.prepare()
        def fail_grant(directory, name, data):
            if name.startswith("grant-"):
                raise OSError("simulated sync fault")
            _create(directory, name, data)
        with patch("azure_metadata_admission._create", side_effect=fail_grant):
            with self.assertRaises(OSError):
                self.grant(prepared)
        self.assertEqual(set(os.listdir(self.allocations)), {
            "worker-plan.json", f"launch-{WORKER}.intent", f"worker-{WORKER}.ticket",
            f"launch-{WORKER}.preflight.json",
        })
        with self.assertRaisesRegex(Inconclusive, "already consumed"):
            self.grant(prepared)

    def test_second_fresh_allocation_cannot_issue_same_run_again(self):
        first = self.prepare()
        separate = self.directory("second-allocations")
        anchor = create_plan(separate, self.worker_plan)
        second = self.prepare(allocation_directory=separate, anchor=anchor)
        self.grant(first)
        with self.assertRaisesRegex(Inconclusive, "run intent.*already consumed"):
            self.grant(second)
        self.assertEqual(os.listdir(separate), ["worker-plan.json"])

    def test_refuses_changed_budget_or_current_cleanup_authorization_before_issuance(self):
        self.authorization.side_effect = Inconclusive("cleanup role differs")
        with self.assertRaisesRegex(Inconclusive, "cleanup role differs"):
            self.prepare()
        self.authorization.side_effect = None
        prepared = self.prepare()
        with self.assertRaisesRegex(Inconclusive, "frozen budget differs"):
            modified = {**self.budget, "estimated_micro_usd": dict.fromkeys(COMPONENTS, 999)}
            self.grant(prepared, budget=modified)
        self.assertEqual(os.listdir(self.allocations), ["worker-plan.json"])

    def test_replaced_allocation_inode_never_publishes_grant(self):
        prepared = self.prepare()
        os.rename(self.allocations, self.allocations + "-moved")
        os.mkdir(self.allocations, 0o700)
        with self.assertRaisesRegex(Inconclusive, "directory differs"):
            self.grant(prepared)
        self.assertEqual(os.listdir(self.allocations), [])


if __name__ == "__main__":
    unittest.main()
