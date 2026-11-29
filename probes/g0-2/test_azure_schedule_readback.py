import contextlib
import copy
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import stat
import sys
import tempfile
import unittest
from unittest.mock import patch

import azure_blob_cutoff_runbook as blob
import azure_empty_group_watchdog as group
import azure_schedule_readback as check
from azure_preflight import Inconclusive, read_cli_bytes
from test_watchdog_schedule import LEASE, RUN, fixture, stamp
from watchdog_schedule import read_registration, register


class AzureScheduleReadbackTests(unittest.TestCase):
    def setUp(self):
        self.now = dt.datetime(2026, 11, 29, 20, 35, tzinfo=dt.timezone.utc)
        temp = tempfile.TemporaryDirectory(dir=os.path.realpath("/tmp"))
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        config, snapshots = fixture(self.now)
        config["max_snapshot_age_seconds"] = 120
        blob_start = self.now + dt.timedelta(minutes=8)
        with patch("watchdog_schedule.capture", return_value=snapshots):
            register(str(self.directory), config, LEASE, stamp(blob_start), now=self.now)
        self.registration = read_registration(str(self.directory), RUN)
        self.subscription = config["subscription_id"]
        self.plan = {
            "blob": self.job("10000000-1a3f-4a95-9ebe-af21a4e14b65", "20000000-3587-4885-86d1-29e7209a6640",
                             "G02BlobCutoff", "30000000-989a-4cc8-8775-26e546e47c60", "rsg02watch100000001a3"),
            "finalizer": self.job("d94978bc-30ef-4678-8ff3-6360ef6f1515", "45faa6b5-a530-4319-8bb8-6398f420d821",
                                  "G02GroupFinalizer", "98225ac0-6dc1-49af-8064-17ea08fa4195", "rsg02watchd94978bc30e"),
        }
        self.plan["blob"]["expires"] = stamp(blob_start + dt.timedelta(minutes=3))
        final = self.plan["finalizer"]
        final.update(group_created=stamp(self.now - dt.timedelta(minutes=1)),
                     account_not_before=stamp(self.now - dt.timedelta(seconds=30)),
                     starts=stamp(blob_start + dt.timedelta(minutes=6)),
                     expires=stamp(blob_start + dt.timedelta(minutes=30)))
        with contextlib.redirect_stdout(io.StringIO()) as rendered:
            group.render((self.subscription, RUN, config["region"], final["group_created"], final["starts"],
                          final["expires"], final["account_not_before"]), finalizer=True)
        sources = [blob.render(self.registration, self.plan["blob"]["expires"]).encode(),
                   rendered.getvalue().encode()]
        self.azure = {}
        for role, source, starts in zip(self.plan, sources, (blob_start, check.provider_minute(final["starts"]))):
            job = self.plan[role]
            job["source_sha256"] = hashlib.sha256(source).hexdigest()
            bucket, group_run, account = check.job_scope(job, self.subscription)
            runbook = account + "/runbooks/" + job["runbook"]
            schedule = account + "/schedules/" + job["schedule"]
            link = account + "/jobSchedules/" + job["link_id"]
            self.azure.update({
                bucket: {"id": bucket, "properties": {"provisioningState": "Succeeded"},
                         "tags": {"purpose": "rockstream-g02-automation", "run": group_run}},
                account: {"id": account, "identity": {"type": "SystemAssigned", "principalId": job["principal_id"]}},
                runbook: {"id": runbook, "properties": {"state": "Published", "runtimeEnvironment": "Python-3.10",
                                                         "runbookType": "Python"}},
                runbook + "/content": source[:-1] if role == "blob" else source,
                schedule: {"id": schedule, "properties": {"isEnabled": True, "frequency": "OneTime", "timeZone": "UTC",
                                                           "startTime": starts.isoformat(), "nextRun": starts.isoformat()}},
                account + "/jobSchedules": {"value": [{"id": link, "properties": {
                    "runbook": {"name": job["runbook"]}, "schedule": {"name": job["schedule"]}, "parameters": {},
                }}]},
            })

    def job(self, automation_run, principal, runbook, link, account):
        return {"automation_account_id": f"/subscriptions/{self.subscription}/resourceGroups/rockstream-g02-automation-"
                f"{automation_run}/providers/Microsoft.Automation/automationAccounts/{account}",
                "principal_id": principal, "runbook": runbook, "schedule": runbook + "OnceMinute", "link_id": link}

    def lookup(self, subscription, path, api=check.API, raw=False):
        self.assertEqual(subscription, self.subscription)
        resource = self.azure[path]
        self.assertEqual(raw, isinstance(resource, bytes))
        return resource

    def readback(self, now=None, plan=None):
        with patch.object(check, "fetch", side_effect=self.lookup):
            return check.readback(self.registration, plan or self.plan, now or (lambda: self.now))

    def test_exact_scope_and_live_observed_link_shape(self):
        result = self.readback()
        self.assertEqual(result["result"], "schedules_observed")
        self.assertEqual(result["run_id"], RUN)
        self.assertTrue(result["blob"]["link_id"].endswith(self.plan["blob"]["link_id"]))
        self.assertNotEqual(result["blob"]["source_sha256"], result["blob"]["published_sha256"])
        self.assertEqual(result["finalizer"]["source_sha256"], result["finalizer"]["published_sha256"])
        self.assertNotIn(LEASE, json.dumps(result))
        self.assertEqual(result["valid_until"], stamp(self.now + dt.timedelta(minutes=2)))

    def test_readback_requires_owner_tags_and_pinned_principal(self):
        account = self.plan["blob"]["automation_account_id"]
        bucket, _, _ = check.job_scope(self.plan["blob"], self.subscription)
        for scope, data in (
            (bucket, {"tags": {"purpose": "other", "run": RUN}}),
            (account, {"identity": {"type": "SystemAssigned", "principalId": RUN}}),
        ):
            with self.subTest(scope=scope), patch.dict(self.azure[scope], data), self.assertRaises(Inconclusive):
                self.readback()

    def test_disabled_shifted_recurring_and_stale_jobs_fail_closed(self):
        schedule = self.plan["blob"]["automation_account_id"] + "/schedules/" + self.plan["blob"]["schedule"]
        for key, value in (("isEnabled", False), ("startTime", "2026-11-29T20:42:00+00:00"),
                           ("nextRun", None), ("frequency", "Hour"), ("timeZone", "Europe/Oslo")):
            with self.subTest(key=key), patch.dict(self.azure[schedule]["properties"], {key: value}):
                with self.assertRaises(Inconclusive):
                    self.readback()
        for end in (self.now - dt.timedelta(seconds=1), self.now + dt.timedelta(minutes=2)):
            with self.subTest(end=end), self.assertRaisesRegex(Inconclusive, "expired before completion"):
                self.readback(now=iter((self.now, end)).__next__)
        with patch.object(check, "fetch") as fetch, self.assertRaisesRegex(Inconclusive, "stale"):
            check.readback(self.registration, self.plan, lambda: self.now + dt.timedelta(minutes=6))
        fetch.assert_not_called()

    def test_wrong_config_hash_identity_windows_fail_before_arm(self):
        for role, key, value in (
            ("blob", "automation_account_id", "https://outside.invalid"),
            ("blob", "source_sha256", "0" * 64),
            ("finalizer", "starts", self.plan["blob"]["expires"]),
            ("finalizer", "account_not_before", self.plan["finalizer"]["starts"]),
            ("finalizer", "principal_id", self.plan["blob"]["principal_id"]),
        ):
            changed = copy.deepcopy(self.plan)
            changed[role][key] = value
            with self.subTest(key=key), patch.object(check, "fetch") as fetch, self.assertRaises(Inconclusive):
                check.readback(self.registration, changed, lambda: self.now)
            fetch.assert_not_called()

    def test_only_single_lf_omission_allowed_and_link_must_be_unique(self):
        account = self.plan["blob"]["automation_account_id"]
        runbook = account + "/runbooks/" + self.plan["blob"]["runbook"]
        with patch.dict(self.azure, {runbook + "/content": self.azure[runbook + "/content"] + b" "}), \
                self.assertRaisesRegex(Inconclusive, "source mismatch"):
            self.readback()
        key = account + "/jobSchedules"
        exact = self.azure[key]["value"][0]
        extra = copy.deepcopy(exact)
        extra["properties"]["runbook"]["name"] = "ExtraRunbook"
        wrong = copy.deepcopy(exact)
        wrong["id"] += "suffix"
        for invalid in ({"value": [exact, extra]}, {"value": [exact, exact]},
                        {"value": [wrong]}, {"value": [exact], "nextLink": "https://outside.invalid"}):
            with self.subTest(invalid=invalid), patch.dict(self.azure, {key: invalid}):
                with self.assertRaises(Inconclusive):
                    self.readback()

    def test_fixed_authenticated_get_uses_bounded_raw_stdout_and_private_receipt(self):
        with patch.object(check, "read_cli_bytes", return_value=b"contents") as cli:
            self.assertEqual(check.fetch(self.subscription, "/exact/content", raw=True), b"contents")
            cli.assert_called_once_with(["az", "rest", "--method", "get", "--url",
                "https://management.azure.com/exact/content?api-version=2024-10-23", "--subscription",
                self.subscription, "--only-show-errors", "--output-file", "/dev/stdout", "--output", "none"])

        output_bytes = read_cli_bytes([sys.executable, "-c",
                                       "import os; os.write(1, bytes((65, 13, 10)))"])
        self.assertEqual(output_bytes, b"A\r\n")

        owner_plan = self.directory / "plan.json"
        owner_plan.write_text(json.dumps(self.plan))
        output = self.directory / "receipt.json"
        expected = self.readback()
        with patch("sys.argv", ["verify", str(self.directory), RUN, str(owner_plan), str(output)]), \
                patch.object(check, "readback", return_value=expected) as verify, contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(check.main(), 0)
            self.assertEqual(check.main(), 2)
        self.assertEqual(verify.call_count, 1)
        self.assertEqual(json.loads(output.read_text()), expected)
        self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o600)
