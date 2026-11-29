import contextlib
import datetime as dt
import io
import json
import ssl
import subprocess
import unittest
from unittest.mock import Mock, patch

import azure_finalizer_evidence as finalizer
import test_azure_schedule_readback as schedule
from azure_preflight import ARM_API_VERSION, Inconclusive, RESOURCE_GROUP_API_VERSION, validate_config
from azure_schedule_readback import provider_minute
from test_watchdog_schedule import RUN, stamp

REQUEST = "6a348c00-3c27-4f3a-ab7a-7404190c7c69"
JOB_ID = "3f685d17-8e03-475f-a421-29cadfc9ece7"
NAME_SUFFIX = "9a65bc6e-a06d-4e02-94f3-dba59896e832"
TOKEN = "synthetic.ARM.bearer--do-not-copy"


def arm_response(status, code=None, *, raw=None):
    mock = Mock(status=status)
    if raw is None:
        raw = json.dumps({"error": {"code": code, "message": TOKEN}}).encode()
    mock.read.return_value = raw
    mock.getheader.side_effect = {"x-ms-correlation-request-id": REQUEST}.get
    return mock


class FinalizerEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.schedule = schedule.AzureScheduleReadbackTests()
        self.schedule.setUp()
        self.addCleanup(self.schedule.doCleanups)
        self.config = self.schedule.registration["config"]
        self.plan = self.schedule.plan["finalizer"]
        self.starts = provider_minute(self.plan["starts"])
        self.now = self.starts + dt.timedelta(minutes=2)
        self.group = validate_config(self.config)["account"].split("/providers/", 1)[0]
        self.account = validate_config(self.config)["account"]
        self.job_name = f"SCH_{self.plan['link_id']}_{NAME_SUFFIX}_639315821400000000"
        account = self.plan["automation_account_id"]
        self.job_path = f"{account}/jobs/{self.job_name}"
        self.job = {"id": self.job_path, "properties": {
            "jobId": JOB_ID, "status": "Completed", "jobScheduleId": None, "runbook": {"name": self.plan["runbook"]},
            "startTime": "2026-11-29T20:49:26.9253753+00:00", "endTime": "2026-11-29T20:49:57.0000001+00:00",
        }}
        self.source = self.schedule.azure[f"{account}/runbooks/{self.plan['runbook']}/content"]
        self.job_output = {"result": "delete_accepted", "status": 202, "request_id": REQUEST}
        self.schedule.azure.update({
            self.job_path: self.job,
            self.job_path + "/runbookContent": self.source[:-1],
            self.job_path + "/output": json.dumps(self.job_output).encode(),
        })
        self.lookup_job = self.patch("azure_cutoff_witness.fetch", side_effect=self.schedule.lookup)
        self.get_token = self.patch("azure_finalizer_evidence.read_cli_json", return_value={
            "accessToken": TOKEN, "tokenType": "Bearer", "subscription": self.config["subscription_id"],
        })
        self.connection = self.patch("azure_finalizer_evidence.http.client.HTTPSConnection")
        self.transport = self.connection.return_value
        self.transport.getresponse.side_effect = [
            arm_response(404, "ResourceGroupNotFound"), arm_response(404, "ResourceNotFound"),
        ]

    def patch(self, target, **kwargs):
        enrolled = patch(target, **kwargs)
        self.addCleanup(enrolled.stop)
        return enrolled.start()

    def invoke(self, job_name=None):
        return finalizer.observe(self.config, self.plan, job_name or self.job_name, lambda: self.now)

    def test_exact_live_job_and_two_typed_absences_with_arm_only_gets(self):
        report = self.invoke()
        self.assertEqual(report["result"], "finalizer_absence_observed")
        self.assertEqual(report["run_id"], RUN)
        self.assertEqual(report["evidence_scope"], "arm_absence_only")
        self.assertEqual(report["finalizer_job"]["job_name"], self.job_name)
        self.assertEqual(report["finalizer_job"]["job_id"], JOB_ID)
        self.assertEqual(report["group_lookup"]["absence_code"], "ResourceGroupNotFound")
        self.assertEqual(report["account_lookup"]["absence_code"], "ResourceNotFound")
        self.assertEqual(report["account_lookup"]["request_id"], REQUEST)
        self.assertNotIn(TOKEN, json.dumps(report))
        self.assertEqual(self.lookup_job.call_count, 3)
        self.get_token.assert_called_once_with([
            "az", "account", "get-access-token", "--subscription", self.config["subscription_id"],
            "--resource", "https://management.azure.com/", "--only-show-errors", "--output", "json",
        ])
        self.assertEqual(self.transport.request.call_count, 2)
        for call, resource, api in zip(self.transport.request.call_args_list, (self.group, self.account),
                                       (RESOURCE_GROUP_API_VERSION, ARM_API_VERSION)):
            self.assertEqual(call.args, ("GET", f"{resource}?api-version={api}"))
            self.assertEqual(call.kwargs["headers"]["Authorization"], f"Bearer {TOKEN}")
        for call in self.connection.call_args_list:
            self.assertEqual(call.args, ("management.azure.com",))
            self.assertEqual(call.kwargs["port"], 443)
            self.assertEqual(call.kwargs["timeout"], finalizer.REQUEST_TIMEOUT_SECONDS)
            self.assertTrue(call.kwargs["context"].check_hostname)
            self.assertEqual(call.kwargs["context"].verify_mode, ssl.CERT_REQUIRED)

    def test_raw_docstring_and_json_wrapped_executed_source_match_exact_bytes(self):
        self.assertTrue(self.source.startswith(b'"""'))
        for source in (self.source, json.dumps(self.source.decode()).encode()):
            with self.subTest(json_wrapped=source != self.source):
                self.schedule.azure[self.job_path + "/runbookContent"] = source
                self.transport.getresponse.side_effect = [
                    arm_response(404, "ResourceGroupNotFound"), arm_response(404, "StorageAccountNotFound"),
                ]
                self.assertEqual(self.invoke()["result"], "finalizer_absence_observed")

    def test_denied_generic_wrong_code_and_unavailable_group_fail_closed(self):
        for response in (arm_response(403, "ResourceGroupNotFound"), arm_response(200), arm_response(404),
                         arm_response(404, "ResourceNotFound"), arm_response(404, raw=b"not JSON"),
                         arm_response(404, raw=b" " * (finalizer.MAX_BODY + 1)), OSError("offline")):
            with self.subTest(response=response):
                self.transport.request.reset_mock()
                self.transport.getresponse.side_effect = [response]
                report = self.invoke()
                self.assertEqual(report["result"], "inconclusive")
                self.assertNotIn("account_lookup", report)
                self.assertNotIn(TOKEN, json.dumps(report))
                self.assertEqual(self.transport.request.call_count, 1)

    def test_group_absence_is_separate_from_inconclusive_account_lookup(self):
        self.transport.getresponse.side_effect = [arm_response(404, "ResourceGroupNotFound"), arm_response(403)]
        report = self.invoke()
        self.assertEqual(report["result"], "inconclusive")
        self.assertEqual(report["group_lookup"]["absence_code"], "ResourceGroupNotFound")
        self.assertEqual(report["account_lookup"]["status"], 403)
        self.assertEqual(self.transport.request.call_count, 2)

    def test_unarmed_wrong_source_and_unaccepted_job_never_request_group(self):
        wrong_link = self.job_name.replace(self.plan["link_id"], self.schedule.plan["blob"]["link_id"])
        for name in (JOB_ID, wrong_link, self.job_name.replace("639315821400000000", "639315817800000000")):
            with self.subTest(name=name), self.assertRaises(Inconclusive):
                self.invoke(name)
        self.lookup_job.assert_not_called()

        path = self.job_path + "/runbookContent"
        self.schedule.azure[path] = self.source.replace(b"RESOURCE", b"DIFFERENT") + b"x"
        with self.assertRaisesRegex(Inconclusive, "source differs"):
            self.invoke()
        self.schedule.azure[path] = self.source
        self.schedule.azure[self.job_path + "/output"] = json.dumps({**self.job_output, "status": 403}).encode()
        with self.assertRaisesRegex(Inconclusive, "accepted deletion"):
            self.invoke()
        self.get_token.assert_not_called()
        self.transport.request.assert_not_called()

    def test_expired_window_and_wrong_owner_subscription_send_no_arm_token(self):
        deadline = self.starts + dt.timedelta(hours=24)
        original_now = self.now
        self.now = deadline
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.lookup_job.assert_not_called()
        self.get_token.assert_not_called()
        self.now = original_now
        self.get_token.return_value["subscription"] = JOB_ID
        with self.assertRaisesRegex(Inconclusive, "invalid owner ARM token"):
            self.invoke()
        self.transport.request.assert_not_called()

    def test_observation_window_is_rechecked_between_group_and_account(self):
        group_result = arm_response(404, "ResourceGroupNotFound")

        def slow_group():
            self.now = self.starts + dt.timedelta(hours=24)
            return group_result

        self.transport.getresponse.side_effect = slow_group
        report = self.invoke()
        self.assertEqual(report["result"], "inconclusive")
        self.assertIn("group_lookup", report)
        self.assertNotIn("account_lookup", report)
        self.assertEqual(self.transport.request.call_count, 1)

    def test_cli_saves_only_private_sanitized_evidence_and_refuses_overwrite(self):
        directory = self.schedule.directory
        config = directory / "config.json"
        plan = directory / "finalizer-plan.json"
        output = directory / "out.json"
        config.write_text(json.dumps(self.config))
        plan.write_text(json.dumps(self.plan))
        result = self.invoke()
        args = ["azure_finalizer_evidence.py", str(config), str(plan), self.job_name, str(output)]
        with patch("sys.argv", args), patch("azure_finalizer_evidence.observe", return_value=result) as observe, \
                contextlib.redirect_stdout(io.StringIO()) as stdout:
            self.assertEqual(finalizer.main(), 0)
            self.assertEqual(finalizer.main(), 2)
        observe.assert_called_once()
        self.assertEqual(output.stat().st_mode & 0o777, 0o600)
        self.assertEqual(json.loads(output.read_text()), result)
        self.assertNotIn(TOKEN, output.read_text() + stdout.getvalue())

    def test_cli_token_failure_does_not_echo_process_errors(self):
        self.get_token.side_effect = subprocess.CalledProcessError(1, ["az"], output=TOKEN)
        with self.assertRaisesRegex(Inconclusive, "owner ARM token unavailable") as raised:
            self.invoke()
        self.assertNotIn(TOKEN, str(raised.exception))
        self.transport.request.assert_not_called()


if __name__ == "__main__":
    unittest.main()
