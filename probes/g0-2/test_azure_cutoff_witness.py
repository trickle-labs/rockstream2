import datetime as dt
import json
import os
import ssl
import unittest
from unittest.mock import Mock, patch
from urllib.parse import urlencode

import azure_cutoff_witness as witness
import test_azure_schedule_readback as schedule
from azure_preflight import Inconclusive, timestamp
from test_watchdog_schedule import ACCOUNT, LEASE, NAME, RUN, fixture, stamp

JOB = "e60b82a8-788b-46e2-8d26-20a7d5df92a2"
NAME_SUFFIX = "9a65bc6e-a06d-4e02-94f3-dba59896e832"
REQUEST = "6a348c00-3c27-4f3a-ab7a-7404190c7c69"
ETAG = '"test-version"'
SIG = "A" * 43 + "="


def response(status, error=None, etag=None, length=None, request_id=REQUEST):
    headers = {"x-ms-request-id": request_id, "x-ms-error-code": error, "ETag": etag, "Content-Length": length}
    result = Mock(status=status)
    result.getheaders.return_value = [(key, value) for key, value in headers.items() if value is not None]
    return result


class CutoffWitnessTests(unittest.TestCase):
    def test_v2_witness_records_fresh_sibling_guard_before_write(self):
        registration = {**self.registration, 'version':2}
        self.snapshots['account']['resource']['properties'].pop('immutableStorageWithVersioning')
        effective = {'status':200, 'request_id':REQUEST, 'client_request_id':JOB,
                     'container_immutability':False, 'account_immutability':'unknown'}
        guard = {'result':'sibling_schedule_observed', 'run_id':RUN,
                 'valid_until':stamp(self.now+dt.timedelta(minutes=2))}
        with patch('azure_cutoff_witness.read_registration', return_value=registration), \
             patch('azure_preflight.trial_container_observation', return_value=effective), \
             patch('azure_sibling_cleanup_readback.observe', return_value=guard) as observe:
            result = witness.witness('before', str(self.directory), RUN, self.plan, str(self.sas_path),
                                     None, lambda:self.now, {}, {}, LEASE)
        self.assertEqual(result['result'], 'before_witness_observed')
        self.assertEqual(result['sibling_cleanup_guard'], guard)
        self.assertEqual(observe.call_count, 1)
        self.assertNotIn(LEASE, json.dumps(result))

    def test_trial_missing_sibling_guard_refuses_before_write(self):
        registration = {**self.registration, "version": 2}
        receipt = {"result": "schedules_observed", "run_id": RUN,
                   "valid_until": stamp(self.now + dt.timedelta(minutes=3)), "observed_at": stamp(self.now)}
        with patch("azure_cutoff_witness.capture_storage_registration", return_value=self.snapshots), \
             patch("azure_cutoff_witness.readback", return_value=receipt), \
             patch("azure_cutoff_witness.check", return_value={"account_immutability":"unknown"}), \
             patch("azure_cutoff_witness.blob_request") as dispatch:
            with self.assertRaisesRegex(Inconclusive, "sibling cleanup guard"):
                witness.before(None, str(self.directory), registration, self.plan, b"sas", {}, lambda: self.now)
            dispatch.assert_not_called()

    def test_trial_missing_fresh_observation_refuses_before_any_write(self):
        registration = {**self.registration, "version": 2}
        receipt = {"result": "schedules_observed", "run_id": RUN,
                   "valid_until": stamp(self.now + dt.timedelta(minutes=3)), "observed_at": stamp(self.now)}
        with patch("azure_cutoff_witness.capture_storage_registration", return_value=self.snapshots), \
             patch("azure_cutoff_witness.readback", return_value=receipt), \
             patch("azure_cutoff_witness.check", return_value=None), \
             patch("azure_cutoff_witness._create"), \
             patch("azure_cutoff_witness.blob_request", return_value=({"status": 201}, None, None)) as dispatch:
            with self.assertRaises(Inconclusive):
                witness.before(None, str(self.directory), registration, self.plan, b"sas", {}, lambda: self.now)
            dispatch.assert_not_called()

    def setUp(self):
        self.schedule = schedule.AzureScheduleReadbackTests()
        self.schedule.setUp()
        self.addCleanup(self.schedule.doCleanups)
        self.plan = self.schedule.plan
        self.registration = self.schedule.registration
        self.directory = self.schedule.directory
        self.now = self.schedule.now
        self.blob_start = timestamp(self.registration["deadline"])
        self.finalizer_start = timestamp(self.plan["finalizer"]["starts"])
        self.sas_path = self.directory / "writer.sas"
        self.sas = self.token()
        self.write_sas(self.sas)
        _, self.snapshots = fixture(self.now)
        for resource in self.snapshots.values():
            resource["captured_at"] = stamp(self.now)
        self.snapshots["account"]["resource"]["properties"]["creationTime"] = timestamp(
            self.registration["created_at"]).strftime("%Y-%m-%dT%H:%M:%S.%f") + "6Z"
        self.snapshots["container"]["resource"]["properties"].update(
            leaseStatus="Locked", leaseState="Leased", leaseDuration="Infinite")
        account = self.plan["blob"]["automation_account_id"]
        link = self.plan["blob"]["link_id"]
        self.job_name = f"SCH_{link}_{NAME_SUFFIX}_639315817800000000"
        self.job_path = f"{account}/jobs/{self.job_name}"
        self.job_start = "2026-11-29T20:43:26.9253753+00:00"
        self.job_end = "2026-11-29T20:44:12.0000001+00:00"
        self.job = {
            "id": self.job_path,
            "properties": {"jobId": JOB, "status": "Completed", "runbook": {"name": self.plan["blob"]["runbook"]},
                           "startTime": self.job_start, "endTime": self.job_end, "parameters": {}},
        }
        published = self.schedule.azure[f"{account}/runbooks/{self.plan['blob']['runbook']}/content"]
        self.output = {"result": "container_cutoff_observed", "delete_status": 202, "verification_status": 404,
                       **dict.fromkeys(("delete_request_id", "delete_client_request_id", "verification_request_id"), REQUEST)}
        self.schedule.azure.update({
            self.job_path: self.job,
            self.job_path + "/runbookContent": published,
            self.job_path + "/output": json.dumps(self.output).encode(),
        })
        self.capture = self.patch("azure_cutoff_witness.capture", return_value=self.snapshots)
        self.patch("azure_schedule_readback.fetch", side_effect=self.schedule.lookup)
        self.job_lookup = self.patch("azure_cutoff_witness.fetch", side_effect=self.schedule.lookup)
        self.connection = self.patch("azure_cutoff_witness.http.client.HTTPSConnection")
        self.transport = self.connection.return_value
        self.transport.getresponse.side_effect = self.responses()

    def patch(self, target, **kwargs):
        enrolled = patch(target, **kwargs)
        self.addCleanup(enrolled.stop)
        return enrolled.start()

    def token(self, **changes):
        start = stamp(self.now - dt.timedelta(minutes=1))
        end = stamp(self.finalizer_start + dt.timedelta(minutes=2))
        fields = {"sp": "rcwdl", "spr": "https", "sr": "c", "st": start, "se": end, "sv": "2023-11-03",
                  "sig": SIG, "skt": start, "ske": end, "skoid": REQUEST, "sktid": JOB, "sks": "b", "skv": "2023-11-03"}
        return urlencode({**fields, **changes})

    def write_sas(self, value):
        self.sas_path.write_text(value + "\n")
        self.sas_path.chmod(0o600)

    def responses(self, late=None):
        return [response(201, etag=ETAG), response(200, etag=ETAG, length=str(len(witness.BODY))),
                response(404, "ContainerNotFound"), late or response(404, "ContainerNotFound")]

    def invoke(self, phase, run=RUN, job_name=None):
        return witness.witness(phase, str(self.directory), run, self.plan, str(self.sas_path),
                               (job_name or self.job_name) if phase == "after" else None, lambda: self.now)

    def invoke_before_cutoff(self):
        result = self.invoke("before")
        self.assertEqual(result["result"], "before_witness_observed")
        self.now = self.blob_start + dt.timedelta(minutes=2)
        return result

    def test_two_invocations_pin_same_capability_and_exact_four_requests(self):
        # A local debugging environment cannot turn on credential-bearing TLS key logs.
        keylog = self.directory / "keys.log"
        with patch.dict(os.environ, {"SSLKEYLOGFILE": str(keylog)}):
            before = self.invoke_before_cutoff()
        self.assertFalse(keylog.exists())
        # The provider can return either plain output or a JSON-encoded string.
        for key in (self.job_path + "/runbookContent", self.job_path + "/output"):
            self.schedule.azure[key] = json.dumps(self.schedule.azure[key].decode()).encode()
        after = self.invoke("after")
        self.assertEqual(after["result"], "cutoff_witness_observed")
        self.assertEqual(after["cutoff_job"]["job_id"], JOB)
        self.assertEqual(after["cutoff_job"]["job_name"], self.job_name)
        self.assertEqual(self.job_lookup.call_count, 3)
        self.assertEqual(self.connection.call_count, 4)
        for call in self.connection.call_args_list:
            self.assertEqual(call.args, (f"{ACCOUNT}.blob.core.windows.net",))
            self.assertEqual(call.kwargs["port"], 443)
            self.assertEqual(call.kwargs["timeout"], witness.REQUEST_TIMEOUT_SECONDS)
            tls = call.kwargs["context"]
            self.assertTrue(tls.check_hostname)
            self.assertEqual(tls.verify_mode, ssl.CERT_REQUIRED)
            self.assertIsNone(getattr(tls, 'keylog_filename', None))
        requests = self.transport.request.call_args_list
        expected = [("PUT", witness.BEFORE_KEY), ("HEAD", witness.BEFORE_KEY),
                    ("HEAD", witness.BEFORE_KEY), ("PUT", witness.LATE_KEY)]
        for call, (method, key) in zip(requests, expected):
            self.assertEqual(call.args, (method, f"/{NAME}/{NAME}/{key}?{self.sas}"))
            self.assertEqual(call.kwargs["headers"]["x-ms-version"], witness.AZURE_VERSION)
            self.assertEqual(call.kwargs["body"], witness.BODY if method == "PUT" else None)
            self.assertEqual(call.kwargs["headers"].get("If-None-Match"), "*" if method == "PUT" else None)
        self.assertEqual(requests[1].kwargs["headers"]["If-Match"], ETAG)
        self.assertNotIn("If-Match", requests[2].kwargs["headers"])
        for phase, receipt in (("before", before), ("after", after)):
            receipt_path = self.directory / f"{RUN}.cutoff-{phase}.json"
            data = receipt_path.read_text()
            self.assertEqual(json.loads(data), receipt)
            self.assertEqual(receipt_path.stat().st_mode & 0o777, 0o600)
            self.assertNotIn(self.sas, data)
            self.assertNotIn(SIG, data)
            self.assertNotIn(LEASE, data)
            self.assertNotIn(ETAG, data)
        with self.assertRaises(OSError):
            self.invoke("after")
        self.assertEqual(self.transport.request.call_count, 4)

    def test_owner_or_sibling_registration_and_invalid_capability_never_dispatch(self):
        for run in ("grovetest3", "0ad433f1-0000-4ab2-bf3c-000000000000"):
            with self.subTest(run=run), self.assertRaises((OSError, Inconclusive)):
                self.invoke("before", run)
        for token in (self.token(sr="b"), self.token(spr="http"), self.token(se=stamp(self.blob_start)),
                      self.sas + "&sig=duplicate", self.sas + "&redirect=x"):
            self.write_sas(token)
            with self.subTest(token_case=len(token)), self.assertRaises(Inconclusive):
                self.invoke("before")
        self.write_sas(self.sas)
        self.sas_path.chmod(0o644)
        with self.assertRaises(Inconclusive):
            self.invoke("before")
        self.capture.assert_not_called()
        self.transport.request.assert_not_called()

    def test_stale_missing_or_incorrect_schedule_and_inactive_lease_never_dispatch(self):
        future = stamp(self.now + dt.timedelta(minutes=4))
        for result in ({"result": "schedules_observed", "run_id": RUN,
                        "observed_at": stamp(self.now), "valid_until": stamp(self.now)},
                       {"result": "schedules_observed", "run_id": "sibling",
                        "observed_at": stamp(self.now), "valid_until": future}):
            with patch("azure_cutoff_witness.readback", return_value=result), self.assertRaises(Inconclusive):
                self.invoke("before")
        with patch("azure_cutoff_witness.readback", side_effect=Inconclusive("missing")), self.assertRaises(Inconclusive):
            self.invoke("before")
        self.snapshots["container"]["resource"]["properties"]["leaseDuration"] = "Fixed"
        with self.assertRaises(Inconclusive):
            self.invoke("before")
        self.transport.request.assert_not_called()

    def test_scope_capability_job_shape_and_wrong_source_never_dispatch_after(self):
        self.invoke_before_cutoff()
        with self.assertRaises(Inconclusive):
            self.invoke("before")
        sibling_job = self.job_name.replace(self.plan["blob"]["link_id"], self.plan["finalizer"]["link_id"])
        wrong_minute = self.job_name.replace("639315817800000000", "639315818400000000")
        for name in (JOB, sibling_job, wrong_minute):
            with self.subTest(name=name), self.assertRaisesRegex(Inconclusive, "armed schedule link"):
                self.invoke("after", job_name=name)
        self.job_lookup.assert_not_called()
        self.write_sas(self.token(sig="B" * 43 + "="))
        with self.assertRaisesRegex(Inconclusive, "capability changed"):
            self.invoke("after")
        self.write_sas(self.sas)
        self.job["properties"]["runbook"]["name"] = self.plan["finalizer"]["runbook"]
        with self.assertRaisesRegex(Inconclusive, "complete in its window"):
            self.invoke("after")
        self.job["properties"]["runbook"]["name"] = self.plan["blob"]["runbook"]
        path = self.job_path + "/runbookContent"
        source = self.schedule.azure[path]
        self.schedule.azure[path] = b"wrong source"
        with self.assertRaisesRegex(Inconclusive, "source differs"):
            self.invoke("after")
        self.schedule.azure[path] = source
        self.schedule.azure[self.job_path + "/output"] = json.dumps({**self.output, "verification_status": 403}).encode()
        with self.assertRaisesRegex(Inconclusive, "typed deletion"):
            self.invoke("after")
        self.now = self.finalizer_start
        with self.assertRaises(Inconclusive):
            self.invoke("after")
        self.assertEqual(self.transport.request.call_count, 2)

    def test_job_window_refuses_imprecise_short_cutoff_or_expiry_boundary(self):
        self.invoke_before_cutoff()
        self.now = self.blob_start + dt.timedelta(minutes=4)
        for end in ("2026-11-29T20:43:56.9253752+00:00", self.plan["blob"]["expires"]):
            self.job["properties"]["endTime"] = end
            with self.subTest(end=end), self.assertRaisesRegex(Inconclusive, "complete in its window"):
                self.invoke("after")
        self.assertEqual(self.transport.request.call_count, 2)

    def test_non_typed_head_never_reads_or_writes_again(self):
        self.transport.getresponse.side_effect = self.responses()[:2] + [response(404, "BlobNotFound")]
        self.invoke_before_cutoff()
        self.assertEqual(self.invoke("after")["result"], "inconclusive")
        self.assertEqual(self.transport.request.call_count, 3)

    def test_revoked_writer_access_is_inconclusive(self):
        self.transport.getresponse.side_effect = self.responses()[:2] + [response(403)]
        self.invoke_before_cutoff()
        after = self.invoke("after")
        self.assertEqual(after["result"], "inconclusive")
        self.assertEqual(after["read"]["status"], 403)
        self.assertNotIn("late_write", after)

    def test_late_create_success_is_reported_as_failure(self):
        self.transport.getresponse.side_effect = self.responses(late=response(201))
        self.invoke_before_cutoff()
        self.assertEqual(self.invoke("after")["result"], "cutoff_witness_failed")
        self.assertEqual(self.transport.request.call_count, 4)

    def test_snapshot_fresh_at_check_but_too_old_for_dispatch_never_writes(self):
        self.snapshots["account"]["captured_at"] = stamp(self.now - dt.timedelta(seconds=110))
        with self.assertRaises(Inconclusive):
            self.invoke("before")
        self.transport.request.assert_not_called()

    def test_before_head_is_refused_if_put_used_up_the_snapshot_margin(self):
        def slow_write():
            self.now += dt.timedelta(seconds=116)
            return response(201, etag=ETAG)

        self.transport.getresponse.side_effect = slow_write
        self.assertEqual(self.invoke("before")["result"], "inconclusive")
        self.assertEqual(self.transport.request.call_count, 1)

    def test_late_write_is_refused_if_head_used_up_the_finalizer_margin(self):
        self.invoke_before_cutoff()

        def slow_read():
            self.now = self.finalizer_start - dt.timedelta(seconds=4)
            return response(404, "ContainerNotFound")

        self.transport.getresponse.side_effect = slow_read
        self.assertEqual(self.invoke("after")["result"], "inconclusive")
        self.assertEqual(self.transport.request.call_count, 3)

    def test_failed_before_has_durable_no_retry_and_never_authorizes_after(self):
        self.transport.getresponse.side_effect = [response(412)]
        self.assertEqual(self.invoke("before")["result"], "inconclusive")
        with self.assertRaises(OSError):
            self.invoke("before")
        self.now = self.blob_start + dt.timedelta(minutes=1)
        with self.assertRaises(Inconclusive):
            self.invoke("after")
        self.assertEqual(self.transport.request.call_count, 1)

    def test_failed_write_records_only_allowlisted_azure_error_code(self):
        self.transport.getresponse.side_effect = [response(403, "AuthorizationPermissionMismatch")]
        result = self.invoke("before")
        self.assertEqual(result["result"], "inconclusive")
        self.assertEqual(result["write"]["error_code"], "AuthorizationPermissionMismatch")
        receipt = (self.directory / f"{RUN}.cutoff-before.json").read_text()
        self.assertNotIn(self.sas, receipt)

    def test_untrusted_or_duplicate_error_headers_are_not_recorded(self):
        for headers in ([('x-ms-error-code', self.sas)],
                        [('x-ms-error-code', 'AuthorizationFailure'),
                         ('X-Ms-Error-Code', 'AuthenticationFailed')]):
            reply = response(403)
            reply.getheaders.return_value += headers
            self.transport.getresponse.side_effect = [reply]
            observed, _, _ = witness.blob_request(self.registration['config'], self.sas.encode(), 'PUT', 'diagnostic')
            self.assertNotIn('error_code', observed)
        self.transport.getresponse.side_effect = [response(200, 'AuthorizationFailure')]
        observed, _, _ = witness.blob_request(self.registration['config'], self.sas.encode(), 'HEAD', 'diagnostic')
        self.assertNotIn('error_code', observed)


if __name__ == "__main__":
    unittest.main()
