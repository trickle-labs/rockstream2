import datetime as dt
import json
import hashlib
import ssl
import unittest
from unittest.mock import Mock, patch

import azure_sibling_evidence as sibling
from azure_preflight import Inconclusive
import test_azure_cutoff_witness as witness_test
from test_azure_cutoff_witness import ETAG, REQUEST, response
from test_watchdog_schedule import ACCOUNT, RUN
from worker_allotments import _encoded


class SiblingTests(unittest.TestCase):
    def setUp(self):
        self.harness = witness_test.CutoffWitnessTests()
        self.harness.setUp()
        self.addCleanup(self.harness.doCleanups)
        for name in ("directory", "registration", "plan", "now", "blob_start", "finalizer_start", "job_name"):
            setattr(self, name, getattr(self.harness, name))
        self.head = self.patch("azure_sibling_evidence.http.client.HTTPSConnection")
        self.token_read = self.patch("azure_sibling_evidence.read_cli_bytes", return_value=b"fake.owner.token\n")
        self.head.return_value.getresponse.return_value = response(200, etag=ETAG)

    def patch(self, target, **kwargs):
        enrolled = patch(target, **kwargs)
        self.addCleanup(enrolled.stop)
        return enrolled.start()

    def sibling(self, phase):
        return sibling.run(phase, str(self.directory), RUN, self.plan, lambda: self.now)

    def prepare(self):
        before = self.sibling("before")
        self.now += dt.timedelta(seconds=1)
        binding = {name: hashlib.sha256(_encoded(value)).hexdigest() for name, value in
                   (("registration_sha256", self.registration), ("plan_sha256", self.plan))}
        binding["sas_sha256"] = "a" * 64
        for phase in ("before", "after"):
            path = self.directory / f"{RUN}.cutoff-{phase}.intent"
            path.write_text(json.dumps(binding))
            path.chmod(0o600)
        first = {"result": "before_witness_observed", "run_id": RUN,
                 "primary_endpoint": self.registration["config"]["primary_blob_endpoint"],
                 "observed_at": sibling.stamp(self.now)}
        self.now = self.blob_start + dt.timedelta(minutes=2)
        final = {"result": "cutoff_witness_observed", "run_id": RUN,
                 "primary_endpoint": first["primary_endpoint"], "observed_at": sibling.stamp(self.now),
                 "cutoff_job": {"job_name": self.job_name, "job_id": "e60b82a8-788b-46e2-8d26-20a7d5df92a2",
                                "start": sibling.stamp(self.blob_start), "end": sibling.stamp(self.blob_start + dt.timedelta(minutes=1)),
                                "delete_request_id": REQUEST, "delete_client_request_id": REQUEST, "verification_request_id": REQUEST}}
        for phase, value in (("before", first), ("after", final)):
            path = self.directory / f"{RUN}.cutoff-{phase}.json"
            path.write_bytes(_encoded(value))
            path.chmod(0o600)
        self.now += dt.timedelta(seconds=1)
        return before

    def test_owner_head_before_and_after_exact_job(self):
        before = self.prepare()
        after = self.sibling("after")
        self.assertEqual(before["result"], "sibling_before_observed")
        self.assertEqual(after["result"], "sibling_after_observed")
        self.assertEqual(before["observation"]["etag_sha256"], after["observation"]["etag_sha256"])
        self.assertEqual(self.head.call_count, 2)
        for call in self.head.call_args_list:
            self.assertEqual(call.args, (f"{ACCOUNT}.blob.core.windows.net",))
            self.assertEqual(call.kwargs["port"], 443)
            self.assertEqual(call.kwargs["context"].verify_mode, ssl.CERT_REQUIRED)
            self.assertIsNone(getattr(call.kwargs["context"], "keylog_filename", None))
        for call in self.head.return_value.request.call_args_list:
            self.assertEqual(call.args, ("HEAD", f"/rockstream-g02-control-{RUN[:8]}?restype=container"))
            self.assertEqual(call.kwargs["headers"]["Authorization"], "Bearer fake.owner.token")
        for phase in ("before", "after"):
            path = self.directory / f"{RUN}.sibling-{phase}.json"
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertNotIn("fake.owner.token", path.read_text())
        self.assertNotIn("sig=", repr(self.token_read.call_args_list))
        self.assertEqual(after["cutoff_job"]["job_name"], self.job_name)

        self.assertEqual(after["target_witness_sha256"], {
            phase: hashlib.sha256((self.directory / f"{RUN}.{phase}.json").read_bytes()).hexdigest()
            for phase in ("cutoff-before", "cutoff-after")
        })

    def test_after_rejects_noncanonical_target_before_owner_read(self):
        self.prepare()
        path = self.directory / f"{RUN}.cutoff-before.json"
        path.write_text(json.dumps(json.loads(path.read_text()), indent=2))
        with self.assertRaisesRegex(Inconclusive, "noncanonical target witness"):
            self.sibling("after")
        self.head.assert_called_once()

    def test_missing_ambiguous_and_changed_container_are_inconclusive(self):
        for item in (response(404, "ContainerNotFound"), response(403), response(200, etag=None),
                     response(200, etag=ETAG, request_id=None)):
            with self.subTest(item=item):
                self.head.return_value.getresponse.return_value = item
                with self.assertRaises(Inconclusive):
                    sibling.observe(self.registration["config"], f"rockstream-g02-control-{RUN[:8]}")
        duplicate = response(200, etag=ETAG)
        duplicate.getheaders.return_value.append(("ETag", ETAG))
        self.head.return_value.getresponse.return_value = duplicate
        with self.assertRaises(Inconclusive):
            sibling.observe(self.registration["config"], f"rockstream-g02-control-{RUN[:8]}")
        self.head.return_value.getresponse.return_value = response(200, etag=ETAG)
        self.prepare()
        self.head.return_value.getresponse.return_value = response(200, etag='"other"')
        with self.assertRaises(Inconclusive):
            self.sibling("after")

    def test_before_cannot_overlap_witness_and_after_requires_exact_linkage(self):
        (self.directory / f"{RUN}.cutoff-before.intent").write_text("{}")
        with self.assertRaises(Inconclusive):
            self.sibling("before")
        self.head.assert_not_called()

    def test_after_rejects_changed_plan_and_mismatched_job_before_head(self):
        self.prepare()
        path = self.directory / f"{RUN}.cutoff-after.json"
        saved = json.loads(path.read_text())
        bad = json.loads(path.read_text())
        bad["cutoff_job"]["job_name"] = "different"
        path.write_bytes(_encoded(bad))
        path.chmod(0o600)
        with self.assertRaises(Inconclusive):
            self.sibling("after")
        path.write_bytes(_encoded(saved))
        path.chmod(0o600)
        self.assertEqual(self.head.call_count, 1)
        self.plan["blob"]["link_id"] = REQUEST
        with self.assertRaises(Inconclusive):
            self.sibling("after")
        self.assertEqual(self.head.call_count, 1)

    def test_expired_or_wrong_run_fails_before_owner_read(self):
        with self.assertRaises((Inconclusive, OSError)):
            sibling.run("before", str(self.directory), "other", self.plan, lambda: self.now)
        self.now = self.blob_start
        with self.assertRaises(Inconclusive):
            self.sibling("before")
        self.token_read.assert_not_called()

    def test_malformed_receipts_fail_closed(self):
        self.prepare()
        path = self.directory / f"{RUN}.cutoff-after.json"
        for bad in ([], None, "bad"):
            with self.subTest(bad=bad):
                path.write_bytes(_encoded(bad))
                path.chmod(0o600)
                with self.assertRaises(Inconclusive):
                    self.sibling("after")
        self.assertEqual(self.head.call_count, 1)
