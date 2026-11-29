import ast
import datetime as dt
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import azure_blob_cutoff_runbook as runbook
import disposable_watchdog as blob
from test_disposable_watchdog import ACCOUNT, LEASE, NAME, RUN, SECRET
from test_watchdog_schedule import fixture, stamp
from watchdog_schedule import read_registration, register


class AutomationBlobCutoffTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(dir=os.path.realpath("/tmp"))
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.now = dt.datetime.now(dt.timezone.utc)
        self.starts = self.now + dt.timedelta(minutes=5)
        self.expires = self.starts + dt.timedelta(minutes=5)
        config, snapshots = fixture(self.now)
        with patch("watchdog_schedule.capture", return_value=snapshots):
            register(str(self.directory), config, LEASE, stamp(self.starts), now=self.now)
        self.record = read_registration(str(self.directory), RUN)
        self.source = runbook.render(self.record, stamp(self.expires))
        self.path = self.directory / "rendered.py"
        self.path.write_text(self.source, encoding="utf-8")
        self.bundle = runpy.run_path(str(self.path))

    def test_source_uses_canonical_worker_and_does_not_embed_credentials(self):
        expected = ast.parse(runbook.getsource(blob.verify_cutoff)).body[0]
        bundled = next(
            node for node in ast.walk(ast.parse(self.source))
            if isinstance(node, ast.FunctionDef) and node.name == "verify_cutoff"
        )
        self.assertEqual(ast.dump(bundled), ast.dump(expected))
        self.assertNotIn(LEASE, self.source)
        self.assertNotIn(SECRET, self.source)
        self.assertNotIn("from disposable_watchdog", self.source)
        self.assertNotIn("from azure_preflight", self.source)
        self.assertNotIn("from azure_empty_group_watchdog", self.source)
        subprocess.run([sys.executable, "-I", "-c", "import runpy,sys; runpy.run_path(sys.argv[1])",
                        str(self.path)], cwd=self.directory, check=True, capture_output=True)

    def test_bundle_executes_exact_lease_delete_then_typed_cutoff_evidence(self):
        path = f"/{NAME}?restype=container"
        lease_reader = self.bundle["encrypted_lease"]
        assets = Mock()
        assets.get_automation_variable.return_value = LEASE
        with patch.dict(lease_reader.__globals__, automationassets=assets), \
                patch("http.client.HTTPSConnection") as connection, patch("time.sleep") as wait:
            delete = Mock(status=202)
            delete.getheader.side_effect = {"x-ms-request-id": RUN}.get
            verify = Mock(status=404)
            verify.getheader.side_effect = {"x-ms-error-code": "ContainerNotFound"}.get
            connection.return_value.getresponse.side_effect = [delete, verify]
            receipt = self.bundle["run_cutoff"](
                self.bundle["FROZEN"], lambda: self.starts,
                lease_reader, lambda: SECRET, self.bundle["verify_cutoff"],
            )

        self.assertEqual(receipt["result"], "container_cutoff_observed")
        self.assertEqual(receipt["delete_request_id"], RUN)
        assets.get_automation_variable.assert_called_once_with("rockstream-g02-lease-" + RUN)
        self.assertNotIn(LEASE, json.dumps(receipt))
        self.assertNotIn(SECRET, json.dumps(receipt))
        self.assertEqual(connection.call_count, 2)
        for call in connection.call_args_list:
            self.assertEqual(call.args, (f"{ACCOUNT}.blob.core.windows.net",))
            self.assertEqual(call.kwargs, {"timeout": 8})
        first, second = connection.return_value.request.call_args_list
        self.assertEqual(first.args, ("DELETE", path))
        self.assertEqual(first.kwargs["headers"]["x-ms-lease-id"], LEASE)
        self.assertEqual(first.kwargs["headers"]["Authorization"], f"Bearer {SECRET}")
        wait.assert_called_once_with(30)
        self.assertEqual(second.args, ("HEAD", path))
        self.assertNotIn("x-ms-lease-id", second.kwargs["headers"])

    def test_no_dispatch_without_bound_asset_and_valid_pre_dispatch_window(self):
        frozen = self.bundle["FROZEN"]
        for clock, lease, message in (
            ([self.now], LEASE, "outside_cutoff_window"),
            ([self.expires - dt.timedelta(seconds=45)], LEASE, "outside_cutoff_window"),
            ([self.starts], None, "lease_asset_mismatch"),
            ([self.starts], RUN, "lease_asset_mismatch"),
            ([self.starts, self.expires], LEASE, "outside_cutoff_window"),
        ):
            worker = Mock()
            with self.subTest(message=message), self.assertRaisesRegex(runbook.Refused, message):
                runbook.run_cutoff(frozen, Mock(side_effect=clock), lambda asset: lease, lambda: SECRET, worker)
            worker.assert_not_called()
        lease_reader = self.bundle["encrypted_lease"]
        platform = Mock()
        platform.get_automation_variable.side_effect = RuntimeError(LEASE)
        for asset in (None, platform):
            with patch.dict(lease_reader.__globals__, automationassets=asset), self.assertRaisesRegex(
                self.bundle["Refused"], "^lease_asset_unavailable$"
            ):
                lease_reader(frozen["lease_asset"])

    def test_late_evidence_is_inconclusive_and_render_enforces_lifetime(self):
        receipt = runbook.run_cutoff(
            self.bundle["FROZEN"], Mock(side_effect=[self.starts, self.starts, self.expires]),
            lambda asset: LEASE, lambda: SECRET, lambda *args: {"result": "container_cutoff_observed"},
        )
        self.assertEqual(receipt, {"result": "inconclusive", "reason": "cutoff_evidence_outside_window"})
        for expiry in (self.starts + dt.timedelta(seconds=45), self.now + dt.timedelta(hours=24)):
            with self.assertRaisesRegex(runbook.Refused, "invalid_cutoff_window"):
                runbook.render(self.record, stamp(expiry))

    def test_managed_identity_uses_storage_audience(self):
        with patch("azure_empty_group_watchdog.exchange", return_value=(200, {"access_token": SECRET}, None)) as send:
            with patch.dict("os.environ", IDENTITY_ENDPOINT="http://localhost/token", IDENTITY_HEADER="test-header"):
                self.assertEqual(runbook.storage_token(), SECRET)
        _, method, url, headers = send.call_args.args
        self.assertEqual(method, "GET")
        self.assertEqual(url, "http://localhost/token?resource=https%3A%2F%2Fstorage.azure.com%2F")
        self.assertEqual(headers, {"X-IDENTITY-HEADER": "test-header", "Metadata": "True"})


if __name__ == "__main__":
    unittest.main()
