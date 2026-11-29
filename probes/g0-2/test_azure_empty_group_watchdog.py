import contextlib
from http.client import BadStatusLine
import io
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import azure_empty_group_watchdog as watchdog


CONFIG = {
    "subscription": "7f269409-10bf-4120-8da0-5e37abbac57b",
    "run": "a4cb292c-ef34-45ec-b9d6-069e7ec718ea",
    "region": "norwayeast",
    "created": "2026-11-29T19:35:04Z",
    "not_before": "2026-11-29T21:00:00Z",
    "expires": "2026-11-29T21:30:00Z",
}
GROUP = "rockstream-g02-" + CONFIG["run"]
SCOPE = f"/subscriptions/{CONFIG['subscription']}/resourceGroups/{GROUP}"
ENDPOINT = watchdog.ARM + SCOPE
REQUEST = "a4cb292c-ef34-45ec-b9d6-069e7ec718eb"
RESOURCE = {
    "id": SCOPE, "name": GROUP, "type": "Microsoft.Resources/resourceGroups",
    "location": CONFIG["region"], "tags": {"purpose": "rockstream-g02", "run": CONFIG["run"]},
    "properties": {"provisioningState": "Succeeded"},
}


class EmptyGroupWatchdogTests(unittest.TestCase):
    def invoke(self, responses, times=None, config=CONFIG):
        calls = []
        times = iter(times or [CONFIG["not_before"]] * 2)
        responses = iter(responses)

        def call(method, url):
            calls.append((method, url))
            return next(responses)

        return watchdog.run(config, call, lambda: watchdog.utc(next(times))), calls

    def test_empty_exact_target_sends_one_delete_and_only_reports_acceptance(self):
        result, calls = self.invoke([(200, RESOURCE, None), (200, {"value": []}, None), (202, None, REQUEST)])
        self.assertEqual(result, {"result": "delete_accepted", "status": 202, "request_id": REQUEST})
        self.assertEqual(calls, [
            ("GET", ENDPOINT + watchdog.VERSION),
            ("GET", ENDPOINT + "/resources" + watchdog.VERSION),
            ("DELETE", ENDPOINT + watchdog.VERSION),
        ])

    def test_refuses_sibling_managed_or_retagged_group_before_inventory(self):
        cases = [
            {"id": SCOPE + "-other"}, {"name": "grove"}, {"managedBy": SCOPE + "-other"},
            {"location": "northeurope"}, {"type": "other/resourceGroups"},
            {"tags": {"purpose": "rockstream-g02", "run": "other"}},
            {"properties": {"provisioningState": "Deleting"}},
        ]
        for change in cases:
            with self.subTest(change=change), self.assertRaisesRegex(watchdog.Refused, "group_mismatch"):
                self.invoke([(200, dict(RESOURCE, **change), None)])

    def test_refuses_partial_or_nonempty_inventory_and_unknown_read_status(self):
        for status, inventory in ((200, {"value": [], "nextLink": "https://outside.invalid"}),
                                  (200, {"value": [RESOURCE]}), (200, {}),
                                  (403, None), (302, {"value": []})):
            with self.subTest(status=status, inventory=inventory):
                with self.assertRaisesRegex(watchdog.Refused, "inventory"):
                    self.invoke([(200, RESOURCE, None), (status, inventory, None)])

    def test_deadline_prevents_deletion_after_reads_and_prevents_early_requests(self):
        with self.assertRaisesRegex(watchdog.Refused, "outside_window"):
            self.invoke([], [CONFIG["created"]])
        with self.assertRaisesRegex(watchdog.Refused, "outside_window"):
            self.invoke([(200, RESOURCE, None), (200, {"value": []}, None)],
                        [CONFIG["not_before"], CONFIG["expires"]])

    def test_nonaccepted_delete_does_not_report_success_or_retry(self):
        for code in (301, 403, 404, 409, 429, 500):
            with self.subTest(code=code):
                result, calls = self.invoke([(200, RESOURCE, None), (200, {"value": []}, None),
                                             (code, None, "do-not-reflect-this")])
                self.assertEqual(result, {"result": "inconclusive", "status": code})
                self.assertEqual(sum(method == "DELETE" for method, _ in calls), 1)

    def test_render_freezes_scope_and_rejects_a_window_over_24_hours(self):
        path = Path(watchdog.__file__)
        args = [sys.executable, str(path), "--render", *CONFIG.values()]
        output = subprocess.run(args, check=True, capture_output=True, text=True).stdout
        variables = {}
        exec(compile(output, str(path), "exec"), {"__name__": "fixture"}, variables)
        self.assertEqual(variables["CONFIG"], CONFIG)
        rejected = subprocess.run([*args[:-1], "2026-11-30T19:35:05Z"],
                                  capture_output=True, text=True)
        self.assertEqual((rejected.returncode, json.loads(rejected.stdout)["reason"]), (2, "invalid_window"))

    def test_transport_does_not_follow_redirect_or_read_error_body(self):
        redirect = watchdog.NoRedirect()
        self.assertIsNone(redirect.redirect_request(None, None, 302, None, {}, "https://outside.invalid"))

        class Redirect:
            def open(self, request, timeout):
                raise HTTPError(request.full_url, 302, "redirect", {"Location": "https://outside.invalid"},
                                io.BytesIO(b'private body'))

        self.assertEqual(watchdog.exchange(Redirect(), "GET", ENDPOINT, {}), (302, None, None))

    def test_malformed_transport_response_is_redacted(self):
        stdout = io.StringIO()
        with (patch.object(watchdog, "CONFIG", CONFIG),
              patch.object(watchdog, "scope_and_window", return_value=(
                  GROUP, SCOPE, watchdog.utc("2000-01-01T00:00:00Z"), watchdog.utc("9999-01-01T00:00:00Z"))),
              patch.object(watchdog, "managed_identity", side_effect=BadStatusLine("private synthetic response marker")),
              contextlib.redirect_stdout(stdout)):
            self.assertEqual(watchdog.main(), 2)
        self.assertNotIn("private synthetic response marker", stdout.getvalue())
        self.assertEqual(json.loads(stdout.getvalue())["reason"], "transport_or_configuration_failure")

    def test_identity_requests_arm_token_without_printing_it(self):
        with patch.dict("os.environ", {"IDENTITY_ENDPOINT": "http://localhost/identity",
                                       "IDENTITY_HEADER": "private-header"}, clear=True):
            with patch.object(watchdog, "exchange", return_value=(200, {"access_token": "private.token"}, None)) as send:
                self.assertEqual(watchdog.managed_identity(object()), "private.token")
                self.assertEqual(send.call_args.args[1:], (
                    "GET", "http://localhost/identity?resource=https%3A%2F%2Fmanagement.azure.com%2F",
                    {"X-IDENTITY-HEADER": "private-header", "Metadata": "True"},
                ))


if __name__ == "__main__":
    unittest.main()
