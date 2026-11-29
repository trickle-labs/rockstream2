import http.client
import json
import unittest
from unittest.mock import Mock, call, patch

from azure_preflight import Inconclusive
from disposable_watchdog import exchange, verify_cutoff
from test_azure_preflight import example

RUN = "36a4a6ed-0ce8-478c-a831-655d9b187bdd"
LEASE = "cde28b20-88ee-4006-8fe7-e6a9eb19817a"
ACCOUNT = "rockstreamg0236a4a6ed0ce"
NAME = "rockstream-g02-" + RUN
SECRET = "test.token-value"


def disposable_config():
    config, _ = example()
    config.update(run_id=RUN, account=ACCOUNT, resource_group=NAME, container=NAME,
                  primary_blob_endpoint=f"https://{ACCOUNT}.blob.core.windows.net/",
                  cleanup={"scope": "disposable-container", "delete_container": True})
    return config


class DisposableWatchdogTests(unittest.TestCase):
    def test_deletes_only_registered_target_and_waits_for_cutoff(self):
        evidence = Mock()
        evidence.send.side_effect = [(202, False, RUN), (404, True, LEASE)]
        with patch("disposable_watchdog.exchange", evidence.send), patch("disposable_watchdog.time.sleep", evidence.wait):
            answer = verify_cutoff(disposable_config(), LEASE, SECRET)
        path = f"/{NAME}?restype=container"
        common = {"Authorization": f"Bearer {SECRET}", "x-ms-version": "2023-11-03"}
        self.assertEqual(evidence.mock_calls, [
            call.send(ACCOUNT, path, "DELETE", {**common, "x-ms-lease-id": LEASE,
                                               "x-ms-client-request-id": answer["delete_client_request_id"]}),
            call.wait(30), call.send(ACCOUNT, path, "HEAD", common),
        ])
        self.assertEqual(answer["result"], "container_cutoff_observed")
        self.assertEqual((answer["delete_request_id"], answer["verification_request_id"]), (RUN, LEASE))
        self.assertNotIn(SECRET, json.dumps(answer))

    def test_refuses_owner_profile_bad_lease_and_non_run_bindings_before_io(self):
        owner, _ = example()
        with patch("disposable_watchdog.exchange") as send:
            for config, lease, token in (
                (owner, LEASE, SECRET), (dict(disposable_config(), container="rockstream-two"), LEASE, SECRET),
                (disposable_config(), "wrong", SECRET), (disposable_config(), LEASE, "bad\r\nheader"),
            ):
                with self.assertRaises(Inconclusive):
                    verify_cutoff(config, lease, token)
            send.assert_not_called()

    def test_lost_delete_or_non_container_404_does_not_prove_cutoff(self):
        for replies, expected_calls in (([TimeoutError(SECRET)], 1), ([(412, False, None)], 1),
                                        ([(202, False, None), (404, False, None)], 2),
                                        ([(202, False, None), (403, False, None)], 2),
                                        ([(202, False, None), http.client.HTTPException(SECRET)], 2)):
            with self.subTest(replies=replies), patch("disposable_watchdog.exchange", side_effect=replies) as send, patch("disposable_watchdog.time.sleep"):
                answer = verify_cutoff(disposable_config(), LEASE, SECRET)
                self.assertEqual((answer["result"], send.call_count), ("inconclusive", expected_calls))
                self.assertNotIn(SECRET, json.dumps(answer))

    def test_exchange_uses_exact_primary_and_ignores_response_body(self):
        with patch("disposable_watchdog.http.client.HTTPSConnection") as connection:
            response = connection.return_value.getresponse.return_value
            response.status = 404
            response.getheader.side_effect = {"x-ms-request-id": SECRET, "x-ms-error-code": "ContainerNotFound"}.get
            self.assertEqual(exchange(ACCOUNT, f"/{NAME}?restype=container", "HEAD", {}), (404, True, None))
            connection.assert_called_once_with(f"{ACCOUNT}.blob.core.windows.net", timeout=8)
            method, path = connection.return_value.request.call_args.args
            self.assertEqual((method, path), ("HEAD", f"/{NAME}?restype=container"))
            self.assertIn("x-ms-date", connection.return_value.request.call_args.kwargs["headers"])
            response.read.assert_not_called()
            connection.return_value.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
