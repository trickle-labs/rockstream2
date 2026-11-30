import copy
import datetime as dt
import http.client
import json
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from azure_preflight import (
    Inconclusive, MAX_INPUT_BYTES, SETTINGS, capture, capture_empty_group, check,
    check_empty_group, load_json, provider_timestamp, read_cli_json, trial_container_observation,
)

NOW = dt.datetime(2026, 11, 29, 12, tzinfo=dt.timezone.utc)
STAMP = "2026-11-29T12:00:00Z"
SUB = "f8630753-f67d-4346-85ea-086f6f825ba4"
ACCOUNT_ID = f"/subscriptions/{SUB}/resourceGroups/grove/providers/Microsoft.Storage/storageAccounts/grovetest2"


def example():
    config = {
        "subscription_id": SUB, "resource_group": "grove", "account": "grovetest2",
        "container": "rockstream-two", "region": "norwayeast", "kind": "StorageV2",
        "sku": "Standard_ZRS", "access_tier": "Hot",
        "primary_blob_endpoint": "https://grovetest2.blob.core.windows.net/",
        "max_snapshot_age_seconds": 600,
        "cleanup": {"scope": "prefix-only", "delete_container": False},
        "settings": {key: False for key in SETTINGS},
    }
    account = {"id": ACCOUNT_ID, "name": "grovetest2", "location": "norwayeast", "kind": "StorageV2",
               "sku": {"name": "Standard_ZRS"}, "properties": {"accessTier": "Hot",
               "primaryEndpoints": {"blob": config["primary_blob_endpoint"]},
               "immutableStorageWithVersioning": {"enabled": False}}}
    service = {"id": ACCOUNT_ID + "/blobServices/default", "properties": {
        "deleteRetentionPolicy": {"enabled": False}, "containerDeleteRetentionPolicy": {"enabled": False},
        "isVersioningEnabled": False, "restorePolicy": {"enabled": False}}}
    container = {"id": ACCOUNT_ID + "/blobServices/default/containers/rockstream-two", "properties": {
        "immutableStorageWithVersioning": {"enabled": False},
        "hasImmutabilityPolicy": False, "hasLegalHold": False}}
    return config, {name: {"captured_at": STAMP, "resource": resource} for name, resource in
                    (("account", account), ("service", service), ("container", container))}


def empty_group_fixture():
    config, _ = example()
    run = "36a4a6ed-0ce8-478c-a831-655d9b187bdd"
    name = "rockstream-g02-" + run
    account = "rockstreamg0236a4a6ed0ce"
    config.update(run_id=run, resource_group=name, container=name, account=account,
                  primary_blob_endpoint=f"https://{account}.blob.core.windows.net/",
                  cleanup={"scope": "disposable-container", "delete_container": True})
    scope = f"/subscriptions/{SUB}/resourceGroups/{name}"
    group = {"id": scope, "name": name, "type": "Microsoft.Resources/resourceGroups",
             "location": config["region"], "tags": {"purpose": "rockstream-g02", "run": run},
             "properties": {"provisioningState": "Succeeded"}}
    snapshots = {"group": {"captured_at": STAMP, "resource": group},
                 "inventory": {"captured_at": STAMP, "resource": {"value": []}}}
    return config, scope, snapshots


class AzurePreflightTests(unittest.TestCase):
    def test_trial_head_requires_exact_explicit_false_headers(self):
        config, _, _ = empty_group_fixture()
        headers = [("x-ms-request-id", "cde28b20-88ee-4006-8fe7-e6a9eb19817a"),
                   ("x-ms-immutable-storage-with-versioning-enabled", "false"),
                   ("x-ms-has-immutability-policy", "false"), ("x-ms-has-legal-hold", "false")]
        response = Mock(status=200)
        connection = Mock()
        connection.getresponse.return_value = response
        with patch("azure_preflight.read_cli_bytes", return_value=b"private-token"), \
             patch("azure_preflight.http.client.HTTPSConnection", return_value=connection):
            response.getheaders.return_value = headers
            observed = trial_container_observation(config)
            self.assertEqual(observed["account_immutability"], "unknown")
            self.assertNotIn("private-token", json.dumps(observed))
            self.assertEqual(connection.request.call_args.args[1], f"/{config['container']}?restype=container")
            for changed in (headers[:-1], headers + [headers[1]],
                            [(k, "true" if k == headers[1][0] else v) for k, v in headers]):
                response.getheaders.return_value = changed
                with self.assertRaises(Inconclusive):
                    trial_container_observation(config)

    def test_trial_head_redacts_transport_errors(self):
        config, _, _ = empty_group_fixture()
        connection = Mock()
        connection.request.side_effect = http.client.HTTPException("secret-token")
        with patch("azure_preflight.read_cli_bytes", return_value=b"secret-token"), \
             patch("azure_preflight.http.client.HTTPSConnection", return_value=connection):
            with self.assertRaises(Inconclusive) as error:
                trial_container_observation(config)
        self.assertEqual(str(error.exception), "trial container HEAD unavailable")

    def assert_inconclusive(self, config, snapshots):
        with self.assertRaises(Inconclusive):
            check(config, snapshots, NOW)

    def test_provider_timestamps_require_explicit_utc_and_preserve_microseconds(self):
        for value, microseconds in (
            ("2026-11-29T20:43:26Z", 0),
            ("2026-11-29T20:43:26.9Z", 900000),
            ("2026-11-29T20:43:26.9253753+00:00", 925375),
        ):
            with self.subTest(value=value):
                self.assertEqual(provider_timestamp(value), dt.datetime(
                    2026, 11, 29, 20, 43, 26, microseconds, tzinfo=dt.timezone.utc))
        for value in ("2026-11-29T20:43:26.92537531Z", "2026-11-29T20:43:26+01:00",
                      "2026-11-29T20:43:26-00:00", "2026-11-29T20:43:26", "2026-13-29T20:43:26Z"):
            with self.subTest(value=value), self.assertRaises(Inconclusive):
                provider_timestamp(value)

    def test_exact_zrs_and_explicit_gzrs(self):
        config, snapshots = example()
        check(config, snapshots, NOW)
        config["sku"] = "Standard_GZRS"
        self.assert_inconclusive(config, snapshots)
        snapshots["account"]["resource"]["sku"]["name"] = "Standard_GZRS"
        check(config, snapshots, NOW)

    def test_identity_and_configuration_must_match(self):
        for name, path, value in (
            ("account", ("id",), ACCOUNT_ID.replace(SUB, "00000000-0000-0000-0000-000000000000")),
            ("account", ("name",), "otheraccount"),
            ("account", ("location",), "westeurope"),
            ("account", ("kind",), "BlobStorage"),
            ("account", ("sku", "name"), "Standard_LRS"),
            ("account", ("properties", "accessTier"), "Cool"),
            ("account", ("properties", "primaryEndpoints", "blob"), "https://other.blob.core.windows.net/"),
            ("service", ("id",), ACCOUNT_ID + "/blobServices/other"),
            ("container", ("id",), ACCOUNT_ID + "/blobServices/default/containers/other"),
        ):
            with self.subTest(name=name, path=path):
                config, snapshots = example()
                item = snapshots[name]["resource"]
                for key in path[:-1]:
                    item = item[key]
                item[path[-1]] = value
                self.assert_inconclusive(config, snapshots)

    def test_every_retention_setting_must_be_explicit_and_match(self):
        for key, (name, *path) in SETTINGS.items():
            for value in (True, None, 0):
                with self.subTest(setting=key, value=value):
                    config, snapshots = example()
                    item = snapshots[name]["resource"]["properties"]
                    for part in path[:-1]:
                        item = item[part]
                    item[path[-1]] = value
                    self.assert_inconclusive(config, snapshots)
            config, snapshots = example()
            del config["settings"][key]
            self.assert_inconclusive(config, snapshots)
            config, snapshots = example()
            item = snapshots[name]["resource"]["properties"]
            for part in path[:-1]:
                item = item[part]
            del item[path[-1]]
            self.assert_inconclusive(config, snapshots)
            config, snapshots = example()
            config["settings"][key] = True
            self.assert_inconclusive(config, snapshots)

    def test_container_soft_delete_can_be_enabled_only_with_safe_cleanup(self):
        for enabled in (False, True):
            config, snapshots = example()
            config["settings"]["container_soft_delete"] = enabled
            snapshots["service"]["resource"]["properties"]["containerDeleteRetentionPolicy"]["enabled"] = enabled
            check(config, snapshots, NOW)
            for bad in (None, {}, {"scope": "account", "delete_container": False},
                        {"scope": "prefix-only", "delete_container": True},
                        {"scope": "prefix-only", "delete_container": 0},
                        {"scope": "prefix-only", "delete_container": False, "delete_account": True}):
                altered = copy.deepcopy(config)
                if bad is None:
                    del altered["cleanup"]
                else:
                    altered["cleanup"] = bad
                self.assert_inconclusive(altered, snapshots)

    def test_disposable_cleanup_requires_exact_tagged_run_resources(self):
        config, snapshots = example()
        run = "36a4a6ed-0ce8-478c-a831-655d9b187bdd"
        name = "rockstream-g02-" + run
        account = "rockstreamg0236a4a6ed0ce"
        config.update(run_id=run, resource_group=name, container=name, account=account,
                      primary_blob_endpoint=f"https://{account}.blob.core.windows.net/",
                      cleanup={"scope": "disposable-container", "delete_container": True})
        account_id = f"/subscriptions/{SUB}/resourceGroups/{name}/providers/Microsoft.Storage/storageAccounts/{account}"
        account_body = snapshots["account"]["resource"]
        account_body.update(id=account_id, name=account, tags={"purpose": "rockstream-g02", "run": run})
        account_body["properties"].update(allowSharedKeyAccess=False, allowBlobPublicAccess=False,
                                          primaryEndpoints={"blob": config["primary_blob_endpoint"]})
        snapshots["service"]["resource"]["id"] = account_id + "/blobServices/default"
        snapshots["container"]["resource"]["id"] = account_id + "/blobServices/default/containers/" + name
        check(config, snapshots, NOW)

        for key, value in (("account", "grovetest3"), ("resource_group", "grove"),
                           ("container", "rockstream-two"), ("run_id", run.upper()),
                           ("run_id", run.replace("-478c-", "-178c-"))):
            with self.subTest(key=key, value=value):
                altered = dict(config, **{key: value})
                if key == "account":
                    altered["primary_blob_endpoint"] = f"https://{value}.blob.core.windows.net/"
                self.assert_inconclusive(altered, snapshots)
        for field_name, section, value in (("purpose", "tags", "other"), ("run", "tags", None),
                                           ("allowSharedKeyAccess", "properties", True),
                                           ("allowBlobPublicAccess", "properties", 0)):
            with self.subTest(field=field_name):
                altered = copy.deepcopy(snapshots)
                altered["account"]["resource"][section][field_name] = value
                self.assert_inconclusive(config, altered)
        snapshots["service"]["resource"]["properties"]["containerDeleteRetentionPolicy"]["enabled"] = True
        self.assert_inconclusive(config, snapshots)
        config["settings"]["container_soft_delete"] = True
        self.assert_inconclusive(config, snapshots)

    def test_empty_group_requires_identity_ownership_and_complete_empty_inventory(self):
        config, scope, snapshots = empty_group_fixture()
        check_empty_group(config, snapshots, NOW)
        for key, change in (
            ("group", {"id": scope + "-sibling"}),
            ("group", {"tags": {"purpose": "rockstream-g02", "run": "sibling"}}),
            ("group", {"managedBy": scope + "-external"}),
            ("group", {"properties": {"provisioningState": "Deleting"}}),
            ("inventory", {"value": [{"id": scope + "/providers/Other/resources/foreign"}]}),
            ("inventory", {"nextLink": "https://outside.invalid/"}),
            ("inventory", {"value": None}),
        ):
            with self.subTest(key=key, change=change):
                altered = copy.deepcopy(snapshots)
                altered[key]["resource"].update(change)
                with self.assertRaises(Inconclusive):
                    check_empty_group(config, altered, NOW)
        snapshots["inventory"]["captured_at"] = "2026-11-29T11:00:00Z"
        with self.assertRaises(Inconclusive):
            check_empty_group(config, snapshots, NOW)

    def test_empty_group_capture_only_lists_exact_scope_and_refuses_existing_account_mode(self):
        config, scope, snapshots = empty_group_fixture()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "snapshots.json"
            with patch("azure_preflight.read_cli_json") as query:
                existing, _ = example()
                with self.assertRaises(Inconclusive):
                    capture_empty_group(existing, path)
                query.assert_not_called()
                query.side_effect = [snapshots[name]["resource"] for name in ("group", "inventory")]
                capture_empty_group(config, path)
                self.assertEqual([call.args[0] for call in query.call_args_list], [
                    ["az", "rest", "--method", "get", "--url",
                     f"https://management.azure.com{target}?api-version=2021-04-01",
                     "--subscription", SUB, "--only-show-errors", "--output", "json"]
                    for target in (scope, scope + "/resources")
                ])
                check_empty_group(config, load_json(path), dt.datetime.now(dt.timezone.utc))
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)

    def test_missing_malformed_and_stale_snapshots_are_inconclusive(self):
        config, snapshots = example()
        for mutation in (
            lambda b: b.pop("container"),
            lambda b: b["account"]["resource"]["properties"].pop("primaryEndpoints"),
            lambda b: b["service"].update(captured_at="2026-11-29T11:00:00Z"),
            lambda b: b["service"].update(captured_at="2026-11-29T12:00:01Z"),
            lambda b: b["service"].update(captured_at="bad"),
            lambda b: b["container"].update(resource=[]),
        ):
            variant = copy.deepcopy(snapshots)
            mutation(variant)
            self.assert_inconclusive(config, variant)

    def test_invalid_config_and_duplicate_json_keys_fail_closed(self):
        config, snapshots = example()
        for key, value in (("subscription_id", "bad"), ("account", "Bad"), ("container", "a--b"),
                           ("sku", "Standard_LRS"), ("max_snapshot_age_seconds", True)):
            altered = dict(config, **{key: value})
            self.assert_inconclusive(altered, snapshots)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "duplicate.json"
            path.write_text('{"name":"one","name":"two"}')
            with self.assertRaises(Inconclusive):
                load_json(path)

    def test_cli_bad_json_is_inconclusive_without_echoing_input(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / "config.json"
            snapshots = Path(directory) / "snapshots.json"
            config.write_text('{"private_value":"should-not-appear"')
            snapshots.write_text("{}")
            program = Path(__file__).with_name("azure_preflight.py")
            result = subprocess.run([sys.executable, str(program), str(config), str(snapshots)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(json.loads(result.stdout)["result"], "inconclusive")
            self.assertNotIn("should-not-appear", result.stdout + result.stderr)

    def test_cli_matching_snapshot_passes_and_sku_mismatch_is_inconclusive(self):
        config_data, snapshots_data = example()
        now = dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")
        for snapshot in snapshots_data.values():
            snapshot["captured_at"] = now
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / "config.json"
            snapshots = Path(directory) / "snapshots.json"
            config.write_text(json.dumps(config_data))
            snapshots.write_text(json.dumps(snapshots_data))
            program = Path(__file__).with_name("azure_preflight.py")
            result = subprocess.run([sys.executable, str(program), str(config), str(snapshots)], capture_output=True, text=True)
            self.assertEqual((result.returncode, json.loads(result.stdout)["result"]), (0, "pass"))
            snapshots_data["account"]["resource"]["sku"]["name"] = "Standard_LRS"
            snapshots.write_text(json.dumps(snapshots_data))
            result = subprocess.run([sys.executable, str(program), str(config), str(snapshots)], capture_output=True, text=True)
            self.assertEqual((result.returncode, json.loads(result.stdout)["result"]), (2, "inconclusive"))

    def test_capture_uses_only_pinned_gets_and_preserves_raw_properties(self):
        config, snapshots = example()
        requested = []

        def response(command):
            item = list(snapshots.values())[len(requested)]["resource"]
            self.assertEqual(command, [
                "az", "rest", "--method", "get", "--url",
                f"https://management.azure.com{item['id']}?api-version=2025-08-01",
                "--subscription", SUB, "--only-show-errors", "--output", "json",
            ])
            requested.append(item["id"])
            return item

        with tempfile.TemporaryDirectory() as directory, patch("azure_preflight.read_cli_json", side_effect=response):
            path = Path(directory) / "snapshots.json"
            bundle = capture(config, path)
            check(config, bundle, dt.datetime.now(dt.timezone.utc))
            self.assertEqual(load_json(path), bundle)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(len(requested), 3)
            with self.assertRaisesRegex(Inconclusive, "already exists"):
                capture(config, path)
            self.assertEqual(len(requested), 3)

    def test_capture_fails_closed_without_writing_on_cli_failure(self):
        config, _ = example()
        with tempfile.TemporaryDirectory() as directory, patch("azure_preflight.read_cli_json") as run:
            path = Path(directory) / "snapshots.json"
            for group in ("../other", ".."):
                with self.assertRaisesRegex(Inconclusive, "invalid resource group"):
                    capture(dict(config, resource_group=group), path)
            run.assert_not_called()
            run.side_effect = subprocess.CalledProcessError(1, [], stderr=b"private error detail")
            with self.assertRaisesRegex(Inconclusive, "cannot capture account from Azure CLI") as failure:
                capture(config, path)
            self.assertNotIn("private", str(failure.exception))
            self.assertFalse(path.exists())

    def test_cli_output_is_capped_and_timeout_covers_pipe_drain(self):
        response = [sys.executable, "-c", "print('{}')"]
        self.assertEqual(read_cli_json(response), {})
        overflow = [sys.executable, "-c",
                    f"import os, time; os.write(1, b' ' * {MAX_INPUT_BYTES + 1}); time.sleep(30)"]
        with self.assertRaisesRegex(Inconclusive, "output exceeds size limit"):
            read_cli_json(overflow, timeout=2)
        slow = [sys.executable, "-c", "import time; time.sleep(30)"]
        with self.assertRaises(subprocess.TimeoutExpired):
            read_cli_json(slow, timeout=0.1)


if __name__ == "__main__":
    unittest.main()
