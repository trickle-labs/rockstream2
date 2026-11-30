#!/usr/bin/env python3
"""Compare frozen G0.2 settings with Azure ARM snapshots."""

import argparse
import datetime as dt
import email.utils
import http.client
import io
import json
import os
import re
import select
import subprocess
import ssl
import sys
import time
import uuid

MAX_INPUT_BYTES = 1_000_000
ARM_API_VERSION = "2025-08-01"
RESOURCE_GROUP_API_VERSION = "2021-04-01"
SETTINGS = {
    "blob_soft_delete": ("service", "deleteRetentionPolicy", "enabled"),
    "container_soft_delete": ("service", "containerDeleteRetentionPolicy", "enabled"),
    "versioning": ("service", "isVersioningEnabled"),
    "point_in_time_restore": ("service", "restorePolicy", "enabled"),
    "account_object_immutability": ("account", "immutableStorageWithVersioning", "enabled"),
    "container_object_immutability": ("container", "immutableStorageWithVersioning", "enabled"),
    "container_immutability_policy": ("container", "hasImmutabilityPolicy"),
    "container_legal_hold": ("container", "hasLegalHold"),
}


class Inconclusive(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Inconclusive(message)


def field(obj, *path):
    for part in path:
        require(isinstance(obj, dict) and part in obj, "missing or malformed " + ".".join(path))
        obj = obj[part]
    return obj


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def read_json(source):
    try:
        data = source.read(MAX_INPUT_BYTES + 1)
        require(len(data) <= MAX_INPUT_BYTES, "input exceeds size limit")
        return json.loads(data, object_pairs_hook=unique_object)
    except (OSError, UnicodeError, json.JSONDecodeError, RecursionError, ValueError):
        raise Inconclusive("cannot read or parse input") from None


def load_json(path):
    try:
        with open(path, "rb") as source:
            return read_json(source)
    except OSError:
        raise Inconclusive("cannot read input") from None


def timestamp(value):
    require(isinstance(value, str) and value.endswith("Z"), "invalid snapshot timestamp")
    try:
        result = dt.datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        raise Inconclusive("invalid snapshot timestamp") from None
    require(result.tzinfo is not None, "invalid snapshot timestamp")
    return result


def provider_timestamp(value):
    """Read Azure's UTC timestamps at Python's microsecond precision."""
    match = re.fullmatch(
        r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?:\.([0-9]{1,7}))?(?:Z|\+00:00)",
        value,
    ) if isinstance(value, str) else None
    require(match is not None, "invalid provider UTC timestamp")
    fraction = (match[2] or "")[:6].ljust(6, "0")
    return timestamp(f"{match[1]}.{fraction}Z")


def snapshot(bundle, name, now, max_age):
    age = (now - timestamp(field(bundle, "captured_at"))).total_seconds()
    require(0 <= age <= max_age, name + " snapshot is stale or from the future")
    value = field(bundle, "resource")
    require(isinstance(value, dict), "malformed " + name + " snapshot")
    return value


def validate_config(config):
    require(isinstance(config, dict), "malformed frozen config")
    subscription = field(config, "subscription_id")
    try:
        require(isinstance(subscription, str) and str(uuid.UUID(subscription)) == subscription.lower(), "invalid subscription ID")
    except ValueError:
        raise Inconclusive("invalid subscription ID") from None
    group = field(config, "resource_group")
    account = field(config, "account")
    container = field(config, "container")
    region = field(config, "region")
    require(isinstance(group, str) and re.fullmatch(r"[A-Za-z0-9_.()\-]{1,90}", group) and not group.endswith("."), "invalid resource group")
    require(isinstance(account, str) and re.fullmatch(r"[a-z0-9]{3,24}", account), "invalid storage account")
    require(isinstance(container, str) and re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{1,61}[a-z0-9])", container) and "--" not in container, "invalid container")
    require(isinstance(region, str) and re.fullmatch(r"[a-z0-9]+", region), "invalid region")
    require(field(config, "kind") == "StorageV2", "unsupported frozen account kind")
    require(field(config, "sku") in ("Standard_ZRS", "Standard_GZRS"), "unsupported frozen SKU")
    require(field(config, "access_tier") == "Hot", "unsupported frozen access tier")
    endpoint = field(config, "primary_blob_endpoint")
    require(endpoint == f"https://{account}.blob.core.windows.net/", "invalid frozen primary endpoint")
    max_age = field(config, "max_snapshot_age_seconds")
    require(type(max_age) is int and 1 <= max_age <= 3600, "invalid snapshot age limit")
    cleanup = field(config, "cleanup")
    require(isinstance(cleanup, dict) and set(cleanup) == {"scope", "delete_container"}, "invalid frozen cleanup strategy")
    disposable = cleanup["scope"] == "disposable-container" and cleanup["delete_container"] is True
    require(disposable or (cleanup["scope"] == "prefix-only" and cleanup["delete_container"] is False),
            "cleanup must preserve the container or designate a disposable run container")
    if disposable:
        run_id = field(config, "run_id")
        try:
            parsed = uuid.UUID(run_id) if isinstance(run_id, str) else None
        except ValueError:
            parsed = None
        require(parsed is not None and parsed.version == 4 and str(parsed) == run_id,
                "disposable cleanup requires a canonical UUIDv4 run ID")
        run_name = f"rockstream-g02-{run_id}"
        require(group == run_name and container == run_name and account == f"rockstreamg02{parsed.hex[:11]}",
                "disposable resource names must match the run ID")
    safety = field(config, "settings")
    require(isinstance(safety, dict) and set(safety) == set(SETTINGS), "incomplete frozen settings")
    require(all(type(value) is bool for value in safety.values()), "frozen settings must be boolean")
    require(all(not value for key, value in safety.items() if disposable or key != "container_soft_delete"),
            "frozen settings do not permit bounded cleanup")

    account_id = f"/subscriptions/{subscription}/resourceGroups/{group}/providers/Microsoft.Storage/storageAccounts/{account}"
    service_id = account_id + "/blobServices/default"
    return {"account": account_id, "service": service_id, "container": service_id + "/containers/" + container}


def read_cli_bytes(command, timeout=15):
    deadline = time.monotonic() + timeout
    data = bytearray()
    with subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as process:
        try:
            while True:
                ready, _, _ = select.select([process.stdout], [], [], max(0, deadline - time.monotonic()))
                if not ready or time.monotonic() >= deadline:
                    raise subprocess.TimeoutExpired(command, timeout)
                remaining = MAX_INPUT_BYTES + 1 - len(data)
                chunk = os.read(process.stdout.fileno(), min(65536, remaining))
                if not chunk:
                    break
                data.extend(chunk)
                require(len(data) <= MAX_INPUT_BYTES, "Azure CLI output exceeds size limit")
            status = process.wait(timeout=max(0, deadline - time.monotonic()))
            if status != 0:
                raise subprocess.CalledProcessError(status, command)
        finally:
            if process.poll() is None:
                process.kill()
    return bytes(data)


def read_cli_json(command, timeout=15):
    return read_json(io.BytesIO(read_cli_bytes(command, timeout)))


def capture(config, path):
    ids = validate_config(config)
    return capture_snapshots(config["subscription_id"], ids, ARM_API_VERSION, path)


def empty_group_ids(config):
    ids = validate_config(config)
    require(config["cleanup"]["scope"] == "disposable-container", "disposable group required")
    group = ids["account"].split("/providers/", 1)[0]
    return {"group": group, "inventory": group + "/resources"}


def capture_empty_group(config, path):
    ids = empty_group_ids(config)
    return capture_snapshots(config["subscription_id"], ids, RESOURCE_GROUP_API_VERSION, path)


def capture_snapshots(subscription, ids, api_version, path):
    require(not os.path.lexists(path), "snapshot output already exists")
    bundle = {}
    for name, resource_id in ids.items():
        captured_at = dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")
        try:
            resource = read_cli_json([
                "az", "rest", "--method", "get", "--url",
                f"https://management.azure.com{resource_id}?api-version={api_version}",
                "--subscription", subscription, "--only-show-errors", "--output", "json",
            ])
            bundle[name] = {"captured_at": captured_at, "resource": resource}
        except (OSError, subprocess.SubprocessError):
            raise Inconclusive(f"cannot capture {name} from Azure CLI") from None

    encoded = json.dumps(bundle, separators=(",", ":")).encode()
    require(len(encoded) <= MAX_INPUT_BYTES, "snapshot bundle exceeds size limit")
    try:
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as output:
            output.write(encoded)
    except OSError:
        raise Inconclusive("cannot write private snapshot output") from None
    return bundle


def check_group_identity(config, group):
    expected = empty_group_ids(config)["group"]
    identity = field(group, "id")
    kind = field(group, "type")
    require(isinstance(identity, str) and identity.lower() == expected.lower()
            and field(group, "name") == config["resource_group"]
            and isinstance(kind, str) and kind.lower() == "microsoft.resources/resourcegroups",
            "resource group identity mismatch")
    require(field(group, "location") == config["region"]
            and field(group, "properties", "provisioningState") == "Succeeded"
            and group.get("managedBy") is None, "resource group configuration mismatch")
    require(field(group, "tags", "purpose") == "rockstream-g02"
            and field(group, "tags", "run") == config["run_id"], "resource group tags do not match the run")
    return expected


def check_empty_group(config, bundles, now):
    max_age = config["max_snapshot_age_seconds"]
    group = snapshot(field(bundles, "group"), "group", now, max_age)
    check_group_identity(config, group)
    inventory = snapshot(field(bundles, "inventory"), "inventory", now, max_age)
    require(field(inventory, "value") == [] and inventory.get("nextLink") is None,
            "resource group inventory is incomplete or nonempty")


def trial_container_observation(config):
    """Read effective container protection without exposing the owner token."""
    token = read_cli_bytes(["az", "account", "get-access-token", "--resource", "https://storage.azure.com/",
                            "--subscription", config["subscription_id"], "--query", "accessToken",
                            "--output", "tsv", "--only-show-errors"]).strip()
    require(1 <= len(token) <= 16384 and re.fullmatch(rb"[A-Za-z0-9._~-]+", token), "invalid owner token")
    client_id = str(uuid.uuid4())
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_default_certs()
    connection = http.client.HTTPSConnection(f"{config['account']}.blob.core.windows.net", port=443,
                                              timeout=15, context=context)
    try:
        connection.request("HEAD", f"/{config['container']}?restype=container", headers={
            "Authorization": "Bearer " + token.decode("ascii"), "x-ms-version": "2023-11-03",
            "x-ms-date": email.utils.formatdate(usegmt=True), "x-ms-client-request-id": client_id,
        })
        response = connection.getresponse()
        headers = response.getheaders()
        def one(name):
            values = [value for key, value in headers if key.casefold() == name]
            return values[0] if len(values) == 1 else None
        request_id = one("x-ms-request-id")
        require(response.status == 200 and isinstance(request_id, str)
                and re.fullmatch(r"[0-9a-fA-F-]{36}", request_id)
                and all(one(name) == "false" for name in (
                    "x-ms-immutable-storage-with-versioning-enabled", "x-ms-has-immutability-policy",
                    "x-ms-has-legal-hold")), "trial container protection is unknown")
        return {"status": 200, "request_id": request_id, "client_request_id": client_id,
                "container_immutability": False, "account_immutability": "unknown"}
    except (http.client.HTTPException, OSError):
        raise Inconclusive("trial container HEAD unavailable") from None
    finally:
        connection.close()


def check(config, bundles, now, *, trial_only=False):
    ids = validate_config(config)
    resources = {name: snapshot(field(bundles, name), name, now, config["max_snapshot_age_seconds"]) for name in ids}
    for name, resource in resources.items():
        actual = field(resource, "id")
        require(isinstance(actual, str) and actual.lower() == ids[name].lower(), name + " resource ID mismatch")
    actual_account = resources["account"]
    require(field(actual_account, "name") == config["account"], "account name mismatch")
    require(field(actual_account, "location") == config["region"], "region mismatch")
    require(field(actual_account, "kind") == config["kind"], "account kind mismatch")
    require(field(actual_account, "sku", "name") == config["sku"], "SKU mismatch")
    require(field(actual_account, "properties", "accessTier") == config["access_tier"], "access tier mismatch")
    require(field(actual_account, "properties", "primaryEndpoints", "blob") == config["primary_blob_endpoint"], "primary endpoint mismatch")
    if config["cleanup"]["scope"] == "disposable-container":
        require(field(actual_account, "tags", "purpose") == "rockstream-g02"
                and field(actual_account, "tags", "run") == config["run_id"], "disposable account tags do not match the run")
        require(field(actual_account, "properties", "allowSharedKeyAccess") is False,
                "disposable account must explicitly disable Shared Key access")
        require(field(actual_account, "properties", "allowBlobPublicAccess") is False,
                "disposable account must explicitly disable blob public access")
    if trial_only:
        require(config["cleanup"]["scope"] == "disposable-container", "trial requires disposable scope")
    needs_trial_observation = False
    for setting, (source, *path) in SETTINGS.items():
        if trial_only and setting in ("account_object_immutability", "container_object_immutability"):
            value = field(resources[source], "properties").get("immutableStorageWithVersioning")
            if value is None or value == {} or value == {"enabled": None}:
                needs_trial_observation = True
                continue
        actual = field(resources[source], "properties", *path)
        require(type(actual) is bool and actual == config["settings"][setting], setting + " mismatch or unknown")
    return trial_container_observation(config) if needs_trial_observation else None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", help="frozen nonsecret run configuration JSON")
    parser.add_argument("snapshots", help="nonsecret ARM snapshot bundle JSON")
    parser.add_argument("--capture", action="store_true", help="capture a new private snapshot bundle with the signed-in Azure CLI before checking it")
    parser.add_argument("--empty-group", action="store_true",
                        help="inspect the exact empty, tagged disposable resource group before provisioning storage")
    args = parser.parse_args()
    try:
        config = load_json(args.config)
        capture_fn, check_fn = (capture_empty_group, check_empty_group) if args.empty_group else (capture, check)
        bundles = capture_fn(config, args.snapshots) if args.capture else load_json(args.snapshots)
        check_fn(config, bundles, dt.datetime.now(dt.timezone.utc))
    except Inconclusive as error:
        print(json.dumps({"result": "inconclusive", "reason": str(error)}))
        return 2
    print(json.dumps({"result": "pass", "scope": "snapshot comparison only; no writes authorized"}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
