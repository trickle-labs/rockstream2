#!/usr/bin/env python3
"""Compare frozen G0.2 settings with supplied Azure ARM snapshots; never contacts Azure."""

import argparse
import datetime as dt
import json
import re
import sys
import uuid

MAX_INPUT_BYTES = 1_000_000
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


def load_json(path):
    try:
        with open(path, "rb") as source:
            data = source.read(MAX_INPUT_BYTES + 1)
        require(len(data) <= MAX_INPUT_BYTES, "input exceeds size limit")
        return json.loads(data, object_pairs_hook=unique_object)
    except (OSError, UnicodeError, json.JSONDecodeError, RecursionError, ValueError):
        raise Inconclusive("cannot read or parse input") from None


def timestamp(value):
    require(isinstance(value, str) and value.endswith("Z"), "invalid snapshot timestamp")
    try:
        result = dt.datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        raise Inconclusive("invalid snapshot timestamp") from None
    require(result.tzinfo is not None, "invalid snapshot timestamp")
    return result


def snapshot(bundle, name, now, max_age):
    age = (now - timestamp(field(bundle, "captured_at"))).total_seconds()
    require(0 <= age <= max_age, name + " snapshot is stale or from the future")
    value = field(bundle, "resource")
    require(isinstance(value, dict), "malformed " + name + " snapshot")
    return value


def check(config, bundles, now):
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
    require(isinstance(group, str) and re.fullmatch(r"[A-Za-z0-9_.()\-]{1,90}", group), "invalid resource group")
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
    require(cleanup["scope"] == "prefix-only" and cleanup["delete_container"] is False, "cleanup must be prefix-only and preserve the container")
    safety = field(config, "settings")
    require(isinstance(safety, dict) and set(safety) == set(SETTINGS), "incomplete frozen settings")
    require(all(type(value) is bool for value in safety.values()), "frozen settings must be boolean")
    require(all(not value for key, value in safety.items() if key != "container_soft_delete"), "frozen settings do not permit bounded cleanup")

    resources = {name: snapshot(field(bundles, name), name, now, max_age) for name in ("account", "service", "container")}
    account_id = f"/subscriptions/{subscription}/resourceGroups/{group}/providers/Microsoft.Storage/storageAccounts/{account}"
    ids = {"account": account_id, "service": account_id + "/blobServices/default", "container": account_id + "/blobServices/default/containers/" + container}
    for name, resource in resources.items():
        actual = field(resource, "id")
        require(isinstance(actual, str) and actual.lower() == ids[name].lower(), name + " resource ID mismatch")
    actual_account = resources["account"]
    require(field(actual_account, "name") == account, "account name mismatch")
    require(field(actual_account, "location") == region, "region mismatch")
    require(field(actual_account, "kind") == config["kind"], "account kind mismatch")
    require(field(actual_account, "sku", "name") == config["sku"], "SKU mismatch")
    require(field(actual_account, "properties", "accessTier") == config["access_tier"], "access tier mismatch")
    require(field(actual_account, "properties", "primaryEndpoints", "blob") == endpoint, "primary endpoint mismatch")
    for setting, (source, *path) in SETTINGS.items():
        actual = field(resources[source], "properties", *path)
        require(type(actual) is bool and actual == safety[setting], setting + " mismatch or unknown")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", help="frozen nonsecret run configuration JSON")
    parser.add_argument("snapshots", help="nonsecret ARM snapshot bundle JSON")
    args = parser.parse_args()
    try:
        check(load_json(args.config), load_json(args.snapshots), dt.datetime.now(dt.timezone.utc))
    except Inconclusive as error:
        print(json.dumps({"result": "inconclusive", "reason": str(error)}))
        return 2
    print(json.dumps({"result": "pass", "scope": "snapshot comparison only; no writes authorized"}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
