"""Render and run Azure Automation cleanup for one new disposable group."""

import argparse
import datetime as dt
from http.client import HTTPException
import json
import os
import re
from pathlib import Path
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from uuid import UUID

CONFIG = None  # Replaced by --render with the reviewed, immutable drill scope.
ARM = "https://management.azure.com"
VERSION = "?api-version=2021-04-01"
STORAGE_VERSION = "?api-version=2025-08-01"
STORAGE_ACCOUNT_TYPE = "Microsoft.Storage/storageAccounts"
CONFIG_KEYS = ("subscription", "run", "region", "created", "not_before", "expires")
MAX_BODY = 64 * 1024


class Refused(Exception):
    """A fixed, nonsecret reason for an inconclusive drill."""


def need(predicate, reason):
    if not predicate:
        raise Refused(reason)


def utc(value):
    need(isinstance(value, str) and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", value),
         "invalid_utc_timestamp")
    return dt.datetime.fromisoformat(value[:-1] + "+00:00")


def scope_and_window(config):
    need(isinstance(config, dict)
         and set(config) in (set(CONFIG_KEYS), {*CONFIG_KEYS, "account_not_before"}),
         "invalid_config")
    subscription, run, region = (config[key] for key in ("subscription", "run", "region"))
    need(isinstance(subscription, str) and str(UUID(subscription)) == subscription
         and isinstance(run, str) and str(UUID(run)) == run and UUID(run).version == 4
         and isinstance(region, str) and re.fullmatch("[a-z0-9]+", region), "invalid_scope")
    created, earliest, latest = (utc(config[key]) for key in ("created", "not_before", "expires"))
    need(created <= earliest < latest <= created + dt.timedelta(hours=24), "invalid_window")
    if "account_not_before" in config:
        need(created <= utc(config["account_not_before"]) <= earliest, "invalid_account_creation_bound")
    group = f"rockstream-g02-{run}"
    scope = f"/subscriptions/{subscription}/resourceGroups/{group}"
    return group, scope, earliest, latest


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def unique_object(items):
    result = dict(items)
    need(len(result) == len(items), "duplicate_response_key")
    return result


def exchange(opener, method, url, headers):
    request = Request(url, headers=headers, method=method)
    try:
        with opener.open(request, timeout=15) as response:
            request_id = response.headers.get("x-ms-request-id")
            if method == "DELETE":
                return response.status, None, request_id
            body = response.read(MAX_BODY + 1)
            need(len(body) <= MAX_BODY, "oversized_response")
            return response.status, json.loads(body, object_pairs_hook=unique_object), request_id
    except HTTPError as error:
        with error:
            return error.code, None, error.headers.get("x-ms-request-id")


def managed_identity(opener, resource=ARM + "/"):
    endpoint = urlsplit(os.environ.get("IDENTITY_ENDPOINT", ""))
    header = os.environ.get("IDENTITY_HEADER")
    need(endpoint.scheme in ("http", "https") and endpoint.hostname and endpoint.username is None
         and not endpoint.query and not endpoint.fragment and header, "identity_unavailable")
    uri = urlunsplit(endpoint._replace(query=urlencode({"resource": resource})))
    status, response, _ = exchange(opener, "GET", uri, {"X-IDENTITY-HEADER": header, "Metadata": "True"})
    token = response.get("access_token") if isinstance(response, dict) else None
    need(status == 200 and isinstance(token, str) and re.fullmatch(r"[A-Za-z0-9._~-]{1,16384}", token),
         "identity_unavailable")
    return token


def matches_resource(resource, scope, name, kind):
    return (isinstance(resource, dict) and isinstance(resource.get("id"), str)
            and resource["id"].lower() == scope.lower() and resource.get("name") == name
            and isinstance(resource.get("type"), str) and resource["type"].lower() == kind.lower())


def check_account(config, scope, inventory, arm_request, now):
    name = "rockstreamg02" + UUID(config["run"]).hex[:11]
    account = f"{scope}/providers/{STORAGE_ACCOUNT_TYPE}/{name}"
    need(len(inventory) == 1 and matches_resource(inventory[0], account, name, STORAGE_ACCOUNT_TYPE),
         "inventory_has_unexpected_resource")
    status, resource, _ = arm_request("GET", ARM + account + STORAGE_VERSION)
    need(status == 200 and matches_resource(resource, account, name, STORAGE_ACCOUNT_TYPE)
         and resource.get("kind") == "StorageV2" and resource.get("location") == config["region"],
         "account_mismatch")
    tags, properties = resource.get("tags"), resource.get("properties")
    need(isinstance(tags, dict) and tags.get("purpose") == "rockstream-g02"
         and tags.get("run") == config["run"] and isinstance(properties, dict), "account_mismatch")
    stamp = properties.get("creationTime")
    match = re.fullmatch(r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?:\.([0-9]{1,7}))?Z",
                         stamp) if isinstance(stamp, str) else None
    need(match is not None, "invalid_account_creation_time")
    fraction = match[2] or ""
    try:
        created = dt.datetime.fromisoformat(f"{match[1]}.{fraction[:6].ljust(6, '0')}+00:00")
    except ValueError:
        raise Refused("invalid_account_creation_time") from None
    observed = now()
    # ARM can return 100 ns precision. A seventh digit must not round a future creation down to now.
    after_observed = created == observed and len(fraction) == 7 and fraction[-1] != "0"
    need(utc(config["account_not_before"]) <= created <= observed and not after_observed,
         "account_creation_outside_window")


def run(config, arm_request, now):
    group, scope, earliest, latest = scope_and_window(config)
    need(earliest <= now() < latest, "outside_window")
    group_url = ARM + scope
    status, resource, _ = arm_request("GET", group_url + VERSION)
    need(status == 200 and isinstance(resource, dict), "group_unavailable")
    tags, properties = resource.get("tags"), resource.get("properties")
    need(matches_resource(resource, scope, group, "Microsoft.Resources/resourceGroups")
         and resource.get("location") == config["region"]
         and resource.get("managedBy") is None and isinstance(tags, dict)
         and tags.get("purpose") == "rockstream-g02" and tags.get("run") == config["run"]
         and isinstance(properties, dict) and properties.get("provisioningState") == "Succeeded",
         "group_mismatch")
    status, inventory, _ = arm_request("GET", group_url + "/resources" + VERSION)
    need(status == 200 and isinstance(inventory, dict) and isinstance(inventory.get("value"), list)
         and inventory.get("nextLink") is None, "inventory_unavailable_or_nonempty")
    resources = inventory["value"]
    if resources:
        need("account_not_before" in config, "inventory_unavailable_or_nonempty")
        check_account(config, scope, resources, arm_request, now)
    need(earliest <= now() < latest, "outside_window")
    status, _, request_id = arm_request("DELETE", group_url + VERSION)
    report = {"result": "delete_accepted" if status in (200, 202) else "inconclusive", "status": status}
    if isinstance(request_id, str) and re.fullmatch(r"[0-9a-fA-F-]{36}", request_id):
        report["request_id"] = request_id
    return report


def render(args, finalizer=False):
    keys = (*CONFIG_KEYS, "account_not_before") if finalizer else CONFIG_KEYS
    config = dict(zip(keys, args))
    scope_and_window(config)
    marker = "CONFIG = None  # Replaced by --render with the reviewed, immutable drill scope."
    source = Path(__file__).read_text(encoding="utf-8")
    need(source.count(marker + "\n") == 1, "invalid_runbook_template")
    print(source.replace(marker + "\n", f"CONFIG = {config!r}\n"), end="")


def main():
    try:
        if CONFIG is None:
            parser = argparse.ArgumentParser(description=__doc__)
            modes = parser.add_mutually_exclusive_group(required=True)
            metavar = tuple(key.upper() for key in CONFIG_KEYS)
            modes.add_argument("--render", nargs=6, metavar=metavar)
            modes.add_argument("--render-finalizer", nargs=7, metavar=(*metavar, "ACCOUNT_NOT_BEFORE"))
            args = parser.parse_args()
            if args.render_finalizer is None:
                render(args.render)
            else:
                render(args.render_finalizer, finalizer=True)
            return 0
        now = lambda: dt.datetime.now(dt.timezone.utc)
        _, _, earliest, latest = scope_and_window(CONFIG)
        need(earliest <= now() < latest, "outside_window")
        opener = build_opener(ProxyHandler({}), NoRedirect())
        token = managed_identity(opener)

        def request(method, url):
            return exchange(opener, method, url, {"Authorization": "Bearer " + token})

        report = run(CONFIG, request, now)
    except Refused as error:
        report = {"result": "inconclusive", "reason": str(error)}
    except (OSError, HTTPException, ValueError, TypeError, OverflowError, RecursionError):
        report = {"result": "inconclusive", "reason": "transport_or_configuration_failure"}
    print(json.dumps(report, sort_keys=True))
    return 0 if report["result"] == "delete_accepted" else 2


if __name__ == "__main__":
    sys.exit(main())
