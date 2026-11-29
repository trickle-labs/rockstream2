"""Render and run one Azure Automation cleanup drill for a new empty group."""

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
         and set(config) == {"subscription", "run", "region", "created", "not_before", "expires"},
         "invalid_config")
    subscription, run, region = (config[key] for key in ("subscription", "run", "region"))
    need(isinstance(subscription, str) and str(UUID(subscription)) == subscription
         and isinstance(run, str) and str(UUID(run)) == run and UUID(run).version == 4
         and isinstance(region, str) and re.fullmatch("[a-z0-9]+", region), "invalid_scope")
    created, earliest, latest = (utc(config[key]) for key in ("created", "not_before", "expires"))
    need(created <= earliest < latest <= created + dt.timedelta(hours=24), "invalid_window")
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


def managed_identity(opener):
    endpoint = urlsplit(os.environ.get("IDENTITY_ENDPOINT", ""))
    header = os.environ.get("IDENTITY_HEADER")
    need(endpoint.scheme in ("http", "https") and endpoint.hostname and endpoint.username is None
         and not endpoint.query and not endpoint.fragment and header, "identity_unavailable")
    uri = urlunsplit(endpoint._replace(query=urlencode({"resource": ARM + "/"})))
    status, response, _ = exchange(opener, "GET", uri, {"X-IDENTITY-HEADER": header, "Metadata": "True"})
    token = response.get("access_token") if isinstance(response, dict) else None
    need(status == 200 and isinstance(token, str) and re.fullmatch(r"[A-Za-z0-9._~-]{1,16384}", token),
         "identity_unavailable")
    return token


def run(config, arm_request, now):
    group, scope, earliest, latest = scope_and_window(config)
    need(earliest <= now() < latest, "outside_window")
    group_url = ARM + scope
    status, resource, _ = arm_request("GET", group_url + VERSION)
    need(status == 200 and isinstance(resource, dict), "group_unavailable")
    tags, properties = resource.get("tags"), resource.get("properties")
    need(isinstance(resource.get("id"), str) and resource["id"].lower() == scope.lower()
         and resource.get("name") == group and resource.get("location") == config["region"]
         and isinstance(resource.get("type"), str)
         and resource["type"].lower() == "microsoft.resources/resourcegroups"
         and resource.get("managedBy") is None and isinstance(tags, dict)
         and tags.get("purpose") == "rockstream-g02" and tags.get("run") == config["run"]
         and isinstance(properties, dict) and properties.get("provisioningState") == "Succeeded",
         "group_mismatch")
    status, inventory, _ = arm_request("GET", group_url + "/resources" + VERSION)
    need(status == 200 and isinstance(inventory, dict) and inventory.get("value") == []
         and inventory.get("nextLink") is None, "inventory_unavailable_or_nonempty")
    need(earliest <= now() < latest, "outside_window")
    status, _, request_id = arm_request("DELETE", group_url + VERSION)
    report = {"result": "delete_accepted" if status in (200, 202) else "inconclusive", "status": status}
    if isinstance(request_id, str) and re.fullmatch(r"[0-9a-fA-F-]{36}", request_id):
        report["request_id"] = request_id
    return report


def render(args):
    keys = ("subscription", "run", "region", "created", "not_before", "expires")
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
            parser.add_argument("--render", required=True, nargs=6,
                                metavar=("SUBSCRIPTION", "RUN", "REGION", "CREATED", "NOT_BEFORE", "EXPIRES"))
            render(parser.parse_args().render)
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
