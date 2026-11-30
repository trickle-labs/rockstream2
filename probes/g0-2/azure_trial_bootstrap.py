#!/usr/bin/env python3
"""Create one empty disposable group and arm its independent finalizer."""

import argparse
import contextlib
import datetime as dt
import hashlib
import http.client
import io
import json
import os
import re
import ssl
import subprocess
import sys
import tempfile
import time
import uuid
from urllib.parse import urlsplit

import azure_empty_group_watchdog as watchdog
from azure_cleanup_authorization import ARM_ACTIONS, check_assignment
from azure_preflight import Inconclusive, SETTINGS, field, provider_timestamp, read_cli_bytes, require, timestamp, unique_object
from azure_schedule_readback import finalizer_readback, job_scope
from watchdog_schedule import pinned_directory

API = "2024-10-23"
ARM = "management.azure.com"
MAX_BODY = 1_000_000
TIMEOUT = 300


def utc(now):
    return now.isoformat(timespec="seconds").replace("+00:00", "Z")


def auth_token(subscription):
    try:
        token = read_cli_bytes(["az", "account", "get-access-token", "--subscription", subscription,
                                "--resource", "https://management.azure.com/", "--query", "accessToken",
                                "--output", "tsv", "--only-show-errors"]).strip()
    except (OSError, subprocess.SubprocessError):
        raise Inconclusive("Azure authentication unavailable") from None
    require(1 <= len(token) <= 16384 and re.fullmatch(rb"[A-Za-z0-9._~-]+", token), "Azure authentication unavailable")
    return token.decode("ascii")


class Arm:
    def __init__(self, token):
        self.token = token
        self.stop = time.monotonic() + TIMEOUT
        self.attempts = 0

    def call(self, method, path, *, body=None, content_type="application/json", create=False, with_location=False):
        require(time.monotonic() < self.stop and self.attempts < 64 and path.startswith("/") and "#" not in path,
                "bootstrap deadline or path invalid")
        self.attempts += 1
        headers = {"Authorization": "Bearer " + self.token, "Content-Type": content_type,
                   "x-ms-client-request-id": str(uuid.uuid4())}
        if create:
            headers["If-None-Match"] = "*"
        payload = json.dumps(body).encode() if isinstance(body, dict) else body
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.load_default_certs()
        connection = http.client.HTTPSConnection(ARM, port=443, timeout=15, context=context)
        try:
            connection.request(method, path, body=payload, headers=headers)
            response = connection.getresponse()
            data = response.read(MAX_BODY + 1)
            require(len(data) <= MAX_BODY, "Azure response exceeds limit")
            if with_location:
                locations = [value for key, value in response.getheaders() if key.casefold() == "location"]
                return response.status, data, locations[0] if len(locations) == 1 else None
            return response.status, data
        except (OSError, http.client.HTTPException):
            raise Inconclusive("Azure response unavailable") from None
        finally:
            connection.close()


def request_json(arm, method, path, *, body=None, expected=(200,), create=False):
    status, data = arm.call(method, path, body=body, create=create)
    require(status in expected, "Azure operation did not return the expected status")
    try:
        return json.loads(data, object_pairs_hook=unique_object) if data else {}
    except (ValueError, UnicodeError):
        raise Inconclusive("Azure returned invalid JSON") from None


def write_private(directory, name, data):
    path = os.path.join(directory, name)
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), "wb") as output:
        output.write(data)
        output.flush()
        os.fsync(output.fileno())


def receipt(directory, name, value):
    write_private(directory, name, (json.dumps(value, sort_keys=True) + "\n").encode())


def finish_operation(arm, status, location, operation_path, sleep=time.sleep):
    if status in (200, 204):
        return
    require(status == 202 and isinstance(location, str), "Azure asynchronous operation unavailable")
    parsed = urlsplit(location)
    prefix = operation_path + "/operationResults/"
    operation_id = parsed.path[len(prefix):] if parsed.path.lower().startswith(prefix.lower()) else ""
    try:
        canonical_id = str(uuid.UUID(operation_id))
    except ValueError:
        canonical_id = ""
    require(parsed.scheme == "https" and parsed.netloc.lower() == ARM and not parsed.fragment
            and parsed.path.lower().startswith(prefix.lower())
            and canonical_id == operation_id.lower()
            and parsed.query == "api-version=" + API, "invalid Azure operation location")
    for _ in range(12):
        state, _ = arm.call("GET", parsed.path + "?" + parsed.query)
        if state in (200, 204):
            return
        require(state == 202, "Azure asynchronous operation failed")
        sleep(3)
    raise Inconclusive("Azure asynchronous operation timed out")


def bootstrap(subscription, automation, principal, automation_created, parent, arm, prior_estimate_micro_usd, *, now=None,
              verify_role=check_assignment, verify_finalizer=finalizer_readback, mark_stage=lambda _: None):
    mark_stage("validation")
    now = now or (lambda: dt.datetime.now(dt.timezone.utc))
    try:
        require(str(uuid.UUID(subscription)) == subscription and str(uuid.UUID(principal)) == principal,
                "invalid subscription or principal")
    except (TypeError, ValueError):
        raise Inconclusive("invalid subscription or principal") from None
    parent_fd = pinned_directory(parent)
    os.close(parent_fd)
    begun = now()
    known_created = timestamp(automation_created)
    start = (begun + dt.timedelta(hours=3, minutes=1)).replace(second=0, microsecond=0)
    expiry = start + dt.timedelta(minutes=60)
    require(known_created <= begun and expiry + dt.timedelta(minutes=2) <= known_created + dt.timedelta(hours=24),
            "Automation account lifetime is too short")
    require(type(prior_estimate_micro_usd) is int and 0 <= prior_estimate_micro_usd < 23_000_000,
            "estimated campaign budget is exhausted")
    run = str(uuid.uuid4())
    short = uuid.UUID(run).hex[:16]
    group = "rockstream-g02-" + run
    scope = f"/subscriptions/{subscription}/resourceGroups/{group}"
    account = "rockstreamg02" + uuid.UUID(run).hex[:11]
    role_id, assignment_id, link_id = (str(uuid.uuid4()) for _ in range(3))
    book, schedule = "G02Finalize" + short, "G02FinalizeOnce" + short
    candidate = {"automation_account_id": automation, "principal_id": principal, "runbook": book,
                 "schedule": schedule, "link_id": link_id}
    auto_group, auto_run, auto = job_scope(candidate, subscription)
    mark_stage("local_receipts")
    directory = os.path.realpath(tempfile.mkdtemp(prefix="rockstream-g02-", dir=parent))
    receipt(directory, "identity.json", {"run_id": run, "group": scope, "account": account,
            "role_definition_id": role_id, "role_assignment_id": assignment_id, "link_id": link_id,
            "runbook": book, "schedule": schedule, "automation_account_id": auto, "principal_id": principal,
            "automation_created_at": automation_created, "started_at": utc(begun)})
    receipt(directory, "budget.json", {"prior_estimate_micro_usd": prior_estimate_micro_usd,
            "new_trial_reserve_micro_usd": 2_000_000, "campaign_maximum_micro_usd": 25_000_000,
            "estimated_request_cap": 100_000, "estimated_storage_gb_month": 1,
            "estimated_outbound_gb": 1, "estimated_automation_minutes": 100,
            "norway_east_retail_usd_assumptions": {"all_requests_per_10000": 0.0743,
                "hot_zrs_per_gb_month": 0.0264, "outbound_per_gb": 0.087,
                "automation_basic_per_minute": 0.002, "estimated_total_before_headroom": 1.0564,
                "source": "https://prices.azure.com/api/retail/prices", "observed_date": "2026-11-30"},
            "note": "Estimates are not a billing ceiling; worker and cleanup caps must be enforced separately."})
    print(json.dumps({"result": "started", "private_receipts": directory, "run_id": run}), flush=True)

    api_group = "?api-version=2021-04-01"
    mark_stage("automation_group")
    ag = request_json(arm, "GET", auto_group + api_group)
    require(field(ag, "id").casefold() == auto_group.casefold()
            and field(ag, "tags", "purpose") == "rockstream-g02-automation"
            and field(ag, "tags", "run") == auto_run and field(ag, "properties", "provisioningState") == "Succeeded"
            and ag.get("managedBy") is None,
            "Automation group ownership differs")
    mark_stage("automation_account")
    aa = request_json(arm, "GET", auto + "?api-version=" + API)
    require(field(aa, "id").casefold() == auto.casefold() and field(aa, "identity", "type") == "SystemAssigned"
            and field(aa, "identity", "principalId").lower() == principal
            and field(aa, "properties", "state") == "Ok", "Automation identity differs")
    observed_creation = provider_timestamp(field(aa, "properties", "creationTime"))
    require(known_created <= observed_creation <= begun, "Automation creation bound differs")
    receipt(directory, "automation-creation.json", {"observed_at": utc(observed_creation),
            "conservative_group_bound": automation_created})
    mark_stage("automation_inventory")
    for kind, name in (("runbooks", book), ("schedules", schedule)):
        listing = request_json(arm, "GET", auto + "/" + kind + "?api-version=" + API)
        require(isinstance(field(listing, "value"), list) and listing.get("nextLink") is None
                and not any(field(item, "name").casefold() == name.casefold() for item in listing["value"]),
                "Automation name is already in use or listing incomplete")

    mark_stage("group_check")
    status, missing = arm.call("GET", scope + api_group)
    require(status == 404 and json.loads(missing).get("error", {}).get("code") == "ResourceGroupNotFound",
            "fresh group name is not available")
    created = utc(now())
    mark_stage("group_create")
    result = request_json(arm, "PUT", scope + api_group, body={"location": "norwayeast",
                          "tags": {"purpose": "rockstream-g02", "run": run}}, expected=(201,), create=True)
    require(field(result, "id").casefold() == scope.casefold() and field(result, "location") == "norwayeast"
            and field(result, "tags", "run") == run and field(result, "tags", "purpose") == "rockstream-g02",
            "created group differs")
    receipt(directory, "group-creation.json", {"status": 201, "id": scope, "observed_at": utc(now())})
    account_not_before = utc(now())
    role_path = f"/subscriptions/{subscription}/providers/Microsoft.Authorization/roleDefinitions/{role_id}"
    permissions = {"actions": sorted(ARM_ACTIONS), "notActions": [], "dataActions": [], "notDataActions": []}
    role = {"properties": {"roleName": "Rockstream G02 finalizer " + run, "type": "CustomRole",
                            "description": "Clean the exact disposable trial group", "assignableScopes": [scope],
                            "permissions": [permissions]}}
    mark_stage("role_create")
    request_json(arm, "PUT", role_path + "?api-version=2022-04-01", body=role, expected=(201,), create=True)
    receipt(directory, "role-creation.json", {"id": role_path, "status": 201})
    assignment = scope + "/providers/Microsoft.Authorization/roleAssignments/" + assignment_id
    mark_stage("role_assignment")
    request_json(arm, "PUT", assignment + "?api-version=2022-04-01", expected=(201,), create=True,
                 body={"properties": {"roleDefinitionId": role_path, "principalId": principal,
                                      "principalType": "ServicePrincipal"}})
    receipt(directory, "role-assignment.json", {"id": assignment, "status": 201})
    mark_stage("role_readback")
    verified = verify_role(subscription, scope, scope, principal, ARM_ACTIONS)
    require(field(verified, "role_definition_id").casefold() == role_path.casefold()
            and field(verified, "assignment_id").casefold() == assignment.casefold(), "cleanup role readback differs")

    mark_stage("finalizer_render")
    with contextlib.redirect_stdout(io.StringIO()) as captured:
        watchdog.render((subscription, run, "norwayeast", created, utc(start), utc(expiry), account_not_before), finalizer=True)
    source = captured.getvalue().encode()
    write_private(directory, "finalizer.py", source)
    plan = {**candidate, "source_sha256": hashlib.sha256(source).hexdigest(), "group_created": created,
            "account_not_before": account_not_before, "starts": utc(start), "expires": utc(expiry)}
    config = {"subscription_id": subscription, "run_id": run, "resource_group": group, "account": account,
              "container": group, "region": "norwayeast", "kind": "StorageV2", "sku": "Standard_ZRS",
              "access_tier": "Hot", "primary_blob_endpoint": f"https://{account}.blob.core.windows.net/",
              "max_snapshot_age_seconds": 600, "cleanup": {"scope": "disposable-container", "delete_container": True},
              "settings": {name: False for name in SETTINGS}}
    receipt(directory, "config.json", config)
    receipt(directory, "finalizer-plan.json", plan)
    rb = auto + "/runbooks/" + book
    mark_stage("runbook_create")
    request_json(arm, "PUT", rb + "?api-version=" + API, expected=(201,), create=True,
                 body={"location": "norwayeast", "properties": {"runbookType": "Python",
                 "runtimeEnvironment": "Python-3.10", "logVerbose": False, "logProgress": False}})
    mark_stage("draft_upload")
    status, _, location = arm.call("PUT", rb + "/draft/content?api-version=" + API,
                                   body=source, content_type="text/plain", with_location=True)
    finish_operation(arm, status, location, rb + "/draft/content")
    def read_source(path):
        status, observed = arm.call("GET", path)
        require(status == 200 and (observed == source or observed == source[:-1]), "finalizer source differs")
        return observed
    mark_stage("draft_readback")
    read_source(rb + "/draft/content?api-version=" + API)
    mark_stage("runbook_publish")
    status, _, location = arm.call("POST", rb + "/publish?api-version=" + API, with_location=True)
    finish_operation(arm, status, location, rb + "/publish")
    mark_stage("published_readback")
    read_source(rb + "/content?api-version=" + API)
    mark_stage("schedule_create")
    request_json(arm, "PUT", auto + "/schedules/" + schedule + "?api-version=" + API,
                 body={"name": schedule, "properties": {"frequency": "OneTime", "timeZone": "UTC",
                                                         "startTime": utc(start)}}, expected=(201,), create=True)
    mark_stage("job_link_create")
    request_json(arm, "PUT", auto + "/jobSchedules/" + link_id + "?api-version=" + API,
                 body={"properties": {"runbook": {"name": book}, "schedule": {"name": schedule}}},
                 expected=(201,), create=True)
    mark_stage("finalizer_readback")
    checked = verify_finalizer(config, plan, now)
    receipt(directory, "finalizer-readback.json", checked)
    return {"result": "finalizer_schedule_observed", "private_receipts": directory, "run_id": run,
            "finalizer_start": utc(start), "valid_until": checked["valid_until"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("subscription")
    parser.add_argument("automation_account_id")
    parser.add_argument("principal_id")
    parser.add_argument("automation_created_at", help="conservative UTC creation bound")
    parser.add_argument("private_parent", help="absolute existing owner-private directory")
    parser.add_argument("prior_estimate_micro_usd", type=int, help="estimated earlier campaign cost in micro-USD")
    args = parser.parse_args()
    stage = ["authentication"]
    try:
        result = bootstrap(args.subscription, args.automation_account_id, args.principal_id,
                           args.automation_created_at, args.private_parent, Arm(auth_token(args.subscription)),
                           args.prior_estimate_micro_usd, mark_stage=lambda value: stage.__setitem__(0, value))
    except Exception:
        print(json.dumps({"result": "inconclusive", "stage": stage[0],
                          "reason": "bootstrap stopped; preserve private receipts"}))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
