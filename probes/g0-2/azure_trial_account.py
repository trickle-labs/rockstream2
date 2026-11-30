#!/usr/bin/env python3
"""Provision only the fresh, finalizer-protected G0.2 storage account."""

import argparse
import datetime as dt
import io
import json
import os
import sys
import time

from azure_cleanup_authorization import ARM_ACTIONS, check_assignment
from azure_cutoff_witness import private_bytes
from azure_preflight import (Inconclusive, empty_group_ids, field, provider_timestamp, read_json, require,
                             timestamp, validate_config)
from azure_schedule_readback import finalizer_readback
from azure_trial_bootstrap import Arm, auth_token, request_json
from watchdog_schedule import pinned_directory
from worker_allotments import _create, _encoded

API = "2025-08-01"


def private_json(directory, name):
    return read_json(io.BytesIO(private_bytes(directory, name, 65536)))


def provision(directory, arm, subscription, *, now=None, verify_finalizer=finalizer_readback,
              verify_role=check_assignment, sleep=time.sleep):
    now = now or (lambda: dt.datetime.now(dt.timezone.utc))
    fd = pinned_directory(directory)
    try:
        identity = private_json(fd, "identity.json")
        group_receipt = private_json(fd, "group-creation.json")
        budget = private_json(fd, "budget.json")
        config = private_json(fd, "config.json")
        plan = private_json(fd, "finalizer-plan.json")
        ids = validate_config(config)
        require(config["subscription_id"] == subscription, "subscription differs")
        group = empty_group_ids(config)["group"]
        require(field(identity, "run_id") == config["run_id"] and field(identity, "group").casefold() == group.casefold()
                and field(identity, "account") == config["account"] and field(group_receipt, "status") == 201
                and field(group_receipt, "id").casefold() == group.casefold(), "fresh group receipt differs")
        prior, reserve, maximum = (field(budget, key) for key in
                                   ("prior_estimate_micro_usd", "new_trial_reserve_micro_usd", "campaign_maximum_micro_usd"))
        require(all(type(value) is int for value in (prior, reserve, maximum))
                and 0 <= prior and 0 < reserve and prior + reserve < maximum == 25_000_000,
                "estimated campaign budget is invalid")
        require(field(plan, "principal_id") == field(identity, "principal_id")
                and field(plan, "automation_account_id").casefold() == field(identity, "automation_account_id").casefold()
                and field(plan, "runbook") == field(identity, "runbook")
                and field(plan, "schedule") == field(identity, "schedule")
                and field(plan, "link_id") == field(identity, "link_id"), "finalizer plan differs")
        role = verify_role(config["subscription_id"], group, group, plan["principal_id"], ARM_ACTIONS)
        require(field(role, "role_definition_id").casefold() ==
                (f"/subscriptions/{subscription}/providers/Microsoft.Authorization/roleDefinitions/" +
                 field(identity, "role_definition_id")).casefold()
                and field(role, "assignment_id").casefold() ==
                (group + "/providers/Microsoft.Authorization/roleAssignments/" +
                 field(identity, "role_assignment_id")).casefold(),
                "finalizer role differs")
        checked = verify_finalizer(config, plan, now)
        require(field(checked, "result") == "finalizer_schedule_observed"
                and field(checked, "run_id") == config["run_id"]
                and field(checked, "empty_group_id").casefold() == group.casefold(), "finalizer readback differs")
        available = request_json(arm, "POST", f"/subscriptions/{config['subscription_id']}/providers/"
                                 f"Microsoft.Storage/checkNameAvailability?api-version={API}",
                                 body={"name": config["account"], "type": "Microsoft.Storage/storageAccounts"})
        require(field(available, "nameAvailable") is True, "account name is unavailable")
        require(now() + dt.timedelta(seconds=120) < timestamp(field(checked, "valid_until")),
                "finalizer readback expired")
        reopened = pinned_directory(directory)
        try:
            original, current = os.fstat(fd), os.fstat(reopened)
            require((original.st_dev, original.st_ino) == (current.st_dev, current.st_ino), "receipt directory changed")
        finally:
            os.close(reopened)
        _create(fd, "account-attempt.json", _encoded({"run_id":config["run_id"], "account_id":ids["account"],
                "finalizer_valid_until":checked["valid_until"]}))
        body = {"location":config["region"], "kind":"StorageV2", "sku":{"name":"Standard_ZRS"},
                "tags":{"purpose":"rockstream-g02", "run":config["run_id"]},
                "properties":{"accessTier":"Hot", "allowBlobPublicAccess":False,
                              "allowSharedKeyAccess":False, "supportsHttpsTrafficOnly":True,
                              "minimumTlsVersion":"TLS1_2"}}
        status, _ = arm.call("PUT", ids["account"] + "?api-version=" + API, body=body, create=True)
        _create(fd, "account-response.json", _encoded({"status":status,"id":ids["account"]}))
        require(status == 202, "account creation acceptance is inconclusive")
        _create(fd, "account-accepted.json", _encoded({"status":202,"id":ids["account"]}))
        for attempt in range(20):
            status, data = arm.call("GET", ids["account"] + "?api-version=" + API)
            if status == 404:
                sleep(3)
                continue
            require(status == 200, "account readback unavailable")
            item = read_json(io.BytesIO(data))
            require(field(item, "id").casefold() == ids["account"].casefold()
                    and field(item, "tags", "purpose") == "rockstream-g02"
                    and field(item, "tags", "run") == config["run_id"], "account ownership differs")
            state = field(item, "properties", "provisioningState")
            if state in ("Creating", "ResolvingDNS", "Updating"):
                sleep(3)
                continue
            require(state == "Succeeded", "account provisioning failed")
            require(field(item, "name") == config["account"] and field(item, "location") == config["region"]
                    and field(item, "kind") == "StorageV2" and field(item, "sku", "name") == "Standard_ZRS"
                    and field(item, "properties", "accessTier") == "Hot"
                    and field(item, "properties", "allowSharedKeyAccess") is False
                    and field(item, "properties", "allowBlobPublicAccess") is False
                    and field(item, "properties", "supportsHttpsTrafficOnly") is True
                    and field(item, "properties", "minimumTlsVersion") == "TLS1_2"
                    and field(item, "properties", "primaryEndpoints", "blob") == config["primary_blob_endpoint"]
                    and timestamp(plan["account_not_before"]) <= provider_timestamp(field(item, "properties", "creationTime")) <= now(),
                    "created account configuration differs")
            _create(fd, "account-observed.json", _encoded({"id":ids["account"], "state":state,
                    "created_at":item["properties"]["creationTime"], "observed_at":now().isoformat().replace("+00:00", "Z")}))
            return {"result":"empty_account_observed", "run_id":config["run_id"], "account_id":ids["account"]}
        raise Inconclusive("account creation did not complete within the bound")
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("private_receipts")
    parser.add_argument("subscription_id")
    args = parser.parse_args()
    try:
        result = provision(args.private_receipts, Arm(auth_token(args.subscription_id)), args.subscription_id)
    except Inconclusive as error:
        print(json.dumps({"result":"inconclusive", "reason":str(error)}))
        return 2
    except Exception:
        print(json.dumps({"result":"inconclusive", "reason":"account stage stopped; preserve private receipts"}))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
