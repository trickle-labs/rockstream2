#!/usr/bin/env python3
"""Verify an independent sibling cleanup before starting a disposable trial."""

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sys

from azure_cleanup_authorization import check_assignment, observe_cleanup_authorization
from azure_cutoff_witness import json_payload, uuid_text
from azure_preflight import Inconclusive, field, load_json, read_cli_bytes, require, timestamp, validate_config
from azure_schedule_readback import JOB_FIELDS, fetch, job_scope, provider_minute, readback, verify_id, verify_job
from azure_sibling_cleanup_runbook import empty_listing, render, request
from watchdog_schedule import read_registration

ACTIONS = {"Microsoft.Storage/storageAccounts/blobServices/containers/read",
           "Microsoft.Storage/storageAccounts/blobServices/containers/delete"}
DATA_ACTIONS = {"Microsoft.Storage/storageAccounts/blobServices/containers/blobs/read"}
MARGIN = dt.timedelta(seconds=120)


def verify_live_leases(registration, sibling_lease):
    config = registration["config"]
    ids = validate_config(config)
    sibling = "rockstream-g02-control-" + config["run_id"].replace("-", "")[:8]
    sibling_id = ids["account"] + "/blobServices/default/containers/" + sibling
    token = read_cli_bytes(["az", "account", "get-access-token", "--resource", "https://storage.azure.com/",
                            "--subscription", config["subscription_id"], "--query", "accessToken",
                            "--output", "tsv", "--only-show-errors"]).strip()
    require(1 <= len(token) <= 16384 and re.fullmatch(rb"[A-Za-z0-9._~-]+", token), "invalid owner token")
    observed = {}
    for name, scope, lease in (("target", ids["container"], registration["lease_id"]),
                               ("sibling", sibling_id, sibling_lease)):
        item = fetch(config["subscription_id"], scope, "2025-08-01")
        verify_id(item, scope)
        props = field(item, "properties")
        require(field(props, "leaseStatus") == "Locked" and field(props, "leaseState") == "Leased"
                and field(props, "leaseDuration") == "Infinite", "cleanup lease is not infinite")
        try:
            status, _, request_id, _ = request(config["account"], scope.rsplit("/", 1)[-1], "HEAD",
                                                token.decode("ascii"), lease=lease)
        except Exception:
            raise Inconclusive("cleanup lease HEAD unavailable") from None
        require(status == 200 and uuid_text(request_id), "cleanup lease does not match")
        observed[name] = {"status": status, "request_id": request_id}
    try:
        status, _, request_id, body = request(config["account"], sibling, "GET", token.decode("ascii"), listing=True)
        require(status == 200 and uuid_text(request_id), "sibling listing unavailable")
        empty_listing(body)
    except Exception:
        raise Inconclusive("sibling is not proven empty") from None
    observed["sibling"]["empty_list_request_id"] = request_id
    return observed


def render_lease_probe(registration, sibling_lease):
    config = registration["config"]
    target_asset = "rockstream-g02-lease-" + config["run_id"]
    sibling_asset = "rockstream-g02-control-lease-" + config["run_id"]
    expected = {target_asset: hashlib.sha256(registration["lease_id"].encode()).hexdigest(),
                sibling_asset: hashlib.sha256(sibling_lease.encode()).hexdigest()}
    return ("import automationassets, hashlib, json, sys\n"
            f"expected = {expected!r}\n"
            "try:\n"
            "    for name, digest in expected.items():\n"
            "        value = automationassets.get_automation_variable(name)\n"
            "        if not isinstance(value, str) or hashlib.sha256(value.encode()).hexdigest() != digest:\n"
            "            raise ValueError('lease mismatch')\n"
            "except Exception:\n"
            "    print(json.dumps({'result': 'inconclusive'}))\n"
            "    sys.exit(2)\n"
            "print(json.dumps({'result': 'cleanup_leases_verified'}))\n")


def verify_lease_probe(registration, sibling, lease, probe, now):
    require(isinstance(probe, dict) and set(probe) == {"runbook", "job_id", "source_sha256"}
            and isinstance(probe["runbook"], str) and re.fullmatch(r"G02[A-Za-z0-9_-]{0,61}", probe["runbook"])
            and uuid_text(probe["job_id"]) == probe["job_id"], "invalid lease probe")
    config = registration["config"]
    _, _, account = job_scope(sibling, config["subscription_id"])
    source = render_lease_probe(registration, lease).encode()
    require(hashlib.sha256(source).hexdigest() == probe["source_sha256"], "lease probe source differs")
    path = account + "/runbooks/" + probe["runbook"]
    book = fetch(config["subscription_id"], path)
    verify_id(book, path)
    require(field(book, "properties", "state") == "Published"
            and field(book, "properties", "runbookType") == "Python"
            and field(book, "properties", "runtimeEnvironment") == "Python-3.10", "invalid lease probe runtime")
    path = account + "/jobs/" + probe["job_id"]
    job = fetch(config["subscription_id"], path)
    verify_id(job, path)
    properties = field(job, "properties")
    require(field(properties, "status") == "Completed" and field(properties, "runbook", "name") == probe["runbook"]
            and uuid_text(field(properties, "jobId")) == probe["job_id"]
            and properties.get("runOn") in (None, "") and properties.get("parameters") in (None, {})
            and properties.get("exception") in (None, ""), "lease probe job failed")
    from azure_preflight import provider_timestamp
    start, end = (provider_timestamp(field(properties, key)) for key in ("startTime", "endTime"))
    require(timestamp(registration["registered_at"]) <= start <= end <= now()
            and now() < end + dt.timedelta(seconds=config["max_snapshot_age_seconds"]), "lease probe is stale")
    actual = fetch(config["subscription_id"], path + "/runbookContent", raw=True)
    if actual not in (source, source[:-1]) and actual.lstrip().startswith(b'"'):
        decoded = json_payload(actual)
        require(isinstance(decoded, str), "invalid executed lease probe")
        actual = decoded.encode()
    require(actual in (source, source[:-1]), "executed lease probe differs")
    output = json_payload(fetch(config["subscription_id"], path + "/output", raw=True))
    if isinstance(output, str):
        output = json_payload(output.encode())
    require(output == {"result": "cleanup_leases_verified"}, "lease probe inconclusive")
    return {"job_id": probe["job_id"], "runbook": probe["runbook"], "source_sha256": probe["source_sha256"],
            "finished_at": end.isoformat().replace("+00:00", "Z")}


def observe(registration, plan, sibling, lease, probe, now):
    require(isinstance(sibling, dict) and set(sibling) == JOB_FIELDS | {"starts"}, "invalid sibling plan")
    config = registration["config"]
    ids = validate_config(config)
    blob, finalizer = field(plan, "blob"), field(plan, "finalizer")
    require(sibling["automation_account_id"].casefold() == field(blob, "automation_account_id").casefold()
            and sibling["principal_id"] == field(blob, "principal_id"), "sibling identity differs from Blob identity")
    start, expiry = provider_minute(sibling["starts"]), timestamp(sibling["expires"])
    require(timestamp(field(blob, "expires")) + MARGIN <= start and start + MARGIN <= expiry
            and expiry + MARGIN <= timestamp(field(finalizer, "starts")), "sibling cleanup window is invalid")
    begun = now()
    source = render(registration, finalizer, sibling["starts"], sibling["expires"], lease).encode()
    require(hashlib.sha256(source).hexdigest() == sibling["source_sha256"], "sibling source hash differs")
    schedules = readback(registration, plan, now)
    original_authorization = observe_cleanup_authorization(config, plan)
    scope = job_scope(sibling, config["subscription_id"])
    job = verify_job(sibling, scope, config["subscription_id"], source, start)
    group = ids["account"].split("/providers/", 1)[0]
    control = ids["account"] + "/blobServices/default/containers/rockstream-g02-control-" + config["run_id"].replace("-", "")[:8]
    assignment = check_assignment(config["subscription_id"], group, control, sibling["principal_id"], ACTIONS, DATA_ACTIONS)
    asset = scope[2] + "/variables/rockstream-g02-control-lease-" + config["run_id"]
    metadata = fetch(config["subscription_id"], asset)
    verify_id(metadata, asset)
    require(field(metadata, "properties", "isEncrypted") is True, "sibling lease asset is not encrypted")
    live_leases = verify_live_leases(registration, lease)
    lease_probe = verify_lease_probe(registration, sibling, lease, probe, now)
    valid_until = min(timestamp(schedules["valid_until"]), start - MARGIN,
                      begun + dt.timedelta(seconds=config["max_snapshot_age_seconds"]),
                      timestamp(lease_probe["finished_at"]) + dt.timedelta(seconds=config["max_snapshot_age_seconds"]))
    require(begun <= now() < valid_until, "sibling cleanup readback expired")
    return {"result": "sibling_schedule_observed", "run_id": config["run_id"],
            "observed_at": begun.isoformat().replace("+00:00", "Z"),
            "valid_until": valid_until.isoformat().replace("+00:00", "Z"),
            "schedules": schedules, "cleanup_authorization": original_authorization,
            "sibling": job, "assignment": assignment, "lease_asset": asset,
            "live_leases": live_leases, "lease_probe": lease_probe}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("registration_directory", "run_id", "owner_plan", "sibling_plan", "probe_plan", "output"):
        parser.add_argument(name)
    args = parser.parse_args()
    try:
        result = observe(read_registration(args.registration_directory, args.run_id), load_json(args.owner_plan),
                         load_json(args.sibling_plan), os.environ.get("ROCKSTREAM_G02_SIBLING_LEASE_ID"),
                         load_json(args.probe_plan),
                         lambda: dt.datetime.now(dt.timezone.utc))
        with os.fdopen(os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
            json.dump(result, output, sort_keys=True)
            output.write("\n")
    except (Inconclusive, OSError, ValueError, TypeError, KeyError):
        print(json.dumps({"result": "inconclusive"}))
        return 2
    print(json.dumps({"result": result["result"], "valid_until": result["valid_until"]}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
