"""Read back Azure Automation jobs for a disposable G0.2 trial."""

import argparse
from contextlib import redirect_stdout
import datetime as dt
import hashlib
import io
import json
import os
import re
import subprocess
import sys

import azure_blob_cutoff_runbook as blob_runbook
import azure_empty_group_watchdog as group_runbook
from azure_preflight import Inconclusive, RESOURCE_GROUP_API_VERSION, check_empty_group, empty_group_ids, field, load_json
from azure_preflight import read_cli_bytes, read_cli_json, require, timestamp
from watchdog_schedule import MARGIN_SECONDS, read_registration, valid_lease

API = "2024-10-23"
MARGIN = dt.timedelta(seconds=MARGIN_SECONDS)
JOB_FIELDS = {"automation_account_id", "principal_id", "runbook", "schedule", "link_id", "source_sha256", "expires"}
FINALIZER_FIELDS = JOB_FIELDS | {"group_created", "account_not_before", "starts"}
ARM_ACCOUNT = "/providers/Microsoft.Automation/automationAccounts/"
SAFE_NAME = r"[A-Za-z][A-Za-z0-9_-]{0,63}"


def verify_id(resource, expected):
    actual = field(resource, "id")
    require(isinstance(actual, str) and actual.casefold() == expected.casefold(), "Azure resource ID mismatch")


def job_scope(job, subscription):
    account = field(job, "automation_account_id")
    prefix = f"/subscriptions/{subscription}/resourceGroups/rockstream-g02-automation-"
    pattern = re.escape(prefix) + r"([0-9a-f-]{36})" + re.escape(ARM_ACCOUNT) + r"([A-Za-z][A-Za-z0-9-]{5,49})"
    match = re.fullmatch(pattern, account, re.IGNORECASE) if isinstance(account, str) else None
    require(match is not None and valid_lease(match[1].lower()), "invalid Automation account scope")
    for part in ("runbook", "schedule"):
        name = field(job, part)
        require(isinstance(name, str) and re.fullmatch(SAFE_NAME, name), "invalid Automation job name")
    principal = field(job, "principal_id")
    require(valid_lease(field(job, "link_id")) and isinstance(principal, str)
            and re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", principal),
            "invalid Automation link or principal")
    group = prefix + match[1].lower()
    return group, match[1].lower(), group + ARM_ACCOUNT + match[2]


def fetch(subscription, path, api=API, raw=False):
    command = ["az", "rest", "--method", "get", "--url",
               f"https://management.azure.com{path}?api-version={api}",
               "--subscription", subscription, "--only-show-errors"]
    try:
        if raw:
            return read_cli_bytes(command + ["--output-file", "/dev/stdout", "--output", "none"])
        return read_cli_json(command + ["--output", "json"])
    except (OSError, subprocess.SubprocessError):
        raise Inconclusive("cannot read Azure Automation resource") from None


def provider_minute(value):
    require(isinstance(value, str)
            and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:00(?:\.0{1,7})?(?:Z|\+00:00)", value),
            "schedule time is not a whole UTC minute")
    return dt.datetime.fromisoformat(value[:19] + "+00:00")


def verify_job(job, scope, subscription, source, starts):
    group, automation_run, account = scope
    resource = fetch(subscription, group, RESOURCE_GROUP_API_VERSION)
    verify_id(resource, group)
    require(field(resource, "tags", "purpose") == "rockstream-g02-automation"
            and field(resource, "tags", "run") == automation_run
            and field(resource, "properties", "provisioningState") == "Succeeded"
            and resource.get("managedBy") is None, "Automation group ownership mismatch")

    resource = fetch(subscription, account)
    verify_id(resource, account)
    principal = field(resource, "identity", "principalId")
    require(isinstance(principal, str) and principal.lower() == job["principal_id"]
            and field(resource, "identity", "type") == "SystemAssigned",
            "Automation managed identity mismatch")

    runbook_id = f"{account}/runbooks/{job['runbook']}"
    resource = fetch(subscription, runbook_id)
    verify_id(resource, runbook_id)
    require(field(resource, "properties", "state") == "Published"
            and field(resource, "properties", "runtimeEnvironment") == "Python-3.10"
            and field(resource, "properties", "runbookType") == "Python", "runbook is not published for Python 3.10")

    published = fetch(subscription, runbook_id + "/content", raw=True)
    require(published == source or (source.endswith(b"\n") and published == source[:-1]),
            "published runbook source mismatch")

    schedule_id = f"{account}/schedules/{job['schedule']}"
    resource = fetch(subscription, schedule_id)
    verify_id(resource, schedule_id)
    properties = field(resource, "properties")
    require(field(properties, "frequency") == "OneTime" and field(properties, "isEnabled") is True
            and field(properties, "timeZone") in ("UTC", "Etc/UTC")
            and provider_minute(field(properties, "startTime")) == starts
            and provider_minute(field(properties, "nextRun")) == starts, "schedule is not enabled at the expected instant")

    # Read the whole first page to detect an unexpected second trigger.
    listing = fetch(subscription, account + "/jobSchedules")
    links = field(listing, "value")
    require(isinstance(links, list) and listing.get("nextLink") is None, "incomplete Automation job link list")
    matching = []
    for link in links:
        name = field(link, "properties", "runbook", "name")
        schedule = field(link, "properties", "schedule", "name")
        require(isinstance(name, str) and isinstance(schedule, str), "invalid linked job name")
        if name.casefold() == job["runbook"].casefold() or schedule.casefold() == job["schedule"].casefold():
            matching.append(link)
    require(len(matching) == 1, "expected exactly one link for the runbook")
    link_id = f"{account}/jobSchedules/{job['link_id']}"
    verify_id(matching[0], link_id)
    link = field(matching[0], "properties")
    require(field(link, "runbook", "name") == job["runbook"] and field(link, "schedule", "name") == job["schedule"]
            and link.get("runOn") in (None, "") and link.get("parameters") in (None, {}),
            "schedule link is not the expected unparameterized cloud job")
    return {
        "automation_account_id": account, "principal_id": job["principal_id"], "runbook_id": runbook_id,
        "schedule_id": schedule_id, "link_id": link_id, "starts": stamp(starts), "expires": job["expires"],
        "source_sha256": job["source_sha256"], "published_sha256": hashlib.sha256(published).hexdigest(),
    }


def stamp(value):
    return value.isoformat().replace("+00:00", "Z")


def render_finalizer(config, finalizer):
    with redirect_stdout(io.StringIO()) as rendered:
        group_runbook.render((config["subscription_id"], config["run_id"], config["region"],
                              finalizer["group_created"], finalizer["starts"], finalizer["expires"],
                              finalizer["account_not_before"]), finalizer=True)
    source = rendered.getvalue().encode("utf-8")
    require(finalizer["source_sha256"] == hashlib.sha256(source).hexdigest(), "frozen runbook source hash mismatch")
    return source


def finalizer_readback(config, finalizer, now):
    ids = empty_group_ids(config)
    require(isinstance(finalizer, dict) and set(finalizer) == FINALIZER_FIELDS, "invalid finalizer plan")
    subscription = config["subscription_id"]
    scope = job_scope(finalizer, subscription)

    begun = now()
    group_created = group_runbook.utc(finalizer["group_created"])
    account_not_before = group_runbook.utc(finalizer["account_not_before"])
    final_start = provider_minute(finalizer["starts"])
    final_expires = group_runbook.utc(finalizer["expires"])
    require(group_created <= account_not_before <= begun
            and final_start < final_expires <= group_created + dt.timedelta(hours=24) - MARGIN,
            "invalid pre-provision cleanup window")
    valid_until = min(final_start - MARGIN, begun + dt.timedelta(seconds=config["max_snapshot_age_seconds"]))
    require(begun < valid_until, "cleanup readback would be stale")

    source = render_finalizer(config, finalizer)
    checked_finalizer = verify_job(finalizer, scope, subscription, source, final_start)
    snapshots = {
        name: {"captured_at": stamp(begun), "resource": fetch(subscription, path, RESOURCE_GROUP_API_VERSION)}
        for name, path in ids.items()
    }
    observed = now()
    require(begun <= observed < valid_until, "cleanup readback expired before completion")
    check_empty_group(config, snapshots, observed)
    return {"result": "finalizer_schedule_observed", "run_id": config["run_id"], "observed_at": stamp(observed),
            "valid_until": stamp(valid_until), "empty_group_id": ids["group"], "finalizer_readback": checked_finalizer}


def readback(registration, plan, now):
    require(isinstance(plan, dict) and set(plan) == {"blob", "finalizer"}, "invalid Automation plan")
    blob, finalizer = plan["blob"], plan["finalizer"]
    require(isinstance(blob, dict) and set(blob) == JOB_FIELDS and isinstance(finalizer, dict)
            and set(finalizer) == FINALIZER_FIELDS,
            "invalid Automation job plans")
    config = registration["config"]
    subscription = config["subscription_id"]
    blob_scope, final_scope = (job_scope(job, subscription) for job in (blob, finalizer))
    require(blob_scope[2].casefold() != final_scope[2].casefold()
            and blob["principal_id"] != finalizer["principal_id"], "cleanup requires separate managed identities")

    blob_start = provider_minute(registration["deadline"])
    blob_expires = timestamp(blob["expires"])
    group_created = group_runbook.utc(finalizer["group_created"])
    final_start = provider_minute(finalizer["starts"])
    final_expires = group_runbook.utc(finalizer["expires"])
    account_not_before = group_runbook.utc(finalizer["account_not_before"])
    created = timestamp(registration["created_at"])
    require(group_created <= account_not_before <= created
            and blob_expires + MARGIN <= final_start < final_expires <= group_created + dt.timedelta(hours=24) - MARGIN,
            "cleanup windows do not leave time for cutoff and finalization")

    begun = now()
    valid_until = min(blob_start - MARGIN, begun + dt.timedelta(seconds=config["max_snapshot_age_seconds"]))
    require(begun < valid_until, "cleanup readback would be stale")
    blob_source = blob_runbook.render(registration, blob["expires"]).encode("utf-8")
    require(blob["source_sha256"] == hashlib.sha256(blob_source).hexdigest(), "frozen runbook source hash mismatch")
    final_source = render_finalizer(config, finalizer)

    observed_blob = verify_job(blob, blob_scope, subscription, blob_source, blob_start)
    observed_final = verify_job(finalizer, final_scope, subscription, final_source, final_start)
    observed = now()
    require(begun <= observed < valid_until, "cleanup readback expired before completion")
    return {"result": "schedules_observed", "run_id": config["run_id"], "observed_at": stamp(observed),
            "valid_until": stamp(valid_until), "blob": observed_blob, "finalizer": observed_final}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--finalizer-only", metavar="CONFIG", help="verify the finalizer before provisioning storage")
    parser.add_argument("registration_directory", nargs="?")
    parser.add_argument("run_id", nargs="?")
    parser.add_argument("plan", help="privately frozen owner plan")
    parser.add_argument("output", help="new private receipt file")
    args = parser.parse_args()
    try:
        require(not os.path.lexists(args.output), "readback output already exists")
        def now():
            return dt.datetime.now(dt.timezone.utc)

        if args.finalizer_only:
            require(args.registration_directory is None and args.run_id is None,
                    "finalizer-only readback takes a config, finalizer plan, and output")
            result = finalizer_readback(load_json(args.finalizer_only), load_json(args.plan), now)
        else:
            require(args.registration_directory is not None and args.run_id is not None,
                    "two-job readback requires a private registration directory and run ID")
            result = readback(read_registration(args.registration_directory, args.run_id), load_json(args.plan), now)
        with os.fdopen(os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600),
                       "w", encoding="utf-8") as output:
            json.dump(result, output, sort_keys=True)
            output.write("\n")
    except (Inconclusive, group_runbook.Refused, OSError, ValueError, OverflowError) as error:
        reason = str(error) if isinstance(error, (Inconclusive, group_runbook.Refused)) else "readback unavailable"
        print(json.dumps({"result": "inconclusive", "reason": reason}))
        return 2
    print(json.dumps({"result": result["result"], "valid_until": result["valid_until"]}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
