"""Join one disposable Blob trial with its independently observed ARM finalizer."""

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sys

from azure_cutoff_witness import (MAX_PRIVATE_BYTES, completed_job, json_payload, private_bytes, uuid_text,
                                  validate_scheduled_job_name)
from azure_empty_group_watchdog import Refused
from azure_finalizer_evidence import ABSENCE_CODES, observe
from azure_preflight import Inconclusive, field, load_json, require, timestamp, validate_config
from azure_schedule_readback import fetch, job_scope, provider_minute, stamp
from disposable_watchdog import CUTOFF_SECONDS
from watchdog_schedule import pinned_directory, read_registration, valid_lease
from worker_allotments import _create, _encoded

RECEIPTS = {
    "cutoff-before": "before_witness_observed",
    "cutoff-after": "cutoff_witness_observed",
    "sibling-after": "sibling_after_observed",
}


def check_trial_observation(observation):
    require(isinstance(observation, dict) and set(observation) == {
        "status", "request_id", "client_request_id", "container_immutability", "account_immutability"}
        and type(observation["status"]) is int and observation["status"] == 200
        and observation["container_immutability"] is False and observation["account_immutability"] == "unknown"
        and uuid_text(observation["request_id"]) and uuid_text(observation["client_request_id"]),
        "trial effective-container observation is missing or invalid")


def check_sibling_cleanup_guard(guard, registration, plan, before_time):
    config = registration["config"]
    require(field(guard, "result") == "sibling_schedule_observed" and field(guard, "run_id") == config["run_id"]
            and timestamp(field(guard, "observed_at")) <= before_time < timestamp(field(guard, "valid_until")),
            "sibling cleanup guard is missing or stale")
    blob, finalizer = field(plan, "blob"), field(plan, "finalizer")
    job = field(guard, "sibling")
    account = field(blob, "automation_account_id")
    require(field(job, "automation_account_id").casefold() == account.casefold()
            and field(job, "principal_id") == field(blob, "principal_id")
            and timestamp(field(blob, "expires")) + dt.timedelta(seconds=120) <= timestamp(field(job, "starts"))
            and timestamp(field(job, "expires")) + dt.timedelta(seconds=120) <= timestamp(field(finalizer, "starts"))
            and isinstance(field(job, "source_sha256"), str)
            and re.fullmatch(r"[0-9a-f]{64}", field(job, "source_sha256")), "sibling cleanup job differs")
    control = validate_config(config)["account"] + "/blobServices/default/containers/rockstream-g02-control-" + config["run_id"].replace("-", "")[:8]
    assignment = field(guard, "assignment")
    require(field(assignment, "scope").casefold() == control.casefold()
            and field(assignment, "principal_id") == field(blob, "principal_id")
            and {x.casefold() for x in field(assignment, "actions")} == {
                "microsoft.storage/storageaccounts/blobservices/containers/read",
                "microsoft.storage/storageaccounts/blobservices/containers/delete"}
            and {x.casefold() for x in field(assignment, "data_actions")} == {
                "microsoft.storage/storageaccounts/blobservices/containers/blobs/read"}
            and field(guard, "lease_asset").casefold() ==
                (account + "/variables/rockstream-g02-control-lease-" + config["run_id"]).casefold(),
            "sibling cleanup authorization differs")
    probe = field(guard, "lease_probe")
    live_leases = field(guard, "live_leases")
    require(isinstance(live_leases, dict) and set(live_leases) == {"target", "sibling"}
            and all(field(field(live_leases, name), "status") == 200
                    and uuid_text(field(field(live_leases, name), "request_id")) for name in live_leases)
            and uuid_text(field(field(live_leases, "sibling"), "empty_list_request_id")),
            "live cleanup lease proof is missing")
    require(uuid_text(field(probe, "job_id")) and isinstance(field(probe, "source_sha256"), str)
            and re.fullmatch(r"[0-9a-f]{64}", field(probe, "source_sha256"))
            and timestamp(field(registration, "registered_at")) <= timestamp(field(probe, "finished_at")) <= before_time
            and timestamp(field(guard, "valid_until")) <= min(
                timestamp(field(job, "starts")) - dt.timedelta(seconds=120),
                timestamp(field(guard, "observed_at")) + dt.timedelta(seconds=config["max_snapshot_age_seconds"]),
                timestamp(field(probe, "finished_at")) + dt.timedelta(seconds=config["max_snapshot_age_seconds"])),
            "cleanup lease proof is missing")


def verified_witnesses(directory, registration, plan):
    """Read the generated witnesses at their canonical, owner-private names."""
    config = registration["config"]
    run_id = config["run_id"]
    primary = config["primary_blob_endpoint"]
    binding = {
        "registration_sha256": hashlib.sha256(_encoded(registration)).hexdigest(),
        "plan_sha256": hashlib.sha256(_encoded(plan)).hexdigest(),
    }
    hashes = {}
    results = {}
    for phase, expected in RECEIPTS.items():
        raw = private_bytes(directory, f"{run_id}.{phase}.json", MAX_PRIVATE_BYTES)
        result = json_payload(raw)
        require(field(result, "result") == expected and field(result, "run_id") == run_id
                and field(result, "primary_endpoint") == primary and _encoded(result) == raw,
                "trial witness receipt scope or result differs")
        hashes[phase] = hashlib.sha256(raw).hexdigest()
        results[phase] = result
    before = results["cutoff-before"]
    if registration["version"] == 2:
        check_trial_observation(field(before, "trial_observation"))
        check_sibling_cleanup_guard(field(before, "sibling_cleanup_guard"), registration, plan,
                                    timestamp(field(before, "observed_at")))
    after = results["cutoff-after"]
    sibling = results["sibling-after"]
    require(field(sibling, "target_witness_sha256") ==
            {phase: hashes[phase] for phase in ("cutoff-before", "cutoff-after")},
            "target witness receipts changed after sibling validation")
    job = field(after, "cutoff_job")
    require(field(sibling, "binding") == binding and field(sibling, "cutoff_job") == job
            and field(sibling, "sibling") == "rockstream-g02-control-" + run_id.replace("-", "")[:8],
            "trial witness jobs or frozen plan differ")
    sibling_etag = field(sibling, "observation", "etag_sha256")
    require(isinstance(sibling_etag, str) and re.fullmatch(r"[0-9a-f]{64}", sibling_etag)
            and all(uuid_text(field(job, key)) for key in (
                "job_id", "delete_request_id", "delete_client_request_id", "verification_request_id",
            )), "trial witness lacks the expected cutoff job or sibling version")
    for phase, action, status in (
        (before, "write", 201), (before, "read", 200), (after, "read", 404), (after, "late_write", 404),
        (sibling, "observation", 200),
    ):
        record = field(phase, action)
        observed_status = field(record, "status")
        require(type(observed_status) is int and observed_status == status and uuid_text(field(record, "request_id"))
                and uuid_text(field(record, "client_request_id"))
                and (status != 404 or field(record, "container_not_found") is True),
                "trial witness lacks the expected provider response")
    scheduled = timestamp(registration["deadline"])
    validate_scheduled_job_name(field(job, "job_name"), field(plan, "blob", "link_id"), scheduled)
    start, end = (timestamp(field(job, key)) for key in ("start", "end"))
    prior, cutoff, control = (timestamp(field(result, "observed_at")) for result in (before, after, sibling))
    require(timestamp(registration["registered_at"]) <= prior < scheduled <= start
            and start + dt.timedelta(seconds=CUTOFF_SECONDS) < end <= cutoff < control
            and end < timestamp(field(plan, "blob", "expires")),
            "trial witness order differs")
    return binding, hashes, control


def verify_finalizer_observation(arm, ids, run_id, finalizer_job_name, scheduled, expiry, lifetime, now):
    require(field(arm, "result") == "finalizer_absence_observed",
            "typed ARM absence is inconclusive")
    group = ids["account"].split("/providers/", 1)[0]
    job = field(arm, "finalizer_job")
    account_error = field(arm, "account_lookup", "absence_code")
    require(field(arm, "evidence_scope") == "arm_absence_only" and field(arm, "run_id") == run_id
            and field(arm, "group_id") == group and field(arm, "account_id") == ids["account"]
            and field(job, "job_name") == finalizer_job_name and uuid_text(field(job, "job_id"))
            and field(arm, "group_lookup", "status") == 404
            and field(arm, "group_lookup", "absence_code") == "ResourceGroupNotFound"
            and field(arm, "account_lookup", "status") == 404
            and isinstance(account_error, str) and account_error in ABSENCE_CODES,
            "finalizer evidence scope or job differs")
    start, end = (timestamp(field(job, key)) for key in ("start", "end"))
    observed = timestamp(field(arm, "observed_at"))
    require(scheduled <= start < end < expiry and end <= observed <= now() < lifetime,
            "finalizer evidence order differs")
    return observed


def check_sibling_job(result, guard, control_observed, finalizer_start):
    job = field(guard, "sibling")
    scheduled, expires = (timestamp(field(job, key)) for key in ("starts", "expires"))
    link_id = field(job, "link_id")
    require(isinstance(link_id, str), "invalid sibling cleanup link")
    link = link_id.rsplit("/", 1)[-1]
    validate_scheduled_job_name(field(result, "job_name"), link, scheduled)
    start, end = (timestamp(field(result, key)) for key in ("start", "end"))
    require(uuid_text(field(result, "job_id"))
            and field(result, "source_sha256") == field(job, "source_sha256")
            and control_observed < start and scheduled <= start
            and start + dt.timedelta(seconds=CUTOFF_SECONDS) < end < min(expires, finalizer_start)
            and field(result, "result") == "sibling_absence_observed"
            and all(uuid_text(field(result, key)) for key in ("head_id", "list_id", "delete_id", "verify_id")),
            "scheduled sibling cleanup was not observed")


def observe_sibling_job(registration, plan, guard, sibling, job_name, control_observed, now):
    require(isinstance(sibling, dict), "sibling cleanup plan unavailable")
    config = registration["config"]
    _, _, account = job_scope(sibling, config["subscription_id"])
    checked = field(guard, "sibling")
    require(all(isinstance(field(checked, key), str) for key in
                ("automation_account_id", "runbook_id", "schedule_id", "link_id")), "invalid sibling cleanup job IDs")
    require(field(checked, "automation_account_id").casefold() == account.casefold()
            and field(checked, "runbook_id").casefold() == (account + "/runbooks/" + field(sibling, "runbook")).casefold()
            and field(checked, "schedule_id").casefold() == (account + "/schedules/" + field(sibling, "schedule")).casefold()
            and field(checked, "link_id").casefold() == (account + "/jobSchedules/" + field(sibling, "link_id")).casefold()
            and all(field(checked, key) == field(sibling, key) for key in ("principal_id", "source_sha256", "starts", "expires")),
            "sibling cleanup plan differs from the armed job")
    scheduled = timestamp(sibling["starts"])
    validate_scheduled_job_name(job_name, sibling["link_id"], scheduled)
    source = fetch(config["subscription_id"], account + "/jobs/" + job_name + "/runbookContent", raw=True)
    if source.lstrip().startswith(b'"') and not source.lstrip().startswith(b'"""'):
        source = json_payload(source)
        require(isinstance(source, str), "invalid executed sibling source")
        source = source.encode()
    if hashlib.sha256(source).hexdigest() != sibling["source_sha256"]:
        source += b"\n"
    require(hashlib.sha256(source).hexdigest() == sibling["source_sha256"], "executed sibling source differs")
    evidence, output = completed_job(config["subscription_id"], sibling, job_name, timestamp(sibling["starts"]),
                                     timestamp(sibling["expires"]), source, now(), minimum_seconds=CUTOFF_SECONDS)
    require(isinstance(output, dict) and set(output) == {"result", "head_id", "list_id", "delete_id", "verify_id"},
            "invalid sibling cleanup output")
    result = {**evidence, **output, "source_sha256": sibling["source_sha256"]}
    check_sibling_job(result, guard, control_observed, timestamp(plan["finalizer"]["starts"]))
    return result


def compose(registration_directory, run_id, plan, finalizer_job_name, now,
            sibling_plan=None, sibling_job_name=None):
    registration = read_registration(registration_directory, run_id)
    config = registration["config"]
    ids = validate_config(config)
    require(isinstance(plan, dict) and set(plan) == {"blob", "finalizer"}, "invalid trial plan")
    directory = pinned_directory(registration_directory)
    report_name = f"{run_id}.containment.json"
    try:
        info = os.fstat(directory)
        require((info.st_dev, info.st_ino) == (registration["directory_device"], registration["directory_inode"]),
                "registration directory changed")
        require(not os.path.lexists(os.path.join(registration_directory, report_name)), "containment already recorded")
        binding, hashes, sibling_observed = verified_witnesses(directory, registration, plan)
        sibling_result = None
        if registration["version"] == 2:
            before = json_payload(private_bytes(directory, f"{run_id}.cutoff-before.json", MAX_PRIVATE_BYTES))
            sibling_result = observe_sibling_job(registration, plan, field(before, "sibling_cleanup_guard"),
                                                  sibling_plan, sibling_job_name, sibling_observed, now)
        else:
            require(sibling_plan is None and sibling_job_name is None,
                    "unexpected sibling cleanup plan")
        finalizer = plan["finalizer"]
        scheduled = provider_minute(field(finalizer, "starts"))
        validate_scheduled_job_name(finalizer_job_name, field(finalizer, "link_id"), scheduled)
        expiry = timestamp(field(finalizer, "expires"))
        created = timestamp(field(finalizer, "group_created"))
        lifetime = created + dt.timedelta(hours=24)
        require(created <= timestamp(registration["created_at"]) and sibling_observed < scheduled < expiry < lifetime
                and scheduled < now() < lifetime, "finalizer verification window differs")

        arm = observe(config, finalizer, finalizer_job_name, now)
        observed = verify_finalizer_observation(arm, ids, run_id, finalizer_job_name, scheduled, expiry, lifetime, now)

        current = pinned_directory(registration_directory)
        try:
            latest = os.fstat(current)
            require((latest.st_dev, latest.st_ino) == (info.st_dev, info.st_ino), "registration directory changed")
        finally:
            os.close(current)
        composed = now()
        require(observed <= composed < lifetime, "containment receipt window elapsed")
        report = {
            "result": "containment_observed", "evidence_scope": "disposable_trial_containment",
            "run_id": run_id, "primary_endpoint": config["primary_blob_endpoint"], "binding": binding,
            "witness_sha256": hashes, "finalizer": arm, "observed_at": stamp(observed), "composed_at": stamp(composed),
        }
        if sibling_result is not None:
            report["sibling_cleanup"] = sibling_result
        payload = _encoded(report)
        require(len(payload) <= MAX_PRIVATE_BYTES, "containment receipt exceeds size limit")
        _create(directory, report_name, payload)
        return report
    finally:
        os.close(directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("registration_directory")
    parser.add_argument("run_id")
    parser.add_argument("owner_plan", help="the full owner plan used for the trial")
    parser.add_argument("finalizer_job_name", help="exact completed scheduled finalizer job resource name")
    parser.add_argument("--sibling-plan", help="private frozen sibling cleanup plan")
    parser.add_argument("--sibling-job-name", help="exact completed scheduled sibling job resource name")
    args = parser.parse_args()
    try:
        report = compose(args.registration_directory, args.run_id, load_json(args.owner_plan),
                         args.finalizer_job_name, lambda: dt.datetime.now(dt.timezone.utc),
                         load_json(args.sibling_plan) if args.sibling_plan else None,
                         args.sibling_job_name)
        result = {"result": report["result"]}
    except (Inconclusive, Refused) as error:
        result = {"result": "inconclusive", "reason": str(error)}
    except (OSError, ValueError, OverflowError):
        result = {"result": "inconclusive", "reason": "private trial evidence unavailable"}
    if valid_lease(args.run_id):
        result["run_id"] = args.run_id
    print(json.dumps(result, sort_keys=True))
    return 0 if result["result"] == "containment_observed" else 2


if __name__ == "__main__":
    sys.exit(main())
