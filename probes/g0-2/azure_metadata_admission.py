"""Owner-side evidence verification and a one-use grant for one serialized worker."""

import datetime as dt
import hashlib
import json
import os
import re
from dataclasses import dataclass, field as dataclass_field

from azure_budget import validate_serialized_budget
from azure_containment_evidence import verified_witnesses, verify_finalizer_observation
from azure_cost_evidence import cost_query, observe as observe_cost
from azure_cutoff_witness import (
    MAX_PRIVATE_BYTES, capture_storage_registration, json_payload, load_sas, private_bytes,
    validate_scheduled_job_name,
)
from azure_preflight import (
    MAX_INPUT_BYTES, Inconclusive, check, field, require, timestamp, unique_object, validate_config,
)
from azure_schedule_readback import provider_minute, readback
from watchdog_schedule import pinned_directory, read_registration
from worker_allotments import _create, _encoded, mark_launch_intent, read_plan, reserve_worker

PROFILE = ("region", "kind", "sku", "access_tier")
GRANT_BYTES = 4096


def digest(payload):
    return hashlib.sha256(payload).hexdigest()


@dataclass(frozen=True)
class PreparedAdmission:
    registration_directory: str
    run_id: str
    registration_sha256: str
    owner_plan_sha256: str
    deadline: dt.datetime
    lifetime: dt.datetime
    timeout: int
    containment_sha256: str
    cost_sha256: str
    budget_sha256: str
    estimated_total_micro_usd: int
    allocation_directory: str
    worker_id: str
    plan_sha256: str
    directory_device: int
    directory_inode: int
    live_readback: bytes = dataclass_field(repr=False)


def historical_cost(directory, config, first, last, after, now, currency):
    require(isinstance(currency, str) and re.fullmatch("[A-Z]{3}", currency), "invalid owner cost currency")
    raw = private_bytes(directory, f"{config['run_id']}.storage-cost.json", 2 * MAX_INPUT_BYTES)
    try:
        evidence = json.loads(raw, object_pairs_hook=unique_object)
    except (ValueError, UnicodeError, RecursionError):
        raise Inconclusive("invalid historical cost receipt") from None
    ids, scope, url, request = cost_query(config, first, last, owner_subscription_history=True)
    require(isinstance(evidence, dict) and set(evidence) == {"started_at", "url", "request", "response", "status"}
            and evidence["url"] == url and evidence["request"] == request
            and evidence["status"] == {"result": "cost_rows_observed"}
            and after <= timestamp(evidence["started_at"]) <= now(), "historical cost scope or dates differ")
    observe_cost(scope, evidence["response"], first, last, resource_group=config["resource_group"],
                 account=ids["account"], expected_currency=currency)
    return digest(raw)


def prior_evidence(directory, registration, plan, now, currency):
    config = registration["config"]
    run_id = config["run_id"]
    raw = private_bytes(directory, f"{run_id}.containment.json", MAX_PRIVATE_BYTES)
    receipt = json_payload(raw)
    require(isinstance(receipt, dict) and receipt.get("result") == "containment_observed"
            and receipt.get("evidence_scope") == "disposable_trial_containment" and receipt.get("run_id") == run_id
            and receipt.get("primary_endpoint") == config["primary_blob_endpoint"] and _encoded(receipt) == raw,
            "prior containment receipt scope or result differs")
    binding, hashes, sibling = verified_witnesses(directory, registration, plan)
    require(field(receipt, "binding") == binding and field(receipt, "witness_sha256") == hashes,
            "prior containment does not bind the canonical witnesses")
    finalizer = field(plan, "finalizer")
    scheduled = provider_minute(field(finalizer, "starts"))
    expiry = timestamp(field(finalizer, "expires"))
    created = timestamp(field(finalizer, "group_created"))
    lifetime = created + dt.timedelta(hours=24)
    require(created <= timestamp(registration["created_at"]) and sibling < scheduled < expiry < lifetime,
            "prior containment timing differs")
    arm = field(receipt, "finalizer")
    job_name = field(arm, "finalizer_job", "job_name")
    validate_scheduled_job_name(job_name, field(finalizer, "link_id"), scheduled)
    composed = timestamp(field(receipt, "composed_at"))
    require(composed < lifetime and composed <= now(), "prior containment observation timing differs")
    observed = verify_finalizer_observation(arm, validate_config(config), run_id, job_name,
                                             scheduled, expiry, lifetime, lambda: composed)
    require(timestamp(field(receipt, "observed_at")) == observed, "prior containment observation timing differs")
    billing = historical_cost(directory, config, created.date(), observed.date(), composed, now, currency)
    return digest(raw), billing


def registration_identity(directory, registration):
    info = os.fstat(directory)
    require((info.st_dev, info.st_ino) == (registration["directory_device"], registration["directory_inode"]),
            "registration directory changed")


def prepare(registration_directory, run_id, plan, *, trial_directory, trial_run_id, trial_plan,
            currency, timeout, allocation_directory, worker_id, anchor, budget, now):
    """Verify scoped prior evidence and fresh live reads for the current owned target."""
    require(type(timeout) is int and 0 < timeout <= 120, "invalid serialized worker time limit")
    require(len({os.path.realpath(path) for path in (trial_directory, registration_directory, allocation_directory)}) == 3,
            "trial, registration and allocation directories must be separate")
    worker_plan = read_plan(allocation_directory, run_id, worker_id, anchor)
    budget_check = validate_serialized_budget(worker_plan, budget)
    budget_sha256 = digest(_encoded(budget))
    require(worker_plan["workers"][0]["id"] == worker_id, "worker differs from frozen budget")
    owner_plan_sha256 = digest(_encoded(plan))
    trial = read_registration(trial_directory, trial_run_id)
    current = read_registration(registration_directory, run_id)
    left, right = trial["config"], current["config"]
    require(trial_run_id != run_id and left["account"] != right["account"]
            and left["subscription_id"].lower() == right["subscription_id"].lower()
            and all(left[key] == right[key] for key in PROFILE), "trial and current provider scope differs")
    previous_directory = pinned_directory(trial_directory)
    try:
        registration_identity(previous_directory, trial)
        containment, cost = prior_evidence(previous_directory, trial, trial_plan, now, currency)
    finally:
        os.close(previous_directory)
    lifetime = timestamp(field(plan, "finalizer", "group_created")) + dt.timedelta(hours=24)
    directory = pinned_directory(registration_directory)
    try:
        registration_identity(directory, current)
        snapshots = capture_storage_registration(registration_directory, current, now)
        jobs = readback(current, plan, now)
        check(right, snapshots, now())
        freshness = dt.timedelta(seconds=right["max_snapshot_age_seconds"])
        deadline = min(timestamp(field(jobs, "valid_until")), timestamp(current["deadline"]), lifetime,
                       *(timestamp(field(item, "captured_at")) + freshness for item in snapshots.values()))
        require(field(jobs, "result") == "schedules_observed" and field(jobs, "run_id") == run_id
                and timestamp(field(jobs, "observed_at")) <= now()
                and now() + dt.timedelta(seconds=timeout) < deadline, "current cleanup observation is stale")
    finally:
        os.close(directory)
    live_readback = _encoded({"storage": snapshots, "schedules": jobs})
    require(len(live_readback) <= 2 * MAX_INPUT_BYTES, "current preflight evidence exceeds size limit")
    return PreparedAdmission(
        registration_directory=registration_directory, run_id=run_id, registration_sha256=digest(_encoded(current)),
        owner_plan_sha256=owner_plan_sha256, deadline=deadline, lifetime=lifetime, timeout=timeout, containment_sha256=containment, cost_sha256=cost,
        budget_sha256=budget_sha256, estimated_total_micro_usd=budget_check["estimated_total_micro_usd"],
        allocation_directory=allocation_directory, worker_id=worker_id, plan_sha256=anchor["plan_sha256"],
        directory_device=anchor["directory_device"], directory_inode=anchor["directory_inode"],
        live_readback=live_readback,
    )


def issue_grant(prepared, *, journal_directory, sas_file, now):
    """Persist the exact one-use grant after the owner has confirmed the campaign prerequisites."""
    def check_current():
        current = read_registration(prepared.registration_directory, prepared.run_id)
        require(digest(_encoded(current)) == prepared.registration_sha256, "current registration changed")
    require(isinstance(prepared, PreparedAdmission), "owner preparation unavailable")
    allocation_directory, worker_id = prepared.allocation_directory, prepared.worker_id
    anchor = {"plan_sha256": prepared.plan_sha256, "directory_device": prepared.directory_device,
              "directory_inode": prepared.directory_inode}
    check_current()
    duration = dt.timedelta(seconds=prepared.timeout)
    expires = now() + duration
    require(expires < prepared.deadline, "current cleanup observation expired")
    expires_unix = int(expires.timestamp())
    sas = load_sas(sas_file, now(), dt.datetime.fromtimestamp(expires_unix, dt.timezone.utc), prepared.lifetime)
    with_directories = (prepared.registration_directory, allocation_directory, journal_directory)
    require(len(set(map(os.path.realpath, with_directories))) == len(with_directories),
            "worker directories must be separate")
    journal = pinned_directory(journal_directory)
    try:
        with os.scandir(journal) as entries:
            require(next(entries, None) is None, "worker journal directory must be empty")
    finally:
        os.close(journal)

    mark_launch_intent(allocation_directory, prepared.run_id, worker_id, anchor)
    reserve_worker(allocation_directory, prepared.run_id, worker_id, anchor, single_v2_worker=True)
    check_current()
    require(now().timestamp() < expires_unix, "worker grant expired before publication")
    directory = pinned_directory(allocation_directory)
    try:
        info = os.fstat(directory)
        require((info.st_dev, info.st_ino) == (anchor["directory_device"], anchor["directory_inode"]),
                "worker directory differs from campaign anchor")
        payload = _encoded({
            "version": 1, "run_id": prepared.run_id, "worker_id": worker_id, "plan_sha256": anchor["plan_sha256"],
            "allocation_directory": allocation_directory, "directory_device": info.st_dev, "directory_inode": info.st_ino,
            "journal_directory": journal_directory, "sas_file": sas_file, "sas_sha256": digest(sas),
            "expires_unix": expires_unix,
        })
        require(len(payload) <= GRANT_BYTES, "worker grant exceeds size limit")
        _create(directory, f"grant-{worker_id}.json", payload)
    finally:
        os.close(directory)
    return payload
