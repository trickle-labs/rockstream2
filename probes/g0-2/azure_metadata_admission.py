"""Verify owner evidence and reserve one admitted Azure probe run."""

import datetime as dt
import hashlib
import json
import os
import re
from dataclasses import dataclass, field as dataclass_field

from azure_budget import validate_serialized_budget
from azure_cleanup_authorization import observe_cleanup_authorization
from azure_containment_evidence import check_sibling_job, verified_witnesses, verify_finalizer_observation
from azure_cost_evidence import cost_query, observe as observe_cost
from azure_cutoff_witness import (
    MAX_PRIVATE_BYTES, capture_storage_registration, json_payload, load_sas, private_bytes,
    validate_scheduled_job_name,
)
from azure_preflight import (
    MAX_INPUT_BYTES, Inconclusive, check, field, require, timestamp, unique_object, validate_config,
)
from azure_schedule_readback import fetch, provider_minute, readback
from journal_status import MAX_FILE_BYTES, inspect as inspect_journal, journal_names
from watchdog_schedule import pinned_directory, read_registration
from worker_allotments import _create, _encoded, mark_launch_intent, read_plan, reserve_worker

PROFILE = ("region", "kind", "sku", "access_tier")
GRANT_BYTES = 4096
PREFLIGHT_BYTES = 2_004_096
MAX_LAYOUT_COPY_BYTES = 256 * 1024 * 1024
MIN_LAYOUT_ALLOTMENT = {"attempts": 88, "body_bytes": 1474, "response_bytes_per_attempt": 298}
HYBRID_CRASH_POINTS = ("after-cas", "mid-apply")
SYNTHETIC_CRASH_POINT = "synthetic-replay"
SYNTHETIC_CRASH_DIRECT_PUTS = 67
SYNTHETIC_CRASH_REPLAY_GETS = 5
SYNTHETIC_CRASH_RECOVERY_MIN_ATTEMPTS = 13
COLD_IDLE_SECONDS = 2
COLD_PREPARE_MIN_BYTES = 980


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
    if registration["version"] == 2:
        before = json_payload(private_bytes(directory, f"{run_id}.cutoff-before.json", MAX_PRIVATE_BYTES))
        check_sibling_job(field(receipt, "sibling_cleanup"), field(before, "sibling_cleanup_guard"), sibling, scheduled)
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


def require_layout_allotment(plan, worker_id):
    require(plan["version"] == 2 and len(plan["workers"]) == 1 and plan["workers"][0]["id"] == worker_id,
            "guarded layout requires one frozen version-2 worker")
    worker = plan["workers"][0]
    require(all(worker[name] >= minimum for name, minimum in MIN_LAYOUT_ALLOTMENT.items()),
            "worker allotment cannot complete the guarded layout workload")


def prepare(registration_directory, run_id, plan, *, trial_directory, trial_run_id, trial_plan,
            currency, timeout, allocation_directory, worker_id, anchor, budget, now, workload=None):
    """Verify scoped prior evidence and fresh live reads for the current owned target."""
    require(workload in (None, "layout"), "invalid preparation workload")
    require(type(timeout) is int and 0 < timeout <= 120, "invalid serialized worker time limit")
    require(len({os.path.realpath(path) for path in (trial_directory, registration_directory, allocation_directory)}) == 3,
            "trial, registration and allocation directories must be separate")
    worker_plan = read_plan(allocation_directory, run_id, worker_id, anchor)
    budget_check = validate_serialized_budget(worker_plan, budget)
    if workload == "layout":
        require_layout_allotment(worker_plan, worker_id)
    budget_sha256 = digest(_encoded(budget))
    require(worker_plan["workers"][0]["id"] == worker_id, "worker differs from frozen budget")
    owner_plan_sha256 = digest(_encoded(plan))
    trial = read_registration(trial_directory, trial_run_id)
    current = read_registration(registration_directory, run_id)
    if current["version"] == 2:
        require(trial["version"] == 2, "effective-container campaign requires a matching trial")
        require(budget["cleanup"]["attempts"] >= 10,
                "effective container checks require two additional request attempts")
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
        if current["version"] == 2:
            require(not any(os.path.lexists(os.path.join(registration_directory, f"{run_id}.cutoff-{phase}.intent"))
                            for phase in ("before", "after")), "consumed trial cannot admit campaign workers")
        snapshots = capture_storage_registration(registration_directory, current, now)
        jobs = readback(current, plan, now)
        authorization_started = now()
        authorization = observe_cleanup_authorization(right, plan)
        effective = None
        inventory = None
        if current["version"] == 2:
            account = validate_config(right)["account"]
            inventory_started = now()
            listed = fetch(right["subscription_id"], account + "/blobServices/default/containers",
                           "2025-08-01&%24include=deleted")
            entries = field(listed, "value")
            target = validate_config(right)["container"]
            require(isinstance(entries, list) and len(entries) == 1 and listed.get("nextLink") is None
                    and isinstance(field(entries[0], "id"), str)
                    and field(entries[0], "id").casefold() == target.casefold()
                    and field(entries[0], "name") == right["container"]
                    and isinstance(field(entries[0], "type"), str)
                    and field(entries[0], "type").casefold() ==
                    "microsoft.storage/storageaccounts/blobservices/containers"
                    and isinstance(field(entries[0], "properties"), dict)
                    and field(entries[0], "properties").get("deleted", False) is False,
                    "campaign account must contain only the target container")
            inventory = {"target": target, "observed_at": inventory_started.isoformat().replace("+00:00", "Z")}
            effective_started = now()
            effective = check(right, snapshots, effective_started, trial_only=True)
            if effective is None:
                effective = {"source": "arm", "account_immutability": False, "container_immutability": False}
            else:
                effective = {"source": "data-plane-head", **effective}
            effective = {**effective, "observed_at": effective_started.isoformat().replace("+00:00", "Z")}
        else:
            check(right, snapshots, now())
        freshness = dt.timedelta(seconds=right["max_snapshot_age_seconds"])
        deadline = min(timestamp(field(jobs, "valid_until")), timestamp(current["deadline"]), lifetime,
                       authorization_started + freshness,
                       *(timestamp(field(item, "captured_at")) + freshness for item in snapshots.values()))
        if inventory is not None:
            deadline = min(deadline, inventory_started + freshness, effective_started + freshness)
        require(field(jobs, "result") == "schedules_observed" and field(jobs, "run_id") == run_id
                and timestamp(field(jobs, "observed_at")) <= now()
                and now() + dt.timedelta(seconds=timeout) < deadline, "current cleanup observation is stale")
    finally:
        os.close(directory)
    evidence = {"storage": snapshots, "schedules": jobs, "cleanup_authorization": authorization}
    if inventory is not None:
        evidence.update(container_inventory=inventory, effective_container=effective)
    live_readback = _encoded(evidence)
    require(len(live_readback) <= MAX_INPUT_BYTES, "current preflight evidence exceeds size limit")
    return PreparedAdmission(
        registration_directory=registration_directory, run_id=run_id, registration_sha256=digest(_encoded(current)),
        owner_plan_sha256=owner_plan_sha256, deadline=deadline, lifetime=lifetime, timeout=timeout, containment_sha256=containment, cost_sha256=cost,
        budget_sha256=budget_sha256, estimated_total_micro_usd=budget_check["estimated_total_micro_usd"],
        allocation_directory=allocation_directory, worker_id=worker_id, plan_sha256=anchor["plan_sha256"],
        directory_device=anchor["directory_device"], directory_inode=anchor["directory_inode"],
        live_readback=live_readback,
    )


def layout_copy_options(copy, run_id):
    require(isinstance(copy, dict) and set(copy) == {"directory", "max_bytes"},
            "invalid layout copy allotment")
    directory, maximum = copy["directory"], copy["max_bytes"]
    require(isinstance(directory, str) and os.path.isabs(directory)
            and os.path.normpath(directory) == directory and os.path.basename(directory) == run_id,
            "copy claims directory must be named by the run UUID")
    require(type(maximum) is int and 0 < maximum <= MAX_LAYOUT_COPY_BYTES,
            "invalid layout logical copy byte cap")
    return directory, maximum


def pin_layout_copy(copy, run_id, other_directories):
    path, maximum = layout_copy_options(copy, run_id)
    require(os.path.realpath(path) not in set(map(os.path.realpath, other_directories)),
            "worker copy claims directory must be separate")
    directory = pinned_directory(path)
    try:
        with os.scandir(directory) as entries:
            require(next(entries, None) is None, "worker copy claims directory must be empty")
        info = os.fstat(directory)
        return {"directory": path, "device": info.st_dev, "inode": info.st_ino, "max_bytes": maximum}
    finally:
        os.close(directory)


def crash_version(crash):
    point = crash.get("point")
    return 9 if point == SYNTHETIC_CRASH_POINT else 5 if "point" in crash else 4


def crash_copy_key(version):
    return {5: "recover_copy", 9: "publish_copy"}.get(version)


def crash_options(crash, run_id):
    require(isinstance(crash, dict), "invalid crash launch allotment")
    keys = {"publish", "recover", "journal_directory", "evidence_directory"}
    version = crash_version(crash)
    copy_key = crash_copy_key(version)
    expected = keys | {"point", copy_key} if copy_key is not None else keys
    require(set(crash) == expected, "invalid crash launch allotment")
    if copy_key is not None:
        require(version == 9 or crash["point"] in HYBRID_CRASH_POINTS, "invalid crash point")
        layout_copy_options(crash[copy_key], run_id)
    for role in ("publish", "recover"):
        limits = crash[role]
        require(isinstance(limits, dict) and set(limits) == {"attempts", "body_bytes"}
                and all(type(value) is int and 0 < value < 2**64 for value in limits.values()),
                "invalid crash phase limits")
    if version == 9:
        # Publish has 67 direct PUTs and 37 GETs. Recovery has 7 GETs and 6 serial durable WAL writes.
        require(crash["publish"]["attempts"] >= SYNTHETIC_CRASH_DIRECT_PUTS + 37
                and crash["publish"]["body_bytes"] >= 1099
                and crash["recover"]["attempts"] >= SYNTHETIC_CRASH_RECOVERY_MIN_ATTEMPTS,
                "synthetic crash allotments cannot fit direct requests")
    for name in ("journal_directory", "evidence_directory"):
        path = crash[name]
        require(isinstance(path, str) and os.path.isabs(path) and os.path.normpath(path) == path,
                "invalid private crash directory")


def staged_plan_options(plan, *, cold=False):
    keys = {"write", "delta", "history"} | ({"copy"} if cold else set())
    require(isinstance(plan, dict) and set(plan) == keys, "invalid staged diagnostic plan")
    # Count only direct fixture operations, before SlateDB's own requests.
    minimums = (18, 1, 7) if cold else (133, 116, 5)
    for role, min_attempts in zip(("write", "delta", "history"), minimums):
        fields = {"attempts", "body_bytes"}
        if role != "write":
            fields |= {"journal_directory", "evidence_directory"}
        phase = plan[role]
        require(isinstance(phase, dict) and set(phase) == fields
                and all(type(phase[name]) is int and 0 < phase[name] < 2**64
                        for name in ("attempts", "body_bytes")), "invalid staged diagnostic phase limits")
        require(phase["attempts"] >= min_attempts, "staged diagnostic phase cannot fit minimum attempts")
        if role != "write":
            for name in ("journal_directory", "evidence_directory"):
                path = phase[name]
                require(isinstance(path, str) and os.path.isabs(path) and os.path.normpath(path) == path,
                        "invalid staged diagnostic phase directory")
    require(plan["write"]["body_bytes"] >= (COLD_PREPARE_MIN_BYTES if cold else 1154),
            "staged writer cannot fit direct publication bodies")


def synthetic_plan_options(plan):
    staged_plan_options(plan)


def cold_plan_options(plan, run_id, timeout):
    require(type(timeout) is int and 2 * COLD_IDLE_SECONDS < timeout <= 120, "cold deadline cannot fit both idle samples")
    staged_plan_options(plan, cold=True)
    copy = plan["copy"]
    require(isinstance(copy, dict) and set(copy) == {"directory", "max_bytes", "write_bytes", "history_bytes"},
            "invalid cold logical copy allotment")
    layout_copy_options({"directory": copy["directory"], "max_bytes": copy["max_bytes"]}, run_id)
    require(all(type(copy[name]) is int and 0 < copy[name] <= copy["max_bytes"]
                for name in ("write_bytes", "history_bytes"))
            and copy["write_bytes"] + copy["history_bytes"] <= copy["max_bytes"], "cold copy sublimits exceed aggregate")


def pin_cold_copy(copy, run_id, other_directories):
    binding = pin_layout_copy({name: copy[name] for name in ("directory", "max_bytes")}, run_id, other_directories)
    return {**binding, **{name: copy[name] for name in ("write_bytes", "history_bytes")}}


def pin_empty_journal(path):
    directory = pinned_directory(path)
    try:
        with os.scandir(directory) as entries:
            require(next(entries, None) is None, "worker journal directory must be empty")
        info = os.fstat(directory)
        return {"directory": path, "device": info.st_dev, "inode": info.st_ino}
    finally:
        os.close(directory)


def issue_grant(prepared, *, journal_directory, sas_file, binary_sha256, budget, now, copy=None, crash=None, synthetic=None, synthetic_plan=None, cold_plan=None):
    """Consume the run and worker and persist the exact preflight and grant."""
    require(isinstance(prepared, PreparedAdmission), "owner preparation unavailable")
    require(isinstance(binary_sha256, str) and re.fullmatch(r"[0-9a-f]{64}", binary_sha256)
            and digest(_encoded(budget)) == prepared.budget_sha256, "binary or frozen budget differs")
    allocation_directory, worker_id = prepared.allocation_directory, prepared.worker_id
    anchor = {"plan_sha256": prepared.plan_sha256, "directory_device": prepared.directory_device,
              "directory_inode": prepared.directory_inode}

    require(sum(option is not None for option in (copy, crash, synthetic, synthetic_plan, cold_plan)) <= 1,
            "worker modes must be separate")
    if copy is not None:
        require_layout_allotment(read_plan(allocation_directory, prepared.run_id, worker_id, anchor), worker_id)

    def check_current():
        current = read_registration(prepared.registration_directory, prepared.run_id)
        require(digest(_encoded(current)) == prepared.registration_sha256, "current registration changed")
        return current

    current = check_current()
    expires = now() + dt.timedelta(seconds=prepared.timeout)
    require(expires < prepared.deadline, "current cleanup observation expired")
    expires_unix = int(expires.timestamp())
    sas = load_sas(sas_file, now(), dt.datetime.fromtimestamp(expires_unix, dt.timezone.utc), prepared.lifetime)
    require(synthetic is None or synthetic == "paired-write", "invalid synthetic workload")
    with_directories = (prepared.registration_directory, allocation_directory, journal_directory)
    if synthetic is not None:
        plan = read_plan(allocation_directory, prepared.run_id, worker_id, anchor)
        # At least 99 direct PUTs and 34 direct verification GETs are mandatory.
        require(plan["workers"][0]["attempts"] >= 133, "synthetic workload cannot fit worker attempt allotment")
    staged_plan = cold_plan if cold_plan is not None else synthetic_plan
    staged_kind = "cold" if cold_plan is not None else "synthetic"
    if staged_plan is not None:
        if cold_plan is not None:
            cold_plan_options(cold_plan, prepared.run_id, prepared.timeout)
            require(expires_unix - now().timestamp() > 2 * COLD_IDLE_SECONDS, "cold deadline cannot fit both idle samples")
        else:
            synthetic_plan_options(synthetic_plan)
        plan = read_plan(allocation_directory, prepared.run_id, worker_id, anchor)
        limits = plan["workers"][0]
        require(all(sum(staged_plan[role][name] for role in ("write", "delta", "history")) <= limits[name]
                    for name in ("attempts", "body_bytes")), "staged diagnostic phases exceed worker allotment")
        with_directories += tuple(staged_plan[role][name] for role in ("delta", "history")
                                  for name in ("journal_directory", "evidence_directory"))
    if crash is not None:
        crash_options(crash, prepared.run_id)
        with_directories += (crash["journal_directory"], crash["evidence_directory"])
        plan = read_plan(allocation_directory, prepared.run_id, worker_id, anchor)
        limits = plan["workers"][0]
        require(all(crash["publish"][name] + crash["recover"][name] <= limits[name]
                    for name in ("attempts", "body_bytes")), "crash phases exceed worker allotment")
    require(len(set(map(os.path.realpath, with_directories))) == len(with_directories),
            "worker directories must be separate")
    publish_journal = pin_empty_journal(journal_directory)
    binding = {"version": 6, "synthetic": synthetic} if synthetic is not None else {}
    evidence_bindings = {}
    if staged_plan is not None:
        frozen_stages = {role: {name: staged_plan[role][name] for name in ("attempts", "body_bytes")}
                         for role in ("write", "delta", "history")}
        frozen_stages["write_journal"] = publish_journal
        for role in ("delta", "history"):
            frozen_stages[role + "_journal"] = pin_empty_journal(staged_plan[role]["journal_directory"])
            evidence_bindings[role] = pin_empty_journal(staged_plan[role]["evidence_directory"])
        binding = {"version": 8 if cold_plan is not None else 7, staged_kind + "_plan": frozen_stages}
        if cold_plan is not None:
            copy_exclusions = (*with_directories, os.path.dirname(sas_file))
            binding["cold_copy"] = pin_cold_copy(cold_plan["copy"], prepared.run_id, copy_exclusions)
    if copy is not None:
        binding = {"version": 3, "copy": pin_layout_copy(copy, prepared.run_id, with_directories)}
    if crash is not None:
        version = crash_version(crash)
        crash_copy = crash_copy_key(version)
        frozen_crash = {
            "publish": crash["publish"], "recover": crash["recover"],
            "publish_journal": publish_journal,
            "recover_journal": pin_empty_journal(crash["journal_directory"]),
        }
        if crash_copy is not None:
            copy_exclusions = (*with_directories, os.path.dirname(sas_file))
            frozen_crash["point"] = crash["point"]
            frozen_crash[crash_copy] = pin_layout_copy(crash[crash_copy], prepared.run_id, copy_exclusions)
        binding = {"version": version, "crash": frozen_crash}
    record = _encoded({
        **binding,
        "run_id": prepared.run_id, "worker_id": worker_id, "binary_sha256": binary_sha256,
        "plan_sha256": prepared.plan_sha256, "owner_plan_sha256": prepared.owner_plan_sha256,
        "registration_sha256": prepared.registration_sha256, "budget": budget, "budget_sha256": prepared.budget_sha256,
        "estimated_total_micro_usd": prepared.estimated_total_micro_usd,
        "containment_sha256": prepared.containment_sha256, "cost_sha256": prepared.cost_sha256,
        "readback": json_payload(prepared.live_readback),
    })
    require(len(record) <= PREFLIGHT_BYTES, "launch evidence exceeds the record limit")

    allocations = pinned_directory(allocation_directory)
    try:
        metadata = os.fstat(allocations)
        require((metadata.st_dev, metadata.st_ino) == (anchor["directory_device"], anchor["directory_inode"]),
                "worker directory differs from campaign anchor")
        registration = pinned_directory(prepared.registration_directory)
        try:
            registration_identity(registration, current)
            try:
                _create(registration, f"{prepared.run_id}.serialized.intent", _encoded({
                    "version": 1, "run_id": prepared.run_id, "worker_id": worker_id, **anchor,
                }))
            except OSError:
                raise Inconclusive("serialized run intent unavailable or already consumed") from None
        finally:
            os.close(registration)
        mark_launch_intent(allocation_directory, prepared.run_id, worker_id, anchor)
        reserve_worker(allocation_directory, prepared.run_id, worker_id, anchor, single_v2_worker=True)
        check_current()
        if copy is not None:
            require(pin_layout_copy(copy, prepared.run_id, with_directories) == binding["copy"],
                    "worker copy claims directory changed")
        if staged_plan is not None:
            require(pin_empty_journal(journal_directory) == publish_journal
                    and all(pin_empty_journal(staged_plan[role]["journal_directory"]) == frozen_stages[role + "_journal"]
                            and pin_empty_journal(staged_plan[role]["evidence_directory"]) == evidence_bindings[role]
                            for role in ("delta", "history")), "staged diagnostic directory changed")
            if cold_plan is not None:
                require(pin_cold_copy(cold_plan["copy"], prepared.run_id, copy_exclusions) == binding["cold_copy"],
                        "cold copy claims directory changed")
        if crash is not None:
            require(pin_empty_journal(journal_directory) == publish_journal
                    and pin_empty_journal(crash["journal_directory"]) == binding["crash"]["recover_journal"],
                    "worker crash journal directory changed")
            if crash_copy is not None:
                require(pin_layout_copy(crash[crash_copy], prepared.run_id, copy_exclusions)
                        == frozen_crash[crash_copy], "crash copy claims directory changed")
        require(now().timestamp() < expires_unix, "worker grant expired before publication")
        payload = _encoded({
            "version": 2, **binding, **({"role": "publish"} if crash is not None else {}),
            **({staged_kind + "_role": "write"} if staged_plan is not None else {}),
            "run_id": prepared.run_id, "worker_id": worker_id, **anchor,
            "allocation_directory": allocation_directory, "journal_directory": journal_directory,
            "journal_device": publish_journal["device"], "journal_inode": publish_journal["inode"],
            "sas_file": sas_file,
            "sas_sha256": digest(sas), "preflight_sha256": digest(record), "expires_unix": expires_unix,
        })
        require(len(payload) <= GRANT_BYTES, "worker grant exceeds size limit")
        _create(allocations, f"launch-{worker_id}.preflight.json", record)
        require(now().timestamp() < expires_unix, "worker grant expired before publication")
        _create(allocations, f"grant-{worker_id}.json", payload)
    finally:
        os.close(allocations)
    return payload


def seal_crash_recovery(packet, observed, ready, now):
    """Persist the successor handoff only for this supervisor's verified kill."""
    grant = json_payload(packet)
    worker_id = grant["worker_id"]
    journal = observed["journal"]
    require(grant["version"] in (4, 5, 9) and grant["role"] == "publish"
            and observed["process"] == {"state": "killed_at_ready", "returncode": -9}
            and observed.get("evidence", {}).get("state") == "complete"
            and ready == b"READY\n" and observed["evidence"]["stdout_bytes"] == len(ready)
            and journal.get("state") == "unresolved" and journal["files"] == 1
            and 0 < journal["attempts"] == journal["unresolved"] <= grant["crash"]["publish"]["attempts"]
            and re.fullmatch(r"[0-9a-f]{64}", journal.get("journal_sha256", "")),
            "publisher kill evidence did not verify")
    directory = pinned_directory(grant["allocation_directory"])
    try:
        meta = os.fstat(directory)
        require((meta.st_dev, meta.st_ino) == (grant["directory_device"], grant["directory_inode"])
                and private_bytes(directory, f"grant-{worker_id}.json", GRANT_BYTES) == packet,
                "publisher handoff changed")
        next_journal = grant["crash"]["recover_journal"]
        require(pin_empty_journal(next_journal["directory"]) == next_journal,
                "recovery journal directory changed")
        if grant["version"] == 5:
            frozen_copy = grant["crash"]["recover_copy"]
            settings = {name: frozen_copy[name] for name in ("directory", "max_bytes")}
            require(grant["crash"]["point"] in HYBRID_CRASH_POINTS
                    and pin_layout_copy(settings, grant["run_id"], (
                        grant["allocation_directory"], grant["journal_directory"],
                        next_journal["directory"], os.path.dirname(grant["sas_file"]),
                    )) == frozen_copy, "recovery copy claims directory changed")
        if grant["version"] == 9:
            crash = grant["crash"]
            require(crash.get("point") == SYNTHETIC_CRASH_POINT and "recover_copy" not in crash,
                    "invalid synthetic replay crash handoff")
            require(journal["attempts"] >= SYNTHETIC_CRASH_DIRECT_PUTS,
                    "publisher journal lacks direct synthetic writes")
            copy = crash["publish_copy"]
            claims = pinned_directory(copy["directory"])
            try:
                info = os.fstat(claims)
                require((info.st_dev, info.st_ino) == (copy["device"], copy["inode"]),
                        "publisher copy claims directory changed")
            finally:
                os.close(claims)
            publish = crash["publish_journal"]
            writer = pinned_directory(publish["directory"])
            try:
                info = os.fstat(writer)
                require((info.st_dev, info.st_ino) == (publish["device"], publish["inode"]),
                        "publisher journal directory changed")
                counts = inspect_journal(writer, grant["run_id"])
                require(all(counts[name] == journal[name] for name in ("files", "attempts", "unresolved")),
                        "publisher journal changed")
                [name] = journal_names(writer, grant["run_id"])
                require(digest(private_bytes(writer, name, MAX_FILE_BYTES)) == journal["journal_sha256"],
                        "publisher journal changed")
            finally:
                os.close(writer)
        proof = _encoded({"version": 1, "run_id": grant["run_id"], "worker_id": worker_id, "returncode": -9,
                          "ready_sha256": digest(ready), "writer_grant_sha256": digest(packet),
                          "journal_sha256": journal["journal_sha256"]})
        recovery = _encoded({**grant, "role": "recover", "proof_sha256": digest(proof),
                             "journal_directory": next_journal["directory"],
                             "journal_device": next_journal["device"], "journal_inode": next_journal["inode"]})
        require(len(recovery) <= GRANT_BYTES and now().timestamp() < grant["expires_unix"],
                "recovery handoff expired or exceeds size limit")
        _create(directory, f"crash-proof-{worker_id}.json", proof)
        require(now().timestamp() < grant["expires_unix"], "recovery handoff expired")
        _create(directory, f"recovery-{worker_id}.json", recovery)
        return recovery
    finally:
        os.close(directory)


def seal_synthetic_readers(packet, observed, stdout, now):
    return seal_staged_readers(packet, observed, stdout, now, kind="synthetic")


def seal_cold_readers(packet, observed, stdout, now):
    return seal_staged_readers(packet, observed, stdout, now, kind="cold")


def seal_staged_readers(packet, observed, stdout, now, *, kind):
    """Seal two one-use reader grants after a verified clean writer result.

    The caller must first validate the writer transcript and its frozen quota.
    """
    grant = json_payload(packet)
    cold = kind == "cold"
    role_key = kind + "_role"
    excluded = {"role", "copy", "crash", "synthetic", "proof_sha256"}
    excluded |= {"synthetic_role", "synthetic_plan"} if cold else {"cold_role", "cold_plan", "cold_copy"}
    require(isinstance(grant, dict) and grant.get("version") == (8 if cold else 7) and grant.get(role_key) == "write"
            and ("cold_copy" in grant) == cold and not excluded.intersection(grant)
            and isinstance(stdout, bytes) and 0 < len(stdout) <= 16384,
            "invalid staged writer handoff")
    plan = field(grant, kind + "_plan")
    journal = field(observed, "journal")
    evidence = field(observed, "evidence")
    require(field(observed, "process") == {"state": "exited", "returncode": 0}
            and field(evidence, "state") == "complete" and field(evidence, "stdout_bytes") == len(stdout)
            and field(journal, "state") == "unresolved" and field(journal, "files") == 1
            and type(field(journal, "attempts")) is int
            and 0 < journal["attempts"] == field(journal, "unresolved") <= field(plan, "write", "attempts")
            and isinstance(journal.get("journal_sha256"), str)
            and re.fullmatch(r"[0-9a-f]{64}", journal["journal_sha256"]),
            "staged writer evidence did not verify")
    directory = pinned_directory(field(grant, "allocation_directory"))
    try:
        meta = os.fstat(directory)
        require((meta.st_dev, meta.st_ino) == (field(grant, "directory_device"), field(grant, "directory_inode"))
                and private_bytes(directory, f"grant-{grant['worker_id']}.json", GRANT_BYTES) == packet,
                "staged writer handoff changed")
        writer_binding = field(plan, "write_journal")
        writer = pinned_directory(field(writer_binding, "directory"))
        try:
            info = os.fstat(writer)
            require((info.st_dev, info.st_ino) == (field(writer_binding, "device"), field(writer_binding, "inode")),
                    "staged writer journal changed")
            counts = inspect_journal(writer, grant["run_id"])
            require(all(counts[name] == journal[name] for name in ("files", "attempts", "unresolved")),
                    "staged writer journal changed")
            [name] = journal_names(writer, grant["run_id"])
            require(digest(private_bytes(writer, name, MAX_FILE_BYTES)) == journal["journal_sha256"],
                    "staged writer journal changed")
        finally:
            os.close(writer)
        for role in ("delta", "history"):
            expected = field(plan, role + "_journal")
            require(pin_empty_journal(field(expected, "directory")) == expected,
                    "staged reader journal changed")
        if cold:
            copy = field(grant, "cold_copy")
            claims = pinned_directory(field(copy, "directory"))
            try:
                info = os.fstat(claims)
                require((info.st_dev, info.st_ino) == (field(copy, "device"), field(copy, "inode")),
                        "cold copy claims directory changed")
            finally:
                os.close(claims)
        proof = _encoded({"version": 1, "run_id": grant["run_id"], "worker_id": grant["worker_id"],
                          "returncode": 0, "stdout_sha256": digest(stdout), "writer_grant_sha256": digest(packet),
                          "journal_sha256": journal["journal_sha256"]})
        readers = {}
        for role in ("delta", "history"):
            binding = plan[role + "_journal"]
            readers[role] = _encoded({**grant, role_key: role, "proof_sha256": digest(proof),
                                      "journal_directory": binding["directory"],
                                      "journal_device": binding["device"], "journal_inode": binding["inode"]})
            require(len(readers[role]) <= GRANT_BYTES, "staged reader handoff exceeds size limit")
        require(now().timestamp() < grant["expires_unix"], "staged reader handoff expired")
        _create(directory, f"{kind}-proof-{grant['worker_id']}.json", proof)
        for role in ("delta", "history"):
            require(now().timestamp() < grant["expires_unix"], "staged reader handoff expired")
            _create(directory, f"{kind}-{role}-{grant['worker_id']}.json", readers[role])
        return readers
    finally:
        os.close(directory)
