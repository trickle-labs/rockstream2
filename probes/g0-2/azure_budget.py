"""Validate owner-declared, bounded cost estimates for one Azure metadata worker.

Pure validation only: neither the declared amounts nor provider prices are
verified here. The caller must bind the frozen plan and budget to its launch.
"""

from azure_preflight import require
from worker_allotments import MAX_U64, _number, validate_plan

USD_LIMIT_MICRO = 25_000_000
# Blob delete/readback, ARM group/account checks and independent readbacks.
MIN_CLEANUP_ATTEMPTS = 8
# One complete suite needs 32 GETs and 43 PUTs, including the withheld PUT.
# The PUT bodies total at least 71 + 10 + 65 + 40 bytes. The final CAS root is 15 bytes.
MIN_METADATA = {"attempts": 75, "body_bytes": 186, "response_bytes_per_attempt": 15}
COMPONENTS = ("worker_requests", "cleanup_requests", "storage", "compute", "ingress", "egress", "other")


def _positive(value):
    return _number(value) and value > 0


def _add(left, right):
    result = left + right
    require(result <= MAX_U64, "budget arithmetic overflow")
    return result


def _multiply(left, right):
    result = left * right
    require(result <= MAX_U64, "budget arithmetic overflow")
    return result


def validate_serialized_budget(plan, budget):
    """Check one version-2 worker plus disjoint cleanup and frozen estimates.

    Dollar values are integral micro-USD upper estimates supplied by the owner.
    The exact inputs and the owner's pricing, resource and time assumptions
    must be retained and durably bound by the caller before use. The `other`
    component must include all previous spend or estimates in this campaign;
    the USD 25 allowance is not renewed per worker. This validator checks
    declared bounds, not real charges, identity, or actual cleanup execution.
    Eight cleanup attempts cover only the successful Blob and ARM disposal and
    independent readback sequence; retries, Automation and MSI tokens, and
    control-plane preflight and billing reads need separate cost headroom.
    """
    validate_plan(plan)
    require(plan["version"] == 2 and len(plan["workers"]) == 1, "single version-2 worker required")
    require(isinstance(budget, dict) and set(budget) == {
        "version", "run_id", "worker_id", "cleanup", "estimated_micro_usd"}
        and type(budget["version"]) is int and budget["version"] == 1,
        "invalid budget schema")
    worker = plan["workers"][0]
    require(budget["run_id"] == plan["run_id"] and budget["worker_id"] == worker["id"],
            "budget does not match worker plan")
    cleanup = budget["cleanup"]
    require(isinstance(cleanup, dict) and set(cleanup) == {"attempts", "body_bytes", "response_bytes"}
            and all(_positive(value) for value in cleanup.values())
            and cleanup["attempts"] >= MIN_CLEANUP_ATTEMPTS, "invalid cleanup allotment")
    require(all(worker[name] >= minimum for name, minimum in MIN_METADATA.items()),
            "worker allotment cannot complete the fixed metadata workload")
    worker_response = _multiply(worker["attempts"], worker["response_bytes_per_attempt"])
    require(_add(worker["attempts"], cleanup["attempts"]) <= plan["max_attempts"]
            and _add(worker["body_bytes"], cleanup["body_bytes"]) <= plan["max_body_bytes"]
            and _add(worker_response, cleanup["response_bytes"]) <= plan["max_response_bytes"],
            "worker and cleanup exceed campaign allotment")
    estimates = budget["estimated_micro_usd"]
    require(isinstance(estimates, dict) and set(estimates) == set(COMPONENTS)
            and all(_positive(estimates[name]) for name in COMPONENTS), "invalid cost components")
    total = 0
    for name in COMPONENTS:
        total = _add(total, estimates[name])
    require(total < USD_LIMIT_MICRO, "estimated campaign cost reaches authorization limit")
    return {"estimated_total_micro_usd": total, "worker_response_bytes": worker_response}
