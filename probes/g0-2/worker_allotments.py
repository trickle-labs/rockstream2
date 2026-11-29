"""Durable one-use worker allotments; this module never launches a worker."""

import hashlib
import json
import os
import stat

from azure_preflight import Inconclusive, require, unique_object
from journal_status import uuid4

MAX_U64 = 2**64 - 1
MAX_PLAN_BYTES = 32 * 1024
MAX_WORKERS = 16
PLAN_NAME = "worker-plan.json"


def _number(value):
    return type(value) is int and 0 <= value <= MAX_U64


def validate_plan(plan):
    require(isinstance(plan, dict) and type(plan.get("version")) is int and plan["version"] in (1, 2)
            and uuid4(plan.get("run_id")), "invalid run ID or version")
    plan_fields = {"version", "run_id", "max_attempts", "max_body_bytes", "workers"}
    worker_fields = {"id", "attempts", "body_bytes"}
    if plan["version"] == 2:
        plan_fields.add("max_response_bytes")
        worker_fields.add("response_bytes_per_attempt")
    require(set(plan) == plan_fields, "invalid worker plan")
    max_response_bytes = plan.get("max_response_bytes", 0)
    require(_number(plan["max_attempts"]) and _number(plan["max_body_bytes"])
            and _number(max_response_bytes), "invalid campaign limit")
    workers = plan["workers"]
    require(isinstance(workers, list) and 1 <= len(workers) <= MAX_WORKERS, "invalid worker count")
    attempts = body_bytes = response_bytes = 0
    ids = []
    for worker in workers:
        require(isinstance(worker, dict) and set(worker) == worker_fields, "invalid worker")
        response_per_attempt = worker.get("response_bytes_per_attempt", 0)
        require(uuid4(worker["id"]) and _number(worker["attempts"]) and _number(worker["body_bytes"])
                and _number(response_per_attempt), "invalid worker allotment")
        ids.append(worker["id"])
        attempts += worker["attempts"]
        body_bytes += worker["body_bytes"]
        response_bytes += worker["attempts"] * response_per_attempt
        require(attempts <= MAX_U64 and body_bytes <= MAX_U64 and response_bytes <= MAX_U64,
                "worker totals overflow")
    require(ids == sorted(set(ids)), "worker IDs must be unique and sorted")
    require(attempts <= plan["max_attempts"] and body_bytes <= plan["max_body_bytes"]
            and response_bytes <= max_response_bytes, "worker allotments exceed campaign limits")


def _encoded(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode("ascii")


def _directory(path):
    require(isinstance(path, str) and os.path.isabs(path) and os.path.normpath(path) == path, "invalid directory path")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    current = os.open("/", flags)
    try:
        for part in path.split("/")[1:]:
            require(part and part not in (".", ".."), "invalid directory component")
            info = os.fstat(current)
            require(info.st_uid in (0, os.geteuid()) and not (info.st_mode & 0o022 and not info.st_mode & stat.S_ISVTX), "untrusted parent directory")
            next_fd = os.open(part, flags, dir_fd=current)
            os.close(current)
            current = next_fd
        info = os.fstat(current)
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077, "directory is not private")
        return current
    except BaseException:
        os.close(current)
        raise


def _binding(path, fd):
    current = _directory(path)
    try:
        expected = os.fstat(fd)
        observed = os.fstat(current)
        require((expected.st_dev, expected.st_ino) == (observed.st_dev, observed.st_ino), "directory binding changed")
    finally:
        os.close(current)


def _create(fd, name, payload):
    handle = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
    try:
        remaining = memoryview(payload)
        while remaining:
            written = os.write(handle, remaining)
            require(written > 0, "short ticket write")
            remaining = remaining[written:]
        os.fsync(handle)
    finally:
        os.close(handle)
    os.fsync(fd)


def create_plan(directory, plan):
    """Write a frozen plan once to an empty dedicated private directory."""
    validate_plan(plan)
    payload = _encoded(plan)
    require(len(payload) <= MAX_PLAN_BYTES, "worker plan too large")
    try:
        fd = _directory(directory)
        try:
            _binding(directory, fd)
            with os.scandir(fd) as entries:
                require(next(entries, None) is None, "worker directory is not empty")
            _create(fd, PLAN_NAME, payload)
            _binding(directory, fd)
            info = os.fstat(fd)
            return {"plan_sha256": hashlib.sha256(payload).hexdigest(),
                    "directory_device": info.st_dev, "directory_inode": info.st_ino}
        finally:
            os.close(fd)
    except OSError:
        raise Inconclusive("worker plan could not be durably created") from None


def _validate_anchor(run_id, worker_id, anchor):
    require(uuid4(run_id) and uuid4(worker_id) and isinstance(anchor, dict)
            and set(anchor) == {"plan_sha256", "directory_device", "directory_inode"}
            and isinstance(anchor["plan_sha256"], str) and len(anchor["plan_sha256"]) == 64
            and all(c in "0123456789abcdef" for c in anchor["plan_sha256"])
            and _number(anchor["directory_device"]) and _number(anchor["directory_inode"]),
            "invalid run, worker or campaign anchor")


def mark_launch_intent(directory, run_id, worker_id, anchor):
    """Permanently consume the launch opportunity before reserving a worker."""
    _validate_anchor(run_id, worker_id, anchor)
    try:
        fd = _directory(directory)
        try:
            _binding(directory, fd)
            info = os.fstat(fd)
            require((info.st_dev, info.st_ino) == (anchor["directory_device"], anchor["directory_inode"]),
                    "worker directory differs from campaign anchor")
            record = {"version": 1, "run_id": run_id, "worker_id": worker_id,
                      "plan_sha256": anchor["plan_sha256"]}
            _create(fd, f"launch-{worker_id}.intent", _encoded(record))
            _binding(directory, fd)
        finally:
            os.close(fd)
    except OSError:
        raise Inconclusive("launch intent unavailable or already consumed") from None


def _read_plan(fd, run_id, anchor):
    info = os.fstat(fd)
    require((info.st_dev, info.st_ino) == (anchor["directory_device"], anchor["directory_inode"]),
            "worker directory differs from campaign anchor")
    plan_fd = os.open(PLAN_NAME, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    with os.fdopen(plan_fd, "rb") as source:
        info = os.fstat(source.fileno())
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.geteuid() and not info.st_mode & 0o077 and info.st_size <= MAX_PLAN_BYTES, "invalid worker plan file")
        payload = source.read(MAX_PLAN_BYTES + 1)
        after = os.stat(PLAN_NAME, dir_fd=fd, follow_symlinks=False)
        require((info.st_dev, info.st_ino, info.st_size, info.st_ctime_ns, info.st_nlink) ==
                (after.st_dev, after.st_ino, after.st_size, after.st_ctime_ns, after.st_nlink), "worker plan changed while reading")
    plan = json.loads(payload, object_pairs_hook=unique_object)
    validate_plan(plan)
    require(payload == _encoded(plan) and plan["run_id"] == run_id
            and hashlib.sha256(payload).hexdigest() == anchor["plan_sha256"], "worker plan changed or run mismatch")
    return plan


def read_plan(directory, run_id, worker_id, anchor):
    """Read the anchored plan without consuming a worker or writing tickets."""
    _validate_anchor(run_id, worker_id, anchor)
    try:
        fd = _directory(directory)
        try:
            _binding(directory, fd)
            plan = _read_plan(fd, run_id, anchor)
            _binding(directory, fd)
            return plan
        finally:
            os.close(fd)
    except (OSError, UnicodeError, ValueError, RecursionError):
        raise Inconclusive("worker plan unavailable") from None


def reserve_worker(directory, run_id, worker_id, anchor, *, single_v2_worker=False):
    """Reserve one predeclared worker once, without starting any process."""
    _validate_anchor(run_id, worker_id, anchor)
    expected_plan_sha256 = anchor["plan_sha256"]
    try:
        fd = _directory(directory)
        try:
            _binding(directory, fd)
            plan = _read_plan(fd, run_id, anchor)
            worker = next((item for item in plan["workers"] if item["id"] == worker_id), None)
            require(worker is not None, "worker is not predeclared")
            if single_v2_worker:
                require(plan["version"] == 2 and len(plan["workers"]) == 1
                        and all(worker[key] > 0 for key in ("attempts", "body_bytes", "response_bytes_per_attempt")),
                        "serialized workload requires one positive version-2 allotment")
            ticket = {"version": plan["version"], "run_id": run_id, "plan_sha256": expected_plan_sha256, "worker": worker}
            _binding(directory, fd)
            _create(fd, f"worker-{worker_id}.ticket", _encoded(ticket))
            _binding(directory, fd)
            return worker.copy()
        finally:
            os.close(fd)
    except (OSError, UnicodeError, ValueError, RecursionError):
        raise Inconclusive("worker reservation unavailable or already consumed") from None
