#!/usr/bin/env python3
"""Register a fresh disposable target and run its separately scheduled worker."""

import argparse
import datetime as dt
import json
import math
import os
import re
import subprocess
import stat
import sys
import tempfile
import time
import uuid

from azure_preflight import (
    Inconclusive, capture, check, field, load_json, provider_timestamp, read_cli_json, require, timestamp, validate_config,
)
from disposable_watchdog import verify_cutoff

MAX_RECORD_BYTES = 65536
MARGIN_SECONDS = 120
CONFIG_FIELDS = {"subscription_id", "resource_group", "account", "container", "region", "kind",
                 "sku", "access_tier", "primary_blob_endpoint", "max_snapshot_age_seconds",
                 "cleanup", "settings", "run_id"}


def pinned_directory(path):
    require(isinstance(path, str) and os.path.isabs(path), "registration directory must be absolute")
    parts = path.split("/")[1:]
    require(all(part and part not in (".", "..") for part in parts), "invalid directory path")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    current = os.open("/", flags)
    try:
        for part in parts:
            parent = os.fstat(current)
            require(parent.st_uid in (0, os.geteuid()) and
                    (not parent.st_mode & 0o022 or parent.st_mode & stat.S_ISVTX), "untrusted directory parent")
            nxt = os.open(part, flags, dir_fd=current)
            os.close(current)
            current = nxt
        info = os.fstat(current)
        require(info.st_uid == os.geteuid() and not info.st_mode & 0o077, "registration directory must be private")
        return current
    except BaseException:
        os.close(current)
        raise


def valid_lease(value):
    try:
        lease = uuid.UUID(value) if isinstance(value, str) else None
    except ValueError:
        lease = None
    return lease is not None and lease.version == 4 and str(lease) == value


def register(directory, config, lease_id, deadline, now=None, *, trial_only=False):
    started = now if now is not None else dt.datetime.now(dt.timezone.utc)
    require(isinstance(config, dict) and set(config) == CONFIG_FIELDS, "invalid registration configuration")
    validate_config(config)
    require(config["cleanup"]["scope"] == "disposable-container", "disposable container required")
    require(valid_lease(lease_id), "invalid registered lease")
    deadline = timestamp(deadline)
    require(started < deadline, "deadline must be future")
    fd = pinned_directory(directory)
    try:
        # Capture performs read-only ARM GETs. Snapshot data never contains a credential.
        with tempfile.TemporaryDirectory(prefix=".g02-arm-", dir=directory) as tmp:
            snapshots = capture(config, os.path.join(tmp, "snapshot.json"))
            verified = dt.datetime.now(dt.timezone.utc) if now is None else now
            observation = check(config, snapshots, verified, trial_only=True) if trial_only else check(config, snapshots, verified)
            if trial_only:
                require(observation is not None, "trial-only registration requires unknown immutability")
            created = provider_timestamp(field(snapshots["account"]["resource"], "properties", "creationTime"))
            require(created < verified < deadline and
                    deadline <= created + dt.timedelta(hours=24, seconds=-MARGIN_SECONDS),
                    "deadline outside resource lifetime")
        info = os.fstat(fd)
        reopened = pinned_directory(directory)
        try:
            actual = os.fstat(reopened)
            require((actual.st_dev, actual.st_ino) == (info.st_dev, info.st_ino), "registration directory changed")
        finally:
            os.close(reopened)
        record = {"version": 1, "config": config, "lease_id": lease_id,
                  "created_at": created.isoformat().replace("+00:00", "Z"),
                  "registered_at": verified.isoformat().replace("+00:00", "Z"),
                  "deadline": deadline.isoformat().replace("+00:00", "Z"),
                  "directory_device": info.st_dev, "directory_inode": info.st_ino}
        if trial_only:
            record.update(version=2, trial_observation=observation)
        data = json.dumps(record, separators=(",", ":"), sort_keys=True).encode()
        require(len(data) <= MAX_RECORD_BYTES, "registration too large")
        name = config["run_id"] + ".json"
        output = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
        with os.fdopen(output, "wb") as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        os.fsync(fd)
        return {"result": "registered", "run_id": config["run_id"], "deadline": record["deadline"]}
    finally:
        os.close(fd)


def read_registration(directory, run_id):
    require(isinstance(run_id, str), "invalid run ID")
    try:
        parsed = uuid.UUID(run_id)
    except ValueError:
        raise Inconclusive("invalid run ID") from None
    require(parsed.version == 4 and str(parsed) == run_id, "invalid run ID")
    fd = pinned_directory(directory)
    try:
        info = os.fstat(fd)
        file_fd = os.open(run_id + ".json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        with os.fdopen(file_fd, "rb") as source:
            meta = os.fstat(source.fileno())
            require(stat.S_ISREG(meta.st_mode) and meta.st_uid == os.geteuid() and
                    meta.st_nlink == 1 and not meta.st_mode & 0o077 and meta.st_size <= MAX_RECORD_BYTES,
                    "invalid registration file")
            from azure_preflight import read_json
            record = read_json(source)
            after = os.stat(run_id + ".json", dir_fd=fd, follow_symlinks=False)
            require((meta.st_dev, meta.st_ino, meta.st_size, meta.st_ctime_ns, meta.st_nlink) ==
                    (after.st_dev, after.st_ino, after.st_size, after.st_ctime_ns, after.st_nlink),
                    "registration changed while reading")
        base_fields = {"version", "config", "lease_id", "created_at", "registered_at", "deadline", "directory_device", "directory_inode"}
        require(isinstance(record, dict) and type(record.get("version")) is int
                and ((record["version"] == 1 and set(record) == base_fields)
                     or (record["version"] == 2 and set(record) == base_fields | {"trial_observation"})) and
                (record["directory_device"], record["directory_inode"]) == (info.st_dev, info.st_ino),
                "invalid registration binding")
        if record["version"] == 2:
            observed = record["trial_observation"]
            require(isinstance(observed, dict) and set(observed) == {"status", "request_id", "client_request_id",
                    "container_immutability", "account_immutability"} and observed["status"] == 200
                    and observed["container_immutability"] is False and observed["account_immutability"] == "unknown"
                    and valid_lease(observed["client_request_id"])
                    and isinstance(observed["request_id"], str) and re.fullmatch(r"[0-9a-fA-F-]{36}", observed["request_id"]),
                    "invalid trial observation")
        config = record["config"]
        require(isinstance(config, dict) and set(config) == CONFIG_FIELDS, "invalid registered configuration")
        validate_config(config)
        require(config["run_id"] == run_id and config["cleanup"]["scope"] == "disposable-container"
                and valid_lease(record["lease_id"]), "invalid registered target")
        created, registered, deadline = (timestamp(record[key]) for key in ("created_at", "registered_at", "deadline"))
        require(created <= registered < deadline <= created + dt.timedelta(hours=24, seconds=-MARGIN_SECONDS),
                "invalid registered deadline")
        return record
    finally:
        os.close(fd)


def az_token():
    profile = os.environ.get("AZURE_CONFIG_DIR")
    fd = pinned_directory(profile)
    os.close(fd)
    try:
        result = read_cli_json(["az", "account", "get-access-token", "--resource", "https://storage.azure.com/", "--output", "json"])
    except (OSError, subprocess.SubprocessError):
        raise Inconclusive("watchdog credential unavailable") from None
    token = field(result, "accessToken")
    require(isinstance(token, str) and 0 < len(token) <= 16384
            and re.fullmatch(r"[A-Za-z0-9._~-]+", token), "invalid watchdog credential")
    return token


def execute(directory, run_id, *, credential=az_token, worker=verify_cutoff):
    registration = read_registration(directory, run_id)
    deadline = timestamp(registration["deadline"])
    remaining = max(0.0, (deadline - dt.datetime.now(dt.timezone.utc)).total_seconds())
    require(math.isfinite(remaining) and remaining <= 24 * 3600, "invalid schedule delay")
    stop = time.monotonic() + remaining
    while (delay := stop - time.monotonic()) > 0:
        time.sleep(min(delay, 10.0))
    # Deliberately do not repeat the now-stale snapshot check. This run's
    # immutable private registration and lease identify the originally armed target.
    return worker(registration["config"], registration["lease_id"], credential())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    arm = sub.add_parser("register")
    arm.add_argument("directory")
    arm.add_argument("config")
    arm.add_argument("deadline", help="UTC RFC 3339 deadline")
    arm.add_argument("--trial-only", action="store_true", help="record unknown account immutability for bounded containment trial")
    start = sub.add_parser("run")
    start.add_argument("directory")
    start.add_argument("run_id")
    args = parser.parse_args()
    try:
        if args.action == "register":
            result = register(args.directory, load_json(args.config), os.environ.get("ROCKSTREAM_G02_CONTAINER_LEASE_ID"), args.deadline, trial_only=args.trial_only)
        else:
            result = execute(args.directory, args.run_id)
    except (Inconclusive, OSError, ValueError, OverflowError):
        result = {"result": "inconclusive"}
    print(json.dumps(result, sort_keys=True))
    return 0 if result["result"] in ("registered", "container_cutoff_observed") else 2


if __name__ == "__main__":
    sys.exit(main())
