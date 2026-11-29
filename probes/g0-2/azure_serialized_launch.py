"""Launch one approved serialized CAS measurement and retain its private output."""

import argparse
import datetime as dt
import hashlib
import io
import json
import os
import re
import stat
import sys
from types import SimpleNamespace

from azure_cutoff_witness import private_bytes
from azure_empty_group_watchdog import Refused
from azure_metadata_admission import issue_grant, prepare
from azure_preflight import Inconclusive, read_json, require
from journal_supervisor import supervise
from silo_smoke import validate_serialized
from watchdog_schedule import pinned_directory

MAX_INPUT = 65536
MAX_BINARY = 256 * 1024 * 1024
EVIDENCE_BYTES_PER_STREAM = 128 * 1024
FIELDS = {
    "registration_directory", "run_id", "plan", "trial_directory", "trial_run_id", "trial_plan",
    "currency", "timeout", "allocation_directory", "worker_id", "anchor", "budget", "journal_directory",
    "evidence_directory", "sas_file", "binary", "binary_sha256",
}


def binary_identity(path, expected_digest):
    require(isinstance(path, str) and os.path.isabs(path) and os.path.normpath(path) == path
            and isinstance(expected_digest, str) and re.fullmatch(r"[0-9a-f]{64}", expected_digest),
            "invalid pinned probe identity")
    parent, name = os.path.split(path)
    directory = pinned_directory(parent)
    try:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
        with os.fdopen(os.open(name, flags, dir_fd=directory), "rb") as source:
            before = os.fstat(source.fileno())
            require(stat.S_ISREG(before.st_mode) and before.st_uid == os.geteuid() and before.st_nlink == 1
                    and before.st_mode & 0o177 == 0o100 and 0 < before.st_size <= MAX_BINARY,
                    "probe must be a private executable")
            digest = hashlib.sha256()
            unread = before.st_size
            while unread:
                block = source.read(min(unread, 1024 * 1024))
                require(bool(block), "probe changed while reading")
                digest.update(block)
                unread -= len(block)
            after = os.stat(name, dir_fd=directory, follow_symlinks=False)
            def identity(info):
                return info.st_dev, info.st_ino, info.st_size, info.st_ctime_ns, info.st_mode
            require(not source.read(1) and identity(before) == identity(after)
                    and digest.hexdigest() == expected_digest, "probe binary differs from the frozen digest")
            return identity(before)
    finally:
        os.close(directory)


def launch(spec, now):
    require(isinstance(spec, dict) and set(spec) == FIELDS, "invalid serialized launch specification")
    binary = spec["binary"]
    expected = spec["binary_sha256"]
    original = binary_identity(binary, expected)
    prepared = prepare(
        spec["registration_directory"], spec["run_id"], spec["plan"],
        trial_directory=spec["trial_directory"], trial_run_id=spec["trial_run_id"],
        trial_plan=spec["trial_plan"], currency=spec["currency"], timeout=spec["timeout"],
        allocation_directory=spec["allocation_directory"], worker_id=spec["worker_id"],
        anchor=spec["anchor"], budget=spec["budget"], now=now,
    )
    require(binary_identity(binary, expected) == original, "probe binary changed after admission")
    packet = issue_grant(prepared, journal_directory=spec["journal_directory"], sas_file=spec["sas_file"],
                         binary_sha256=expected, budget=spec["budget"], now=now)
    expires_unix = json.loads(packet)["expires_unix"]

    def verify_executable():
        require(binary_identity(binary, expected) == original, "probe binary changed before launch")
        require(now().timestamp() < expires_unix, "worker handoff expired before launch")
    remaining = expires_unix - now().timestamp()
    require(0 < remaining <= spec["timeout"], "worker handoff expired before launch")
    result = supervise(
        spec["journal_directory"], spec["run_id"], [binary, "azure-serialized-worker"], remaining,
        evidence_directory=spec["evidence_directory"], evidence_limit=EVIDENCE_BYTES_PER_STREAM, handoff=packet,
        verify_executable=verify_executable,
    )
    result["measurement"] = {"state": "inconclusive"}
    if result["process"]["state"] == "exited" and result.get("evidence", {}).get("state") == "complete":
        try:
            directory = pinned_directory(spec["evidence_directory"])
            try:
                output = private_bytes(directory, "stdout.bin", EVIDENCE_BYTES_PER_STREAM)
            finally:
                os.close(directory)
            require(len(output) == result["evidence"]["stdout_bytes"], "worker evidence length changed")
            measurements = validate_serialized(SimpleNamespace(returncode=0, stdout=output))
            journal = result["journal"]
            minimum_writes = measurements["http"]["put"]["attempts"] + 1
            require(journal.get("state") == "unresolved"
                    and journal["attempts"] >= minimum_writes and journal["attempts"] == journal["unresolved"],
                    "worker journal does not cover all observed writes")
        except (AssertionError, Inconclusive, OSError):
            return result
        result["measurement"] = {"state": "observed", "stdout_sha256": hashlib.sha256(output).hexdigest()}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("spec", help="absolute path to the frozen owner-private launch specification")
    args = parser.parse_args()
    try:
        parent, name = os.path.split(args.spec)
        directory = pinned_directory(parent)
        try:
            spec = read_json(io.BytesIO(private_bytes(directory, name, MAX_INPUT)))
        finally:
            os.close(directory)
        result = launch(spec, lambda: dt.datetime.now(dt.timezone.utc))
    except (Inconclusive, Refused, OSError, ValueError, TypeError, OverflowError):
        result = {"process": {"state": "not_started"}, "result": "inconclusive"}
    print(json.dumps(result, sort_keys=True))
    return 0 if result.get("measurement", {}).get("state") == "observed" else 2


if __name__ == "__main__":
    sys.exit(main())
