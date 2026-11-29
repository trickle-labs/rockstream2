"""Validate the Azure mutation journal from a directory pinned by the supervisor."""

import json
import os
import re
import stat
import uuid

from azure_preflight import Inconclusive, require, unique_object

MAX_FILES = 16
MAX_FILE_BYTES = 8 * 1024 * 1024
MAX_LINE_BYTES = 1024
TERMINAL_STATUS = {200, 201, 204, 400, 401, 403, 404, 409, 412, 413, 415, 422}


def uuid4(value):
    if not isinstance(value, str):
        return False
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        return False
    return parsed.version == 4 and str(parsed) == value


def journal_names(directory_fd, run_id):
    names = set()
    with os.scandir(directory_fd) as entries:
        for entry in entries:
            name = entry.name
            require(len(names) < MAX_FILES, "too many journal files")
            require(name.startswith(run_id + "-") and name.endswith(".jsonl")
                    and uuid4(name[len(run_id) + 1:-6]), "unexpected journal entry")
            names.add(name)
    require(names, "missing writer journal")
    return names


def record(source):
    line = source.readline(MAX_LINE_BYTES + 1)
    if not line:
        return None
    require(len(line) <= MAX_LINE_BYTES and line.endswith(b"\n"), "partial or overlong journal record")
    value = json.loads(line, object_pairs_hook=unique_object)
    require(isinstance(value, dict) and type(value.get("version")) is int
            and value["version"] == 1, "unsupported journal record")
    return value


def inspect_file(directory_fd, name, run_id):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
    with os.fdopen(fd, "rb") as source:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                and before.st_uid == os.geteuid() and not before.st_mode & 0o077,
                "journal file must be a private regular file")
        require(before.st_size <= MAX_FILE_BYTES, "journal file exceeds size cap")
        require(record(source) == {"version": 1, "event": "run", "run_id": run_id},
                "journal run header mismatch")
        attempts = {}
        while (row := record(source)) is not None:
            require(source.tell() <= before.st_size, "journal grew during inspection")
            attempt_id = row.get("id")
            require(uuid4(attempt_id), "invalid attempt ID")
            kind = row.get("event")
            if kind == "dispatch":
                require(set(row) == {"version", "event", "id", "method", "path_sha256", "body_bytes"}
                        and row["method"] in ("PUT", "POST", "PATCH", "DELETE")
                        and isinstance(row["path_sha256"], str)
                        and re.fullmatch(r"[0-9a-f]{64}", row["path_sha256"])
                        and type(row["body_bytes"]) is int and 0 <= row["body_bytes"] < 2**64
                        and attempt_id not in attempts, "invalid or repeated dispatch")
                attempts[attempt_id] = "unresolved"
            else:
                require(kind == "outcome" and set(row) == {"version", "event", "id", "state", "status"}
                        and attempts.get(attempt_id) == "unresolved", "unexpected outcome")
                state, status = row["state"], row["status"]
                require((state == "terminal" and type(status) is int and status in TERMINAL_STATUS)
                        or (state == "ambiguous" and (status is None or type(status) is int and 100 <= status <= 599)),
                        "invalid outcome")
                attempts[attempt_id] = state
        after = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        require(source.tell() == before.st_size and
                (before.st_dev, before.st_ino, before.st_size, before.st_ctime_ns, before.st_nlink) ==
                (after.st_dev, after.st_ino, after.st_size, after.st_ctime_ns, after.st_nlink),
                "journal changed during inspection")
    return len(attempts), sum(outcome != "terminal" for outcome in attempts.values())


def inspect(directory_fd, run_id):
    """Count attempts in a stopped writer's dedicated run directory.

    The caller must retain this directory fd from before writer launch, ensure
    all writers are stopped, and establish that all dispatches use the journal.
    A zero result for unresolved attempts is evidence about these files only.
    """
    require(uuid4(run_id), "invalid run ID")
    try:
        info = os.fstat(directory_fd)
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
                "journal directory must be private")
        names = journal_names(directory_fd, run_id)
        counts = [inspect_file(directory_fd, name, run_id) for name in names]
        require(names == journal_names(directory_fd, run_id), "journal directory changed during inspection")
    except (OSError, UnicodeError, ValueError, RecursionError):
        raise Inconclusive("cannot read or parse journal") from None
    return {
        "files": len(names),
        "attempts": sum(total for total, _ in counts),
        "unresolved": sum(unresolved for _, unresolved in counts),
    }
