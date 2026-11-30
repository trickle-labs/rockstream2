"""Observe one writer and its journal. Provider cleanup runs independently."""

import argparse
import hashlib
import json
import math
import os
import selectors
import signal
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack

from azure_cutoff_witness import private_bytes
from azure_preflight import unique_object
from journal_status import MAX_FILE_BYTES, Inconclusive, inspect, journal_names, uuid4
from worker_resources import ScratchUsage, wait_with_resources

MAX_EVIDENCE_BYTES = 8 * 1024 * 1024
MAX_HANDOFF_BYTES = 4096
HANDOFF_COMMANDS = {2: "azure-serialized-worker", 3: "azure-layout-worker", 6: "azure-synthetic-write-worker"}
CRASH_COMMANDS = {"publish": "azure-crash-publish-worker", "recover": "azure-crash-recover-worker"}
SYNTHETIC_COMMANDS = {
    "write": HANDOFF_COMMANDS[6],
    "delta": "azure-synthetic-delta-reader",
    "history": "azure-synthetic-history-reader",
}
COLD_COMMANDS = {
    "write": "azure-cold-prepare-worker",
    "delta": "azure-cold-pure-reader",
    "history": "azure-cold-hybrid-reader",
}
STAGED_COMMANDS = {7: ("synthetic", SYNTHETIC_COMMANDS), 8: ("cold", COLD_COMMANDS)}
READY = b"READY\n"
SCRATCH_SAMPLE_INTERVAL = 0.02


def handoff_matches(packet, command):
    try:
        grant = json.loads(packet, object_pairs_hook=unique_object)
    except (Inconclusive, ValueError, RecursionError):
        return False
    if not isinstance(grant, dict) or type(grant.get("version")) is not int:
        return False
    version = grant["version"]
    cold_fields = {"cold_role", "cold_plan", "cold_copy"}
    synthetic_fields = {"synthetic_role", "synthetic_plan"}
    if version in STAGED_COMMANDS:
        kind, commands = STAGED_COMMANDS[version]
        role = grant.get(kind + "_role")
        if not (isinstance(role, str) and commands.get(role) == command
                and isinstance(grant.get(kind + "_plan"), dict)
                and ("proof_sha256" in grant) == (role in ("delta", "history"))
                and not {"synthetic", "crash", "role", "copy"}.intersection(grant)):
            return False
        if version == 7:
            return not cold_fields.intersection(grant)
        copy = grant.get("cold_copy")
        return (not synthetic_fields.intersection(grant) and isinstance(copy, dict)
                and set(copy) == {"directory", "device", "inode", "max_bytes", "write_bytes", "history_bytes"}
                and isinstance(copy["directory"], str) and os.path.isabs(copy["directory"])
                and os.path.normpath(copy["directory"]) == copy["directory"]
                and os.path.basename(copy["directory"]) == grant.get("run_id")
                and all(type(copy[name]) is int and 0 <= copy[name] < 2**64 for name in ("device", "inode"))
                and all(type(copy[name]) is int and 0 < copy[name] <= 256 * 1024 * 1024
                        for name in ("max_bytes", "write_bytes", "history_bytes"))
                and copy["write_bytes"] + copy["history_bytes"] <= copy["max_bytes"])
    if (cold_fields | synthetic_fields).intersection(grant):
        return False
    if ("synthetic" in grant and (version != 6 or grant["synthetic"] != "paired-write")
            or version == 6 and "synthetic" not in grant):
        return False
    if version in (4, 5, 9):
        role, crash = grant.get("role"), grant.get("crash")
        if (not isinstance(role, str) or CRASH_COMMANDS.get(role) != command or not isinstance(crash, dict)
                or "copy" in grant or ("proof_sha256" in grant) != (role == "recover")):
            return False
        if version == 4:
            return not {"point", "recover_copy", "publish_copy"}.intersection(crash)
        copy_key = "publish_copy" if version == 9 else "recover_copy"
        points = ("synthetic-replay",) if version == 9 else ("after-cas", "mid-apply")
        copy = crash.get(copy_key)
        return (set(crash) == {"publish", "recover", "publish_journal", "recover_journal", "point", copy_key}
                and crash["point"] in points and isinstance(copy, dict)
                and set(copy) == {"directory", "device", "inode", "max_bytes"}
                and isinstance(copy["directory"], str) and os.path.isabs(copy["directory"])
                and os.path.normpath(copy["directory"]) == copy["directory"]
                and os.path.basename(copy["directory"]) == grant.get("run_id")
                and all(type(copy[name]) is int and 0 <= copy[name] < 2**64 for name in ("device", "inode"))
                and type(copy["max_bytes"]) is int and 0 < copy["max_bytes"] <= 256 * 1024 * 1024)
    return (HANDOFF_COMMANDS.get(version) == command and ("copy" in grant) == (version == 3)
            and not {"crash", "role", "proof_sha256"}.intersection(grant))


def empty_pinned(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise Inconclusive("directory is not private")
        with os.scandir(fd) as entries:
            if next(entries, None) is not None:
                raise Inconclusive("directory is not empty")
        return fd, (info.st_dev, info.st_ino)
    except BaseException:
        os.close(fd)
        raise


def prepare_evidence(directory, journal_identity, stack):
    fd, identity = empty_pinned(directory)
    stack.callback(os.close, fd)
    if identity == journal_identity:
        raise Inconclusive("evidence and journal must be separate")
    files = {}
    for stream in ("stdout", "stderr"):
        output = os.open(stream + ".bin", os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                         0o600, dir_fd=fd)
        stack.callback(os.close, output)
        files[stream] = output
    return fd, identity, files


def drain_evidence(child, files, limit, deadline, kill_when_ready=False, sample=None):
    counts = dict.fromkeys(files, 0)
    stdout = bytearray()
    killed = False
    with selectors.DefaultSelector() as selected:
        for stream in files:
            selected.register(getattr(child, stream), selectors.EVENT_READ, stream)
        while selected.get_map():
            remaining_time = deadline - time.monotonic()
            if remaining_time <= 0:
                return "timeout"
            if sample is not None:
                sample()
                remaining_time = min(deadline - time.monotonic(), SCRATCH_SAMPLE_INTERVAL)
                if remaining_time <= 0:
                    return "timeout"
            for key, _ in selected.select(remaining_time):
                stream = key.data
                room = limit - counts[stream]
                chunk = os.read(key.fd, min(64 * 1024, room + 1))
                if not chunk:
                    selected.unregister(key.fileobj)
                    continue
                saved = chunk[:room]
                if os.write(files[stream], saved) != len(saved):
                    raise OSError("short evidence write")
                counts[stream] += len(saved)
                if len(chunk) > room:
                    return "byte_limit_exceeded"
                if kill_when_ready and stream == "stdout":
                    stdout.extend(chunk)
                    if not READY.startswith(stdout):
                        return "invalid_ready"
                    if stdout == READY:
                        if child.poll() is not None:
                            return "invalid_ready"
                        os.kill(child.pid, signal.SIGKILL)
                        killed = True
    return "ready_killed" if killed else None


def evidence_bytes(directory, fd, identity, files, limit):
    current = os.stat(directory, follow_symlinks=False)
    if not stat.S_ISDIR(current.st_mode) or (current.st_dev, current.st_ino) != identity:
        raise Inconclusive("evidence directory binding changed")
    counts = {}
    for stream, output in files.items():
        os.fsync(output)
        held = os.fstat(output)
        visible = os.stat(stream + ".bin", dir_fd=fd, follow_symlinks=False)
        if ((visible.st_dev, visible.st_ino) != (held.st_dev, held.st_ino)
                or not stat.S_ISREG(held.st_mode) or held.st_nlink != 1
                or held.st_uid != os.geteuid() or held.st_mode & 0o077
                or held.st_size > limit):
            raise Inconclusive("evidence file binding changed")
        counts[stream + "_bytes"] = held.st_size
    os.fsync(fd)
    return counts


def supervise(directory, run_id, argv, timeout, worker_limits=None, *,
              evidence_directory=None, evidence_limit=None, handoff=None, verify_executable=None,
              absolute_deadline=None):
    result = {
        "process": {"state": "not_started"},
        "journal": {"state": "not_inspected"},
        "quiescence": "unverified",
        "provider_lifecycle": "unverified",
        "cleanup": "disabled",
    }
    capture = evidence_directory is not None or evidence_limit is not None
    if (capture and (not isinstance(evidence_directory, str) or not os.path.isabs(evidence_directory)
                    or type(evidence_limit) is not int or not 0 < evidence_limit <= MAX_EVIDENCE_BYTES)):
        result["journal"] = {"state": "inconclusive", "reason": "invalid_input"}
        return result
    if (not uuid4(run_id) or not isinstance(argv, list) or not argv or
            not all(isinstance(item, str) and item for item in argv) or
            not isinstance(directory, str) or not os.path.isabs(directory) or
            type(timeout) not in (float, int) or not math.isfinite(timeout) or not 0 < timeout <= 120 or
            (worker_limits is not None and (not isinstance(worker_limits, dict) or
             set(worker_limits) not in ({"attempts", "body_bytes"},
                                        {"attempts", "body_bytes", "response_bytes_per_attempt"}) or
             any(type(value) is not int or not 0 <= value < 2**64 for value in worker_limits.values()) or
             worker_limits["attempts"] * worker_limits.get("response_bytes_per_attempt", 0) >= 2**64))):
        result["journal"] = {"state": "inconclusive", "reason": "invalid_input"}
        return result
    if (handoff is None and (verify_executable is not None
                             or len(argv) > 1 and argv[1] in (*HANDOFF_COMMANDS.values(), *CRASH_COMMANDS.values(),
                                                             *SYNTHETIC_COMMANDS.values(), *COLD_COMMANDS.values()))) or (handoff is not None and (
                                not isinstance(handoff, bytes) or not callable(verify_executable)
                                or not 0 < len(handoff) <= MAX_HANDOFF_BYTES
                                or not capture or worker_limits is not None
                                or len(argv) != 2 or not os.path.isabs(argv[0])
                                or not handoff_matches(handoff, argv[1]))):
        result["journal"] = {"state": "inconclusive", "reason": "invalid_handoff"}
        return result
    crash = handoff is not None and argv[1] in CRASH_COMMANDS.values()
    kill_when_ready = crash and argv[1] == CRASH_COMMANDS["publish"]
    staged_version = json.loads(handoff)["version"] if handoff is not None else None
    staged_commands = STAGED_COMMANDS.get(staged_version)
    staged = crash or staged_commands is not None
    if staged and (type(absolute_deadline) not in (float, int) or not math.isfinite(absolute_deadline)
                  or absolute_deadline <= time.monotonic()):
        result["journal"] = {"state": "inconclusive", "reason": "invalid_deadline"}
        return result
    try:
        fd, pinned = empty_pinned(directory)
    except (OSError, Inconclusive):
        result["journal"] = {"state": "inconclusive", "reason": "directory_unavailable_or_not_empty"}
        return result
    stack = ExitStack()
    try:
        if capture:
            try:
                evidence_fd, evidence_identity, outputs = prepare_evidence(evidence_directory, pinned, stack)
            except (OSError, Inconclusive):
                result["evidence"] = {"state": "inconclusive", "reason": "directory_unavailable_or_not_empty"}
                return result
        env = {"PATH": os.defpath, "ROCKSTREAM_G02_BACKEND": "silo",
               "ROCKSTREAM_G02_RUN_ID": run_id, "ROCKSTREAM_G02_JOURNAL_DIR": directory}
        if worker_limits is not None:
            env["ROCKSTREAM_G02_WORKER_MAX_ATTEMPTS"] = str(worker_limits["attempts"])
            env["ROCKSTREAM_G02_WORKER_MAX_BODY_BYTES"] = str(worker_limits["body_bytes"])
            if "response_bytes_per_attempt" in worker_limits:
                env["ROCKSTREAM_G02_WORKER_MAX_RESPONSE_BYTES_PER_ATTEMPT"] = str(
                    worker_limits["response_bytes_per_attempt"])
        try:
            source = subprocess.DEVNULL
            scratch = None
            cwd = None
            if handoff is not None:
                source = stack.enter_context(tempfile.TemporaryFile(mode="w+b"))
                source.write(handoff)
                source.seek(0)
                cwd = os.path.realpath(stack.enter_context(tempfile.TemporaryDirectory(prefix="rockstream-g02-worker-")))
                scratch = ScratchUsage(cwd)
                env = {"PATH": os.defpath, "TMPDIR": cwd}
            sink = subprocess.PIPE if capture else subprocess.DEVNULL
            if verify_executable is not None:
                verify_executable()
            if staged and time.monotonic() >= absolute_deadline:
                raise Inconclusive("staged deadline expired")
            child = subprocess.Popen(argv, stdin=source, stdout=sink, stderr=sink, env=env, cwd=cwd)
        except (Inconclusive, OSError, ValueError):
            if capture:
                result["evidence"] = {"state": "inconclusive", "reason": "writer_not_launched"}
            result["process"] = {"state": "launch_failed"}
            result["journal"] = {"state": "inconclusive", "reason": "writer_not_launched"}
            return result
        next_sample = 0.0

        def sample_scratch():
            nonlocal next_sample
            if time.monotonic() >= next_sample:
                scratch.sample()
                next_sample = time.monotonic() + SCRATCH_SAMPLE_INTERVAL

        def wait_until(deadline):
            if scratch is None:
                return child.wait(timeout=max(0, deadline - time.monotonic()))
            code, process_usage = wait_with_resources(child, deadline, sample=sample_scratch)
            scratch.sample()
            result["resources"] = {"process": process_usage, "scratch": scratch.report()}
            return code

        stop_reason = None
        try:
            if capture:
                stack.callback(child.stdout.close)
                stack.callback(child.stderr.close)
                deadline = time.monotonic() + timeout
                if staged:
                    deadline = min(absolute_deadline, deadline)
                stop_reason = drain_evidence(child, outputs, evidence_limit, deadline, kill_when_ready,
                                             sample_scratch if scratch is not None else None)
                if stop_reason in (None, "ready_killed"):
                    code = wait_until(deadline)
            else:
                code = child.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            stop_reason = "timeout"
        except OSError:
            if not capture:
                raise
            stop_reason = "capture_failed"
        if stop_reason not in (None, "ready_killed"):
            if capture:
                result["evidence"] = {"state": "inconclusive", "reason": stop_reason}
            try:
                child.kill()
            except ProcessLookupError:
                pass
            except OSError:
                result["process"] = {"state": "kill_failed"}
                result["journal"] = {"state": "not_inspected"}
                return result
            try:
                code = wait_until(time.monotonic() + 5)
            except (subprocess.TimeoutExpired, OSError):
                result["process"] = {"state": "unreaped"}
                result["journal"] = {"state": "not_inspected"}
                return result
            if code == -signal.SIGKILL:
                state = "killed_after_timeout" if stop_reason == "timeout" else "killed_after_evidence_failure"
            else:
                state = "failed"
        elif stop_reason == "ready_killed" and code == -signal.SIGKILL:
            state = "killed_at_ready"
        else:
            state = "exited" if code == 0 else "signaled" if code < 0 else "failed"
        if capture:
            evidence = result.setdefault("evidence", {"state": "complete"})
            try:
                evidence.update(evidence_bytes(evidence_directory, evidence_fd, evidence_identity, outputs, evidence_limit))
            except (OSError, Inconclusive):
                result["evidence"] = {"state": "inconclusive", "reason": "evidence_unavailable_or_changed"}
        result["process"] = {"state": state, "returncode": code}
        try:
            current = os.stat(directory, follow_symlinks=False)
            if not stat.S_ISDIR(current.st_mode) or (current.st_dev, current.st_ino) != pinned:
                raise Inconclusive("directory binding changed")
            counts = inspect(fd, run_id)
            staged_write = staged_commands is not None and argv[1] == staged_commands[1]["write"]
            if (state == "killed_at_ready" or staged_write and state == "exited") and counts["files"] == 1:
                [name] = journal_names(fd, run_id)
                counts["journal_sha256"] = hashlib.sha256(private_bytes(fd, name, MAX_FILE_BYTES)).hexdigest()
            result["journal"] = {"state": "unresolved" if counts["unresolved"] else "no_unresolved_observed",
                                 **counts}
        except (OSError, Inconclusive):
            result["journal"] = {"state": "inconclusive", "reason": "journal_or_directory_changed"}
        return result
    finally:
        try:
            stack.close()
        finally:
            os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-directory", help="separate, empty private output directory")
    parser.add_argument("--evidence-limit", type=int, help="maximum captured bytes per stream")
    parser.add_argument("directory")
    parser.add_argument("run_id")
    parser.add_argument("timeout", type=float)
    parser.add_argument("writer", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    result = supervise(args.directory, args.run_id, args.writer, args.timeout,
                       evidence_directory=args.evidence_directory, evidence_limit=args.evidence_limit)
    print(json.dumps(result, sort_keys=True))
    return 2


if __name__ == "__main__":
    sys.exit(main())
