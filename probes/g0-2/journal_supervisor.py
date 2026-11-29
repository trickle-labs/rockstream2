"""Observe one writer and its journal. Provider cleanup runs independently."""

import argparse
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

from azure_preflight import unique_object
from journal_status import Inconclusive, inspect, uuid4

MAX_EVIDENCE_BYTES = 8 * 1024 * 1024
MAX_HANDOFF_BYTES = 4096
HANDOFF_COMMANDS = {2: "azure-serialized-worker", 3: "azure-layout-worker"}


def handoff_matches(packet, command):
    try:
        grant = json.loads(packet, object_pairs_hook=unique_object)
    except (Inconclusive, ValueError, RecursionError):
        return False
    if not isinstance(grant, dict) or type(grant.get("version")) is not int:
        return False
    version = grant["version"]
    return HANDOFF_COMMANDS.get(version) == command and ("copy" in grant) == (version == 3)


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


def drain_evidence(child, files, limit, deadline):
    counts = dict.fromkeys(files, 0)
    with selectors.DefaultSelector() as selected:
        for stream in files:
            selected.register(getattr(child, stream), selectors.EVENT_READ, stream)
        while selected.get_map():
            remaining_time = deadline - time.monotonic()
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
    return None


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
              evidence_directory=None, evidence_limit=None, handoff=None, verify_executable=None):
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
                             or len(argv) > 1 and argv[1] in HANDOFF_COMMANDS.values())) or (handoff is not None and (
                                not isinstance(handoff, bytes) or not callable(verify_executable)
                                or not 0 < len(handoff) <= MAX_HANDOFF_BYTES
                                or not capture or worker_limits is not None
                                or len(argv) != 2 or not os.path.isabs(argv[0])
                                or not handoff_matches(handoff, argv[1]))):
        result["journal"] = {"state": "inconclusive", "reason": "invalid_handoff"}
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
            if handoff is not None:
                source = stack.enter_context(tempfile.TemporaryFile(mode="w+b"))
                source.write(handoff)
                source.seek(0)
                env = {"PATH": os.defpath}
            sink = subprocess.PIPE if capture else subprocess.DEVNULL
            if verify_executable is not None:
                verify_executable()
            child = subprocess.Popen(argv, stdin=source, stdout=sink, stderr=sink, env=env)
        except (Inconclusive, OSError, ValueError):
            if capture:
                result["evidence"] = {"state": "inconclusive", "reason": "writer_not_launched"}
            result["process"] = {"state": "launch_failed"}
            result["journal"] = {"state": "inconclusive", "reason": "writer_not_launched"}
            return result
        stop_reason = None
        try:
            if capture:
                stack.callback(child.stdout.close)
                stack.callback(child.stderr.close)
                deadline = time.monotonic() + timeout
                stop_reason = drain_evidence(child, outputs, evidence_limit, deadline)
                if stop_reason is None:
                    code = child.wait(timeout=max(0, deadline - time.monotonic()))
            else:
                code = child.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            stop_reason = "timeout"
        except OSError:
            if not capture:
                raise
            stop_reason = "capture_failed"
        if stop_reason is not None:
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
                code = child.wait(timeout=5)
            except (subprocess.TimeoutExpired, OSError):
                result["process"] = {"state": "unreaped"}
                result["journal"] = {"state": "not_inspected"}
                return result
            if code == -signal.SIGKILL:
                state = "killed_after_timeout" if stop_reason == "timeout" else "killed_after_evidence_failure"
            else:
                state = "failed"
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
