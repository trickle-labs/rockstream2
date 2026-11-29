"""Local one-writer journal observation; never performs provider cleanup."""

import argparse
import json
import math
import os
import signal
import stat
import subprocess
import sys

from journal_status import Inconclusive, inspect, uuid4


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


def supervise(directory, run_id, argv, timeout, worker_limits=None):
    result = {
        "process": {"state": "not_started"},
        "journal": {"state": "not_inspected"},
        "quiescence": "unverified",
        "provider_lifecycle": "unverified",
        "cleanup": "disabled",
    }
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
    try:
        fd, pinned = empty_pinned(directory)
    except (OSError, Inconclusive):
        result["journal"] = {"state": "inconclusive", "reason": "directory_unavailable_or_not_empty"}
        return result
    try:
        env = {"PATH": os.defpath, "ROCKSTREAM_G02_BACKEND": "silo",
               "ROCKSTREAM_G02_RUN_ID": run_id, "ROCKSTREAM_G02_JOURNAL_DIR": directory}
        if worker_limits is not None:
            env["ROCKSTREAM_G02_WORKER_MAX_ATTEMPTS"] = str(worker_limits["attempts"])
            env["ROCKSTREAM_G02_WORKER_MAX_BODY_BYTES"] = str(worker_limits["body_bytes"])
            if "response_bytes_per_attempt" in worker_limits:
                env["ROCKSTREAM_G02_WORKER_MAX_RESPONSE_BYTES_PER_ATTEMPT"] = str(
                    worker_limits["response_bytes_per_attempt"])
        try:
            child = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.DEVNULL, env=env)
        except (OSError, ValueError):
            result["process"] = {"state": "launch_failed"}
            result["journal"] = {"state": "inconclusive", "reason": "writer_not_launched"}
            return result
        try:
            code = child.wait(timeout=timeout)
            state = "exited" if code == 0 else "signaled" if code < 0 else "failed"
        except subprocess.TimeoutExpired:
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
            state = "killed_after_timeout" if code == -signal.SIGKILL else "failed"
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
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory")
    parser.add_argument("run_id")
    parser.add_argument("timeout", type=float)
    parser.add_argument("writer", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    result = supervise(args.directory, args.run_id, args.writer, args.timeout)
    print(json.dumps(result, sort_keys=True))
    return 2


if __name__ == "__main__":
    sys.exit(main())
