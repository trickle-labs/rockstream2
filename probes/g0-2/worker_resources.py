"""Wait for one child and report only that child's process resource usage."""

import math
import os
import stat
import subprocess
import sys
import time


MAX_U64 = 2**64 - 1


def resource_metrics(usage, platform):
    """Normalize wait4 rusage; omit fields whose units or values are unknown."""
    result = {}
    rss = getattr(usage, "ru_maxrss", None)
    if type(rss) is int and rss >= 0 and platform in ("darwin", "linux"):
        scale = 1024 if platform == "linux" else 1
        if rss <= MAX_U64 // scale:
            result["peak_rss_bytes"] = rss * scale
    for attribute, name in (("ru_utime", "user_cpu_us"), ("ru_stime", "system_cpu_us")):
        value = getattr(usage, attribute, None)
        if type(value) in (int, float) and math.isfinite(value) and 0 <= value <= MAX_U64 / 1_000_000:
            micros = int(value * 1_000_000)
            if micros <= MAX_U64:
                result[name] = micros
    blocks = [getattr(usage, name, None) for name in ("ru_inblock", "ru_oublock")]
    if all(type(value) is int and 0 <= value <= MAX_U64 for value in blocks):
        result["input_block_ops"], result["output_block_ops"] = blocks
    return result


def wait_with_resources(child, deadline, *, sample=None):
    """Reap this Popen child before the monotonic deadline, or raise TimeoutExpired.

    The caller exclusively owns child reaping and handles timeout cleanup. RSS is
    the OS per-process high-water mark; block counts are operations, not bytes.
    """
    started = time.monotonic()
    if child.returncode is not None:
        return child.returncode, {}
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(child.args, max(0, deadline - started))
        try:
            pid, status, usage = os.wait4(child.pid, os.WNOHANG)
        except InterruptedError:
            continue
        if pid:
            code = os.waitstatus_to_exitcode(status)
            child.returncode = code
            return code, resource_metrics(usage, sys.platform)
        if sample is not None:
            sample()
        time.sleep(min(0.01, max(0, deadline - time.monotonic())))


class ScratchUsage:
    """Bounded observations of allocation under one pinned private directory."""

    MAX_ENTRIES = 1024

    def __init__(self, directory):
        self.directory = directory
        self.identity = None
        self.valid = True
        self.samples = 0
        self.peak = 0
        self.latest = 0
        try:
            if (not isinstance(directory, str) or not os.path.isabs(directory)
                    or os.path.normpath(directory) != directory):
                raise ValueError("scratch directory must be absolute and normalized")
            fd = self._open_root()
            try:
                info = os.fstat(fd)
                self.identity = (info.st_dev, info.st_ino)
            finally:
                os.close(fd)
        except (OSError, ValueError):
            self.valid = False

    def _open_root(self):
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
        current = os.open("/", flags)
        try:
            for component in self.directory.split("/")[1:]:
                if not component or component in (".", ".."):
                    raise ValueError("invalid scratch directory")
                nxt = os.open(component, flags, dir_fd=current)
                os.close(current)
                current = nxt
            return current
        except BaseException:
            os.close(current)
            raise

    def sample(self):
        if not self.valid:
            return
        pending = []
        try:
            root = self._open_root()
            pending.append(root)
            info = os.fstat(root)
            if (info.st_dev, info.st_ino) != self.identity:
                raise OSError("scratch directory changed")
            count = total = 0
            while pending:
                directory = pending.pop()
                try:
                    with os.scandir(directory) as entries:
                        for entry in entries:
                            count += 1
                            if count > self.MAX_ENTRIES:
                                raise OSError("scratch entry cap exceeded")
                            try:
                                info = entry.stat(follow_symlinks=False)
                                blocks = info.st_blocks
                                if type(blocks) is not int or blocks < 0 or blocks > (MAX_U64 - total) // 512:
                                    raise OSError("invalid scratch allocation")
                                if stat.S_ISDIR(info.st_mode):
                                    child = os.open(entry.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                                                    dir_fd=directory)
                                    try:
                                        child_info = os.fstat(child)
                                        if (info.st_dev, info.st_ino) != (child_info.st_dev, child_info.st_ino):
                                            raise OSError("scratch directory entry changed")
                                        pending.append(child)
                                    except BaseException:
                                        os.close(child)
                                        raise
                                total += blocks * 512
                            except FileNotFoundError:
                                continue
                finally:
                    os.close(directory)
            final_fd = self._open_root()
            try:
                final = os.fstat(final_fd)
                if (final.st_dev, final.st_ino) != self.identity:
                    raise OSError("scratch directory changed")
            finally:
                os.close(final_fd)
            self.samples += 1
            self.latest = total
            self.peak = max(self.peak, total)
        except (OSError, ValueError):
            self.valid = False
        finally:
            for directory in pending:
                try:
                    os.close(directory)
                except OSError:
                    self.valid = False

    def report(self):
        if not self.valid or not self.samples:
            return {"state": "inconclusive"}
        return {"state": "observed", "sample_count": self.samples, "sampled_peak_bytes": self.peak,
                "remaining_bytes": self.latest}
