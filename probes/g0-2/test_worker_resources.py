import os
import signal
import subprocess
import sys
import tempfile
from pathlib import Path
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from worker_resources import ScratchUsage, resource_metrics, wait_with_resources


class WorkerResourceTests(unittest.TestCase):
    def child(self, code):
        child = subprocess.Popen([sys.executable, "-c", code], stdin=subprocess.DEVNULL,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        def cleanup():
            if child.poll() is None:
                child.kill()
                child.wait()
        self.addCleanup(cleanup)
        return child

    def test_normal_exit_returns_exact_child_metrics(self):
        child = self.child("x=bytearray(4*1024*1024); sum(range(500000)); raise SystemExit(7)")
        code, metrics = wait_with_resources(child, time.monotonic() + 10)
        self.assertEqual(code, 7)
        self.assertEqual(child.returncode, 7)
        self.assertEqual(child.wait(), 7)
        self.assertGreater(metrics["peak_rss_bytes"], 0)
        self.assertGreaterEqual(metrics["user_cpu_us"], 0)
        self.assertGreaterEqual(metrics["system_cpu_us"], 0)

    def test_signal_exit_and_timeout_leave_correct_wait_ownership(self):
        child = self.child("import time; time.sleep(10)")
        with self.assertRaises(subprocess.TimeoutExpired):
            wait_with_resources(child, time.monotonic() + 0.05)
        self.assertIsNone(child.returncode)
        os.kill(child.pid, signal.SIGKILL)
        code, metrics = wait_with_resources(child, time.monotonic() + 10)
        self.assertEqual(code, -signal.SIGKILL)
        self.assertEqual(child.returncode, -signal.SIGKILL)
        self.assertGreater(metrics["peak_rss_bytes"], 0)

    def test_only_the_requested_child_is_reaped(self):
        first = self.child("raise SystemExit(3)")
        second = self.child("raise SystemExit(4)")
        code, _ = wait_with_resources(second, time.monotonic() + 10)
        self.assertEqual(code, 4)
        self.assertIsNone(first.returncode)
        code, _ = wait_with_resources(first, time.monotonic() + 10)
        self.assertEqual(code, 3)

    def test_rss_units_optional_fields_and_invalid_values(self):
        usage = SimpleNamespace(ru_maxrss=123, ru_utime=1.5, ru_stime=0.25, ru_inblock=8, ru_oublock=9)
        darwin = resource_metrics(usage, "darwin")
        linux = resource_metrics(usage, "linux")
        self.assertEqual(darwin["peak_rss_bytes"], 123)
        self.assertEqual(linux["peak_rss_bytes"], 123 * 1024)
        self.assertEqual((darwin["user_cpu_us"], darwin["system_cpu_us"]), (1_500_000, 250_000))
        self.assertEqual((darwin["input_block_ops"], darwin["output_block_ops"]), (8, 9))
        self.assertNotIn("peak_rss_bytes", resource_metrics(usage, "unknown"))
        malformed = SimpleNamespace(ru_maxrss=-1, ru_utime=float("nan"), ru_stime=-1, ru_inblock=1)
        self.assertEqual(resource_metrics(malformed, "darwin"), {})

    def test_interrupted_wait_retries_same_pid(self):
        child = self.child("raise SystemExit(0)")
        original = os.wait4
        calls = []
        def interrupted(pid, flags):
            calls.append(pid)
            if len(calls) == 1:
                raise InterruptedError()
            return original(pid, flags)
        with patch("worker_resources.os.wait4", side_effect=interrupted):
            code, _ = wait_with_resources(child, time.monotonic() + 10)
        self.assertEqual(code, 0)
        self.assertTrue(all(pid == child.pid for pid in calls))

    def test_wait_samples_while_live_and_handles_previously_reaped_child(self):
        child = self.child("import time; time.sleep(0.05)")
        samples = []
        code, _ = wait_with_resources(child, time.monotonic() + 10, sample=lambda: samples.append(1))
        self.assertEqual(code, 0)
        self.assertGreater(len(samples), 0)
        self.assertEqual(wait_with_resources(child, time.monotonic() + 10), (0, {}))

    def test_scratch_counts_nested_allocated_bytes_without_following_symlinks(self):
        with tempfile.TemporaryDirectory() as base:
            root = Path(base).resolve() / "scratch"
            root.mkdir(mode=0o700)
            nested = root / "nested"
            nested.mkdir()
            payload = nested / "payload"
            payload.write_bytes(b"a" * 8192)
            same_file = root / "same-payload"
            os.link(payload, same_file)
            outside = Path(base).resolve() / "outside"
            outside.write_bytes(b"x" * 65536)
            link = root / "outside-link"
            link.symlink_to(outside)
            usage = ScratchUsage(str(root))
            self.assertEqual(usage.report(), {"state": "inconclusive"})
            usage.sample()
            observed = usage.report()
            expected = sum(path.lstat().st_blocks * 512 for path in (nested, payload, link))
            self.assertEqual(observed, {"state": "observed", "sample_count": 1,
                                        "sampled_peak_bytes": expected, "remaining_bytes": expected})
            payload.unlink()
            same_file.unlink()
            usage.sample()
            final = usage.report()
            self.assertEqual(final["sample_count"], 2)
            self.assertEqual(final["sampled_peak_bytes"], expected)
            self.assertEqual(final["remaining_bytes"], (nested.lstat().st_blocks + link.lstat().st_blocks) * 512)

    def test_scratch_cap_and_io_errors_are_inconclusive(self):
        with tempfile.TemporaryDirectory() as base:
            root = Path(base).resolve() / "scratch"
            root.mkdir(mode=0o700)
            for index in range(3):
                (root / str(index)).touch()
            usage = ScratchUsage(str(root))
            usage.MAX_ENTRIES = 2
            usage.sample()
            self.assertEqual(usage.report(), {"state": "inconclusive"})
            usage.sample()
            self.assertEqual(usage.report(), {"state": "inconclusive"})
            usage = ScratchUsage(str(root))
            with patch("worker_resources.os.scandir", side_effect=OSError("failure")):
                usage.sample()
            self.assertEqual(usage.report(), {"state": "inconclusive"})
            usage = ScratchUsage(str(root))
            root.rename(root.with_name("old"))
            root.mkdir(mode=0o700)
            usage.sample()
            self.assertEqual(usage.report(), {"state": "inconclusive"})

    def test_scratch_never_follows_root_or_ancestor_symlink(self):
        with tempfile.TemporaryDirectory() as base:
            root = Path(base).resolve() / "scratch"
            root.mkdir(mode=0o700)
            alias = Path(base).resolve() / "alias"
            alias.symlink_to(root, target_is_directory=True)
            self.assertEqual(ScratchUsage(str(alias)).report(), {"state": "inconclusive"})
            self.assertEqual(ScratchUsage(str(alias / "child")).report(), {"state": "inconclusive"})
