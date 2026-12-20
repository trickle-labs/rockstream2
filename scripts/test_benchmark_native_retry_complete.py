import json
import os
import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import patch

import benchmark_native_retry_complete as profile


class RetryProfileTests(unittest.TestCase):
    def test_middle_arm_failure_is_persisted_and_later_arms_do_not_run(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binary = root / "rockstream"
            binary.write_bytes(b"test executable identity")
            output = root / "profile"
            runner = Path(profile.__file__).with_name("benchmark_native_overlap.py")
            proxy = Path(profile.__file__).with_name("native_silo.py")
            args = ["benchmark_native_retry_complete.py", "--binary", str(binary), "--output", str(output),
                    "--expect-binary-sha256", profile.digest(binary),
                    "--expect-runner-sha256", profile.digest(runner),
                    "--expect-proxy-sha256", profile.digest(proxy)]
            with patch.dict(os.environ, {"ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS": "confirmed",
                                         "MS106_PROFILE_COMMIT": "test"}), \
                    patch("sys.argv", args), \
                    patch("benchmark_native_retry_complete.subprocess.run", side_effect=[
                        CompletedProcess([], 0, "head\n", ""), CompletedProcess([], 0, "", ""),
                        CompletedProcess([], 0, "psql version\n", ""),
                        CompletedProcess([], 0, "docker version\n", "")]), \
                    patch("benchmark_native_retry_complete.platform.platform", return_value="test-platform"), \
                    patch.object(profile, "silo", return_value=nullcontext("store")), \
                    patch.object(profile, "run_arm", side_effect=[{"measurement": 1}, RuntimeError("miss")]) as run:
                self.assertEqual(profile.main(), 1)
            self.assertEqual(run.call_count, 2)
            manifest = json.loads((output / "manifest.json").read_text())
            self.assertEqual(manifest["status"], "stopped_on_failure")
            self.assertEqual([item["status"] for item in manifest["completed"]], ["passed", "failed"])
            self.assertTrue((output / "rep-0-unrelated-0-results-1.json").is_file())
            self.assertIn("RuntimeError: miss", (output / "rep-0-unrelated-0-results-2.stderr").read_text())


if __name__ == "__main__":
    unittest.main()
