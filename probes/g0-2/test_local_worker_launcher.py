import concurrent.futures
import datetime as dt
import json
import os
import subprocess
import sys
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from azure_preflight import Inconclusive
from local_worker_launcher import launch
from test_watchdog_schedule import LEASE, RUN, fixture, stamp
from watchdog_schedule import read_registration, register
from worker_allotments import create_plan


class LocalWorkerLauncherTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(dir=os.path.realpath("/tmp"))
        self.addCleanup(temp.cleanup)
        root = Path(os.path.realpath(temp.name))
        self.registration = root / "registration"
        self.allocation = root / "allocation"
        self.journal = root / "journal"
        for directory in (self.registration, self.allocation, self.journal):
            directory.mkdir(mode=0o700)
        self.registration, self.allocation, self.journal = map(str, (self.registration, self.allocation, self.journal))
        self.output = root / "child-env.json"
        self.worker = str(uuid.uuid4())
        self.now = dt.datetime.now(dt.timezone.utc)
        config, snapshots = fixture(self.now)
        with patch("watchdog_schedule.capture", return_value=snapshots):
            register(self.registration, config, LEASE, stamp(self.now + dt.timedelta(seconds=60)), now=self.now)
        self.plan = {"version": 1, "run_id": RUN, "max_attempts": 7,
                     "max_body_bytes": 13, "workers": [{"id": self.worker, "attempts": 7, "body_bytes": 13}]}
        self.anchor = create_plan(self.allocation, self.plan)
        script = "import json,os,sys;open(sys.argv[1],'w').write(json.dumps(dict(os.environ)))"
        self.argv = [sys.executable, "-c", script, str(self.output)]

    def invoke(self):
        return launch(self.registration, self.allocation, self.journal, RUN, self.worker, self.anchor, self.argv, 3)

    def test_real_child_gets_exact_allotment_without_ambient_secrets(self):
        secrets = {"AZURE_STORAGE_ACCESS_KEY": "dummy-key", "AZURE_CONFIG_DIR": "/secret/profile",
                   "ROCKSTREAM_G02_SAS": "dummy-sas", "ROCKSTREAM_G02_CONTAINER_LEASE_ID": "dummy-lease"}
        with patch.dict(os.environ, secrets):
            result = self.invoke()
        self.assertEqual(result["process"]["state"], "exited")
        self.assertEqual(result["watchdog_schedule"], "unverified")
        self.assertEqual(result["cleanup"], "disabled")
        env = json.loads(self.output.read_text())
        self.assertEqual(env["ROCKSTREAM_G02_BACKEND"], "silo")
        self.assertEqual(env["ROCKSTREAM_G02_WORKER_MAX_ATTEMPTS"], "7")
        self.assertEqual(env["ROCKSTREAM_G02_WORKER_MAX_BODY_BYTES"], "13")
        self.assertNotIn("ROCKSTREAM_G02_WORKER_MAX_RESPONSE_BYTES_PER_ATTEMPT", env)
        self.assertTrue(all(key not in env for key in secrets))
        self.assertTrue((Path(self.allocation) / f"launch-{self.worker}.intent").is_file())
        self.assertTrue((Path(self.allocation) / f"worker-{self.worker}.ticket").is_file())
        self.output.unlink()
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertFalse(self.output.exists())
        source = ("import json,sys; from local_worker_launcher import launch; "
                  "launch(*json.loads(sys.argv[1]))")
        inputs = [self.registration, self.allocation, self.journal, RUN, self.worker,
                  self.anchor, self.argv, 3]
        env = {"PATH": os.defpath, "PYTHONDONTWRITEBYTECODE": "1",
               "PYTHONPATH": os.path.abspath(os.path.dirname(__file__))}
        restarted = subprocess.run([sys.executable, "-c", source, json.dumps(inputs)],
                                   capture_output=True, env=env, timeout=10)
        self.assertNotEqual(restarted.returncode, 0)
        self.assertIn(b"already consumed", restarted.stderr)
        self.assertFalse(self.output.exists())

    def test_v2_response_allowance_reaches_real_local_child(self):
        self.allocation += "-v2"
        os.mkdir(self.allocation, 0o700)
        plan = {**self.plan, "version": 2, "max_response_bytes": 119,
                "workers": [{**self.plan["workers"][0], "response_bytes_per_attempt": 17}]}
        self.anchor = create_plan(self.allocation, plan)
        key = "ROCKSTREAM_G02_WORKER_MAX_RESPONSE_BYTES_PER_ATTEMPT"
        with patch.dict(os.environ, {key: "180"}):
            result = self.invoke()
        self.assertEqual(result["process"]["state"], "exited")
        self.assertEqual(json.loads(self.output.read_text())[key], "17")

    def test_reservation_failure_and_incomplete_intent_never_launch(self):
        with patch("local_worker_launcher.reserve_worker", side_effect=Inconclusive("failed")), \
             patch("local_worker_launcher.supervise") as child:
            with self.assertRaises(Inconclusive):
                self.invoke()
            child.assert_not_called()
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertFalse(self.output.exists())

    def test_failed_intent_fsync_never_reserves_or_launches(self):
        with patch("worker_allotments.os.fsync", side_effect=OSError("simulated")), \
             patch("local_worker_launcher.reserve_worker") as reserve, \
             patch("local_worker_launcher.supervise") as child:
            with self.assertRaises(Inconclusive):
                self.invoke()
            reserve.assert_not_called()
            child.assert_not_called()
        with self.assertRaises(Inconclusive):
            self.invoke()
        self.assertFalse(self.output.exists())

    def test_registration_change_after_reservation_never_launches(self):
        original = read_registration(self.registration, RUN)
        changed = {**original, "lease_id": str(uuid.uuid4())}
        with patch("local_worker_launcher.read_registration", side_effect=[original, changed]), \
             patch("local_worker_launcher.supervise") as child:
            with self.assertRaises(Inconclusive):
                self.invoke()
            child.assert_not_called()
        self.assertTrue((Path(self.allocation) / f"launch-{self.worker}.intent").exists())
        self.assertTrue((Path(self.allocation) / f"worker-{self.worker}.ticket").exists())
        self.assertFalse(self.output.exists())

    def test_missing_registration_never_creates_intent(self):
        record = Path(self.registration) / (RUN + ".json")
        record.unlink()
        with self.assertRaises((Inconclusive, OSError)):
            self.invoke()
        self.assertFalse((Path(self.allocation) / f"launch-{self.worker}.intent").exists())
        self.assertFalse(self.output.exists())

    def test_expired_deadline_never_creates_intent(self):
        registration = read_registration(self.registration, RUN)
        registration["deadline"] = stamp(self.now - dt.timedelta(seconds=1))
        with patch("local_worker_launcher.read_registration", return_value=registration), \
             patch("local_worker_launcher.supervise") as child:
            with self.assertRaises(Inconclusive):
                self.invoke()
            child.assert_not_called()
        self.assertFalse((Path(self.allocation) / f"launch-{self.worker}.intent").exists())

    def test_competing_launchers_only_one_starts(self):
        def try_launch(_):
            try:
                return self.invoke()["process"]["state"]
            except Inconclusive:
                return "blocked"
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(try_launch, range(8)))
        self.assertEqual(results.count("exited"), 1)
        self.assertEqual(results.count("blocked"), 7)


if __name__ == "__main__":
    unittest.main()
