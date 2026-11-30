import copy
import datetime as dt
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from azure_preflight import Inconclusive
from test_azure_preflight import example
from watchdog_schedule import az_token, execute, read_registration, register

RUN = "36a4a6ed-0ce8-478c-a831-655d9b187bdd"
LEASE = "cde28b20-88ee-4006-8fe7-e6a9eb19817a"
NAME = "rockstream-g02-" + RUN
ACCOUNT = "rockstreamg0236a4a6ed0ce"
HERE = Path(__file__).resolve().parent


def stamp(value):
    return value.isoformat().replace("+00:00", "Z")


def fixture(now):
    config, snapshots = example()
    config.update(run_id=RUN, account=ACCOUNT, resource_group=NAME, container=NAME,
                  primary_blob_endpoint=f"https://{ACCOUNT}.blob.core.windows.net/",
                  cleanup={"scope": "disposable-container", "delete_container": True},
                  max_snapshot_age_seconds=1)
    account_id = f"/subscriptions/{config['subscription_id']}/resourceGroups/{NAME}/providers/Microsoft.Storage/storageAccounts/{ACCOUNT}"
    account = snapshots["account"]["resource"]
    account.update(id=account_id, name=ACCOUNT, tags={"purpose": "rockstream-g02", "run": RUN})
    account["properties"].update(allowSharedKeyAccess=False, allowBlobPublicAccess=False,
                                 creationTime=stamp(now - dt.timedelta(seconds=5)), primaryEndpoints={"blob": config["primary_blob_endpoint"]})
    snapshots["service"]["resource"]["id"] = account_id + "/blobServices/default"
    snapshots["container"]["resource"]["id"] = account_id + "/blobServices/default/containers/" + NAME
    for snapshot in snapshots.values():
        snapshot["captured_at"] = stamp(now)
    return config, snapshots


class ScheduleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=os.path.realpath("/tmp"))
        self.addCleanup(self.temp.cleanup)
        self.directory = os.path.realpath(self.temp.name)
        os.chmod(self.directory, 0o700)
        self.now = dt.datetime.now(dt.timezone.utc)
        self.config, self.snapshots = fixture(self.now)

    def arm(self, config=None, snapshots=None, seconds=2):
        deadline = stamp(self.now + dt.timedelta(seconds=seconds))
        with patch("watchdog_schedule.capture", return_value=snapshots or self.snapshots):
            return register(self.directory, config or self.config, LEASE, deadline, now=self.now)

    def test_fresh_exact_preflight_required_before_registration(self):
        for change in ("owner", "stale", "tag", "retention", "missing_creation", "lease", "deadline"):
            config, snapshots = copy.deepcopy(self.config), copy.deepcopy(self.snapshots)
            lease, deadline = LEASE, stamp(self.now + dt.timedelta(seconds=2))
            if change == "owner": config["account"] = "grovetest3"
            if change == "stale": snapshots["account"]["captured_at"] = stamp(self.now - dt.timedelta(seconds=2))
            if change == "tag": snapshots["account"]["resource"]["tags"]["run"] = str(uuid.uuid4())
            if change == "retention": snapshots["service"]["resource"]["properties"]["containerDeleteRetentionPolicy"]["enabled"] = True
            if change == "missing_creation": del snapshots["account"]["resource"]["properties"]["creationTime"]
            if change == "lease": lease = "not-a-lease"
            if change == "deadline": deadline = stamp(self.now + dt.timedelta(hours=25))
            with self.subTest(change=change), patch("watchdog_schedule.capture", return_value=snapshots):
                with self.assertRaises(Inconclusive):
                    register(self.directory, config, lease, deadline, now=self.now)
                self.assertFalse(os.path.exists(os.path.join(self.directory, RUN + ".json")))

    def test_seven_digit_storage_creation_time_is_normalized_for_registration(self):
        self.now = dt.datetime(2026, 11, 29, 20, 43, tzinfo=dt.timezone.utc)
        self.config, self.snapshots = fixture(self.now)
        account = self.snapshots["account"]["resource"]["properties"]
        account["creationTime"] = "2026-11-29T20:42:55.7633306Z"
        self.assertEqual(self.arm()["result"], "registered")
        self.assertEqual(read_registration(self.directory, RUN)["created_at"], "2026-11-29T20:42:55.763330Z")

    def test_registration_is_private_exclusive_and_directory_bound(self):
        result = self.arm()
        self.assertEqual(result["result"], "registered")
        self.assertNotIn(LEASE, json.dumps(result))
        path = os.path.join(self.directory, RUN + ".json")
        self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)
        with self.assertRaises(FileExistsError):
            self.arm()
        original = self.directory + "-original"
        os.rename(self.directory, original)
        self.addCleanup(lambda: os.path.isdir(original) and os.rename(original, self.directory))
        os.mkdir(self.directory, 0o700)
        self.addCleanup(lambda: os.path.isdir(self.directory) and os.rmdir(self.directory))
        with open(os.path.join(original, RUN + ".json"), "rb") as source:
            data = source.read()
        with open(os.path.join(self.directory, RUN + ".json"), "wb") as target:
            target.write(data)
        os.chmod(os.path.join(self.directory, RUN + ".json"), 0o600)
        self.addCleanup(lambda: os.unlink(os.path.join(self.directory, RUN + ".json")))
        with self.assertRaises(Inconclusive):
            read_registration(self.directory, RUN)

    def test_unknown_immutability_requires_explicit_trial_and_live_observation(self):
        del self.snapshots["account"]["resource"]["properties"]["immutableStorageWithVersioning"]
        self.snapshots["container"]["resource"]["properties"]["immutableStorageWithVersioning"] = None
        deadline = stamp(self.now + dt.timedelta(seconds=30))
        with patch("watchdog_schedule.capture", return_value=self.snapshots):
            with self.assertRaises(Inconclusive):
                register(self.directory, self.config, LEASE, deadline, now=self.now)
            with patch("azure_preflight.trial_container_observation", return_value={
                    "status": 200, "request_id": str(uuid.uuid4()), "client_request_id": str(uuid.uuid4()),
                    "container_immutability": False, "account_immutability": "unknown"}):
                register(self.directory, self.config, LEASE, deadline, now=self.now, trial_only=True)
        record = read_registration(self.directory, RUN)
        self.assertEqual(record["version"], 2)
        self.assertEqual(record["trial_observation"]["account_immutability"], "unknown")

    def test_trial_does_not_accept_enabled_versioning_or_immutability(self):
        for source, path in (("service", ("isVersioningEnabled",)),
                             ("account", ("immutableStorageWithVersioning", "enabled")),
                             ("container", ("immutableStorageWithVersioning", "enabled"))):
            snapshots = copy.deepcopy(self.snapshots)
            target = snapshots[source]["resource"]["properties"]
            for key in path[:-1]:
                target = target[key]
            target[path[-1]] = True
            with self.subTest(source=source), patch("watchdog_schedule.capture", return_value=snapshots):
                with self.assertRaises(Inconclusive):
                    register(self.directory, self.config, LEASE, stamp(self.now + dt.timedelta(seconds=30)),
                             now=self.now, trial_only=True)

    def test_credential_acquired_only_at_deadline_and_never_returned(self):
        self.arm(seconds=0.01)
        called = []
        time.sleep(0.03)
        answer = execute(self.directory, RUN, credential=lambda: "secret-token", worker=lambda config, lease, token: called.append((config["container"], lease, token)) or {"result": "local"})
        self.assertEqual(answer, {"result": "local"})
        self.assertEqual(called, [(NAME, LEASE, "secret-token")])
        self.assertNotIn("secret-token", json.dumps(answer))

    def test_separate_scheduled_process_survives_writer_sigkill_and_stale_snapshots(self):
        self.arm(seconds=2)
        marker = os.path.join(self.directory, "worked")
        credential_marker = os.path.join(self.directory, "credential-queried")
        script = '''import json,os,sys
from unittest.mock import patch
from watchdog_schedule import execute
from disposable_watchdog import verify_cutoff
def credential():
 open(sys.argv[3],"w").write("queried")
 return "test-watchdog-token"
def worker(config,lease,token):
 assert config["container"] == sys.argv[4] and lease == sys.argv[5] and token == "test-watchdog-token"
 replies=iter([(202,False,sys.argv[6]),(404,True,sys.argv[5])])
 def fake_exchange(account,path,method,headers):
  assert account == config["account"] and path == "/"+sys.argv[4]+"?restype=container"
  assert headers["Authorization"] == "Bearer test-watchdog-token"
  if method == "DELETE": assert headers["x-ms-lease-id"] == sys.argv[5]
  return next(replies)
 with patch("disposable_watchdog.exchange",side_effect=fake_exchange), patch("disposable_watchdog.time.sleep"):
  result=verify_cutoff(config,lease,token)
 assert result["result"] == "container_cutoff_observed"
 open(sys.argv[2],"w").write(config["container"])
 return result
assert execute(sys.argv[1],sys.argv[6],credential=credential,worker=worker)["result"] == "container_cutoff_observed"
'''
        env = {"PATH": os.defpath, "PYTHONPATH": str(HERE)}
        watchdog = subprocess.Popen([sys.executable, "-c", script, self.directory, marker,
                                     credential_marker, NAME, LEASE, RUN], env=env,
                                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.addCleanup(lambda: watchdog.poll() is None and watchdog.kill())
        writer = subprocess.Popen([sys.executable, "-c", "import os,time; assert 'ROCKSTREAM_G02_WATCHDOG_BEARER_TOKEN' not in os.environ; print('ready', flush=True); time.sleep(60)"],
                                  env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.addCleanup(lambda: writer.poll() is None and writer.kill())
        self.assertEqual(writer.stdout.readline().strip(), "ready")
        self.assertFalse(os.path.exists(credential_marker))
        os.kill(writer.pid, signal.SIGKILL)
        self.assertEqual(writer.wait(timeout=5), -signal.SIGKILL)
        writer.communicate(timeout=5)
        out, err = watchdog.communicate(timeout=6)
        self.assertEqual(watchdog.returncode, 0, err)
        self.assertNotIn("test-watchdog-token", out + err)
        self.assertEqual(Path(marker).read_text(), NAME)
        self.assertTrue(os.path.exists(credential_marker))
        self.assertGreater((dt.datetime.now(dt.timezone.utc) - self.now).total_seconds(), 1)

    def test_az_token_uses_private_profile_and_does_not_print_secret(self):
        with patch.dict(os.environ, {"AZURE_CONFIG_DIR": self.directory}), patch("watchdog_schedule.read_cli_json", return_value={"accessToken": "test.fake-token"}) as cli:
            self.assertEqual(az_token(), "test.fake-token")
            self.assertNotIn("test.fake-token", repr(cli.call_args))
        with patch.dict(os.environ, {"AZURE_CONFIG_DIR": self.directory}), patch("watchdog_schedule.read_cli_json", return_value={"accessToken": "bad\nsecret"}):
            with self.assertRaises(Inconclusive):
                az_token()


if __name__ == "__main__":
    unittest.main()
