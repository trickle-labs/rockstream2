import concurrent.futures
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
from worker_allotments import MAX_U64, create_plan, reserve_worker


class WorkerAllotmentTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = os.path.realpath(temp.name)
        self.run = str(uuid.uuid4())
        self.ids = sorted([str(uuid.uuid4()), str(uuid.uuid4())])
        self.plan = {"version": 1, "run_id": self.run, "max_attempts": 8, "max_body_bytes": 10,
                     "workers": [{"id": self.ids[0], "attempts": 3, "body_bytes": 4},
                                 {"id": self.ids[1], "attempts": 5, "body_bytes": 6}]}

    def test_checked_totals_and_strict_workers(self):
        for changes in ({"max_attempts": 7}, {"max_body_bytes": 9}, {"max_attempts": True},
                        {"workers": self.plan["workers"] + [self.plan["workers"][0]]},
                        {"workers": [{"id": self.ids[0], "attempts": MAX_U64, "body_bytes": 0},
                                     {"id": self.ids[1], "attempts": 1, "body_bytes": 0}], "max_attempts": MAX_U64}):
            with self.subTest(changes=changes), self.assertRaises(Inconclusive):
                create_plan(self.directory, {**self.plan, **changes})
        self.assertEqual(os.listdir(self.directory), [])

    def test_v2_exact_response_allotments(self):
        plan = {**self.plan, "version": 2, "max_response_bytes": 6,
                "workers": [{**self.plan["workers"][0], "response_bytes_per_attempt": 2},
                            {**self.plan["workers"][1], "response_bytes_per_attempt": 0}]}
        anchor = create_plan(self.directory, plan)
        for worker in plan["workers"]:
            self.assertEqual(reserve_worker(self.directory, self.run, worker["id"], anchor), worker)
            ticket = Path(self.directory) / f"worker-{worker['id']}.ticket"
            self.assertEqual(json.loads(ticket.read_text()), {
                "version": 2, "run_id": self.run, "plan_sha256": anchor["plan_sha256"], "worker": worker,
            })

    def test_v2_response_totals_and_schema_fail_closed(self):
        worker = {**self.plan["workers"][0], "response_bytes_per_attempt": 2}
        plan = {**self.plan, "version": 2, "max_response_bytes": MAX_U64, "workers": [worker]}
        without_limit = {key: value for key, value in plan.items() if key != "max_response_bytes"}
        invalid_plans = (
            {**plan, "version": 1},
            without_limit,
            {**plan, "max_response_bytes": 5},
            {**plan, "max_response_bytes": True},
            {**plan, "workers": self.plan["workers"]},
            {**plan, "workers": [{**worker, "response_bytes_per_attempt": False}]},
            {**plan, "workers": [{**worker, "response_bytes_per_attempt": -1}]},
            {**plan, "workers": [{**worker, "response_bytes_per_attempt": MAX_U64}]},
            {**plan, "workers": [{**worker, "attempts": 1, "response_bytes_per_attempt": MAX_U64},
                                 {**self.plan["workers"][1], "response_bytes_per_attempt": 1}]},
        )
        for candidate in invalid_plans:
            with self.subTest(candidate=candidate), self.assertRaises(Inconclusive):
                create_plan(self.directory, candidate)
        self.assertEqual(os.listdir(self.directory), [])

    def test_one_ticket_per_worker_and_restart(self):
        digest = create_plan(self.directory, self.plan)
        with patch("worker_allotments.os.fsync", wraps=os.fsync) as sync:
            first = reserve_worker(self.directory, self.run, self.ids[0], digest)
            self.assertEqual(sync.call_count, 2)
        self.assertEqual(first, self.plan["workers"][0])
        ticket = Path(self.directory) / ("worker-" + self.ids[0] + ".ticket")
        self.assertEqual(json.loads(ticket.read_text())["plan_sha256"], digest["plan_sha256"])
        self.assertEqual(ticket.stat().st_mode & 0o777, 0o600)
        with self.assertRaises(Inconclusive):
            reserve_worker(self.directory, self.run, self.ids[0], digest)
        source = """
import json, sys
from azure_preflight import Inconclusive
from worker_allotments import reserve_worker
try:
    reserve_worker(*sys.argv[1:4], json.loads(sys.argv[4]))
except Inconclusive as exc:
    print(str(exc), file=sys.stderr)
    sys.exit(23)
"""
        env = {"PATH": os.defpath, "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": os.path.abspath(os.path.dirname(__file__))}
        def child(worker):
            cmd = [sys.executable, "-c", source, self.directory, self.run, worker, json.dumps(digest)]
            return subprocess.run(cmd, env=env, capture_output=True, timeout=10)
        duplicate = child(self.ids[0])
        self.assertEqual(duplicate.returncode, 23, duplicate.stderr)
        self.assertIn(b"already consumed", duplicate.stderr)
        fresh = child(self.ids[1])
        self.assertEqual(fresh.returncode, 0, fresh.stderr)
        # Negative control: deleting the ticket makes this same child succeed.
        ticket.unlink()
        mutant = child(self.ids[0])
        self.assertEqual(mutant.returncode, 0, mutant.stderr)

    def test_race_exactly_one_wins(self):
        digest = create_plan(self.directory, self.plan)
        def attempt(_):
            try:
                reserve_worker(self.directory, self.run, self.ids[0], digest)
                return True
            except Inconclusive:
                return False
        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
            self.assertEqual(sum(pool.map(attempt, range(32))), 1)

    def test_competing_processes_share_one_ticket(self):
        digest = create_plan(self.directory, self.plan)
        source = ("from worker_allotments import reserve_worker; import sys,json; "
                  "reserve_worker(*sys.argv[1:4], json.loads(sys.argv[4]))")
        env = {"PATH": os.defpath, "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": os.path.abspath(os.path.dirname(__file__))}
        cmd = [sys.executable, "-c", source, self.directory, self.run, self.ids[0], json.dumps(digest)]
        children = [subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    for _ in range(12)]
        self.assertEqual(sum(child.wait(timeout=10) == 0 for child in children), 1)

    def test_interrupted_plan_creation_never_starts_over(self):
        with patch("worker_allotments.os.fsync", side_effect=OSError("simulated sync failure")):
            with self.assertRaises(Inconclusive):
                create_plan(self.directory, self.plan)
        self.assertTrue((Path(self.directory) / "worker-plan.json").exists())
        with self.assertRaises(Inconclusive):
            create_plan(self.directory, self.plan)

    def test_failure_after_exclusive_create_never_reissues(self):
        digest = create_plan(self.directory, self.plan)
        with patch("worker_allotments.os.fsync", side_effect=OSError("simulated sync failure")):
            with self.assertRaises(Inconclusive):
                reserve_worker(self.directory, self.run, self.ids[0], digest)
        self.assertTrue((Path(self.directory) / ("worker-" + self.ids[0] + ".ticket")).exists())
        with self.assertRaises(Inconclusive):
            reserve_worker(self.directory, self.run, self.ids[0], digest)

    def test_plan_tampering_unknown_worker_and_untrusted_directory(self):
        digest = create_plan(self.directory, self.plan)
        with self.assertRaises(Inconclusive):
            reserve_worker(self.directory, self.run, str(uuid.uuid4()), digest)
        with self.assertRaises(Inconclusive):
            reserve_worker(self.directory, self.run, self.ids[0], {**digest, "plan_sha256": "0" * 64})
        path = Path(self.directory) / "worker-plan.json"
        plan = json.loads(path.read_text())
        plan["workers"][0]["attempts"] = 1
        path.write_text(json.dumps(plan, sort_keys=True, separators=(",", ":")) + "\n")
        with self.assertRaises(Inconclusive):
            reserve_worker(self.directory, self.run, self.ids[0], digest)
        os.chmod(self.directory, 0o755)
        with self.assertRaises(Inconclusive):
            reserve_worker(self.directory, self.run, self.ids[1], digest)

    def test_replaced_directory_cannot_reissue_ticket(self):
        anchor = create_plan(self.directory, self.plan)
        reserve_worker(self.directory, self.run, self.ids[0], anchor)
        old = Path(self.directory).with_name(Path(self.directory).name + "-moved")
        os.rename(self.directory, old)
        self.addCleanup(lambda: os.rename(old, self.directory) if old.exists() else None)
        os.mkdir(self.directory, 0o700)
        try:
            (Path(self.directory) / "worker-plan.json").write_bytes((old / "worker-plan.json").read_bytes())
            os.chmod(Path(self.directory) / "worker-plan.json", 0o600)
            with self.assertRaises(Inconclusive):
                reserve_worker(self.directory, self.run, self.ids[0], anchor)
            self.assertFalse((Path(self.directory) / ("worker-" + self.ids[0] + ".ticket")).exists())
        finally:
            (Path(self.directory) / "worker-plan.json").unlink()
            os.rmdir(self.directory)

    def test_symlinked_directory_is_rejected(self):
        with tempfile.TemporaryDirectory() as parent:
            link = Path(os.path.realpath(parent)) / "link"
            link.symlink_to(self.directory, target_is_directory=True)
            with self.assertRaises(Inconclusive):
                create_plan(str(link), self.plan)
        self.assertEqual(os.listdir(self.directory), [])


if __name__ == "__main__":
    unittest.main()
