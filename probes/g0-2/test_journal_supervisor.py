import hashlib
import json
import os
import stat
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import Mock, patch

from journal_supervisor import COLD_COMMANDS, SYNTHETIC_COMMANDS, drain_evidence, handoff_matches, supervise


class SupervisorTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = os.path.realpath(temp.name)
        self.run_id = str(uuid.uuid4())

    def test_private_handoff_uses_fixed_child_and_minimal_environment(self):
        parent = Path(self.directory)
        journal, evidence = parent / "journal", parent / "evidence"
        for path in (journal, evidence):
            path.mkdir(mode=0o700)
        child = parent / "probe"
        child.write_text(f"#!{sys.executable}\n"
                         "import os, sys, time\n"
                         "assert sys.argv[1:] == ['azure-serialized-worker']\n"
                         "assert 'ROCKSTREAM_G02_BACKEND' not in os.environ\n"
                         "assert 'AZURE_STORAGE_ACCESS_KEY' not in os.environ\n"
                         "assert os.getcwd() == os.environ['TMPDIR']\n"
                         "with open('scratch.bin', 'wb') as scratch:\n"
                         "    scratch.write(os.urandom(16384))\n"
                         "    scratch.flush()\n"
                         "    os.fsync(scratch.fileno())\n"
                         "time.sleep(0.16)\n"
                         "os.remove('scratch.bin')\n"
                         "sys.stdout.buffer.write(sys.stdin.buffer.read())\n")
        child.chmod(0o700)
        packet = b'{"version":2,"private_test_data":"input"}\n'
        with patch.dict(os.environ, {"AZURE_STORAGE_ACCESS_KEY": "not-propagated"}):
            result = supervise(str(journal), self.run_id, [str(child), "azure-serialized-worker"], 3,
                               evidence_directory=str(evidence), evidence_limit=1024, handoff=packet,
                               verify_executable=lambda: None)
        self.assertEqual(result["process"], {"state": "exited", "returncode": 0})
        self.assertEqual((evidence / "stdout.bin").read_bytes(), packet)
        scratch_usage = result["resources"]["scratch"]
        self.assertEqual(scratch_usage["state"], "observed")
        self.assertGreaterEqual(scratch_usage["sampled_peak_bytes"], 16384)
        self.assertEqual(scratch_usage["remaining_bytes"], 0)
        self.assertGreater(scratch_usage["sample_count"], 1)
        if sys.platform in ("darwin", "linux"):
            self.assertGreater(result["resources"]["process"]["peak_rss_bytes"], 0)

    def test_bad_handoff_cannot_spawn(self):
        invocation = [sys.executable, "azure-serialized-worker"]
        for args, packet, capture in ((invocation, b"", True), (invocation, b"x"*4097, True),
                                       ([sys.executable, "-c", "pass"], b"x", True),
                                       (invocation, b"x", False)):
            with self.subTest(args=args, size=len(packet), capture=capture), patch("subprocess.Popen") as spawn:
                captures = {"evidence_directory": self.directory, "evidence_limit": 16} if capture else {}
                result = supervise(self.directory, self.run_id, args, 1, handoff=packet, **captures)
                self.assertEqual(result["journal"]["reason"], "invalid_handoff")
                spawn.assert_not_called()

    def test_scratch_sampling_cannot_extend_the_capture_deadline(self):
        with patch("journal_supervisor.selectors.DefaultSelector") as factory, \
                patch("journal_supervisor.time.monotonic", side_effect=[10, 12]):
            selector = factory.return_value.__enter__.return_value
            selector.get_map.return_value = True
            sample = Mock()
            self.assertEqual(drain_evidence(sys, {"stdout": 1}, 16, 11, sample=sample), "timeout")
            sample.assert_called_once()
            selector.select.assert_not_called()

    def test_layout_handoff_requires_matching_exact_command(self):
        layout = [sys.executable, "azure-layout-worker"]
        metadata = [sys.executable, "azure-serialized-worker"]
        for argv, packet in (
            (layout, None),
            (layout, b'{"version":2}'),
            (layout, b'{"version":3}'),
            (layout, b'{"version":2,"version":3,"copy":{}}'),
            (metadata, b'{"version":3,"copy":{}}'),
            (metadata, b'{"version":2,"copy":{}}'),
            (layout + ["extra"], b'{"version":3,"copy":{}}'),
        ):
            with self.subTest(argv=argv, packet=packet), patch("subprocess.Popen") as spawn:
                result = supervise(self.directory, self.run_id, argv, 1,
                                   evidence_directory=self.directory, evidence_limit=1024,
                                   handoff=packet, verify_executable=lambda: None)
                self.assertEqual(result["journal"]["reason"], "invalid_handoff")
                spawn.assert_not_called()

    def test_exact_hybrid_capability_and_role_gate(self):
        command = "azure-crash-publish-worker"
        capability = {"directory": f"/private/{self.run_id}", "device": 1, "inode": 2, "max_bytes": 16}
        crash = {"publish": {}, "recover": {}, "publish_journal": {}, "recover_journal": {},
                 "point": "after-cas", "recover_copy": capability}
        grant = {"version": 5, "role": "publish", "run_id": self.run_id, "crash": crash}
        self.assertTrue(handoff_matches(json.dumps(grant).encode(), command))
        for invalid in (
            {**grant, "version": 4},
            {**grant, "role": "recover"},
            {**grant, "copy": capability},
            {**grant, "proof_sha256": "a" * 64},
            {**grant, "crash": {**crash, "point": "wrong"}},
            {**grant, "crash": {**crash, "recover_copy": {**capability, "max_bytes": 0}}},
            {**grant, "crash": {**crash, "recover_copy": {**capability, "directory": "/private/other"}}},
        ):
            with self.subTest(invalid=invalid):
                self.assertFalse(handoff_matches(json.dumps(invalid).encode(), command))

    def test_synthetic_crash_handoff_requires_publisher_copy_and_exact_version(self):
        publish, recover = "azure-crash-publish-worker", "azure-crash-recover-worker"
        copy = {"directory": f"/private/{self.run_id}", "device": 1, "inode": 2, "max_bytes": 16}
        crash = {"publish": {}, "recover": {}, "publish_journal": {}, "recover_journal": {},
                 "point": "synthetic-replay", "publish_copy": copy}
        grant = {"version": 9, "role": "publish", "run_id": self.run_id, "crash": crash}
        self.assertTrue(handoff_matches(json.dumps(grant).encode(), publish))
        self.assertTrue(handoff_matches(json.dumps({**grant, "role": "recover", "proof_sha256": "a" * 64}).encode(), recover))
        for invalid, command in (
            ({**grant, "version": 4}, publish),
            ({**grant, "version": 5}, publish),
            ({**grant, "role": "recover"}, recover),
            ({**grant, "crash": {**crash, "recover_copy": copy}}, publish),
            ({**grant, "crash": {**crash, "publish_copy": None}}, publish),
            ({**grant, "crash": {**crash, "point": "mid-apply"}}, publish),
            ({**grant, "crash": {**crash, "publish_copy": {**copy, "max_bytes": True}}}, publish),
            (grant, "azure-serialized-worker"),
        ):
            with self.subTest(version=invalid["version"], command=command):
                self.assertFalse(handoff_matches(json.dumps(invalid).encode(), command))

    def test_synthetic_handoff_is_fixed_and_excludes_other_workloads(self):
        command = "azure-synthetic-write-worker"
        grant = {"version": 6, "synthetic": "paired-write"}
        self.assertTrue(handoff_matches(json.dumps(grant).encode(), command))
        for invalid, wrong_command in (
            ({"version": 6}, command),
            ({**grant, "synthetic": "paired-read"}, command),
            ({**grant, "copy": {}}, command),
            ({**grant, "crash": {}}, command),
            ({**grant, "proof_sha256": "a" * 64}, command),
            ({**grant, "version": 2}, "azure-serialized-worker"),
            (grant, "azure-layout-worker"),
        ):
            with self.subTest(invalid=invalid, command=wrong_command):
                self.assertFalse(handoff_matches(json.dumps(invalid).encode(), wrong_command))
        for argv, packet in (
            ([sys.executable, command], None),
            ([sys.executable, command, "extra"], json.dumps(grant).encode()),
        ):
            with patch("subprocess.Popen") as spawn:
                result = supervise(self.directory, self.run_id, argv, 1,
                                   evidence_directory=self.directory, evidence_limit=1024,
                                   handoff=packet, verify_executable=lambda: None)
                self.assertEqual(result["journal"]["reason"], "invalid_handoff")
                spawn.assert_not_called()

    def test_cold_handoff_requires_fixed_roles_shared_copy_binding_and_deadline(self):
        copy = {"directory": str(Path(self.directory, self.run_id)), "device": 1, "inode": 2,
                "write_bytes": 25, "history_bytes": 10, "max_bytes": 35}
        writer = {"version": 8, "run_id": self.run_id, "cold_role": "write", "cold_plan": {}, "cold_copy": copy}
        self.assertTrue(handoff_matches(json.dumps(writer).encode(), COLD_COMMANDS["write"]))
        for role in ("delta", "history"):
            packet = {**writer, "cold_role": role, "proof_sha256": "a" * 64}
            self.assertTrue(handoff_matches(json.dumps(packet).encode(), COLD_COMMANDS[role]))
            self.assertFalse(handoff_matches(json.dumps(packet).encode(), COLD_COMMANDS["write"]))
            packet.pop("proof_sha256")
            self.assertFalse(handoff_matches(json.dumps(packet).encode(), COLD_COMMANDS[role]))
        for invalid in (
            {**writer, "synthetic_plan": {}},
            {**writer, "copy": copy},
            {**writer, "proof_sha256": "a" * 64},
            {**writer, "cold_copy": {**copy, "history_bytes": 11}},
            {**writer, "cold_copy": {**copy, "directory": str(Path(self.directory, "wrong"))}},
            {**writer, "cold_copy": {**copy, "history_bytes": True}},
        ):
            self.assertFalse(handoff_matches(json.dumps(invalid).encode(), COLD_COMMANDS["write"]))
        with patch("subprocess.Popen") as spawn:
            result = supervise(self.directory, self.run_id, [sys.executable, COLD_COMMANDS["write"]], 1,
                               evidence_directory=self.directory, evidence_limit=1024,
                               handoff=json.dumps(writer).encode(), verify_executable=lambda: None)
            self.assertEqual(result["journal"]["reason"], "invalid_deadline")
            spawn.assert_not_called()

    def test_crash_requires_exact_readiness_and_its_own_signal(self):
        for name, body, expected in (
            ("ready", "os.write(1, b'RE'); os.write(1, b'ADY\\n'); time.sleep(10)", "killed_at_ready"),
            ("tail", "os.write(1, b'READY\\nextra'); time.sleep(10)", "killed_after_evidence_failure"),
            ("self", "os.kill(os.getpid(), 9)", "signaled"),
        ):
            with self.subTest(name=name):
                root = Path(self.directory, name)
                root.mkdir(mode=0o700)
                journal, evidence = root / "journal", root / "evidence"
                journal.mkdir(mode=0o700)
                evidence.mkdir(mode=0o700)
                child = root / "probe"
                child.write_text(f"#!{sys.executable}\nimport os, time\n{body}\n")
                child.chmod(0o700)
                result = supervise(str(journal), self.run_id, [str(child), "azure-crash-publish-worker"], 2,
                                   evidence_directory=str(evidence), evidence_limit=64,
                                   handoff=b'{"version":4,"role":"publish","crash":{}}',
                                   verify_executable=lambda: None, absolute_deadline=time.monotonic() + 2)
                self.assertEqual(result["process"], {"state": expected, "returncode": -9})
                if name == "ready":
                    self.assertEqual((evidence / "stdout.bin").read_bytes(), b"READY\n")
                    if sys.platform in ("darwin", "linux"):
                        self.assertGreater(result["resources"]["process"]["peak_rss_bytes"], 0)

    def test_synthetic_pair_requires_exact_role_and_shared_absolute_deadline(self):
        plan = {"version": 7, "synthetic_plan": {}, "synthetic_role": "delta",
                "proof_sha256": "a" * 64}
        packet = json.dumps(plan).encode()
        argv = [sys.executable, SYNTHETIC_COMMANDS["delta"]]
        self.assertTrue(handoff_matches(packet, argv[1]))
        self.assertFalse(handoff_matches(packet, SYNTHETIC_COMMANDS["history"]))
        for altered in ({**plan, "synthetic_role": "write"}, {**plan, "crash": {}},
                        {key: value for key, value in plan.items() if key != "proof_sha256"}):
            self.assertFalse(handoff_matches(json.dumps(altered).encode(), argv[1]))
        with patch("journal_supervisor.subprocess.Popen") as spawn:
            result = supervise(self.directory, self.run_id, argv, 1, handoff=packet,
                               evidence_directory=self.directory, evidence_limit=1024,
                               verify_executable=lambda: None)
            self.assertEqual(result["journal"]["reason"], "invalid_deadline")
            spawn.assert_not_called()

    def test_clean_synthetic_writer_returns_stopped_journal_hash(self):
        root = Path(self.directory)
        journal, evidence = root / "journal", root / "evidence"
        for path in (journal, evidence):
            path.mkdir(mode=0o700)
        probe = root / "probe"
        journal_bytes = (json.dumps({"version": 1, "event": "run", "run_id": self.run_id}) + "\n").encode()
        name = journal / f"{self.run_id}-{uuid.uuid4()}.jsonl"
        probe.write_text(f"#!{sys.executable}\n"
                         "import os\n"
                         f"fd = os.open({str(name)!r}, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)\n"
                         f"os.write(fd, {journal_bytes!r})\n"
                         "os.close(fd)\n")
        probe.chmod(0o700)
        packet = b'{"version":7,"synthetic_plan":{},"synthetic_role":"write"}'
        result = supervise(str(journal), self.run_id, [str(probe), SYNTHETIC_COMMANDS["write"]], 2,
                           evidence_directory=str(evidence), evidence_limit=1024, handoff=packet,
                           verify_executable=lambda: None, absolute_deadline=time.monotonic() + 2)
        self.assertEqual(result["process"], {"state": "exited", "returncode": 0})
        self.assertEqual(result["journal"].get("journal_sha256"), hashlib.sha256(journal_bytes).hexdigest())

    def test_nonempty_directory_and_missing_writer_are_distinct(self):
        sentinel = Path(self.directory) / "sentinel"
        sentinel.write_text("preserve")
        result = supervise(self.directory, self.run_id, [sys.executable, "-c", "pass"], 1)
        self.assertEqual(result["process"]["state"], "not_started")
        self.assertEqual(result["journal"]["state"], "inconclusive")
        self.assertEqual(sentinel.read_text(), "preserve")
        sentinel.unlink()
        result = supervise(self.directory, self.run_id, ["/no/such/executable"], 1)
        self.assertEqual(result["process"]["state"], "launch_failed")
        self.assertEqual(result["cleanup"], "disabled")

    def test_failed_writer_and_missing_journal_are_separately_reported(self):
        result = supervise(self.directory, self.run_id, [sys.executable, "-c", "raise SystemExit(9)"], 2)
        self.assertEqual(result["process"], {"state": "failed", "returncode": 9})
        self.assertEqual(result["journal"]["state"], "inconclusive")
        self.assertEqual(result["quiescence"], "unverified")
        self.assertEqual(result["provider_lifecycle"], "unverified")
        self.assertEqual(result["cleanup"], "disabled")

    def test_valid_terminal_journal_does_not_authorize_cleanup(self):
        program = r'''
import json,os,uuid
run=os.environ["ROCKSTREAM_G02_RUN_ID"]
path=os.path.join(os.environ["ROCKSTREAM_G02_JOURNAL_DIR"], run+"-"+str(uuid.uuid4())+".jsonl")
fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
ident=str(uuid.uuid4())
rows=[{"version":1,"event":"run","run_id":run},
      {"version":1,"event":"dispatch","id":ident,"method":"PUT","path_sha256":"0"*64,"body_bytes":1},
      {"version":1,"event":"outcome","id":ident,"state":"terminal","status":201}]
os.write(fd,"".join(json.dumps(row)+"\n" for row in rows).encode());os.fsync(fd);os.close(fd)
'''
        result = supervise(self.directory, self.run_id, [sys.executable, "-c", program], 3)
        self.assertEqual(result["process"]["state"], "exited")
        self.assertEqual(result["journal"], {"state": "no_unresolved_observed", "files": 1,
                                             "attempts": 1, "unresolved": 0})
        self.assertEqual(result["quiescence"], "unverified")
        self.assertEqual(result["cleanup"], "disabled")

    def test_malformed_journal_is_inconclusive_even_when_writer_exits(self):
        program = r'''
import os,uuid
run=os.environ["ROCKSTREAM_G02_RUN_ID"]
path=os.path.join(os.environ["ROCKSTREAM_G02_JOURNAL_DIR"],run+"-"+str(uuid.uuid4())+".jsonl")
fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
os.write(fd,b"broken");os.close(fd)
'''
        result = supervise(self.directory, self.run_id, [sys.executable, "-c", program], 2)
        self.assertEqual(result["process"]["state"], "exited")
        self.assertEqual(result["journal"]["state"], "inconclusive")
        self.assertEqual(result["cleanup"], "disabled")

    def test_directory_replacement_is_a_separate_inconclusive_result(self):
        with tempfile.TemporaryDirectory() as parent:
            directory = Path(os.path.realpath(parent)) / "run"
            directory.mkdir(mode=0o700)
            program = r'''
import os
path=os.environ["ROCKSTREAM_G02_JOURNAL_DIR"]
os.rename(path,path+"-moved");os.mkdir(path,0o700)
'''
            result = supervise(str(directory), self.run_id, [sys.executable, "-c", program], 2)
            self.assertEqual(result["process"]["state"], "exited")
            self.assertEqual(result["journal"]["state"], "inconclusive")
            self.assertEqual(result["journal"]["reason"], "journal_or_directory_changed")
            self.assertEqual(result["cleanup"], "disabled")

    def test_child_does_not_inherit_azure_credentials_or_backend(self):
        program = r'''
import os
assert "AZURE_STORAGE_ACCESS_KEY" not in os.environ
assert os.environ["ROCKSTREAM_G02_BACKEND"] == "silo"
'''
        with patch.dict(os.environ, {"AZURE_STORAGE_ACCESS_KEY": "dummy", "ROCKSTREAM_G02_BACKEND": "azure"}):
            result = supervise(self.directory, self.run_id, [sys.executable, "-c", program], 2)
        self.assertEqual(result["process"]["state"], "exited")
        self.assertEqual(result["journal"]["state"], "inconclusive")

    def test_invalid_input_does_not_launch(self):
        for timeout in (0, -1, 121, float("nan"), float("inf")):
            with self.subTest(timeout=timeout):
                result = supervise(self.directory, self.run_id, [sys.executable, "-c", "pass"], timeout)
                self.assertEqual(result["process"]["state"], "not_started")
                self.assertEqual(result["cleanup"], "disabled")

    def test_invalid_response_allowance_does_not_launch(self):
        for response_per_attempt in (True, -1, 2**63):
            with self.subTest(response_per_attempt=response_per_attempt), \
                    patch("journal_supervisor.subprocess.Popen") as child:
                limits = {"attempts": 2, "body_bytes": 13, "response_bytes_per_attempt": response_per_attempt}
                result = supervise(self.directory, self.run_id, [sys.executable, "-c", "pass"], 1, limits)
                self.assertEqual(result["journal"], {"state": "inconclusive", "reason": "invalid_input"})
                child.assert_not_called()


    def capture(self, program, limit, timeout=3):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        evidence = Path(os.path.realpath(temp.name))
        result = supervise(self.directory, self.run_id, [sys.executable, "-c", program], timeout,
                           evidence_directory=str(evidence), evidence_limit=limit)
        return result, evidence

    def test_evidence_captures_both_pipes_with_exact_bound_and_private_files(self):
        program = """
import os
for _ in range(16):
    os.write(2, b"err!" * 2048)
    os.write(1, b"out!" * 2048)
"""
        result, evidence = self.capture(program, 131072)
        self.assertEqual(result["process"], {"state": "exited", "returncode": 0})
        self.assertEqual(result["evidence"], {"state": "complete", "stdout_bytes": 131072,
                                              "stderr_bytes": 131072})
        for name, value in (("stdout", b"out!"), ("stderr", b"err!")):
            path = evidence / (name + ".bin")
            self.assertEqual(path.read_bytes(), value * 32768)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        self.assertEqual(list(Path(self.directory).iterdir()), [])

    def test_evidence_overflow_retains_only_bounded_prefix_and_reaps_writer(self):
        for stream in (1, 2):
            with self.subTest(stream=stream):
                program = f"import os, time; os.write({stream}, b'x' * 17); time.sleep(60)"
                result, evidence = self.capture(program, 16)
                self.assertEqual(result["process"], {"state": "killed_after_evidence_failure", "returncode": -9})
                name = "stdout" if stream == 1 else "stderr"
                self.assertEqual(result["evidence"]["state"], "inconclusive")
                self.assertEqual(result["evidence"]["reason"], "byte_limit_exceeded")
                self.assertEqual(result["evidence"][name + "_bytes"], 16)
                self.assertEqual((evidence / (name + ".bin")).read_bytes(), b"x" * 16)
                self.assertEqual(result["cleanup"], "disabled")

    def test_evidence_timeout_retains_observed_prefix_and_disclaims_completeness(self):
        program = "import os, time; os.write(1, b'ready'); time.sleep(60)"
        result, evidence = self.capture(program, 1024, timeout=0.5)
        self.assertEqual(result["process"], {"state": "killed_after_timeout", "returncode": -9})
        self.assertEqual(result["evidence"], {"state": "inconclusive", "reason": "timeout",
                                              "stdout_bytes": 5, "stderr_bytes": 0})
        self.assertEqual((evidence / "stdout.bin").read_bytes(), b"ready")

    def test_evidence_capture_keeps_complete_output_from_signaled_writer(self):
        program = "import os, signal; os.write(2, b'ready'); os.kill(os.getpid(), signal.SIGKILL)"
        result, evidence = self.capture(program, 32)
        self.assertEqual(result["process"], {"state": "signaled", "returncode": -9})
        self.assertEqual(result["evidence"], {"state": "complete", "stdout_bytes": 0,
                                              "stderr_bytes": 5})
        self.assertEqual((evidence / "stderr.bin").read_bytes(), b"ready")

    def test_evidence_refuses_journal_directory_or_existing_files_before_launch(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(os.path.realpath(directory))
            sentinel = evidence / "stdout.bin"
            sentinel.write_bytes(b"preserve")
            with patch("journal_supervisor.subprocess.Popen") as child:
                for candidate in (self.directory, str(evidence)):
                    result = supervise(self.directory, self.run_id, [sys.executable, "-c", "pass"], 1,
                                       evidence_directory=candidate, evidence_limit=16)
                    self.assertEqual(result["process"]["state"], "not_started")
                    self.assertEqual(result["evidence"]["state"], "inconclusive")
                child.assert_not_called()
            self.assertEqual(sentinel.read_bytes(), b"preserve")

    def test_evidence_limit_requires_an_explicit_private_output_directory(self):
        with patch("journal_supervisor.subprocess.Popen") as child:
            result = supervise(self.directory, self.run_id, [sys.executable, "-c", "pass"], 1,
                               evidence_limit=16)
            self.assertEqual(result["journal"], {"state": "inconclusive", "reason": "invalid_input"})
            child.assert_not_called()


if __name__ == "__main__":
    unittest.main()
