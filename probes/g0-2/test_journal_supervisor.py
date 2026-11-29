import json
import os
import sys
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from journal_supervisor import supervise


class SupervisorTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = os.path.realpath(temp.name)
        self.run_id = str(uuid.uuid4())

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


if __name__ == "__main__":
    unittest.main()
