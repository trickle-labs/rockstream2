import json
import os
import tempfile
import unittest
import uuid
from pathlib import Path

from journal_status import Inconclusive, inspect


class JournalStatusTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.directory_fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, self.directory_fd)
        self.run_id = str(uuid.uuid4())
        self.file = self.root / f"{self.run_id}-{uuid.uuid4()}.jsonl"
        self.header = {"version": 1, "event": "run", "run_id": self.run_id}
        self.dispatch = {"version": 1, "event": "dispatch", "id": str(uuid.uuid4()),
                         "method": "PUT", "path_sha256": "0" * 64, "body_bytes": 12}
        self.outcome = {"version": 1, "event": "outcome", "id": self.dispatch["id"],
                        "state": "terminal", "status": 201}

    def write(self, *rows):
        self.file.write_text("".join(json.dumps(row) + "\n" for row in rows))
        self.file.chmod(0o600)

    def inspect(self):
        return inspect(self.directory_fd, self.run_id)

    def test_counts_completed_and_unresolved_across_writer_files(self):
        self.write(self.header, self.dispatch, self.outcome)
        self.file = self.root / f"{self.run_id}-{uuid.uuid4()}.jsonl"
        lost = dict(self.dispatch, id=str(uuid.uuid4()))
        timed_out = dict(self.dispatch, id=str(uuid.uuid4()))
        ambiguity = dict(self.outcome, id=timed_out["id"], state="ambiguous", status=None)
        self.write(self.header, lost, timed_out, ambiguity)
        self.assertEqual(self.inspect(), {"files": 2, "attempts": 3, "unresolved": 2})

    def test_refuses_unknown_or_inconsistent_records(self):
        for outcome in (dict(self.outcome, status=202), dict(self.outcome, version=True),
                        dict(self.outcome, id=str(uuid.uuid4())), dict(self.outcome, extra="unexpected")):
            with self.subTest(outcome=outcome):
                self.write(self.header, self.dispatch, outcome)
                with self.assertRaises(Inconclusive):
                    self.inspect()
        self.write(self.header, self.dispatch, self.outcome, self.outcome)
        with self.assertRaises(Inconclusive):
            self.inspect()

    def test_refuses_truncated_and_duplicate_keys(self):
        for invalid in (b'{"version":1', b'{"version":1,"version":1}\n'):
            with self.subTest(invalid=invalid):
                self.write(self.header, self.dispatch, self.outcome)
                with self.file.open("ab") as stream:
                    stream.write(invalid)
                with self.assertRaises(Inconclusive):
                    self.inspect()

    def test_refuses_missing_foreign_or_symlink_files(self):
        with self.assertRaises(Inconclusive):
            self.inspect()
        self.write(self.header, self.dispatch, self.outcome)
        foreign = self.root / f"{uuid.uuid4()}-{uuid.uuid4()}.jsonl"
        self.file.rename(foreign)
        with self.assertRaises(Inconclusive):
            self.inspect()
        self.file.symlink_to(foreign)
        foreign.unlink()
        with self.assertRaises(Inconclusive):
            self.inspect()


if __name__ == "__main__":
    unittest.main()
