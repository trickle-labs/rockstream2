"""Exercise advisory dispatch and failure propagation without network access."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent


class AdvisoryWorkflow(unittest.TestCase):
    def test_both_lockfiles_are_checked_and_either_failure_fails(self):
        workflow = (ROOT / '.github/workflows/advisories.yml').read_text()
        body = workflow.split('      - name: Audit both lockfiles\n        run: |\n', 1)[1]
        script = '\n'.join(line[10:] for line in body.splitlines())
        with tempfile.TemporaryDirectory() as directory:
            cargo = Path(directory) / 'cargo'
            cargo.write_text('#!/bin/sh\nprintf "%s\\n" "$*" >> "$CALL_LOG"\n'
                             'case "$*" in *probes/*) exit "$STORAGE_RESULT";; '
                             '*) exit "$SEMANTIC_RESULT";; esac\n')
            cargo.chmod(0o755)
            for semantic, storage in ((0, 0), (1, 0), (0, 1), (1, 1)):
                with self.subTest(semantic=semantic, storage=storage):
                    log = Path(directory) / 'calls'
                    log.write_text('')
                    env = dict(os.environ, PATH=directory + ':' + os.environ['PATH'],
                               CALL_LOG=str(log), SEMANTIC_RESULT=str(semantic),
                               STORAGE_RESULT=str(storage))
                    result = subprocess.run(['bash', '-e', '-c', script], env=env, check=False)
                    calls = log.read_text().splitlines()
                    self.assertEqual(len(calls), 2)
                    self.assertIn('--file Cargo.lock', calls[0])
                    self.assertIn('--file probes/g0-2/slate/Cargo.lock', calls[1])
                    for call in calls:
                        self.assertIn('--deny unmaintained', call)
                        self.assertIn('--deny unsound', call)
                        self.assertNotIn('--ignore', call)
                    self.assertEqual(result.returncode == 0, semantic == storage == 0)


if __name__ == '__main__':
    unittest.main()
