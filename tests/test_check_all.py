"""Check that the complete baseline invokes all existing gates and fails closed."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent


class CheckAll(unittest.TestCase):
    def test_order_and_failures(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'scripts').mkdir()
            (root / 'bin').mkdir()
            (root / 'scripts/check-all.sh').write_text((ROOT / 'scripts/check-all.sh').read_text())
            stub = '#!/bin/sh\ncommand="${0##*/}"\n[ "$#" -eq 0 ] || command="$command $*"\necho "$command" >> "$LOG"\n[ "$command" != "$FAIL" ]\n'
            for name in ('check-fast.sh', 'check-silo.sh'):
                path = root / 'scripts' / name
                path.write_text(stub)
                path.chmod(0o755)
            for name in ('cargo', 'python3'):
                binary = root / 'bin' / name
                binary.write_text(stub)
                binary.chmod(0o755)
            steps = ['python3 -B -m unittest discover -s tests -p docs_links_test.py',
                     'python3 -B scripts/check_doc_links.py', 'check-fast.sh',
                     'cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml',
                     'check-silo.sh']
            for failure, expected in [('', steps)] + [(step, steps[:index + 1])
                                                      for index, step in enumerate(steps)]:
                with self.subTest(failure=failure):
                    log = root / 'log'
                    log.write_text('')
                    env = dict(os.environ, LOG=str(log), FAIL=failure,
                               PATH=str(root / 'bin') + os.pathsep + os.environ['PATH'])
                    result = subprocess.run(['sh', str(root / 'scripts/check-all.sh')], env=env)
                    self.assertEqual(result.returncode == 0, not failure)
                    self.assertEqual(log.read_text().splitlines(), expected)


if __name__ == '__main__':
    unittest.main()
