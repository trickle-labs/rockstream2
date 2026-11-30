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
            stub = '#!/bin/sh\necho "${0##*/}" >> "$LOG"\n[ "${0##*/}" != "$FAIL" ]\n'
            for name in ('check-fast.sh', 'check-silo.sh'):
                path = root / 'scripts' / name
                path.write_text(stub)
                path.chmod(0o755)
            cargo = root / 'bin/cargo'
            cargo.write_text(stub)
            cargo.chmod(0o755)
            for failure, expected in (('', ['check-fast.sh', 'cargo', 'check-silo.sh']),
                                      ('check-fast.sh', ['check-fast.sh']),
                                      ('cargo', ['check-fast.sh', 'cargo']),
                                      ('check-silo.sh', ['check-fast.sh', 'cargo', 'check-silo.sh'])):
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
