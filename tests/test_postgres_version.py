"""Exercise the hosted PostgreSQL version check without a database."""
import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parent.parent


class PostgresVersion(unittest.TestCase):
    def test_exact_server_version_is_required(self):
        workflow = (ROOT / '.github/workflows/fast.yml').read_text()
        match = re.search(r'      - name: Verify PostgreSQL server version\n.*?        run: \|\n(.*?)(?=      - name:)', workflow, re.S)
        self.assertIsNotNone(match)
        script = textwrap.dedent(match.group(1))
        with tempfile.TemporaryDirectory() as directory:
            fake = Path(directory) / 'psql'
            fake.write_text('''#!/bin/sh
if [ "${FAKE_FAIL:-}" = all ]; then exit 7; fi
case "$*" in
  *server_version_num*) [ "${FAKE_FAIL:-}" != numeric ] || exit 7; printf '%s\\n' "$FAKE_VERSION" ;;
  *server_version*) printf '%s\\n' 'test PostgreSQL server' ;;
  *) exit 2 ;;
esac
''')
            fake.chmod(0o755)
            for version, succeeds in (('180007', True), ('180006', False), ('190000', False), ('', False)):
                with self.subTest(version=version):
                    env = dict(os.environ, PATH=directory + os.pathsep + os.environ['PATH'], FAKE_VERSION=version)
                    env.pop('FAKE_FAIL', None)
                    result = subprocess.run(['sh', '-e', '-c', script], env=env, capture_output=True)
                    self.assertEqual(result.returncode == 0, succeeds)
            for failure in ('all', 'numeric'):
                with self.subTest(failure=failure):
                    env = dict(os.environ, PATH=directory + os.pathsep + os.environ['PATH'], FAKE_VERSION='180007', FAKE_FAIL=failure)
                    self.assertNotEqual(subprocess.run(['sh', '-e', '-c', script], env=env, capture_output=True).returncode, 0)


if __name__ == '__main__':
    unittest.main()
