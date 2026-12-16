"""Guard the supported Quint entrypoints against unverified cold-cache extraction."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
HELPER = ROOT / 'scripts/ensure-apalache-cache.sh'
SHA256 = '8ac8488422c30d552735bae11b92a2d014d8e02e8608702acc08f9a2d8a9abb2'


class ApalacheCache(unittest.TestCase):
    def test_verified_cache_skips_download_and_extraction(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            home = root / 'quint'
            executable = home / 'apalache-dist-0.62.4/apalache/bin/apalache-mc'
            executable.parent.mkdir(parents=True)
            executable.write_text('#!/bin/sh\nexit 0\n')
            executable.chmod(0o755)
            (home / '.apalache-dist-0.62.4.archive-sha256').write_text(SHA256 + '\n')
            tools = root / 'bin'
            tools.mkdir()
            for name in ('curl', 'tar'):
                command = tools / name
                command.write_text('#!/bin/sh\nexit 99\n')
                command.chmod(0o755)
            result = subprocess.run(
                [str(HELPER)], env=dict(os.environ, QUINT_HOME=str(home),
                                        PATH=str(tools) + os.pathsep + os.environ['PATH']),
                capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_bad_download_stops_each_supported_entrypoint_before_quint_or_tar(self):
        for script in ('models/g0/check.sh', 'models/g0/count-states.sh', 'models/g2/check.sh'):
            with self.subTest(script=script), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                tools = root / 'bin'
                tools.mkdir()
                bad_archive = root / 'bad.tgz'
                bad_archive.write_bytes(b'not the pinned Apalache archive')
                curl = tools / 'curl'
                curl.write_text(
                    '#!/bin/sh\n'
                    'while [ "$#" -gt 0 ]; do\n'
                    '  if [ "$1" = --output ]; then shift; cp "$BAD_ARCHIVE" "$1"; exit $?; fi\n'
                    '  shift\n'
                    'done\nexit 1\n'
                )
                curl.chmod(0o755)
                tar = tools / 'tar'
                tar.write_text('#!/bin/sh\ntouch "$TAR_CALLED"\nexit 0\n')
                tar.chmod(0o755)
                quint = tools / 'quint'
                quint.write_text('#!/bin/sh\ntouch "$QUINT_CALLED"\nexit 0\n')
                quint.chmod(0o755)
                env = dict(os.environ, QUINT=str(quint), QUINT_HOME=str(root / 'quint-home'),
                           BAD_ARCHIVE=str(bad_archive), TAR_CALLED=str(root / 'tar-called'),
                           QUINT_CALLED=str(root / 'quint-called'),
                           PATH=str(tools) + os.pathsep + os.environ['PATH'])
                result = subprocess.run(['sh', str(ROOT / script)], cwd=ROOT,
                                        env=env, capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('SHA-256 mismatch', result.stderr)
                self.assertFalse((root / 'tar-called').exists())
                self.assertFalse((root / 'quint-called').exists())


if __name__ == '__main__':
    unittest.main()
