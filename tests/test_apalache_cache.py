"""Guard the supported Quint entrypoints against unverified cold-cache extraction."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parent.parent
HELPER = ROOT / 'scripts/ensure-apalache-cache.sh'
CACHE_PINS = {
    '0.62.4': '8ac8488422c30d552735bae11b92a2d014d8e02e8608702acc08f9a2d8a9abb2',
    '0.63.0': '0d135c7a5756a0bb47174a6767ca05dbebbc6ad3e2254f0f19fa574ea86d4da8',
}


class ApalacheCache(unittest.TestCase):
    def test_verified_cache_skips_download_and_extraction(self):
        for version, digest in CACHE_PINS.items():
            with self.subTest(version=version), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                home = root / 'quint'
                executable = home / f'apalache-dist-{version}/apalache/bin/apalache-mc'
                executable.parent.mkdir(parents=True)
                executable.write_text('#!/bin/sh\nexit 0\n')
                executable.chmod(0o755)
                (home / f'.apalache-dist-{version}.archive-sha256').write_text(digest + '\n')
                tools = root / 'bin'
                tools.mkdir()
                for name in ('curl', 'tar'):
                    command = tools / name
                    command.write_text('#!/bin/sh\nexit 99\n')
                    command.chmod(0o755)
                result = subprocess.run(
                    [str(HELPER)], env=dict(os.environ, QUINT_HOME=str(home),
                                            APALACHE_VERSION=version,
                                            PATH=str(tools) + os.pathsep + os.environ['PATH']),
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_unsupported_version_fails_before_download(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            curl = root / 'curl'
            curl.write_text('#!/bin/sh\ntouch "$CALLED"\nexit 1\n')
            curl.chmod(0o755)
            result = subprocess.run(
                [str(HELPER)], env=dict(os.environ, QUINT_HOME=str(root / 'quint'),
                                        APALACHE_VERSION='0.64.0', CALLED=str(root / 'called'),
                                        PATH=str(root) + os.pathsep + os.environ['PATH']),
                capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 2)
            self.assertIn('unsupported Apalache version', result.stderr)
            self.assertFalse((root / 'called').exists())

    def test_concurrent_cold_starts_install_once(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'apalache-mc'
            source.write_text('#!/bin/sh\nexit 0\n')
            source.chmod(0o755)
            archive = root / 'apalache.tgz'
            with tarfile.open(archive, 'w:gz') as package:
                package.add(source, arcname='apalache/bin/apalache-mc')
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            helper = root / 'ensure-apalache-cache.sh'
            version = '0.62.4'
            helper.write_text(HELPER.read_text().replace(CACHE_PINS[version], digest))
            helper.chmod(0o755)

            tools = root / 'bin'
            tools.mkdir()
            curl_calls, tar_calls = root / 'curl-calls', root / 'tar-calls'
            curl_blocked = root / 'curl-blocked'
            lock_wait_seen = root / 'lock-wait-seen'
            quint_home = root / 'quint-home'
            lock = quint_home / f'.apalache-dist-{version}.lock'
            curl = tools / 'curl'
            # Hold the mock download until a competing mkdir attempt fails.
            curl.write_text(
                '#!/bin/sh\n'
                'while [ "$#" -gt 0 ]; do\n'
                '  if [ "$1" = --output ]; then shift; '
                'i=0; while [ ! -e "$LOCK_WAIT_SEEN" ]; do '
                '[ -e "$CURL_BLOCKED" ] || touch "$CURL_BLOCKED" || '
                '{ echo "could not record blocked mock download" >&2; exit 1; }; '
                'i=$((i + 1)); [ "$i" -lt 120 ] || '
                '{ echo "mock download timed out waiting for a competing cache-lock mkdir" >&2; exit 1; }; '
                '"$REAL_SLEEP" 0.25; done; '
                'echo call >> "$CURL_CALLS"; cp "$FIXTURE" "$1"; exit $?; fi\n'
                '  shift\n'
                'done\nexit 1\n'
            )
            curl.chmod(0o755)
            mkdir = tools / 'mkdir'
            mkdir.write_text(
                '#!/bin/sh\n'
                'if [ "$#" -eq 1 ] && [ "$1" = "$LOCK_DIR" ]; then\n'
                '  "$REAL_MKDIR" "$@"\n'
                '  status=$?\n'
                '  if [ "$status" -ne 0 ]; then\n'
                '    touch "$LOCK_WAIT_SEEN" || { echo "could not signal failed cache-lock mkdir"; exit 1; }\n'
                '  fi\n'
                '  exit "$status"\n'
                'fi\n'
                'exec "$REAL_MKDIR" "$@"\n'
            )
            mkdir.chmod(0o755)
            tar = tools / 'tar'
            tar.write_text('#!/bin/sh\necho call >> "$TAR_CALLS"\nexec "$REAL_TAR" "$@"\n')
            tar.chmod(0o755)
            env = dict(os.environ, QUINT_HOME=str(quint_home),
                       FIXTURE=str(archive), CURL_CALLS=str(curl_calls),
                       TAR_CALLS=str(tar_calls), CURL_BLOCKED=str(curl_blocked),
                       LOCK_WAIT_SEEN=str(lock_wait_seen),
                       LOCK_DIR=str(lock), REAL_MKDIR=shutil.which('mkdir'),
                       REAL_SLEEP=shutil.which('sleep'),
                       REAL_TAR=shutil.which('tar'),
                       PATH=str(tools) + os.pathsep + os.environ['PATH'])
            processes = [
                subprocess.Popen([str(helper)], env=env, stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, text=True)
            ]
            try:
                owner = processes[0]
                # Start the contender after the owner blocks in the mock download.
                for _ in range(400):
                    if curl_blocked.is_file() or owner.poll() is not None:
                        break
                    time.sleep(0.1)
                owner_status = owner.poll()
                if (not curl_blocked.is_file() or not lock.is_dir()
                        or lock_wait_seen.exists() or owner_status is not None):
                    owner_output = owner.communicate() if owner_status is not None else 'owner still running'
                    self.fail(f'cache-lock owner did not block in mock curl while holding the lock: {owner_output}')
                processes.append(subprocess.Popen(
                    [str(helper)], env=env, stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE, text=True,
                ))
                results = [process.communicate(timeout=40) + (process.returncode,)
                           for process in processes]
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.kill()
                    process.communicate()
            self.assertTrue(all(status == 0 for _, stderr, status in results), results)
            self.assertEqual(curl_calls.read_text().splitlines(), ['call'])
            self.assertEqual(tar_calls.read_text().splitlines(), ['call'])
            home = Path(env['QUINT_HOME'])
            self.assertEqual((home / f'.apalache-dist-{version}.archive-sha256').read_text(), digest + '\n')
            self.assertTrue((home / f'apalache-dist-{version}/apalache/bin/apalache-mc').is_file())
            self.assertFalse((home / f'.apalache-dist-{version}.lock').exists())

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
