"""Offline custody checks for the isolated MS-140 fixture key."""
import hashlib
import stat
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import native_lifecycle_fixture as fixture


@contextmanager
def unlocked(*args, **kwargs):
    yield


class FixtureTests(unittest.TestCase):
    def test_key_custody_and_failure_preservation(self):
        @contextmanager
        def backend(*args, **kwargs):
            yield 'store'

        @contextmanager
        def scenario(*args, **kwargs):
            yield 'raw', None

        container = {'NetworkSettings': {'Ports': {'9000/tcp': [{'HostIp': '127.0.0.1', 'HostPort': '1234'}]}}}
        for fail in (False, True):
            with self.subTest(fail=fail), tempfile.TemporaryDirectory() as tmp:
                binary = Path(tmp) / 'binary'
                binary.write_bytes(b'fixture')
                digest = hashlib.sha256(b'fixture').hexdigest()
                run = SimpleNamespace(bucket=SimpleNamespace(marker_puts=[], mutation_events=[], mutation_truncated=False,
                                                             inventory=lambda: {}, stats=lambda: {}))
                mkdtemp = tempfile.mkdtemp
                with (patch.object(fixture.tempfile, 'mkdtemp',
                                   side_effect=lambda **k: mkdtemp(dir=tmp, prefix=k['prefix'])),
                      patch.object(fixture, 'lock_fixture', unlocked),
                      patch.object(fixture, 'local_endpoint', unlocked),
                      patch.object(fixture.replacement, 'source_pin', return_value=('a' * 40, 'b' * 64)),
                      patch.object(fixture, 'ids', return_value=[]),
                      patch.object(fixture, 'docker', side_effect=['image', 'network', 'c' * 64]),
                      patch.object(fixture.replacement, 'inspect_fixture_container', return_value=container),
                      patch.object(fixture.replacement, 'backend', backend),
                      patch.object(fixture, 'healthy', return_value=True),
                      patch.object(fixture.base, 'scenario', scenario),
                      patch.object(fixture.replacement, 'Run', return_value=run),
                      patch.object(fixture.replacement, 'record_fixture_pin'),
                      patch.object(fixture, 'check_daemon'),
                      patch.object(fixture, 'cleanup') as cleanup):
                    try:
                        with fixture.fixture('a' * 40, 'b' * 64, binary, digest, 5, 'ms140'):
                            key = run.ms140_key
                            info = key.stat()
                            self.assertEqual((stat.S_IMODE(info.st_mode), info.st_size, info.st_nlink), (0o600, 32, 1))
                            self.assertEqual(run.ms140_key_identity, (info.st_dev, info.st_ino))
                            if fail:
                                raise ValueError('synthetic failure')
                    except RuntimeError as error:
                        if not fail:
                            raise
                        self.assertIn('raw diagnostics suppressed', str(error))
                    if fail:
                        self.assertTrue(key.is_file())
                        cleanup.assert_not_called()
                        key.unlink()
                        key.parent.rmdir()
                    else:
                        self.assertFalse(key.exists())
                        cleanup.assert_called_once()


if __name__ == '__main__':
    unittest.main()
