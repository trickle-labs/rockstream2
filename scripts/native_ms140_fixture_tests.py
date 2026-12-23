"""Offline custody checks for the isolated MS-140 fixture key."""
import hashlib
import stat
import tempfile
import unittest
from contextlib import ExitStack, contextmanager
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
        def scenario(*args, **kwargs):
            yield 'raw', None

        container = {'NetworkSettings': {'Ports': {'9000/tcp': [{'HostIp': '127.0.0.1', 'HostPort': '1234'}]}}}
        for fail in (None, ValueError, InterruptedError):
            owned = {'Id': 'c' * 64, 'Config': {'Labels': {fixture.LABEL: 'a' * 32}}}
            with self.subTest(fail=fail), tempfile.TemporaryDirectory() as tmp:
                binary = Path(tmp) / 'binary'
                binary.write_bytes(b'fixture')
                digest = hashlib.sha256(b'fixture').hexdigest()
                run = SimpleNamespace(bucket=SimpleNamespace(marker_puts=[], mutation_events=[], mutation_truncated=False,
                                                             inventory=lambda: {}, stats=lambda: {}))
                mkdtemp = tempfile.mkdtemp
                with ExitStack() as stack:
                    for mock in (
                        patch.object(fixture.tempfile, 'mkdtemp',
                                   side_effect=lambda **k: mkdtemp(dir=tmp, prefix=k['prefix'])),
                        patch.object(fixture, 'lock_fixture', unlocked),
                        patch.object(fixture, 'local_endpoint', unlocked),
                        patch.object(fixture.replacement, 'source_pin', return_value=('a' * 40, 'b' * 64)),
                        patch.object(fixture, 'ids', return_value=[]),
                        patch.object(fixture, 'docker', side_effect=['image', 'network', 'c' * 64]),
                        patch.object(fixture, 'uuid4', return_value=SimpleNamespace(hex='a' * 32)),
                        patch.object(fixture.replacement, 'inspect_fixture_container', side_effect=[container, owned, None]),
                        patch.object(fixture.replacement, 'silo_attestation', return_value={'network_id':'network'}),
                        patch.object(fixture.replacement, 'fixture_network_ids', return_value=[]),
                        patch.object(fixture.replacement, 'Store'),
                        patch.object(fixture, 'healthy', return_value=True),
                        patch.object(fixture.base, 'scenario', scenario),
                        patch.object(fixture.replacement, 'Run', return_value=run),
                        patch.object(fixture.replacement, 'record_fixture_pin'),
                        patch.object(fixture, 'check_daemon'),
                    ):
                        stack.enter_context(mock)
                    cleanup = stack.enter_context(patch.object(fixture, 'cleanup'))
                    docker_run = stack.enter_context(patch.object(fixture.subprocess, 'run', return_value=SimpleNamespace(returncode=0)))
                    try:
                        with fixture.fixture('a' * 40, 'b' * 64, binary, digest, 5, 'ms140'):
                            key = run.ms140_key
                            info = key.stat()
                            self.assertEqual((stat.S_IMODE(info.st_mode), info.st_size, info.st_nlink), (0o600, 32, 1))
                            self.assertEqual(run.ms140_key_identity, (info.st_dev, info.st_ino))
                            if fail:
                                raise fail('synthetic failure')
                    except InterruptedError:
                        self.assertIs(fail, InterruptedError)
                    except RuntimeError as error:
                        if fail is not ValueError:
                            raise
                        self.assertIn('raw diagnostics suppressed', str(error))
                    if fail:
                        self.assertTrue(key.is_file())
                        cleanup.assert_not_called()
                        docker_run.assert_not_called()
                        key.unlink()
                        key.parent.rmdir()
                    else:
                        self.assertFalse(key.exists())
                        cleanup.assert_called_once()
                        docker_run.assert_called_once()
                        self.assertEqual(docker_run.call_args.args[0], ['docker', 'stop', '--time=5', 'c' * 64])


if __name__ == '__main__':
    unittest.main()
