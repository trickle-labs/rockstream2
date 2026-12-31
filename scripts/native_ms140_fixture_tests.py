"""Offline custody checks for the isolated MS-140 fixture key."""
import hashlib
import time
import stat
import tempfile
import unittest
from contextlib import ExitStack, contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import native_lifecycle_fixture as fixture
from native_ms130_oracle import SQL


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
                                                             name='mock', inventory=lambda: {}, inventory_snapshot=lambda: {},
                                                             stats=lambda **kwargs: {}))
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
                    custody_record = stack.enter_context(patch.object(fixture.replacement, 'record'))
                    cleanup = stack.enter_context(patch.object(fixture, 'cleanup'))
                    docker_run = stack.enter_context(patch.object(fixture.subprocess, 'run', return_value=SimpleNamespace(returncode=0)))
                    try:
                        with fixture.fixture('a' * 40, 'b' * 64, binary, digest, 5, 'ms140'):
                            key = run.ms140_key
                            info = key.stat()
                            self.assertEqual((stat.S_IMODE(info.st_mode), info.st_size, info.st_nlink), (0o600, 32, 1))
                            self.assertEqual(run.ms140_key_identity, (info.st_dev, info.st_ino))
                            paths = run.ms140_principal_files
                            self.assertEqual(len(paths), 3)
                            self.assertEqual(len(set(run.ms140_credentials)), 3)
                            for path, identity, credential in zip(paths, run.ms140_principal_identities, run.ms140_credentials):
                                info = path.stat()
                                self.assertEqual((stat.S_IMODE(info.st_mode), info.st_size, info.st_nlink), (0o600, 32, 1))
                                self.assertEqual(identity, (info.st_dev, info.st_ino))
                                self.assertRegex(credential, r'^[0-9a-f]{32}$')
                                self.assertEqual(path.read_text(encoding='ascii'), credential)
                            self.assertEqual((run.ms140_sql, run.ms140_target, run.ms140_direct), (SQL[0], 'sales', False))
                            if fail:
                                raise fail('synthetic failure')
                    except InterruptedError:
                        self.assertIs(fail, InterruptedError)
                    except RuntimeError as error:
                        if fail is not ValueError:
                            raise
                        self.assertIn('raw diagnostics suppressed', str(error))
                    metadata = next(call.kwargs for call in custody_record.call_args_list
                                    if call.args[0] == 'key_custody_metadata')
                    self.assertEqual(len(metadata['files']), 4)
                    self.assertEqual({item['name'] for item in metadata['files']},
                                     {'key', 'principal-0', 'principal-1', 'principal-2'})
                    self.assertNotIn(run.ms140_credentials[0], repr(metadata))
                    if fail:
                        self.assertTrue(key.is_file())
                        cleanup.assert_not_called()
                        docker_run.assert_not_called()
                        for path in paths:
                            self.assertTrue(path.is_file())
                            path.unlink()
                        key.unlink()
                        key.parent.rmdir()
                    else:
                        self.assertFalse(key.exists())
                        self.assertTrue(all(not path.exists() for path in paths))
                        cleanup.assert_called_once()
                        docker_run.assert_called_once()
                        self.assertEqual(docker_run.call_args.args[0], ['docker', 'stop', '--time=5', 'c' * 64])


    def test_worker_environment_and_custody(self):
        replacement = fixture.replacement
        with tempfile.TemporaryDirectory() as tmp:
            run = replacement.Run.__new__(replacement.Run)
            run.case, run.count, run.root = 'ms140', 5, Path(tmp)
            run.workers, run.max_workers, run.deadline = 0, 20, time.monotonic() + 60
            run.binary, run.bucket = 'binary', SimpleNamespace(port=9000, name='bucket')
            paths = [Path(tmp) / name for name in ('key', 'p0', 'p1', 'p2')]
            for path in paths:
                path.write_bytes(b'a' * 32)
                path.chmod(0o600)
            run.ms140_origin = (time.time_ns() - time.clock_gettime_ns(time.CLOCK_MONOTONIC)) // 1_000_000
            run.ms140_key = paths[0]
            run.ms140_key_identity = (paths[0].stat().st_dev, paths[0].stat().st_ino)
            run.ms140_principal_files = paths[1:]
            run.ms140_principal_identities = [(p.stat().st_dev, p.stat().st_ino) for p in paths[1:]]
            child = MagicMock()
            child.poll.return_value = 0
            child.returncode = 0
            # Only the live Mac supervisor requires a short /private/tmp worker HOME.
            scratch = tempfile.TemporaryDirectory
            with patch.object(replacement.tempfile, 'TemporaryDirectory', lambda **kw: scratch(dir=tmp)), \
                    patch.object(replacement.subprocess, 'Popen') as popen, patch.object(replacement, 'record'), \
                    patch.object(replacement.resource, 'getrusage', return_value=SimpleNamespace(ru_maxrss=1024, ru_utime=0, ru_stime=0)):
                popen.return_value.__enter__.return_value = child
                for sql, target, direct in ((SQL[0], 'sales', False), ('SELECT exact', 'group', True), ('other', 'view', False)):
                    run.ms140_sql, run.ms140_target, run.ms140_direct = sql, target, direct
                    with run.worker('inspect'):
                        pass
                    env = popen.call_args.kwargs['env']
                    self.assertEqual(env['ROCKSTREAM_NATIVE_SQL'], sql)
                    self.assertEqual(env['ROCKSTREAM_NATIVE_TARGET'], target)
                    self.assertEqual(env.get('ROCKSTREAM_NATIVE_MS140_DIRECT'), '1' if direct else None)
                    for i, path in enumerate(paths[1:]):
                        self.assertEqual(env[f'ROCKSTREAM_NATIVE_PRINCIPAL_{i}'], f'file:{path}')
                    self.assertEqual(env['ROCKSTREAM_NATIVE_CLOCK_ORIGIN_MS'], str(run.ms140_origin))
                with patch.object(run, 'ms140_origin', run.ms140_origin + 1000):
                    with self.assertRaisesRegex(AssertionError, 'clock custody'):
                        with run.worker('inspect'):
                            pass
                paths[1].chmod(0o644)
                with self.assertRaisesRegex(AssertionError, 'principal custody'):
                    with run.worker('inspect'):
                        pass
                run.case = 'lifecycle'
                with run.worker('inspect'):
                    pass
                env = popen.call_args.kwargs['env']
                self.assertFalse(any('MS140' in key or 'PRINCIPAL' in key or key == 'ROCKSTREAM_NATIVE_TARGET' for key in env))

    def test_ms140_reference_prefix(self):
        refs = {'head': {'segments': [], 'external_dbs': [], 'id': 7, 'l0': [], 'compacted': []}, 'protected': []}
        run = SimpleNamespace(case='ms140', bucket=SimpleNamespace(name='bucket'))
        self.assertEqual(fixture.replacement.reference_keys(run, refs), {'ms140-v2/bucket/manifest/00000000000000000007.manifest'})
        run.ms140_direct = True
        self.assertEqual(fixture.replacement.reference_keys(run, refs), {'ms140-v2/direct-bucket/manifest/00000000000000000007.manifest'})

if __name__ == '__main__':
    unittest.main()
