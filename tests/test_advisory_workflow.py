"""Verify scoped advisory dispositions and failure propagation without network."""
import contextlib
import datetime
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
from types import SimpleNamespace
import tempfile
import tarfile
import textwrap
import subprocess
import re
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location('audit_dependencies', ROOT / 'scripts/audit-dependencies.py')
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


def report():
    return {'database': {'advisory-count': 1, 'last-commit': 'a' * 40,
                         'last-updated': '2026-11-30T00:00:00Z'},
            'lockfile': {'dependency-count': 1},
            'settings': {'ignore': [], 'target_arch': [], 'target_os': [], 'severity': None,
                         'informational_warnings': ['unmaintained', 'unsound', 'notice']},
            'vulnerabilities': {'found': False, 'count': 0, 'list': []}, 'warnings': {}}


def warning(advisory='RUSTSEC-2026-0543', name='chrono', version='0.4.45'):
    return {'kind': 'unmaintained',
            'advisory': {'id': advisory, 'package': name, 'informational': 'unmaintained'},
            'package': {'name': name, 'version': version,
                        'source': 'registry+https://github.com/rust-lang/crates.io-index'}}


def npm_lock(root):
    for lock in audit.NPM_LOCKS:
        destination = root / Path(lock).parent
        destination.mkdir(parents=True, exist_ok=True)
        for name in ('package.json', 'package-lock.json'):
            shutil.copyfile(ROOT / Path(lock).parent / name, destination / name)
    artifact = root / 'models/g2' / audit.NPM_ARTIFACT
    shutil.copyfile(ROOT / 'models/g2' / audit.NPM_ARTIFACT, artifact)
    return root / audit.NPM_LOCK


def npm_report(root, npm_lock=audit.NPM_LOCK):
    packages = json.loads((root / npm_lock).read_text())['packages']
    count = len(packages) - 1
    return {
        'auditReportVersion': 2,
        'vulnerabilities': {},
        'metadata': {
            'vulnerabilities': {'info': 0, 'low': 0, 'moderate': 0,
                                'high': 0, 'critical': 0, 'total': 0},
            'dependencies': {'prod': count, 'dev': 0, 'optional': 0,
                             'peer': 0, 'peerOptional': 0, 'total': count},
        },
    }


class AdvisoryWorkflow(unittest.TestCase):
    def test_npm_audit_requires_complete_clean_report_and_verified_graph(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            npm_lock(root)
            expected = npm_report(root)
            source_expected = npm_report(root, audit.NPM_SOURCE_LOCK)
            for npm_lock_path, clean_report in (
                (audit.NPM_LOCK, expected),
                (audit.NPM_SOURCE_LOCK, source_expected),
            ):
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    audit.validate_npm(clean_report, root, 0, npm_lock_path)
                self.assertIn('clean npm audit', output.getvalue())
                if npm_lock_path == audit.NPM_LOCK:
                    self.assertIn(audit.NPM_ARTIFACT_SHA256, output.getvalue())

            malformed = json.loads(json.dumps(expected))
            malformed.pop('auditReportVersion')
            incomplete_counts = json.loads(json.dumps(expected))
            incomplete_counts['metadata']['vulnerabilities'].pop('low')
            nonzero_counts = json.loads(json.dumps(expected))
            nonzero_counts['metadata']['vulnerabilities']['high'] = 1
            incomplete_scan = json.loads(json.dumps(expected))
            incomplete_scan['metadata']['dependencies']['total'] -= 1
            for name, report_data, status in (
                ('malformed', malformed, 0),
                ('incomplete vulnerability counts', incomplete_counts, 0),
                ('nonzero vulnerability count', nonzero_counts, 0),
                ('incomplete dependency scan', incomplete_scan, 0),
                ('nonzero audit exit', expected, 1),
            ):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    audit.validate_npm(report_data, root, status)

            for package, severity in (
                ('tar', 'moderate'),
                ('new-package', 'low'),
                ('unknown-package', 'critical'),
                ('another-package', 'high'),
                ('info-package', 'info'),
            ):
                changed_report = json.loads(json.dumps(expected))
                changed_report['vulnerabilities'][package] = {'severity': severity}
                with self.subTest(package=package, severity=severity), self.assertRaises(ValueError):
                    audit.validate_npm(changed_report, root, 0)

            lock_path = root / audit.NPM_LOCK
            original_lock = json.loads(lock_path.read_text())
            for name, mutate in (
                ('vulnerable tar version', lambda lock: lock['packages'][
                    'node_modules/@rockstream/quint-compat/node_modules/tar'].__setitem__('version', '7.5.24')),
                ('missing tar node', lambda lock: lock['packages'].pop(
                    'node_modules/@rockstream/quint-compat/node_modules/tar')),
                ('wrong artifact identity', lambda lock: lock['packages'][
                    'node_modules/@rockstream/quint-compat'].__setitem__('version', '0.35.1')),
            ):
                altered = json.loads(json.dumps(original_lock))
                mutate(altered)
                lock_path.write_text(json.dumps(altered))
                with self.subTest(name=name), self.assertRaises(ValueError):
                    audit.validate_npm(expected, root, 0)
            lock_path.write_text(json.dumps(original_lock))

            source_lock_path = root / audit.NPM_SOURCE_LOCK
            source_lock = json.loads(source_lock_path.read_text())
            source_lock['packages']['']['dependencies']['tar'] = '^7.5.13'
            source_lock_path.write_text(json.dumps(source_lock))
            with self.assertRaisesRegex(ValueError, 'disagree'):
                audit.validate_npm(source_expected, root, 0, audit.NPM_SOURCE_LOCK)
            source_lock_path.unlink()
            with self.assertRaises(FileNotFoundError):
                audit.validate_npm(source_expected, root, 0, audit.NPM_SOURCE_LOCK)

            artifact = root / 'models/g2' / audit.NPM_ARTIFACT
            artifact.unlink()
            with self.assertRaises(FileNotFoundError):
                audit.validate_npm(expected, root, 0)
            shutil.copyfile(ROOT / 'models/g2' / audit.NPM_ARTIFACT, artifact)
            artifact.write_bytes(artifact.read_bytes() + b'changed')
            with self.assertRaisesRegex(ValueError, 'SHA-256 mismatch'):
                audit.validate_npm(expected, root, 0)

        with tempfile.TemporaryDirectory() as directory, self.assertRaises(FileNotFoundError):
            audit.validate_npm(npm_report(ROOT), Path(directory), 0)

    def test_exact_scope_and_expiry_fail_closed(self):
        current = datetime.date(2026, 11, 30)
        known = report()
        known['warnings'] = {'unmaintained': [warning()]}
        audit.validate(known, 'Cargo.lock', current)
        removed_dependency = report()
        removed_dependency['warnings'] = {
            'unmaintained': [warning('RUSTSEC-2026-0542', 'humantime', '2.4.0')],
        }
        for lockfile in audit.EXCEPTIONS:
            with self.subTest(lockfile=lockfile), self.assertRaisesRegex(
                    ValueError, 'unreviewed advisory'):
                audit.validate(removed_dependency, lockfile, current)
        yaml_warning = warning('RUSTSEC-2024-0449', 'unsafe-libyaml', '0.2.11')
        for lockfile in ('Cargo.lock', 'probes/g0-2/slate/Cargo.lock'):
            report_with_yaml = report()
            report_with_yaml['warnings'] = {'unmaintained': [yaml_warning]}
            audit.validate(report_with_yaml, lockfile, current)
        datafusion = report()
        datafusion['warnings'] = {'unmaintained': [
            warning(),
            warning('RUSTSEC-2026-0555', 'chrono-tz', '0.10.4'),
        ]}
        audit.validate(datafusion, 'probes/p55a/datafusion/Cargo.lock', current)
        for item in (warning('RUSTSEC-2026-0555', 'chrono-tz', '0.10.5'),
                     warning('RUSTSEC-2026-0554', 'chrono-tz', '0.10.4')):
            changed = report()
            changed['warnings'] = {'unmaintained': [item]}
            with self.assertRaises(ValueError):
                audit.validate(changed, 'probes/p55a/datafusion/Cargo.lock', current)
        unreviewed_lockfile = report()
        unreviewed_lockfile['warnings'] = {
            'unmaintained': [warning('RUSTSEC-2026-0555', 'chrono-tz', '0.10.4')],
        }
        with self.assertRaises(ValueError):
            audit.validate(unreviewed_lockfile, 'Cargo.lock', current)
        for item in (warning('RUSTSEC-2024-0449', 'unsafe-libyaml', '0.2.12'),
                     warning('RUSTSEC-2024-0436', 'unsafe-libyaml', '0.2.11')):
            changed = report()
            changed['warnings'] = {'unmaintained': [item]}
            with self.assertRaises(ValueError):
                audit.validate(changed, 'Cargo.lock', current)
        for item in (warning(version='0.4.46'), warning('RUSTSEC-2025-0141', 'bincode', '1.3.3'),
                     warning('RUSTSEC-2026-0542', 'humantime', '2.4.0'),
                     warning('RUSTSEC-2026-0542', 'humantime', '2.4.1')):
            changed = report()
            changed['warnings'] = {'unmaintained': [item]}
            with self.assertRaises(ValueError):
                audit.validate(changed, 'Cargo.lock', current)
        known['warnings']['unmaintained'][0]['advisory']['informational'] = 'unsound'
        with self.assertRaises(ValueError):
            audit.validate(known, 'Cargo.lock', current)
        expired = report()
        expired['warnings'] = {'unmaintained': [warning()]}
        with self.assertRaises(ValueError):
            audit.validate(expired, 'Cargo.lock', audit.EXPIRY + datetime.timedelta(days=1))
        audit.validate(report(), 'Cargo.lock', audit.EXPIRY + datetime.timedelta(days=1))

    def test_december_dispositions_and_january_expiry(self):
        chrono = ('RUSTSEC-2026-0543', 'chrono', '0.4.45')
        yaml = ('RUSTSEC-2024-0449', 'unsafe-libyaml', '0.2.11')
        reviewed = {
            'Cargo.lock': {chrono, yaml},
            'probes/g0-2/slate/Cargo.lock': {
                chrono, yaml, ('RUSTSEC-2025-0141', 'bincode', '1.3.3'),
                ('RUSTSEC-2024-0436', 'paste', '1.0.15'),
            },
            'probes/p55a/datafusion/Cargo.lock': {
                chrono, ('RUSTSEC-2026-0555', 'chrono-tz', '0.10.4'),
            },
        }
        self.assertEqual(audit.EXCEPTIONS, reviewed)
        last_day = datetime.date(2027, 1, 18)
        for lock, allowed in reviewed.items():
            for identity in set.union(*reviewed.values()):
                with self.subTest(lock=lock, identity=identity):
                    item = warning(*identity)
                    data = report()
                    data['warnings'] = {'unmaintained': [item]}
                    if identity not in allowed:
                        with self.assertRaisesRegex(ValueError, 'unreviewed'):
                            audit.validate(data, lock, last_day)
                        continue
                    audit.validate(data, lock, last_day)
                    with self.assertRaisesRegex(ValueError, 'expired'):
                        audit.validate(data, lock, datetime.date(2027, 1, 19))
                    item['kind'] = item['advisory']['informational'] = 'unsound'
                    data['warnings'] = {'unsound': [item]}
                    with self.assertRaisesRegex(ValueError, 'unreviewed'):
                        audit.validate(data, lock, last_day)

    def test_yanked_cargo_warning_fails_closed(self):
        data = report()
        data['warnings'] = {'yanked': []}
        audit.validate(data, 'Cargo.lock', datetime.date(2026, 12, 18))
        data['warnings'] = {'yanked': [{
            'package': {'name': 'example', 'version': '1.2.3',
                        'source': 'registry+https://github.com/rust-lang/crates.io-index'},
        }]}
        with self.assertRaisesRegex(ValueError, 'yanked crate versions'):
            audit.validate(data, 'Cargo.lock', datetime.date(2026, 12, 18))

    def test_unavailable_yanked_index_fails_closed_even_with_zero_exit(self):
        roots = sorted(audit.EXCEPTIONS)
        roots.extend(sorted(audit.NPM_LOCKS))
        git_index = SimpleNamespace(returncode=0, stdout=b'\0'.join(map(os.fsencode, roots)) + b'\0')
        scanner = SimpleNamespace(
            returncode=0,
            stdout=json.dumps(report()),
            stderr="error: couldn't check if the package is yanked: no index entry\n",
        )
        npm = [SimpleNamespace(returncode=0, stdout=json.dumps(npm_report(ROOT, lock)), stderr='')
               for lock in sorted(audit.NPM_LOCKS)]
        with patch.object(audit.subprocess, 'run', side_effect=[git_index, scanner, scanner, scanner, *npm]), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(audit.main('/scanner'), 1)

    def test_vulnerability_filters_and_unknown_warning_fail(self):
        current = datetime.date(2026, 11, 30)
        for mutate in ('vulnerability', 'ignore', 'target', 'unknown', 'database', 'empty-database', 'empty-lockfile'):
            with self.subTest(mutate=mutate):
                data = report()
                if mutate == 'vulnerability':
                    data['vulnerabilities'] = {'found': True, 'count': 1, 'list': [{}]}
                elif mutate == 'ignore':
                    data['settings']['ignore'] = ['RUSTSEC-2026-0543']
                elif mutate == 'target':
                    data['settings']['target_os'] = ['linux']
                elif mutate == 'database':
                    data['database']['last-commit'] = None
                elif mutate == 'empty-database':
                    data['database']['advisory-count'] = 0
                elif mutate == 'empty-lockfile':
                    data['lockfile']['dependency-count'] = 0
                else:
                    data['warnings'] = {'unsound': [warning()]}
                with self.assertRaises(ValueError):
                    audit.validate(data, 'Cargo.lock', current)

    def test_project_and_user_audit_configs_cannot_substitute_database(self):
        with tempfile.TemporaryDirectory() as directory:
            project = Path(directory) / 'project'
            project.mkdir()
            (project / '.cargo').mkdir()
            (project / '.cargo/audit.toml').write_text('[database]\nfetch = false\nstale = true\n')
            for lockfile in audit.EXCEPTIONS:
                path = project / lockfile
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('version = 4\n')
            npm_lock(project)
            subprocess.run(['git', 'init', '--quiet'], cwd=project, check=True)
            subprocess.run(['git', 'add', *audit.EXCEPTIONS, *audit.NPM_LOCKS], cwd=project, check=True)
            user_cargo = Path(directory) / 'user-cargo'
            user_cargo.mkdir()
            (user_cargo / 'audit.toml').write_text('[database]\nfetch = false\nstale = true\n')
            scanner = Path(directory) / 'cargo-audit'
            scanner.write_text('#!/bin/sh\n'
                               'test ! -e .cargo/audit.toml || exit 8\n'
                               'test ! -e "$CARGO_HOME/audit.toml" || exit 9\n'
                               "printf '%s' '" + json.dumps(report()) + "'\n")
            scanner.chmod(0o755)
            npm = Path(directory) / 'npm'
            npm_g2 = json.dumps(npm_report(project, audit.NPM_LOCK))
            npm_source = json.dumps(npm_report(project, audit.NPM_SOURCE_LOCK))
            npm.write_text("#!/bin/sh\n"
                           'if [ "${PWD##*/}" = quint-compat-source ]; then\n'
                           "  printf '%s' '" + npm_source + "'\n"
                           'else\n'
                           "  printf '%s' '" + npm_g2 + "'\n"
                           'fi\nexit 0\n')
            npm.chmod(0o755)
            original = Path.cwd()
            try:
                os.chdir(project)
                with patch.dict(os.environ, {'CARGO_HOME': str(user_cargo),
                                             'PATH': str(Path(directory)) + os.pathsep + os.environ['PATH']}), \
                        contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(audit.main(str(scanner)), 0)
            finally:
                os.chdir(original)

    def test_tracked_cargo_lock_roots_match_audit_scope(self):
        def git_index(paths):
            return SimpleNamespace(
                returncode=0,
                stdout=b'\0'.join(os.fsencode(path) for path in paths) + b'\0',
            )

        roots = sorted([*audit.EXCEPTIONS, *audit.NPM_LOCKS])
        with patch.object(audit.subprocess, 'run', return_value=git_index(roots)):
            audit.validate_tracked_lockfiles(ROOT)
        with patch.object(audit.subprocess, 'run', return_value=git_index(
                [*roots, 'probes/future/Cargo.lock'])):
            with self.assertRaisesRegex(ValueError, 'unscanned=.*probes/future/Cargo.lock'):
                audit.validate_tracked_lockfiles(ROOT)
        with patch.object(audit.subprocess, 'run', return_value=git_index(
                [path for path in roots if path != audit.NPM_SOURCE_LOCK])):
            with self.assertRaisesRegex(ValueError, 'missing=.*models/g2/quint-compat-source/package-lock.json'):
                audit.validate_tracked_lockfiles(ROOT)

    def test_dependabot_covers_active_roots_and_keeps_frozen_p55a_audit_only(self):
        config = (ROOT / '.github/dependabot.yml').read_text()
        for ecosystem, directory in (
            ('cargo', '/'),
            ('cargo', '/probes/g0-2/slate'),
            ('npm', '/models/g2'),
            ('npm', '/models/g2/quint-compat-source'),
        ):
            entry = re.compile(
                rf'package-ecosystem: {ecosystem}\n\s+directory: {re.escape(directory)}\n'
                rf'\s+schedule:\n\s+interval: weekly'
            )
            self.assertRegex(config, entry)
        self.assertNotRegex(config, r'package-ecosystem: cargo\n\s+directory: /probes/p55a/datafusion(?:\n|$)')
        self.assertIn('probes/p55a/datafusion/Cargo.lock', audit.EXCEPTIONS)

    def test_all_scans_run_after_first_failure(self):
        failed = SimpleNamespace(returncode=1, stdout='failure', stderr='')
        passed = SimpleNamespace(returncode=0, stdout=json.dumps(report()), stderr='')
        tracked_roots = [*audit.EXCEPTIONS, *audit.NPM_LOCKS]
        tracked = SimpleNamespace(
            returncode=0,
            stdout=b'\0'.join(os.fsencode(path) for path in tracked_roots) + b'\0',
        )
        npm_passed = [SimpleNamespace(returncode=0, stdout=json.dumps(npm_report(ROOT, lock)), stderr='')
                      for lock in sorted(audit.NPM_LOCKS)]
        with patch.object(audit.subprocess, 'run', side_effect=[tracked, failed, passed, passed, *npm_passed]) as run, \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(audit.main('/verified/cargo-audit'), 1)
        self.assertEqual(run.call_count, 6)
        commands = [call.args[0] for call in run.call_args_list[1:4]]
        self.assertEqual(commands[0][-1], str(ROOT / 'Cargo.lock'))
        self.assertEqual(commands[1][-1], str(ROOT / 'probes/g0-2/slate/Cargo.lock'))
        self.assertEqual(commands[2][-1], str(ROOT / 'probes/p55a/datafusion/Cargo.lock'))
        self.assertTrue(all('--no-yanked' not in command and '--json' in command and
                            '--deny' in command and 'yanked' in command and
                            'https://github.com/RustSec/advisory-db' in command for command in commands))
        npm_calls = run.call_args_list[-2:]
        for npm_call, npm_lock_path in zip(npm_calls, sorted(audit.NPM_LOCKS)):
            self.assertEqual(npm_call.args[0], [
                'npm', 'audit', '--package-lock-only', '--ignore-scripts', '--no-fund', '--json',
            ])
            self.assertEqual(npm_call.kwargs['cwd'], ROOT / Path(npm_lock_path).parent)
        for call in run.call_args_list[1:-2]:
            self.assertEqual(call.kwargs['cwd'], call.kwargs['env']['CARGO_HOME'])
            self.assertNotEqual(Path(call.kwargs['cwd']), ROOT)
        workflow = (ROOT / '.github/workflows/advisories.yml').read_text()
        self.assertIn('name: Audit all Cargo and npm lockfiles', workflow)
        self.assertIn('run: python3 scripts/audit-dependencies.py', workflow)

    def test_scanner_download_and_digest_must_pass_before_extraction(self):
        workflow = (ROOT / '.github/workflows/advisories.yml').read_text()
        step = workflow.split('      - name: Install pinned advisory scanner\n', 1)[1]
        step = step.split('      - name: Audit all Cargo and npm lockfiles\n', 1)[0]
        command = textwrap.dedent(step.split('        run: |\n', 1)[1])
        pin = re.search(r'\b[0-9a-f]{64}\b', command)
        self.assertIsNotNone(pin)
        release = 'cargo-audit-x86_64-unknown-linux-gnu-v0.22.2'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'cargo-audit'
            source.write_text('#!/bin/sh\nexit 0\n')
            source.chmod(0o755)
            archive = root / 'fixture.tgz'
            with tarfile.open(archive, 'w:gz') as tar:
                tar.add(source, arcname=f'{release}/cargo-audit')
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            curl = root / 'curl'
            curl.write_text('#!/bin/sh\n'
                            '[ "$DOWNLOAD_FAIL" = no ] || exit 42\n'
                            'while [ "$#" -gt 0 ]; do\n'
                            '  if [ "$1" = --output ]; then shift; cp "$FIXTURE" "$1"; exit $?; fi\n'
                            '  shift\n'
                            'done\nexit 1\n')
            curl.chmod(0o755)
            for name, expected, fail in (
                ('valid', digest, 'no'),
                ('wrong-digest', '0' * 64, 'no'),
                ('failed-download', digest, 'yes'),
            ):
                with self.subTest(name=name):
                    runner = root / name
                    runner.mkdir()
                    env = dict(os.environ, RUNNER_TEMP=str(runner),
                               PATH=str(root) + os.pathsep + os.environ['PATH'],
                               FIXTURE=str(archive), DOWNLOAD_FAIL=fail)
                    result = subprocess.run(['bash', '-eo', 'pipefail', '-c',
                                             command.replace(pin.group(), expected)],
                                            env=env, capture_output=True, text=True)
                    installed = runner / 'audit-tool/cargo-audit'
                    if name == 'valid':
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(installed.read_bytes(), source.read_bytes())
                        self.assertTrue(os.access(installed, os.X_OK))
                    else:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertFalse(installed.exists())


if __name__ == '__main__':
    unittest.main()
