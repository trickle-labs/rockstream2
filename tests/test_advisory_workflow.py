"""Verify scoped advisory dispositions and failure propagation without network."""
import contextlib
import datetime
import importlib.util
import io
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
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


class AdvisoryWorkflow(unittest.TestCase):
    def test_exact_scope_and_expiry_fail_closed(self):
        current = datetime.date(2026, 11, 30)
        known = report()
        known['warnings'] = {'unmaintained': [warning()]}
        audit.validate(known, 'Cargo.lock', current)
        for item in (warning(version='0.4.46'), warning('RUSTSEC-2025-0141', 'bincode', '1.3.3')):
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
            user_cargo = Path(directory) / 'user-cargo'
            user_cargo.mkdir()
            (user_cargo / 'audit.toml').write_text('[database]\nfetch = false\nstale = true\n')
            scanner = Path(directory) / 'cargo-audit'
            scanner.write_text('#!/bin/sh\n'
                               'test ! -e .cargo/audit.toml || exit 8\n'
                               'test ! -e "$CARGO_HOME/audit.toml" || exit 9\n'
                               "printf '%s' '" + json.dumps(report()) + "'\n")
            scanner.chmod(0o755)
            original = Path.cwd()
            try:
                os.chdir(project)
                with patch.dict(os.environ, {'CARGO_HOME': str(user_cargo)}), \
                        contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(audit.main(str(scanner)), 0)
            finally:
                os.chdir(original)

    def test_both_scans_run_after_first_failure(self):
        failed = SimpleNamespace(returncode=1, stdout='failure', stderr='')
        passed = SimpleNamespace(returncode=0, stdout=json.dumps(report()), stderr='')
        with patch.object(audit.subprocess, 'run', side_effect=[failed, passed]) as run, \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(audit.main('/verified/cargo-audit'), 1)
        self.assertEqual(run.call_count, 2)
        commands = [call.args[0] for call in run.call_args_list]
        self.assertEqual(commands[0][-1], str(ROOT / 'Cargo.lock'))
        self.assertEqual(commands[1][-1], str(ROOT / 'probes/g0-2/slate/Cargo.lock'))
        self.assertTrue(all('--no-yanked' in command and '--json' in command and
                            'https://github.com/RustSec/advisory-db' in command for command in commands))
        for call in run.call_args_list:
            self.assertEqual(call.kwargs['cwd'], call.kwargs['env']['CARGO_HOME'])
            self.assertNotEqual(Path(call.kwargs['cwd']), ROOT)
        self.assertIn('run: python3 scripts/audit-dependencies.py',
                      (ROOT / '.github/workflows/advisories.yml').read_text())


if __name__ == '__main__':
    unittest.main()
