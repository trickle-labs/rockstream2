"""Check the fast command interface without running Cargo or external services."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / 'scripts' / 'check-fast.sh'
RUST = [
    'cargo fmt --all -- --check',
    'cargo clippy --workspace --all-targets --locked -- -D warnings',
    'cargo test --workspace --locked -- --skip p25_ --show-output',
    'cargo test -p rock-cli --features test-publication-gate --locked --offline --test local_quickstart local_w1g_recovers_accepted_input_after_sigkill_before_publication -- --test-threads=1 --show-output',
    'cargo test -p rock-runtime --locked p25_ -- --test-threads=1 --show-output',
]
FETCH = 'cargo fetch --locked'
NATIVE_REPLACEMENT_PYTHON = 'python3 -B scripts/native_replacement_tests.py'
LIFECYCLE_PYTHON = [
    'python3 -B -m unittest discover -s scripts -p native_lifecycle*_tests.py',
    'python3 -B -m unittest discover -s scripts -p native_ms130*_tests.py',
    'python3 -B -m unittest discover -s scripts -p native_ms140*_tests.py',
    'python3 -B -m unittest discover -s scripts -p native_ms145*_tests.py',
    'python3 -B -m unittest discover -s scripts -p native_ms147*_tests.py',
    'python3 -B -m unittest discover -s scripts -p native_ms148*_tests.py',
    'python3 -B -m unittest discover -s scripts -p native_ms151_compare_tests.py',
    'python3 -B -m unittest discover -s evidence/ms120 -p *_tests.py',
    'python3 -B -m unittest discover -s evidence/ms130 -p test_summary.py',
    'python3 -B -m unittest discover -s evidence/ms140 -p *tests.py',
    'python3 -B -m unittest discover -s evidence/ms145 -p *test*.py',
    'python3 -B -m unittest discover -s evidence/ms147 -p *test*.py',
]
WORKSPACE_PYTHON = 'python3 -B -m unittest discover -s tests -p test_*.py'
PROBE_PYTHON = 'python3 -B -m unittest discover -s probes/g0-2 -p test_*.py'
DEPENDENCIES = 'python3 scripts/check-dependencies.py'
CROSS_TERM = 'python3 scripts/check-cross-term.py'
POSTGRES = 'python3 scripts/check-postgres.py'
FULL = RUST + [
    FETCH,
    NATIVE_REPLACEMENT_PYTHON,
    *LIFECYCLE_PYTHON,
    WORKSPACE_PYTHON,
    PROBE_PYTHON,
    DEPENDENCIES,
    CROSS_TERM,
    POSTGRES,
]


class FastCommands(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.log = self.tmp / 'calls'
        binary = self.tmp / 'bin'
        binary.mkdir()
        stub = '''#!/bin/sh
[ "$PWD" = "$EXPECTED_ROOT" ] || exit 24
command="${0##*/} $*"
printf '%s\\n' "$command" >> "$CHECK_LOG"
if [ "$command" = "$FAIL_COMMAND" ]; then exit 23; fi
'''
        for name in ('cargo', 'python3'):
            path = binary / name
            path.write_text(stub)
            path.chmod(0o755)
        self.env = dict(os.environ, PATH=str(binary) + os.pathsep + os.environ['PATH'],
                        EXPECTED_ROOT=str(ROOT), CHECK_LOG=str(self.log), FAIL_COMMAND='')

    def invoke(self, *args, fail=''):
        self.log.write_text('')
        result = subprocess.run(['sh', str(SCRIPT), *args], cwd=self.tmp,
                                env=dict(self.env, FAIL_COMMAND=fail),
                                capture_output=True, text=True, check=False)
        return result, self.log.read_text().splitlines()

    def test_default_and_explicit_all_preserve_baseline(self):
        for args in ((), ('all',)):
            with self.subTest(args=args):
                result, calls = self.invoke(*args)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(calls, FULL)

    def test_focused_commands(self):
        for mode, expected in (
            ('semantic', ['cargo test --workspace --locked --offline -- --skip p25_', CROSS_TERM]),
            ('workspace', RUST + [FETCH, NATIVE_REPLACEMENT_PYTHON, *LIFECYCLE_PYTHON, WORKSPACE_PYTHON, DEPENDENCIES, CROSS_TERM]),
            ('probe-python', [PROBE_PYTHON]),
            ('postgres', [POSTGRES]),
        ):
            with self.subTest(mode=mode):
                result, calls = self.invoke(mode)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(calls, expected)

    def test_failure_in_any_full_step_is_not_swallowed(self):
        for index, command in enumerate(FULL):
            with self.subTest(command=command):
                result, calls = self.invoke(fail=command)
                self.assertEqual(result.returncode, 23, result.stderr)
                self.assertEqual(calls, FULL[:index + 1])

    def test_invalid_usage_never_runs_partial_gate(self):
        for args in (('unknown',), ('',), ('all', 'semantic')):
            with self.subTest(args=args):
                result, calls = self.invoke(*args)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertEqual(calls, [])

    def test_help_runs_no_checks(self):
        result, calls = self.invoke('--help')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('Usage:', result.stdout)
        self.assertEqual(calls, [])


if __name__ == '__main__':
    unittest.main()
