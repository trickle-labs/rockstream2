"""Exercise the probe selector against actual Git diffs and conservative controls."""
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location('select_probe', ROOT / 'scripts/select-probe.py')
selector = importlib.util.module_from_spec(spec)
spec.loader.exec_module(selector)


class ProbeSelection(unittest.TestCase):
    def setUp(self):
        original_dependencies = selector.DEPENDENCIES
        self.reviewed_dependencies = original_dependencies.copy()
        self.addCleanup(setattr, selector, 'DEPENDENCIES', original_dependencies)
        selector.DEPENDENCIES = {}
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = Path(self.tmp.name)
        self.git('init', '-q')
        self.git('config', 'user.email', 'test@example.invalid')
        self.git('config', 'user.name', 'Test')
        self.kernel = 'crates/w1g-kernel/src/lib.rs'
        self.write('crates/w1g-kernel/Cargo.toml', '[package]')
        self.write(self.kernel, 'before')
        self.git('add', '.')
        self.git('commit', '-qm', 'base')
        self.base = self.git('rev-parse', 'HEAD').strip()

    def git(self, *args):
        return subprocess.check_output(['git', '-C', str(self.repo), *args], text=True)

    def write(self, name, text):
        path = self.repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def selected(self):
        original = Path.cwd()
        try:
            import os
            os.chdir(self.repo)
            return selector.select(self.base, 'HEAD')
        finally:
            os.chdir(original)

    def commit(self):
        self.git('add', '-A')
        self.git('commit', '-qm', 'candidate')

    def test_only_existing_kernel_source_can_skip(self):
        self.write(self.kernel, 'after')
        self.commit()
        self.assertEqual(self.selected(), 'skip')

    def test_shared_gate_contract_is_pinned(self):
        self.assertTrue({'scripts/check-probe-result.py', 'scripts/check-fast.sh',
                         'scripts/check-dependencies.py', 'scripts/check-cross-term.py',
                         'scripts/check-postgres.py', 'tests'}
                        <= self.reviewed_dependencies.keys())

    def test_test_tree_drift_disables_later_kernel_only_skip(self):
        self.write('tests/check_gate.py', 'reviewed')
        self.commit()
        self.base = self.git('rev-parse', 'HEAD').strip()
        selector.DEPENDENCIES = {'tests': self.git('rev-parse', 'HEAD:tests').strip()}
        self.write('tests/check_gate.py', 'changed after review')
        self.commit()
        self.base = self.git('rev-parse', 'HEAD').strip()
        self.write(self.kernel, 'after')
        self.commit()
        self.assertEqual(self.selected(), 'run')

    def test_new_kernel_build_script_disables_later_kernel_only_skip(self):
        self.write('crates/w1g-kernel/build.rs', 'fn main() {}')
        self.commit()
        self.base = self.git('rev-parse', 'HEAD').strip()
        self.write(self.kernel, 'after')
        self.commit()
        self.assertEqual(self.selected(), 'run')

    def test_dependency_drift_disables_later_kernel_only_skip(self):
        self.write('probe-dependency', 'reviewed')
        self.commit()
        self.base = self.git('rev-parse', 'HEAD').strip()
        selector.DEPENDENCIES = {'probe-dependency': self.git('rev-parse', 'HEAD:probe-dependency').strip()}
        self.write(self.kernel, 'after')
        self.commit()
        self.assertEqual(self.selected(), 'skip')
        self.git('reset', '--hard', '-q', self.base)
        self.write('probe-dependency', 'changed after review')
        self.commit()
        self.base = self.git('rev-parse', 'HEAD').strip()
        self.write(self.kernel, 'after')
        self.commit()
        self.assertEqual(self.selected(), 'run')

    def test_new_cargo_configuration_disables_later_kernel_only_skip(self):
        self.write('.cargo/config.toml', '[build]\nrustc-wrapper = "wrapper"\n')
        self.commit()
        self.base = self.git('rev-parse', 'HEAD').strip()
        self.write(self.kernel, 'after')
        self.commit()
        self.assertEqual(self.selected(), 'run')

    def test_shared_unknown_and_policy_paths_run_even_with_kernel_change(self):
        for name in ('crates/w1g-oracle/src/lib.rs', 'fixtures/w1g/expected.csv',
                     'probes/g0-2/slate/src/main.rs', 'Cargo.lock',
                     'scripts/select-probe.py', '.github/workflows/fast.yml',
                     'docs/design/semantics-and-compiler.md', 'unknown'):
            with self.subTest(path=name):
                self.write(self.kernel, 'after')
                self.write(name, 'changed')
                self.commit()
                self.assertEqual(self.selected(), 'run')
                self.git('reset', '--hard', '-q', self.base)
                self.git('clean', '-fdq')

    def test_added_deleted_renamed_empty_and_missing_base_run(self):
        self.assertEqual(self.selected(), 'run')
        self.assertEqual(selector.select('missing-ref', 'HEAD'), 'run')
        self.git('mv', self.kernel, 'crates/w1g-kernel/src/renamed.rs')
        self.commit()
        self.assertEqual(self.selected(), 'run')
        self.git('reset', '--hard', '-q', self.base)
        (self.repo / self.kernel).unlink()
        self.commit()
        self.assertEqual(self.selected(), 'run')
        self.git('reset', '--hard', '-q', self.base)
        self.write('crates/w1g-kernel/src/new.rs', 'new')
        self.commit()
        self.assertEqual(self.selected(), 'run')

    def selection_step(self, event='pull_request', force='false', base=None,
                       event_data='valid', label_lookup='present'):
        import os
        import re
        import textwrap
        import json
        workflow = (ROOT / '.github/workflows/fast.yml').read_text()
        match = re.search(r'      - name: Select storage probe\n.*?        run: \|\n(.*?)(?=      - name:)', workflow, re.S)
        self.assertIsNotNone(match)
        script = textwrap.dedent(match.group(1))
        output = self.repo / 'output'
        output.write_text('')
        event_path = self.repo / 'event.json'
        labels = {'valid': [], 'full-label': [{'name': 'full-probe'}],
                  'bad-label': [None], 'wrong-type': 'not-a-list'}
        payload = {'pull_request': {'labels': labels[event_data]}} if event_data in labels else {'pull_request': {}}
        event_path.write_text('{' if event_data == 'invalid-json' else json.dumps(payload))
        bin_dir = self.repo / 'bin'
        bin_dir.mkdir(exist_ok=True)
        curl = bin_dir / 'curl'
        curl.write_text('''#!/bin/sh
case "$FAKE_LABEL_LOOKUP" in
  present) printf '%s\\n' '{"name":"full-probe"}' ;;
  missing) exit 22 ;;
  timeout) exit 28 ;;
  failure-with-json) printf '%s\\n' '{"name":"full-probe"}'; exit 22 ;;
  malformed) printf '%s\\n' '{"name":null}' ;;
  invalid-json) printf '%s\\n' '{' ;;
  wrong-name) printf '%s\\n' '{"name":"other"}' ;;
esac
''')
        curl.chmod(0o755)
        env = dict(os.environ, EVENT_NAME=event, FORCE_FULL=force, BASE_SHA=base or self.base,
                   RUNNER_TEMP=str(self.repo), GITHUB_OUTPUT=str(output),
                   GITHUB_EVENT_PATH=str(event_path), GITHUB_API_URL='https://example.invalid',
                   GITHUB_REPOSITORY='example/repository', FAKE_LABEL_LOOKUP=label_lookup,
                   PATH=str(bin_dir) + os.pathsep + os.environ['PATH'])
        subprocess.run(['sh', '-e', '-c', script], cwd=self.repo, env=env,
                       capture_output=True, check=True)
        return output.read_text().strip()

    def test_review_override_and_main_are_full(self):
        import re
        source = (ROOT / 'scripts/select-probe.py').read_text()
        self.write('scripts/select-probe.py', re.sub(r'DEPENDENCIES = \{.*?\n\}', 'DEPENDENCIES = {}', source, count=1, flags=re.S))
        self.commit()
        self.base = self.git('rev-parse', 'HEAD').strip()
        self.write(self.kernel, 'after')
        self.commit()
        self.assertEqual(self.selection_step(), 'probe=skip')
        self.assertEqual(self.selection_step(force='true'), 'probe=run')
        self.assertEqual(self.selection_step(force='unexpected'), 'probe=run')
        self.assertEqual(self.selection_step(event='push'), 'probe=run')
        self.assertEqual(self.selection_step(base='missing-ref'), 'probe=run')
        self.assertEqual(self.selection_step(event_data='missing'), 'probe=run')
        self.assertEqual(self.selection_step(event_data='invalid-json'), 'probe=run')
        self.assertEqual(self.selection_step(event_data='bad-label'), 'probe=run')
        self.assertEqual(self.selection_step(event_data='wrong-type'), 'probe=run')
        self.assertEqual(self.selection_step(event_data='full-label'), 'probe=run')
        self.assertEqual(self.selection_step(label_lookup='missing'), 'probe=run')
        self.assertEqual(self.selection_step(label_lookup='timeout'), 'probe=run')
        self.assertEqual(self.selection_step(label_lookup='failure-with-json'), 'probe=run')
        self.assertEqual(self.selection_step(label_lookup='malformed'), 'probe=run')
        self.assertEqual(self.selection_step(label_lookup='invalid-json'), 'probe=run')
        self.assertEqual(self.selection_step(label_lookup='wrong-name'), 'probe=run')

    def test_required_steps_and_final_check_are_wired(self):
        import re
        workflow = (ROOT / '.github/workflows/fast.yml').read_text()
        self.assertEqual(workflow.count('    runs-on: ubuntu-latest\n'), 1)
        self.assertLess(workflow.index('      - name: Run fast checks\n'),
                        workflow.index('      - name: Select storage probe\n'))
        self.assertIn('        id: install\n        timeout-minutes: 5\n        run: rustup toolchain install 1.100.1 --profile minimal --component rustfmt --component clippy\n', workflow)
        self.assertIn('      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1\n        timeout-minutes: 5\n        with:\n', workflow)
        self.assertIn('        id: fast_checks\n        timeout-minutes: 5\n        run: scripts/check-fast.sh\n', workflow)
        for name, step_id, command in (
            ('Test the standalone storage probe', 'probe', 'cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml'),
            ('Run the local Silo smoke test', 'silo', 'scripts/check-silo.sh'),
        ):
            with self.subTest(step=name):
                expected = (f'      - name: {name}\n        id: {step_id}\n'
                            f"        if: steps.selection.outputs.probe == 'run'\n"
                            f'        timeout-minutes: 20\n        run: {command}\n')
                self.assertIn(expected, workflow)
        gate = workflow.split('      - name: Verify probe evidence\n', 1)[1]
        self.assertIn('        if: always()\n', gate)
        for name in ('selection', 'install', 'pg_version', 'fast_checks', 'probe', 'silo'):
            self.assertIn(f'${{{{ steps.{name}.outcome }}}}', gate)
        self.assertIn('SELECTION: ${{ steps.selection.outputs.probe }}', gate)
        self.assertIn('run: python3 scripts/check-probe-result.py', gate)
        self.assertRegex(workflow, r'pull_request:\n\s+types: \[.*labeled.*unlabeled.*\]')


if __name__ == '__main__':
    unittest.main()
