"""Real Git integration-tree controls for the narrow Fast selector."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location('select_fast', ROOT / 'scripts/select-fast.py')
selector = importlib.util.module_from_spec(spec)
spec.loader.exec_module(selector)


class SelectFast(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.old = Path.cwd()
        os.chdir(self.root)
        self.addCleanup(os.chdir, self.old)
        self.git('init', '-q', '-b', 'main')
        self.git('config', 'user.email', 'fixture@example.invalid')
        self.git('config', 'user.name', 'Fixture')
        self.docs = ['docs/adr/0004-arrangement-storage.md', 'docs/adr/README.md',
                     'docs/planning/implementation-plan.md', 'docs/planning/requirements.md']
        self.pr860 = ['docs/planning/implementation-plan.md', 'docs/planning/requirements.md',
                      'docs/reference/native.md', 'evidence/ms149/README.md']
        for path in set(self.docs + self.pr860 + ['README.md', 'Cargo.lock',
                                                'scripts/check-fast.sh', 'fixtures/test.md']):
            self.write(path, 'base\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'base')
        self.git('switch', '-qc', 'pr')

    def git(self, *args):
        return subprocess.check_output(['git', *args], stderr=subprocess.PIPE, timeout=10).decode().strip()

    def write(self, path, text):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text)

    def merge(self):
        self.git('add', '-A')
        self.git('commit', '--allow-empty', '-qm', 'PR')
        head = self.git('rev-parse', 'HEAD')
        self.git('switch', '-q', 'main')
        # Base changes unrelated code: selection must compare the merge tree with
        # its current first parent, not the PR's historical branch point.
        self.write('main-only.rs', 'base update\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'advance base')
        base = self.git('rev-parse', 'HEAD')
        self.git('merge', '--no-ff', '-qm', 'integration', 'pr')
        event = self.root / 'event.json'
        event.write_text(json.dumps({'pull_request': {'base': {'sha': base}, 'head': {'sha': head}}}))
        return {'GITHUB_EVENT_NAME': 'pull_request', 'GITHUB_RUN_ATTEMPT': '1',
                'GITHUB_SHA': self.git('rev-parse', 'HEAD'), 'GITHUB_EVENT_PATH': str(event)}

    def test_pr_530_shape_and_identity(self):
        for path in self.docs:
            self.write(path, 'changed\n')
        env = self.merge()
        self.assertEqual(selector.select(env), 'docs')
        for change in ({'GITHUB_RUN_ATTEMPT': '2'}, {'GITHUB_EVENT_NAME': 'push'},
                       {'GITHUB_EVENT_NAME': 'schedule'}, {'GITHUB_EVENT_NAME': 'workflow_dispatch'},
                       {'GITHUB_SHA': 'a' * 40}, {'GITHUB_EVENT_PATH': 'missing'}):
            self.assertEqual(selector.select(dict(env, **change)), 'full')
        event = Path(env['GITHUB_EVENT_PATH'])
        payload = json.loads(event.read_text())
        payload['pull_request']['base']['sha'] = payload['pull_request']['head']['sha']
        event.write_text(json.dumps(payload))
        self.assertEqual(selector.select(env), 'full')

    def test_pr_860_shape(self):
        for path in self.pr860:
            self.write(path, 'changed\n')
        env = self.merge()
        self.assertEqual(selector.select(env), 'docs')
        self.assertEqual(selector.select(dict(env, GITHUB_RUN_ATTEMPT='2')), 'full')

    def test_mixed_code(self):
        self.write(self.docs[0], 'changed\n')
        self.write('Cargo.lock', 'changed\n')
        self.assertEqual(selector.select(self.merge()), 'full')

    def test_addition(self):
        self.write('docs/adr/new.md', 'new\n')
        self.assertEqual(selector.select(self.merge()), 'full')

    def test_deletion(self):
        Path(self.docs[0]).unlink()
        self.assertEqual(selector.select(self.merge()), 'full')

    def test_rename(self):
        Path(self.docs[0]).rename('docs/adr/new.md')
        self.assertEqual(selector.select(self.merge()), 'full')

    def test_mode_change(self):
        self.git('update-index', '--chmod=+x', self.docs[0])
        Path(self.docs[0]).chmod(0o755)
        self.assertEqual(selector.select(self.merge()), 'full')

    def test_symlink(self):
        Path(self.docs[0]).unlink()
        Path(self.docs[0]).symlink_to('README.md')
        self.assertEqual(selector.select(self.merge()), 'full')

    def test_unknown_markdown(self):
        self.write('fixtures/test.md', 'changed\n')
        self.assertEqual(selector.select(self.merge()), 'full')

    def test_expanded_allowlist_boundaries(self):
        header = b':100644 100644 ' + b'a' * 40 + b' ' + b'b' * 40 + b' M\0'
        for path in (b'docs/reference/sql-and-apis.md', b'evidence/ms148/README.md'):
            with self.subTest(path=path):
                self.assertTrue(selector.docs_only(header + path + b'\0'))
        for path in (b'README.md', b'DEVELOPMENT.md', b'AGENTS.md',
                     b'docs/design/agent-development.md', b'docs/reference/sub/a.md',
                     b'evidence/ms110/storage/README.md', b'evidence/ms149/report.json',
                     b'evidence/ms149/other.md', b'evidence/ms149/README.md.bak',
                     b'models/g2/README.md', b'models/g2/lifecycle.qnt',
                     b'.github/workflows/formal.yml', b'scripts/select-fast.py',
                     b'tests/test_select_fast.py', b'crates/rock-cli/src/lib.rs',
                     b'Cargo.lock', b'models/g2/package-lock.json'):
            with self.subTest(path=path):
                self.assertFalse(selector.docs_only(header + b'docs/reference/native.md\0'
                                                    + header + path + b'\0'))

    def test_empty(self):
        self.assertEqual(selector.select(self.merge()), 'full')

    def test_malformed_diff_and_paths(self):
        header = b':100644 100644 ' + b'a' * 40 + b' ' + b'b' * 40 + b' M\0'
        for raw in (b'', b'bad', header, header + b'docs/adr/a.md',
                    header + b'docs/adr/nested/a.md\0', header + b'docs/adr/a\n.md\0',
                    header + b'docs/adr/a.md\0garbage\0'):
            with self.subTest(raw=raw):
                self.assertFalse(selector.docs_only(raw))


if __name__ == '__main__':
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(SelectFast)
    if suite.countTestCases() != 12:
        raise SystemExit('expected exactly 12 selection regression tests')
    result = unittest.TextTestRunner().run(suite)
    raise SystemExit(not result.wasSuccessful())
