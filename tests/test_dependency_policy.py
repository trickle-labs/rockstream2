"""Exercise dependency policy against Cargo's real optional-feature graph."""
import os
import importlib.util
import re
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location('dependency_policy', ROOT / 'scripts' / 'check-dependencies.py')
policy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(policy)


class DependencyPolicy(unittest.TestCase):
    def test_production_paths_and_malformed_metadata(self):
        packages = [{'id': n, 'name': n} for n in ('rock-runtime', 'w1g-oracle', 'external', 'rock-core', 'tokio', 'future-crate', 'w1g-kernel')]
        workspace = {'rock-runtime', 'w1g-oracle', 'rock-core', 'future-crate', 'w1g-kernel'}

        def graph(edges):
            return [{'id': p['id'],
                     'dependencies': list({target for target, _ in edges.get(p['id'], [])}),
                     'deps': [{'pkg': target, 'dep_kinds': [{'kind': k, 'target': None} for k in kinds]}
                              for target, kinds in edges.get(p['id'], [])]}
                    for p in packages]

        def check(edges):
            return policy.production_violation(packages, graph(edges), workspace)

        self.assertIsNone(check({'rock-runtime': [('w1g-oracle', ['dev'])]}))
        self.assertIn('future-crate -[normal]-> w1g-oracle',
                      check({'future-crate': [('w1g-oracle', [None])]}))
        self.assertIsNone(check({'w1g-kernel': [('w1g-oracle', [None])]}))
        for kinds in ([None], ['build'], ['dev', None], ['dev', 'build']):
            with self.subTest(kinds=kinds):
                result = check({'rock-runtime': [('w1g-oracle', kinds)]})
                self.assertIn('rock-runtime -[', result)
                self.assertIn('w1g-oracle', result)
        self.assertIn('external -[build]-> w1g-oracle', check({
            'rock-runtime': [('external', [None])], 'external': [('w1g-oracle', ['build'])]}))
        self.assertIsNone(check({'rock-runtime': [('external', ['dev'])],
                                 'external': [('w1g-oracle', [None])]}))
        self.assertIn('semantic kernel infrastructure dependency', check({
            'rock-core': [('external', [None])], 'external': [('tokio', [None])]}))
        self.assertIsNone(check({'rock-core': [('tokio', ['dev'])]}))
        with self.assertRaises(ValueError):
            check({'rock-core': [('tokio', ['future-kind'])]})
        with self.assertRaises(ValueError):
            check({'rock-core': [('tokio', [])]})
        nodes = graph({'rock-core': [('tokio', [None])]})
        next(n for n in nodes if n['id'] == 'rock-core')['deps'][0]['dep_kinds'][0]['target'] = 42
        with self.assertRaises(ValueError):
            policy.production_violation(packages, nodes, workspace)
        nodes = graph({})
        nodes[0]['dependencies'] = ['tokio']
        with self.assertRaises(ValueError):
            policy.production_violation(packages, nodes, workspace)

    def test_real_cargo_dependency_kinds_and_renamed_package(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            shutil.copyfile(ROOT / 'rust-toolchain.toml', root / 'rust-toolchain.toml')
            for name in ('rock-runtime', 'w1g-oracle', 'rock-core'):
                (root / name / 'src').mkdir(parents=True)
                (root / name / 'src' / 'lib.rs').write_text('')
                (root / name / 'Cargo.toml').write_text(
                    f'[package]\nname="{name}"\nversion="0.1.0"\nedition="2024"\n')
            (root / 'Cargo.toml').write_text(
                '[workspace]\nresolver="2"\nmembers=["rock-runtime","w1g-oracle","rock-core"]\n')
            checker = (ROOT / 'scripts' / 'check-dependencies.py').read_text()
            checker, replacements = re.subn(r'^ALLOWED = .+$',
                'ALLOWED = {"rock-runtime": {"w1g-oracle"}, "w1g-oracle": set(), "rock-core": set()}',
                checker, flags=re.MULTILINE)
            self.assertEqual(replacements, 1)
            script = root / 'check.py'
            script.write_text(checker)
            env = dict(os.environ, CARGO_NET_OFFLINE='true')
            runtime = root / 'rock-runtime' / 'Cargo.toml'
            core = root / 'rock-core' / 'Cargo.toml'
            runtime_base, core_base = runtime.read_text(), core.read_text()

            def run():
                shutil.copyfile(ROOT / 'Cargo.lock', root / 'Cargo.lock')
                result = subprocess.run(['cargo', 'metadata', '--offline', '--format-version', '1'],
                                        cwd=root, capture_output=True, text=True, env=env)
                self.assertEqual(result.returncode, 0, result.stderr)
                return subprocess.run([sys.executable, script], cwd=root, env=env,
                                      capture_output=True, text=True, check=False)

            edge = 'w1g-oracle={path="../w1g-oracle"}\n'
            runtime.write_text(runtime_base + '[dev-dependencies]\n' + edge)
            result = run()
            self.assertEqual(result.returncode, 0, result.stderr)
            for section in ('dependencies', 'build-dependencies'):
                runtime.write_text(runtime_base + f'[{section}]\n' + edge)
                result = run()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('production dependency on verification crate', result.stderr)
                self.assertIn('w1g-oracle', result.stderr)
            runtime.write_text(runtime_base + '[dev-dependencies]\n' + edge + '[dependencies]\n' + edge)
            result = run()
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('-[normal]-> w1g-oracle', result.stderr)
            runtime.write_text(runtime_base)
            core.write_text(core_base + '[dependencies]\nrenamed={package="tokio",version="1",optional=true}\n')
            result = run()
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('semantic kernel infrastructure dependency: rock-core -[normal]-> tokio', result.stderr)

    def test_optional_workspace_edge_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ('w1g-oracle', 'other'):
                (root / name / 'src').mkdir(parents=True)
                (root / name / 'src' / 'lib.rs').write_text('')
            shutil.copyfile(ROOT / 'rust-toolchain.toml', root / 'rust-toolchain.toml')
            (root / 'Cargo.toml').write_text('[workspace]\nresolver="2"\nmembers=["w1g-oracle","other"]\n')
            (root / 'w1g-oracle' / 'Cargo.toml').write_text(
                '[package]\nname="w1g-oracle"\nversion="0.1.0"\nedition="2024"\n'
                '[dependencies]\nother={path="../other",optional=true}\n')
            (root / 'other' / 'Cargo.toml').write_text(
                '[package]\nname="other"\nversion="0.1.0"\nedition="2024"\n')
            env = dict(os.environ, CARGO_NET_OFFLINE='true')
            subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root,
                           check=True, capture_output=True, env=env)
            checker = (ROOT / 'scripts' / 'check-dependencies.py').read_text()
            checker, replacements = re.subn(r'^ALLOWED = .+$',
                                            'ALLOWED = {"w1g-oracle": set(), "other": set()}',
                                            checker, flags=re.MULTILINE)
            self.assertEqual(replacements, 1)
            script = root / 'check-dependencies.py'
            script.write_text(checker)
            manifest = root / 'w1g-oracle' / 'Cargo.toml'
            with_optional = manifest.read_text()
            manifest.write_text(with_optional.replace('other={path="../other",optional=true}\n', ''))
            subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root,
                           check=True, capture_output=True, env=env)
            baseline = subprocess.run([sys.executable, script], cwd=root, env=env,
                                      capture_output=True, text=True, check=False)
            self.assertEqual(baseline.returncode, 0, baseline.stderr)
            manifest.write_text(with_optional)
            subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root,
                           check=True, capture_output=True, env=env)
            result = subprocess.run([sys.executable, script], cwd=root, env=env,
                                    capture_output=True, text=True, check=False)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn('disallowed or unregistered workspace dependency', result.stderr)

    def test_repository_local_nonmember_dependency_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ('w1g-oracle', 'outside'):
                (root / name / 'src').mkdir(parents=True)
                (root / name / 'src' / 'lib.rs').write_text('')
            shutil.copyfile(ROOT / 'rust-toolchain.toml', root / 'rust-toolchain.toml')
            (root / 'Cargo.toml').write_text('[workspace]\nresolver="2"\nmembers=["w1g-oracle"]\nexclude=["outside"]\n')
            (root / 'w1g-oracle' / 'Cargo.toml').write_text(
                '[package]\nname="w1g-oracle"\nversion="0.1.0"\nedition="2024"\n'
                '[dependencies]\noutside={path="../outside"}\n')
            (root / 'outside' / 'Cargo.toml').write_text(
                '[package]\nname="outside"\nversion="0.1.0"\nedition="2024"\n')
            env = dict(os.environ, CARGO_NET_OFFLINE='true')
            subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root,
                           check=True, capture_output=True, env=env)
            result = subprocess.run([sys.executable, ROOT / 'scripts' / 'check-dependencies.py'],
                                    cwd=root, env=env, capture_output=True, text=True, check=False)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn('path dependency is not a workspace member', result.stderr)

    def test_external_path_dependency_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            parent = Path(tmp)
            root, outside = parent / 'repository', parent / 'external'
            for path in (root / 'w1g-oracle', outside):
                (path / 'src').mkdir(parents=True)
                (path / 'src' / 'lib.rs').write_text('')
            shutil.copyfile(ROOT / 'rust-toolchain.toml', root / 'rust-toolchain.toml')
            (root / 'Cargo.toml').write_text('[workspace]\nresolver="2"\nmembers=["w1g-oracle"]\n')
            (root / 'w1g-oracle' / 'Cargo.toml').write_text(
                '[package]\nname="w1g-oracle"\nversion="0.1.0"\nedition="2024"\n'
                '[dependencies]\nexternal={path="../../external"}\n')
            (outside / 'Cargo.toml').write_text(
                '[package]\nname="external"\nversion="0.1.0"\nedition="2024"\n')
            env = dict(os.environ, CARGO_NET_OFFLINE='true')
            subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root,
                           check=True, capture_output=True, env=env)
            result = subprocess.run([sys.executable, ROOT / 'scripts' / 'check-dependencies.py'],
                                    cwd=root, env=env, capture_output=True, text=True, check=False)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn('path dependency is not a workspace member', result.stderr)


if __name__ == '__main__':
    unittest.main()
