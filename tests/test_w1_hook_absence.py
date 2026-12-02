"""The instrumented W1 hooks require an explicit non-production rustc cfg."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent


class W1HookAbsence(unittest.TestCase):
    def test_hooks_require_explicit_cfg(self):
        env = dict(os.environ, CARGO_NET_OFFLINE='true', CARGO_PROFILE_DEV_DEBUG='0', CARGO_INCREMENTAL='0')
        env.pop('RUSTFLAGS', None)
        env.pop('CARGO_ENCODED_RUSTFLAGS', None)
        metadata = json.loads(subprocess.check_output(
            ['cargo', 'metadata', '--locked', '--offline', '--no-deps', '--format-version', '1'],
            cwd=ROOT, env=env))
        engine = next(p for p in metadata['packages'] if p['name'] == 'rock-engine')
        features = sorted(name for name in engine['features'] if name != 'default')
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'src').mkdir()
            shutil.copyfile(ROOT / 'rust-toolchain.toml', root / 'rust-toolchain.toml')
            (root / 'Cargo.toml').write_text(
                '[package]\nname="w1-hook-probe"\nversion="0.1.0"\nedition="2024"\n'
                '[workspace]\n[dependencies]\nrock-engine={path=' +
                json.dumps(str(ROOT / 'crates' / 'rock-engine')) +
                ',features=' + json.dumps(features) + '}\n')
            (root / 'src' / 'main.rs').write_text(
                'use rock_engine::w1_observe;\nfn main() { w1_observe::reset(); }\n')
            env['CARGO_TARGET_DIR'] = str(root / 'target')
            subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root,
                           env=env, check=True, capture_output=True)
            for args in ([], ['--all-features']):
                result = subprocess.run(['cargo', 'check', '--locked', '--offline', *args],
                                        cwd=root, env=env, capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn('unresolved import `rock_engine::w1_observe`', result.stderr)
            env['RUSTFLAGS'] = '--cfg rockstream_w1_ladder'
            result = subprocess.run(['cargo', 'check', '--locked', '--offline'], cwd=root,
                                    env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == '__main__':
    unittest.main()
