"""External callers cannot bypass the admission authority's checked API."""
import json
import os
import shutil
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent


class MetaVisibility(unittest.TestCase):
    def test_admission_internal_steps_are_private(self):
        env = dict(os.environ, CARGO_NET_OFFLINE='true', CARGO_PROFILE_DEV_DEBUG='0', CARGO_INCREMENTAL='0')
        env.pop('RUSTFLAGS', None)
        env.pop('CARGO_ENCODED_RUSTFLAGS', None)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            shutil.copyfile(ROOT / 'rust-toolchain.toml', root / 'rust-toolchain.toml')
            shutil.copyfile(ROOT / 'Cargo.lock', root / 'Cargo.lock')
            (root / 'src').mkdir()
            (root / 'src' / 'main.rs').write_text('fn main() {}\n')
            (root / 'Cargo.toml').write_text(
                '[package]\nname="meta-visibility-probe"\nversion="0.1.0"\nedition="2024"\n'
                '[workspace]\n[dependencies]\nrock-meta={path=' +
                json.dumps(str(ROOT / 'crates' / 'rock-meta')) + '}\n')
            env['CARGO_TARGET_DIR'] = str(root / 'target')
            result = subprocess.run(['cargo', 'metadata', '--offline', '--format-version', '1'],
                                    cwd=root, env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)

            def check(source):
                (root / 'src' / 'main.rs').write_text(source)
                return subprocess.run(['cargo', 'check', '--locked', '--offline'], cwd=root,
                                      env=env, capture_output=True, text=True)

            valid = check('fn main() {}\nfn allowed(a: &rock_meta::Admission) { let _ = a.input_head(); }\n')
            self.assertEqual(valid.returncode, 0, valid.stderr)
            cases = [
                ('use rock_meta::Prepared;\nfn main() {}\n', 'struct `Prepared` is private'),
                ('fn forbidden(a: &rock_meta::Admission, t: rock_meta::Transaction) { let _ = a.prepare(t); }\nfn main() {}\n', 'method `prepare` is private'),
                ('fn forbidden(a: &mut rock_meta::Admission) { let _ = a.commit(loop {}); }\nfn main() {}\n', 'method `commit` is private'),
            ]
            for source, diagnostic in cases:
                with self.subTest(diagnostic=diagnostic):
                    result = check(source)
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn(diagnostic, result.stderr)


if __name__ == '__main__':
    unittest.main()
