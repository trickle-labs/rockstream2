"""Silo smoke must execute the binary Cargo just identified, not a stale default."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent


class SiloArtifact(unittest.TestCase):
    def test_uses_cargo_artifact_and_rejects_missing_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ('scripts', 'bin', 'probes/g0-2/slate/target/debug'):
                (root / name).mkdir(parents=True)
            script = root / 'scripts/check-silo.sh'
            script.write_text((ROOT / 'scripts/check-silo.sh').read_text())
            stale = root / 'probes/g0-2/slate/target/debug/g0-2-slate-probe'
            stale.write_text('stale binary')
            actual = root / 'custom target/debug/g0-2-slate-probe'
            smoke = root / 'probes/g0-2/silo_smoke.py'
            smoke.write_text('import os, pathlib, sys\npathlib.Path(os.environ["RESULT"]).write_text(sys.argv[1])\n')
            cargo = root / 'bin/cargo'
            cargo.write_text('#!/bin/sh\n[ "${CARGO_FAIL:-}" != yes ] || exit 42\ncat "$ARTIFACTS"\n')
            cargo.chmod(0o755)
            for name in ('docker', 'curl'):
                path = root / 'bin' / name
                path.write_text('#!/bin/sh\nexit 0\n')
                path.chmod(0o755)
            artifacts, result = root / 'artifacts', root / 'result'
            env = dict(os.environ, PATH=str(root / 'bin') + os.pathsep + os.environ['PATH'],
                       ARTIFACTS=str(artifacts), RESULT=str(result), CARGO_TARGET_DIR=str(root / 'custom target'))
            artifact = {'reason': 'compiler-artifact', 'target': {'name': 'g0-2-slate-probe'}, 'executable': str(actual)}
            artifacts.write_text(json.dumps(artifact) + '\n')
            run = subprocess.run(['sh', str(script)], env=env, capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertEqual(result.read_text(), str(actual))
            result.unlink()
            artifacts.write_text('')
            run = subprocess.run(['sh', str(script)], env=env, capture_output=True, text=True)
            self.assertNotEqual(run.returncode, 0)
            self.assertFalse(result.exists())
            for content in ('not json\n', json.dumps(artifact) + '\n' + json.dumps(artifact) + '\n'):
                artifacts.write_text(content)
                run = subprocess.run(['sh', str(script)], env=env, capture_output=True, text=True)
                self.assertNotEqual(run.returncode, 0)
                self.assertFalse(result.exists())
            run = subprocess.run(['sh', str(script)], env=dict(env, CARGO_FAIL='yes'),
                                 capture_output=True, text=True)
            self.assertEqual(run.returncode, 42)
            self.assertFalse(result.exists())


if __name__ == '__main__':
    unittest.main()
