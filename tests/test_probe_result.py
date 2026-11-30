"""The stable probe job must not accept missing or failed evidence."""
import os
from pathlib import Path
import subprocess
import unittest

SCRIPT = Path(__file__).resolve().parent.parent / 'scripts/check-probe-result.py'


class ProbeResult(unittest.TestCase):
    def check_result(self, selection, outcome='success', results=('success',) * 2):
        env = dict(os.environ, SELECTION=selection, SELECTION_OUTCOME=outcome,
                   INSTALL_OUTCOME='success', PG_VERSION_OUTCOME='success', FAST_OUTCOME='success',
                   PROBE_OUTCOME=results[0], SILO_OUTCOME=results[1])
        return subprocess.run(['python3', str(SCRIPT)], env=env, capture_output=True).returncode

    def test_run_and_not_applicable(self):
        self.assertEqual(self.check_result('run'), 0)
        self.assertEqual(self.check_result('skip', results=('skipped',) * 2), 0)

    def test_missing_failed_cancelled_and_wrong_selection_fail(self):
        for index in range(2):
            for bad in ('', 'failure', 'cancelled', 'skipped'):
                with self.subTest(index=index, outcome=bad):
                    results = ['success'] * 2
                    results[index] = bad
                    self.assertNotEqual(self.check_result('run', results=results), 0)
        for outcome in ('', 'failure', 'cancelled', 'skipped'):
            self.assertNotEqual(self.check_result('run', outcome=outcome), 0)
        self.assertNotEqual(self.check_result('unexpected'), 0)
        self.assertNotEqual(self.check_result('skip', results=('skipped', 'success')), 0)

    def test_aggregate_rejects_missing_fast_evidence(self):
        for selection, expected in (('run', 'success'), ('skip', 'skipped')):
            for field in ('INSTALL_OUTCOME', 'PG_VERSION_OUTCOME', 'FAST_OUTCOME'):
                for bad in ('', 'failure', 'cancelled', 'skipped'):
                    with self.subTest(selection=selection, field=field, outcome=bad):
                        env = dict(os.environ, SELECTION=selection, SELECTION_OUTCOME='success',
                                   INSTALL_OUTCOME='success', PG_VERSION_OUTCOME='success', FAST_OUTCOME='success',
                                   PROBE_OUTCOME=expected, SILO_OUTCOME=expected)
                        env[field] = bad
                        result = subprocess.run(['python3', str(SCRIPT)], env=env, capture_output=True)
                        self.assertNotEqual(result.returncode, 0)


if __name__ == '__main__':
    unittest.main()
