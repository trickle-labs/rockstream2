"""Offline unit and negative-control tests for MS-146 diagnostic harness and namespace wiring."""
import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
SCRIPTS = Path(__file__).resolve().parent
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import native_ms140_costs as costs
import native_ms146_diagnostic as ms146


def _load_replacement():
    spec = importlib.util.spec_from_file_location(
        'check_native_replacement',
        SCRIPTS / 'check-native-replacement.py',
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class Ms146HarnessTests(unittest.TestCase):
    def test_preflight_and_stage_b_limits_are_explicit(self):
        pf = ms146.ms146_preflight()
        self.assertEqual(pf['format'], 'ms146-v1')
        self.assertEqual(pf['small_rows'], 5)
        self.assertEqual(pf['large_seed_rows'], 31)
        self.assertEqual(pf['large_peak_rows'], 32)
        self.assertEqual(pf['post_drain_wal_ids'], 10)
        sb = pf['stage_b']
        self.assertEqual(sb['highest_unmodified_verified_rows'], 32)
        self.assertEqual(sb['first_binding_limit_rows'], 33)
        self.assertFalse(sb['stage_b_targets']['1000_rows']['admitted_unmodified'])
        self.assertFalse(sb['stage_b_targets']['10000_rows']['admitted_unmodified'])

    def test_namespace_switches_cleanly_between_ms140_and_ms146(self):
        repl = _load_replacement()

        class FakeBucket:
            name = 'bucket'

        class FakeRun:
            case = 'ms140'
            ms140_direct = False
            ms146 = False
            bucket = FakeBucket()

        refs = {
            'head': {'id': 7, 'segments': [], 'external_dbs': [], 'l0': [], 'compacted': [], 'replay_after_wal_id': 1},
            'protected': [],
            'inventory': {'verified_suffix_files': 1},
            'highwaters': {'compactions_revision': 2},
        }
        run = FakeRun()
        self.assertEqual(
            repl.reference_keys(run, refs),
            {'ms140-v2/bucket/manifest/00000000000000000007.manifest'},
        )
        self.assertTrue(all(k.startswith('ms140-v2/bucket/') for k in costs.active_metadata(run, refs)))

        run.ms146 = True
        self.assertEqual(
            repl.reference_keys(run, refs),
            {'ms146-v1/bucket/manifest/00000000000000000007.manifest'},
        )
        self.assertTrue(all(k.startswith('ms146-v1/bucket/') for k in costs.active_metadata(run, refs)))

        run.ms140_direct = True
        self.assertEqual(
            repl.reference_keys(run, refs),
            {'ms146-v1/direct-bucket/manifest/00000000000000000007.manifest'},
        )

    def test_output_path_rejects_inside_repo_and_accepts_external(self):
        with self.assertRaises(ValueError):
            ms146.ms145.validate_output_path(ms146.ROOT / 'trace.jsonl')
        with tempfile.TemporaryDirectory() as tmp:
            p = ms146.ms145.validate_output_path(Path(tmp) / 'trace.jsonl')
            self.assertEqual(p.name, 'trace.jsonl')


if __name__ == '__main__':
    unittest.main()
