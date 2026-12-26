"""Offline unit and negative-control tests for MS-147 live diagnostic harness."""
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.dont_write_bytecode = True

SCRIPTS = Path(__file__).resolve().parent
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import native_ms140_costs as costs
import native_ms147_diagnostic as ms147
import native_lifecycle_fixture as lf


class Ms147HarnessTests(unittest.TestCase):
    def test_preflight_schedule_bounds_and_stage3_refusal(self):
        pf = ms147.ms147_preflight()
        self.assertEqual(pf['format'], 'ms147-v1')
        self.assertEqual(pf['max_source_rows'], 1_024)
        self.assertEqual(pf['max_orders'], 32)
        self.assertEqual(pf['source_bytes_cap'], 65_536)
        self.assertEqual(pf['recovery_work_cap'], 2_000_000_000)
        self.assertEqual(
            pf['schedule'],
            [
                'control32-0',
                'intermediate256-0',
                'target1024-0',
                'target1024-1',
                'control32-1',
                'control32-2',
                'target1024-2',
            ],
        )
        self.assertEqual(pf['arms']['control32']['peak_rows'], 32)
        self.assertEqual(pf['arms']['intermediate256']['peak_rows'], 256)
        self.assertEqual(pf['arms']['target1024']['peak_rows'], 1_024)
        self.assertLessEqual(pf['arms']['target1024']['peak_canonical_source_bytes'], 65_536)
        stage3 = pf['stage3_static_refusal']
        self.assertEqual(stage3['attempted_rows'], 10_000)
        self.assertFalse(stage3['live_execution_attempted'])
        self.assertFalse(stage3['admitted'])
        self.assertGreater(stage3['estimated_canonical_source_bytes'], 65_536)

    def test_seed_sql_exact_32_byte_regions_and_count(self):
        sql = ms147.seed_unmatched_customers_sql(1_018)
        self.assertIn('(9, \'West-CH-Region-Unmatched-0000009\')', sql)
        self.assertIn('(1026, \'West-CH-Region-Unmatched-0001026\')', sql)
        self.assertEqual(sql.count('West-CH-Region-Unmatched-'), 1_018)
        self.assertEqual(ms147.seed_unmatched_customers_sql(0), '')
        with self.assertRaises(ValueError):
            ms147.seed_unmatched_customers_sql(-1)

    def test_three_way_namespace_isolation_ms140_ms146_ms147(self):
        refs = {
            'head': {'id': 7, 'replay_after_wal_id': 1, 'l0': [], 'compacted': [], 'segments': [], 'external_dbs': []},
            'protected': [],
            'inventory': {'verified_suffix_files': 1},
            'highwaters': {'compactions_revision': 1},
        }
        run = SimpleNamespace(
            case='ms140',
            ms140_direct=False,
            ms146=False,
            ms147=False,
            bucket=SimpleNamespace(name='bucket'),
        )
        self.assertEqual(
            lf.replacement.reference_keys(run, refs),
            {'ms140-v2/bucket/manifest/00000000000000000007.manifest'},
        )
        self.assertTrue(all(k.startswith('ms140-v2/bucket/') for k in costs.active_metadata(run, refs)))

        run.ms146 = True
        self.assertEqual(
            lf.replacement.reference_keys(run, refs),
            {'ms146-v1/bucket/manifest/00000000000000000007.manifest'},
        )
        self.assertTrue(all(k.startswith('ms146-v1/bucket/') for k in costs.active_metadata(run, refs)))

        run.ms146 = False
        run.ms147 = True
        self.assertEqual(
            lf.replacement.reference_keys(run, refs),
            {'ms147-v1/bucket/manifest/00000000000000000007.manifest'},
        )
        self.assertTrue(all(k.startswith('ms147-v1/bucket/') for k in costs.active_metadata(run, refs)))

        run.ms140_direct = True
        self.assertEqual(
            lf.replacement.reference_keys(run, refs),
            {'ms147-v1/direct-bucket/manifest/00000000000000000007.manifest'},
        )
        run.ms146 = True
        with self.assertRaises(AssertionError):
            lf.replacement.reference_keys(run, refs)
        with self.assertRaises(AssertionError):
            costs._namespace(run)

    def test_distinguishing_cut_checks_exact_cardinality_and_bags(self):
        init_q4 = {('North',): 1, ('South',): 1}
        init_sales = {('North', 2, '3000'): 1, ('South', 1, '700'): 1}
        d1_q4 = {**init_q4, ('West-CH-Region-Unmatched-0000009',): 1}
        d1_sales = {**init_sales, ('West-CH-Region-Unmatched-0000009', 1, '100'): 1}
        ms147.verify_ms147_distinguishing_cut('target1024', d1_q4, d1_sales, init_q4, init_sales, 1_024, 'D1')
        ms147.verify_ms147_distinguishing_cut('target1024', init_q4, init_sales, init_q4, init_sales, 1_023, 'D2')
        with self.assertRaises(AssertionError):
            ms147.verify_ms147_distinguishing_cut('target1024', init_q4, init_sales, init_q4, init_sales, 1_024, 'D1')
        with self.assertRaises(AssertionError):
            ms147.verify_ms147_distinguishing_cut('target1024', d1_q4, d1_sales, init_q4, init_sales, 1_023, 'D1')

    def test_read_bounded_line_handles_large_inspect_payload_and_truncation(self):
        import io
        large_payload = '{"images": "' + ('x' * 80_000) + '"}\n'
        self.assertEqual(ms147.read_bounded_line(io.StringIO(large_payload)), large_payload.rstrip('\n'))
        with self.assertRaises(RuntimeError):
            ms147.read_bounded_line(io.StringIO('x' * 128), limit=64)

    def test_output_path_must_stay_outside_checkout(self):
        with self.assertRaises(ValueError):
            ms147.ms145.validate_output_path(ms147.ROOT / 'ms147-trace.jsonl')
        with tempfile.TemporaryDirectory() as tmp:
            p = ms147.ms145.validate_output_path(Path(tmp) / 'ms147-trace.jsonl')
            self.assertEqual(p.name, 'ms147-trace.jsonl')


if __name__ == '__main__':
    unittest.main()
