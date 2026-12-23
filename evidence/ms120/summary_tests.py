"""Offline tests for the sanitized pilot log reducer."""

import gzip
import tempfile
import unittest
from pathlib import Path

import summary


class SummaryTests(unittest.TestCase):
    def test_negative_inventory_ceiling_self_test(self):
        self.assertTrue(summary.self_test())

    def test_reads_compressed_jsonl(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "case.jsonl.gz"
            with gzip.open(path, "wt", encoding="utf-8") as stream:
                stream.write('{"event":"health","setup_requests":2}\n')
            self.assertEqual(summary.read_log(path), [{"event": "health", "setup_requests": 2}])

    def test_three_run_group_reports_variability_and_coverage(self):
        cases = [
            {"count": 5, "scenario_seconds": value,
             "source_changes_per_second": 6 / value}
            for value in (3.0, 3.2, 2.8)
        ]
        grouped = summary.group_cases(cases)
        self.assertEqual(len(grouped), 1)
        self.assertEqual(grouped[0]["runs_seen"], 3)
        self.assertEqual(grouped[0]["coverage_rate"], 1.0)
        self.assertIsNotNone(grouped[0]["metrics"]["scenario_seconds"]["sample_stdev"])

    def test_single_run_has_no_fabricated_variability(self):
        grouped = summary.group_cases([{"count": 0, "scenario_seconds": 3.0}])
        self.assertFalse(grouped[0]["three_run_summary_ready"])
        self.assertIsNone(grouped[0]["metrics"]["scenario_seconds"]["sample_stdev"])
        self.assertEqual(grouped[0]["automatic_metrics"]["scenario_seconds"]["n"], 0)


if __name__ == "__main__":
    unittest.main()
