"""Synthetic offline tests for automatic lifecycle evidence reduction."""

import gzip
import json
import tempfile
import unittest
from pathlib import Path

import summary


def fixture(count=0, shift=0):
    rows = [{"event": "lifecycle_start", "mode": "automatic", "count": count, "ns": 100}]
    for cycle in range(1, 7):
        plan = "scan" if cycle % 2 else "indexed"
        rows.extend([
            {"event": "lifecycle_progress", "generation": cycle, "copied": 3, "applied": 1},
            {"event": "lifecycle_cycle", "cycle": cycle, "plan": plan,
             "activation_ns": 2, "backfill_ns": 10, "time_to_verified_ns": 20 + shift, "time_to_active_ns": 30 + shift},
        ])
        source = {"event": "lifecycle_source_change", "cycle": cycle, "cut": cycle,
                  "transaction": 1, "mutations": 2, "ns": 200 + cycle * 100}
        rows.append(source)
        rows.extend([
            {"event": "lifecycle_caught_up", "cycle": cycle, "cut": cycle,
             "tx": 1, "ns": source["ns"] + 10 + shift, "elapsed_ns": 15 + shift},
            {"event": "lifecycle_readers", "cycle": cycle,
             "samples": [{"query": "sales", "latency_ns": 5 + shift}]},
            {"event": "lifecycle_storage", "cycle": cycle,
             "tracked_peak_objects": 10 + shift, "tracked_peak_bytes": 100 + shift},
        ])
        if cycle in (2, 4, 6):
            rows.extend([dict(source, cut=cycle + 10, transaction=2, mutations=1),
                         {"event": "lifecycle_caught_up", "cycle": cycle, "cut": cycle + 10,
                          "tx": 2, "ns": source["ns"] + 20 + shift, "elapsed_ns": 25 + shift}])
            rows.append({"event": "lifecycle_settled_debt", "cycle": cycle,
                         "objects": 5 + shift, "bytes": 50 + shift,
                         "reclaimed_previous_wal": ["w"]})
    rows.append({"event": "lifecycle_complete", "ns": 2000 + shift,
                 "worker_cpu_seconds": 0.2 + shift / 1000,
                 "child_rss_bytes": 2000 + shift, "wire_requests": 100 + shift,
                 "wire_bytes": 1000 + shift})
    rows.extend([{"event":"inventory", "peak_count":20, "peak_bytes":200},
                 {"event":"cleanup_verified"}, {"ok":True, "code":0}])
    return rows


class SummaryTests(unittest.TestCase):
    def write(self, path, rows, compressed=False):
        opener = gzip.open if compressed else open
        with opener(path, "wt", encoding="utf-8") as stream:
            for row in rows:
                stream.write(json.dumps(row) + "\n")

    def test_synthetic_automatic_runs_group_by_count_with_ranges(self):
        with tempfile.TemporaryDirectory() as tmp:
            first, second = Path(tmp) / "one.jsonl", Path(tmp) / "two.jsonl.gz"
            self.write(first, fixture())
            self.write(second, fixture(0, 10), compressed=True)
            result = summary.summarize([first, second])
        self.assertEqual(result["groups"][0]["sample_size"], 2)
        self.assertEqual(result["groups"][0]["ranges"]["activation_max_ns"],
                         {"n": 2, "min": 30, "max": 40})
        self.assertEqual(result["runs"][0]["offered_mutations"], 15)
        self.assertEqual(result["runs"][0]["caught_up_transactions"], 9)

    def test_rejects_missing_exact_catchup(self):
        rows = fixture()
        rows = [row for row in rows if not (row.get("event") == "lifecycle_caught_up"
                                             and row.get("cycle") == 3)]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "incomplete.jsonl"
            self.write(path, rows)
            with self.assertRaises(summary.EvidenceError):
                summary.reduce_run(path)

    def test_rejects_missing_pair_of_second_write_and_observation(self):
        rows = [row for row in fixture() if row.get("cut") != 12]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "missing.jsonl"
            self.write(path, rows)
            with self.assertRaises(summary.EvidenceError):
                summary.reduce_run(path)

    def test_rejects_nonautomatic_case(self):
        rows = fixture()
        rows[0]["mode"] = "manual"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "manual.jsonl"
            self.write(path, rows)
            with self.assertRaises(summary.EvidenceError):
                summary.reduce_run(path)


if __name__ == "__main__":
    unittest.main()
