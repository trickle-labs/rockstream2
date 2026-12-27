"""Controls for exact PostgreSQL snapshots and recovered results."""
import importlib.util
import json
import unittest
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import Mock, patch

spec = importlib.util.spec_from_file_location("native_overlap", Path(__file__).with_name("check-native-overlap.py"))
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

# Orders +2.00 and -1.00 distinguish unfiltered and positive-only results.
PARENT = [[["N", 2, "100"]], [["N", 2]], [["N", "100"]], [["N", 1]], [["N", "200"]]]


class RecoveredResultTests(unittest.TestCase):
    def test_one_query_per_cut_keeps_the_parent(self):
        for count in (1, 2, 5):
            empty = [[] for _ in range(count)]
            sql = Mock(side_effect=["10", "source", json.dumps(PARENT[:count]), "11", json.dumps(empty)])
            run = module.Run(None, None, sql, None)
            run.result_count = str(count)
            self.assertEqual(run.seed(), 10)
            self.assertEqual(run.change("DELETE FROM orders;"), 11)
            self.assertEqual(run.snapshots, {10: PARENT[:count], 11: empty})
            for call in (sql.call_args_list[2], sql.call_args_list[4]):
                statement = call.args[0]
                self.assertEqual(statement.count("ORDER BY region"), count)
                positions = [statement.index(query) for query in module.bench.RESULTS[:count]]
                self.assertEqual(positions, sorted(positions))

    def test_incomplete_or_extra_postgres_results_fail(self):
        for response in ("[[]]", "[[], [], []]", "[[], null]", "{}"):
            with self.assertRaises(AssertionError):
                module.bench.expected_snapshot(Mock(return_value=response), 2)

    def test_inspect_requires_parent_snapshot_and_all_recovered_rows(self):
        run = module.Run(None, None, None, None)
        run.source, run.cuts = "source", [10, 11]
        run.snapshots = {11: [[], [], [], [], []]}
        child = Mock()
        child.wait.return_value = 0
        run.worker = lambda _: nullcontext(child)
        run.drain = Mock()
        sales = {"cut": 10, "definition": 1, "status": "active", "rows": [["N", 2, "100"]]}
        orders = {"failed": None}
        record = {"cut": 10, "source": "source", "sequence": 1, "sales": sales, "orders": orders,
                  "r2": dict(sales, rows=[["N", 2]]), "r3": dict(sales, rows=[["N", "100"]]),
                  "r4": dict(sales, rows=[["N", 1]]), "r5": dict(sales, rows=[["N", "200"]])}
        with patch.object(module, "inspection_line", side_effect=lambda _: json.dumps(record)):
            with self.assertRaises(KeyError):
                run.inspect((sales, orders))
            run.snapshots[10] = PARENT
            self.assertEqual(run.inspect((sales, orders)), 10)
            record["r5"]["rows"] = []
            with self.assertRaises(AssertionError):
                run.inspect((sales, orders))
            del record["r5"]
            with self.assertRaises(KeyError):
                run.inspect((sales, orders))

    def test_equal_rows_cannot_hide_stale_cut_or_wrong_status(self):
        value = {"cut": 10, "definition": 1, "status": "active", "rows": [["N", 1]]}
        module.recovered_result(value, 10, [["N", 1]])
        for wrong in ({"cut": 9}, {"status": "quarantined"}, {"definition": 2}):
            with self.assertRaises(AssertionError):
                module.recovered_result(dict(value, **wrong), 10, [["N", 1]])


if __name__ == "__main__":
    unittest.main()
