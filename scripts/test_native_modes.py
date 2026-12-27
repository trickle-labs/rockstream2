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
    def test_pressure_feedback_keeps_only_the_confirmed_parent(self):
        child = Mock()
        orders = [[101, 200, 200], [102, -100, -100]]
        snapshot = json.dumps([11, PARENT[0], orders])
        for samples, ready in [(["11"], []), (["10", "11"], []), (["10", "11"], [child.stdout])]:
            sql = Mock(side_effect=[*samples, snapshot])
            with patch.object(module.base.select, "select", return_value=(ready, [], [])):
                sales, source = module.base.pressure_feedback(sql, child, 10, 11)
            self.assertEqual(sql.call_count, len(samples) + 1)
            self.assertEqual(sales, {"cut": 11, "definition": 1, "status": "active", "rows": PARENT[0]})
            self.assertEqual(source["rows"], orders)
            self.assertEqual(source["cut"], 11)
        with patch.object(module.base.select, "select", return_value=([child.stdout], [], [])):
            self.assertIsNone(module.base.pressure_feedback(Mock(side_effect=["10", "10"]), child, 10, 11))
        for samples in [["12"], ["9"], ["11", "[10, [], []]"], ["11", "[null, [], []]"]]:
            with self.assertRaises(AssertionError):
                module.base.pressure_feedback(Mock(side_effect=samples), child, 10, 11)
        with (patch.object(module.base.time, "monotonic", side_effect=[0, 5]),
              patch.object(module.base.select, "select", return_value=([], [], [])),
              self.assertRaisesRegex(AssertionError, "missing pressure decision")):
            module.base.pressure_feedback(Mock(return_value="10"), child, 10, 11)

    def test_pressure_relief_checks_filtered_outputs(self):
        orders = [[101, 200, 200], [102, -100, -100]]
        for count in (1, 2, 5):
            run = module.Run(None, None, Mock(side_effect=[json.dumps(PARENT[0]), json.dumps(orders)] * 2), None)
            run.result_count = str(count)
            run.snapshots = {11: PARENT[:count]}
            results = {name: {"cut": 11, "definition": 1, "status": "active", "rows": rows}
                       for name, rows in zip(["sales", "r2", "r3", "r4", "r5"], PARENT[:count])}
            results["orders"] = {"cut": 11, "failed": None, "rows": orders, "definition": 1,
                                 "status": "active", "error_code": None}
            ask = Mock(side_effect=results.__getitem__)
            run.check_pressure(ask, 11)
            self.assertEqual(ask.call_count, count + 1)
            results["sales" if count == 1 else f"r{count}"]["rows"] = []
            with self.assertRaises(AssertionError):
                run.check_pressure(ask, 11)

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
