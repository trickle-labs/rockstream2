"""Negative controls for recovery metadata at an equal-result cut."""
import importlib.util
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location("native_overlap", Path(__file__).with_name("check-native-overlap.py"))
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class RecoveredResultTests(unittest.TestCase):
    def test_equal_rows_cannot_hide_stale_cut_or_wrong_status(self):
        value = {"cut": 10, "definition": 1, "status": "active", "rows": [["N", 1]]}
        module.recovered_result(value, 10, [["N", 1]])
        for wrong in ({"cut": 9}, {"status": "quarantined"}, {"definition": 2}):
            with self.assertRaises(AssertionError):
                module.recovered_result(dict(value, **wrong), 10, [["N", 1]])


if __name__ == "__main__":
    unittest.main()
