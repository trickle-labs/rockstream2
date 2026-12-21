"""Offline negative controls for the MS-110 real-process comparator."""

import importlib.util
import unittest
from copy import deepcopy
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "replacement", Path(__file__).with_name("check-native-replacement.py")
)
driver = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(driver)


class ReplacementOracle(unittest.TestCase):
    def test_receipt_preserves_order_and_detects_omitted_change(self):
        before = [{"C": [1, "West"]}, {"O": [8, 1, 900]}]
        after = [{"C": [2, "North"]}, {"O": [8, 1, -500]}]
        keys = [("O", 8), ("C", 1), ("C", 2)]
        self.assertEqual(
            driver.receipt(before, after, keys),
            [
                {"old": before[1], "new": after[1]},
                {"old": before[0], "new": None},
                {"old": None, "new": after[0]},
            ],
        )
        self.assertEqual(driver.receipt([], after, None), [{"old": None, "new": row} for row in after])
        for wrong in [keys[1:], [*keys, keys[1]]]:
            with self.assertRaises(AssertionError):
                driver.receipt(before, after, wrong)

    def test_request_epoch_is_encoded_in_the_operation(self):
        prior = {"source": "old", "cut": 60}
        req = driver.request("fixture", prior, 0xE2)
        self.assertEqual(req["epoch"], 226)
        self.assertRegex(req["operation"], r"^00000000000000e2[0-9a-f]{32}$")
        for epoch in (0, -1, 1 << 64):
            with self.assertRaises(AssertionError):
                driver.request("fixture", prior, epoch)

    def test_note_only_update_distinguishes_null_and_empty_text(self):
        row = {"O": [1, 2, 3]}
        receipt = driver.receipt([row], [row], [("O", 1)], ({"1": None}, {"1": ""}))
        self.assertEqual(receipt, [{"old": row, "new": row, "note": [None, ""]}])
        with self.assertRaises(AssertionError):
            driver.receipt([row], [row], [], ({"1": None}, {"1": ""}))
        self.assertEqual(driver.receipt([], [row], None), [{"old": None, "new": row}])

    def test_replacement_seed_omits_note_but_next_order_receipt_keeps_it(self):
        seed = [{"C": [2, "South"]}, {"O": [103, 2, 700]}]
        current = [{"C": [2, "East"]}, {"O": [103, 2, 800]}, {"O": [104, 3, 600]}]
        notes = ({"103": "gap"}, {"103": "live", "104": None})
        self.assertTrue(all("note" not in change for change in driver.receipt([], seed, None)))
        changes = driver.receipt(seed, current, [("C", 2), ("O", 103), ("O", 104)], notes)
        self.assertNotIn("note", changes[0])
        self.assertEqual(changes[1]["note"], ["gap", "live"])
        self.assertEqual(changes[2]["note"], [None, None])

    def test_confirmation_cannot_hide_ahead_write_or_apply(self):
        for field in range(3):
            positions = [40] * 3
            positions[field] += 1
            status = {"confirmed": 40, "positions": positions, "active": True}

            class Source:
                @staticmethod
                def slot_status(sample=status):
                    return sample

            with self.subTest(position=field), self.assertRaisesRegex(AssertionError, "feedback ahead"):
                driver.Run.feedback(Source(), 40)

    def test_cold_read_detects_mixed_lineage_and_hidden_state(self):
        expected = {
            "source": "new",
            "sequence": 2,
            "cut": 40,
            "lineage": {
                "gaps": [{"seed": 15}, {"seed": 30}],
                "gap": {"request": {"operation": "selected"}, "seed": 30, "mapping": 1},
                "images": [{"O": [105, 9, -200]}],
                "receipt": [40, 92, []],
                "floor": 40,
            },
            "orders": {
                "source": "old",
                "failed": 20,
                "cut": 10,
                "status": "quarantined",
                "rows": [[8, 900, 900]],
            },
        }
        value = dict(expected, epoch=5)
        self.assertEqual(driver.verify_inspection(value, expected, 0), 5)
        for path, changed in [
            (("epoch",), True),
            (("sequence",), 3),
            (("source",), "old"),
            (("lineage", "gap", "request", "operation"), "other"),
            (("lineage", "gap", "seed"), 40),
            (("lineage", "gaps", 0, "seed"), 10),
            (("lineage", "gap", "mapping"), 2),
            (("lineage", "images", 0, "O", 2), -700),
            (("lineage", "floor"), 30),
            (("lineage", "receipt", 1), 91),
            (("orders", "source"), "new"),
            (("orders", "rows"), []),
            (("orders", "failed"), None),
        ]:
            with self.subTest(path=path), self.assertRaises(AssertionError):
                wrong = deepcopy(value)
                at = wrong
                for key in path[:-1]:
                    at = at[key]
                at[path[-1]] = changed
                driver.verify_inspection(wrong, expected, 0)


if __name__ == "__main__":
    unittest.main()
