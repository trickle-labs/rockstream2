import unittest

from diagnose_native_remaining import FAILED, MATRIX, PREVIOUS, remaining_arms


class RemainingArms(unittest.TestCase):
    def records(self):
        rows = [{"binary_sha256": "binary"}]
        for repetition, unrelated, count in MATRIX[:7]:
            rows.append({"repetition": repetition, "unrelated_pairs": unrelated, "results": count,
                         "windows": [{"commit_to_observed_read_ns": [0] * 96,
                                      "access": {"instrumented": True}} for _ in range(3)],
                         "compactions_capture": {"complete": True}, "transport_failures": {}})
        return rows

    def test_excludes_completed_and_failed_arms(self):
        remaining = remaining_arms(self.records(), "binary")
        self.assertEqual(len(remaining), 10)
        self.assertNotIn(FAILED, remaining)
        self.assertFalse(PREVIOUS.intersection(remaining))

    def test_rejects_wrong_identity_duplicate_and_incomplete(self):
        with self.assertRaises(ValueError):
            remaining_arms(self.records(), "different")
        rows = self.records()
        rows[-1] = rows[-2]
        with self.assertRaises(ValueError):
            remaining_arms(rows, "binary")
        rows = self.records()
        rows[1]["compactions_capture"]["complete"] = False
        with self.assertRaises(ValueError):
            remaining_arms(rows, "binary")


if __name__ == "__main__":
    unittest.main()
