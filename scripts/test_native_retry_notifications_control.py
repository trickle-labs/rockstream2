"""Negative controls for scheduled-retry evidence."""
import importlib.util
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "retry_control", Path(__file__).with_name("check-native-retry-notifications.py")
)
control = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(control)


class RetryCounterControlTests(unittest.TestCase):
    def test_expected_counts_and_attempts(self):
        control.validate_counter({"scheduled_object": 0, "scheduled_multipart": 0}, "none", 1)
        control.validate_counter({"scheduled_object": 1, "scheduled_multipart": 0}, "transient", 2)
        for value, mode, attempts in (
            ({"scheduled_object": 1, "scheduled_multipart": 0}, "none", 1),
            ({"scheduled_object": 0, "scheduled_multipart": 0}, "transient", 2),
            ({"scheduled_object": 1, "scheduled_multipart": 1}, "transient", 2),
            ({"scheduled_object": 1, "scheduled_multipart": 0}, "transient", 3),
        ):
            with self.assertRaises(AssertionError):
                control.validate_counter(value, mode, attempts)


if __name__ == "__main__":
    unittest.main()
