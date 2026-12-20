"""Negative controls for the Admin-specific retry evidence."""
import importlib.util
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("admin_retry", Path(__file__).with_name("check-native-admin-retry.py"))
module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(module)


def row(ordinal, method, path, target, status):
    return {"ordinal": ordinal, "method": method, "path": path, "target": target, "status": status}


class AdminRetryEvidenceTests(unittest.TestCase):
    def test_terminal_requires_actual_open_deadline_and_duration(self):
        module.validate_terminal(1, "", "native: Authority::open deadline", 12.0)
        for code, output, error, elapsed in (
            (1, "", "unrelated error", 12.0),
            (1, "", "Authority::open deadline", 2.0),
            (1, "", "Authority::open deadline", 17.0),
            (0, "", "Authority::open deadline", 12.0),
            (1, "ready", "Authority::open deadline", 12.0),
        ):
            with self.assertRaises(AssertionError):
                module.validate_terminal(code, output, error, elapsed)

    def test_transient_requires_inventory_discovery_same_target_and_retry(self):
        initial = [
            row(1, "GET", "/bucket?list-type=2", False, 200),
            row(2, "GET", "/bucket?list-type=2&prefix=ms106-v1%2Fbucket%2Fmanifest%2F", False, 200),
            row(3, "GET", "/bucket/ms106-v1/bucket/manifest/01.manifest", True, 503),
            row(4, "GET", "/bucket/ms106-v1/bucket/manifest/01.manifest", True, 200),
        ]
        self.assertEqual(len(module.validate_records(initial, False)), 2)
        for invalid in (
            initial[1:],
            [dict(initial[1], ordinal=1), dict(initial[0], ordinal=2), *initial[2:]],
            [initial[0], *initial[2:]],
            initial[:3],
            initial[:3] + [dict(initial[3], path="/bucket/other.manifest")],
            initial[:2] + [row(3, "PUT", "/bucket/new", False, 200)] + initial[2:],
        ):
            with self.assertRaises(AssertionError):
                module.validate_records(invalid, False)

    def test_persistent_requires_only_failed_attempts(self):
        records = [
            row(1, "GET", "/bucket?list-type=2", False, 200),
            row(2, "GET", "/bucket?prefix=ms106-v1%2Fbucket%2Fmanifest%2F", False, 200),
            row(3, "GET", "/bucket/ms106-v1/bucket/manifest/01.manifest", True, 503),
            row(4, "GET", "/bucket/ms106-v1/bucket/manifest/01.manifest", True, 503),
        ]
        self.assertEqual(len(module.validate_records(records, True)), 2)
        with self.assertRaises(AssertionError):
            module.validate_records(records[:3] + [dict(records[3], status=200)], True)


if __name__ == "__main__":
    unittest.main()
