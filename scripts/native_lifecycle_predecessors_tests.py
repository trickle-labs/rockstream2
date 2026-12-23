"""Offline dispatch and refusal controls for predecessor fixtures."""
import unittest
from types import SimpleNamespace
from unittest.mock import Mock

import native_lifecycle_predecessors as predecessors


class PredecessorTests(unittest.TestCase):
    def test_dispatches_exact_case_and_count(self):
        for site, count in predecessors.COUNTS.items():
            with self.subTest(site=site):
                run = SimpleNamespace(case="lifecycle", count=count, workers=0,
                                      check_budget=Mock(), sql=Mock(return_value="0"),
                                      bucket=SimpleNamespace(inventory=Mock(return_value={})), drain=Mock())
                base = SimpleNamespace(equal=lambda a, b: self.assertEqual(a, b))
                proof = Mock()
                pins = ("revision", "tree", "binary", "settings")
                predecessors.exercise(run, base, proof, site, pins)
                self.assertEqual(run.case, site)
                run.drain.assert_called_once()
                if site in ("twin0a", "twin5a"):
                    proof.continuation.assert_called_once_with(run, -2, repeat=site == "twin5a")
                elif site in ("rows32", "rows33"):
                    proof.replacement_guard.assert_called_once_with(run, site)
                elif site == "admission":
                    proof.record_fixture_pin.assert_called_once_with(run, site, *pins)
                    proof.initial_admission.assert_called_once_with(run)
                elif site == "tail577":
                    proof.low577_recovery.assert_called_once_with(run, *pins)
                else:
                    proof.recovery_tail.assert_called_once_with(run, 64, *pins)

    def test_refuses_unknown_site_and_reused_or_wrong_fixture(self):
        run = SimpleNamespace(case="lifecycle", count=0, workers=0)
        with self.assertRaises(ValueError):
            predecessors.exercise(run, None, None, "unknown", (1, 2, 3, 4))
        with self.assertRaises(ValueError):
            predecessors.exercise(run, None, None, "twin5a", (1, 2, 3, 4))
        run.workers = 1
        with self.assertRaises(ValueError):
            predecessors.exercise(run, None, None, "twin0a", (1, 2, 3, 4))


if __name__ == "__main__":
    unittest.main()
