"""Offline dispatch and refusal controls for predecessor fixtures."""
import unittest
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import Mock, patch

import native_lifecycle_predecessors as predecessors


class PredecessorTests(unittest.TestCase):
    def test_unavailable_object_refuses_then_recovers(self):
        run = SimpleNamespace(seed=Mock(return_value=10), cuts=[10], sql=Mock(),
                              bucket=SimpleNamespace(stats=Mock(return_value={"deletions": 3}),
                                                     arm=Mock(), wait=Mock(), release=Mock()),
                              reject=Mock(), drain=Mock(), inspect=Mock())

        @contextmanager
        def process(mode):
            self.assertEqual(mode, "init")
            yield lambda: {"ready": 10}, None

        run.process = process
        base = SimpleNamespace(equal=lambda a, b: self.assertEqual(a, b),
                               oracle=Mock(return_value="expected"), confirmed=Mock(return_value=10))
        predecessors.unavailable(run, base)
        run.bucket.arm.assert_called_once_with("deny")
        run.reject.assert_called_once_with("native: ", mode="inspect")
        run.bucket.wait.assert_called_once()
        run.bucket.release.assert_called_once()
        run.inspect.assert_called_once_with("expected")

    def test_dispatches_exact_case_and_count(self):
        for site, count in predecessors.COUNTS.items():
            with self.subTest(site=site):
                run = SimpleNamespace(case="lifecycle", count=count, workers=0,
                                      check_budget=Mock(), sql=Mock(return_value="0"),
                                      binary="binary", root="root", worker=Mock(), process=Mock(),
                                      bucket=SimpleNamespace(inventory=Mock(return_value={})), drain=Mock())
                base = SimpleNamespace(equal=lambda a, b: self.assertEqual(a, b),
                                       Run=Mock(side_effect=lambda *args: SimpleNamespace()), twins=Mock())
                proof = Mock()
                pins = ("revision", "tree", "binary", "settings")
                overlap = SimpleNamespace(Run=Mock(side_effect=lambda *args: SimpleNamespace()), group_failure=Mock())
                with (patch.object(predecessors, "overlap_driver", return_value=overlap),
                      patch.object(predecessors, "unavailable") as unavailable):
                    predecessors.exercise(run, base, proof, site, pins)
                self.assertEqual(run.case, site)
                run.drain.assert_called_once()
                if site.startswith("ms105-"):
                    self.assertEqual(base.Run.call_args.args, ("binary", "root", run.sql, run.bucket))
                    if site == "ms105-unavailable":
                        unavailable.assert_called_once()
                        adapted = unavailable.call_args.args[0]
                    else:
                        base.twins.assert_called_once()
                        adapted = base.twins.call_args.args[0]
                        self.assertEqual(base.twins.call_args.args[1:], (int(site[-1]), False))
                    self.assertIs(adapted.worker, run.worker)
                    self.assertIs(adapted.process, run.process)
                    self.assertIs(adapted.drain, run.drain)
                elif site.startswith("ms106-"):
                    overlap.group_failure.assert_called_once()
                    adapted, amount = overlap.group_failure.call_args.args
                    self.assertEqual(amount, 60 if site.endswith("positive") else -60)
                    self.assertEqual(adapted.result_count, "5")
                    self.assertIs(adapted.worker, run.worker)
                    self.assertIs(adapted.process, run.process)
                    self.assertIs(adapted.drain, run.drain)
                elif site in ("twin0a", "twin5a"):
                    proof.continuation.assert_called_once_with(run, -2, repeat=site == "twin5a")
                elif site in ("rows32", "rows33"):
                    proof.replacement_guard.assert_called_once_with(run, site)
                elif site == "additive":
                    proof.additive.assert_called_once_with(run)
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
