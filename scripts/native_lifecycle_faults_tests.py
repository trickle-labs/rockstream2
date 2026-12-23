"""Deterministic controls for the fault driver; no processes or services."""
import io
import json
import unittest
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import Mock, patch

import native_lifecycle_faults as faults


class FakeRun:
    count = 0

    def __init__(self, site, outcome):
        self.site, self.outcome = site, outcome
        self.phase = "absent"
        self.initial = self.current = self.point(10, 1)
        self.generation = None
        self.drains = 0
        self.bucket = Mock()
        self.commands = []
        self.matched = False
        self.gate = "HIT " + site

    @staticmethod
    def point(cut, sequence):
        return {"cut": cut, "sequence": sequence, "lineage": {"receipt": [cut, sequence, []]}}

    def snapshot(self):
        return self.initial

    def observe(self, ask, expected):
        assert expected == self.current

    def change(self, prior, statement, keys):
        assert prior == self.current
        if "INSERT INTO customers" in statement:
            self.matched = True
        self.current = self.point(prior["cut"] + 1, prior["sequence"] + 1)
        return self.current

    def counts(self):
        return ({"North": 3 if self.matched else 2, "South": 1}, {"North": 2, "South": 1})

    def status(self):
        if self.phase == "absent":
            return {"status": "absent"}
        drop = self.phase == "dropped"
        return {"status": self.phase, "operation": 2 if drop else 1,
                "parent": {"generation": 1, "plan": "scan"} if drop else None,
                "active": {"generation": 1, "plan": "scan"} if self.phase == "active" else None,
                "start": faults.boundary(self.current if drop else self.initial),
                "at": faults.boundary(self.current), "reason": "operator" if self.phase == "cancelled" else None,
                "copied": 0, "applied": 0,
                "retained": int(self.site == "catchup" and self.phase == "pending"),
                "started_ms": 100 if self.phase == "pending" else None}

    def view(self):
        if self.generation is None:
            return {"error": "absent"}
        return {"generation": self.generation, "plan": "scan", "cut": self.current["cut"],
                "sequence": self.current["sequence"], "rows": self.counts()[0]}

    def ask(self, command=None):
        if command is None:
            return {"ready": self.current["cut"]}
        self.commands.append(command)
        if command == "view":
            return self.view()
        parts = command.split()
        op, number = parts[0], int(parts[1])
        if op == "build":
            self.phase = "pending"
        elif op == "verify":
            self.phase = "verified"
        elif op == "step":
            return {"status": "pending" if self.phase == "pending" else "rejected"}
        elif op == "activate":
            if self.phase == "pending":
                return {"status": "rejected"}
            if self.phase == "cancelled":
                return {"status": "rejected"}
            self.phase, self.generation = "active", number
        elif op == "cancel":
            self.phase, self.generation = "cancelled", None
        elif op == "drop":
            self.phase, self.generation = "dropped", None
        return {"status": self.phase}

    @contextmanager
    def process(self, mode="resume", fault=None, kill=False, delayed=False):
        run = self

        class Input:
            text = ""

            def write(self, text):
                self.text += text

            def flush(self):
                run.commands.append("blocked:" + self.text.strip())

        yield self.ask, SimpleNamespace(stdin=Input(), stdout=None, stderr=io.StringIO(self.gate + "\n"))
        if kill:
            self.phase = self.outcome
            self.generation = 1 if self.phase == "active" else None
        if not delayed:
            self.drain()

    @contextmanager
    def worker(self, mode):
        assert mode == "inspect-stale"
        value = dict(self.current, lifecycle=self.status(), view=self.view())
        yield SimpleNamespace(stdout=io.StringIO(json.dumps(value) + "\n"), wait=lambda timeout: 0)

    def drain(self):
        self.drains += 1

    def slot_status(self):
        return {"active": False, "confirmed": self.current["cut"]}


class FaultTests(unittest.TestCase):
    def test_interrupted_replacement_requires_indexed_generation(self):
        run = FakeRun(faults.REPLACE, "active")
        run.phase = "active"
        state = dict(run.status(), operation=2, parent={"generation": 1, "plan": "scan"})
        def check():
            return faults.check_status(state, faults.REPLACE, run.initial, run.current,
                                       self.assertEqual, self.assertTrue)
        with self.assertRaises(AssertionError):
            check()
        state["active"] = {"generation": 2, "plan": "indexed"}
        self.assertEqual(check(), "active")

    def test_missing_gate_is_not_counted_as_a_fault(self):
        run = FakeRun("before-build", "absent")
        run.gate = "HIT another-site"
        run.sql = object()
        base = SimpleNamespace(equal=lambda actual, expected: self.assertEqual(actual, expected),
                               line=lambda stream: stream.readline().rstrip("\n"))
        proof = SimpleNamespace(require=lambda condition, message: self.assertTrue(condition, message),
                                record=lambda *a, **k: None)
        with patch.object(faults, "snapshot", side_effect=lambda sql: run.counts()):
            with self.assertRaises(AssertionError):
                faults.exercise(run, base, proof, "before-build")

    def test_all_outcomes_recover_and_continue(self):
        def equal(actual, expected):
            self.assertEqual(actual, expected)

        def require(condition, message):
            self.assertTrue(condition, message)

        base = SimpleNamespace(equal=equal, line=lambda stream: stream.readline().rstrip("\n"))
        for site in sorted(faults.SITES):
            for outcome in sorted(faults.outcomes(site)):
                with self.subTest(site=site, outcome=outcome):
                    run = FakeRun(site, outcome)

                    def drain_process(target, **kwargs):
                        self.assertEqual(kwargs["expected_continuation"], "Low")
                        target.drain()
                        return {}, {"continuation": "Low"}

                    proof = SimpleNamespace(require=require, record=lambda *a, **k: None,
                                            verify_inspection=lambda value, expected, count: equal(value, expected),
                                            drain_process=drain_process)
                    with (patch.object(faults, "snapshot", side_effect=lambda sql: run.counts()),
                          patch.object(faults.time, "sleep"),
                          patch.object(faults.select, "select", return_value=([], [], []))):
                        run.sql = object()
                        faults.exercise(run, base, proof, site)
                    self.assertGreaterEqual(run.drains, 4)
                    self.assertTrue(run.matched)
                    if site in faults.REMOTE:
                        run.bucket.arm.assert_called_once_with("stall")
                        run.bucket.wait.assert_called_once_with()
                        run.bucket.release.assert_called_once_with("drop" if outcome == "pending" else "lose")
                    self.assertEqual(sum(c.startswith("blocked:") for c in run.commands), 1)

    def test_ms130_fault_driver_checks_typed_view_at_each_cut(self):
        import native_ms130_oracle
        run = FakeRun('catchup', 'pending')
        run.sql = object()
        base = SimpleNamespace(equal=lambda actual, expected: self.assertEqual(actual, expected),
                               line=lambda stream: stream.readline().rstrip('\n'))
        proof = SimpleNamespace(require=lambda condition, message: self.assertTrue(condition, message),
                                record=lambda *a, **k: None,
                                verify_inspection=lambda value, expected, count: self.assertEqual(value, expected),
                                drain_process=lambda target, **kwargs: ({}, {'continuation': 'Low'}))
        with (patch.object(faults, 'snapshot', side_effect=lambda sql: run.counts()),
              patch.object(faults.time, 'sleep'),
              patch.object(native_ms130_oracle, 'snapshot', return_value={'bag': 1}) as read_bag,
              patch.object(native_ms130_oracle, 'verify_view') as verify):
            faults.exercise(run, base, proof, 'catchup', ms130_query=6)
        self.assertEqual(verify.call_count, 4)
        self.assertEqual(read_bag.call_count, 4)
        self.assertTrue(all(call.kwargs['query'] == 6 and call.kwargs['bag'] == {'bag': 1}
                            for call in verify.call_args_list))

    def test_status_rejects_stale_identity_and_unreset_scratch(self):
        initial = FakeRun.point(10, 1)
        current = FakeRun.point(11, 2)
        run = FakeRun("catchup", "pending")
        run.initial, run.current, run.phase = initial, current, "pending"
        status = run.status()
        equal = lambda x, y: self.assertEqual(x, y)
        require = lambda condition, message: self.assertTrue(condition, message)
        faults.check_status(status, "catchup", initial, current, equal, require)
        for key, wrong in (("copied", 4), ("applied", 1), ("retained", 0), ("operation", 2),
                           ("at", faults.boundary(initial))):
            with self.subTest(key=key):
                with self.assertRaises(AssertionError):
                    faults.check_status(dict(status, **{key: wrong}), "catchup", initial, current, equal, require)


if __name__ == "__main__":
    unittest.main()
