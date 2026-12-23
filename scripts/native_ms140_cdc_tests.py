"""Offline control-flow checks for MS-140 CDC exercises."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import native_ms140_cdc as cdc
from native_ms140_driver_tests import FakeRun
from native_lifecycle_fixture import base


class CdcRun(FakeRun):
    ms140_credentials = ['fixture']

    def __init__(self):
        self.mapping = 1
        super().__init__()
        self.durable_pin = None

    def state(self):
        state = super().state()
        state['lineage']['mapping'] = self.mapping
        return state

    def change(self, prior, dml, keys, freeze=False, mapping=1):
        assert prior == self.state()
        self.orders[102][1] = (300 if "repeat(" in dml else 400)
        self.cut += 1
        self.sequence += 1
        self.mapping = mapping
        return self.state()

    def ask(self, command=None):
        if command == 'grant 0 1 1':
            return {'status': 'granted', 'revision': 1}
        if command == 'protect 1':
            if self.durable_pin is None:
                self.durable_pin = {'status': 'protected', 'id': 1, 'cut': self.cut,
                            'rows': [[*row] for row, weight in sorted(cdc.sales(self.state()).items())
                                     for _ in range(weight)]}
            return self.durable_pin
        if command == 'release 1':
            return {'status': 'released', 'id': 1}
        return super().ask(command)


class Tests(unittest.TestCase):
    def test_additive_restart(self):
        run = CdcRun()
        calls = []
        class Subscription:
            def __init__(self, *args): pass
            def register(self, ask): calls.append('register')
            def unit(self, ask, state, snapshot=False): calls.append(('unit', state['cut'], snapshot))
            def ack(self, ask): calls.append('ack')
            def mutate(self, ask, operation): return {'status': 'cancelled'}
        proof = SimpleNamespace(record=lambda *a, **k: None,
                                verify_inspection=lambda value, expected, count: base.equal(value, expected),
                                drain_process=lambda *a, **k: None)
        with patch.object(cdc._driver, 'Subscription', Subscription):
            cdc.exercise(run, base, proof, 'additive')
        self.assertEqual(run.mapping, 2)
        self.assertEqual(sum(isinstance(x, tuple) for x in calls), 3)
        self.assertEqual(run.processes, [('init', 'manual', True), ('resume', 'manual', False)])

    def test_unknown_case_fails_before_open(self):
        with self.assertRaises(ValueError):
            cdc.exercise(None, None, None, 'missing-before-image')


if __name__ == '__main__':
    unittest.main()
