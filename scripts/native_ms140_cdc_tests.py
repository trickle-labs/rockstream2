"""Offline control-flow checks for MS-140 CDC exercises."""
import re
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
        proof = SimpleNamespace(require=self.assertTrue, record=lambda *a, **k: None,
                                verify_inspection=lambda value, expected, count: base.equal(value, expected),
                                drain_process=lambda *a, **k: None)
        with patch.object(cdc._driver, 'Subscription', Subscription):
            cdc.exercise(run, base, proof, 'additive')
        self.assertEqual(run.mapping, 2)
        self.assertEqual(sum(isinstance(x, tuple) for x in calls), 3)
        self.assertEqual(run.processes, [('init', 'manual', True), ('resume', 'manual', False)])


    def test_large_transaction_controls_are_one_over_and_bounded(self):
        dml, keys = cdc.update_32_transaction()
        updates = re.findall(r"UPDATE orders SET amount=(\d+) WHERE order_id=(\d+);", dml)
        self.assertEqual(len(updates), 32)
        self.assertEqual([int(amount) for amount, _ in updates], list(range(40, 72)))
        self.assertEqual({int(order) for _, order in updates}, {102, 103})
        self.assertEqual(keys, [('O', 102), ('O', 103)])

        accepted = {'codes': ['B', 'R', *(['U'] * 32), 'C'],
                    'lengths': [21, 91, *([36] * 32), 26]}
        metrics = cdc.validate_stream_case('accepted-32', accepted)
        self.assertEqual(metrics, {'changes': 32, 'bytes': 1290, 'max_frame_bytes': 91})

        mutations = {'codes': ['B', 'R', *(['I'] * 33), 'C'],
                     'lengths': [21, 91, *([36] * 33), 26]}
        self.assertEqual(cdc.validate_stream_case('mutations', mutations)['changes'], 33)
        with self.assertRaisesRegex(AssertionError, 'mutation control is not one over'):
            cdc.validate_stream_case('mutations', accepted)

        oversized = {'codes': ['B', 'R', 'I', 'C'], 'lengths': [21, 91, 17000, 26]}
        self.assertEqual(cdc.validate_stream_case('bytes', oversized)['max_frame_bytes'], 17000)
        with self.assertRaisesRegex(AssertionError, 'byte control'):
            cdc.validate_stream_case('bytes', mutations)
        with self.assertRaisesRegex(AssertionError, 'exceeds byte limit'):
            cdc.validate_stream_case('accepted-32',
                                     {'codes': ['B', *(['U'] * 32), 'C'], 'lengths': [21, 17000, *([36] * 31), 26]})

    def test_32_change_receipt_keeps_each_ordered_repeated_image(self):
        parent = {'lineage': {'images': [{'O': [102, 1, 900]}, {'O': [103, 2, 1100]}]}}
        changes, final = cdc.repeated_update_receipt(parent)
        self.assertEqual(len(changes), 32)
        self.assertEqual(changes[0], {'old': {'O': [102, 1, 900]},
                                      'new': {'O': [102, 1, 4000]}})
        self.assertEqual(changes[1], {'old': {'O': [103, 2, 1100]},
                                      'new': {'O': [103, 2, 4100]}})
        self.assertEqual(changes[2]['old'], changes[0]['new'])
        self.assertEqual(final[('O', 102)], {'O': [102, 1, 7000]})
        self.assertEqual(final[('O', 103)], {'O': [103, 2, 7100]})

    def test_socket_auth_uses_existing_fixture_control(self):
        run = CdcRun()
        events = []
        proof = SimpleNamespace(record=lambda *a, **k: events.append((a, k)))
        def authentication(_run):
            inspect = cdc.replacement.verify_inspection
            inspect({'cut': 1, 'sequence': 1, 'epoch': 7, 'view': {'error': 'absent'},
                     'lifecycle': {'status': 'absent'}}, {'cut': 1, 'sequence': 1}, 0)
        with patch.object(cdc.replacement, 'authentication', side_effect=authentication) as control:
            cdc.exercise_limits(run, base, proof, 'socket-auth')
        control.assert_called_once_with(run)
        self.assertEqual(events, [(('ms140_local_socket_auth',),
                                  {'trust': 'accepted', 'unsupported': 'scram-sha-256'})])

    def test_unknown_case_fails_before_open(self):
        with self.assertRaises(ValueError):
            cdc.exercise(None, None, None, 'missing-before-image')


if __name__ == '__main__':
    unittest.main()
