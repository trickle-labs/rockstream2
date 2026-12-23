"""Offline durability and complete-boundary checks for the example client."""
import tempfile
import unittest

from native_ms140_app import Client


def frame(kind, ordinal, *, member=None, rows=None, last=False, snapshot=True,
          sequence=1, cut=10, xid=0, binding='deployment.slot/target', token='private'):
    return dict(kind=kind, ordinal=ordinal, member=member, rows=rows or [], last=last,
                snapshot=snapshot, sequence=sequence, cut=cut, xid=xid, binding=binding, token=token)


class DurableClientTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.client = Client(self.directory.name, 'deployment.slot/target', ('orders', 'balances'))

    def tearDown(self):
        self.client.close()
        self.directory.cleanup()

    def reopen(self):
        self.client.close()
        self.client = Client(self.directory.name, 'deployment.slot/target', ('orders', 'balances'))

    def unit(self, rows=None, **identity):
        return [frame('begin', 0, **identity),
                frame('rows', 1, member='orders', rows=rows or [[1, 7, '100', 1]], last=True, **identity),
                frame('rows', 2, member='balances', last=True, **identity),
                frame('end', 3, **identity)]

    def apply(self, frames):
        for item in frames:
            result = self.client.frame(item)
        return result

    def test_atomic_reopen_and_duplicate_before_ack(self):
        unit = self.unit()
        self.assertEqual(self.apply(unit), 'private')
        self.reopen()
        self.assertEqual(self.client.bag('orders'), {(1, 7, '100'): 1})
        self.assertEqual(self.client.bag('balances'), {})
        self.assertEqual(self.client.cursor, 'private')
        self.assertEqual(self.apply(unit), 'private')
        self.reopen()
        self.assertEqual(self.client.bag('orders'), {(1, 7, '100'): 1})
        delta = self.unit(rows=[[1, 7, '100', -1], [2, 7, '100', 1]],
                          snapshot=False, sequence=2, cut=11, xid=9, token='next')
        self.assertEqual(self.apply(delta), 'next')
        self.assertEqual(self.client.bag('orders'), {(2, 7, '100'): 1})

    def test_failure_during_apply_rolls_back_after_reopen(self):
        self.apply(self.unit())
        delta = self.unit(rows=[[1, 7, '100', -1], [2, 7, '100', -1]],
                          snapshot=False, sequence=2, cut=11, xid=9, token='next')
        with self.assertRaises(ValueError):
            self.apply(delta)
        self.reopen()
        self.assertEqual(self.client.cursor, 'private')
        self.assertEqual(self.client.bag('orders'), {(1, 7, '100'): 1})

    def test_incomplete_wrong_binding_and_missing_frames(self):
        self.client.frame(frame('begin', 0))
        self.client.frame(frame('rows', 1, member='orders', last=True))
        with self.assertRaises(ValueError):
            self.client.frame(frame('end', 2))
        with self.assertRaises(ValueError):
            self.client.frame(frame('rows', 3, member='balances', last=True))
        with self.assertRaises(ValueError):
            self.client.frame(frame('rows', 2, member='balances', last=True, binding='wrong'))
        self.assertIsNone(self.client.cursor)
        self.reopen()
        self.assertEqual(self.client.bag('orders'), {})
        with self.assertRaises(ValueError):
            Client(self.directory.name, 'other', ('orders', 'balances'))

    def test_member_order_replay_cursor_and_cut_growth(self):
        self.client.frame(frame('begin', 0))
        with self.assertRaises(ValueError):
            self.client.frame(frame('rows', 1, member='balances', last=True))
        self.reopen()
        self.apply(self.unit())
        replay = self.unit(token='different')
        with self.assertRaises(ValueError):
            self.apply(replay)
        self.reopen()
        self.assertEqual(self.client.cursor, 'private')
        with self.assertRaises(ValueError):
            self.client.frame(frame('begin', 0, snapshot=False, sequence=2, cut=10))

    def test_view_member(self):
        self.client.close()
        with tempfile.TemporaryDirectory() as directory:
            client = Client(directory, 'view-binding', ('view',))
            try:
                for value in (frame('begin', 0, binding='view-binding'),
                              frame('rows', 1, member='view', last=True, binding='view-binding'),
                              frame('end', 2, binding='view-binding')):
                    client.frame(value)
                self.assertEqual(client.cursor, 'private')
            finally:
                client.close()
        self.client = Client(self.directory.name, 'deployment.slot/target', ('orders', 'balances'))

    def test_conflicting_replay_and_bounds(self):
        self.apply(self.unit())
        with self.assertRaises(ValueError):
            self.apply(self.unit(rows=[[2, 7, '100', 1]]))
        self.reopen()
        self.client.frame(frame('begin', 0, snapshot=False, sequence=2, cut=11))
        with self.assertRaises(ValueError):
            self.client.frame(frame('rows', 1, member='orders', rows=[[1, 1]] * 9,
                                    snapshot=False, sequence=2, cut=11))
        self.assertEqual(self.client.bag('orders'), {(1, 7, '100'): 1})


if __name__ == '__main__':
    unittest.main()
