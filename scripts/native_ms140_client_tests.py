"""Offline checks for atomic application and ordering of delivery frames."""
import unittest

from native_ms140_client import Client


def frame(kind, ordinal, rows=(), *, cut=10, sequence=1, xid=0, snapshot=True):
    return dict(kind=kind, ordinal=ordinal, rows=list(rows), cut=cut, sequence=sequence,
                xid=xid, snapshot=snapshot, token='private', binding='binding',
                member='sales' if kind == 'rows' else None, last=kind == 'rows')


class ClientTests(unittest.TestCase):
    def test_incomplete_replay_and_oracle(self):
        client = Client('binding')
        boundary = (1, 10, 0)
        client.frame(frame('begin', 0), boundary, True)
        client.frame(frame('rows', 1, [['North', 1, '1000', 1]]), boundary, True)
        with self.assertRaises(AssertionError):
            client.commit('private', {('North', 1, '1000'): 1})
        client.discard()
        client.frame(frame('begin', 0), boundary, True)
        client.frame(frame('rows', 1, [['North', 1, '1000', 1]]), boundary, True)
        token = client.frame(frame('end', 2), boundary, True)
        with self.assertRaises(AssertionError):
            client.commit(token, {})
        self.assertIsNone(client.cursor)
        client.commit(token, {('North', 1, '1000'): 1})
        self.assertEqual(client.boundary, boundary)

    def test_reorder_mixed_identity_and_missing_retraction(self):
        for bad in (frame('end', 2), frame('rows', 1, [['North', 1, '1000', 1]], cut=11)):
            client = Client('binding')
            client.frame(frame('begin', 0), (1, 10, 0), True)
            with self.assertRaises(AssertionError):
                client.frame(bad, (1, 10, 0), True)
        client = Client('binding')
        client.bag = {('North', 1, '1000'): 1}
        boundary = (2, 11, 7)
        for value in (frame('begin', 0, cut=11, sequence=2, xid=7, snapshot=False),
                      frame('rows', 1, [['South', 1, '1000', 1]], cut=11, sequence=2, xid=7, snapshot=False)):
            client.frame(value, boundary, False)
        token = client.frame(frame('end', 2, cut=11, sequence=2, xid=7, snapshot=False), boundary, False)
        with self.assertRaises(AssertionError):
            client.commit(token, {('South', 1, '1000'): 1})
        self.assertIsNone(client.cursor)

    def test_duplicate_envelope_does_not_apply_twice(self):
        client = Client('binding')
        client.bag = {('North', 1, '1000'): 1}
        boundary = (2, 11, 7)
        values = [frame('begin', 0, cut=11, sequence=2, xid=7, snapshot=False),
                  frame('rows', 1, [['North', 1, '1000', -1], ['South', 1, '1000', 1]],
                        cut=11, sequence=2, xid=7, snapshot=False),
                  frame('end', 2, cut=11, sequence=2, xid=7, snapshot=False)]
        for _ in range(2):
            for value in values:
                token = client.frame(value, boundary, False)
            client.commit(token, {('South', 1, '1000'): 1})
        self.assertEqual(client.bag, {('South', 1, '1000'): 1})

    def test_wrong_snapshot_and_skipped_successor_are_rejected(self):
        client = Client('binding')
        with self.assertRaises(AssertionError):
            client.frame(frame('begin', 0, cut=11), (1, 10, 0), True)
        client.boundary = (1, 10, 0)
        with self.assertRaises(AssertionError):
            client.frame(frame('begin', 0, cut=12, sequence=3, xid=8, snapshot=False),
                         (3, 12, 8), False)

    def test_binding_and_member_are_checked(self):
        for change in ({'binding': 'wrong'}, {'member': 'other'}, {'last': False}):
            client = Client('binding')
            client.frame(frame('begin', 0), (1, 10, 0), True)
            value = frame('rows', 1)
            value.update(change)
            with self.assertRaises(AssertionError):
                client.frame(value, (1, 10, 0), True)

    def test_unchanged_envelope_requires_empty_member_frame(self):
        client = Client('binding')
        boundary = (1, 10, 0)
        client.frame(frame('begin', 0), boundary, True)
        with self.assertRaises(AssertionError):
            client.frame(frame('end', 1), boundary, True)
        client.discard()
        client.frame(frame('begin', 0), boundary, True)
        client.frame(frame('rows', 1), boundary, True)
        token = client.frame(frame('end', 2), boundary, True)
        client.commit(token, {})


if __name__ == '__main__':
    unittest.main()
