"""Independent literal expectations for #873's offline application boundary."""
import hashlib
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from native_condition_monitor import ConditionClient, MAX_COUNT, checked_increment, observe_unit

BINDING = 'v1.sales.' + 'a' * 64
NEW_BINDING = 'v1.sales.' + 'b' * 64
START = 'h' + 'c' * 64


def envelope(sequence, cut, pages, *, snapshot=False, binding=BINDING, canonical=True):
    # Model wire shape independently from the example/demo, no server HMAC keys.
    identity = dict(sequence=sequence, cut=cut, xid=0 if snapshot else 90 + sequence,
                    snapshot=snapshot, binding=binding)
    if canonical:
        ordered = sorted(row for page in pages for row in page)
        pages = [ordered[i:i+8] for i in range(0, len(ordered), 8)] or [[]]
    values = [('begin', None, [], False, 'A')]
    values.extend(('rows', 'sales', page, index == len(pages)-1, chr(ord('B')+index))
                  for index, page in enumerate(pages))
    values.append(('end', None, [], False, 'e'))
    return [dict(identity, kind=kind, ordinal=index, member=member, rows=rows, last=last,
                 token=stage + hashlib.sha256(f'{binding}/{sequence}/{index}'.encode()).hexdigest())
            for index, (kind, member, rows, last, stage) in enumerate(values)]


class ConditionTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.client = ConditionClient(self.directory.name, BINDING)
        self.start = START

    def tearDown(self):
        self.client.close()
        self.directory.cleanup()

    def reopen(self):
        self.client.close()
        self.client = ConditionClient(self.directory.name, BINDING)

    def observe(self, frames, start=None):
        stream = iter(frames)
        return observe_unit(self.client, lambda *args: next(stream), start or self.start)

    def commit(self, frames):
        result = self.observe(frames)
        self.assertIsNotNone(result.ack_token)
        self.start = result.ack_token
        return result.report

    def snapshot(self, rows=None):
        return self.commit(envelope(1, 10, [rows or []], snapshot=True))

    def assert_report(self, report, expected, sequence, cut, sales):
        condition, opened, resolved = expected
        self.assertEqual(report['condition'], condition)
        self.assertEqual((report['openings'], report['resolutions']), (opened, resolved))
        self.assertEqual(report['position'], {'sequence': sequence, 'cut': cut})
        self.assertEqual(report['sales'], sales)
        self.assertEqual(report['coverage'], 'COMPLETE_THROUGH_CUT')
        self.assertEqual(report['before_baseline'], 'UNKNOWN')

    def test_seed_and_four_cuts_endpoint_discriminator(self):
        history = [
            ([['North', 1, '1000', 1]], [['North', 1, '1000', 1]], ('CLEAR', 0, 0)),
            ([['North', 1, '1000', -1], ['West', 2, '3000', 1]],
             [['West', 2, '3000', 1]], ('OPEN', 1, 0)),
            ([['West', 2, '3000', -1], ['West', 2, '2850', 1]],
             [['West', 2, '2850', 1]], ('CLEAR', 1, 1)),
            ([['West', 2, '2850', -1], ['West', 1, '1850', 1]],
             [['West', 1, '1850', 1]], ('CLEAR', 1, 1)),
            ([['West', 1, '1850', -1], ['West', 2, '2350', 1]],
             [['West', 2, '2350', 1]], ('CLEAR', 1, 1)),
        ]
        reports = []
        for step, (delta, bag, expectation) in enumerate(history):
            # Nonuniform LSN distance: only the exact sequence counts steps.
            report = self.commit(envelope(step+1, 10+step*17, [delta], snapshot=step == 0))
            self.assert_report(report, expectation, step+1, 10+step*17, bag)
            reports.append(report)
        self.assertEqual([reports[i]['condition'] for i in (0, 2, 4)], ['CLEAR'] * 3)
        self.assertEqual((reports[-1]['openings'], reports[-1]['resolutions']), (1, 1))

    def test_open_snapshot_equality_absence_and_empty_successor(self):
        report = self.snapshot([['West', 1, '3000', 1]])
        self.assert_report(report, ('OPEN', 0, 0), 1, 10, [['West', 1, '3000', 1]])
        report = self.commit(envelope(2, 11, [[['West', 1, '3000', -1], ['West', 1, '2900', 1]]]))
        self.assert_report(report, ('CLEAR', 0, 1), 2, 11, [['West', 1, '2900', 1]])
        # A compensating source transaction can yield no signed result edits.
        report = self.commit(envelope(3, 13, [[]]))
        self.assert_report(report, ('CLEAR', 0, 1), 3, 13, [['West', 1, '2900', 1]])
        report = self.commit(envelope(4, 20, [[['West', 1, '2900', -1]]]))
        self.assert_report(report, ('CLEAR', 0, 1), 4, 20, [])

    def test_partial_multipage_reopen_ambiguous_ack_replay(self):
        self.snapshot()
        original_start = self.start
        rows = [['West', 2, '3000', 1]] + [[f'R{i}', 1, '100', 1] for i in range(8)]
        frames = envelope(2, 11, [rows[:8], rows[8:]])
        pending = iter(frames[:2])
        def interrupted(*args):
            try:
                return next(pending)
            except StopIteration:
                raise ConnectionError('offline control') from None
        result = observe_unit(self.client, interrupted, self.start)
        self.assertEqual(result.report['coverage'], 'UNKNOWN')
        self.assertNotIn('sales', result.report)
        self.assertIsNone(result.ack_token)
        self.assertEqual(self.client.position, (1, 10))
        self.assertEqual(self.client.bag('sales'), {})
        self.reopen()
        committed = self.commit(frames)
        self.assertEqual((committed['openings'], committed['resolutions']), (1, 0))
        # Local application selected the boundary, but receipt response was lost.
        self.reopen()
        replay = self.observe(frames, original_start)
        self.assertEqual(replay.report, committed)
        self.assertEqual(replay.ack_token, self.start)
        self.reopen()
        current = observe_unit(self.client, lambda *args: {'status': 'current'}, self.start)
        self.assertEqual(current.report['freshness'], 'CURRENT_AT_PULL')
        self.assertEqual(current.report['openings'], 1)
        self.assertIsNone(current.ack_token)

    def test_terminal_gap_reacquisition_matching_endpoints(self):
        self.snapshot([['West', 2, '2850', 1]])
        result = observe_unit(self.client, lambda *args: {'error': 'RS_CURSOR_EXPIRED'}, self.start)
        self.assertEqual(result.report['coverage'], 'UNKNOWN')
        self.assertNotIn('condition', result.report)
        self.assertNotIn('openings', result.report)
        self.reopen()
        self.assertIsNone(self.observe(envelope(2, 12, [[]])).ack_token)
        with tempfile.TemporaryDirectory() as new_directory:
            replacement = ConditionClient(new_directory, NEW_BINDING)
            try:
                frames = iter(envelope(4, 50, [[['West', 2, '2850', 1]]],
                                       snapshot=True, binding=NEW_BINDING))
                baseline = observe_unit(replacement, lambda *args: next(frames), START)
                self.assert_report(baseline.report, ('CLEAR', 0, 0), 4, 50, [['West', 2, '2850', 1]])
                self.assertEqual(baseline.report['before_baseline'], 'UNKNOWN')
                frames = iter(envelope(5, 51, [[['West', 2, '2850', -1], ['West', 2, '3000', 1]]],
                                       binding=NEW_BINDING))
                result = observe_unit(replacement, lambda *args: next(frames), baseline.ack_token)
                self.assert_report(result.report, ('OPEN', 1, 0), 5, 51, [['West', 2, '3000', 1]])
            finally:
                replacement.close()

    def test_snapshot_baseline_required_after_local_loss(self):
        self.snapshot()
        with tempfile.TemporaryDirectory() as lost:
            empty = ConditionClient(lost, BINDING)
            try:
                response = observe_unit(empty, lambda *args: {'status': 'current'}, self.start)
                self.assertEqual(response.report['coverage'], 'UNKNOWN')
                self.assertNotIn('sales', response.report)
                self.assertIsNone(response.ack_token)
            finally:
                empty.close()
        # Even if an older app image has bag/cursor, a missing condition record
        # cannot be silently reconstructed from the current result.
        self.client.db.execute('DELETE FROM condition')
        self.client.db.commit()
        self.client.close()
        with self.assertRaisesRegex(ValueError, 'condition image missing'):
            ConditionClient(self.directory.name, BINDING)
        # tearDown can use a closed sqlite connection safely.

    def test_missing_sequence_wrong_binding_malformed_and_conflicting_replay(self):
        cases = [
            lambda: envelope(3, 13, [[]]),
            lambda: envelope(2, 11, [[]], binding=NEW_BINDING),
            lambda: envelope(2, 11, [[['West', 1, '02901', 1]]]),
            lambda: envelope(2, 11, [[['West', 1, '3000', 2]]]),
            lambda: envelope(2, 11, [[['West', 1, '3000', 1], ['West', 2, '3000', 1]]]),
            lambda: envelope(2, 11, [[['West', 1, str(2**127), 1]]]),
            lambda: envelope(1, 10, [[['West', 1, '3000', 1]]], snapshot=True),
            lambda: [envelope(2, 11, [[]])[0], envelope(2, 11, [[]])[-1]],
        ]
        for create in cases:
            with self.subTest(case=create):
                with tempfile.TemporaryDirectory() as directory:
                    client = ConditionClient(directory, BINDING)
                    try:
                        initial = iter(envelope(1, 10, [[]], snapshot=True))
                        baseline = observe_unit(client, lambda *args: next(initial), START)
                        bad = iter(create())
                        result = observe_unit(client, lambda *args: next(bad), baseline.ack_token)
                        self.assertIsNone(result.ack_token)
                        self.assertEqual(result.report['coverage'], 'UNKNOWN')
                        self.assertEqual(client.position, (1, 10))
                        self.assertEqual(client.bag('sales'), {})
                    finally:
                        client.close()

    def test_impossible_wire_shapes_are_not_acknowledged(self):
        invalid_snapshots = (
            envelope(1, 0, [[]], snapshot=True),
            envelope(1, 10, [[['West', 1, '3000', 1], ['West', 1, '3000', -1]]],
                     snapshot=True, canonical=False),
        )
        for frames in invalid_snapshots:
            with self.subTest(frames=frames), tempfile.TemporaryDirectory() as directory:
                client = ConditionClient(directory, BINDING)
                try:
                    stream = iter(frames)
                    result = observe_unit(client, lambda *args: next(stream), START)
                    self.assertEqual(result.report['coverage'], 'UNKNOWN')
                    self.assertIsNone(result.ack_token)
                    self.assertIsNone(client.position)
                finally:
                    client.close()
        invalid_successors = (
            envelope(2, 11, [[['West', 1, '3000', 1], ['West', 1, '3000', -1]]],
                     canonical=False),
            envelope(2, 11, [[['West', 1, '3000', 1], ['North', 1, '1000', 1]]],
                     canonical=False),
            envelope(2, 11, [[['North', 1, '1000', 1]], [['West', 1, '3000', 1]]],
                     canonical=False),
        )
        for frames in invalid_successors:
            with self.subTest(frames=frames), tempfile.TemporaryDirectory() as directory:
                client = ConditionClient(directory, BINDING)
                try:
                    seed = iter(envelope(1, 10, [[]], snapshot=True))
                    baseline = observe_unit(client, lambda *args: next(seed), START)
                    stream = iter(frames)
                    result = observe_unit(client, lambda *args: next(stream), baseline.ack_token)
                    self.assertEqual(result.report['coverage'], 'UNKNOWN')
                    self.assertIsNone(result.ack_token)
                    self.assertEqual(client.position, (1, 10))
                    self.assertEqual(client.bag('sales'), {})
                finally:
                    client.close()

    def test_episode_timeout_and_truncated_transport(self):
        self.snapshot()
        frames = iter(envelope(2, 11, [[['West', 1, '3000', 1]]])[:1])
        result = observe_unit(self.client, lambda *args: next(frames), self.start)
        self.assertEqual(result.report['coverage'], 'UNKNOWN')
        self.assertIsNone(result.ack_token)
        self.assertEqual(self.client.position, (1, 10))
        frames = iter(envelope(2, 11, [[['West', 1, '3000', 1]]]))
        def late_pull(token, remaining, max_bytes):
            self.assertEqual(token, self.start)
            self.assertGreater(remaining, 0)
            self.assertLessEqual(remaining, 20)
            self.assertEqual(max_bytes, 8192)
            return next(frames)
        with patch('native_condition_monitor.time.monotonic', side_effect=[0, 0, 20]):
            result = observe_unit(self.client, late_pull, self.start)
        self.assertEqual(result.report['coverage'], 'UNKNOWN')
        self.assertIsNone(result.ack_token)
        self.assertEqual(self.client.position, (1, 10))
        report = self.commit(envelope(2, 11, [[['West', 1, '3000', 1]]]))
        self.assert_report(report, ('OPEN', 1, 0), 2, 11, [['West', 1, '3000', 1]])

    def test_checked_counter_bounds_and_atomic_write_failure(self):
        self.assertEqual(checked_increment(MAX_COUNT-1, 1), MAX_COUNT)
        self.assertEqual(checked_increment(MAX_COUNT, 0), MAX_COUNT)
        with self.assertRaisesRegex(ValueError, 'overflow'):
            checked_increment(MAX_COUNT, 1)
        self.snapshot()
        # Independent SQLite failure between bag update and cursor commit.
        self.client.db.execute(
            "CREATE TRIGGER refuse_cursor BEFORE UPDATE ON metadata "
            "BEGIN SELECT RAISE(ABORT, 'injected cursor failure'); END"
        )
        self.client.db.commit()
        unit = envelope(2, 11, [[['West', 1, '3000', 1]]])
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'injected cursor failure'):
            self.observe(unit)
        self.reopen()
        self.assertEqual(self.client.position, (1, 10))
        self.assertEqual(self.client.bag('sales'), {})
        self.assertEqual(self.client.db.execute('SELECT openings, resolutions FROM condition').fetchone(), (0, 0))
        self.client.db.execute('DROP TRIGGER refuse_cursor')
        self.client.db.commit()
        report = self.commit(unit)
        self.assert_report(report, ('OPEN', 1, 0), 2, 11, [['West', 1, '3000', 1]])

    def test_denied_revocation_and_end_never_display_last_bag(self):
        for response in ({'error': 'denied'}, {'error': 'invalid identity'}, {'status': 'end'}):
            with self.subTest(response=response), tempfile.TemporaryDirectory() as directory:
                client = ConditionClient(directory, BINDING)
                try:
                    frames = iter(envelope(1, 10, [[['West', 1, '3000', 1]]], snapshot=True))
                    first = observe_unit(client, lambda *args: next(frames), START)
                    result = observe_unit(client, lambda *args: response, first.ack_token)
                    self.assertEqual(result.report['coverage'], 'UNKNOWN')
                    self.assertNotIn('sales', result.report)
                    self.assertIsNone(result.ack_token)
                finally:
                    client.close()


if __name__ == '__main__':
    unittest.main()
