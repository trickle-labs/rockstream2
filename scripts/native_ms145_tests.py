"""Offline unit tests and mandatory negative controls for MS-145 driver and fixture."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

import native_lifecycle_fixture as lfixture
from native_ms130_oracle import raw_bag
from native_ms140_app import Client as AppClient
import native_ms145_diagnostic as diag


def make_frame(kind, ordinal, *, member=None, rows=None, last=False, snapshot=True,
               sequence=1, cut=10, xid=0, binding='v1.sales.binding', token=None):
    stage = 'A' if kind == 'begin' else 'e' if kind == 'end' else chr(ord('A') + ordinal)
    token = token if token is not None else stage + '0' * 64
    return dict(
        kind=kind,
        ordinal=ordinal,
        member=member,
        rows=rows or [],
        last=last,
        snapshot=snapshot,
        sequence=sequence,
        cut=cut,
        xid=xid,
        binding=binding,
        token=token,
    )


def apply_frames(client, frames):
    result = None
    for item in frames:
        result = client.frame(item)
    return result


class MS145HelperAndControlTests(unittest.TestCase):
    def test_seed_large_sql_exact_26_customers_and_32_byte_regions(self):
        sql = diag.seed_large_sql()
        matches = re.findall(r"\((\d+), '([^']+)'\)", sql)
        self.assertEqual(len(matches), 26)
        ids = [int(cid) for cid, _ in matches]
        self.assertEqual(ids, list(range(9, 35)))
        for cid, region in matches:
            self.assertEqual(len(region.encode('utf-8')), 32)
            self.assertEqual(region, f'West-CH-Region-Unmatched-{int(cid):07d}')

    def test_schedule_and_window_offsets_match_frozen_spec(self):
        self.assertEqual(
            diag.SCHEDULE,
            (('small', 0), ('large', 0), ('large', 1), ('small', 1), ('small', 2), ('large', 2)),
        )
        self.assertEqual(diag.WINDOW_OFFSETS, {1: (0, 1, 2, 3), 2: (13, 14, 15, 16), 3: (26, 27, 33, 34)})
        self.assertEqual(diag.POST_DRAIN_WAL_IDS, 10)

    # Control 7: Preflight / bounds refusal control.
    def test_preflight_passes_for_ms145_and_refuses_bounds_violations(self):
        result = diag.ms145_preflight()
        self.assertEqual(result['small_rows'], 5)
        self.assertEqual(result['large_seed_rows'], 31)
        self.assertEqual(result['large_peak_rows'], 32)
        self.assertEqual(result['post_drain_wal_ids'], 10)
        self.assertEqual(result['low_709_spare_wal_ids'], 11)

        # 32 initial rows leaves no room for D1 (+1 -> 33rd row > 32).
        with self.assertRaisesRegex(ValueError, '32-row cap'):
            diag.preflight_check(5, 32, 1, 10)
        # > 21 Low/709 WAL IDs fails preflight.
        with self.assertRaisesRegex(ValueError, 'Low/709'):
            diag.preflight_check(5, 31, 1, 22)
        # > 32 small rows fails preflight.
        with self.assertRaisesRegex(ValueError, 'small_rows'):
            diag.preflight_check(33, 31, 1, 10)
        # 0 WAL IDs or non-int rejected.
        with self.assertRaises(ValueError):
            diag.preflight_check(5, 31, 1, 0)
        with self.assertRaises(ValueError):
            diag.preflight_check(True, 31, 1, 10)

    # Control 6: Schedule overrun / non-monotonic target control.
    def test_schedule_point_validation_enforces_100ms_and_monotonicity(self):
        origin = 1_000_000_000_000
        # Exact target and exact 100 ms boundary pass.
        self.assertEqual(diag.validate_schedule_point(origin, 0, origin), 0)
        self.assertEqual(
            diag.validate_schedule_point(origin, 1, origin + 1_100_000_000, previous_target_offset_s=0),
            100_000_000,
        )
        # +101 ms lateness fails closed.
        with self.assertRaisesRegex(RuntimeError, 'schedule lateness exceeded'):
            diag.validate_schedule_point(origin, 1, origin + 1_101_000_000, previous_target_offset_s=0)
        # Non-monotonic target offset fails closed.
        with self.assertRaisesRegex(RuntimeError, 'schedule lateness exceeded'):
            diag.validate_schedule_point(origin, 1, origin + 1_000_000_000, previous_target_offset_s=1)
        with self.assertRaisesRegex(RuntimeError, 'schedule lateness exceeded'):
            diag.validate_schedule_point(origin, 1, origin + 1_000_000_000, previous_target_offset_s=2)
        # Early offer (or shifted origin_ns moving backwards) fails closed.
        with self.assertRaisesRegex(RuntimeError, 'schedule lateness exceeded'):
            diag.validate_schedule_point(origin, 2, origin + 1_999_999_999, previous_target_offset_s=1)

    # Control 1 & 2: Omitted change & missing hidden state controls.
    def test_distinguishing_cut_detects_omitted_change_and_missing_hidden_state(self):
        initial_q4 = {('North',): 1, ('South',): 1}
        initial_sales = {('North', 2, '3000'): 1, ('South', 1, '700'): 1}
        large_d1_q4 = {**initial_q4, (diag.DISTINGUISHING_REGION,): 1}
        large_d1_sales = {**initial_sales, diag.DISTINGUISHING_SALES_ROW: 1}

        # Positive cases pass.
        diag.verify_distinguishing_cut('large', large_d1_q4, large_d1_sales, initial_q4, initial_sales, 32, 'D1')
        diag.verify_distinguishing_cut('small', initial_q4, initial_sales, initial_q4, initial_sales, 6, 'D1')
        diag.verify_distinguishing_cut('large', initial_q4, initial_sales, initial_q4, initial_sales, 31, 'D2')
        diag.verify_distinguishing_cut('small', initial_q4, initial_sales, initial_q4, initial_sales, 5, 'D2')

        # Control 2: Missing hidden state (omitted customer 9) fails Large D1.
        with self.assertRaisesRegex(AssertionError, 'distinguishing'):
            diag.verify_distinguishing_cut('large', initial_q4, initial_sales, initial_q4, initial_sales, 32, 'D1')

        # Control 1: Omitted row mutation on D1 (sales missing North) fails.
        dropped_sales = {('South', 1, '700'): 1, diag.DISTINGUISHING_SALES_ROW: 1}
        with self.assertRaisesRegex(AssertionError, 'unexpected bag delta'):
            diag.verify_distinguishing_cut('large', large_d1_q4, dropped_sales, initial_q4, initial_sales, 32, 'D1')

        # Control 1: Omitted row mutation on raw_bag for Q4 EXISTS fails equality.
        customers = [[1, 'South'], [2, 'South']]
        orders_a = [[101, 1, 1000], [102, 1, 2500], [104, 2, 400]]
        orders_missing_104 = [[101, 1, 1000], [102, 1, 2500]]
        self.assertEqual(raw_bag(4, customers, orders_a), {('South',): 2})
        self.assertNotEqual(raw_bag(4, customers, orders_missing_104), {('South',): 2})

    # Control 3: Skipped envelope / mixed cut control on real SQLite Client.
    def test_sqlite_client_rejects_skipped_envelope_and_mixed_cut(self):
        with tempfile.TemporaryDirectory() as tmp:
            client_dir = Path(tmp) / 'client'
            client_dir.mkdir(mode=0o700)
            os.chmod(client_dir, 0o700)
            client = AppClient(str(client_dir), 'v1.sales.binding', ('sales',))
            try:
                snap = [
                    make_frame('begin', 0, snapshot=True, sequence=1, cut=10),
                    make_frame('rows', 1, member='sales', rows=[['North', 2, '3000', 1], ['South', 1, '700', 1]],
                               last=True, snapshot=True, sequence=1, cut=10),
                    make_frame('end', 2, snapshot=True, sequence=1, cut=10),
                ]
                end_token = apply_frames(client, snap)
                self.assertEqual(client.cursor, end_token)

                # Skipped sequence (1 -> 3) raises ValueError('invalid position').
                with self.assertRaisesRegex(ValueError, 'invalid position'):
                    client.frame(make_frame('begin', 0, snapshot=False, sequence=3, cut=20))

                # Wrong / non-advancing cut (cut 10 -> 10) raises ValueError('invalid position').
                with self.assertRaisesRegex(ValueError, 'invalid position'):
                    client.frame(make_frame('begin', 0, snapshot=False, sequence=2, cut=10))

                # Mixed cut inside an envelope raises ValueError('missing or reordered frame').
                client.frame(make_frame('begin', 0, snapshot=False, sequence=2, cut=20))
                with self.assertRaisesRegex(ValueError, 'missing or reordered frame'):
                    client.frame(make_frame('rows', 1, member='sales', rows=[], last=True,
                                            snapshot=False, sequence=2, cut=21))
            finally:
                client.close()

    # Control 4: False / partial acknowledgement control (premature end AND truncated prefix).
    def test_sqlite_client_false_and_partial_acknowledgement_controls(self):
        with tempfile.TemporaryDirectory() as tmp:
            client_dir = Path(tmp) / 'client'
            client_dir.mkdir(mode=0o700)
            os.chmod(client_dir, 0o700)
            client = AppClient(str(client_dir), 'v1.sales.binding', ('sales',))
            try:
                snap = [
                    make_frame('begin', 0, snapshot=True, sequence=1, cut=10),
                    make_frame('rows', 1, member='sales', rows=[['North', 2, '3000', 1]],
                               last=True, snapshot=True, sequence=1, cut=10),
                    make_frame('end', 2, snapshot=True, sequence=1, cut=10),
                ]
                snap_token = apply_frames(client, snap)

                # (a) Premature end (before rows frame finishes sales member) raises incomplete envelope.
                client.frame(make_frame('begin', 0, snapshot=False, sequence=2, cut=20))
                with self.assertRaisesRegex(ValueError, 'incomplete envelope'):
                    client.frame(make_frame('end', 1, snapshot=False, sequence=2, cut=20))
                client.pending = None

                # (b) Truncated prefix without end leaves SQLite bag & cursor unchanged on reopen,
                #     and an intermediate frame token cannot be accepted as an end token.
                client.frame(make_frame('begin', 0, snapshot=False, sequence=2, cut=20))
                rows_frame = make_frame(
                    'rows', 1, member='sales',
                    rows=[['North', 2, '3000', -1], ['South', 3, '3900', 1]],
                    last=True, snapshot=False, sequence=2, cut=20,
                )
                self.assertIsNone(client.frame(rows_frame))
                # Attempting to use intermediate token ('B...') on end fails closed.
                with self.assertRaisesRegex(ValueError, 'invalid frame token'):
                    client.frame(make_frame('end', 2, snapshot=False, sequence=2, cut=20,
                                            token=rows_frame['token']))
            finally:
                client.close()

            # Reopen SQLite after truncated prefix: bag and cursor must remain at snapshot cut 10.
            reopened = AppClient(str(client_dir), 'v1.sales.binding', ('sales',))
            try:
                self.assertEqual(reopened.cursor, snap_token)
                self.assertEqual(reopened.bag('sales'), {('North', 2, '3000'): 1})
            finally:
                reopened.close()

    def test_app_subscription_wrapper_commits_sqlite_and_tracks_sales(self):
        with tempfile.TemporaryDirectory() as tmp:
            client_dir = Path(tmp) / 'client'
            client_dir.mkdir(mode=0o700)
            os.chmod(client_dir, 0o700)
            events = []
            sub = diag.AppSubscription(0, 'cred0', client_dir, lambda ev, **kw: events.append((ev, kw)))
            state_s = {
                'sequence': 1, 'cut': 10,
                'lineage': {
                    'receipt': [10, 0, []],
                    'images': [
                        {'C': [1, 'North']}, {'C': [2, 'South']},
                        {'O': [101, 1, 1000]}, {'O': [102, 1, 2000]}, {'O': [103, 2, 700]},
                    ],
                },
                'sales': {'rows': [['North', 2, '3000'], ['South', 1, '700']]},
            }
            state_d1_small = {
                'sequence': 2, 'cut': 20,
                'lineage': {
                    'receipt': [20, 7, []],
                    'images': state_s['lineage']['images'] + [{'O': [105, 9, 100]}],
                },
                'sales': {'rows': [['North', 2, '3000'], ['South', 1, '700']]},
            }
            responses = {
                'app 0 cred0 0 1 register': {
                    'status': 'registered', 'generation': 1,
                    'token': 'h' + '0' * 64, 'binding': 'v1.sales.binding',
                },
                'app 0 cred0 1 0 pull ' + 'h' + '0' * 64: make_frame('begin', 0, snapshot=True, sequence=1, cut=10, xid=0),
                'app 0 cred0 1 0 pull ' + 'A' + '0' * 64: make_frame(
                    'rows', 1, member='sales',
                    rows=[['North', 2, '3000', 1], ['South', 1, '700', 1]],
                    last=True, snapshot=True, sequence=1, cut=10, xid=0,
                ),
                'app 0 cred0 1 0 pull ' + 'B' + '0' * 64: make_frame(
                    'end', 2, snapshot=True, sequence=1, cut=10, xid=0, token='e' + '1' * 64,
                ),
                'app 0 cred0 1 2 ack ' + 'e' + '1' * 64: {'status': 'acked'},
                'app 0 cred0 1 0 pull ' + 'e' + '1' * 64: make_frame(
                    'begin', 0, snapshot=False, sequence=2, cut=20, xid=7, token='A' + '2' * 64,
                ),
                'app 0 cred0 1 0 pull ' + 'A' + '2' * 64: make_frame(
                    'rows', 1, member='sales', rows=[], last=True,
                    snapshot=False, sequence=2, cut=20, xid=7, token='B' + '2' * 64,
                ),
                'app 0 cred0 1 0 pull ' + 'B' + '2' * 64: make_frame(
                    'end', 2, snapshot=False, sequence=2, cut=20, xid=7, token='e' + '2' * 64,
                ),
                'app 0 cred0 1 3 ack ' + 'e' + '2' * 64: {'status': 'acked'},
                'app 0 cred0 1 4 renew': {'status': 'renewed'},
                'app 0 cred0 1 5 cancel': {'status': 'cancelled'},
            }
            try:
                sub.register(responses.__getitem__)
                sub.unit(responses.__getitem__, state_s, snapshot=True)
                sub.ack(responses.__getitem__)
                sub.unit(responses.__getitem__, state_d1_small, snapshot=False)
                sub.ack(responses.__getitem__)
                sub.renew(responses.__getitem__)
                sub.cancel(responses.__getitem__)
                self.assertEqual(sub.client.bag('sales'), {('North', 2, '3000'): 1, ('South', 1, '700'): 1})
                self.assertEqual(sub.client.cursor, 'e' + '2' * 64)
            finally:
                sub.close()

    def test_postgres_comparator_script_and_parser(self):
        script = diag.build_postgres_comparator_script('large')
        self.assertIn('CREATE INDEX IF NOT EXISTS orders_customer_id_idx ON orders(customer_id);', script)
        self.assertIn('ANALYZE customers, orders;', script)
        self.assertIn('BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;', script)
        self.assertEqual(script.count('clock_timestamp()'), 48)  # 4 per cut * 12 cuts

        # Build synthetic 12-cut stdout for large and small.
        def build_stdout(arm, omit_large_d1=False):
            out = []
            for w in (1, 2, 3):
                for i, (label, _, _, _) in enumerate(diag.WINDOW_TRANSACTIONS[w]):
                    is_dist = label in ('D1', 'D2')
                    q4_rows = ['North', 'South']
                    sales_rows = [['North', 2, '3000'], ['South', 1, '700']]
                    if label == 'A':
                        q4_rows = ['South', 'South']
                        sales_rows = [['South', 3, '3900']]
                    elif label == 'D1' and arm == 'large' and not omit_large_d1:
                        q4_rows.append(diag.DISTINGUISHING_REGION)
                        sales_rows.append(list(diag.DISTINGUISHING_SALES_ROW))
                    out.append(json.dumps({
                        'window': w, 'index': i, 'label': label, 'distinguishing': is_dist,
                        'tx_us': 1200 + i * 50, 'recompute_us': 450 + i * 20,
                        'sales_rows': sales_rows, 'q4_rows': q4_rows,
                    }))
            return '\n'.join(out) + '\n'

        parsed_large = diag.parse_postgres_comparator_output(build_stdout('large'), 'large')
        self.assertTrue(parsed_large['warm_cache_bias'])
        self.assertEqual(parsed_large['guarantees'], 'query_only_no_pi01_durability_or_delivery')
        self.assertEqual(parsed_large['matched_10']['tx_ms']['count'], 10)
        self.assertEqual(parsed_large['distinguishing_2']['recompute_ms']['count'], 2)

        parsed_small = diag.parse_postgres_comparator_output(build_stdout('small'), 'small')
        self.assertEqual(len(parsed_small['cuts']), 12)

        # Negative control: missing customer 9 on Large D1 fails parser.
        with self.assertRaisesRegex(ValueError, 'distinguishing'):
            diag.parse_postgres_comparator_output(build_stdout('large', omit_large_d1=True), 'large')

    def test_validate_output_path_refuses_in_checkout_target(self):
        with self.assertRaisesRegex(ValueError, 'outside the repository checkout'):
            diag.validate_output_path(diag.ROOT / 'private-trace.jsonl')

    def test_fixture_expected_daemon_override_records_verified_daemon_id(self):
        custom = '11111111-2222-3333-4444-555555555555 Docker Desktop 30.0.0'
        with patch.object(lfixture, 'docker', return_value=custom):
            lfixture.check_daemon(expected_daemon=custom)
        with patch.object(lfixture, 'docker', return_value='wrong Docker Desktop 30.0.0'):
            with self.assertRaisesRegex(RuntimeError, 'unexpected Docker daemon'):
                lfixture.check_daemon(expected_daemon=custom)

        @contextmanager
        def unlocked(*_args, **_kwargs):
            yield

        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / 'binary'
            binary.write_bytes(b'fixture')
            digest = hashlib.sha256(b'fixture').hexdigest()
            with (patch.object(lfixture, 'lock_fixture', unlocked),
                  patch.object(lfixture, 'local_endpoint', unlocked),
                  patch.object(lfixture.replacement, 'source_pin', return_value=('a' * 40, 'b' * 64)),
                  patch.object(lfixture, 'ids', return_value=[]),
                  patch.object(lfixture, 'docker', side_effect=['image', RuntimeError('timeout')]),
                  patch.object(lfixture, 'cleanup'),
                  patch.object(lfixture.replacement, 'record') as record):
                with self.assertRaisesRegex(RuntimeError, 'timeout'):
                    with lfixture.fixture('a' * 40, 'b' * 64, binary, digest, 0, 'case',
                                          expected_daemon=custom):
                        self.fail('ambiguous launch should fail')
                events = [(call.args[0], call.kwargs) for call in record.call_args_list]
                start = next(fields for ev, fields in events if ev == 'fixture_start')
                pending = next(fields for ev, fields in events if ev == 'reconciliation_required')
                self.assertEqual(start['daemon_id'], '11111111-2222-3333-4444-555555555555')
                self.assertEqual(pending['daemon_id'], '11111111-2222-3333-4444-555555555555')


if __name__ == '__main__':
    unittest.main()
