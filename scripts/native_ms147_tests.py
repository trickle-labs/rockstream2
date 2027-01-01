"""Offline unit and negative-control tests for MS-147 live diagnostic harness."""
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.dont_write_bytecode = True

SCRIPTS = Path(__file__).resolve().parent
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import native_ms140_costs as costs
import native_ms147_diagnostic as ms147
import native_lifecycle_fixture as lf


class Ms147HarnessTests(unittest.TestCase):
    def test_preflight_schedule_bounds_and_stage3_refusal(self):
        pf = ms147.ms147_preflight()
        self.assertEqual(pf['format'], 'ms147-v1')
        self.assertEqual(pf['max_source_rows'], 1_024)
        self.assertEqual(pf['max_orders'], 32)
        self.assertEqual(pf['source_bytes_cap'], 65_536)
        self.assertEqual(pf['recovery_work_cap'], 2_000_000_000)
        self.assertEqual(
            pf['schedule'],
            [
                'control32-0',
                'intermediate256-0',
                'target1024-0',
                'target1024-1',
                'control32-1',
                'control32-2',
                'target1024-2',
            ],
        )
        self.assertEqual(pf['arms']['control32']['peak_rows'], 32)
        self.assertEqual(pf['arms']['intermediate256']['peak_rows'], 256)
        self.assertEqual(pf['arms']['target1024']['peak_rows'], 1_024)
        self.assertLessEqual(pf['arms']['target1024']['peak_canonical_source_bytes'], 65_536)
        stage3 = pf['stage3_static_refusal']
        self.assertEqual(stage3['attempted_rows'], 10_000)
        self.assertFalse(stage3['live_execution_attempted'])
        self.assertFalse(stage3['admitted'])
        self.assertGreater(stage3['estimated_canonical_source_bytes'], 65_536)

    def test_seed_sql_exact_32_byte_regions_and_count(self):
        sql = ms147.seed_unmatched_customers_sql(1_018)
        self.assertIn('(9, \'West-CH-Region-Unmatched-0000009\')', sql)
        self.assertIn('(1026, \'West-CH-Region-Unmatched-0001026\')', sql)
        self.assertEqual(sql.count('West-CH-Region-Unmatched-'), 1_018)
        self.assertEqual(ms147.seed_unmatched_customers_sql(0), '')
        with self.assertRaises(ValueError):
            ms147.seed_unmatched_customers_sql(-1)

    def test_three_way_namespace_isolation_ms140_ms146_ms147(self):
        refs = {
            'head': {'id': 7, 'replay_after_wal_id': 1, 'l0': [], 'compacted': [], 'segments': [], 'external_dbs': []},
            'protected': [],
            'inventory': {'verified_suffix_files': 1},
            'highwaters': {'compactions_revision': 1},
        }
        run = SimpleNamespace(
            case='ms140',
            ms140_direct=False,
            ms146=False,
            ms147=False,
            bucket=SimpleNamespace(name='bucket'),
        )
        self.assertEqual(
            lf.replacement.reference_keys(run, refs),
            {'ms140-v2/bucket/manifest/00000000000000000007.manifest'},
        )
        self.assertTrue(all(k.startswith('ms140-v2/bucket/') for k in costs.active_metadata(run, refs)))

        run.ms146 = True
        self.assertEqual(
            lf.replacement.reference_keys(run, refs),
            {'ms146-v1/bucket/manifest/00000000000000000007.manifest'},
        )
        self.assertTrue(all(k.startswith('ms146-v1/bucket/') for k in costs.active_metadata(run, refs)))

        run.ms146 = False
        run.ms147 = True
        self.assertEqual(
            lf.replacement.reference_keys(run, refs),
            {'ms147-v1/bucket/manifest/00000000000000000007.manifest'},
        )
        self.assertTrue(all(k.startswith('ms147-v1/bucket/') for k in costs.active_metadata(run, refs)))

        run.ms140_direct = True
        self.assertEqual(
            lf.replacement.reference_keys(run, refs),
            {'ms147-v1/direct-bucket/manifest/00000000000000000007.manifest'},
        )
        run.ms146 = True
        with self.assertRaises(AssertionError):
            lf.replacement.reference_keys(run, refs)
        with self.assertRaises(AssertionError):
            costs._namespace(run)

    def test_distinguishing_cut_checks_exact_cardinality_and_bags(self):
        init_q4 = {('North',): 1, ('South',): 1}
        init_sales = {('North', 2, '3000'): 1, ('South', 1, '700'): 1}
        d1_q4 = {**init_q4, ('West-CH-Region-Unmatched-0000009',): 1}
        d1_sales = {**init_sales, ('West-CH-Region-Unmatched-0000009', 1, '100'): 1}
        ms147.verify_ms147_distinguishing_cut('target1024', d1_q4, d1_sales, init_q4, init_sales, 1_024, 'D1')
        ms147.verify_ms147_distinguishing_cut('target1024', init_q4, init_sales, init_q4, init_sales, 1_023, 'D2')
        with self.assertRaises(AssertionError):
            ms147.verify_ms147_distinguishing_cut('target1024', init_q4, init_sales, init_q4, init_sales, 1_024, 'D1')
        with self.assertRaises(AssertionError):
            ms147.verify_ms147_distinguishing_cut('target1024', d1_q4, d1_sales, init_q4, init_sales, 1_023, 'D1')

    def test_read_bounded_line_handles_large_inspect_payload_and_truncation(self):
        import io
        large_payload = '{"images": "' + ('x' * 80_000) + '"}\n'
        self.assertEqual(ms147.read_bounded_line(io.StringIO(large_payload)), large_payload.rstrip('\n'))
        with self.assertRaises(RuntimeError):
            ms147.read_bounded_line(io.StringIO('x' * 128), limit=64)

    def test_output_path_must_stay_outside_checkout(self):
        with self.assertRaises(ValueError):
            ms147.ms145.validate_output_path(ms147.ROOT / 'ms147-trace.jsonl')
        with tempfile.TemporaryDirectory() as tmp:
            p = ms147.ms145.validate_output_path(Path(tmp) / 'ms147-trace.jsonl')
            self.assertEqual(p.name, 'ms147-trace.jsonl')

    def test_immutable_grant_schedule_valid_and_invalid(self):
        info = ms147.validate_immutable_grant_schedule()
        self.assertEqual(info['grant_lifetime_s'], 60)
        self.assertEqual(info['grant_margin_s'], 55)
        self.assertEqual(info['acquisition_throttle_s'], 5)
        self.assertEqual(info['pre_restart_span_s'], 27)
        self.assertEqual(info['post_restart_span_s'], 7)
        self.assertTrue(info['reacquisition_required_after_restart'])

        # Pre-restart span hitting or exceeding 55s margin is impossible.
        with self.assertRaises(ValueError):
            ms147.validate_immutable_grant_schedule(
                {1: (0, 1, 2, 3), 2: (13, 14, 15, 16), 3: (54, 55, 61, 62)},
                recovery_deadline_offset_s=61,
            )
        # Reacquisition before 5s acquisition throttle is invalid.
        with self.assertRaises(ValueError):
            ms147.validate_immutable_grant_schedule(
                {1: (0, 1), 2: (2,), 3: (3, 4, 10, 11)},
                recovery_deadline_offset_s=10,
            )
        # Post-restart span exceeding 55s margin is invalid.
        with self.assertRaises(ValueError):
            ms147.validate_immutable_grant_schedule(
                {1: (0, 1), 2: (10,), 3: (15, 16, 70, 71)},
                recovery_deadline_offset_s=70,
            )
        # Non-monotonic offsets are invalid.
        with self.assertRaises(ValueError):
            ms147.validate_immutable_grant_schedule(
                {1: (0, 5, 4), 2: (10,), 3: (20, 21, 25, 26)},
                recovery_deadline_offset_s=25,
            )
        # Recovery deadline <= restart offset is invalid.
        with self.assertRaises(ValueError):
            ms147.validate_immutable_grant_schedule(
                {1: (0, 1), 2: (10,), 3: (20, 21, 33, 34)},
                recovery_deadline_offset_s=21,
            )
        # Recovery deadline > D1 offset is invalid.
        with self.assertRaises(ValueError):
            ms147.validate_immutable_grant_schedule(
                {1: (0, 1), 2: (10,), 3: (20, 21, 33, 34)},
                recovery_deadline_offset_s=34,
            )

    def test_verify_renew_unsupported_preserves_state_and_rejects_success(self):
        events = []

        class MockClient:
            principal = 0
            credential = 'cred'
            generation = 1
            request = 10
            binding = 'bind-1'
            token = 'tok-1'

            def mutate(self, ask, op):
                return ask(f'app 0 cred {self.generation} {self.request + 1} {op}')

        client = MockClient()
        resp = ms147.verify_renew_unsupported(
            lambda _cmd: {'error': 'renew unsupported'},
            client,
            lambda event, **kw: events.append((event, kw)),
            arm='control32',
            pair=0,
            window=2,
        )
        self.assertEqual(resp, {'error': 'renew unsupported'})
        self.assertEqual((client.generation, client.request, client.binding, client.token), (1, 10, 'bind-1', 'tok-1'))
        self.assertEqual(events[0][0], 'ms147_renew_refused')
        self.assertEqual(events[0][1]['request'], 10)

        # A production reply reporting renewed MUST fail the MS-148 negative control.
        with self.assertRaises(AssertionError):
            ms147.verify_renew_unsupported(lambda _cmd: {'status': 'renewed'}, client)

        # A refused renew that unexpectedly mutates request state MUST fail closed.
        class MutatingClient(MockClient):
            def mutate(self, _ask, _op):
                self.request += 1
                return {'error': 'renew unsupported'}

        with self.assertRaises(AssertionError):
            ms147.verify_renew_unsupported(lambda _cmd: {'error': 'renew unsupported'}, MutatingClient())

    def test_reacquire_after_restart_enforces_expiry_throttle_and_old_token_refusal(self):
        events = []
        sleeps = []
        calls = []
        clock = [2_000_000_000]  # 2s after prior registration -> must sleep 3s

        class MockClient:
            def __init__(self):
                self.principal = 0
                self.credential = 'cred'
                self.generation = 1
                self.request = 10
                self.binding = 'bind-1'
                self.token = 'tok-1'
                self.unit_args = None
                self.acked = False

            def pull(self, _ask, token):
                calls.append(('pull', self.generation, token))
                return {'error': 'RS_CURSOR_EXPIRED', 'generation': 1, 'request': 10}

            def register(self, _ask):
                calls.append(('register', self.generation + 1, self.request + 1))
                self.generation += 1
                self.request += 1
                self.binding = 'bind-2'
                self.token = 'tok-2'

            def unit(self, _ask, state, snapshot=False):
                calls.append(('unit', self.generation, state['cut'], snapshot))
                self.unit_args = (state['cut'], snapshot)

            def ack(self, _ask):
                calls.append(('ack', self.generation))
                self.acked = True

        def mock_ask(cmd):
            if cmd == 'app 0 cred 1 0 pull tok-1':
                return {'error': 'invalid identity'}
            if cmd == 'app 0 cred 2 0 pull tok-1':
                return {'error': 'invalid frame'}
            raise AssertionError(f'unexpected command: {cmd}')

        def mock_sleep(secs):
            sleeps.append(secs)
            clock[0] += int(round(secs * 1_000_000_000))

        client = MockClient()
        new_ns = ms147.reacquire_after_restart(
            mock_ask,
            client,
            {'cut': 9},
            prior_registration_ns=0,
            record=lambda event, **kw: events.append((event, kw)),
            arm='control32',
            pair=0,
            window=3,
            sleep_fn=mock_sleep,
            now_ns_fn=lambda: clock[0],
        )
        self.assertEqual(new_ns, 5_000_000_000)
        self.assertEqual(sleeps, [3.0])
        self.assertEqual(client.generation, 2)
        self.assertEqual(client.request, 11)
        self.assertEqual(client.binding, 'bind-2')
        self.assertEqual(client.unit_args, (9, True))
        self.assertTrue(client.acked)
        self.assertEqual(calls[0], ('pull', 1, 'tok-1'))
        self.assertEqual(calls[1], ('register', 2, 11))
        self.assertEqual(calls[2], ('unit', 2, 9, True))
        self.assertEqual(calls[3], ('ack', 2))
        self.assertEqual(events[0][0], 'ms147_reacquired')

        # Reused binding after reacquisition must fail closed.
        class BadBindingClient(MockClient):
            def register(self, _ask):
                self.generation += 1
                self.request += 1

        with self.assertRaises(AssertionError):
            ms147.reacquire_after_restart(
                mock_ask, BadBindingClient(), {'cut': 9}, prior_registration_ns=0,
                sleep_fn=mock_sleep, now_ns_fn=lambda: 10_000_000_000,
            )

        # Negative controls: unexpected pull/gen/req/old-token responses must fail closed.
        class ActiveOldPullClient(MockClient):
            def pull(self, _ask, _token):
                return {'status': 'current'}

        with self.assertRaises(AssertionError):
            ms147.reacquire_after_restart(
                mock_ask, ActiveOldPullClient(), {'cut': 9}, prior_registration_ns=0,
                sleep_fn=mock_sleep, now_ns_fn=lambda: 10_000_000_000,
            )

        class BadGenClient(MockClient):
            def register(self, _ask):
                self.generation += 2
                self.request += 1
                self.binding = 'bind-2'

        with self.assertRaises(AssertionError):
            ms147.reacquire_after_restart(
                mock_ask, BadGenClient(), {'cut': 9}, prior_registration_ns=0,
                sleep_fn=mock_sleep, now_ns_fn=lambda: 10_000_000_000,
            )

        class BadReqClient(MockClient):
            def register(self, _ask):
                self.generation += 1
                self.request += 2
                self.binding = 'bind-2'

        with self.assertRaises(AssertionError):
            ms147.reacquire_after_restart(
                mock_ask, BadReqClient(), {'cut': 9}, prior_registration_ns=0,
                sleep_fn=mock_sleep, now_ns_fn=lambda: 10_000_000_000,
            )

        with self.assertRaises(AssertionError):
            ms147.reacquire_after_restart(
                lambda _cmd: {'status': 'unexpected'},
                MockClient(),
                {'cut': 9},
                prior_registration_ns=0,
                sleep_fn=mock_sleep,
                now_ns_fn=lambda: 10_000_000_000,
            )

        def bad_old_token_ask(cmd):
            if cmd == 'app 0 cred 1 0 pull tok-1':
                return {'error': 'invalid identity'}
            return {'status': 'unexpected'}

        with self.assertRaises(AssertionError):
            ms147.reacquire_after_restart(
                bad_old_token_ask,
                MockClient(),
                {'cut': 9},
                prior_registration_ns=0,
                sleep_fn=mock_sleep,
                now_ns_fn=lambda: 10_000_000_000,
            )

    def test_reacquire_with_real_app_subscription_isolates_sqlite_per_generation(self):
        import os

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            gen1_dir = root / 'client'
            gen1_dir.mkdir(mode=0o700)
            os.chmod(gen1_dir, 0o700)
            events = []
            client = ms147.ms145.AppSubscription(0, 'cred', gen1_dir, lambda e, **kw: events.append((e, kw)))
            try:
                def init_ask(_cmd):
                    return {'status': 'registered', 'generation': 1, 'token': 'tok-1', 'binding': 'bind-1'}

                client.register(init_ask)
                self.assertIsNotNone(client.client)
                gen1_client = client.client

                # Negative control: reusing gen-1 directory with a new binding raises binding mismatch.
                with self.assertRaisesRegex(ValueError, 'registration binding mismatch'):
                    ms147.ms145.AppClient(str(gen1_dir), 'bind-2', ('sales',))

                # Reacquire via reacquire_after_restart with directory_root isolates gen-2 cleanly.
                registered = [False]

                def restart_ask(cmd):
                    if cmd == 'app 0 cred 1 0 pull tok-1':
                        if not registered[0]:
                            return {'error': 'RS_CURSOR_EXPIRED', 'generation': 1, 'request': 1}
                        return {'error': 'invalid identity'}
                    if cmd == 'app 0 cred 1 2 register':
                        registered[0] = True
                        return {'status': 'registered', 'generation': 2, 'token': 'tok-2', 'binding': 'bind-2'}
                    if cmd == 'app 0 cred 2 0 pull tok-1':
                        return {'error': 'invalid frame'}
                    raise AssertionError(f'unexpected command: {cmd}')

                # Avoid unit/ack wire framing here; test directory isolation & gen-1 close.
                orig_unit = client.unit
                client.unit = lambda _ask, state, snapshot=False: setattr(client, 'token', 'tok-2-end')
                client.ack = lambda _ask: None
                try:
                    ms147.reacquire_after_restart(
                        restart_ask,
                        client,
                        {'cut': 9},
                        prior_registration_ns=0,
                        record=lambda e, **kw: events.append((e, kw)),
                        directory_root=root,
                        sleep_fn=lambda _s: None,
                        now_ns_fn=lambda: 10_000_000_000,
                    )
                finally:
                    client.unit = orig_unit

                self.assertEqual(client.generation, 2)
                self.assertEqual(client.binding, 'bind-2')
                self.assertEqual(Path(client.directory), root / 'client-gen-2')
                self.assertTrue((root / 'client-gen-2' / 'application.sqlite3').exists())
                # Confirm gen-1 SQLite connection was closed.
                with self.assertRaises(Exception):
                    _ = gen1_client.cursor
            finally:
                client.close()

    def test_cli_recovery_closeout_and_no_stale_renew_calls(self):
        parser = ms147.build_parser()
        args = parser.parse_args([
            '--binary', '/tmp/rockstream',
            '--binary-sha256', '0' * 64,
            '--source-revision', 'a' * 40,
            '--source-tree-sha256', 'b' * 64,
            '--output', '/tmp/out.jsonl',
            '--recovery-closeout',
        ])
        self.assertTrue(args.recovery_closeout)
        self.assertFalse(args.include_boundary_and_variations)

        # Ensure stale client.renew( call is gone from the MS-147 diagnostic driver.
        source = (SCRIPTS / 'native_ms147_diagnostic.py').read_text(encoding='utf-8')
        self.assertNotIn('client.renew(', source)

        # Verify real Cargo target and feature exist without launching any live fixture.
        cargo_toml = (ms147.ROOT / 'crates' / 'rock-cli' / 'Cargo.toml').read_text(encoding='utf-8')
        self.assertIn('name = "rockstream"', cargo_toml)
        self.assertIn('test-publication-gate', cargo_toml)


if __name__ == '__main__':
    unittest.main()
