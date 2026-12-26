"""Offline unit and negative-control tests for MS-147 evidence reducer."""
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location('ms147_report', HERE / 'report.py')
report = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(report)


def _proxy_counters(put_bytes, reqs, live=10, peak=20):
    ops = {
        op: {'requests': 0, 'request_bytes': 0, 'response_bytes': 0}
        for op in report.ms145_report.PROXY_OPS
    }
    ops['PUT'] = {'requests': reqs, 'request_bytes': put_bytes, 'response_bytes': 0}
    return {
        'operations': ops,
        'request_budget': {'total': reqs, 'product': reqs, 'control': 0, 'cleanup': 0, 'refused': 0},
        'live_count': live,
        'live_bytes': live * 1024,
        'peak_count': peak,
        'peak_bytes': peak * 1024,
        'transport_failure_total': 0,
        'proxy_error_total': 0,
    }


def _fixture_lines(arm, pair, *, bad_copied=False, bad_settled=False, bad_work=False, bad_reclaim=False):
    """Emit realistic trace lines (JSON events plus raw plain-text `exit ...` lines)."""
    case = f'{arm}-{pair}'
    seed = report.ARM_SEED_ROWS[arm]
    prefix = 'ms147-v1/bucket'
    items = [
        {
            'event': 'fixture_start',
            'revision': '64c9845dd670b712d8933068fa9edb2239eee57f',
            'binary_sha256': 'b' * 64,
            'image': 'pgsty/silo@sha256:' + 'c' * 64,
            'daemon_id': 'test-daemon',
        },
        {
            'event': 'fixture_pin',
            'source_revision': '64c9845dd670b712d8933068fa9edb2239eee57f',
            'source_tree_sha256': 'a' * 64,
            'binary_sha256': 'b' * 64,
            'postgresql_version': '180007',
            'postgresql_settings_sha256': 'd' * 64,
            'starting_inventory': {},
        },
        {'event': 'ms147_case', 'case': case, 'arm': arm, 'pair': pair, 'format': 'ms147-v1'},
        {'event': 'ms147_start', 'arm': arm, 'pair': pair, 'format': 'ms147-v1'},
        {
            'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'warmup_start', 'window': 0,
            'object_counters': _proxy_counters(0, 0), 'process_roles': {'worker': {'pid': 100, 'cpu_time': '0:00.10'}},
        },
        {'event': 'ms145_control', 'operation': 'register', 'success': True},
        {'event': 'ms145_applied', 'client_bag_verified': True},
        {'event': 'ms145_unit_bytes', 'bytes': 256},
        {'event': 'ms145_signed_page', 'interrupted': False},
        {'event': 'ms145_control', 'operation': 'ack', 'success': True},
        {
            'event': 'ms147_telemetry', 'arm': arm, 'pair': pair, 'phase': 'warmup', 'window': 0,
            'activation_work': 36_000_000, 'head_serialized_bytes': 1_200, 'data_put_bytes': 60_000,
            'data_commits': 1, 'control_serialized_bytes': 10_000, 'control_put_bytes': 10_000, 'control_commits': 7,
        },
        {
            'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'warmup_end', 'window': 0,
            'object_counters': _proxy_counters(50_000, 10), 'process_roles': {'worker': {'pid': 100, 'cpu_time': '0:00.20'}},
        },
        {
            'event': 'ms147_warmup', 'arm': arm, 'pair': pair, 'seed_images': seed,
            'init_ready_ns': 100_000_000, 'indexed_build1_ns': 50_000_000,
            'indexed_replace_ns': 50_000_000, 'initial_snapshot_ns': 25_000_000,
        },
    ]
    put_b = 50_000
    reqs = 10
    cpu = 0.20
    mutations = []
    data_commits = 1
    head_bytes = 1_200
    data_put_bytes = 60_000
    ctrl_bytes = 10_000
    ctrl_put_bytes = 10_000
    ctrl_commits = 7
    cut = 1000
    wal_seq = 1
    for win in (1, 2, 3):
        items.append({
            'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'work_start', 'window': win,
            **({'segment': 1} if win == 3 else {}),
            'object_counters': _proxy_counters(put_b, reqs), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
        })
        for idx in range(4):
            cut += 100
            label, _ = report.WINDOW_LABELS[win][idx]
            exp_sales, exp_q4 = report.ms145_report.expected_bags_for_cut('large', label)
            data_commits += 1
            head_bytes += 2_000
            data_put_bytes += 2_200
            ctrl_bytes += 1_500
            ctrl_put_bytes += 1_500
            ctrl_commits += 2
            items.append({
                'event': 'ms147_transaction', 'arm': arm, 'pair': pair, 'window': win, 'index': idx,
                'label': label, 'cut': cut, 'schedule_miss_ns': 1_000_000,
                'images': seed + (1 if label == 'D1' else 0),
                'commit_to_read_ns': 50_000_000, 'sales_bag': exp_sales, 'q4_bag': exp_q4,
            })
            if win == 3 and idx == 1:
                items.append({
                    'event': 'ms147_telemetry', 'arm': arm, 'pair': pair, 'phase': 'pre_kill',
                    'window': win, 'index': idx, 'activation_work': 36_000_000,
                    'head_serialized_bytes': head_bytes, 'data_put_bytes': data_put_bytes,
                    'data_commits': data_commits, 'control_serialized_bytes': ctrl_bytes,
                    'control_put_bytes': ctrl_put_bytes, 'control_commits': ctrl_commits,
                    'status_access': {
                        'copied_images': 1 if bad_copied else 0,
                        'staged_row_clones': 9, 'affected_keys': 2, 'probes': 14, 'visits': 6,
                    },
                })
                items.extend([
                    {
                        'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'work_end', 'window': 3, 'segment': 1,
                        'object_counters': _proxy_counters(put_b, reqs), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
                    },
                    {
                        'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'recovery_start', 'window': 3,
                        'object_counters': _proxy_counters(put_b, reqs), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
                    },
                    {'event': 'manual_stop'},
                    f'exit init manual peak_rss_bytes {40 << 20} cpu_s 0.80 elapsed_s 28.50',
                    {'event': 'drain_result'},
                    {
                        'event': 'ms147_telemetry', 'arm': arm, 'pair': pair, 'phase': 'resume', 'window': 3, 'index': 1,
                        'activation_work': 2_000_000_001 if bad_work else 350_000_000,
                        'head_serialized_bytes': 0, 'data_put_bytes': 0, 'data_commits': 0,
                        'control_serialized_bytes': 0, 'control_put_bytes': 0, 'control_commits': 0,
                    },
                    {'event': 'ms145_applied', 'client_bag_verified': True},
                    {'event': 'ms145_unit_bytes', 'bytes': 256},
                    {'event': 'ms145_signed_page', 'interrupted': False},
                    {'event': 'ms145_control', 'operation': 'ack', 'success': True},
                    {
                        'event': 'ms147_delivery', 'arm': arm, 'pair': pair, 'window': win, 'index': idx,
                        'after_recovery': True, 'commit_to_client_ns': 60_000_000,
                    },
                    {
                        'event': 'ms147_recovery', 'arm': arm, 'pair': pair, 'window': 3, 'cut': cut,
                        'inspect_stale_ns': 250_000_000, 'offline_drain_ns': 100_000_000,
                        'age_wait_ns': 1_200_000_000, 'resume_ns': 900_000_000,
                        'inspect_plus_resume_ns': 1_150_000_000, 'total_ex_age_wait_ns': 1_250_000_000,
                        'activation_work': 2_000_000_001 if bad_work else 350_000_000,
                        'completed_before_d1': True, 'd1_headroom_ns': 2_000_000_000,
                        'post_drain_wal_ids': 21,
                    },
                    {
                        'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'recovery_end', 'window': 3,
                        'object_counters': _proxy_counters(put_b + 10_000, reqs + 5), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
                    },
                    {
                        'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'idle_start', 'window': 3,
                        'object_counters': _proxy_counters(put_b + 10_000, reqs + 5), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
                    },
                    {
                        'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'idle_end', 'window': 3,
                        'object_counters': _proxy_counters(put_b + 10_000, reqs + 5), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
                    },
                    {
                        'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'work_start', 'window': 3, 'segment': 2,
                        'object_counters': _proxy_counters(put_b + 10_000, reqs + 5), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
                    },
                ])
                data_commits = 0
                head_bytes = 0
                data_put_bytes = 0
                ctrl_bytes = 0
                ctrl_put_bytes = 0
                ctrl_commits = 0
                put_b += 10_000
                reqs += 5
                continue

            items.extend([
                {'event': 'ms145_applied', 'client_bag_verified': True},
                {'event': 'ms145_unit_bytes', 'bytes': 256},
                {'event': 'ms145_signed_page', 'interrupted': False},
                {'event': 'ms145_control', 'operation': 'ack', 'success': True},
                {
                    'event': 'ms147_delivery', 'arm': arm, 'pair': pair, 'window': win, 'index': idx,
                    'after_recovery': False, 'commit_to_client_ns': 60_000_000,
                },
            ])
            if win == 3 and idx == 2:
                items.append({'event': 'ms147_first_cold_update', 'arm': arm, 'pair': pair, 'commit_to_read_ns': 55_000_000})
            items.append({
                'event': 'ms147_telemetry', 'arm': arm, 'pair': pair, 'phase': 'transaction',
                'window': win, 'index': idx, 'activation_work': 36_000_000,
                'head_serialized_bytes': head_bytes, 'data_put_bytes': data_put_bytes,
                'data_commits': data_commits, 'control_serialized_bytes': ctrl_bytes,
                'control_put_bytes': ctrl_put_bytes, 'control_commits': ctrl_commits,
                'status_access': {
                    'copied_images': 1 if bad_copied else 0,
                    'staged_row_clones': 9, 'affected_keys': 2, 'probes': 14, 'visits': 6,
                },
            })
            put_b += 5_000
            reqs += 4
            cpu += 0.05

        if win == 2:
            items.append({'event': 'ms145_control', 'operation': 'renew', 'success': True})

        written_wals = [f'{prefix}/wal/{wal_seq + i:020d}.sst' for i in range(4)]
        wal_seq += 4
        for wk in written_wals:
            mutations.append({'method': 'PUT', 'outcome': 'response', 'status': 200, 'keys': [wk]})
            if not bad_reclaim:
                mutations.append({
                    'method': 'DELETE', 'outcome': 'response', 'delivery': 'delivered',
                    'status': 204, 'keys': [wk], 'before': {wk: 1024}, 'after': {wk: None},
                })
        sst_id = f'01J0000000000000000000000{win}'
        manifest_k = f'{prefix}/manifest/{win:020d}.manifest'
        sst_k = f'{prefix}/compacted/{sst_id}.sst'
        inv = {manifest_k: 512, sst_k: 4096}
        if bad_settled:
            for extra_i in range(18):
                inv[f'{prefix}/compacted/extra{extra_i}.sst'] = 512
        protected = sorted(inv.keys())
        items.extend([
            {
                'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'work_end', 'window': win,
                **({'segment': 2} if win == 3 else {}),
                'object_counters': _proxy_counters(put_b, reqs), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
            },
            {
                'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'drain_start', 'window': win,
                'object_counters': _proxy_counters(put_b, reqs), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
            },
            {
                'event': 'ms140_economics_reclamation', 'window': win,
                'written_wal': written_wals, 'reclaimed_wal': written_wals, 'previous_wal': [],
                'inventory_start': {}, 'retired_frontier': [],
            },
            {
                'event': 'ms140_economics_references', 'window': win,
                'protected': protected, 'inventory': inv,
                'l0': [{'sst': {'id': sst_id}}] if win == 1 else [],
                'compacted': [{'id': win, 'sst_views': [{'sst': {'id': sst_id}}]}] if win > 1 else [],
                'delete_attempts_still_present': [], 'unreferenced': {}, 'eligible_ssts': {},
            },
            {
                'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'drain_end', 'window': win,
                'object_counters': _proxy_counters(put_b + 1_000, reqs + 2), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
            },
            {'event': 'ms140_economics_debt', 'window': win, 'objects': len(inv), 'bytes': sum(inv.values())},
            {'event': 'ms147_window', 'arm': arm, 'pair': pair, 'window': win, 'offered': 4, 'published': 4, 'inventory_after': inv},
        ])
        put_b += 1_000
        reqs += 2
        if win < 3:
            items.extend([
                {
                    'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'idle_start', 'window': win,
                    'object_counters': _proxy_counters(put_b, reqs), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
                },
                {
                    'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'idle_end', 'window': win,
                    'object_counters': _proxy_counters(put_b, reqs), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
                },
            ])
    items.extend([
        {'event': 'ms145_control', 'operation': 'cancel', 'success': True},
        {
            'event': 'ms147_telemetry', 'arm': arm, 'pair': pair, 'phase': 'post_cancel', 'window': 3,
            'activation_work': 350_000_000, 'head_serialized_bytes': head_bytes, 'data_put_bytes': data_put_bytes,
            'data_commits': data_commits, 'control_serialized_bytes': ctrl_bytes + 1_000,
            'control_put_bytes': ctrl_put_bytes + 1_000, 'control_commits': ctrl_commits + 1,
        },
        f'exit resume manual peak_rss_bytes {42 << 20} cpu_s 0.90 elapsed_s 16.50',
        {
            'event': 'ms147_measure', 'arm': arm, 'pair': pair, 'phase': 'close', 'window': 3,
            'object_counters': _proxy_counters(put_b, reqs), 'process_roles': {'worker': {'pid': 100, 'cpu_time': f'0:{cpu:05.2f}'}},
        },
        {'event': 'ms140_store_close', 'truncated': False, 'mutations': mutations, 'stats': _proxy_counters(put_b, reqs)},
        {'event': 'ms147_postgres_comparator', 'pair': pair, 'total_elapsed_ns': 120_000_000},
        {'event': 'ms147_complete', 'arm': arm, 'pair': pair, 'elapsed_ns': 45_000_000_000},
        {'event': 'silo_stop', 'returncode': 0},
        {'event': 'silo_teardown', 'removed': True},
        {'event': 'silo_network_teardown', 'removed': True},
        {'event': 'cleanup_verified'},
        {'event': 'ms147_case_complete', 'case': case, 'arm': arm, 'pair': pair},
    ])
    return [item if isinstance(item, str) else json.dumps(item) for item in items]


def _base_prov():
    return [
        {
            'event': 'fixture_start', 'revision': '64c9845dd670b712d8933068fa9edb2239eee57f',
            'binary_sha256': 'b' * 64, 'image': 'pgsty/silo@sha256:' + 'c' * 64, 'daemon_id': 'test-daemon',
        },
        {
            'event': 'fixture_pin', 'source_revision': '64c9845dd670b712d8933068fa9edb2239eee57f',
            'source_tree_sha256': 'a' * 64, 'binary_sha256': 'b' * 64,
            'postgresql_version': '180007', 'postgresql_settings_sha256': 'd' * 64, 'starting_inventory': {},
        },
    ]


def _teardown_events(*, with_store_close=True):
    evs = []
    if with_store_close:
        evs.append({'event': 'ms140_store_close', 'truncated': False, 'mutations': [], 'stats': _proxy_counters(10_000, 10)})
    evs.extend([
        {'event': 'silo_stop', 'returncode': 0},
        {'event': 'silo_teardown', 'removed': True},
        {'event': 'silo_network_teardown', 'removed': True},
        {'event': 'cleanup_verified'},
    ])
    return evs


def _full_synthetic_trace(**kwargs):
    extra_unclassified = kwargs.pop('unclassified_segment', False)
    bad_variation = kwargs.pop('bad_variation', False)
    bad_orders_boundary = kwargs.pop('bad_orders_boundary', False)
    lines = []
    for arm, pair in report.EXPECTED_SCHEDULE:
        flags = kwargs if (arm == 'target1024' and pair == 0) else {}
        lines.extend(_fixture_lines(arm, pair, **flags))
    extra_fixtures = [
        [
            *_base_prov(),
            {
                'event': 'ms147_boundary_1025', 'attempted_seed_rows': 1_025, 'exit_code': 1,
                'refusal_guard': 'snapshot count', 'elapsed_ns': 120_000_000,
                'bucket_objects_after_refusal': 3, 'wal_fence_objects_after_refusal': 1,
                'nonempty_wal_objects_after_refusal': 0, 'wal_bytes_after_refusal': 0,
                'compacted_objects_after_refusal': 0,
            },
            *_teardown_events(with_store_close=False),
        ],
        [
            *_base_prov(),
            {
                'event': 'ms147_lifecycle_variation', 'seed_images': 1_023,
                'inline_cancel_verified': True, 'build4_refused_before_reopen': True,
                'rebuilt_after_cold_reopen': True, 'rebuilt_plan': 'indexed', 'rebuilt_generation': 5,
                'post_rebuild_update_verified': True, 'activation_work': 350_000_000, 'elapsed_ns': 4_000_000_000,
            },
            *_teardown_events(with_store_close=True),
        ],
        [
            *_base_prov(),
            {
                'event': 'ms147_variations', 'seed_images': 995, 'peak_images': 1_024, 'peak_orders': 32,
                'affected_key_variation': {
                    'one_key': {'affected_keys': 1, 'probes': 4, 'visits': 2, 'copied_images': 0, 'staged_row_clones': 2, 'head_bytes_delta': 1800, 'data_put_bytes_delta': 1900},
                    'sixteen_keys': {'affected_keys': 1 if bad_variation else 16, 'probes': 32, 'visits': 16, 'copied_images': 0, 'staged_row_clones': 18, 'head_bytes_delta': 2600, 'data_put_bytes_delta': 3500},
                },
                'output_variation': {
                    'orders_3_regions_2_head_bytes': 1800,
                    'orders_17_regions_16_head_bytes': 4200,
                    'orders_17_regions_16_put_bytes': 5100,
                    'orders_32_regions_16_head_bytes': 6500,
                    'orders_32_regions_16_put_bytes': 7400,
                    'final_output_regions': 16,
                },
                'elapsed_ns': 2_500_000_000,
            },
            *_teardown_events(with_store_close=True),
        ],
        [
            *_base_prov(),
            {
                'event': 'ms147_boundary_33_orders', 'attempted_seed_rows': 1_023, 'attempted_seed_orders': 33,
                'exit_code': 0 if bad_orders_boundary else 1, 'refusal_guard': 'snapshot order count',
                'elapsed_ns': 110_000_000, 'bucket_objects_after_refusal': 3,
                'wal_fence_objects_after_refusal': 1, 'nonempty_wal_objects_after_refusal': 0,
                'wal_bytes_after_refusal': 0, 'compacted_objects_after_refusal': 0,
            },
            *_teardown_events(with_store_close=False),
        ],
        [
            *_base_prov(),
            {
                'event': 'ms147_boundary_17_sales_groups', 'attempted_seed_rows': 1_010,
                'attempted_seed_orders': 18, 'attempted_sales_groups': 17,
                'exit_code': 1, 'refusal_guard': 'sales output capacity',
                'elapsed_ns': 115_000_000, 'bucket_objects_after_refusal': 3,
                'wal_fence_objects_after_refusal': 1, 'nonempty_wal_objects_after_refusal': 0,
                'wal_bytes_after_refusal': 0, 'compacted_objects_after_refusal': 0,
            },
            *_teardown_events(with_store_close=False),
        ],
    ]
    if extra_unclassified:
        extra_fixtures.append([*_base_prov(), *_teardown_events(with_store_close=False)])
    for seg in extra_fixtures:
        lines.extend(json.dumps(r) for r in seg)
    lines.append(json.dumps({
        'event': 'ms147_stage3_static_refusal', 'attempted_rows': 10_000,
        'live_execution_attempted': False, 'admitted': False,
    }))
    return lines


class Ms147ReportTests(unittest.TestCase):
    def _write_and_reduce(self, lines):
        with tempfile.TemporaryDirectory() as tmp:
            trace = Path(tmp) / 'trace.jsonl'
            trace.write_text('\n'.join(lines) + '\n', encoding='utf-8')
            return report.reduce_trace(trace)

    def test_valid_campaign_with_plaintext_exit_lines_reduces_cleanly(self):
        out = self._write_and_reduce(_full_synthetic_trace())
        self.assertTrue(out['observed'], out['issues'])
        self.assertEqual(out['schedule'], report.EXPECTED_CASES)
        self.assertEqual(out['delta_unrelated_customers'], 992)
        self.assertEqual(out['paired_comparison_32_vs_1024']['copied_images_median']['target1024_median'], 0.0)
        c0 = out['cases']['target1024-0']
        self.assertEqual(c0['offered_transactions'], 12)
        self.assertEqual(c0['published_transactions'], 12)
        self.assertIn('PUT', c0['proxy_operations_total'])
        self.assertIn('compacted', c0['settled_by_class_w3'])
        self.assertTrue(out['boundary_1025']['observed'])
        self.assertTrue(out['boundary_33_orders']['observed'])
        self.assertTrue(out['boundary_17_sales_groups']['observed'])
        self.assertTrue(out['lifecycle_variation']['observed'])
        self.assertTrue(out['affected_key_and_output_variations']['observed'])

    def test_negative_controls_fail_reducer(self):
        for flag in ('bad_copied', 'bad_settled', 'bad_work', 'bad_reclaim', 'bad_variation', 'bad_orders_boundary', 'unclassified_segment'):
            out = self._write_and_reduce(_full_synthetic_trace(**{flag: True}))
            self.assertFalse(out['observed'], f'{flag} must fail observed check')

    def test_malformed_exit_line_rejected(self):
        lines = _full_synthetic_trace()
        lines.append('exit bogus malformed line')
        with self.assertRaises(ValueError):
            self._write_and_reduce(lines)


if __name__ == '__main__':
    unittest.main()
