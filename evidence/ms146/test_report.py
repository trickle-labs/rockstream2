"""Offline unit and negative-control tests for evidence/ms146/report.py."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import report as ms146_report


def _ops(req, put_b=0, peak_count=12, peak_bytes=20000):
    return {
        'operations': {
            'GET': {'requests': req, 'request_bytes': 0, 'response_bytes': 0},
            'HEAD': {'requests': 0, 'request_bytes': 0, 'response_bytes': 0},
            'LIST': {'requests': 0, 'request_bytes': 0, 'response_bytes': 0},
            'PUT': {'requests': 1 if put_b else 0, 'request_bytes': put_b, 'response_bytes': 0},
            'DELETE': {'requests': 0, 'request_bytes': 0, 'response_bytes': 0},
            'MULTI_DELETE': {'requests': 0, 'request_bytes': 0, 'response_bytes': 0},
        },
        'live_count': 8,
        'live_bytes': 12000,
        'peak_count': peak_count,
        'peak_bytes': peak_bytes,
        'request_budget': {'total': 100, 'product': 90, 'control': 10, 'cleanup': 2, 'refused': 0},
    }


def _make_case_lines(
    arm,
    pair,
    *,
    bad_copied=False,
    bad_bag=False,
    bad_lateness=False,
    truncated=False,
    skip_cleanup=False,
):
    case = f'{arm}-{pair}'
    lines = []

    def emit(obj):
        lines.append(json.dumps(obj))

    lines.append('scenario ms140')
    emit({
        'event': 'fixture_start',
        'revision': '837bd9ffba3b4cedbcbf46327c993d57e27ddc8a',
        'binary_sha256': 'a' * 64,
        'image': 'pgsty/silo@sha256:' + 'b' * 64,
        'daemon_id': 'daemon-test',
    })
    emit({
        'event': 'fixture_pin',
        'source_revision': '837bd9ffba3b4cedbcbf46327c993d57e27ddc8a',
        'source_tree_sha256': 'c' * 64,
        'binary_sha256': 'a' * 64,
        'postgresql_version': '180007',
        'postgresql_settings_sha256': 'd' * 64,
        'starting_inventory': {},
    })
    emit({'event': 'ms146_case', 'case': case, 'arm': arm, 'pair': pair, 'format': 'ms146-v1'})
    emit({'event': 'ms146_start', 'arm': arm, 'pair': pair, 'format': 'ms146-v1'})

    def m(phase, window, req, put_b, cpu, segment=None):
        ev = {
            'event': 'ms146_measure', 'arm': arm, 'pair': pair, 'phase': phase, 'window': window,
            'object_counters': _ops(req, put_b),
            'process_roles': {'worker': {'pid': 42, 'cpu_time': f'00:00.{cpu:02d}'}},
        }
        if segment is not None:
            ev['segment'] = segment
        emit(ev)

    def tel(phase, d_head, d_put, d_cnt, c_head, c_put, c_cnt, copied=0):
        emit({
            'event': 'ms146_telemetry', 'arm': arm, 'pair': pair, 'phase': phase,
            'head_serialized_bytes': d_head, 'data_put_bytes': d_put, 'data_commits': d_cnt,
            'control_serialized_bytes': c_head, 'control_put_bytes': c_put, 'control_commits': c_cnt,
            'status_access': {
                'affected_keys': 2, 'probes': 14, 'visits': 6,
                'copied_images': copied, 'staged_row_clones': 3,
            },
        })

    m('warmup_start', 0, 2, 0, 0)
    emit({'event': 'ms145_control', 'operation': 'register', 'success': True})
    emit({'event': 'ms145_applied', 'client_bag_verified': True})
    emit({'event': 'ms145_unit_bytes', 'encoded_json_bytes': 100})
    emit({'event': 'ms145_signed_page', 'interrupted': False})
    emit({'event': 'ms145_control', 'operation': 'ack', 'success': True})
    tel('warmup', 1500, 2000, 1, 6000, 7000, 5)
    m('warmup_end', 0, 10, 1000, 1)
    emit({
        'event': 'ms146_warmup', 'arm': arm, 'pair': pair,
        'init_ready_ns': 100_000_000, 'scan_build_ns': 20_000_000,
        'indexed_replace_ns': 20_000_000, 'initial_snapshot_ns': 30_000_000,
    })

    # Window 1
    m('work_start', 1, 10, 1000, 1)
    for i, (label, _mut) in enumerate(ms146_report.WINDOW_LABELS[1]):
        exp_s, exp_q4 = ms146_report.expected_bags_for_cut(arm, label)
        emit({
            'event': 'ms146_transaction', 'arm': arm, 'pair': pair, 'window': 1, 'index': i,
            'label': label, 'cut': 10 + i,
            'schedule_miss_ns': 200_000_000 if (bad_lateness and i == 0) else 1_000_000,
            'commit_to_read_ns': 10_000_000, 'sales_bag': exp_s, 'q4_bag': exp_q4,
        })
        emit({'event': 'ms145_applied', 'client_bag_verified': True})
        emit({'event': 'ms145_unit_bytes', 'encoded_json_bytes': 100})
        emit({'event': 'ms145_signed_page', 'interrupted': False})
        emit({'event': 'ms145_control', 'operation': 'ack', 'success': True})
        emit({'event': 'ms146_delivery', 'arm': arm, 'pair': pair, 'window': 1, 'index': i, 'label': label, 'commit_to_client_ns': 15_000_000})
        tel('transaction', 1500 + (i + 1) * 1500, 2000 + (i + 1) * 2000, 2 + i, 6000 + (i + 1) * 1500, 7000 + (i + 1) * 1500, 6 + i, copied=5 if (bad_copied and i == 0) else 0)
    m('work_end', 1, 20, 4000, 2)
    w1_wals = [f'ms146-v1/b/wal/{i:020}.sst' for i in range(1, 5)]
    w2_wals = [f'ms146-v1/b/wal/{i:020}.sst' for i in range(5, 9)]
    w3_wals = [f'ms146-v1/b/wal/{i:020}.sst' for i in range(9, 13)]
    w1_inv = {'ms146-v1/b/compacted/01B.sst': 1000}
    w2_inv = {'ms146-v1/b/compacted/01C.sst': 1000}
    w3_inv = {'ms146-v1/b/compacted/01C.sst': 1000}

    m('drain_start', 1, 20, 4000, 2)
    emit({'event': 'ms140_economics_reclamation', 'window': 1, 'inventory_start': {}, 'retired_frontier': ['ms146-v1/b/compacted/01A.sst'], 'reclaimed_wal': w1_wals, 'previous_wal': [], 'written_wal': w1_wals})
    emit({'event': 'ms140_economics_references', 'window': 1, 'inventory': w1_inv, 'protected': list(w1_inv), 'unreferenced': {}, 'eligible_ssts': {}, 'delete_attempts_still_present': [], 'l0': [{'sst': {'id': '01B'}}], 'compacted': [{'id': 0, 'sst_views': [{'sst': {'id': '01C'}}]}]})
    m('drain_end', 1, 30, 4500, 2)
    emit({'event': 'ms140_economics_debt', 'window': 1, 'objects': 1, 'bytes': 1000})
    emit({'event': 'ms146_window', 'arm': arm, 'pair': pair, 'window': 1, 'inventory_after': w1_inv})
    m('idle_start', 1, 30, 4500, 2)
    m('idle_end', 1, 35, 4500, 2)

    # Window 2
    m('work_start', 2, 35, 4500, 2)
    for i, (label, _mut) in enumerate(ms146_report.WINDOW_LABELS[2]):
        exp_s, exp_q4 = ms146_report.expected_bags_for_cut(arm, label)
        emit({'event': 'ms146_transaction', 'arm': arm, 'pair': pair, 'window': 2, 'index': i, 'label': label, 'cut': 20 + i, 'schedule_miss_ns': 1_000_000, 'commit_to_read_ns': 10_000_000, 'sales_bag': exp_s, 'q4_bag': exp_q4})
        emit({'event': 'ms145_applied', 'client_bag_verified': True})
        emit({'event': 'ms145_unit_bytes', 'encoded_json_bytes': 100})
        emit({'event': 'ms145_signed_page', 'interrupted': False})
        emit({'event': 'ms145_control', 'operation': 'ack', 'success': True})
        emit({'event': 'ms146_delivery', 'arm': arm, 'pair': pair, 'window': 2, 'index': i, 'label': label, 'commit_to_client_ns': 15_000_000})
        tel('transaction', 7500 + (i + 1) * 1500, 10000 + (i + 1) * 2000, 6 + i, 12000 + (i + 1) * 1500, 13000 + (i + 1) * 1500, 10 + i)
    emit({'event': 'ms145_control', 'operation': 'renew', 'success': True})
    m('work_end', 2, 45, 7500, 3)
    m('drain_start', 2, 45, 7500, 3)
    emit({'event': 'ms140_economics_reclamation', 'window': 2, 'inventory_start': w1_inv, 'retired_frontier': [], 'reclaimed_wal': w2_wals, 'previous_wal': [], 'written_wal': w2_wals})
    emit({'event': 'ms140_economics_references', 'window': 2, 'inventory': w2_inv, 'protected': list(w2_inv), 'unreferenced': {}, 'eligible_ssts': {}, 'delete_attempts_still_present': [], 'l0': [], 'compacted': [{'id': 0, 'sst_views': [{'sst': {'id': '01C'}}]}]})
    m('drain_end', 2, 55, 8000, 3)
    emit({'event': 'ms140_economics_debt', 'window': 2, 'objects': 1, 'bytes': 1000})
    emit({'event': 'ms146_window', 'arm': arm, 'pair': pair, 'window': 2, 'inventory_after': w2_inv})
    m('idle_start', 2, 55, 8000, 3)
    m('idle_end', 2, 60, 8000, 3)

    # Window 3 (A, B -> kill/drain/resume/deliver B -> D1, D2)
    m('work_start', 3, 60, 8000, 3, segment=1)
    for i in (0, 1):
        label = ms146_report.WINDOW_LABELS[3][i][0]
        exp_s, exp_q4 = ms146_report.expected_bags_for_cut(arm, label)
        emit({'event': 'ms146_transaction', 'arm': arm, 'pair': pair, 'window': 3, 'index': i, 'label': label, 'cut': 30 + i, 'schedule_miss_ns': 1_000_000, 'commit_to_read_ns': 10_000_000, 'sales_bag': exp_s, 'q4_bag': exp_q4})
        if i == 0:
            emit({'event': 'ms145_applied', 'client_bag_verified': True})
            emit({'event': 'ms145_unit_bytes', 'encoded_json_bytes': 100})
            emit({'event': 'ms145_signed_page', 'interrupted': False})
            emit({'event': 'ms145_control', 'operation': 'ack', 'success': True})
            emit({'event': 'ms146_delivery', 'arm': arm, 'pair': pair, 'window': 3, 'index': 0, 'label': label, 'commit_to_client_ns': 15_000_000})
            tel('transaction', 15000, 20000, 10, 20000, 21000, 15)
        else:
            tel('pre_kill', 16500, 22000, 11, 21500, 22500, 16)
    m('work_end', 3, 65, 9500, 4, segment=1)
    m('recovery_start', 3, 65, 9500, 4)
    emit({'event': 'manual_stop'})
    lines.append('exit init manual peak_rss_bytes 35000000 cpu_s 0.6 elapsed_s 10.0')
    emit({'event': 'drain_result'})
    tel('resume', 0, 0, 0, 0, 0, 0)
    emit({'event': 'ms145_applied', 'client_bag_verified': True})
    emit({'event': 'ms145_unit_bytes', 'encoded_json_bytes': 100})
    emit({'event': 'ms145_signed_page', 'interrupted': False})
    emit({'event': 'ms145_control', 'operation': 'ack', 'success': True})
    emit({'event': 'ms146_delivery', 'arm': arm, 'pair': pair, 'window': 3, 'index': 1, 'label': 'B', 'after_recovery': True, 'commit_to_client_ns': 15_000_000})
    emit({
        'event': 'ms146_recovery', 'arm': arm, 'pair': pair, 'cut': 31,
        'completed_before_d1': True, 'd1_headroom_ns': 500_000_000, 'post_drain_wal_ids': 10,
        'activation_work': 20_000_000,
        'inspect_stale_ns': 100_000_000, 'offline_drain_ns': 150_000_000,
        'age_wait_ns': 1_200_000_000, 'resume_ns': 500_000_000,
        'inspect_plus_resume_ns': 600_000_000, 'total_ex_age_wait_ns': 750_000_000,
    })
    m('recovery_end', 3, 75, 10000, 4)
    m('idle_start', 3, 75, 10000, 4)
    m('idle_end', 3, 80, 10000, 4)
    m('work_start', 3, 80, 10000, 4, segment=2)
    for i in (2, 3):
        label = ms146_report.WINDOW_LABELS[3][i][0]
        exp_s, exp_q4 = ms146_report.expected_bags_for_cut(arm, label)
        if bad_bag and i == 2:
            exp_q4 = []
        emit({'event': 'ms146_transaction', 'arm': arm, 'pair': pair, 'window': 3, 'index': i, 'label': label, 'cut': 30 + i, 'schedule_miss_ns': 1_000_000, 'commit_to_read_ns': 10_000_000, 'sales_bag': exp_s, 'q4_bag': exp_q4})
        emit({'event': 'ms145_applied', 'client_bag_verified': True})
        emit({'event': 'ms145_unit_bytes', 'encoded_json_bytes': 100})
        emit({'event': 'ms145_signed_page', 'interrupted': False})
        emit({'event': 'ms145_control', 'operation': 'ack', 'success': True})
        emit({'event': 'ms146_delivery', 'arm': arm, 'pair': pair, 'window': 3, 'index': i, 'label': label, 'commit_to_client_ns': 15_000_000})
        if i == 2:
            emit({'event': 'ms146_first_cold_update', 'commit_to_read_ns': 12_000_000})
        tel('transaction', (i - 1) * 1500, (i - 1) * 2000, i - 1, (i - 1) * 1500, (i - 1) * 1500, i - 1)
    m('work_end', 3, 85, 11500, 5, segment=2)
    m('drain_start', 3, 85, 11500, 5)
    emit({'event': 'ms140_economics_reclamation', 'window': 3, 'inventory_start': w2_inv, 'retired_frontier': [], 'reclaimed_wal': w3_wals, 'previous_wal': [], 'written_wal': w3_wals})
    emit({'event': 'ms140_economics_references', 'window': 3, 'inventory': w3_inv, 'protected': list(w3_inv), 'unreferenced': {}, 'eligible_ssts': {}, 'delete_attempts_still_present': [], 'l0': [], 'compacted': [{'id': 0, 'sst_views': [{'sst': {'id': '01C'}}]}]})
    m('drain_end', 3, 95, 12000, 5)
    emit({'event': 'ms140_economics_debt', 'window': 3, 'objects': 1, 'bytes': 1000})
    emit({'event': 'ms146_window', 'arm': arm, 'pair': pair, 'window': 3, 'inventory_after': w3_inv})
    emit({'event': 'ms145_control', 'operation': 'cancel', 'success': True})
    tel('post_cancel', 3000, 4000, 2, 6000, 6000, 4)
    lines.append('exit resume manual peak_rss_bytes 36000000 cpu_s 0.7 elapsed_s 10.0')
    m('close', 3, 100, 12000, 5)
    emit({'event': 'ms146_postgres_comparator', 'matched_10': {'tx_ms': {'median': 0.1}, 'recompute_ms': {'median': 0.3}}})
    emit({'event': 'ms146_complete', 'arm': arm, 'pair': pair})
    all_wals = w1_wals + w2_wals + w3_wals
    emit({
        'event': 'ms140_store_close',
        'truncated': truncated,
        'stats': _ops(100, 12000),
        'mutations': [
            {'method': 'PUT', 'outcome': 'response', 'status': 200, 'keys': [k]}
            for k in all_wals
        ] + [
            {'method': 'DELETE', 'outcome': 'response', 'delivery': 'delivered', 'status': 204, 'keys': [k], 'before': {k: 100}, 'after': {k: None}}
            for k in all_wals + ['ms146-v1/b/compacted/01A.sst']
        ],
    })
    emit({'event': 'silo_teardown', 'removed': True})
    emit({'event': 'silo_stop', 'returncode': 0})
    emit({'event': 'silo_network_teardown', 'removed': True})
    if not skip_cleanup:
        emit({'event': 'cleanup_verified'})
    emit({'event': 'ms146_case_complete', 'case': case, 'arm': arm, 'pair': pair})
    return lines


class Ms146ReportTests(unittest.TestCase):
    def _write_trace(self, tmp, **overrides):
        lines = []
        for idx, (arm, pair) in enumerate(ms146_report.EXPECTED_SCHEDULE):
            kw = overrides if idx == 0 else {}
            lines.extend(_make_case_lines(arm, pair, **kw))
        path = Path(tmp) / 'trace.jsonl'
        path.write_text('\n'.join(lines) + '\n', encoding='utf-8')
        return path

    def test_valid_6_fixture_trace_reduces_cleanly_with_baseline_and_provenance(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._write_trace(tmp)
            result = ms146_report.reduce_trace(path, ms146_report.ROOT / 'evidence' / 'ms145' / 'report.json')
            self.assertTrue(result['observed'], result['issues'])
            self.assertEqual(result['provenance']['postgresql_version'], '180007')
            self.assertGreater(result['pair_comparisons']['proxy_peak_objects']['large_median'], 0)
            self.assertGreater(result['pair_comparisons']['worker_exit_peak_rss_bytes']['large_median'], 0)
            self.assertEqual(result['pair_comparisons']['copied_images_median']['large_median'], 0)
            self.assertEqual(result['pair_comparisons']['staged_row_clones_median']['large_median'], 3)
            self.assertEqual(result['pair_comparisons']['head_serialized_bytes']['median_delta'], 0)
            self.assertEqual(result['pair_comparisons']['control_serialized_bytes_work']['median_delta'], 0)
            # Non-empty comparison against actual evidence/ms145/report.json
            comp = result['ms145_baseline_comparison']
            self.assertIn('head_serialized_bytes', comp)
            self.assertIsNotNone(comp['head_serialized_bytes']['ms145_large_median'])
            self.assertIsNotNone(comp['head_serialized_bytes']['ms145_ratio'])

    def test_negative_controls_fail_closed(self):
        for flag in ('bad_copied', 'bad_bag', 'bad_lateness', 'truncated', 'skip_cleanup'):
            with tempfile.TemporaryDirectory() as tmp:
                path = self._write_trace(tmp, **{flag: True})
                result = ms146_report.reduce_trace(path)
                self.assertFalse(result['observed'], f'{flag} should fail closed')

    def test_stage_b_boundary_positive_and_negative_controls(self):
        def sb_fixture(wal_objs=0, guard='snapshot count'):
            return [
                json.dumps({
                    'event': 'fixture_start',
                    'revision': '837bd9ffba3b4cedbcbf46327c993d57e27ddc8a',
                    'binary_sha256': 'a' * 64,
                    'image': 'pgsty/silo@sha256:' + 'b' * 64,
                    'daemon_id': 'daemon-test',
                }),
                json.dumps({
                    'event': 'fixture_pin',
                    'source_revision': '837bd9ffba3b4cedbcbf46327c993d57e27ddc8a',
                    'source_tree_sha256': 'c' * 64,
                    'binary_sha256': 'a' * 64,
                    'postgresql_version': '180007',
                    'postgresql_settings_sha256': 'd' * 64,
                    'starting_inventory': {},
                }),
                json.dumps({
                    'event': 'ms146_stage_b_boundary',
                    'attempted_seed_rows': 33,
                    'exit_code': 1,
                    'refusal_guard': guard,
                    'bucket_objects_after_refusal': 7,
                    'wal_fence_objects_after_refusal': 1,
                    'nonempty_wal_objects_after_refusal': wal_objs,
                    'wal_bytes_after_refusal': wal_objs * 128,
                    'compacted_objects_after_refusal': 0,
                }),
                json.dumps({'event': 'cleanup_verified'}),
            ]

        with tempfile.TemporaryDirectory() as tmp:
            path = self._write_trace(tmp)
            base_text = path.read_text(encoding='utf-8')
            # Positive: 2 manifest/compactions metadata objects, 0 WAL/compacted objects, valid guard.
            pos = Path(tmp) / 'pos.jsonl'
            pos.write_text(base_text + '\n'.join(sb_fixture()) + '\n', encoding='utf-8')
            res = ms146_report.reduce_trace(pos, ms146_report.ROOT / 'evidence' / 'ms145' / 'report.json')
            self.assertTrue(res['observed'], res['issues'])
            self.assertTrue(res['stage_b_boundary']['verified'])

            # Negative 1: committed WAL object on refusal fails closed.
            neg_wal = Path(tmp) / 'neg_wal.jsonl'
            neg_wal.write_text(base_text + '\n'.join(sb_fixture(wal_objs=1)) + '\n', encoding='utf-8')
            res_wal = ms146_report.reduce_trace(neg_wal)
            self.assertFalse(res_wal['observed'])
            self.assertFalse(res_wal['stage_b_boundary']['verified'])

            # Negative 2: unknown refusal guard fails closed.
            neg_guard = Path(tmp) / 'neg_guard.jsonl'
            neg_guard.write_text(base_text + '\n'.join(sb_fixture(guard=None)) + '\n', encoding='utf-8')
            res_guard = ms146_report.reduce_trace(neg_guard)
            self.assertFalse(res_guard['observed'])
            self.assertFalse(res_guard['stage_b_boundary']['verified'])


if __name__ == '__main__':
    unittest.main()
