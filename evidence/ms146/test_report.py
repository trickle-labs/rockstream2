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


def _ops(req, put_b=0):
    return {
        'operations': {
            'GET': {'requests': req, 'request_bytes': 0, 'response_bytes': 0},
            'HEAD': {'requests': 0, 'request_bytes': 0, 'response_bytes': 0},
            'LIST': {'requests': 0, 'request_bytes': 0, 'response_bytes': 0},
            'PUT': {'requests': 1 if put_b else 0, 'request_bytes': put_b, 'response_bytes': 0},
            'DELETE': {'requests': 0, 'request_bytes': 0, 'response_bytes': 0},
            'MULTI_DELETE': {'requests': 0, 'request_bytes': 0, 'response_bytes': 0},
        },
        'peak_bytes': 20000,
        'peak_objects': 12,
    }


def _make_case_events(arm, pair, *, bad_copied=False, bad_bag=False, bad_lateness=False):
    case = f'{arm}-{pair}'
    events = [{'event': 'ms146_case', 'case': case, 'arm': arm, 'pair': pair, 'format': 'ms146-v1'}]
    events.append({
        'event': 'ms146_warmup', 'arm': arm, 'pair': pair,
        'init_ready_ns': 100_000_000, 'scan_build_ns': 20_000_000,
        'indexed_replace_ns': 20_000_000, 'initial_snapshot_ns': 30_000_000,
    })

    def m(phase, window, req, put_b, cpu, segment=None):
        ev = {
            'event': 'ms146_measure', 'arm': arm, 'pair': pair, 'phase': phase, 'window': window,
            'object_counters': _ops(req, put_b),
            'process_roles': {'worker': {'pid': 42, 'cpu_time': f'00:00.{cpu:02d}'}},
        }
        if segment is not None:
            ev['segment'] = segment
        events.append(ev)

    m('warmup_start', 0, 0, 0, 0)
    m('warmup_end', 0, 10, 1000, 1)
    m('work_start', 1, 10, 1000, 1)
    m('work_end', 1, 20, 4000, 2)
    m('drain_start', 1, 20, 4000, 2)
    m('drain_end', 1, 30, 4500, 2)
    m('idle_start', 1, 30, 4500, 2)
    m('idle_end', 1, 35, 4500, 2)
    m('work_start', 2, 35, 4500, 2)
    m('work_end', 2, 45, 7500, 3)
    m('drain_start', 2, 45, 7500, 3)
    m('drain_end', 2, 55, 8000, 3)
    m('idle_start', 2, 55, 8000, 3)
    m('idle_end', 2, 60, 8000, 3)
    m('work_start', 3, 60, 8000, 3, segment=1)
    m('work_end', 3, 65, 9500, 4, segment=1)
    m('recovery_start', 3, 65, 9500, 4)
    m('recovery_end', 3, 75, 10000, 4)
    m('idle_start', 3, 75, 10000, 4)
    m('idle_end', 3, 80, 10000, 4)
    m('work_start', 3, 80, 10000, 4, segment=2)
    m('work_end', 3, 85, 11500, 5, segment=2)
    m('drain_start', 3, 85, 11500, 5)
    m('drain_end', 3, 95, 12000, 5)
    m('close', 3, 100, 12000, 5)

    for w in (1, 2, 3):
        for i, (label, _mut) in enumerate(ms146_report.WINDOW_LABELS[w]):
            exp_s, exp_q4 = ms146_report.expected_bags_for_cut(arm, label)
            if bad_bag and w == 3 and i == 2:
                exp_q4 = []
            events.append({
                'event': 'ms146_transaction', 'arm': arm, 'pair': pair, 'window': w, 'index': i,
                'label': label,
                'schedule_miss_ns': 200_000_000 if (bad_lateness and w == 1 and i == 0) else 1_000_000,
                'commit_to_read_ns': 10_000_000,
                'sales_bag': exp_s, 'q4_bag': exp_q4,
            })
            events.append({
                'event': 'ms146_delivery', 'arm': arm, 'pair': pair, 'window': w, 'index': i,
                'label': label, 'commit_to_client_ns': 15_000_000,
            })

    def tel(phase, d_head, d_put, d_cnt, c_head, c_put, c_cnt, copied=0):
        events.append({
            'event': 'ms146_telemetry', 'arm': arm, 'pair': pair, 'phase': phase,
            'head_serialized_bytes': d_head, 'data_put_bytes': d_put, 'data_commits': d_cnt,
            'control_serialized_bytes': c_head, 'control_put_bytes': c_put, 'control_commits': c_cnt,
            'status_access': {
                'affected_keys': 2, 'probes': 14, 'visits': 6,
                'copied_images': copied, 'staged_row_clones': 3,
            },
        })

    tel('warmup', 1500, 2000, 1, 6000, 7000, 5)
    for _ in range(10):
        tel('transaction', 15000, 20000, 10, 18000, 19000, 15, copied=5 if bad_copied else 0)
    tel('pre_kill', 16500, 22000, 11, 20000, 21000, 16)
    tel('post_cancel', 3000, 4000, 2, 4500, 4500, 3)

    events.append({
        'event': 'ms146_recovery', 'arm': arm, 'pair': pair,
        'completed_before_d1': True, 'activation_work': 20_000_000,
        'inspect_stale_ns': 100_000_000, 'offline_drain_ns': 150_000_000,
        'age_wait_ns': 1_200_000_000, 'resume_ns': 500_000_000,
        'inspect_plus_resume_ns': 600_000_000, 'total_ex_age_wait_ns': 750_000_000,
    })
    events.append({'event': 'ms146_first_cold_update', 'commit_to_read_ns': 12_000_000})
    events.append({'event': 'ms146_postgres_comparator', 'matched_10': {'tx_ms': {'median': 0.1}, 'recompute_ms': {'median': 0.3}}})
    for w in (1, 2, 3):
        events.append({'event': 'ms140_economics_references', 'window': w, 'inventory': {f'k{i}': 1000 for i in range(8)}})
    events.append({'event': 'exit', 'peak_rss_bytes': 36_000_000, 'cpu_seconds': 1.2})
    events.append({'event': 'ms146_complete', 'arm': arm, 'pair': pair})
    events.append({'event': 'ms146_case_complete', 'case': case, 'arm': arm, 'pair': pair})
    return events


class Ms146ReportTests(unittest.TestCase):
    def _write_trace(self, tmp, **overrides):
        lines = []
        for idx, (arm, pair) in enumerate(ms146_report.EXPECTED_SCHEDULE):
            kw = overrides if idx == 0 else {}
            lines.extend(_make_case_events(arm, pair, **kw))
        path = Path(tmp) / 'trace.jsonl'
        path.write_text('\n'.join(json.dumps(e) for e in lines) + '\n', encoding='utf-8')
        return path

    def test_valid_6_fixture_trace_reduces_cleanly(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._write_trace(tmp)
            result = ms146_report.reduce_trace(path, ms146_report.ROOT / 'evidence' / 'ms145' / 'report.json')
            self.assertTrue(result['observed'], result['issues'])
            self.assertEqual(result['paired_summary']['copied_images_median']['large_median'], 0)
            self.assertEqual(result['paired_summary']['staged_row_clones_median']['large_median'], 3)
            self.assertEqual(result['paired_summary']['head_serialized_bytes']['median_delta'], 0)
            self.assertEqual(result['paired_summary']['control_serialized_bytes_work']['median_delta'], 0)

    def test_negative_controls_fail_closed(self):
        for flag in ('bad_copied', 'bad_bag', 'bad_lateness'):
            with tempfile.TemporaryDirectory() as tmp:
                path = self._write_trace(tmp, **{flag: True})
                result = ms146_report.reduce_trace(path)
                self.assertFalse(result['observed'], f'{flag} should fail closed')


if __name__ == '__main__':
    unittest.main()
