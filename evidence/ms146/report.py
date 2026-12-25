"""Deterministic sanitized evidence reducer for MS-146 Stage A & Stage B boundary screening."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import statistics

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location('ms145_report', ROOT / 'evidence' / 'ms145' / 'report.py')
ms145_report = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ms145_report)

EXPECTED_SCHEDULE = ms145_report.EXPECTED_SCHEDULE
EXPECTED_CASES = ms145_report.EXPECTED_CASES
WINDOW_OFFSETS = ms145_report.WINDOW_OFFSETS
WINDOW_LABELS = ms145_report.WINDOW_LABELS
MAX_SCHEDULE_LATENESS_NS = ms145_report.MAX_SCHEDULE_LATENESS_NS
COLD_INSPECT_DEADLINE_NS = ms145_report.COLD_INSPECT_DEADLINE_NS
SETTLED_OBJECT_LIMIT = ms145_report.SETTLED_OBJECT_LIMIT
SETTLED_BYTE_LIMIT = ms145_report.SETTLED_BYTE_LIMIT
LOW_709_WAL_LIMIT = ms145_report.LOW_709_WAL_LIMIT
ACTIVATION_WORK_LIMIT = ms145_report.ACTIVATION_WORK_LIMIT
DELTA_ROWS = ms145_report.DELTA_ROWS
expected_bags_for_cut = ms145_report.expected_bags_for_cut
RSS_CEILING_BYTES = 384 << 20


def _compute_ms146_phases(rows, need):
    measures = [r for r in rows if r['event'] == 'ms146_measure']

    def find_measure(phase, window, segment=None):
        found = [
            r for r in measures
            if r.get('phase') == phase
            and r.get('window') == window
            and r.get('segment') == segment
        ]
        return found[0] if len(found) == 1 else None

    phase_pairs = {
        'warmup': [(find_measure('warmup_start', 0), find_measure('warmup_end', 0))],
        'work': [
            (find_measure('work_start', 1), find_measure('work_end', 1)),
            (find_measure('work_start', 2), find_measure('work_end', 2)),
            (find_measure('work_start', 3, segment=1), find_measure('work_end', 3, segment=1)),
            (find_measure('work_start', 3, segment=2), find_measure('work_end', 3, segment=2)),
        ],
        'drain': [
            (find_measure('drain_start', 1), find_measure('drain_end', 1)),
            (find_measure('drain_start', 2), find_measure('drain_end', 2)),
            (find_measure('drain_start', 3), find_measure('drain_end', 3)),
        ],
        'recovery': [(find_measure('recovery_start', 3), find_measure('recovery_end', 3))],
        'idle': [
            (find_measure('idle_start', 1), find_measure('idle_end', 1)),
            (find_measure('idle_start', 2), find_measure('idle_end', 2)),
            (find_measure('idle_start', 3), find_measure('idle_end', 3)),
        ],
    }

    phases = {}
    work_worker_cpu = 0.0
    for name, pairs in phase_pairs.items():
        acc = ms145_report._empty_proxy_delta()
        for start_m, end_m in pairs:
            need(start_m is not None and end_m is not None, f'missing {name} phase boundary')
            if start_m is None or end_m is None:
                continue
            delta = ms145_report._subtract_proxy_counters(
                start_m.get('object_counters'),
                end_m.get('object_counters'),
            )
            need(delta is not None, f'invalid {name} proxy counters')
            if delta is not None:
                ms145_report._add_proxy_delta(acc, delta)
            if name == 'work':
                cpu_delta = ms145_report._worker_cpu_delta(start_m, end_m)
                need(cpu_delta is not None, 'invalid work worker CPU delta')
                if cpu_delta is not None:
                    work_worker_cpu += cpu_delta
        phases[name] = acc

    close_m = find_measure('close', 3)
    warmup_m = find_measure('warmup_start', 0)
    need(close_m is not None and warmup_m is not None, 'missing close/warmup_start boundary')
    total_proxy = None
    if close_m is not None and warmup_m is not None:
        total_proxy = ms145_report._subtract_proxy_counters(
            warmup_m.get('object_counters'),
            close_m.get('object_counters'),
        )
        need(total_proxy is not None, 'invalid total proxy counters')
    return phases, total_proxy, work_worker_cpu


def _reduce_case(case_name, arm, pair, rows):
    issues = []

    def need(cond, msg):
        if not cond:
            issues.append(msg)

    txs = [r for r in rows if r['event'] == 'ms146_transaction']
    dels = [r for r in rows if r['event'] == 'ms146_delivery']
    recs = [r for r in rows if r['event'] == 'ms146_recovery']
    warmups = [r for r in rows if r['event'] == 'ms146_warmup']
    tels = [r for r in rows if r['event'] == 'ms146_telemetry']
    completes = [r for r in rows if r['event'] == 'ms146_complete']
    first_colds = [r for r in rows if r['event'] == 'ms146_first_cold_update']
    pg_comps = [r for r in rows if r['event'] == 'ms146_postgres_comparator']
    refs = [r for r in rows if r['event'] == 'ms140_economics_references']
    exits = [r for r in rows if r['event'] == 'exit']

    need(len(txs) == 12, f'expected 12 transactions, got {len(txs)}')
    need(len(dels) == 12, f'expected 12 deliveries, got {len(dels)}')
    need(len(recs) == 1, f'expected 1 recovery event, got {len(recs)}')
    need(len(warmups) == 1, f'expected 1 warmup event, got {len(warmups)}')
    need(len(completes) == 1, f'expected 1 complete event, got {len(completes)}')
    need(len(first_colds) == 1, f'expected 1 first_cold_update event, got {len(first_colds)}')
    need(len(pg_comps) == 1, f'expected 1 postgres comparator, got {len(pg_comps)}')
    need(len(refs) == 3, f'expected 3 settled references, got {len(refs)}')

    max_miss_ns = 0
    commit_to_read_ms = []
    matched_commit_to_read_ms = []
    for item in txs:
        miss = item.get('schedule_miss_ns')
        need(ms145_report.nonnegative_int(miss) and miss <= MAX_SCHEDULE_LATENESS_NS, 'schedule lateness exceeded')
        if ms145_report.nonnegative_int(miss):
            max_miss_ns = max(max_miss_ns, miss)
        exp_sales, exp_q4 = ms145_report.expected_bags_for_cut(arm, item['label'])
        need(item.get('sales_bag') == exp_sales, f"sales bag mismatch at {item['label']}")
        need(item.get('q4_bag') == exp_q4, f"q4 bag mismatch at {item['label']}")
        ctr = item.get('commit_to_read_ns')
        need(ms145_report.nonnegative_int(ctr), 'invalid commit_to_read_ns')
        if ms145_report.nonnegative_int(ctr):
            commit_to_read_ms.append(ctr / 1_000_000.0)
            if item['label'] in ('A', 'B'):
                matched_commit_to_read_ms.append(ctr / 1_000_000.0)

    commit_to_client_ms = []
    for item in dels:
        ctc = item.get('commit_to_client_ns')
        need(ms145_report.nonnegative_int(ctc), 'invalid commit_to_client_ns')
        if ms145_report.nonnegative_int(ctc):
            commit_to_client_ms.append(ctc / 1_000_000.0)

    # Sum head_serialized_bytes, data_put_bytes, control_serialized_bytes, control_put_bytes across pre-kill & post-resume workers.
    pre_kill_tels = [t for t in tels if t.get('phase') == 'pre_kill']
    final_tels = [t for t in tels if t.get('phase') == 'post_cancel']
    warmup_tels = [t for t in tels if t.get('phase') == 'warmup']
    tx_tels = [t for t in tels if t.get('phase') == 'transaction']
    need(len(pre_kill_tels) == 1 and len(final_tels) == 1 and len(warmup_tels) == 1, 'missing telemetry anchors')

    # Data commits (12 cuts across restart): pre_kill minus warmup (10 cuts) + post_cancel (2 cuts after restart).
    # Control commits (across restart): pre_kill minus warmup (work-phase controls before kill) + post_cancel (work-phase controls after restart).
    # Also track total-lifecycle (including warmup) values separately for full transparency.
    head_bytes_12 = None
    data_put_bytes_12 = None
    control_head_work = None
    control_put_work = None
    control_head_total = None
    control_put_total = None
    if len(pre_kill_tels) == 1 and len(final_tels) == 1 and len(warmup_tels) == 1:
        pk, fn, wm = pre_kill_tels[0], final_tels[0], warmup_tels[0]
        head_bytes_12 = (pk['head_serialized_bytes'] - wm['head_serialized_bytes']) + fn['head_serialized_bytes']
        data_put_bytes_12 = (pk['data_put_bytes'] - wm['data_put_bytes']) + fn['data_put_bytes']
        control_head_work = (pk['control_serialized_bytes'] - wm['control_serialized_bytes']) + fn['control_serialized_bytes']
        control_put_work = (pk['control_put_bytes'] - wm['control_put_bytes']) + fn['control_put_bytes']
        control_head_total = pk['control_serialized_bytes'] + fn['control_serialized_bytes']
        control_put_total = pk['control_put_bytes'] + fn['control_put_bytes']
        need(
            (pk['data_commits'] - wm['data_commits']) + fn['data_commits'] == 12,
            'expected 12 data commits across restart',
        )

    copied_images_vals = []
    staged_clones_vals = []
    affected_vals = []
    probes_vals = []
    visits_vals = []
    for t in tx_tels + pre_kill_tels:
        sa = t.get('status_access')
        if type(sa) is dict and all(k in sa for k in ('affected_keys', 'probes', 'visits', 'copied_images', 'staged_row_clones')):
            copied_images_vals.append(sa['copied_images'])
            staged_clones_vals.append(sa['staged_row_clones'])
            affected_vals.append(sa['affected_keys'])
            probes_vals.append(sa['probes'])
            visits_vals.append(sa['visits'])
    need(len(copied_images_vals) == 11, f'expected 11 view access samples, got {len(copied_images_vals)}')
    need(all(v == 0 for v in copied_images_vals), f'expected zero copied_images, got {copied_images_vals}')

    phases, total_proxy, work_worker_cpu = _compute_ms146_phases(rows, need)

    settled_objects = [len(r['inventory']) for r in refs]
    settled_bytes = [sum(r['inventory'].values()) for r in refs]
    need(all(o < SETTLED_OBJECT_LIMIT for o in settled_objects), f'settled objects exceeded limit: {settled_objects}')
    need(all(b < SETTLED_BYTE_LIMIT for b in settled_bytes), f'settled bytes exceeded limit: {settled_bytes}')

    proxy_peak_bytes = 0
    proxy_peak_objects = 0
    for m in rows:
        if m['event'] == 'ms146_measure' and type(m.get('object_counters')) is dict:
            proxy_peak_bytes = max(proxy_peak_bytes, m['object_counters'].get('peak_bytes', 0))
            proxy_peak_objects = max(proxy_peak_objects, m['object_counters'].get('peak_objects', 0))

    worker_peak_rss = 0
    worker_exit_cpu = 0.0
    for ex in exits:
        rss = ex.get('peak_rss_bytes', 0)
        if ms145_report.nonnegative_int(rss):
            worker_peak_rss = max(worker_peak_rss, rss)
        cpu = ex.get('cpu_seconds', 0.0)
        if ms145_report.number(cpu):
            worker_exit_cpu += cpu
    need(worker_peak_rss < RSS_CEILING_BYTES, f'worker RSS {worker_peak_rss} exceeded 384 MiB')

    rec = recs[0] if recs else {}
    need(rec.get('completed_before_d1') is True, 'recovery missed D1 deadline')
    need(
        ms145_report.nonnegative_int(rec.get('activation_work')) and rec['activation_work'] < ACTIVATION_WORK_LIMIT,
        'activation_work exceeded limit',
    )

    wm_ev = warmups[0] if warmups else {}
    fc_ev = first_colds[0] if first_colds else {}
    pg_ev = pg_comps[0] if pg_comps else {}

    return {
        'case': case_name,
        'arm': arm,
        'pair': pair,
        'observed': len(issues) == 0,
        'issues': issues,
        'max_schedule_miss_ms': max_miss_ns / 1_000_000.0,
        'affected_keys_median': statistics.median(affected_vals) if affected_vals else None,
        'probes_median': statistics.median(probes_vals) if probes_vals else None,
        'visits_median': statistics.median(visits_vals) if visits_vals else None,
        'copied_images_median': statistics.median(copied_images_vals) if copied_images_vals else None,
        'copied_images_max': max(copied_images_vals) if copied_images_vals else None,
        'staged_row_clones_median': statistics.median(staged_clones_vals) if staged_clones_vals else None,
        'staged_row_clones_max': max(staged_clones_vals) if staged_clones_vals else None,
        'commit_to_read_ms_median': statistics.median(commit_to_read_ms) if commit_to_read_ms else None,
        'matched_commit_to_read_ms_median': statistics.median(matched_commit_to_read_ms) if matched_commit_to_read_ms else None,
        'commit_to_client_ms_median': statistics.median(commit_to_client_ms) if commit_to_client_ms else None,
        'head_serialized_bytes': head_bytes_12,
        'data_put_bytes': data_put_bytes_12,
        'control_serialized_bytes_work': control_head_work,
        'control_put_bytes_work': control_put_work,
        'control_serialized_bytes_total': control_head_total,
        'control_put_bytes_total': control_put_total,
        'work_put_bytes': phases['work']['put_request_bytes'],
        'total_put_bytes': total_proxy['put_request_bytes'] if total_proxy else None,
        'total_proxy_requests': total_proxy['requests'] if total_proxy else None,
        'work_proxy_requests': phases['work']['requests'],
        'drain_proxy_requests': phases['drain']['requests'],
        'recovery_proxy_requests': phases['recovery']['requests'],
        'idle_proxy_requests': phases['idle']['requests'],
        'warmup_proxy_requests': phases['warmup']['requests'],
        'proxy_peak_bytes': proxy_peak_bytes,
        'proxy_peak_objects': proxy_peak_objects,
        'settled_objects_max': max(settled_objects) if settled_objects else None,
        'settled_bytes_max': max(settled_bytes) if settled_bytes else None,
        'activation_work': rec.get('activation_work'),
        'inspect_stale_ms': rec.get('inspect_stale_ns', 0) / 1_000_000.0,
        'offline_drain_ms': rec.get('offline_drain_ns', 0) / 1_000_000.0,
        'age_wait_ms': rec.get('age_wait_ns', 0) / 1_000_000.0,
        'resume_ms': rec.get('resume_ns', 0) / 1_000_000.0,
        'inspect_plus_resume_ms': rec.get('inspect_plus_resume_ns', 0) / 1_000_000.0,
        'total_ex_age_wait_ms': rec.get('total_ex_age_wait_ns', 0) / 1_000_000.0,
        'first_cold_update_ms': fc_ev.get('commit_to_read_ns', 0) / 1_000_000.0,
        'init_ready_ms': wm_ev.get('init_ready_ns', 0) / 1_000_000.0,
        'scan_build_ms': wm_ev.get('scan_build_ns', 0) / 1_000_000.0,
        'indexed_replace_ms': wm_ev.get('indexed_replace_ns', 0) / 1_000_000.0,
        'initial_snapshot_ms': wm_ev.get('initial_snapshot_ns', 0) / 1_000_000.0,
        'work_worker_cpu_s': work_worker_cpu,
        'worker_exit_cpu_seconds': worker_exit_cpu,
        'worker_exit_peak_rss_bytes': worker_peak_rss,
        'pg_matched_tx_ms': pg_ev.get('matched_10', {}).get('tx_ms', {}).get('median'),
        'pg_matched_recompute_ms': pg_ev.get('matched_10', {}).get('recompute_ms', {}).get('median'),
    }


def _summarize_metric(cases_by_arm_pair, key):
    small_vals = [cases_by_arm_pair[('small', p)][key] for p in (0, 1, 2)]
    large_vals = [cases_by_arm_pair[('large', p)][key] for p in (0, 1, 2)]
    deltas = [l - s for s, l in zip(small_vals, large_vals)]
    sm, lm = statistics.median(small_vals), statistics.median(large_vals)
    ratio = (lm / sm) if sm else (1.0 if lm == 0 else None)
    return {
        'small_median': sm,
        'large_median': lm,
        'median_delta': statistics.median(deltas),
        'min_delta': min(deltas),
        'max_delta': max(deltas),
        'ratio': ratio,
        'delta_per_row': statistics.median(deltas) / DELTA_ROWS,
    }


def reduce_trace(trace_path, ms145_report_path=None):
    raw = Path(trace_path).read_bytes()
    trace_sha256 = hashlib.sha256(raw).hexdigest()
    lines = [json.loads(line) for line in raw.decode('utf-8').splitlines() if line.strip()]

    cases_rows = {}
    current_case = None
    stage_b_boundary = None
    provenance = {}
    for row in lines:
        ev = row.get('event')
        if ev == 'ms146_stage_b_boundary':
            stage_b_boundary = {k: v for k, v in row.items() if k != 'event'}
            continue
        if ev == 'ms146_case':
            current_case = row['case']
            cases_rows[current_case] = (row['arm'], row['pair'], [row])
            continue
        if ev == 'ms146_case_complete':
            current_case = None
            continue
        if current_case is not None:
            cases_rows[current_case][2].append(row)
            if ev == 'fixture' and not provenance:
                for k in ('source_revision', 'source_tree_sha256', 'binary_sha256', 'docker_daemon', 'silo_image', 'postgres_version', 'postgres_settings_sha256'):
                    if k in row:
                        provenance[k] = row[k]

    campaign_issues = []
    if list(cases_rows.keys()) != EXPECTED_CASES:
        campaign_issues.append(f'unexpected schedule: {list(cases_rows.keys())}')

    reduced_cases = {}
    by_arm_pair = {}
    for case_name, (arm, pair, rows) in cases_rows.items():
        rc = _reduce_case(case_name, arm, pair, rows)
        reduced_cases[case_name] = rc
        by_arm_pair[(arm, pair)] = rc
        if not rc['observed']:
            campaign_issues.append(f"{case_name}: {'; '.join(rc['issues'])}")

    metrics = [
        'affected_keys_median', 'probes_median', 'visits_median',
        'copied_images_median', 'copied_images_max',
        'staged_row_clones_median', 'staged_row_clones_max',
        'commit_to_read_ms_median', 'matched_commit_to_read_ms_median', 'commit_to_client_ms_median',
        'head_serialized_bytes', 'data_put_bytes',
        'control_serialized_bytes_work', 'control_put_bytes_work',
        'control_serialized_bytes_total', 'control_put_bytes_total',
        'work_put_bytes', 'total_put_bytes',
        'proxy_peak_bytes', 'proxy_peak_objects',
        'settled_bytes_max', 'settled_objects_max',
        'total_proxy_requests', 'work_proxy_requests', 'drain_proxy_requests',
        'recovery_proxy_requests', 'idle_proxy_requests', 'warmup_proxy_requests',
        'activation_work', 'inspect_plus_resume_ms', 'inspect_stale_ms', 'offline_drain_ms',
        'age_wait_ms', 'resume_ms', 'total_ex_age_wait_ms', 'first_cold_update_ms',
        'init_ready_ms', 'scan_build_ms', 'indexed_replace_ms', 'initial_snapshot_ms',
        'work_worker_cpu_s', 'worker_exit_cpu_seconds', 'worker_exit_peak_rss_bytes',
        'pg_matched_tx_ms', 'pg_matched_recompute_ms',
    ]
    summary = {}
    if len(by_arm_pair) == 6 and not campaign_issues:
        for k in metrics:
            summary[k] = _summarize_metric(by_arm_pair, k)

    baseline_comparison = None
    if ms145_report_path and Path(ms145_report_path).is_file() and summary:
        ms145_data = json.loads(Path(ms145_report_path).read_text(encoding='utf-8'))
        b = ms145_data.get('summary', {}).get('metrics', {})
        if not b:
            b = ms145_data.get('paired_summary', {})
        baseline_comparison = {}
        for k_146, k_145 in (
            ('copied_images_median', 'copied_images_median'),
            ('head_serialized_bytes', 'head_serialized_bytes'),
            ('work_put_bytes', 'work_put_bytes'),
            ('total_put_bytes', 'total_put_bytes'),
            ('proxy_peak_bytes', 'proxy_peak_bytes'),
            ('settled_bytes_max', 'settled_bytes_max'),
            ('activation_work', 'activation_work'),
        ):
            if k_145 in b:
                baseline_comparison[k_146] = {
                    'ms145_small_median': b[k_145].get('small_median'),
                    'ms145_large_median': b[k_145].get('large_median'),
                    'ms145_ratio': b[k_145].get('ratio'),
                    'ms146_small_median': summary[k_146]['small_median'],
                    'ms146_large_median': summary[k_146]['large_median'],
                    'ms146_ratio': summary[k_146]['ratio'],
                }

    return {
        'campaign': 'ms146',
        'format': 'ms146-v1',
        'trace_sha256': trace_sha256,
        'trace_lines': len(lines),
        'trace_bytes': len(raw),
        'provenance': provenance,
        'observed': len(campaign_issues) == 0,
        'issues': campaign_issues,
        'cases': reduced_cases,
        'paired_summary': summary,
        'ms145_baseline_comparison': baseline_comparison,
        'stage_b_boundary': stage_b_boundary,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('trace', type=Path)
    parser.add_argument('--ms145-report', type=Path, default=ROOT / 'evidence' / 'ms145' / 'report.json')
    parser.add_argument('--json-out', type=Path, required=True)
    args = parser.parse_args(argv)
    result = reduce_trace(args.trace, args.ms145_report)
    args.json_out.write_text(json.dumps(result, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    if not result['observed']:
        raise SystemExit(f"MS-146 trace validation failed: {result['issues']}")


if __name__ == '__main__':
    main()
