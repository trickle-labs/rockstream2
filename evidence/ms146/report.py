"""Deterministic sanitized evidence reducer for MS-146 Stage A & Stage B boundary screening."""
import argparse
from collections import Counter
import importlib.util
import json
from pathlib import Path
import statistics
import sys

sys.dont_write_bytecode = True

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
ZERO_COUNTERS = {
    'operations': {
        op: {'requests': 0, 'request_bytes': 0, 'response_bytes': 0}
        for op in ms145_report.PROXY_OPS
    }
}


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
    need(close_m is not None, 'missing close boundary')
    total_proxy = None
    if close_m is not None:
        # Compute from zero_counters to close, matching MS-145's exact baseline convention.
        total_proxy = ms145_report._subtract_proxy_counters(
            ZERO_COUNTERS,
            close_m.get('object_counters'),
        )
        need(total_proxy is not None, 'invalid total proxy counters')
    return phases, total_proxy, work_worker_cpu


def _extract_provenance(rows, need):
    starts = [r for r in rows if r['event'] == 'fixture_start']
    pins = [r for r in rows if r['event'] == 'fixture_pin']
    need(len(starts) == 1 and len(pins) == 1, 'missing fixture_start or fixture_pin')
    if len(starts) != 1 or len(pins) != 1:
        return {}
    st, pin = starts[0], pins[0]
    need(pin.get('postgresql_version') == '180007', f"unexpected postgresql_version {pin.get('postgresql_version')!r}")
    need(pin.get('starting_inventory') == {}, 'non-empty starting_inventory')
    return {
        'source_revision': pin.get('source_revision') or st.get('revision'),
        'source_tree_sha256': pin.get('source_tree_sha256'),
        'binary_sha256': pin.get('binary_sha256') or st.get('binary_sha256'),
        'silo_image': st.get('image'),
        'docker_daemon_id': st.get('daemon_id'),
        'postgresql_version': pin.get('postgresql_version'),
        'postgresql_settings_sha256': pin.get('postgresql_settings_sha256'),
    }


def _reduce_case(case_name, arm, pair, rows):
    issues = []

    def need(cond, msg):
        if not cond:
            issues.append(msg)

    events = Counter(r['event'] for r in rows)
    provenance = _extract_provenance(rows, need)
    need(events['failure'] == 0 and events['reconciliation_required'] == 0, 'failure or reconciliation recorded')

    order = [r['event'] for r in rows]
    required_once = (
        'fixture_start',
        'fixture_pin',
        'ms146_case',
        'ms146_start',
        'ms146_warmup',
        'ms146_recovery',
        'ms146_first_cold_update',
        'ms146_postgres_comparator',
        'ms146_complete',
        'cleanup_verified',
        'ms146_case_complete',
    )
    need(
        all(order.count(e) == 1 for e in required_once)
        and order.index('fixture_start')
        < order.index('fixture_pin')
        < order.index('ms146_case')
        < order.index('ms146_start')
        < order.index('ms146_warmup')
        < order.index('ms146_recovery')
        < order.index('ms146_first_cold_update')
        < order.index('ms146_postgres_comparator')
        < order.index('ms146_complete')
        < order.index('cleanup_verified')
        < order.index('ms146_case_complete'),
        'fixture event ordering invalid',
    )
    teardowns = [r for r in rows if r['event'] == 'silo_teardown']
    net_teardowns = [r for r in rows if r['event'] == 'silo_network_teardown']
    stops = [r for r in rows if r['event'] == 'silo_stop']
    need(
        len(teardowns) == 1 and teardowns[0].get('removed') is True
        and len(net_teardowns) == 1 and net_teardowns[0].get('removed') is True
        and len(stops) == 1 and stops[0].get('returncode') == 0,
        'teardown incomplete',
    )

    closes = [r for r in rows if r['event'] == 'ms140_store_close']
    need(bool(closes) and all(r.get('truncated') is False for r in closes), 'object mutation trace missing or truncated')
    mutations = []
    for close in closes:
        part = close.get('mutations')
        if type(part) is not list:
            need(False, 'mutation records missing')
        else:
            mutations.extend(part)

    measures = [r for r in rows if r['event'] == 'ms146_measure']
    proxy_stats = [r.get('object_counters') for r in measures] + [r.get('stats') for r in closes]
    proxy_stats = [v for v in proxy_stats if type(v) is dict]
    need(bool(proxy_stats), 'proxy statistics missing')
    for stats in proxy_stats:
        budget = stats.get('request_budget')
        valid_budget = type(budget) is dict and all(
            ms145_report.nonnegative_int(budget.get(k)) and budget[k] <= limit
            for k, limit in (('total', 8192), ('product', 8072), ('control', 120), ('cleanup', 32), ('refused', 0))
        )
        need(
            valid_budget
            and budget['total'] == budget['product'] + budget['control']
            and 0 <= budget['control'] - budget['cleanup'] <= 88,
            'request budget exceeded or invalid',
        )
        need(
            all(ms145_report.nonnegative_int(stats.get(k)) for k in ('live_count', 'live_bytes', 'peak_count', 'peak_bytes'))
            and stats['live_count'] <= stats['peak_count'] < 768
            and stats['live_bytes'] <= stats['peak_bytes'] < 48 << 20,
            'physical object or byte ceiling exceeded',
        )
    proxy_peak_objects = max((v['peak_count'] for v in proxy_stats if ms145_report.nonnegative_int(v.get('peak_count'))), default=0)
    proxy_peak_bytes = max((v['peak_bytes'] for v in proxy_stats if ms145_report.nonnegative_int(v.get('peak_bytes'))), default=0)
    need(0 < proxy_peak_objects < 768 and 0 < proxy_peak_bytes < (48 << 20), 'invalid proxy peak stats')

    reclaim_rows = [
        ({**r, 'event': 'ms145_window'} if r['event'] == 'ms146_window' else r)
        for r in rows
    ]
    _reclamation_windows, compaction_observed = ms145_report.check_reclamation(reclaim_rows, mutations, need)
    need(compaction_observed, 'compaction not observed')

    txs = [r for r in rows if r['event'] == 'ms146_transaction']
    dels = [r for r in rows if r['event'] == 'ms146_delivery']
    recs = [r for r in rows if r['event'] == 'ms146_recovery']
    warmups = [r for r in rows if r['event'] == 'ms146_warmup']
    tels = [r for r in rows if r['event'] == 'ms146_telemetry']
    first_colds = [r for r in rows if r['event'] == 'ms146_first_cold_update']
    pg_comps = [r for r in rows if r['event'] == 'ms146_postgres_comparator']
    refs = [r for r in rows if r['event'] == 'ms140_economics_references']
    exits = [r for r in rows if r['event'] == 'worker_exit_sample']

    need(len(txs) == 12, f'expected 12 transactions, got {len(txs)}')
    need(len(dels) == 12, f'expected 12 deliveries, got {len(dels)}')
    need(len(recs) == 1, f'expected 1 recovery event, got {len(recs)}')
    need(len(warmups) == 1, f'expected 1 warmup event, got {len(warmups)}')
    need(len(first_colds) == 1, f'expected 1 first_cold_update event, got {len(first_colds)}')
    need(len(pg_comps) == 1, f'expected 1 postgres comparator, got {len(pg_comps)}')
    need(len(refs) == 3, f'expected 3 settled references, got {len(refs)}')

    # Delivery client & control verification.
    applied = [r for r in rows if r['event'] == 'ms145_applied']
    unit_bytes = [r for r in rows if r['event'] == 'ms145_unit_bytes']
    signed_pages = [r for r in rows if r['event'] == 'ms145_signed_page']
    controls = [r for r in rows if r['event'] == 'ms145_control']
    need(len(applied) == 13 and all(r.get('client_bag_verified') is True for r in applied), 'SQLite client bag verification incomplete')
    need(len(unit_bytes) == 13 and len(signed_pages) == 13 and all(r.get('interrupted') is False for r in signed_pages), 'delivery unit or signed-page evidence incomplete')
    control_counts = Counter((r.get('operation'), r.get('success')) for r in controls)
    need(
        control_counts[('register', True)] == 1
        and control_counts[('ack', True)] == 13
        and control_counts[('renew', True)] == 1
        and control_counts[('cancel', True)] == 1
        and all(success is True for _, success in control_counts),
        'delivery control counts invalid',
    )
    renews = [r for r in controls if r.get('operation') == 'renew']
    w2_tx3 = next((r for r in txs if r.get('window') == 2 and r.get('index') == 3), None)
    w2_drain = next((r for r in measures if r.get('phase') == 'drain_start' and r.get('window') == 2), None)
    need(
        len(renews) == 1 and w2_tx3 is not None and w2_drain is not None
        and rows.index(w2_tx3) < rows.index(renews[0]) < rows.index(w2_drain),
        'renewal did not occur exclusively in Window 2',
    )

    max_miss_ns = 0
    commit_to_read_ms = []
    matched_commit_to_read_ms = []
    for item in txs:
        miss = item.get('schedule_miss_ns')
        need(ms145_report.nonnegative_int(miss) and miss <= MAX_SCHEDULE_LATENESS_NS, 'schedule lateness exceeded')
        if ms145_report.nonnegative_int(miss):
            max_miss_ns = max(max_miss_ns, miss)
        exp_sales, exp_q4 = expected_bags_for_cut(arm, item['label'])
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

    # Window 3 fault-delivery ordering & bounds.
    tx_b = next((r for r in txs if r.get('window') == 3 and r.get('index') == 1), None)
    tx_d1 = next((r for r in txs if r.get('window') == 3 and r.get('index') == 2), None)
    deliv_b = next((r for r in dels if r.get('window') == 3 and r.get('index') == 1), None)
    manual_stops = [r for r in rows if r['event'] == 'manual_stop']
    drain_results = [r for r in rows if r['event'] == 'drain_result']
    rec = recs[0] if recs else {}
    need(
        bool(rec)
        and tx_b is not None and tx_d1 is not None and deliv_b is not None
        and len(manual_stops) >= 1 and len(drain_results) >= 1 and len(exits) >= 2
        and rec.get('cut') == tx_b.get('cut')
        and deliv_b.get('after_recovery') is True
        and rows.index(tx_b) < rows.index(manual_stops[0]) < rows.index(drain_results[0]) < rows.index(deliv_b) < rows.index(rec) < rows.index(tx_d1)
        and ms145_report.number(rec.get('inspect_stale_ns')) and rec['inspect_stale_ns'] <= COLD_INSPECT_DEADLINE_NS
        and rec.get('completed_before_d1') is True
        and ms145_report.nonnegative_int(rec.get('d1_headroom_ns')) and rec['d1_headroom_ns'] > 0
        and ms145_report.nonnegative_int(rec.get('post_drain_wal_ids')) and rec['post_drain_wal_ids'] <= LOW_709_WAL_LIMIT
        and ms145_report.nonnegative_int(rec.get('activation_work')) and rec['activation_work'] < ACTIVATION_WORK_LIMIT,
        'cold recovery fault-delivery or bounds check failed',
    )

    # Telemetry: separate data & control byte counters across restart.
    pre_kill_tels = [t for t in tels if t.get('phase') == 'pre_kill']
    resume_tels = [t for t in tels if t.get('phase') == 'resume']
    final_tels = [t for t in tels if t.get('phase') == 'post_cancel']
    warmup_tels = [t for t in tels if t.get('phase') == 'warmup']
    tx_tels = [t for t in tels if t.get('phase') == 'transaction']
    need(
        len(pre_kill_tels) == 1 and len(resume_tels) == 1 and len(final_tels) == 1
        and len(warmup_tels) == 1 and len(tx_tels) == 11,
        f'telemetry anchor count mismatch (tx={len(tx_tels)}, pre_kill={len(pre_kill_tels)}, resume={len(resume_tels)}, final={len(final_tels)}, warmup={len(warmup_tels)})',
    )

    head_bytes_12 = None
    data_put_bytes_12 = None
    control_head_work = None
    control_put_work = None
    control_head_total = None
    control_put_total = None
    control_commits_work = None
    if len(pre_kill_tels) == 1 and len(resume_tels) == 1 and len(final_tels) == 1 and len(warmup_tels) == 1:
        pk, rs, fn, wm = pre_kill_tels[0], resume_tels[0], final_tels[0], warmup_tels[0]
        need(
            rs['head_serialized_bytes'] == 0 and rs['data_put_bytes'] == 0 and rs['data_commits'] == 0
            and rs['control_serialized_bytes'] == 0 and rs['control_put_bytes'] == 0 and rs['control_commits'] == 0,
            'resume telemetry counters did not reset to zero',
        )
        d_pre = pk['head_serialized_bytes'] - wm['head_serialized_bytes']
        dp_pre = pk['data_put_bytes'] - wm['data_put_bytes']
        dc_pre = pk['data_commits'] - wm['data_commits']
        c_pre = pk['control_serialized_bytes'] - wm['control_serialized_bytes']
        cp_pre = pk['control_put_bytes'] - wm['control_put_bytes']
        cc_pre = pk['control_commits'] - wm['control_commits']
        need(
            all(v >= 0 for v in (d_pre, dp_pre, dc_pre, c_pre, cp_pre, cc_pre))
            and dc_pre + fn['data_commits'] == 12
            and cc_pre + fn['control_commits'] >= 14,
            'invalid or regressing data/control byte deltas across restart',
        )
        head_bytes_12 = d_pre + fn['head_serialized_bytes']
        data_put_bytes_12 = dp_pre + fn['data_put_bytes']
        control_head_work = c_pre + fn['control_serialized_bytes']
        control_put_work = cp_pre + fn['control_put_bytes']
        control_head_total = pk['control_serialized_bytes'] + fn['control_serialized_bytes']
        control_put_total = pk['control_put_bytes'] + fn['control_put_bytes']
        control_commits_work = cc_pre + fn['control_commits']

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
    need(len(copied_images_vals) == 12, f'expected 12 view access samples, got {len(copied_images_vals)}')
    need(all(v == 0 for v in copied_images_vals), f'expected zero copied_images, got {copied_images_vals}')

    phases, total_proxy, work_worker_cpu = _compute_ms146_phases(rows, need)

    settled_objects = [len(r['inventory']) for r in refs]
    settled_bytes = [sum(r['inventory'].values()) for r in refs]
    need(all(o < SETTLED_OBJECT_LIMIT for o in settled_objects), f'settled objects exceeded limit: {settled_objects}')
    need(all(b < SETTLED_BYTE_LIMIT for b in settled_bytes), f'settled bytes exceeded limit: {settled_bytes}')

    worker_peak_rss = max((ex['peak_rss_bytes'] for ex in exits), default=0)
    worker_exit_cpu = sum(ex['cpu_seconds'] for ex in exits)
    need(0 < worker_peak_rss < RSS_CEILING_BYTES and worker_exit_cpu > 0, f'invalid worker RSS/CPU ({worker_peak_rss}, {worker_exit_cpu})')

    wm_ev = warmups[0] if warmups else {}
    fc_ev = first_colds[0] if first_colds else {}
    pg_ev = pg_comps[0] if pg_comps else {}

    return {
        'case': case_name,
        'arm': arm,
        'pair': pair,
        'provenance': provenance,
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
        'control_commits_work': control_commits_work,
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
        'large_over_small_median_ratio': ratio,
        'delta_per_row': statistics.median(deltas) / DELTA_ROWS,
    }


def reduce_trace(trace_path, ms145_report_path=None):
    raw_bytes = Path(trace_path).read_bytes()
    rows, trace_sha256 = ms145_report.load(Path(trace_path))

    # Group fixtures starting at each fixture_start event.
    fixture_groups = []
    current = None
    for row in rows:
        if row['event'] == 'fixture_start':
            if current is not None:
                fixture_groups.append(current)
            current = [row]
        elif current is not None:
            current.append(row)
    if current is not None:
        fixture_groups.append(current)

    stage_a_groups = {}
    stage_b_group = None
    campaign_issues = []
    for grp in fixture_groups:
        case_evs = [r for r in grp if r['event'] == 'ms146_case']
        sb_evs = [r for r in grp if r['event'] == 'ms146_stage_b_boundary']
        if len(case_evs) == 1 and not sb_evs:
            c = case_evs[0]
            stage_a_groups[c['case']] = (c['arm'], c['pair'], grp)
        elif len(sb_evs) == 1 and not case_evs:
            stage_b_group = (sb_evs[0], grp)
        else:
            campaign_issues.append('unclassified fixture group')

    if list(stage_a_groups.keys()) != EXPECTED_CASES:
        campaign_issues.append(f'unexpected schedule: {list(stage_a_groups.keys())}')

    reduced_cases = {}
    by_arm_pair = {}
    provenances = []
    for case_name, (arm, pair, grp) in stage_a_groups.items():
        rc = _reduce_case(case_name, arm, pair, grp)
        prov = rc.pop('provenance')
        if prov:
            provenances.append(prov)
        reduced_cases[case_name] = rc
        by_arm_pair[(arm, pair)] = rc
        if not rc['observed']:
            campaign_issues.append(f"{case_name}: {'; '.join(rc['issues'])}")

    stage_b_boundary = None
    if stage_b_group is not None:
        sb_ev, sb_grp = stage_b_group
        sb_issues = []
        sb_prov = _extract_provenance(sb_grp, lambda c, m: None if c else sb_issues.append(m))
        if sb_prov:
            provenances.append(sb_prov)
        sb_counts = Counter(r['event'] for r in sb_grp)
        if sb_counts['failure'] != 0 or sb_counts['reconciliation_required'] != 0 or sb_counts['cleanup_verified'] != 1:
            sb_issues.append('stage B fixture failure or incomplete cleanup')
        if (sb_ev.get('attempted_seed_rows') != 33
                or not sb_ev.get('exit_code')
                or sb_ev.get('nonempty_wal_objects_after_refusal') != 0
                or sb_ev.get('wal_bytes_after_refusal') != 0
                or sb_ev.get('compacted_objects_after_refusal') != 0
                or sb_ev.get('refusal_guard') not in ('snapshot count', 'source capacity', 'delivery image capacity')):
            sb_issues.append(f'stage B boundary check invalid: {sb_ev!r}')
        if sb_issues:
            campaign_issues.append(f"stage_b_boundary: {'; '.join(sb_issues)}")
        stage_b_boundary = {k: v for k, v in sb_ev.items() if k != 'event'}
        stage_b_boundary['verified'] = len(sb_issues) == 0

    provenance = {}
    if provenances:
        provenance = provenances[0]
        if any(p != provenance for p in provenances[1:]):
            campaign_issues.append('inconsistent provenance across fixtures')
    else:
        campaign_issues.append('missing fixture provenance')

    metrics = [
        'affected_keys_median', 'probes_median', 'visits_median',
        'copied_images_median', 'copied_images_max',
        'staged_row_clones_median', 'staged_row_clones_max',
        'commit_to_read_ms_median', 'matched_commit_to_read_ms_median', 'commit_to_client_ms_median',
        'head_serialized_bytes', 'data_put_bytes',
        'control_serialized_bytes_work', 'control_put_bytes_work', 'control_commits_work',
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
        b = ms145_data.get('pair_comparisons', {})
        baseline_comparison = {}
        for k in (
            'copied_images_median',
            'head_serialized_bytes',
            'work_put_bytes',
            'total_put_bytes',
            'proxy_peak_bytes',
            'settled_bytes_max',
            'activation_work',
        ):
            if k in b:
                baseline_comparison[k] = {
                    'ms145_small_median': b[k].get('small_median'),
                    'ms145_large_median': b[k].get('large_median'),
                    'ms145_ratio': b[k].get('large_over_small_median_ratio'),
                    'ms146_small_median': summary[k]['small_median'],
                    'ms146_large_median': summary[k]['large_median'],
                    'ms146_ratio': summary[k]['large_over_small_median_ratio'],
                }

    return {
        'campaign': 'ms146',
        'format': 'ms146-v1',
        'trace_sha256': trace_sha256,
        'trace_lines': len(raw_bytes.splitlines()),
        'trace_bytes': len(raw_bytes),
        'provenance': provenance,
        'observed': len(campaign_issues) == 0,
        'issues': campaign_issues,
        'cases': reduced_cases,
        'pair_comparisons': summary,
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
