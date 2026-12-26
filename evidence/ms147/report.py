"""Deterministic sanitized evidence reducer for MS-147 Stage 1/2/3 live campaign."""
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

EXPECTED_SCHEDULE = (
    ('control32', 0),
    ('intermediate256', 0),
    ('target1024', 0),
    ('target1024', 1),
    ('control32', 1),
    ('control32', 2),
    ('target1024', 2),
)
EXPECTED_CASES = [f'{arm}-{pair}' for arm, pair in EXPECTED_SCHEDULE]
ARM_SEED_ROWS = {'control32': 31, 'intermediate256': 255, 'target1024': 1_023}
DELTA_ROWS = 1_023 - 31  # +992 unrelated customers

WINDOW_OFFSETS = ms145_report.WINDOW_OFFSETS
WINDOW_LABELS = ms145_report.WINDOW_LABELS
MAX_SCHEDULE_LATENESS_NS = ms145_report.MAX_SCHEDULE_LATENESS_NS
COLD_INSPECT_DEADLINE_NS = ms145_report.COLD_INSPECT_DEADLINE_NS
SETTLED_OBJECT_LIMIT = ms145_report.SETTLED_OBJECT_LIMIT  # 18
SETTLED_BYTE_LIMIT = ms145_report.SETTLED_BYTE_LIMIT
LOW_709_WAL_LIMIT = ms145_report.LOW_709_WAL_LIMIT
MS147_RECOVERY_WORK_LIMIT = 2_000_000_000
RSS_CEILING_BYTES = 384 << 20
ZERO_COUNTERS = {
    'operations': {
        op: {'requests': 0, 'request_bytes': 0, 'response_bytes': 0}
        for op in ms145_report.PROXY_OPS
    }
}


def _classify_inventory(inv):
    """Break down a settled object inventory into WAL, compacted SST, manifest, compactions, and other."""
    classes = {
        k: {'objects': 0, 'bytes': 0}
        for k in ('wal', 'compacted', 'manifest', 'compactions', 'other')
    }
    for key, size in inv.items():
        if '/wal/' in key:
            cls = 'wal'
        elif '/compacted/' in key:
            cls = 'compacted'
        elif '/manifest/' in key:
            cls = 'manifest'
        elif '/compactions/' in key:
            cls = 'compactions'
        else:
            cls = 'other'
        classes[cls]['objects'] += 1
        classes[cls]['bytes'] += size
    return classes


def _check_fixture_hygiene(rows, need, *, require_store_close=True):
    """Verify zero failures/reconciliations, complete Silo teardown, and proxy/physical bounds."""
    events = Counter(r['event'] for r in rows)
    need(events['failure'] == 0 and events['reconciliation_required'] == 0, 'failure or reconciliation recorded')
    teardowns = [r for r in rows if r['event'] == 'silo_teardown']
    net_teardowns = [r for r in rows if r['event'] == 'silo_network_teardown']
    stops = [r for r in rows if r['event'] == 'silo_stop']
    cleans = [r for r in rows if r['event'] == 'cleanup_verified']
    need(
        len(teardowns) == 1 and teardowns[0].get('removed') is True
        and len(net_teardowns) == 1 and net_teardowns[0].get('removed') is True
        and len(stops) == 1 and stops[0].get('returncode') == 0
        and len(cleans) == 1,
        'teardown or cleanup_verified incomplete',
    )
    closes = [r for r in rows if r['event'] == 'ms140_store_close']
    if require_store_close:
        need(bool(closes) and all(r.get('truncated') is False for r in closes), 'object mutation trace missing or truncated')
        for close in closes:
            stats = close.get('stats')
            need(type(stats) is dict, 'missing close proxy stats')
            if type(stats) is dict:
                _check_proxy_stats_row(stats, need)
    return closes


def _check_proxy_stats_row(stats, need):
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
    need(stats.get('transport_failure_total', 0) == 0, 'transport failure recorded')
    need(stats.get('proxy_error_total', 0) == 0, 'proxy error recorded')


def _compute_phases(rows, need):
    measures = [r for r in rows if r['event'] == 'ms147_measure']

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

    provenance = _extract_provenance(rows, need)
    closes = _check_fixture_hygiene(rows, need, require_store_close=True)

    order = [r['event'] for r in rows]
    required_once = (
        'fixture_start',
        'fixture_pin',
        'ms147_case',
        'ms147_start',
        'ms147_warmup',
        'ms147_recovery',
        'ms147_first_cold_update',
        'ms147_postgres_comparator',
        'ms147_complete',
        'cleanup_verified',
        'ms147_case_complete',
    )
    need(
        all(order.count(e) == 1 for e in required_once)
        and order.index('fixture_start')
        < order.index('fixture_pin')
        < order.index('ms147_case')
        < order.index('ms147_start')
        < order.index('ms147_warmup')
        < order.index('ms147_recovery')
        < order.index('ms147_first_cold_update')
        < order.index('ms147_postgres_comparator')
        < order.index('ms147_complete')
        < order.index('cleanup_verified')
        < order.index('ms147_case_complete'),
        'fixture event ordering invalid',
    )

    mutations = []
    for close in closes:
        part = close.get('mutations')
        if type(part) is not list:
            need(False, 'mutation records missing')
        else:
            mutations.extend(part)

    measures = [r for r in rows if r['event'] == 'ms147_measure']
    proxy_stats = [r.get('object_counters') for r in measures] + [r.get('stats') for r in closes]
    proxy_stats = [v for v in proxy_stats if type(v) is dict]
    need(bool(proxy_stats), 'proxy statistics missing')
    for stats in proxy_stats:
        _check_proxy_stats_row(stats, need)
    proxy_peak_objects = max((v['peak_count'] for v in proxy_stats if ms145_report.nonnegative_int(v.get('peak_count'))), default=0)
    proxy_peak_bytes = max((v['peak_bytes'] for v in proxy_stats if ms145_report.nonnegative_int(v.get('peak_bytes'))), default=0)
    transport_retries = max((v.get('transport_failure_total', 0) for v in proxy_stats), default=0)
    need(0 < proxy_peak_objects < 768 and 0 < proxy_peak_bytes < (48 << 20), 'invalid proxy peak stats')

    reclaim_rows = [
        ({**r, 'event': 'ms145_window'} if r['event'] == 'ms147_window' else r)
        for r in rows
    ]
    _reclamation_windows, compaction_observed = ms145_report.check_reclamation(reclaim_rows, mutations, need)
    need(compaction_observed, 'compaction not observed')

    txs = [r for r in rows if r['event'] == 'ms147_transaction']
    deliveries = [r for r in rows if r['event'] == 'ms147_delivery']
    recs = [r for r in rows if r['event'] == 'ms147_recovery']
    warmups = [r for r in rows if r['event'] == 'ms147_warmup']
    telems = [r for r in rows if r['event'] == 'ms147_telemetry']
    windows = [r for r in rows if r['event'] == 'ms147_window']
    first_colds = [r for r in rows if r['event'] == 'ms147_first_cold_update']
    pg_comps = [r for r in rows if r['event'] == 'ms147_postgres_comparator']
    refs = [r for r in rows if r['event'] == 'ms140_economics_references']
    exits = [r for r in rows if r['event'] == 'worker_exit_sample']

    need(len(txs) == 12, f'expected 12 transactions, got {len(txs)}')
    need(len(deliveries) == 12, f'expected 12 deliveries, got {len(deliveries)}')
    need(len(recs) == 1, f'expected 1 recovery event, got {len(recs)}')
    need(len(warmups) == 1, f'expected 1 warmup event, got {len(warmups)}')
    need(len(windows) == 3, f'expected 3 window events, got {len(windows)}')
    need(len(first_colds) == 1, f'expected 1 first_cold_update event, got {len(first_colds)}')
    need(len(pg_comps) == 1, f'expected 1 postgres comparator, got {len(pg_comps)}')
    need(len(refs) == 3, f'expected 3 settled references, got {len(refs)}')

    # SQLite delivery client & control verification.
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

    seed_rows = ARM_SEED_ROWS[arm]
    warmup = warmups[0] if warmups else {}
    need(warmup.get('seed_images') == seed_rows, f'unexpected seed_images {warmup.get("seed_images")!r}')

    max_miss_ns = 0
    commit_to_read_ms = []
    matched_commit_to_read_ms = []
    for idx, tx in enumerate(txs):
        win = idx // 4 + 1
        win_idx = idx % 4
        expected_label, _expected_mutations = WINDOW_LABELS[win][win_idx]
        need(tx.get('window') == win and tx.get('index') == win_idx and tx.get('label') == expected_label, 'transaction schedule mismatch')
        miss = tx.get('schedule_miss_ns')
        need(ms145_report.nonnegative_int(miss) and miss <= MAX_SCHEDULE_LATENESS_NS, f'schedule lateness exceeded: {miss!r}')
        if ms145_report.nonnegative_int(miss):
            max_miss_ns = max(max_miss_ns, miss)
        expected_imgs = seed_rows + (1 if expected_label == 'D1' else 0)
        need(tx.get('images') == expected_imgs, f'unexpected image count {tx.get("images")!r} at {expected_label}')
        exp_sales, exp_q4 = ms145_report.expected_bags_for_cut('large', expected_label)
        need(tx.get('sales_bag') == exp_sales, f'sales bag mismatch at {expected_label}')
        need(tx.get('q4_bag') == exp_q4, f'q4 bag mismatch at {expected_label}')
        c2r = tx.get('commit_to_read_ns')
        need(ms145_report.nonnegative_int(c2r), 'invalid commit_to_read_ns')
        if ms145_report.nonnegative_int(c2r):
            commit_to_read_ms.append(c2r / 1_000_000.0)
            if expected_label in ('A', 'B'):
                matched_commit_to_read_ms.append(c2r / 1_000_000.0)

    commit_to_client_ms = []
    for d in deliveries:
        c2c = d.get('commit_to_client_ns')
        need(ms145_report.nonnegative_int(c2c), 'invalid commit_to_client_ns')
        if ms145_report.nonnegative_int(c2c):
            commit_to_client_ms.append(c2c / 1_000_000.0)

    # Window 3 fault-delivery ordering & bounds.
    tx_b = next((r for r in txs if r.get('window') == 3 and r.get('index') == 1), None)
    tx_d1 = next((r for r in txs if r.get('window') == 3 and r.get('index') == 2), None)
    deliv_b = next((r for r in deliveries if r.get('window') == 3 and r.get('index') == 1), None)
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
        and ms145_report.nonnegative_int(rec.get('activation_work')) and 0 < rec['activation_work'] < MS147_RECOVERY_WORK_LIMIT,
        'cold recovery fault-delivery or bounds check failed',
    )

    # Telemetry: separate warmup seed bytes from the 12 warm data/control transactions across restart.
    pre_kill_tels = [t for t in telems if t.get('phase') == 'pre_kill']
    resume_tels = [t for t in telems if t.get('phase') == 'resume']
    final_tels = [t for t in telems if t.get('phase') == 'post_cancel']
    warmup_tels = [t for t in telems if t.get('phase') == 'warmup']
    tx_tels = [t for t in telems if t.get('phase') == 'transaction']
    need(
        len(pre_kill_tels) == 1 and len(resume_tels) == 1 and len(final_tels) == 1
        and len(warmup_tels) == 1 and len(tx_tels) == 11,
        f'telemetry anchor count mismatch (tx={len(tx_tels)}, pre_kill={len(pre_kill_tels)}, resume={len(resume_tels)}, final={len(final_tels)}, warmup={len(warmup_tels)})',
    )

    warmup_head_bytes = None
    warmup_data_put_bytes = None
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
        warmup_head_bytes = wm['head_serialized_bytes']
        warmup_data_put_bytes = wm['data_put_bytes']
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

    phases, total_proxy, work_worker_cpu = _compute_phases(rows, need)

    settled_objects = [len(r['inventory']) for r in refs]
    settled_bytes = [sum(r['inventory'].values()) for r in refs]
    settled_by_class = [_classify_inventory(r['inventory']) for r in refs]
    need(all(o < SETTLED_OBJECT_LIMIT for o in settled_objects), f'settled objects exceeded limit: {settled_objects}')
    need(all(b < SETTLED_BYTE_LIMIT for b in settled_bytes), f'settled bytes exceeded limit: {settled_bytes}')

    worker_peak_rss = max((ex['peak_rss_bytes'] for ex in exits), default=0)
    worker_exit_cpu = sum(ex['cpu_seconds'] for ex in exits)
    need(0 < worker_peak_rss < RSS_CEILING_BYTES and worker_exit_cpu > 0, f'invalid worker RSS/CPU ({worker_peak_rss}, {worker_exit_cpu})')

    fc_ev = first_colds[0] if first_colds else {}
    pg_ev = pg_comps[0] if pg_comps else {}
    complete = next((r for r in rows if r['event'] == 'ms147_complete'), {})
    offered_tx = sum(w.get('offered', 0) for w in windows)
    published_tx = sum(w.get('published', 0) for w in windows)
    need(offered_tx == 12 and published_tx == 12, f'expected 12/12 offered/published tx, got {offered_tx}/{published_tx}')
    elapsed_s = round(complete['elapsed_ns'] / 1e9, 3) if isinstance(complete.get('elapsed_ns'), int) else None
    achieved_tx_per_s = round(published_tx / elapsed_s, 4) if elapsed_s and elapsed_s > 0 else None

    return {
        'case': case_name,
        'arm': arm,
        'pair': pair,
        'observed': not issues,
        'issues': issues,
        'provenance': provenance,
        'seed_images': warmup.get('seed_images'),
        'offered_transactions': offered_tx,
        'published_transactions': published_tx,
        'achieved_tx_per_s': achieved_tx_per_s,
        'max_schedule_miss_ms': round(max_miss_ns / 1e6, 3),
        'affected_keys_median': statistics.median(affected_vals) if affected_vals else None,
        'probes_median': statistics.median(probes_vals) if probes_vals else None,
        'visits_median': statistics.median(visits_vals) if visits_vals else None,
        'copied_images_median': statistics.median(copied_images_vals) if copied_images_vals else None,
        'copied_images_max': max(copied_images_vals) if copied_images_vals else None,
        'staged_row_clones_median': statistics.median(staged_clones_vals) if staged_clones_vals else None,
        'staged_row_clones_max': max(staged_clones_vals) if staged_clones_vals else None,
        'warmup_head_serialized_bytes': warmup_head_bytes,
        'warmup_data_put_bytes': warmup_data_put_bytes,
        'head_serialized_bytes': head_bytes_12,
        'data_put_bytes': data_put_bytes_12,
        'control_commits_work': control_commits_work,
        'control_serialized_bytes_work': control_head_work,
        'control_put_bytes_work': control_put_work,
        'control_serialized_bytes_total': control_head_total,
        'control_put_bytes_total': control_put_total,
        'work_put_bytes': phases['work']['put_request_bytes'],
        'total_put_bytes': total_proxy['put_request_bytes'] if total_proxy else None,
        'proxy_operations_work': phases['work']['operations'],
        'proxy_operations_total': total_proxy['operations'] if total_proxy else None,
        'transport_retries': transport_retries,
        'proxy_peak_objects': proxy_peak_objects,
        'proxy_peak_bytes': proxy_peak_bytes,
        'settled_objects_max': max(settled_objects) if settled_objects else None,
        'settled_bytes_max': max(settled_bytes) if settled_bytes else None,
        'settled_by_class_w3': settled_by_class[-1] if settled_by_class else None,
        'total_proxy_requests': total_proxy['requests'] if total_proxy else None,
        'work_proxy_requests': phases['work']['requests'],
        'drain_proxy_requests': phases['drain']['requests'],
        'recovery_proxy_requests': phases['recovery']['requests'],
        'idle_proxy_requests': phases['idle']['requests'],
        'warmup_proxy_requests': phases['warmup']['requests'],
        'commit_to_read_ms_median': round(statistics.median(commit_to_read_ms), 3) if commit_to_read_ms else None,
        'matched_commit_to_read_ms_median': round(statistics.median(matched_commit_to_read_ms), 3) if matched_commit_to_read_ms else None,
        'commit_to_client_ms_median': round(statistics.median(commit_to_client_ms), 3) if commit_to_client_ms else None,
        'init_ready_ms': round(warmup['init_ready_ns'] / 1e6, 3) if isinstance(warmup.get('init_ready_ns'), int) else None,
        'indexed_build1_ms': round(warmup['indexed_build1_ns'] / 1e6, 3) if isinstance(warmup.get('indexed_build1_ns'), int) else None,
        'indexed_replace_ms': round(warmup['indexed_replace_ns'] / 1e6, 3) if isinstance(warmup.get('indexed_replace_ns'), int) else None,
        'initial_snapshot_ms': round(warmup['initial_snapshot_ns'] / 1e6, 3) if isinstance(warmup.get('initial_snapshot_ns'), int) else None,
        'inspect_stale_ms': round(rec['inspect_stale_ns'] / 1e6, 3) if isinstance(rec.get('inspect_stale_ns'), int) else None,
        'offline_drain_ms': round(rec['offline_drain_ns'] / 1e6, 3) if isinstance(rec.get('offline_drain_ns'), int) else None,
        'age_wait_ms': round(rec['age_wait_ns'] / 1e6, 3) if isinstance(rec.get('age_wait_ns'), int) else None,
        'resume_ms': round(rec['resume_ns'] / 1e6, 3) if isinstance(rec.get('resume_ns'), int) else None,
        'inspect_plus_resume_ms': round(rec['inspect_plus_resume_ns'] / 1e6, 3) if isinstance(rec.get('inspect_plus_resume_ns'), int) else None,
        'total_ex_age_wait_ms': round(rec['total_ex_age_wait_ns'] / 1e6, 3) if isinstance(rec.get('total_ex_age_wait_ns'), int) else None,
        'first_cold_update_ms': round(fc_ev['commit_to_read_ns'] / 1e6, 3) if isinstance(fc_ev.get('commit_to_read_ns'), int) else None,
        'activation_work': rec.get('activation_work'),
        'worker_exit_peak_rss_bytes': worker_peak_rss,
        'work_worker_cpu_s': round(work_worker_cpu, 3),
        'worker_exit_cpu_seconds': round(worker_exit_cpu, 3),
        'postgres_comparator_total_ms': round(pg_ev['total_elapsed_ns'] / 1e6, 3) if isinstance(pg_ev.get('total_elapsed_ns'), int) else None,
        'elapsed_s': elapsed_s,
    }


def _reduce_boundary_1025(rows):
    issues = []

    def need(cond, msg):
        if not cond:
            issues.append(msg)

    provenance = _extract_provenance(rows, need)
    _check_fixture_hygiene(rows, need, require_store_close=False)
    evs = [r for r in rows if r['event'] == 'ms147_boundary_1025']
    need(len(evs) == 1, 'missing ms147_boundary_1025 event')
    ev = evs[0] if evs else {}
    need(ev.get('attempted_seed_rows') == 1_025, 'unexpected attempted_seed_rows')
    need(isinstance(ev.get('exit_code'), int) and ev['exit_code'] != 0, 'expected nonzero exit_code')
    need(ev.get('nonempty_wal_objects_after_refusal') == 0, 'nonempty WAL written on 1,025-row refusal')
    need(ev.get('wal_bytes_after_refusal') == 0, 'nonzero WAL bytes written on 1,025-row refusal')
    need(ev.get('compacted_objects_after_refusal') == 0, 'compacted SST written on 1,025-row refusal')
    need(ev.get('refusal_guard') in ('snapshot count', 'source capacity', 'MS-147 seed row capacity'), 'unexpected refusal guard')
    return {
        'observed': not issues,
        'issues': issues,
        'provenance': provenance,
        'attempted_seed_rows': ev.get('attempted_seed_rows'),
        'exit_code': ev.get('exit_code'),
        'refusal_guard': ev.get('refusal_guard'),
        'elapsed_ms': round(ev['elapsed_ns'] / 1e6, 3) if isinstance(ev.get('elapsed_ns'), int) else None,
        'bucket_objects_after_refusal': ev.get('bucket_objects_after_refusal'),
        'wal_fence_objects_after_refusal': ev.get('wal_fence_objects_after_refusal'),
        'nonempty_wal_objects_after_refusal': ev.get('nonempty_wal_objects_after_refusal'),
        'wal_bytes_after_refusal': ev.get('wal_bytes_after_refusal'),
        'compacted_objects_after_refusal': ev.get('compacted_objects_after_refusal'),
    }


def _reduce_boundary_33_orders(rows):
    issues = []

    def need(cond, msg):
        if not cond:
            issues.append(msg)

    provenance = _extract_provenance(rows, need)
    _check_fixture_hygiene(rows, need, require_store_close=False)
    evs = [r for r in rows if r['event'] == 'ms147_boundary_33_orders']
    need(len(evs) == 1, 'missing ms147_boundary_33_orders event')
    ev = evs[0] if evs else {}
    need(ev.get('attempted_seed_rows') == 1_023, 'unexpected attempted_seed_rows for 33-order boundary')
    need(ev.get('attempted_seed_orders') == 33, 'unexpected attempted_seed_orders')
    need(isinstance(ev.get('exit_code'), int) and ev['exit_code'] != 0, 'expected nonzero exit_code')
    need(ev.get('nonempty_wal_objects_after_refusal') == 0, 'nonempty WAL written on 33-order refusal')
    need(ev.get('wal_bytes_after_refusal') == 0, 'nonzero WAL bytes written on 33-order refusal')
    need(ev.get('compacted_objects_after_refusal') == 0, 'compacted SST written on 33-order refusal')
    need(ev.get('refusal_guard') in ('postgres row count', 'snapshot order count', 'MS-147 order capacity'), 'unexpected 33-order refusal guard')
    return {
        'observed': not issues,
        'issues': issues,
        'provenance': provenance,
        'attempted_seed_rows': ev.get('attempted_seed_rows'),
        'attempted_seed_orders': ev.get('attempted_seed_orders'),
        'exit_code': ev.get('exit_code'),
        'refusal_guard': ev.get('refusal_guard'),
        'elapsed_ms': round(ev['elapsed_ns'] / 1e6, 3) if isinstance(ev.get('elapsed_ns'), int) else None,
        'bucket_objects_after_refusal': ev.get('bucket_objects_after_refusal'),
        'wal_fence_objects_after_refusal': ev.get('wal_fence_objects_after_refusal'),
        'nonempty_wal_objects_after_refusal': ev.get('nonempty_wal_objects_after_refusal'),
        'wal_bytes_after_refusal': ev.get('wal_bytes_after_refusal'),
        'compacted_objects_after_refusal': ev.get('compacted_objects_after_refusal'),
    }


def _reduce_lifecycle_variation(rows):
    issues = []

    def need(cond, msg):
        if not cond:
            issues.append(msg)

    provenance = _extract_provenance(rows, need)
    _check_fixture_hygiene(rows, need, require_store_close=True)
    evs = [r for r in rows if r['event'] == 'ms147_lifecycle_variation']
    need(len(evs) == 1, 'missing ms147_lifecycle_variation event')
    ev = evs[0] if evs else {}
    need(ev.get('seed_images') == 1_023, 'unexpected lifecycle variation seed_images')
    need(ev.get('inline_cancel_verified') is True, 'inline cancel not verified')
    need(ev.get('build4_refused_before_reopen') is True, '4th build refusal not verified')
    need(ev.get('rebuilt_after_cold_reopen') is True, 'post-reopen rebuild not verified')
    need(ev.get('rebuilt_plan') == 'indexed', 'post-reopen plan not indexed')
    need(ev.get('post_rebuild_update_verified') is True, 'post-rebuild update not verified')
    need(
        isinstance(ev.get('activation_work'), int) and 0 < ev['activation_work'] < MS147_RECOVERY_WORK_LIMIT,
        'invalid lifecycle variation activation_work',
    )
    return {
        'observed': not issues,
        'issues': issues,
        'provenance': provenance,
        'seed_images': ev.get('seed_images'),
        'inline_cancel_verified': ev.get('inline_cancel_verified'),
        'build4_refused_before_reopen': ev.get('build4_refused_before_reopen'),
        'rebuilt_after_cold_reopen': ev.get('rebuilt_after_cold_reopen'),
        'rebuilt_plan': ev.get('rebuilt_plan'),
        'rebuilt_generation': ev.get('rebuilt_generation'),
        'post_rebuild_update_verified': ev.get('post_rebuild_update_verified'),
        'activation_work': ev.get('activation_work'),
        'elapsed_ms': round(ev['elapsed_ns'] / 1e6, 3) if isinstance(ev.get('elapsed_ns'), int) else None,
    }


def _reduce_variations(rows):
    issues = []

    def need(cond, msg):
        if not cond:
            issues.append(msg)

    provenance = _extract_provenance(rows, need)
    _check_fixture_hygiene(rows, need, require_store_close=True)
    evs = [r for r in rows if r['event'] == 'ms147_variations']
    need(len(evs) == 1, 'missing ms147_variations event')
    ev = evs[0] if evs else {}
    need(ev.get('seed_images') == 995 and ev.get('peak_images') == 1_024 and ev.get('peak_orders') == 32, 'unexpected variation dimensions')
    ak = ev.get('affected_key_variation') if type(ev.get('affected_key_variation')) is dict else {}
    k1 = ak.get('one_key') if type(ak.get('one_key')) is dict else {}
    k16 = ak.get('sixteen_keys') if type(ak.get('sixteen_keys')) is dict else {}
    need(k1.get('copied_images') == 0 and k16.get('copied_images') == 0, 'nonzero copied_images in affected-key variation')
    need(
        all(
            isinstance(k1.get(m), int) and isinstance(k16.get(m), int) and k16[m] > k1[m]
            for m in ('affected_keys', 'probes', 'visits', 'staged_row_clones')
        ),
        'affected-key counters did not strictly increase from 1 key to 16 keys',
    )
    ov = ev.get('output_variation') if type(ev.get('output_variation')) is dict else {}
    need(
        ov.get('final_output_regions') == 16
        and isinstance(ov.get('orders_3_regions_2_head_bytes'), int)
        and isinstance(ov.get('orders_32_regions_16_head_bytes'), int)
        and ov['orders_32_regions_16_head_bytes'] > ov['orders_3_regions_2_head_bytes'],
        'output variation did not verify 16-region/32-order output head growth',
    )
    return {
        'observed': not issues,
        'issues': issues,
        'provenance': provenance,
        'seed_images': ev.get('seed_images'),
        'peak_images': ev.get('peak_images'),
        'peak_orders': ev.get('peak_orders'),
        'affected_key_variation': ak,
        'output_variation': ov,
        'elapsed_ms': round(ev['elapsed_ns'] / 1e6, 3) if isinstance(ev.get('elapsed_ns'), int) else None,
    }


def _reduce_boundary_17_sales_groups(rows):
    issues = []

    def need(cond, msg):
        if not cond:
            issues.append(msg)

    provenance = _extract_provenance(rows, need)
    _check_fixture_hygiene(rows, need, require_store_close=False)
    evs = [r for r in rows if r['event'] == 'ms147_boundary_17_sales_groups']
    need(len(evs) == 1, 'missing ms147_boundary_17_sales_groups event')
    ev = evs[0] if evs else {}
    need(ev.get('attempted_seed_rows') == 1_010 and ev.get('attempted_sales_groups') == 17, 'unexpected 17-sales-group boundary dimensions')
    need(isinstance(ev.get('exit_code'), int) and ev['exit_code'] != 0, 'expected nonzero exit_code')
    need(ev.get('nonempty_wal_objects_after_refusal') == 0, 'nonempty WAL written on 17-sales-group refusal')
    need(ev.get('wal_bytes_after_refusal') == 0, 'nonzero WAL bytes written on 17-sales-group refusal')
    need(ev.get('compacted_objects_after_refusal') == 0, 'compacted SST written on 17-sales-group refusal')
    need(ev.get('refusal_guard') == 'sales output capacity', 'unexpected 17-sales-group refusal guard')
    return {
        'observed': not issues,
        'issues': issues,
        'provenance': provenance,
        'attempted_seed_rows': ev.get('attempted_seed_rows'),
        'attempted_seed_orders': ev.get('attempted_seed_orders'),
        'attempted_sales_groups': ev.get('attempted_sales_groups'),
        'exit_code': ev.get('exit_code'),
        'refusal_guard': ev.get('refusal_guard'),
        'elapsed_ms': round(ev['elapsed_ns'] / 1e6, 3) if isinstance(ev.get('elapsed_ns'), int) else None,
        'bucket_objects_after_refusal': ev.get('bucket_objects_after_refusal'),
        'wal_fence_objects_after_refusal': ev.get('wal_fence_objects_after_refusal'),
        'nonempty_wal_objects_after_refusal': ev.get('nonempty_wal_objects_after_refusal'),
        'wal_bytes_after_refusal': ev.get('wal_bytes_after_refusal'),
        'compacted_objects_after_refusal': ev.get('compacted_objects_after_refusal'),
    }


def reduce_trace(path):
    all_rows, trace_sha256 = ms145_report.load(Path(path))
    raw_bytes = Path(path).read_bytes()

    segments = []
    current = None
    stage3_events = []
    for row in all_rows:
        if row.get('event') == 'ms147_stage3_static_refusal':
            stage3_events.append(row)
            continue
        if row.get('event') == 'fixture_start':
            if current is not None:
                segments.append(current)
            current = [row]
        elif current is not None:
            current.append(row)
    if current is not None:
        segments.append(current)

    cases = {}
    case_order = []
    boundary_1025 = None
    boundary_33_orders = None
    boundary_17_sales_groups = None
    lifecycle_variation = None
    variations = None
    issues = []

    for seg in segments:
        ev_names = {r['event'] for r in seg}
        matched = []
        if 'ms147_case' in ev_names:
            matched.append('case')
        if 'ms147_boundary_1025' in ev_names:
            matched.append('boundary_1025')
        if 'ms147_boundary_33_orders' in ev_names:
            matched.append('boundary_33_orders')
        if 'ms147_boundary_17_sales_groups' in ev_names:
            matched.append('boundary_17_sales_groups')
        if 'ms147_lifecycle_variation' in ev_names:
            matched.append('lifecycle_variation')
        if 'ms147_variations' in ev_names:
            matched.append('variations')
        if len(matched) != 1:
            issues.append(f'unclassified or mixed fixture segment: {matched!r}')
            continue
        kind = matched[0]
        if kind == 'case':
            meta = next(r for r in seg if r['event'] == 'ms147_case')
            cname = meta['case']
            if cname in cases:
                issues.append(f'duplicate case segment: {cname}')
                continue
            case_order.append(cname)
            cases[cname] = _reduce_case(cname, meta['arm'], meta['pair'], seg)
        elif kind == 'boundary_1025':
            if boundary_1025 is not None:
                issues.append('duplicate boundary_1025 segment')
                continue
            boundary_1025 = _reduce_boundary_1025(seg)
        elif kind == 'boundary_33_orders':
            if boundary_33_orders is not None:
                issues.append('duplicate boundary_33_orders segment')
                continue
            boundary_33_orders = _reduce_boundary_33_orders(seg)
        elif kind == 'boundary_17_sales_groups':
            if boundary_17_sales_groups is not None:
                issues.append('duplicate boundary_17_sales_groups segment')
                continue
            boundary_17_sales_groups = _reduce_boundary_17_sales_groups(seg)
        elif kind == 'lifecycle_variation':
            if lifecycle_variation is not None:
                issues.append('duplicate lifecycle_variation segment')
                continue
            lifecycle_variation = _reduce_lifecycle_variation(seg)
        elif kind == 'variations':
            if variations is not None:
                issues.append('duplicate variations segment')
                continue
            variations = _reduce_variations(seg)

    if case_order != EXPECTED_CASES:
        issues.append(f'unexpected schedule order: {case_order!r}')
    if boundary_1025 is None or not boundary_1025['observed']:
        issues.append(f'missing or failed boundary_1025 check: {boundary_1025["issues"] if boundary_1025 else "missing"}')
    if boundary_33_orders is None or not boundary_33_orders['observed']:
        issues.append(f'missing or failed boundary_33_orders check: {boundary_33_orders["issues"] if boundary_33_orders else "missing"}')
    if boundary_17_sales_groups is None or not boundary_17_sales_groups['observed']:
        issues.append(f'missing or failed boundary_17_sales_groups check: {boundary_17_sales_groups["issues"] if boundary_17_sales_groups else "missing"}')
    if lifecycle_variation is None or not lifecycle_variation['observed']:
        issues.append(f'missing or failed lifecycle_variation check: {lifecycle_variation["issues"] if lifecycle_variation else "missing"}')
    if variations is None or not variations['observed']:
        issues.append(f'missing or failed variations check: {variations["issues"] if variations else "missing"}')
    if len(stage3_events) != 1 or stage3_events[0].get('live_execution_attempted') is not False or stage3_events[0].get('admitted') is not False:
        issues.append('missing or invalid stage3_static_refusal')

    provs = [c['provenance'] for c in cases.values()]
    for extra in (boundary_1025, boundary_33_orders, boundary_17_sales_groups, lifecycle_variation, variations):
        if extra:
            provs.append(extra['provenance'])
    if not provs or any(p != provs[0] for p in provs):
        issues.append('inconsistent fixture provenance across campaign')
    for cname, c in cases.items():
        if not c['observed']:
            issues.append(f'{cname}: {c["issues"]}')

    metrics = (
        'copied_images_median',
        'staged_row_clones_median',
        'affected_keys_median',
        'probes_median',
        'visits_median',
        'warmup_head_serialized_bytes',
        'warmup_data_put_bytes',
        'head_serialized_bytes',
        'data_put_bytes',
        'control_commits_work',
        'control_serialized_bytes_work',
        'control_put_bytes_work',
        'control_serialized_bytes_total',
        'control_put_bytes_total',
        'work_put_bytes',
        'total_put_bytes',
        'proxy_peak_objects',
        'proxy_peak_bytes',
        'settled_objects_max',
        'settled_bytes_max',
        'total_proxy_requests',
        'work_proxy_requests',
        'drain_proxy_requests',
        'recovery_proxy_requests',
        'idle_proxy_requests',
        'warmup_proxy_requests',
        'commit_to_read_ms_median',
        'matched_commit_to_read_ms_median',
        'commit_to_client_ms_median',
        'init_ready_ms',
        'indexed_build1_ms',
        'indexed_replace_ms',
        'initial_snapshot_ms',
        'inspect_stale_ms',
        'offline_drain_ms',
        'age_wait_ms',
        'resume_ms',
        'inspect_plus_resume_ms',
        'total_ex_age_wait_ms',
        'first_cold_update_ms',
        'activation_work',
        'worker_exit_peak_rss_bytes',
        'work_worker_cpu_s',
        'worker_exit_cpu_seconds',
        'postgres_comparator_total_ms',
    )
    paired_comparison = {}
    if all(f'control32-{p}' in cases and f'target1024-{p}' in cases for p in (0, 1, 2)):
        for m in metrics:
            c_vals = [cases[f'control32-{p}'][m] for p in (0, 1, 2)]
            t_vals = [cases[f'target1024-{p}'][m] for p in (0, 1, 2)]
            if any(v is None for v in c_vals + t_vals):
                continue
            deltas = [round(t - c, 3) for c, t in zip(c_vals, t_vals)]
            c_med = round(statistics.median(c_vals), 3)
            t_med = round(statistics.median(t_vals), 3)
            ratio = round(t_med / c_med, 3) if c_med else (1.0 if t_med == 0 else None)
            paired_comparison[m] = {
                'control32_median': c_med,
                'target1024_median': t_med,
                'delta_median': round(statistics.median(deltas), 3),
                'delta_min': min(deltas),
                'delta_max': max(deltas),
                'ratio_target_over_control': ratio,
                'delta_per_added_row': round(statistics.median(deltas) / DELTA_ROWS, 4),
            }

    return {
        'milestone': 'MS-147',
        'format': 'ms147-v1',
        'observed': not issues,
        'issues': issues,
        'trace_provenance': {
            'lines': len(raw_bytes.splitlines()),
            'bytes': len(raw_bytes),
            'sha256': trace_sha256,
        },
        'provenance': provs[0] if provs else {},
        'schedule': case_order,
        'delta_unrelated_customers': DELTA_ROWS,
        'cases': cases,
        'paired_comparison_32_vs_1024': paired_comparison,
        'intermediate_256_gate': cases.get('intermediate256-0'),
        'boundary_1025': boundary_1025,
        'boundary_33_orders': boundary_33_orders,
        'boundary_17_sales_groups': boundary_17_sales_groups,
        'lifecycle_variation': lifecycle_variation,
        'affected_key_and_output_variations': variations,
        'stage3_static_refusal': stage3_events[0] if stage3_events else None,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('trace', type=Path)
    parser.add_argument('--json-out', type=Path, required=True)
    args = parser.parse_args(argv)
    report = reduce_trace(args.trace)
    args.json_out.write_text(json.dumps(report, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    if not report['observed']:
        raise SystemExit(f"MS-147 report failed invariant checks: {report['issues']!r}")


if __name__ == '__main__':
    main()
