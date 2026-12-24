"""Deterministic sanitized evidence reducer and hypothesis classifier for MS-145."""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import re
import statistics

EXPECTED_SCHEDULE = (
    ('small', 0),
    ('large', 0),
    ('large', 1),
    ('small', 1),
    ('small', 2),
    ('large', 2),
)
EXPECTED_CASES = [f'{arm}-{pair}' for arm, pair in EXPECTED_SCHEDULE]
WINDOW_OFFSETS = {
    1: (0, 1, 2, 3),
    2: (13, 14, 15, 16),
    3: (26, 27, 33, 34),
}
WINDOW_LABELS = {
    1: (('A', 4), ('B', 4), ('A', 4), ('B', 4)),
    2: (('A', 4), ('B', 4), ('A', 4), ('B', 4)),
    3: (('A', 4), ('B', 4), ('D1', 1), ('D2', 1)),
}
MAX_SCHEDULE_LATENESS_NS = 100_000_000
COLD_INSPECT_DEADLINE_NS = 20_000_000_000
SETTLED_OBJECT_LIMIT = 18
SETTLED_BYTE_LIMIT = 13 * (1 << 20) // 4
LOW_709_WAL_LIMIT = 21
ACTIVATION_WORK_LIMIT = 100_000_000
DELTA_ROWS = 26
LIMIT = 256 << 20

DISTINGUISHING_REGION = 'West-CH-Region-Unmatched-0000009'
EXPECTED_SEED_SALES = [[['North', 2, '3000'], 1], [['South', 1, '700'], 1]]
EXPECTED_SEED_Q4 = [[['North'], 1], [['South'], 1]]
EXPECTED_A_SALES = [[['South', 3, '3900'], 1]]
EXPECTED_A_Q4 = [[['South'], 2]]
EXPECTED_LARGE_D1_SALES = [
    [['North', 2, '3000'], 1],
    [['South', 1, '700'], 1],
    [[DISTINGUISHING_REGION, 1, '100'], 1],
]
EXPECTED_LARGE_D1_Q4 = [
    [['North'], 1],
    [['South'], 1],
    [[DISTINGUISHING_REGION], 1],
]
PROXY_OPS = ('GET', 'HEAD', 'LIST', 'PUT', 'DELETE', 'MULTI_DELETE')


def number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def nonnegative_int(value):
    return type(value) is int and value >= 0


def inventory_ok(value):
    return type(value) is dict and all(type(k) is str and k and nonnegative_int(v) for k, v in value.items())


def wal_key(key):
    match = re.search(r'/wal/([0-9]+)\.sst$', key) if type(key) is str else None
    return int(match.group(1)) if match else None


def parse_views(value):
    if type(value) is not list:
        return None
    result = []
    for item in value:
        sst = item.get('sst') if type(item) is dict else None
        key = sst.get('id') if type(sst) is dict else None
        if type(key) is not str or not key or '/' in key:
            return None
        result.append(key)
    return result if len(set(result)) == len(result) else None


def process_cpu(value):
    if type(value) is not str:
        return None
    match = re.fullmatch(r'(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+(?:\.\d+)?)', value)
    if not match:
        return None
    days, hours, minutes, seconds = match.groups()
    return int(days or 0) * 86400 + int(hours or 0) * 3600 + int(minutes) * 60 + float(seconds)


def expected_bags_for_cut(arm, label):
    if label == 'A':
        return EXPECTED_A_SALES, EXPECTED_A_Q4
    if label in ('B', 'D2'):
        return EXPECTED_SEED_SALES, EXPECTED_SEED_Q4
    if label == 'D1':
        if arm == 'large':
            return EXPECTED_LARGE_D1_SALES, EXPECTED_LARGE_D1_Q4
        return EXPECTED_SEED_SALES, EXPECTED_SEED_Q4
    raise ValueError(f'unknown cut label {label!r}')


def _empty_proxy_delta():
    return {
        'requests': 0,
        'request_bytes': 0,
        'response_bytes': 0,
        'put_request_bytes': 0,
        'operations': {op: {'requests': 0, 'request_bytes': 0, 'response_bytes': 0} for op in PROXY_OPS},
    }


def _subtract_proxy_counters(before, after):
    if type(before) is not dict or type(after) is not dict:
        return None
    ops_a, ops_b = before.get('operations'), after.get('operations')
    if type(ops_a) is not dict or type(ops_b) is not dict:
        return None
    result = _empty_proxy_delta()
    for op in PROXY_OPS:
        a = ops_a.get(op) or {'requests': 0, 'request_bytes': 0, 'response_bytes': 0}
        b = ops_b.get(op) or {'requests': 0, 'request_bytes': 0, 'response_bytes': 0}
        if not all(nonnegative_int(a.get(k, 0)) and nonnegative_int(b.get(k, 0)) for k in ('requests', 'request_bytes', 'response_bytes')):
            return None
        req = b.get('requests', 0) - a.get('requests', 0)
        req_b = b.get('request_bytes', 0) - a.get('request_bytes', 0)
        resp_b = b.get('response_bytes', 0) - a.get('response_bytes', 0)
        if req < 0 or req_b < 0 or resp_b < 0:
            return None
        result['operations'][op] = {'requests': req, 'request_bytes': req_b, 'response_bytes': resp_b}
        result['requests'] += req
        result['request_bytes'] += req_b
        result['response_bytes'] += resp_b
        if op == 'PUT':
            result['put_request_bytes'] = req_b
    return result


def _add_proxy_delta(acc, part):
    if acc is None or part is None:
        return None
    acc['requests'] += part['requests']
    acc['request_bytes'] += part['request_bytes']
    acc['response_bytes'] += part['response_bytes']
    acc['put_request_bytes'] += part['put_request_bytes']
    for op in PROXY_OPS:
        for k in ('requests', 'request_bytes', 'response_bytes'):
            acc['operations'][op][k] += part['operations'][op][k]
    return acc


def _worker_cpu_delta(start_measure, end_measure):
    roles_a = start_measure.get('process_roles') if type(start_measure) is dict else None
    roles_b = end_measure.get('process_roles') if type(end_measure) is dict else None
    w_a = roles_a.get('worker') if type(roles_a) is dict else None
    w_b = roles_b.get('worker') if type(roles_b) is dict else None
    if type(w_a) is not dict or type(w_b) is not dict:
        return None
    if not nonnegative_int(w_a.get('pid')) or w_a.get('pid') != w_b.get('pid'):
        return None
    c_a, c_b = process_cpu(w_a.get('cpu_time')), process_cpu(w_b.get('cpu_time'))
    if c_a is None or c_b is None or c_b < c_a:
        return None
    return c_b - c_a


def compute_phase_accounting(rows, need):
    measures = [r for r in rows if r['event'] == 'ms145_measure']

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
        'close': [(find_measure('drain_end', 3), find_measure('close', 3))],
    }

    phases = {}
    work_worker_cpu = 0.0
    work_worker_cpu_ok = True
    for name, pairs in phase_pairs.items():
        acc = _empty_proxy_delta()
        elapsed_ns = 0
        for start_m, end_m in pairs:
            if start_m is None or end_m is None:
                need(False, f'missing phase boundary measure for {name}')
                acc = None
                work_worker_cpu_ok = work_worker_cpu_ok and name != 'work'
                continue
            t0, t1 = start_m.get('monotonic_ns'), end_m.get('monotonic_ns')
            if not nonnegative_int(t0) or not nonnegative_int(t1) or t1 < t0:
                need(False, f'invalid phase timestamps for {name}')
            else:
                elapsed_ns += t1 - t0
            delta = _subtract_proxy_counters(start_m.get('object_counters'), end_m.get('object_counters'))
            if delta is None:
                need(False, f'missing or regressing proxy counters for {name}')
                acc = None
            elif acc is not None:
                _add_proxy_delta(acc, delta)
            if name == 'work':
                cpu_delta = _worker_cpu_delta(start_m, end_m)
                if cpu_delta is None:
                    work_worker_cpu_ok = False
                else:
                    work_worker_cpu += cpu_delta
        phases[name] = {
            'elapsed_ms': elapsed_ns / 1e6,
            'proxy': acc,
        }

    total_proxy = None
    close_m = find_measure('close', 3)
    if close_m is not None and type(close_m.get('object_counters')) is dict:
        zero_counters = {'operations': {op: {'requests': 0, 'request_bytes': 0, 'response_bytes': 0} for op in PROXY_OPS}}
        total_proxy = _subtract_proxy_counters(zero_counters, close_m['object_counters'])
    if total_proxy is None:
        need(False, 'missing terminal proxy counters at close')

    return phases, total_proxy, (work_worker_cpu if work_worker_cpu_ok else None)


def check_reclamation(rows, mutations, need):
    refs = [r for r in rows if r['event'] == 'ms140_economics_references']
    claims = [r for r in rows if r['event'] == 'ms140_economics_reclamation']
    windows = [r for r in rows if r['event'] == 'ms145_window']
    debts = [r for r in rows if r['event'] == 'ms140_economics_debt']
    need(
        [r.get('window') for r in refs] == [1, 2, 3]
        and [r.get('window') for r in claims] == [1, 2, 3]
        and [r.get('window') for r in windows] == [1, 2, 3]
        and [r.get('window') for r in debts] == [1, 2, 3],
        'reclamation window records missing or reordered',
    )
    all_puts = {
        key
        for m in mutations
        if type(m) is dict
        and m.get('method') == 'PUT'
        and m.get('outcome') == 'response'
        and type(m.get('status')) is int
        and 200 <= m['status'] < 300
        for key in m.get('keys', [])
        if type(key) is str
    }
    all_deletes = {
        key
        for m in mutations
        if type(m) is dict
        and m.get('method') in ('DELETE', 'MULTI_DELETE')
        and m.get('outcome') == 'response'
        and m.get('delivery') == 'delivered'
        and m.get('status') in (200, 204)
        and type(m.get('before')) is dict
        and type(m.get('after')) is dict
        for key in m.get('keys', [])
        if key in m['before'] and key in m['after'] and m['before'][key] and m['after'][key] is None
    }
    previous_debts = None
    compactions = []
    window_summaries = []
    for index, (claim, ref, window, debt_row) in enumerate(zip(claims, refs, windows, debts), 1):
        lists = [claim.get(k) for k in ('written_wal', 'reclaimed_wal', 'previous_wal')]
        valid_lists = all(
            type(v) is list
            and all(type(k) is str and wal_key(k) is not None for k in v)
            and len(v) == len(set(v))
            for v in lists
        )
        start_inv, end_inv = claim.get('inventory_start'), ref.get('inventory')
        valid = valid_lists and inventory_ok(start_inv) and inventory_ok(end_inv)
        need(valid, f'invalid reclamation inventory in window {index}')
        if not valid:
            continue
        written, reclaimed, prior = map(set, lists)
        actual_prior = {k for k, size in start_inv.items() if wal_key(k) is not None and size > 0}
        need(
            len(written) >= 4
            and bool(reclaimed)
            and reclaimed <= written
            and written <= all_puts
            and prior == actual_prior
            and (reclaimed | prior) <= all_deletes
            and not ((reclaimed | prior) & end_inv.keys()),
            f'WAL write or physical deletion not established in window {index}',
        )
        need(
            window.get('inventory_after') == end_inv
            and debt_row.get('objects') == len(end_inv)
            and debt_row.get('bytes') == sum(end_inv.values())
            and len(end_inv) < SETTLED_OBJECT_LIMIT
            and sum(end_inv.values()) < SETTLED_BYTE_LIMIT,
            f'settled ceiling violated in window {index}',
        )
        protected, unref, eligible, pending = (
            ref.get(k) for k in ('protected', 'unreferenced', 'eligible_ssts', 'delete_attempts_still_present')
        )
        valid_refs = (
            type(protected) is list
            and all(type(k) is str for k in protected)
            and set(protected) <= end_inv.keys()
            and inventory_ok(unref)
            and set(unref) == end_inv.keys() - set(protected)
            and all(end_inv[k] == v for k, v in unref.items())
            and eligible is not None
            and inventory_ok(eligible)
            and all(k in unref and unref[k] == v for k, v in eligible.items())
            and type(pending) is list
            and all(type(k) is str and k in end_inv for k in pending)
        )
        need(valid_refs, f'invalid debt accounting in window {index}')
        if valid_refs:
            debt_tuple = (
                (len(unref), sum(unref.values())),
                (len(eligible), sum(eligible.values())),
                (len(set(pending)), sum(end_inv[k] for k in set(pending))),
            )
            if previous_debts is not None:
                need(
                    all(b[0] <= a[0] and b[1] <= a[1] for a, b in zip(previous_debts, debt_tuple)),
                    f'settled debt grew in window {index}',
                )
            previous_debts = debt_tuple
        l0 = parse_views(ref.get('l0'))
        runs = ref.get('compacted')
        compacted = []
        if type(runs) is list:
            for item in runs:
                v = parse_views(item.get('sst_views')) if type(item) is dict else None
                if v is None or not nonnegative_int(item.get('id')):
                    compacted = None
                    break
                compacted.extend(v)
        else:
            compacted = None
        need(l0 is not None and compacted is not None, f'invalid L0/compacted refs in window {index}')
        frontier = claim.get('retired_frontier') or []
        if l0 is not None and compacted is not None:
            compactions.append((l0, compacted, end_inv, bool(frontier and set(frontier) <= all_deletes and not (set(frontier) & end_inv.keys()))))
        window_summaries.append({
            'window': index,
            'written_wal': len(written),
            'reclaimed_wal': len(reclaimed),
            'settled_objects': len(end_inv),
            'settled_bytes': sum(end_inv.values()),
            'unreferenced_objects': len(unref) if valid_refs else None,
            'unreferenced_bytes': sum(unref.values()) if valid_refs else None,
            'eligible_objects': len(eligible) if valid_refs else None,
            'l0_files': len(l0) if l0 is not None else None,
            'compacted_files': len(compacted) if compacted is not None else None,
        })
    merged = any(has_frontier for _, _, _, has_frontier in compactions) or any(
        new_compacted and any(
            not any(k.endswith('/compacted/' + v + '.sst') for k in new_inv)
            for v in old_l0
        )
        for i, (old_l0, _, _, _) in enumerate(compactions)
        for _, new_compacted, new_inv, _ in compactions[i + 1:]
    )
    need(merged, 'compaction and prior L0 disappearance not established')
    return window_summaries, merged


def reduce_fixture(rows, expected_arm, expected_pair):
    expected_case = f'{expected_arm}-{expected_pair}'
    events = Counter(r['event'] for r in rows)
    issues = []

    def need(condition, message):
        if not condition:
            issues.append(message)

    def one(event):
        found = [r for r in rows if r['event'] == event]
        return found[0] if len(found) == 1 else {}

    case_row = one('ms145_case')
    complete_case = one('ms145_case_complete')
    start_row = one('fixture_start')
    pin_row = one('fixture_pin')
    cleanup_row = one('cleanup_verified')
    ms_start = one('ms145_start')
    warmup = one('ms145_warmup')
    complete = one('ms145_complete')
    recovery = one('ms145_recovery')
    first_cold = one('ms145_first_cold_update')
    comparator = one('ms145_postgres_comparator')

    need(
        case_row.get('case') == expected_case
        and case_row.get('arm') == expected_arm
        and case_row.get('pair') == expected_pair
        and case_row.get('campaign') == 'ms145',
        'case identity missing or mismatched',
    )
    need(
        complete_case.get('case') == expected_case
        and complete_case.get('arm') == expected_arm
        and complete_case.get('pair') == expected_pair
        and complete_case.get('campaign') == 'ms145',
        'case completion missing or mismatched',
    )
    need(
        bool(start_row)
        and bool(pin_row)
        and bool(cleanup_row)
        and start_row.get('fixture_id') is not None
        and start_row.get('fixture_id') == cleanup_row.get('fixture_id') == pin_row.get('silo', {}).get('fixture_id'),
        'fixture cleanup identity missing or mismatched',
    )
    need(
        pin_row.get('postgresql_version') == '180007'
        and pin_row.get('max_requests') == 8192
        and pin_row.get('object_ceiling') == 768
        and pin_row.get('byte_ceiling') == 48 << 20
        and pin_row.get('starting_inventory') == {},
        'fixture pin or bounds missing',
    )
    order = [r['event'] for r in rows]
    required_once = (
        'fixture_start',
        'fixture_pin',
        'ms145_case',
        'ms145_start',
        'ms145_warmup',
        'ms145_recovery',
        'ms145_first_cold_update',
        'ms145_postgres_comparator',
        'ms145_complete',
        'cleanup_verified',
        'ms145_case_complete',
    )
    need(
        all(order.count(e) == 1 for e in required_once)
        and order.index('fixture_start')
        < order.index('fixture_pin')
        < order.index('ms145_case')
        < order.index('ms145_start')
        < order.index('ms145_warmup')
        < order.index('ms145_recovery')
        < order.index('ms145_first_cold_update')
        < order.index('ms145_postgres_comparator')
        < order.index('ms145_complete')
        < order.index('cleanup_verified')
        < order.index('ms145_case_complete'),
        'fixture event ordering invalid',
    )
    need(events['failure'] == 0 and events['reconciliation_required'] == 0, 'failure or reconciliation recorded')
    need(
        events['silo_teardown'] == 1
        and one('silo_teardown').get('removed') is True
        and events['silo_network_teardown'] == 1
        and one('silo_network_teardown').get('removed') is True
        and events['silo_stop'] == 1
        and one('silo_stop').get('returncode') == 0,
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

    # Proxy request budget and physical ceilings.
    measures = [r for r in rows if r['event'] == 'ms145_measure']
    proxy_stats = [r.get('object_counters') for r in measures] + [r.get('stats') for r in closes]
    proxy_stats = [v for v in proxy_stats if type(v) is dict]
    need(bool(proxy_stats), 'proxy statistics missing')
    for stats in proxy_stats:
        budget = stats.get('request_budget')
        valid_budget = type(budget) is dict and all(
            nonnegative_int(budget.get(k)) and budget[k] <= limit
            for k, limit in (('total', 8192), ('product', 8072), ('control', 120), ('cleanup', 32), ('refused', 0))
        )
        need(
            valid_budget
            and budget['total'] == budget['product'] + budget['control']
            and 0 <= budget['control'] - budget['cleanup'] <= 88,
            'request budget exceeded or invalid',
        )
        need(
            all(nonnegative_int(stats.get(k)) for k in ('live_count', 'live_bytes', 'peak_count', 'peak_bytes'))
            and stats['live_count'] <= stats['peak_count'] < 768
            and stats['live_bytes'] <= stats['peak_bytes'] < 48 << 20,
            'physical object or byte ceiling exceeded',
        )
    proxy_peak_objects = max((v['peak_count'] for v in proxy_stats if nonnegative_int(v.get('peak_count'))), default=None)
    proxy_peak_bytes = max((v['peak_bytes'] for v in proxy_stats if nonnegative_int(v.get('peak_bytes'))), default=None)

    reclamation_windows, compaction_observed = check_reclamation(rows, mutations, need)
    phases, total_proxy, work_worker_cpu_s = compute_phase_accounting(rows, need)

    # Transaction sequence, fixed monotonic schedule, lateness, and independent bag checks.
    txs = [r for r in rows if r['event'] == 'ms145_transaction']
    expected_tx_keys = [
        (w, i, WINDOW_LABELS[w][i][0], WINDOW_OFFSETS[w][i], WINDOW_LABELS[w][i][1])
        for w in (1, 2, 3)
        for i in range(4)
    ]
    need(len(txs) == 12, 'expected 12 transactions')
    origin_ns = warmup.get('origin_ns')
    need(nonnegative_int(origin_ns), 'warmup origin_ns missing')
    expected_seed_images = 31 if expected_arm == 'large' else 5
    need(
        warmup.get('seed_images') == expected_seed_images
        and warmup.get('initial_sales') == EXPECTED_SEED_SALES
        and warmup.get('initial_q4') == EXPECTED_SEED_Q4,
        'warmup seed state mismatch',
    )

    cut_bags = {}
    commit_to_read_all_ms = []
    commit_to_read_matched_ms = []
    schedule_misses_ms = []
    prev_offer = None
    for tx, (w, i, label, offset_s, mut_count) in zip(txs, expected_tx_keys):
        need(
            (tx.get('arm'), tx.get('pair'), tx.get('window'), tx.get('index'), tx.get('label'), tx.get('mutations'))
            == (expected_arm, expected_pair, w, i, label, mut_count),
            f'transaction metadata mismatch at W{w}:{i}',
        )
        tx_origin = tx.get('origin_ns')
        tx_target_s = tx.get('target_offset_s')
        tx_target_ns = tx.get('target_ns')
        tx_offered_ns = tx.get('offered_ns')
        tx_miss_ns = tx.get('schedule_miss_ns')
        expected_target_ns = origin_ns + offset_s * 1_000_000_000 if nonnegative_int(origin_ns) else None
        need(
            tx_origin == origin_ns
            and tx_target_s == offset_s
            and tx_target_ns == expected_target_ns
            and nonnegative_int(tx_offered_ns)
            and expected_target_ns is not None
            and tx_offered_ns >= expected_target_ns
            and (prev_offer is None or tx_offered_ns >= prev_offer)
            and nonnegative_int(tx_miss_ns)
            and tx_miss_ns == tx_offered_ns - expected_target_ns
            and tx_miss_ns <= MAX_SCHEDULE_LATENESS_NS,
            f'schedule lateness or origin_ns shift at W{w}:{i}',
        )
        if nonnegative_int(tx_offered_ns):
            prev_offer = tx_offered_ns
        if nonnegative_int(tx_miss_ns):
            schedule_misses_ms.append(tx_miss_ns / 1e6)

        exp_images = (expected_seed_images + 1) if label == 'D1' else expected_seed_images
        exp_sales, exp_q4 = expected_bags_for_cut(expected_arm, label)
        need(
            tx.get('images') == exp_images
            and tx.get('sales_bag') == exp_sales
            and tx.get('q4_bag') == exp_q4,
            f'bag or image-count mismatch at W{w}:{i} ({label})',
        )
        cut_bags[(w, i)] = {'label': label, 'sales': tx.get('sales_bag'), 'q4': tx.get('q4_bag')}

        c2r = tx.get('commit_to_read_ns')
        need(number(c2r), f'commit_to_read_ns missing at W{w}:{i}')
        if number(c2r):
            commit_to_read_all_ms.append(c2r / 1e6)
            if label not in ('D1', 'D2'):
                commit_to_read_matched_ms.append(c2r / 1e6)

    # Delivery, SQLite client verification, controls, and renewals.
    deliveries = [r for r in rows if r['event'] == 'ms145_delivery']
    applied = [r for r in rows if r['event'] == 'ms145_applied']
    unit_bytes = [r for r in rows if r['event'] == 'ms145_unit_bytes']
    signed_pages = [r for r in rows if r['event'] == 'ms145_signed_page']
    controls = [r for r in rows if r['event'] == 'ms145_control']

    need(len(deliveries) == 12, 'expected 12 delivery records')
    need(len(applied) == 13 and all(r.get('client_bag_verified') is True for r in applied), 'SQLite client bag verification incomplete')
    need(len(unit_bytes) == 13 and len(signed_pages) == 13 and all(r.get('interrupted') is False for r in signed_pages), 'delivery unit or signed-page evidence incomplete')
    control_counts = Counter((r.get('operation'), r.get('success')) for r in controls)
    need(
        control_counts[('register', True)] == 1
        and control_counts[('ack', True)] == 13
        and control_counts[('renew', True)] == 1
        and control_counts[('cancel', True)] == 1
        and all(success is True for _, success in control_counts),
        'delivery control counts invalid (expected 1 register, 13 ack, 1 renew, 1 cancel)',
    )
    # Verify renewal occurred exclusively in Window 2 (after W2:3 and before W2 drain_start).
    renews = [r for r in controls if r.get('operation') == 'renew']
    w2_tx3 = next((r for r in txs if r.get('window') == 2 and r.get('index') == 3), None)
    w2_drain = next((r for r in measures if r.get('phase') == 'drain_start' and r.get('window') == 2), None)
    need(
        len(renews) == 1
        and w2_tx3 is not None
        and w2_drain is not None
        and rows.index(w2_tx3) < rows.index(renews[0]) < rows.index(w2_drain),
        'renewal did not occur exclusively in Window 2',
    )

    commit_to_client_all_ms = []
    commit_to_client_matched_ms = []
    for d in deliveries:
        c2c = d.get('commit_to_client_ns')
        need(number(c2c), f'commit_to_client_ns missing at W{d.get("window")}:{d.get("index")}')
        if number(c2c):
            commit_to_client_all_ms.append(c2c / 1e6)
            if d.get('label') not in ('D1', 'D2'):
                commit_to_client_matched_ms.append(c2c / 1e6)

    # Fault-delivery / cold recovery verification (Window 3 between B at 27s and D1 at 33s).
    tx_b = next((r for r in txs if r.get('window') == 3 and r.get('index') == 1), None)
    tx_d1 = next((r for r in txs if r.get('window') == 3 and r.get('index') == 2), None)
    deliv_b = next((r for r in deliveries if r.get('window') == 3 and r.get('index') == 1), None)
    manual_stops = [r for r in rows if r['event'] == 'manual_stop']
    drain_results = [r for r in rows if r['event'] == 'drain_result']
    exits = [r for r in rows if r['event'] == 'worker_exit_sample']
    need(
        bool(recovery)
        and tx_b is not None
        and tx_d1 is not None
        and deliv_b is not None
        and len(manual_stops) >= 1
        and len(drain_results) >= 1
        and len(exits) >= 2
        and recovery.get('cut') == tx_b.get('cut')
        and deliv_b.get('after_recovery') is True
        and rows.index(tx_b) < rows.index(manual_stops[0]) < rows.index(drain_results[0]) < rows.index(deliv_b) < rows.index(recovery) < rows.index(tx_d1)
        and number(recovery.get('inspect_stale_ns'))
        and recovery['inspect_stale_ns'] <= COLD_INSPECT_DEADLINE_NS
        and number(recovery.get('offline_drain_ns'))
        and number(recovery.get('age_wait_ns'))
        and number(recovery.get('resume_ns'))
        and recovery.get('completed_before_d1') is True
        and nonnegative_int(recovery.get('d1_headroom_ns'))
        and recovery['d1_headroom_ns'] > 0
        and nonnegative_int(recovery.get('post_drain_wal_ids'))
        and recovery['post_drain_wal_ids'] <= LOW_709_WAL_LIMIT
        and nonnegative_int(recovery.get('activation_work'))
        and recovery['activation_work'] <= ACTIVATION_WORK_LIMIT,
        'cold recovery fault-delivery or bounds check failed',
    )

    # Telemetry: copied_images, probes, visits, affected_keys, head_serialized_bytes (accounting for restart reset).
    telemetry = [r for r in rows if r['event'] == 'ms145_telemetry']
    t_warmup = next((r for r in telemetry if r.get('phase') == 'warmup'), None)
    t_pre_kill = next((r for r in telemetry if r.get('phase') == 'pre_kill'), None)
    t_resume = next((r for r in telemetry if r.get('phase') == 'resume'), None)
    t_w3_d2 = next((r for r in telemetry if r.get('phase') == 'transaction' and r.get('window') == 3 and r.get('index') == 3), None)
    head_serialized_bytes_total = None
    if all(r is not None and nonnegative_int(r.get('head_serialized_bytes')) for r in (t_warmup, t_pre_kill, t_resume, t_w3_d2)):
        pre_delta = t_pre_kill['head_serialized_bytes'] - t_warmup['head_serialized_bytes']
        post_delta = t_w3_d2['head_serialized_bytes'] - t_resume['head_serialized_bytes']
        if pre_delta >= 0 and post_delta >= 0:
            head_serialized_bytes_total = pre_delta + post_delta
    need(head_serialized_bytes_total is not None and head_serialized_bytes_total > 0, 'head_serialized_bytes accounting missing')

    tx_telemetry = [r for r in telemetry if r.get('phase') in ('transaction', 'pre_kill')]
    copied_images_samples = [
        r['status_access']['copied_images']
        for r in tx_telemetry
        if type(r.get('status_access')) is dict and nonnegative_int(r['status_access'].get('copied_images'))
    ]
    probes_samples = [
        r['status_access']['probes']
        for r in tx_telemetry
        if type(r.get('status_access')) is dict and nonnegative_int(r['status_access'].get('probes'))
    ]
    visits_samples = [
        r['status_access']['visits']
        for r in tx_telemetry
        if type(r.get('status_access')) is dict and nonnegative_int(r['status_access'].get('visits'))
    ]
    affected_keys_samples = [
        r['status_access']['affected_keys']
        for r in tx_telemetry
        if type(r.get('status_access')) is dict and nonnegative_int(r['status_access'].get('affected_keys'))
    ]
    need(len(tx_telemetry) == 12 and len(copied_images_samples) == 12, 'status_access telemetry missing or duplicated')

    # Matched PostgreSQL 18.7 persistent-connection comparator checks.
    comp_matched_tx = comparator.get('matched_10', {}).get('tx_ms', {}).get('median') if type(comparator.get('matched_10')) is dict else None
    comp_matched_recomp = comparator.get('matched_10', {}).get('recompute_ms', {}).get('median') if type(comparator.get('matched_10')) is dict else None
    comp_dist_tx = comparator.get('distinguishing_2', {}).get('tx_ms', {}).get('median') if type(comparator.get('distinguishing_2')) is dict else None
    comp_dist_recomp = comparator.get('distinguishing_2', {}).get('recompute_ms', {}).get('median') if type(comparator.get('distinguishing_2')) is dict else None
    need(
        comparator.get('arm') == expected_arm
        and comparator.get('pair') == expected_pair
        and comparator.get('warm_cache_bias') is True
        and comparator.get('guarantees') == 'query_only_no_pi01_durability_or_delivery'
        and comparator.get('query_count') == 6
        and type(comparator.get('cuts')) is list
        and len(comparator['cuts']) == 12
        and all(number(v) for v in (comp_matched_tx, comp_matched_recomp, comp_dist_tx, comp_dist_recomp)),
        'PostgreSQL comparator evidence missing or invalid',
    )

    need(
        complete.get('arm') == expected_arm
        and complete.get('pair') == expected_pair
        and complete.get('transactions') == 12
        and complete.get('logical_mutations') == 42,
        'completion summary mismatch',
    )

    work_proxy = phases['work']['proxy']
    drain_proxy = phases['drain']['proxy']
    recovery_proxy = phases['recovery']['proxy']
    idle_proxy = phases['idle']['proxy']
    warmup_proxy = phases['warmup']['proxy']

    summary_metrics = {
        'commit_to_read_ms': statistics.median(commit_to_read_all_ms) if commit_to_read_all_ms else None,
        'commit_to_read_matched_ms': statistics.median(commit_to_read_matched_ms) if commit_to_read_matched_ms else None,
        'commit_to_client_ms': statistics.median(commit_to_client_all_ms) if commit_to_client_all_ms else None,
        'commit_to_client_matched_ms': statistics.median(commit_to_client_matched_ms) if commit_to_client_matched_ms else None,
        'max_schedule_miss_ms': max(schedule_misses_ms) if schedule_misses_ms else None,
        'work_worker_cpu_s': work_worker_cpu_s,
        'copied_images_median': statistics.median(copied_images_samples) if copied_images_samples else None,
        'copied_images_max': max(copied_images_samples) if copied_images_samples else None,
        'affected_keys_median': statistics.median(affected_keys_samples) if affected_keys_samples else None,
        'probes_median': statistics.median(probes_samples) if probes_samples else None,
        'visits_median': statistics.median(visits_samples) if visits_samples else None,
        'head_serialized_bytes': head_serialized_bytes_total,
        'work_proxy_requests': work_proxy['requests'] if work_proxy else None,
        'work_put_requests': work_proxy['operations']['PUT']['requests'] if work_proxy else None,
        'work_get_requests': work_proxy['operations']['GET']['requests'] if work_proxy else None,
        'work_list_requests': work_proxy['operations']['LIST']['requests'] if work_proxy else None,
        'work_put_bytes': work_proxy['put_request_bytes'] if work_proxy else None,
        'total_proxy_requests': total_proxy['requests'] if total_proxy else None,
        'total_put_bytes': total_proxy['put_request_bytes'] if total_proxy else None,
        'warmup_proxy_requests': warmup_proxy['requests'] if warmup_proxy else None,
        'drain_proxy_requests': drain_proxy['requests'] if drain_proxy else None,
        'drain_put_bytes': drain_proxy['put_request_bytes'] if drain_proxy else None,
        'recovery_proxy_requests': recovery_proxy['requests'] if recovery_proxy else None,
        'recovery_put_bytes': recovery_proxy['put_request_bytes'] if recovery_proxy else None,
        'idle_proxy_requests': idle_proxy['requests'] if idle_proxy else None,
        'idle_proxy_bytes': (idle_proxy['request_bytes'] + idle_proxy['response_bytes']) if idle_proxy else None,
        'inspect_stale_ms': recovery['inspect_stale_ns'] / 1e6 if number(recovery.get('inspect_stale_ns')) else None,
        'offline_drain_ms': recovery['offline_drain_ns'] / 1e6 if number(recovery.get('offline_drain_ns')) else None,
        'age_wait_ms': recovery['age_wait_ns'] / 1e6 if number(recovery.get('age_wait_ns')) else None,
        'resume_ms': recovery['resume_ns'] / 1e6 if number(recovery.get('resume_ns')) else None,
        'inspect_plus_resume_ms': (
            (recovery['inspect_stale_ns'] + recovery['resume_ns']) / 1e6
            if number(recovery.get('inspect_stale_ns')) and number(recovery.get('resume_ns'))
            else None
        ),
        'total_ex_age_wait_ms': (
            (recovery['inspect_stale_ns'] + recovery['offline_drain_ns'] + recovery['resume_ns']) / 1e6
            if all(number(recovery.get(k)) for k in ('inspect_stale_ns', 'offline_drain_ns', 'resume_ns'))
            else None
        ),
        'activation_work': recovery.get('activation_work') if nonnegative_int(recovery.get('activation_work')) else None,
        'first_cold_update_ms': (
            first_cold['commit_to_read_ns'] / 1e6
            if number(first_cold.get('commit_to_read_ns'))
            else None
        ),
        'first_cold_update_client_ms': (
            first_cold['commit_to_client_ns'] / 1e6
            if number(first_cold.get('commit_to_client_ns'))
            else None
        ),
        'init_ready_ms': warmup['init_ready_ns'] / 1e6 if number(warmup.get('init_ready_ns')) else None,
        'scan_build_ms': warmup['scan_build_ns'] / 1e6 if number(warmup.get('scan_build_ns')) else None,
        'indexed_replace_ms': warmup['indexed_replace_ns'] / 1e6 if number(warmup.get('indexed_replace_ns')) else None,
        'initial_snapshot_ms': warmup['initial_snapshot_ns'] / 1e6 if number(warmup.get('initial_snapshot_ns')) else None,
        'low_709_wal_ids_used': recovery.get('post_drain_wal_ids'),
        'settled_objects_max': max((w['settled_objects'] for w in reclamation_windows), default=None),
        'settled_bytes_max': max((w['settled_bytes'] for w in reclamation_windows), default=None),
        'proxy_peak_objects': proxy_peak_objects,
        'proxy_peak_bytes': proxy_peak_bytes,
        'worker_exit_peak_rss_bytes': max((r['peak_rss_bytes'] for r in exits), default=None),
        'worker_exit_cpu_seconds': sum(r['cpu_seconds'] for r in exits) if exits else None,
        'pg_matched_tx_ms': comp_matched_tx,
        'pg_matched_recompute_ms': comp_matched_recomp,
        'pg_distinguishing_tx_ms': comp_dist_tx,
        'pg_distinguishing_recompute_ms': comp_dist_recomp,
    }

    provenance = {
        'source_revision': pin_row.get('source_revision'),
        'source_tree_sha256': pin_row.get('source_tree_sha256'),
        'binary_sha256': pin_row.get('binary_sha256'),
        'postgresql_settings_sha256': pin_row.get('postgresql_settings_sha256'),
        'postgresql_version': pin_row.get('postgresql_version'),
        'silo_image': pin_row.get('silo_image'),
        'docker_daemon_id': start_row.get('daemon_id'),
    }

    return {
        'case': expected_case,
        'arm': expected_arm,
        'pair': expected_pair,
        'status': 'incomplete' if issues else 'observed',
        'issues': issues,
        'provenance': provenance,
        'fixture_id': start_row.get('fixture_id'),
        'cut_bags': cut_bags,
        'metrics': summary_metrics,
        'phases': phases,
        'reclamation_windows': reclamation_windows,
        'compaction_and_l0_removal_observed': compaction_observed,
        'postgres_comparator': {
            'warm_cache_bias': comparator.get('warm_cache_bias'),
            'guarantees': comparator.get('guarantees'),
            'connection_mode': comparator.get('connection_mode'),
            'index_created': comparator.get('index_created'),
            'matched_10': comparator.get('matched_10'),
            'distinguishing_2': comparator.get('distinguishing_2'),
        },
    }


def compare_pairs(pair_small, pair_large, metric_names):
    """Compute Δ_i = Large_i − Small_i, [min Δ, max Δ], median ratio, and Δ / Δ_row slope."""
    result = {}
    for name in metric_names:
        s_vals = [pair_small[i]['metrics'].get(name) for i in range(3)]
        l_vals = [pair_large[i]['metrics'].get(name) for i in range(3)]
        if not all(number(v) for v in s_vals + l_vals):
            result[name] = None
            continue
        deltas = [l - s for s, l in zip(s_vals, l_vals)]
        rel_deltas = [((l - s) / s if s > 0 else None) for s, l in zip(s_vals, l_vals)]
        s_med = statistics.median(s_vals)
        l_med = statistics.median(l_vals)
        d_med = statistics.median(deltas)
        sign_agrees = (
            all(d > 0 for d in deltas)
            or all(d < 0 for d in deltas)
            or all(d == 0 for d in deltas)
        )
        result[name] = {
            'small': s_vals,
            'large': l_vals,
            'small_median': s_med,
            'large_median': l_med,
            'deltas': deltas,
            'min_delta': min(deltas),
            'median_delta': d_med,
            'max_delta': max(deltas),
            'rel_deltas': rel_deltas,
            'large_over_small_median_ratio': (l_med / s_med) if s_med > 0 else None,
            'delta_per_row_slope': d_med / DELTA_ROWS,
            'per_pair_slopes': [d / DELTA_ROWS for d in deltas],
            'sign_agrees': sign_agrees,
        }
    return result


def _all_pairs_rel_below(comp, rel_limit, abs_noise=None):
    if comp is None:
        return False
    for d, r in zip(comp['deltas'], comp['rel_deltas']):
        rel_ok = r is not None and abs(r) < rel_limit
        abs_ok = abs_noise is not None and abs(d) <= abs_noise
        if not (rel_ok or abs_ok):
            return False
    return True


def _all_pairs_positive_rise(comp, rel_threshold, min_abs=None):
    if comp is None:
        return False
    for d, r in zip(comp['deltas'], comp['rel_deltas']):
        if r is None or d <= 0 or r < rel_threshold:
            return False
        if min_abs is not None and d <= min_abs:
            return False
    return True


def classify_hypothesis(pair_comparisons, campaign_complete, campaign_issues):
    """Deterministic H1 / H2 / H3 / INCONCLUSIVE classifier per docs/planning/ms145.md §3.2."""
    if not campaign_complete:
        return {
            'verdict': 'INCONCLUSIVE',
            'reasons': list(campaign_issues) or ['campaign incomplete or safety/bounds check failed'],
            'checks': {},
            'next_action': 'Stop expansion, retain failed evidence verbatim, and propose the narrowest diagnostic/safety follow-up.',
        }

    c2r = pair_comparisons.get('commit_to_read_ms')
    c2c = pair_comparisons.get('commit_to_client_ms')
    cpu = pair_comparisons.get('work_worker_cpu_s')
    work_req = pair_comparisons.get('work_proxy_requests')
    total_req = pair_comparisons.get('total_proxy_requests')
    head_bytes = pair_comparisons.get('head_serialized_bytes')
    put_bytes = pair_comparisons.get('work_put_bytes')
    cold_compute = pair_comparisons.get('inspect_plus_resume_ms')
    act_work = pair_comparisons.get('activation_work')

    if any(m is None for m in (c2r, c2c, cpu, work_req, total_req, head_bytes, put_bytes, cold_compute, act_work)):
        return {
            'verdict': 'INCONCLUSIVE',
            'reasons': ['missing required classification metrics'],
            'checks': {},
            'next_action': 'Stop expansion, retain failed evidence verbatim, and propose the narrowest diagnostic/safety follow-up.',
        }

    warm_flat_all = (
        _all_pairs_rel_below(c2r, 0.10, abs_noise=10.0)
        and _all_pairs_rel_below(c2c, 0.10, abs_noise=10.0)
        and _all_pairs_rel_below(cpu, 0.10, abs_noise=0.010)
        and _all_pairs_rel_below(work_req, 0.10)
        and _all_pairs_rel_below(total_req, 0.10)
    )
    warm_flat_h3 = (
        _all_pairs_rel_below(c2r, 0.10, abs_noise=10.0)
        and _all_pairs_rel_below(c2c, 0.10, abs_noise=10.0)
        and _all_pairs_rel_below(work_req, 0.10)
    )
    warm_material_rise = (
        _all_pairs_positive_rise(cpu, 0.15, min_abs=0.010)
        or _all_pairs_positive_rise(c2r, 0.15, min_abs=10.0)
    )
    head_rise = _all_pairs_positive_rise(head_bytes, 0.35)
    put_rise = _all_pairs_positive_rise(put_bytes, 0.15)
    head_or_put_rise = head_rise or put_rise
    head_and_put_flat = _all_pairs_rel_below(head_bytes, 0.35) and _all_pairs_rel_below(put_bytes, 0.15)

    cold_compute_rise = _all_pairs_positive_rise(cold_compute, 0.25)
    act_work_rise = _all_pairs_positive_rise(act_work, 0.25)
    act_work_ge_70m = all(v >= 70_000_000 for v in act_work['large'])
    act_work_lt_65m = all(v < 65_000_000 for v in act_work['large'])
    cold_rise = cold_compute_rise or act_work_rise or act_work_ge_70m
    cold_flat = (
        _all_pairs_rel_below(cold_compute, 0.25)
        and _all_pairs_rel_below(act_work, 0.25)
        and act_work_lt_65m
    )

    checks = {
        'warm_flat_all': warm_flat_all,
        'warm_flat_h3': warm_flat_h3,
        'warm_material_rise': warm_material_rise,
        'head_rise': head_rise,
        'put_rise': put_rise,
        'head_and_put_flat': head_and_put_flat,
        'cold_compute_rise': cold_compute_rise,
        'activation_work_rise': act_work_rise,
        'activation_work_ge_70m': act_work_ge_70m,
        'activation_work_lt_65m': act_work_lt_65m,
        'cold_rise': cold_rise,
        'cold_flat': cold_flat,
    }

    if warm_flat_all and head_and_put_flat and cold_flat:
        return {
            'verdict': 'H1',
            'reasons': [
                'All 3 pairs show warm latency, CPU, and proxy requests within <10% (or <=10 ms), '
                'head_serialized_bytes <35%, work PUT bytes <15%, cold compute and activation_work <25% with activation_work <65M.'
            ],
            'checks': checks,
            'next_action': (
                'Fixed remote commit/poll/settlement cost dominates warm economics within the 32-row cap. '
                'Prioritize reducing fixed commit/request/poll amplification and proving reclamation equilibrium/Low-ID rollover (#624), '
                'retaining whole-image 0head/hydration removal as a prerequisite before lifting the 32-row cap.'
            ),
        }

    if warm_material_rise:
        return {
            'verdict': 'H2',
            'reasons': [
                'All 3 pairs show material warm work-phase worker CPU or commit->read increase (>=15% and >10 ms).'
            ],
            'checks': checks,
            'next_action': (
                'Commission a bounded ADR 0024 state-locality improvement: remove whole-image Lifecycle.coverage from 0head, '
                'replace View::apply full clone with affected-key staging, and replace chunks(1) cold hydration with indexed state loading.'
            ),
        }

    if warm_flat_h3 and (head_or_put_rise or cold_rise):
        return {
            'verdict': 'H3',
            'reasons': [
                'All 3 pairs show warm commit->read, commit->client, and work-phase proxy requests within <10% (or <=10 ms), '
                'while head_serialized_bytes (>=35%), work PUT bytes (>=15%), cold compute (>=25%), or activation_work (>=25% or >=70M) rose materially.'
            ],
            'checks': checks,
            'next_action': (
                'Commission one bounded state-locality + 0head/cold-hydration milestone under ADR 0024 to remove the 32-row cold/head wall, '
                'explicitly documenting via the U / V screen that fixed remote commit/poll/settlement work still dominates warm cost.'
            ),
        }

    if head_or_put_rise and cold_rise:
        return {
            'verdict': 'H2',
            'reasons': [
                'All 3 pairs show both head/PUT byte rise and cold compute/activation_work rise outside the warm-flat band.'
            ],
            'checks': checks,
            'next_action': (
                'Commission a bounded ADR 0024 state-locality improvement: remove whole-image Lifecycle.coverage from 0head, '
                'replace View::apply full clone with affected-key staging, and replace chunks(1) cold hydration with indexed state loading.'
            ),
        }

    # Explain why the run fell into INCONCLUSIVE (e.g., disagreeing pair signs or unclassifiable intermediate shift).
    disagreeing = [
        name
        for name, comp in (
            ('commit_to_read_ms', c2r),
            ('work_worker_cpu_s', cpu),
            ('head_serialized_bytes', head_bytes),
            ('work_put_bytes', put_bytes),
            ('inspect_plus_resume_ms', cold_compute),
            ('activation_work', act_work),
        )
        if not comp['sign_agrees']
    ]
    reasons = []
    if disagreeing:
        reasons.append('pair signs disagree on: ' + ', '.join(disagreeing))
    else:
        reasons.append('observed shifts fall in an intermediate band not matching H1, H2, or H3 across all 3 pairs')
    return {
        'verdict': 'INCONCLUSIVE',
        'reasons': reasons,
        'checks': checks,
        'next_action': 'Stop expansion, retain failed evidence verbatim, and propose the narrowest diagnostic/safety follow-up.',
    }


COMPARISON_METRICS = (
    # Warm maintenance
    'commit_to_read_ms',
    'commit_to_read_matched_ms',
    'commit_to_client_ms',
    'commit_to_client_matched_ms',
    'work_worker_cpu_s',
    'copied_images_median',
    'copied_images_max',
    'affected_keys_median',
    'probes_median',
    'visits_median',
    'head_serialized_bytes',
    'work_proxy_requests',
    'work_put_requests',
    'work_get_requests',
    'work_list_requests',
    'work_put_bytes',
    'total_proxy_requests',
    'total_put_bytes',
    # Drain & idle separation
    'warmup_proxy_requests',
    'drain_proxy_requests',
    'drain_put_bytes',
    'recovery_proxy_requests',
    'recovery_put_bytes',
    'idle_proxy_requests',
    'idle_proxy_bytes',
    # Cold recovery
    'inspect_stale_ms',
    'offline_drain_ms',
    'age_wait_ms',
    'resume_ms',
    'inspect_plus_resume_ms',
    'total_ex_age_wait_ms',
    'activation_work',
    'first_cold_update_ms',
    'first_cold_update_client_ms',
    # Setup / lifecycle
    'init_ready_ms',
    'scan_build_ms',
    'indexed_replace_ms',
    'initial_snapshot_ms',
    # Reclamation & physical bounds
    'low_709_wal_ids_used',
    'settled_objects_max',
    'settled_bytes_max',
    'proxy_peak_objects',
    'proxy_peak_bytes',
    'worker_exit_peak_rss_bytes',
    'worker_exit_cpu_seconds',
    # Matched PostgreSQL 18.7 comparator
    'pg_matched_tx_ms',
    'pg_matched_recompute_ms',
    'pg_distinguishing_tx_ms',
    'pg_distinguishing_recompute_ms',
)


def reduce_campaign(rows, *, trace_sha256=None):
    grouped = []
    current = None
    for row in rows:
        if row['event'] == 'fixture_start':
            if current is not None:
                grouped.append(current)
            current = []
        if current is not None:
            current.append(row)
    if current is not None:
        grouped.append(current)

    campaign_issues = []
    if len(grouped) != len(EXPECTED_SCHEDULE):
        campaign_issues.append(f'expected {len(EXPECTED_SCHEDULE)} fixtures, got {len(grouped)}')

    fixtures = []
    fixture_ids = set()
    common_prov = None
    by_arm_pair = {}
    for index, f_rows in enumerate(grouped):
        if index < len(EXPECTED_SCHEDULE):
            exp_arm, exp_pair = EXPECTED_SCHEDULE[index]
        else:
            exp_arm, exp_pair = 'unexpected', index
        report = reduce_fixture(f_rows, exp_arm, exp_pair)
        fid = report.pop('fixture_id')
        prov = report['provenance']
        prov_tuple = tuple(prov.get(k) for k in (
            'source_revision',
            'source_tree_sha256',
            'binary_sha256',
            'postgresql_settings_sha256',
            'postgresql_version',
            'silo_image',
            'docker_daemon_id',
        ))
        if (type(fid) is not str
                or not fid
                or fid in fixture_ids
                or any(type(v) is not str or not v for v in prov_tuple)
                or (common_prov is not None and prov_tuple != common_prov)):
            report['issues'].append('fixture reuse or campaign provenance mismatch')
            report['status'] = 'incomplete'
        if type(fid) is str and fid:
            fixture_ids.add(fid)
        if common_prov is None and all(type(v) is str and v for v in prov_tuple):
            common_prov = prov_tuple
        if report['status'] != 'observed':
            campaign_issues.append(f"{report['case']}: {', '.join(report['issues'])}")
        by_arm_pair[(exp_arm, exp_pair)] = report
        fixtures.append(report)

    # Cross-pair matched & distinguishing bag checks (Small_i vs Large_i).
    pair_comparisons = {}
    if all((arm, p) in by_arm_pair for arm in ('small', 'large') for p in (0, 1, 2)):
        pair_small = [by_arm_pair[('small', p)] for p in range(3)]
        pair_large = [by_arm_pair[('large', p)] for p in range(3)]
        for p in range(3):
            s_bags = pair_small[p]['cut_bags']
            l_bags = pair_large[p]['cut_bags']
            for w in (1, 2, 3):
                for i in range(4):
                    if (w, i) not in s_bags or (w, i) not in l_bags:
                        campaign_issues.append(f'pair {p} missing cut W{w}:{i}')
                        continue
                    if (w, i) == (3, 2):
                        if s_bags[(w, i)]['sales'] == l_bags[(w, i)]['sales'] or s_bags[(w, i)]['q4'] == l_bags[(w, i)]['q4']:
                            campaign_issues.append(f'pair {p} distinguishing cut D1 failed to diverge')
                    else:
                        if s_bags[(w, i)]['sales'] != l_bags[(w, i)]['sales'] or s_bags[(w, i)]['q4'] != l_bags[(w, i)]['q4']:
                            campaign_issues.append(f'pair {p} matched cut W{w}:{i} diverged between Small and Large')
        pair_comparisons = compare_pairs(pair_small, pair_large, COMPARISON_METRICS)
    else:
        campaign_issues.append('missing one or more paired (Small, Large) fixtures')

    # Strip internal cut_bags from sanitized fixture output (already validated above).
    sanitized_fixtures = []
    for f in fixtures:
        sanitized = {k: v for k, v in f.items() if k != 'cut_bags'}
        sanitized_fixtures.append(sanitized)

    campaign_complete = (
        len(fixtures) == len(EXPECTED_SCHEDULE)
        and all(f['status'] == 'observed' for f in fixtures)
        and not campaign_issues
    )
    classification = classify_hypothesis(pair_comparisons, campaign_complete, campaign_issues)

    provenance = {
        'source_revision': common_prov[0] if common_prov else None,
        'source_tree_sha256': common_prov[1] if common_prov else None,
        'binary_sha256': common_prov[2] if common_prov else None,
        'trace_sha256': trace_sha256,
        'postgresql_settings_sha256': common_prov[3] if common_prov else None,
        'postgresql_version': common_prov[4] if common_prov else None,
        'silo_image': common_prov[5] if common_prov else None,
        'docker_daemon_id': common_prov[6] if common_prov else None,
    }

    return {
        'scope': (
            'Bounded MS-145 paired diagnostic (Small=5 images vs Large=31->32 images, Q4 EXISTS indexed + 5 base views + '
            'real SQLite client delivery + Window 3 cold Low/709 recovery). '
            'PostgreSQL comparator is query-only (warm_cache_bias=True, no PI-01 durability/delivery/recovery guarantees).'
        ),
        'schedule': EXPECTED_CASES,
        'provenance': provenance,
        'campaign_complete': campaign_complete,
        'campaign_issues': campaign_issues,
        'classification': classification,
        'pair_comparisons': pair_comparisons,
        'fixtures': sanitized_fixtures,
    }


def load(path):
    with Path(path).open('rb') as source:
        data = source.read(LIMIT + 1)
    if len(data) > LIMIT:
        raise ValueError('input exceeds size limit')
    trace_sha256 = hashlib.sha256(data).hexdigest()
    rows = []
    for line in data.decode('utf-8').splitlines():
        if line.startswith('exit '):
            match = re.fullmatch(
                r'exit (?:init|resume) manual peak_rss_bytes ([0-9]+) cpu_s ([0-9.]+) elapsed_s ([0-9.]+)',
                line,
            )
            if not match:
                raise ValueError('invalid worker exit')
            rows.append({
                'event': 'worker_exit_sample',
                'peak_rss_bytes': int(match[1]),
                'cpu_seconds': float(match[2]),
                'elapsed_seconds': float(match[3]),
            })
            continue
        if line.startswith(('scenario ', 'inventory ')):
            continue
        if not line.strip():
            continue
        row = json.loads(line)
        if type(row) is not dict or type(row.get('event')) is not str:
            raise ValueError('invalid record')
        rows.append(row)
    return rows, trace_sha256


def render_markdown(report):
    prov = report['provenance']
    cls = report['classification']
    lines = [
        '# MS-145 Diagnostic Summary',
        '',
        f"- **Campaign complete:** `{report['campaign_complete']}`",
        f"- **Hypothesis verdict:** **`{cls['verdict']}`**",
        f"- **Source revision:** `{prov.get('source_revision')}`",
        f"- **Source tree SHA-256:** `{prov.get('source_tree_sha256')}`",
        f"- **Binary SHA-256:** `{prov.get('binary_sha256')}`",
        f"- **Trace SHA-256:** `{prov.get('trace_sha256')}`",
        f"- **PostgreSQL settings SHA-256:** `{prov.get('postgresql_settings_sha256')}` (PG `{prov.get('postgresql_version')}`)",
        f"- **Silo image:** `{prov.get('silo_image')}`",
        f"- **Docker daemon ID:** `{prov.get('docker_daemon_id')}`",
        '',
        '## Classification Rationale & Next Action',
        '',
    ]
    for reason in cls.get('reasons', []):
        lines.append(f'- {reason}')
    lines.append(f"- **Next action:** {cls.get('next_action')}")
    lines.extend([
        '',
        '## Per-Pair Comparison (`Δ_i = Large_i − Small_i`, `Δ_row = 26`)',
        '',
        '| Metric | Small median | Large median | Median Δ | `[min Δ, max Δ]` | Large / Small | Δ / Δ_row |',
        '| --- | ---: | ---: | ---: | --- | ---: | ---: |',
    ])
    for name in COMPARISON_METRICS:
        comp = report['pair_comparisons'].get(name)
        if comp is None:
            continue
        ratio = f"{comp['large_over_small_median_ratio']:.3f}×" if comp['large_over_small_median_ratio'] is not None else 'n/a'
        lines.append(
            f"| `{name}` | {comp['small_median']:.3f} | {comp['large_median']:.3f} | "
            f"{comp['median_delta']:+.3f} | `[{comp['min_delta']:+.3f}, {comp['max_delta']:+.3f}]` | "
            f"{ratio} | {comp['delta_per_row_slope']:+.4f} |"
        )
    lines.extend([
        '',
        '> **Comparator disclosure:** The matched PostgreSQL 18.7 persistent-connection comparator has '
        '`warm_cache_bias=True` and `guarantees=query_only_no_pi01_durability_or_delivery` (omits PI-01 object authority, '
        'resumable subscription envelopes, transactional SQLite client cursors, group quarantine, and empty-worker recovery).',
        '',
    ])
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('private_log', type=Path)
    parser.add_argument('--json-out', type=Path)
    parser.add_argument('--markdown-out', type=Path)
    args = parser.parse_args(argv)
    try:
        rows, trace_sha256 = load(args.private_log)
        report = reduce_campaign(rows, trace_sha256=trace_sha256)
        rendered_json = json.dumps(report, sort_keys=True, indent=2, allow_nan=False) + '\n'
        if args.json_out:
            args.json_out.write_text(rendered_json, encoding='utf-8')
        else:
            print(rendered_json, end='')
        if args.markdown_out:
            args.markdown_out.write_text(render_markdown(report), encoding='utf-8')
    except (OSError, UnicodeError, ValueError, TypeError, KeyError) as exc:
        raise SystemExit(f'invalid or unreadable private evidence: {exc}') from None


if __name__ == '__main__':
    main()
