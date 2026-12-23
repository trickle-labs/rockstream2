"""Reduce private MS-140 economics output to bounded, identifier-free observations."""
import argparse
from collections import Counter
import importlib.util
import json
import math
import re
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'scripts'))
spec = importlib.util.spec_from_file_location('native_ms140_costs', ROOT / 'scripts/native_ms140_costs.py')
costs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(costs)
EXPECTED = [f'{arm}-{rep}' for arm, rep in costs.schedule()]
LIMIT = 256 << 20


def number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def values(rows, event, field):
    result = [row.get(field) for row in rows if row['event'] == event]
    return result if all(number(v) for v in result) else None


def distribution(items):
    if items is None:
        return None
    return {'count': len(items), 'min': min(items, default=None),
            'max': max(items, default=None), 'values': items}


def nonnegative_int(value):
    return type(value) is int and value >= 0


def inventory(value):
    return (type(value) is dict and all(type(k) is str and k and nonnegative_int(v) for k, v in value.items()))


def wal_key(key):
    match = re.search(r'/wal/([0-9]+)\.sst$', key) if type(key) is str else None
    return int(match.group(1)) if match else None


def views(value):
    if type(value) is not list:
        return None
    result = []
    for view in value:
        sst = view.get('sst') if type(view) is dict else None
        key = sst.get('id') if type(sst) is dict else None
        if type(key) is not str or not key or '/' in key:
            return None
        result.append(key)
    return result if len(set(result)) == len(result) else None


def reclamation_evidence(rows, mutations, need):
    refs = [r for r in rows if r['event'] == 'ms140_economics_references']
    claims = [r for r in rows if r['event'] == 'ms140_economics_reclamation']
    windows = [r for r in rows if r['event'] == 'ms140_economics_window']
    need([r.get('window') for r in refs] == [1, 2, 3]
         and [r.get('window') for r in claims] == [1, 2, 3], 'reclamation references missing or reordered')
    result, previous_debts, compactions = [], None, []
    writes = {key for m in mutations if type(m) is dict and m.get('method') == 'PUT'
              and m.get('outcome') == 'response' and type(m.get('status')) is int and 200 <= m['status'] < 300
              for key in m.get('keys', []) if type(key) is str}
    for index, (claim, ref, window) in enumerate(zip(claims, refs, windows), 1):
        lists = [claim.get(k) for k in ('written_wal', 'reclaimed_wal', 'previous_wal')]
        valid_lists = all(type(v) is list and all(type(k) is str and wal_key(k) is not None for k in v)
                          and len(v) == len(set(v)) for v in lists)
        start, end = claim.get('inventory_start'), ref.get('inventory')
        valid = valid_lists and inventory(start) and inventory(end)
        need(valid and claim.get('window') == ref.get('window') == window.get('window') == index,
             'invalid reclamation inventory or keys')
        if not valid:
            continue
        written, reclaimed, prior = map(set, lists)
        starts = [r.get('monotonic_ns') for r in rows if r['event'] == 'ms140_economics_measure'
                  and r.get('window') == index and r.get('phase') == 'window_start']
        end_ns = claim.get('ns')
        window_writes = {key for m in mutations if type(m) is dict and m.get('method') == 'PUT'
                         and m.get('outcome') == 'response' and type(m.get('status')) is int and 200 <= m['status'] < 300
                         and len(starts) == 1 and nonnegative_int(starts[0]) and nonnegative_int(end_ns)
                         and nonnegative_int(m.get('started_ns')) and starts[0] <= m['started_ns'] <= end_ns
                         for key in m.get('keys', []) if type(key) is str}
        need(len(starts) == 1 and nonnegative_int(starts[0]) and nonnegative_int(end_ns)
             and starts[0] <= end_ns and written <= window_writes, 'window WAL writes not established')
        actual_prior = {k for k, size in start.items() if wal_key(k) is not None and size > 0}
        removed = {key for m in mutations if type(m) is dict and m.get('method') in ('DELETE', 'MULTI_DELETE')
                   and m.get('outcome') == 'response' and m.get('delivery') == 'delivered'
                   and m.get('status') in (200, 204) and nonnegative_int(m.get('started_ns'))
                   and len(starts) == 1 and nonnegative_int(starts[0]) and nonnegative_int(end_ns)
                   and starts[0] <= m['started_ns'] <= end_ns
                   and type(m.get('before')) is dict and type(m.get('after')) is dict
                   for key in m.get('keys', []) if key in m['before'] and key in m['after'] and m['before'][key] and m['after'][key] is None}
        need(len(written) >= 4 and bool(reclaimed) and reclaimed <= written and written <= writes
             and prior == actual_prior and (reclaimed | prior) <= removed and not ((reclaimed | prior) & end.keys()),
             'WAL write or physical disappearance not established')
        replay, suffix = ref.get('replay_after_wal_id'), ref.get('verified_suffix_files')
        high = ref.get('highwaters')
        need(nonnegative_int(replay) and nonnegative_int(suffix) and suffix <= 64
             and type(high) is dict and nonnegative_int(high.get('wal_id'))
             and high['wal_id'] >= replay + suffix
             and all(wal_key(k) <= replay for k in reclaimed | prior), 'WAL replay boundary invalid')
        need(window.get('inventory_after') == end, 'settlement and reference inventories differ')
        debts = [r for r in rows if r['event'] == 'ms140_economics_debt' and r.get('window') == index]
        need(len(debts) == 1 and debts[0].get('objects') == len(end) and debts[0].get('bytes') == sum(end.values()),
             'settled object debt does not match inventory')
        need(rows.index(claim) < rows.index(ref) < rows.index(window), 'reclamation record ordering invalid')
        protected, unref, eligible, pending = (ref.get(k) for k in ('protected', 'unreferenced', 'eligible_ssts', 'delete_attempts_still_present'))
        valid_refs = (type(protected) is list and all(type(k) is str for k in protected)
                      and set(protected) <= end.keys() and inventory(unref)
                      and set(unref) == end.keys() - set(protected) and all(end[k] == v for k, v in unref.items())
                      and (eligible is None or inventory(eligible) and all(k in unref and unref[k] == v for k, v in eligible.items()))
                      and type(pending) is list and all(type(k) is str and k in end for k in pending))
        need(valid_refs, 'invalid protection or deletion debt evidence')
        need(eligible is not None, 'eligible deletion debt unavailable')
        if valid_refs:
            debt = ((len(unref), sum(unref.values())),
                    None if eligible is None else (len(eligible), sum(eligible.values())),
                    (len(set(pending)), sum(end[k] for k in set(pending))))
            if previous_debts is not None:
                need(all(a is None or b is None or (b[0] <= a[0] and b[1] <= a[1])
                         for a, b in zip(previous_debts, debt)), 'settled deletion debt grew')
            previous_debts = debt
        drains = [r for r in rows if r['event'] == 'ms140_drain_read' and r.get('window') == index]
        terminal = [r for r in rows if r['event'] == 'ms140_economics_transaction'
                    and r.get('window') == index and r.get('index') == 3]
        frontier = claim.get('retired_frontier')
        valid_frontier = (type(frontier) is list and all(type(k) is str and '/compacted/' in k for k in frontier)
                          and len(frontier) == len(set(frontier)))
        need(len(drains) == len(terminal) == 1 and inventory(drains[0].get('inventory'))
             and drains[0].get('cut') is not None and drains[0].get('cut') == terminal[0].get('cut')
             and valid_frontier and drains[0].get('frontier') == frontier
             and set(frontier) <= drains[0]['inventory'].keys() and set(frontier) <= removed
             and not (set(frontier) & end.keys()) and rows.index(drains[0]) < rows.index(claim),
             'terminal drain pin or retired L0 evidence missing')
        polls = [r for r in rows if r['event'] == 'lifecycle_maintenance'
                 and r.get('cycle') == index and r.get('stage') == 'age-collect']
        watermark = [r for r in rows if r['event'] == 'ms140_watermark_check' and r.get('window') == index]
        checks = ('completed', 'marker_cut', 'job_cut', 'sole_unused', 'stored')
        valid_polls = ([r.get('attempt') for r in polls] == list(range(9))
                       and len(drains) == 1 and rows.index(polls[5]) < rows.index(drains[0]) < rows.index(polls[6]))
        need(valid_polls, 'collection observations missing or drain misplaced')
        valid_watermark = (valid_frontier and len(watermark) == 1 and len(drains) == 1
                           and type(watermark[0].get('checks')) is dict
                           and all(watermark[0]['checks'].get(k) is True for k in checks)
                           and type(watermark[0].get('marker')) is str
                           and len(frontier) == 1
                           and frontier[0].endswith('/compacted/' + watermark[0]['marker'] + '.sst')
                           and watermark[0].get('inventory') == drains[0].get('inventory')
                           and valid_polls and rows.index(polls[5]) < rows.index(watermark[0]) < rows.index(drains[0]))
        need((not frontier and not watermark) or valid_watermark, 'watermark proof missing or invalid')
        l0 = views(ref.get('l0'))
        runs = ref.get('compacted')
        compacted = []
        if type(runs) is list:
            for run in runs:
                v = views(run.get('sst_views')) if type(run) is dict else None
                if v is None or not nonnegative_int(run.get('id')):
                    compacted = None; break
                compacted.extend(v)
        else:
            compacted = None
        need(l0 is not None and compacted is not None, 'invalid L0 or compacted references')
        if l0 is not None and compacted is not None:
            need(all(any(k.endswith('/compacted/' + v + '.sst') for k in end) for v in l0 + compacted),
                 'referenced SST missing from inventory')
            compactions.append((l0, compacted, end, bool(valid_frontier and valid_watermark and frontier and set(frontier) <= removed and not (set(frontier) & end.keys()))))
        result.append({'window': index, 'pre_drain_written_wal': len(written), 'pre_drain_reclaimed_wal': len(reclaimed),
                       'prior_wal': len(prior), 'remaining_objects': len(end), 'remaining_bytes': sum(end.values()),
                       'unreferenced_objects': len(unref) if valid_refs else None,
                       'unreferenced_bytes': sum(unref.values()) if valid_refs else None,
                       'eligible_objects': len(eligible) if valid_refs and eligible is not None else None,
                       'delete_attempts_still_present': len(set(pending)) if valid_refs else None,
                       'l0_files': len(l0) if l0 is not None else None,
                       'compacted_files': len(compacted) if compacted is not None else None,
                       'replay_after_wal_id': replay if nonnegative_int(replay) else None,
                       'verified_suffix_files': suffix if nonnegative_int(suffix) else None})
    merged = any(frontier for _, _, _, frontier in compactions) or any(len(old_l0) >= 2 and new_compacted and set(new_compacted) - set(old_compacted)
                 and all(not any(k.endswith('/compacted/' + v + '.sst') for k in new_inventory) for v in old_l0)
                 for i, (old_l0, old_compacted, _, _) in enumerate(compactions)
                 for _, new_compacted, new_inventory, _ in compactions[i+1:])
    need(merged, 'compaction and physical prior L0 removal not established')
    prior_l0_removed = any(new_compacted and any(
        not any(k.endswith('/compacted/' + v + '.sst') for k in new_inventory) for v in old_l0)
        for i, (old_l0, _, _, _) in enumerate(compactions)
        for _, new_compacted, new_inventory, _ in compactions[i+1:])
    need(prior_l0_removed, 'settled prior L0 disappearance with compaction not established')
    return result, merged


def mutation_byte_time(mutations, final_inventory):
    """Bound proxy-observed object byte-nanoseconds across mutation intervals."""
    if not mutations or not inventory(final_inventory):
        return None
    keys = {}
    for m in mutations:
        if (type(m) is not dict or not nonnegative_int(m.get('started_ns'))
                or not nonnegative_int(m.get('ended_ns')) or m['ended_ns'] < m['started_ns']
                or type(m.get('keys')) is not list or type(m.get('before')) is not dict
                or type(m.get('after')) is not dict or not all(type(k) is str for k in m['keys'])
                or len(m['keys']) != len(set(m['keys']))):
            return None
        for key in m['keys']:
            if type(key) is not str or key not in m['before'] or key not in m['after']:
                return None
            before, after = m['before'][key], m['after'][key]
            if any(v is not None and not nonnegative_int(v) for v in (before, after)):
                return None
            keys.setdefault(key, []).append((m['started_ns'], m['ended_ns'], before or 0, after or 0))
    start = min(m['started_ns'] for m in mutations)
    end = max(m['ended_ns'] for m in mutations)
    lower = upper = 0
    for key, changes in keys.items():
        changes.sort()
        cursor, value = start, 0
        for a, b, before, after in changes:
            if a < cursor or before != value:
                return None
            lower += value * (a - cursor) + min(before, after) * (b - a)
            upper += value * (a - cursor) + max(before, after) * (b - a)
            cursor, value = b, after
        if value != final_inventory.get(key, 0):
            return None
        lower += value * (end - cursor)
        upper += value * (end - cursor)
    if any(key not in keys and size for key, size in final_inventory.items()):
        return None
    return {'duration_ns': end - start, 'lower_byte_ns': lower, 'upper_byte_ns': upper}


def process_cpu(value):
    if type(value) is not str:
        return None
    match = re.fullmatch(r'(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+(?:\.\d+)?)', value)
    if not match:
        return None
    days, hours, minutes, seconds = match.groups()
    return int(days or 0) * 86400 + int(hours or 0) * 3600 + int(minutes) * 60 + float(seconds)


def phase_evidence(rows, mutations):
    measures = [r for r in rows if r['event'] == 'ms140_economics_measure']
    result = []
    for window in range(1, 4):
        for phase, begin, end in (('work', 'window_start', 'drain_start'), ('drain', 'drain_start', 'drain_end')):
            left = [r for r in measures if r.get('window') == window and r.get('phase') == begin]
            right = [r for r in measures if r.get('window') == window and r.get('phase') == end]
            if len(left) != 1 or len(right) != 1:
                continue
            a, b = left[0], right[0]
            start, finish = a.get('monotonic_ns'), b.get('monotonic_ns')
            if not nonnegative_int(start) or not nonnegative_int(finish) or finish <= start:
                continue
            selected = [r for r in rows if nonnegative_int(r.get('ns')) and start <= r['ns'] < finish]
            published = sum(r['event'] == 'ms140_economics_transaction' for r in selected)
            delivered = sum(r['event'] in ('ms140_economics_delivery', 'ms140_economics_replay') for r in selected)
            units = [r for r in selected if r['event'] == 'ms140_unit_bytes' and r.get('snapshot') is False]
            logical = sum(r.get('duplicate') is False for r in units) if all(type(r.get('duplicate')) is bool for r in units) else None
            elapsed = (finish - start) / 1e9
            transfer = {'attempts': 0, 'attempted_request_bytes': 0, 'successful_attempts': 0,
                        'successful_request_bytes': 0, 'boundary_overlaps': 0}
            for m in mutations:
                if type(m) is not dict or not nonnegative_int(m.get('started_ns')) or not nonnegative_int(m.get('ended_ns')):
                    continue
                if m['started_ns'] < finish and m['ended_ns'] >= start:
                    if m['started_ns'] < start or m['ended_ns'] >= finish or not nonnegative_int(m.get('request_bytes')):
                        transfer['boundary_overlaps'] += 1
                        continue
                    transfer['attempts'] += 1
                    transfer['attempted_request_bytes'] += m['request_bytes']
                    if m.get('outcome') == 'response' and type(m.get('status')) is int and 200 <= m['status'] < 300:
                        transfer['successful_attempts'] += 1
                        transfer['successful_request_bytes'] += m['request_bytes']
            cpu = {}
            for role in ('worker', 'postgres_postmaster'):
                x = a.get('process_roles', {}).get(role) if type(a.get('process_roles')) is dict else None
                y = b.get('process_roles', {}).get(role) if type(b.get('process_roles')) is dict else None
                if type(x) is dict and type(y) is dict and nonnegative_int(x.get('pid')) and x.get('pid') == y.get('pid'):
                    c, d = process_cpu(x.get('cpu_time')), process_cpu(y.get('cpu_time'))
                    cpu[role] = d - c if c is not None and d is not None and d >= c else None
                else:
                    cpu[role] = None
            supervisor_a, supervisor_b = a.get('supervisor_cpu_seconds'), b.get('supervisor_cpu_seconds')
            cpu['supervisor'] = (supervisor_b - supervisor_a if number(supervisor_a) and number(supervisor_b)
                                 and supervisor_b >= supervisor_a else None)
            result.append({'window': window, 'phase': phase, 'elapsed_ns': finish - start,
                           'verified_published_per_second': published / elapsed,
                           'delivered_units_per_second': delivered / elapsed,
                           'nonduplicate_nonsnapshot_units_per_second': logical / elapsed if logical is not None else None,
                           'admitted_per_second': None, 'drained_per_second': None,
                           'object_mutation_request_transfer': transfer, 'sampled_process_cpu_seconds': cpu})
    return result


def reduce_case(rows, expected):
    events = Counter(row['event'] for row in rows)
    issues = []
    def need(condition, name):
        if not condition:
            issues.append(name)
    def one(event):
        found = [r for r in rows if r['event'] == event]
        return found[0] if len(found) == 1 else {}
    case = one('ms140_case')
    complete = one('ms140_case_complete')
    start = one('fixture_start')
    pin = one('fixture_pin')
    cleanup = one('cleanup_verified')
    need(case.get('case') == expected and case.get('campaign') == 'economics', 'case identity missing or mismatched')
    need(complete.get('case') == expected and complete.get('campaign') == 'economics', 'case completion missing or mismatched')
    need(bool(start) and bool(pin) and bool(cleanup) and start.get('fixture_id') is not None
         and start.get('fixture_id') == cleanup.get('fixture_id') == pin.get('silo', {}).get('fixture_id'), 'fixture cleanup identity missing or mismatched')
    need(pin.get('postgresql_version') == '180007' and pin.get('max_requests') == 8192
         and pin.get('object_ceiling') == 768 and pin.get('byte_ceiling') == 48 << 20
         and pin.get('starting_inventory') == {}, 'fixture pin or bounds missing')
    order = [r['event'] for r in rows]
    need(all(order.count(e) == 1 for e in ('fixture_start', 'fixture_pin', 'ms140_case', 'ms140_economics_complete', 'cleanup_verified', 'ms140_case_complete'))
         and order.index('fixture_start') < order.index('fixture_pin') < order.index('ms140_case')
         < order.index('ms140_economics_complete') < order.index('cleanup_verified') < order.index('ms140_case_complete'), 'case or cleanup ordering invalid')
    need(events['failure'] == 0 and events['reconciliation_required'] == 0, 'failure or reconciliation recorded')
    need(events['silo_teardown'] == 1 and one('silo_teardown').get('removed') is True
         and events['silo_network_teardown'] == 1 and one('silo_network_teardown').get('removed') is True
         and events['silo_stop'] == 1 and one('silo_stop').get('returncode') == 0, 'teardown incomplete')
    closes = [r for r in rows if r['event'] == 'ms140_store_close']
    need(bool(closes) and all(r.get('truncated') is False for r in closes), 'object mutation trace missing or truncated')
    mutations = []
    for close in closes:
        part = close.get('mutations')
        if type(part) is not list:
            need(False, 'mutation records missing')
        else:
            mutations.extend(part)
    pending_rows = [r for r in rows if r['event'] == 'ms140_pending_mutations']
    if pending_rows:
        pending = pending_rows[0].get('mutations')
        need(len(pending_rows) == 1 and pending_rows[0].get('truncated') is False
             and type(pending) is list and pending[:len(mutations)] == mutations, 'pending mutation trace invalid')
        if type(pending) is list:
            mutations = pending
        need(False, 'pending mutation trace has no final inventory')
    reclamation, compaction_observed = reclamation_evidence(rows, mutations, need)
    mutation_counts = Counter()
    mutation_bytes = Counter()
    for mutation in mutations:
        if type(mutation) is not dict or mutation.get('method') not in ('PUT', 'DELETE', 'MULTI_DELETE'):
            need(False, 'invalid object mutation record'); continue
        method, status, outcome = mutation['method'], mutation.get('status'), mutation.get('outcome')
        category = ('success' if outcome == 'response' and type(status) is int and 200 <= status < 300 else
                    'conditional_412' if outcome == 'response' and status == 412 and method == 'PUT' else
                    'ambiguous' if outcome == 'ambiguous' else 'not_sent' if outcome == 'not_sent' else 'other')
        mutation_counts[(method, category)] += 1
        size = mutation.get('request_bytes')
        if nonnegative_int(size):
            mutation_bytes[method] += size
        else:
            need(False, 'mutation request byte count missing')
        if category == 'other':
            need(False, 'unresolved mutation outcome')
    arm = expected.rsplit('-', 1)[0]
    summary = one('ms140_economics_complete')
    need(summary.get('arm') == arm and summary.get('transactions') == 12 and summary.get('logical_mutations') == 48, 'completion counts missing or mismatched')
    transactions = [r for r in rows if r['event'] == 'ms140_economics_transaction']
    need([(r.get('window'), r.get('index')) for r in transactions] == [(w, i) for w in range(1, 4) for i in range(4)]
         and all(r.get('arm') == arm and r.get('mutations') == 4 for r in transactions), 'transaction sequence missing or mismatched')
    windows = [r for r in rows if r['event'] == 'ms140_economics_window']
    need([r.get('window') for r in windows] == [1, 2, 3] and all(r.get('arm') == arm and r.get('offered') == r.get('published') == 4 for r in windows), 'window evidence missing or mismatched')
    debts = [r for r in rows if r['event'] == 'ms140_economics_debt']
    need([r.get('window') for r in debts] == [1, 2, 3] and all(type(r.get('objects')) is int and 0 <= r['objects'] < 18 and type(r.get('bytes')) is int and 0 <= r['bytes'] < 13 * (1 << 20) // 4 for r in debts), 'settlement evidence missing or out of bounds')
    need(events['ms140_economics_start'] == 1 and events['ms140_economics_measure'] >= 13
         and events['ms140_economics_delivery_state'] == 16, 'measurement samples missing')
    count = {'one': 1, 'three': 3, 'slow': 1, 'recovery': 1, 'expiry': 1}.get(arm, 0)
    expected_delivery = {'slow': (3, 9), 'expiry': (0, 0)}.get(arm, (12 * count, 0))
    need((events['ms140_economics_delivery'], events['ms140_economics_replay']) == expected_delivery,
         'delivery observations missing')
    need(events['ms140_economics_recovery'] == (1 if arm == 'recovery' else 0)
         and events['ms140_economics_resnapshot'] == (3 if arm == 'expiry' else 0), 'arm-specific evidence missing')
    if arm == 'recovery':
        reservation = one('ms140_economics_reservation')
        recovery = one('ms140_economics_recovery')
        b = next((r for r in transactions if r.get('window') == 3 and r.get('index') == 1), {})
        c = next((r for r in transactions if r.get('window') == 3 and r.get('index') == 2), {})
        need(reservation.get('window') == 3 and reservation.get('wal_ids') == 11
             and reservation.get('available') == 21 and bool(b) and bool(c) and bool(recovery)
             and b.get('cut') is not None and recovery.get('cut') == b.get('cut') and rows.index(b) < rows.index(recovery) < rows.index(c),
             'recovery window or WAL reservation invalid')
    required_units = 4 if arm == 'expiry' else 13 * count
    need(events['oracle'] >= 13 and events['observed'] >= 13 and events['feedback'] >= 13
         and events['ms140_wire'] > 0 and events['worker_exit_sample'] >= (2 if arm == 'recovery' else 1)
         and events['ms140_pull'] >= required_units and events['ms140_signed_page'] >= required_units
         and events['ms140_applied'] >= required_units
         and (arm != 'recovery' or events['manual_stop'] >= 1 and events['drain_result'] >= 1)
         and (arm != 'expiry' or events['ms140_economics_expiry'] == 3),
         'oracle, feedback, delivery, recovery or wire evidence missing')
    timings = {}
    for event, field in [('ms140_economics_transaction', 'source_capture_ns'), ('ms140_economics_warmup', 'elapsed_ns'), ('ms140_economics_delivery', 'offer_to_client_ns'), ('ms140_economics_replay', 'offer_to_client_ns'), ('ms140_economics_replay', 'elapsed_ns'), ('ms140_economics_transaction', 'schedule_miss_ns'), ('ms140_economics_transaction', 'offer_to_verified_read_ns'), ('ms140_economics_transaction', 'commit_to_read_ns'), ('ms140_economics_delivery', 'commit_to_client_ns'), ('ms140_economics_replay', 'commit_to_client_ns'), ('ms140_economics_recovery', 'elapsed_ns'), ('ms140_economics_resnapshot', 'elapsed_ns'), ('ms140_control', 'latency_ns'), ('ms140_pull', 'latency_ns')]:
        timings[event + '.' + field] = distribution(values(rows, event, field))
    for operation in ('register', 'ack', 'renew', 'cancel'):
        samples = [r.get('latency_ns') for r in rows if r['event'] == 'ms140_control' and r.get('operation') == operation]
        timings['control.' + operation] = distribution(samples if all(number(v) for v in samples) else None)
    pulls = values(rows, 'ms140_pull', 'encoded_json_bytes')
    units = [r for r in rows if r['event'] == 'ms140_unit_bytes']
    valid_units = all(number(r.get('encoded_json_bytes')) and r['encoded_json_bytes'] > 0 and type(r.get('duplicate')) is bool and type(r.get('snapshot')) is bool for r in units)
    controls = [r for r in rows if r['event'] == 'ms140_control']
    valid_controls = all(r.get('operation') in ('register', 'ack', 'renew', 'cancel') and type(r.get('success')) is bool for r in controls)
    expected_units = 4 if arm == 'expiry' else 13 * count
    need(pulls is not None and valid_units and valid_controls and len(units) == expected_units
         and sum(r.get('operation') == 'ack' and r.get('success') is True for r in controls) == expected_units,
         'delivery accounting invalid or incomplete')
    need(all(number(r.get('commit_to_read_ns')) for r in transactions)
         and all(number(r.get('commit_to_client_ns')) for r in rows
                 if r['event'] in ('ms140_economics_delivery', 'ms140_economics_replay')),
         'commit clock measurement missing')
    results = Counter((r['operation'], 'success' if r['success'] else 'failure') for r in controls) if valid_controls else {}
    measures = [r for r in rows if r['event'] == 'ms140_economics_measure']
    worker_rss = []
    sampled_cpu = {'worker': {}, 'postgres_postmaster': {}}
    silo_cpu, silo_rss = [], []
    for row in measures:
        roles = row.get('process_roles')
        worker = roles.get('worker') if type(roles) is dict else None
        if type(worker) is dict and number(worker.get('rss_kib')):
            worker_rss.append(worker['rss_kib'])
        if type(roles) is dict:
            for role in sampled_cpu:
                sample = roles.get(role)
                if type(sample) is dict and nonnegative_int(sample.get('pid')):
                    cpu = process_cpu(sample.get('cpu_time'))
                    if cpu is not None:
                        sampled_cpu[role][sample['pid']] = max(cpu, sampled_cpu[role].get(sample['pid'], 0))
            silo = roles.get('silo_cgroup')
            if type(silo) is str:
                match = re.search(r'(?m)^usage_usec ([0-9]+)$', silo)
                peak = re.search(r'(?m)^([0-9]+)$', silo)
                if match:
                    silo_cpu.append(int(match.group(1)) / 1_000_000)
                if peak:
                    silo_rss.append(int(peak.group(1)))
    object_operations = None
    if measures:
        counters = measures[-1].get('object_counters')
        operations = counters.get('operations') if type(counters) is dict else None
        if type(operations) is dict:
            object_operations = {}
            for operation in ('GET', 'HEAD', 'LIST', 'PUT', 'DELETE', 'MULTI_DELETE'):
                entry = operations.get(operation)
                fields = ('requests', 'request_bytes', 'response_bytes', 'success', 'failed', 'lost')
                if type(entry) is dict and all(number(entry.get(k)) for k in fields):
                    object_operations[operation] = {k: entry[k] for k in fields}
                    statuses = entry.get('statuses')
                    if type(statuses) is dict and all(type(k) is str and k.isdigit() and len(k) == 3 and number(v) for k, v in statuses.items()):
                        object_operations[operation]['statuses'] = statuses
    states = [r for r in rows if r['event'] == 'ms140_economics_delivery_state']
    delivery_fields = costs.DELIVERY_STATS
    delivery_states = [{k: r[k] for k in ('window', 'index') + delivery_fields}
                       for r in states if type(r.get('window')) is int
                       and (r.get('index') is None or type(r.get('index')) is int)
                       and all(type(r.get(k)) is int and r[k] >= 0 for k in delivery_fields)]
    need(len(delivery_states) == 16, 'delivery state accounting missing')
    drain_times = []
    for window in range(1, 4):
        start_sample = [r.get('monotonic_ns') for r in measures if r.get('phase') == 'drain_start' and r.get('window') == window]
        end_sample = [r.get('monotonic_ns') for r in measures if r.get('phase') == 'drain_end' and r.get('window') == window]
        drain_times.append(end_sample[0] - start_sample[0] if len(start_sample) == len(end_sample) == 1
                           and nonnegative_int(start_sample[0]) and nonnegative_int(end_sample[0])
                           and end_sample[0] >= start_sample[0] else None)
    inventories = [r.get(k) for r in rows for k in ('inventory', 'inventory_start', 'inventory_after', 'inventory_before')
                   if inventory(r.get(k))]
    exits = [r for r in rows if r['event'] == 'worker_exit_sample']
    proxy_stats = [r.get('object_counters') for r in measures] + [r.get('stats') for r in closes]
    proxy_stats = [v for v in proxy_stats if type(v) is dict]
    need(bool(proxy_stats) and all(nonnegative_int(v.get('peak_count')) and v['peak_count'] < 768
             and nonnegative_int(v.get('peak_bytes')) and v['peak_bytes'] < 48 << 20 for v in proxy_stats),
         'proxy physical peak missing or out of bounds')
    proxy_peak_objects = max((v['peak_count'] for v in proxy_stats if nonnegative_int(v.get('peak_count'))), default=None)
    proxy_peak_bytes = max((v['peak_bytes'] for v in proxy_stats if nonnegative_int(v.get('peak_bytes'))), default=None)
    observed_inventory_peak_objects = max((len(v) for v in inventories), default=None)
    observed_inventory_peak_bytes = max((sum(v.values()) for v in inventories), default=None)
    need(proxy_peak_objects is not None and observed_inventory_peak_objects is not None
         and proxy_peak_bytes is not None and observed_inventory_peak_bytes is not None
         and observed_inventory_peak_objects <= proxy_peak_objects
         and observed_inventory_peak_bytes <= proxy_peak_bytes, 'inventory exceeds recorded peak')
    mutation_total = 0
    for close in closes:
        part = close.get('mutations')
        if type(part) is list:
            mutation_total += len(part)
        inv, stats = close.get('inventory'), close.get('stats')
        budget = stats.get('request_budget') if type(stats) is dict else None
        need(type(budget) is dict and nonnegative_int(budget.get('total')) and budget['total'] >= mutation_total,
             'request budget below mutation attempts')
        valid = inventory(inv) and type(stats) is dict
        need(valid and nonnegative_int(stats.get('peak_count')) and len(inv) <= stats['peak_count'] < 768
             and nonnegative_int(stats.get('peak_bytes')) and sum(inv.values()) <= stats['peak_bytes'] < 48 << 20,
             'close inventory exceeds proxy peak')
    for stats in proxy_stats:
        budget = stats.get('request_budget')
        valid = type(budget) is dict and all(nonnegative_int(budget.get(k)) and budget[k] <= limit
                    for k, limit in (('total', 8192), ('product', 8072), ('control', 120), ('cleanup', 32), ('refused', 0)))
        need(valid and budget['total'] == budget['product'] + budget['control']
             and 0 <= budget['control'] - budget['cleanup'] <= 88, 'request budget mismatch')
        need(all(nonnegative_int(stats.get(k)) for k in ('live_count', 'live_bytes', 'peak_count', 'peak_bytes'))
             and stats['live_count'] <= stats['peak_count'] and stats['live_bytes'] <= stats['peak_bytes'],
             'proxy live inventory exceeds peak')
    snapshot_times = []
    for i, row in enumerate(rows):
        if row['event'] == 'ms140_unit_bytes' and row.get('snapshot') is True:
            pulls_before = [p for p in rows[:i] if p['event'] == 'ms140_pull' and p.get('slot') == row.get('slot')]
            previous = [p for p in rows[:i] if p['event'] == 'ms140_unit_bytes' and p.get('slot') == row.get('slot')]
            if arm == 'expiry' and previous:
                continue
            boundary = rows.index(previous[-1]) if previous else -1
            pulls_before = [p for p in pulls_before if rows.index(p) > boundary]
            if (pulls_before and nonnegative_int(row.get('ns')) and nonnegative_int(pulls_before[0].get('ns'))
                    and nonnegative_int(pulls_before[0].get('latency_ns'))
                    and row['ns'] >= pulls_before[0]['ns'] >= pulls_before[0]['latency_ns']):
                snapshot_times.append(row['ns'] - pulls_before[0]['ns'] + pulls_before[0]['latency_ns'])
    start_measure = [r.get('monotonic_ns') for r in measures if r.get('phase') == 'window_start' and r.get('window') == 1]
    end_measure = [r.get('monotonic_ns') for r in measures if r.get('phase') == 'drain_end' and r.get('window') == 3]
    span = end_measure[0] - start_measure[0] if len(start_measure) == len(end_measure) == 1 and nonnegative_int(start_measure[0]) and nonnegative_int(end_measure[0]) and end_measure[0] > start_measure[0] else None
    recovery = one('ms140_economics_recovery')
    following = [r for r in transactions if r.get('window') == 3 and r.get('index') == 2]
    first_update = (following[0]['ns'] - recovery['ns'] if len(following) == 1
                    and nonnegative_int(following[0].get('ns')) and nonnegative_int(recovery.get('ns'))
                    and following[0]['ns'] >= recovery['ns'] else None)
    wire = [r for r in rows if r['event'] == 'ms140_wire']
    wire_valid = bool(wire) and all(nonnegative_int(r.get('sent')) and nonnegative_int(r.get('received')) for r in wire)
    queues = [r.get('stats', {}).get('peak_queued') for r in rows if r['event'] == 'observed' and type(r.get('stats')) is dict]
    maintenance = [r for r in rows if r['event'] == 'lifecycle_maintenance' and r.get('stage') == 'age-collect']
    wait_polls = len({(r['cycle'], r['attempt']) for r in maintenance if r.get('cycle') in (1, 2, 3) and type(r.get('attempt')) is int and 0 <= r['attempt'] < 9})
    observed_mutations = [r.get('mutations') for r in transactions]
    misses = values(rows, 'ms140_economics_transaction', 'schedule_miss_ns')
    return {'point': expected, 'status': 'incomplete' if issues else 'observed', 'issues': issues,
            'transactions_observed': len(transactions), 'delivered_units_observed': events['ms140_economics_delivery'] + events['ms140_economics_replay'], 'logical_mutations_reported': summary.get('logical_mutations') if number(summary.get('logical_mutations')) else None,
            'logical_mutations_in_observed_transactions': sum(observed_mutations) if all(nonnegative_int(n) for n in observed_mutations) else None,
            'schedule_miss_count': sum(n > 0 for n in misses) if misses is not None else None,
            'drain_elapsed_ns': drain_times,
            'phase_observations': phase_evidence(rows, mutations),
            'worker_command_wire_bytes': {'sent': sum(r['sent'] for r in wire), 'received': sum(r['received'] for r in wire)} if wire_valid else None,
            'sampled_cdc_peak_queued': max(queues) if queues and all(nonnegative_int(v) for v in queues) else None,
            'measured_drain_poll_wait_lower_bound_ns': wait_polls * 500_000_000,
            'proxy_mutation_interval_storage_byte_time': mutation_byte_time(mutations, closes[-1].get('inventory')) if closes else None,
            'measurement_through_final_drain_ns': span,
            'published_transactions_per_second_through_drain': len(transactions) * 1e9 / span if span else None,
            'proxy_peak_objects': proxy_peak_objects,
            'proxy_peak_bytes': proxy_peak_bytes,
            'observed_inventory_peak_objects': observed_inventory_peak_objects,
            'observed_inventory_peak_bytes': observed_inventory_peak_bytes,
            'terminal_inventory_objects': len(closes[-1]['inventory']) if closes and inventory(closes[-1].get('inventory')) else None,
            'terminal_inventory_bytes': sum(closes[-1]['inventory'].values()) if closes and inventory(closes[-1].get('inventory')) else None,
            'worker_exit_peak_rss_bytes': max((r['peak_rss_bytes'] for r in exits), default=None),
            'worker_exit_cpu_seconds': sum(r['cpu_seconds'] for r in exits) if exits else None,
            'snapshot_first_pull_to_unit_ns': distribution(snapshot_times),
            'expiry_resnapshot_transfer_times': 'unavailable: rejected pulls cannot be distinguished from accepted pulls' if arm == 'expiry' else None,
            'recovery_record_to_first_verified_update_ns': first_update,
            'duration_ns': summary.get('elapsed_ns') if number(summary.get('elapsed_ns')) else None,
            'window_elapsed_ns': [r.get('elapsed_ns') if number(r.get('elapsed_ns')) else None for r in windows],
            'settlement': [{'window': r.get('window'), 'objects': r.get('objects'), 'bytes': r.get('bytes')} for r in debts if type(r.get('window')) is int and number(r.get('objects')) and number(r.get('bytes'))],
            'timings_ns': timings, 'delivery_state_samples': delivery_states,
            'reclamation_windows': reclamation, 'compaction_and_l0_removal_observed': compaction_observed,
            'object_mutation_attempts': {method: {status: mutation_counts[(method, status)] for status in ('success', 'conditional_412', 'ambiguous', 'not_sent', 'other')} for method in ('PUT', 'DELETE', 'MULTI_DELETE')},
            'object_mutation_attempted_bytes': {method: mutation_bytes[method] for method in ('PUT', 'DELETE', 'MULTI_DELETE')},
            'sampled_process_cpu_seconds': {role: sum(samples.values()) if samples else None for role, samples in sampled_cpu.items()},
            'silo_sampled_cgroup_cpu_seconds': max(silo_cpu, default=None), 'silo_cgroup_peak_memory_bytes': max(silo_rss, default=None),
            'cumulative_child_cpu_seconds': max(values(rows, 'child_high_water', 'cumulative_child_cpu_seconds') or [], default=None),
            'object_operations_cumulative_through_worker_close': object_operations, 'pull_encoded_json_bytes': sum(pulls) if pulls is not None else None,
            'unit_encoded_json_bytes': sum(r['encoded_json_bytes'] for r in units) if valid_units else None,
            'delivery_and_replay_unit_bytes': sum(r['encoded_json_bytes'] for r in units if not r['snapshot']) if valid_units else None,
            'duplicate_unit_bytes': sum(r['encoded_json_bytes'] for r in units if r['duplicate']) if valid_units else None,
            'snapshot_unit_bytes': sum(r['encoded_json_bytes'] for r in units if r['snapshot']) if valid_units else None,
            'control_counts': {op: {status: results.get((op, status), 0) for status in ('success', 'failure')} for op in ('register', 'ack', 'renew', 'cancel')} if valid_controls else None,
            'supervisor_cpu_seconds': summary.get('supervisor_cpu_seconds') if number(summary.get('supervisor_cpu_seconds')) else None,
            'supervisor_process_peak_rss_native_units': summary.get('supervisor_peak_rss') if number(summary.get('supervisor_peak_rss')) else None,
            'worker_sampled_peak_rss_kib': max(worker_rss, default=None),
            'missing_measurements': ['worker and PostgreSQL complete process-tree CPU and true peak RSS', 'Silo full-lifecycle CPU and peak RSS', 'storage byte-time', 'wire transfer bytes', 'per-role object operation and byte attribution', 'terminal obligation matching', 'actual pending-delete queue', 'queue and history high-water', 'admitted and drained rates', 'total lifecycle cost']}


def reduce_campaign(rows):
    cases = []
    current = None
    for row in rows:
        if row['event'] == 'fixture_start':
            if current is not None:
                cases.append(current)
            current = []
        if current is not None:
            current.append(row)
    if current is not None:
        cases.append(current)
    reports = []
    fixture_ids = set()
    common_pin = None
    for index, rows in enumerate(cases):
        case = next((r.get('case') for r in rows if r['event'] == 'ms140_case'), None)
        expected = EXPECTED[index] if index < len(EXPECTED) else 'unexpected'
        report = reduce_case(rows, expected)
        starts = [r for r in rows if r['event'] == 'fixture_start']
        pins = [r for r in rows if r['event'] == 'fixture_pin']
        fixture_id = starts[0].get('fixture_id') if len(starts) == 1 else None
        identity = tuple(pins[0].get(k) for k in ('source_revision', 'source_tree_sha256', 'binary_sha256', 'postgresql_settings_sha256', 'silo_image')) if len(pins) == 1 else ()
        if (type(fixture_id) is not str or not fixture_id or fixture_id in fixture_ids
                or len(identity) != 5 or any(type(v) is not str or not v for v in identity)
                or (common_pin is not None and identity != common_pin)):
            report['issues'].append('fixture reuse or campaign pin mismatch')
            report['status'] = 'incomplete'
        if type(fixture_id) is str:
            fixture_ids.add(fixture_id)
        if common_pin is None and identity:
            common_pin = identity
        if case != expected:
            report['status'] = 'incomplete'
        reports.append(report)
    return {'scope': 'bounded observations under the current reducer; historical prior runs require separate review; zero subscribers is a maintenance baseline, not equivalent delivery service; no lifecycle savings or qualification inferred',
            'campaign_complete': len(reports) == len(EXPECTED) and all(r['status'] == 'observed' for r in reports),
            'missing_points': EXPECTED[len(reports):], 'unexpected_fixtures': max(0, len(reports)-len(EXPECTED)), 'repetitions': reports}


def load(path):
    with path.open('rb') as source:
        data = source.read(LIMIT + 1)
    if len(data) > LIMIT:
        raise ValueError('input exceeds size limit')
    rows = []
    for line in data.decode('utf-8').splitlines():
        if line.startswith('exit '):
            match = re.fullmatch(r'exit (?:init|resume) manual peak_rss_bytes ([0-9]+) cpu_s ([0-9.]+) elapsed_s ([0-9.]+)', line)
            if not match:
                raise ValueError('invalid worker exit')
            rows.append({'event': 'worker_exit_sample', 'peak_rss_bytes': int(match[1]),
                         'cpu_seconds': float(match[2]), 'elapsed_seconds': float(match[3])})
            continue
        if line.startswith(('scenario ', 'inventory ')):
            continue
        row = json.loads(line)
        if type(row) is not dict or type(row.get('event')) is not str:
            raise ValueError('invalid record')
        rows.append(row)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('private_log', type=Path)
    args = parser.parse_args()
    try:
        print(json.dumps(reduce_campaign(load(args.private_log)), sort_keys=True, allow_nan=False))
    except (OSError, UnicodeError, ValueError, TypeError, KeyError):
        raise SystemExit('invalid or unreadable private evidence') from None


if __name__ == '__main__':
    main()
