"""Reduce private application campaign traces without disclosing identifiers or diagnostics."""
import argparse
import hashlib
from collections import Counter
import json
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
from native_ms130_compare import compare

LIMIT = 256 << 20
IMAGE = 'pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329'
SCHEDULES = {
    'predecessors': ['w5-0', 'w5-5', 'publication', 'cancel-durable'],
    'limits': ['handoff', 'accepted-32', 'mutations', 'bytes', 'socket-auth'],
    'paired': [f'{i}-{h}' for i in range(1, 8) for h in ('present', 'absent')],
    'application': ['sales', 'w19', 'additive', 'frozen', 'renamed', 'identity', 'generated', 'note-over'],
    'combined': [f'{h}-{v}' for h in ('A', 'B') for v in ('drop', 'lose')],
    'sql': [f'{mode}-{q}' for q in range(1, 11) for mode in ('cdc', 'direct')],
    'faults': ['register-lost', 'register-dropped', 'ack-snapshot-lost', 'ack-live-lost', 'expiry-renew-replay', 'cancel-live-lost'],
    'transitions': ['replacement-drop', 'cancel-cold', 'auto-progress', 'lag-grace', 'verified-cold'],
    'lineage': [case for reason in ('idle_timeout', 'wal_removed') for case in (reason, reason + '-new-source')],
    'direct': ['direct-pin-cold'],
    'reclaim': ['failed-aged-delete-recovery'],
}
OBSERVATIONS = ('ms140_inspection_time', 'advanced', 'cold_next', 'fault_hit', 'fault_inspection', 'fault_continuation',
    'ms140_publication_changed', 'ms140_limits_handoff', 'ms140_limits_accepted', 'ms140_limits_rejected',
    'ms140_local_socket_auth', 'ms140_limits_inspection', 'oracle', 'observed', 'feedback', 'ms140_applied', 'ms140_group_applied',
    'ms140_client_frame', 'ms140_client_bags', 'ms140_group_replay_denied', 'ms140_group_additive',
    'ms140_group_expiry', 'ms140_signed_page', 'ms140_protected', 'ms140_expired', 'ms140_snapshot_restarts',
    'ms140_sql_view', 'ms140_sql_continued', 'ms140_direct_replay', 'ms140_combined_applied', 'ms140_combined_fault_hit',
    'ms140_combined_remote_held', 'ms140_combined_recovered', 'ms140_combined_complete', 'ms140_fault_hit', 'ms140_held_stop', 'ms140_fault_remote_held', 'ms140_fault_resolved',
    'ms140_fault_cold_worker', 'ms140_fault_retry', 'ms140_expiry_renewal_won', 'ms140_expiry_renewal_lost',
    'ms140_transition_verified_before_crash', 'ms140_transition_verified_cold',
    'ms140_transition_verified_reject_unverified', 'ms140_transition_verified_catchup',
    'ms140_transition_verified_active', 'ms140_transition_auto_started', 'ms140_transition_auto_verified', 'ms140_transition_auto_active',
    'ms140_transition_auto_update', 'ms140_transition_lag_pending', 'ms140_transition_lag_cancelled',
    'ms140_transition_lag_result', 'ms140_transition_drop', 'ms140_transition_recreated', 'ms140_transition_backfill_interrupted',
    'ms140_transition_cold_cancelled', 'ms140_lineage_fault_hit', 'ms140_lineage_old_head',
    'ms140_lineage_pending_envelope', 'ms140_lineage_fixture_slot_disposed',
    'ms140_lineage_rebootstrap', 'ms140_direct_receipt', 'ms140_direct_results',
    'ms140_direct_missing_required_object', 'ms140_direct_recovered', 'ms140_reclaim_delete_failed',
    'ms140_reclaim_cleanup', 'ms140_reclaim_cold', 'ms140_reclaim_first_update', 'ms140_reclaim_settled', 'ms140_rejection', 'ms140_before_image_absent', 'ms140_cold')


def load(path):
    with path.open('rb') as source:
        data = source.read(LIMIT + 1)
    if len(data) > LIMIT:
        raise ValueError('input too large')
    rows = []
    for line in data.decode('utf-8').splitlines():
        if line.startswith(('scenario ', 'inventory ', 'exit ')):
            continue
        row = json.loads(line)
        if type(row) is not dict or type(row.get('event')) is not str:
            raise ValueError('invalid record')
        rows.append(row)
    return rows, hashlib.sha256(data).hexdigest()


def reduce_case(rows, campaign, expected, pins):
    issues = []
    def need(ok, message):
        if not ok and message not in issues:
            issues.append(message)
    def all_of(name):
        return [r for r in rows if r['event'] == name]
    def one(name):
        found = all_of(name)
        return found[0] if len(found) == 1 else {}
    start, pin, case, complete, cleanup = (one(e) for e in ('fixture_start', 'fixture_pin', 'ms140_case', 'ms140_case_complete', 'cleanup_verified'))
    need(case.get('case') == expected and case.get('campaign') == campaign, 'case identity missing or mismatched')
    need(complete.get('case') == expected and complete.get('campaign') == campaign, 'case completion missing or mismatched')
    is_w5 = campaign == 'predecessors' and expected in ('w5-0', 'w5-5')
    need(bool(start) and start.get('case') == ('lifecycle' if is_w5 else 'ms140')
         and start.get('count') == (0 if is_w5 and expected == 'w5-0' else 5)
         and start.get('revision') == pins[0] and start.get('binary_sha256') == pins[2] and start.get('image') == IMAGE, 'fixture start mismatch')
    need(tuple(pin.get(k) for k in ('source_revision', 'source_tree_sha256', 'binary_sha256', 'postgresql_settings_sha256')) == pins
         and pin.get('postgresql_version') == '180007' and pin.get('silo_image') == IMAGE
         and (pin.get('max_requests'), pin.get('max_seconds'), pin.get('object_ceiling'), pin.get('byte_ceiling')) == (8192, 180, 768, 48 << 20)
         and pin.get('starting_inventory') == {}, 'fixture pin or bounds mismatch')
    fid = start.get('fixture_id')
    need(type(fid) is str and bool(fid) and fid == pin.get('silo', {}).get('fixture_id') == cleanup.get('fixture_id'), 'cleanup identity missing or mismatched')
    events = [r['event'] for r in rows]
    ordered = ('fixture_start', 'fixture_pin', 'ms140_case', 'cleanup_verified', 'ms140_case_complete')
    need(all(events.count(e) == 1 for e in ordered) and [events.index(e) for e in ordered] == sorted(events.index(e) for e in ordered) if all(events.count(e) == 1 for e in ordered) else False, 'case or cleanup ordering invalid')
    need(not all_of('failure') and not all_of('reconciliation_required'), 'failure or reconciliation recorded')
    teardown = ('silo_teardown', 'silo_stop', 'silo_network_teardown', 'cleanup_verified')
    need(all(events.count(e) == 1 for e in teardown) and [events.index(e) for e in teardown] == sorted(events.index(e) for e in teardown) if all(events.count(e) == 1 for e in teardown) else False, 'teardown ordering invalid')
    need(one('silo_teardown').get('removed') is True and one('silo_stop').get('returncode') == 0
         and one('silo_network_teardown').get('removed') is True, 'teardown incomplete')
    openings = all_of('ms140_store_open')
    need(openings and openings[0].get('inventory') == {} and 'installation' not in openings[0],
         'initial inventory missing or nonempty')
    stocks = {'initial': {}, 'successor': {}}
    switched = False
    same_source = campaign == 'lineage' and not expected.endswith('-new-source')
    need(len(openings) == 1 + int(same_source), 'unexpected installation count')
    successor = openings[1] if len(openings) == 2 else {}
    closes = all_of('ms140_store_close')
    need(bool(closes), 'store close missing')
    mutations = []
    mutations_by_store = {'initial': [], 'successor': []}
    denied_count = 0
    peaks = dict(peak_count=0, peak_bytes=0, requests=0)
    for close in closes:
        installation = close.get('installation', 'initial')
        if installation == 'successor':
            need(same_source and bool(stocks['initial']) and successor.get('installation') == 'successor'
                 and successor.get('inventory') == {} and close.get('store') == successor.get('store')
                 and rows.index(successor) < rows.index(close), 'unexpected successor inventory')
            switched = True
        elif installation != 'initial':
            need(False, 'unknown installation')
            continue
        elif switched:
            need(close.get('mutations') == [], 'excluded predecessor changed')
        inv = stocks[installation]
        need(close.get('truncated') is False and type(close.get('mutations')) is list, 'mutation trace missing or truncated')
        for m in close.get('mutations', []):
            mutations.append(m)
            mutations_by_store[installation].append(m)
            if not isinstance(m, dict):
                need(False, 'invalid mutation'); continue
            keys, before, after = m.get('keys'), m.get('before'), m.get('after')
            valid = (type(keys) is list and bool(keys) and len(keys) == len(set(keys)) and all(type(k) is str for k in keys)
                     and type(before) is dict and type(after) is dict and set(keys) == set(before) == set(after)
                     and all(v is None or (type(v) is int and v >= 0) for v in list(before.values()) + list(after.values()))
                     and m.get('method') in ('PUT', 'DELETE', 'MULTI_DELETE') and type(m.get('started_ns')) is int
                     and type(m.get('ended_ns')) is int and 0 <= m['started_ns'] <= m['ended_ns'])
            if not valid:
                need(False, 'invalid mutation'); continue
            outcome = (m.get('outcome'), m.get('delivery'), m.get('status'))
            status = m.get('status')
            success = outcome[0] == 'response' and outcome[1] == 'delivered' and type(status) is int and 200 <= status < 300
            conflict = outcome == ('response', 'delivered', 412) and m['method'] == 'PUT'
            lost = outcome[0] == 'ambiguous' and outcome[1] in ('failed', 'unobserved') and type(status) is int and 200 <= status < 300
            dropped = outcome == ('not_sent', 'unobserved', None)
            denied_delete = (campaign == 'reclaim' and m['method'] in ('DELETE', 'MULTI_DELETE')
                             and outcome == ('response', 'delivered', 403))
            denied_count += int(denied_delete)
            need(success or conflict or lost or dropped or denied_delete, 'unexpected mutation outcome')
            need(not (conflict or dropped or denied_delete) or before == after, 'failed mutation changed inventory')
            if success or lost:
                need(all(after[k] is not None for k in keys) if m['method'] == 'PUT'
                     else all(after[k] is None for k in keys), 'mutation result inconsistent with method')
            for key in keys:
                need(inv.get(key) == before[key], 'mutation before inventory mismatch')
                if after[key] is None:
                    inv.pop(key, None)
                else:
                    inv[key] = after[key]
        actual, stats = close.get('inventory'), close.get('stats')
        need(type(actual) is dict and inv == actual, 'close inventory mismatch')
        if type(actual) is dict and type(stats) is dict and all(type(v) is int and v >= 0 for v in actual.values()):
            need(stats.get('live_count') == len(actual) and stats.get('live_bytes') == sum(actual.values())
                 and type(stats.get('peak_count')) is int and len(actual) <= stats['peak_count'] < 768
                 and type(stats.get('peak_bytes')) is int and sum(actual.values()) <= stats['peak_bytes'] < 48 << 20
                 and stats.get('operations_inflight') == stats.get('wire_handler_iterations') == 0
                 and stats.get('failed_deletes') == denied_count
                 and stats.get('containment_stops') == stats.get('transport_failure_total') == 0, 'close accounting mismatch')
            budget = stats.get('request_budget', {})
            # Per-proxy peaks exclude the other bucket. Only the successor
            # can grow once the old proxy has stopped. Requests share one ledger.
            prior = stocks['initial'] if installation == 'successor' else {}
            for k, extra, ceiling in (('peak_count', len(prior), 768),
                                      ('peak_bytes', sum(prior.values()), 48 << 20)):
                v = stats.get(k)
                if type(v) is int:
                    peaks[k] = max(peaks[k], v + extra)
                    need(peaks[k] < ceiling, 'aggregate physical ceiling exceeded')
            if type(budget) is dict and type(budget.get('total')) is int:
                need(budget['total'] >= peaks['requests'], 'request ledger regressed')
                peaks['requests'] = max(peaks['requests'], budget['total'])
            need(type(budget) is dict and all(type(budget.get(k)) is int and 0 <= budget[k] <= bound
                 for k, bound in (('total', 8192), ('product', 8072), ('control', 120), ('cleanup', 32), ('refused', 0)))
                 and budget['total'] >= len(mutations) and budget['total'] == budget['product'] + budget['control']
                 and 0 <= budget['control'] - budget['cleanup'] <= 88, 'request budget mismatch')
        else:
            need(False, 'invalid close inventory')
    if switched:
        need(bool(stocks['successor']) and closes[-1].get('installation', 'initial') == 'initial',
             'missing final predecessor or successor stock')
    inv = {(label, key): size for label, stock in stocks.items() for key, size in stock.items()}
    need(all(r.get('failures') == {} and r.get('transport_failure_events') == []
             and (r.get('failed_deletes') in (0, one('ms140_reclaim_delete_failed').get('attempts')) if campaign == 'reclaim'
                  else r.get('failed_deletes') == 0) for r in all_of('drain')), 'drain failure or missing accounting')
    pending_labels = set()
    for pending in all_of('ms140_pending_mutations'):
        label = pending.get('installation', 'predecessor')
        internal = {'predecessor': 'initial', 'successor': 'successor'}.get(label)
        duplicate = label in pending_labels
        need(internal is not None and not duplicate, 'repeated or unknown pending mutation trace')
        pending_labels.add(label)
        if internal is None or duplicate:
            continue
        expected_store = pin.get('bucket') if internal == 'initial' else successor.get('store')
        if 'store' in pending:
            need(type(expected_store) is str and pending['store'] == expected_store, 'pending store mismatch')
        all_mutations = pending.get('mutations')
        prefix = mutations_by_store[internal]
        valid = pending.get('truncated') is False and type(all_mutations) is list and all_mutations[:len(prefix)] == prefix
        need(valid, 'pending mutation trace mismatch')
        if valid:
            mutations.extend(all_mutations[len(prefix):])
        need(False, 'pending mutations have no final close inventory')
    outcomes = Counter()
    for m in mutations:
        if type(m) is dict:
            status = m.get('status'); outcome = m.get('outcome')
            label = 'lost' if outcome == 'ambiguous' else 'dropped' if outcome == 'not_sent' else 'conditional_412' if status == 412 else 'success' if outcome == 'response' and type(status) is int and 200 <= status < 300 else 'other'
            outcomes[label] += 1
    fault = campaign in ('combined', 'faults')
    drop = fault and (expected.endswith('-drop') or expected == 'register-dropped')
    need((outcomes['lost'], outcomes['dropped']) == (int(fault and not drop), int(drop)),
         'unexpected lost or dropped mutation count')
    if campaign == 'application':
        required = {'sales': ('ms140_cold', 'ms140_partial', 'ms140_expired', 'ms140_obsolete'),
                    'w19': ('ms140_group_applied', 'ms140_snapshot_restarts', 'ms140_group_expiry'),
                    'additive': ('ms140_applied', 'drain_result'), 'frozen': ('ms140_applied', 'drain_result'),
                    'renamed': ('ms140_rejection',), 'identity': ('ms140_rejection', 'ms140_before_image_absent'),
                    'generated': ('ms140_rejection',), 'note-over': ('ms140_rejection',)}.get(expected, ())
    elif campaign == 'predecessors':
        drained = one('drain_result')
        need((drained.get('files'), drained.get('continuation'), drained.get('ready_tail')) == (0, 'Low', 709),
             'predecessor drain mismatch')
        if is_w5:
            required = ('inspection', 'cold', 'cold_next', 'drain_result', 'manual_stop')
            advances = all_of('advanced')
            cuts = [r.get('cut') for r in advances]
            need([r.get('mutations') for r in advances] == [4, 4, 4, 1, 1, 1]
                 and all(type(c) is int for c in cuts) and cuts == sorted(set(cuts))
                 and one('cold').get('status') == 'active', 'W5 history mismatch')
            debt = all_of('lifecycle_settled_debt')
            need([r.get('cycle') for r in debt] == [1, 2]
                 and all(type(r.get('objects')) is int and 0 < r['objects'] < 18
                         and type(r.get('bytes')) is int and 0 < r['bytes'] < 13 * (1 << 18)
                         and r.get('reclaimed_previous_wal') for r in debt), 'W5 settlement missing')
            rejected = [r.get('command', '').split()[:2] for r in all_of('control') if r.get('status') == 'rejected']
            need(rejected == [['activate', '2'], ['activate', '2'], ['activate', '3']], 'W5 stale activation')
        elif expected == 'publication':
            required = ('ms140_publication_changed', 'ms140_rejection', 'rejected', 'drain_result')
            change, denied = map(one, required[:2])
            need(all(type(change.get(k)) is int and change[k] > 0 for k in ('old', 'new', 'cut'))
                 and change['old'] != change['new'] and denied.get('cut') == change['cut']
                 and denied.get('guard') == one('rejected').get('reason') == 'source continuity',
                 'source identity control missing')
        else:
            required = ('fault_hit', 'fault_inspection', 'fault_continuation', 'drain_result')
            hit, cold, after = map(one, required[:3])
            need(all(r.get('site') == 'cancel-durable' for r in (hit, cold, after))
                 and hit.get('command') == 'cancel' and cold.get('phase') == 'cancelled'
                 and type(hit.get('cut')) is int and type(after.get('cut')) is int
                 and hit['cut'] == cold.get('cut') < after['cut'] and after.get('generation') == 2
                 and any(r.get('command') == 'activate' and r.get('status') == 'rejected' for r in all_of('fault_control'))
                 and next((r.get('code') for r in all_of('ms140_exit')), None) == -9,
                 'durable cancellation control missing')
    elif campaign == 'limits':
        required = ('ms140_limits_inspection', 'ms140_applied', 'ms140_signed_page')
        if expected == 'socket-auth':
            required = ('ms140_local_socket_auth',)
            auth = one(required[0])
            need(auth.get('trust') == 'accepted' and auth.get('unsupported') == 'scram-sha-256',
                 'socket authentication control missing')
        else:
            inspection = one('ms140_limits_inspection')
            def at(value):
                return (type(value) is list and len(value) == 3
                        and all(type(x) is int and x >= 0 for x in value))
            if expected == 'handoff':
                h = one('ms140_limits_handoff')
                seed, a, end = (h.get(k) for k in ('seed', 'a', 'b'))
                need(h.get('gate') == 'HIT snapshot' and all(map(at, (seed, a, end)))
                     and h.get('ready_cut') == seed[1] < a[1] < end[1] == h.get('confirmed')
                     and seed[0] + 2 == a[0] + 1 == end[0]
                     and [r.get('boundary') for r in all_of('ms140_applied')] == [a, end],
                     'snapshot handoff mismatch')
            elif expected == 'accepted-32':
                r = one('ms140_limits_accepted')
                parent, end = r.get('parent'), r.get('committed')
                receipt = one('ms140_ordered_receipt').get('receipt')
                changes = receipt[2] if type(receipt) is list and len(receipt) == 3 else None
                need(at(end) and type(changes) is list and len(changes) == 32
                     and receipt[:2] == end[1:] and r.get('receipt_changes') == 32
                     and all(type(x) is dict and x.get('new') == {'O': [102 + i % 2, 1 + i % 2, 4000 + 100*i]}
                             and x.get('old') == {'O': [102 + i % 2, 1 + i % 2, (2000, 700)[i] if i < 2 else 3800 + 100*i]}
                             for i, x in enumerate(changes)), 'ordered CDC receipt mismatch')
                need(at(parent) and at(end) and parent[0] + 1 == end[0] and parent[1] < end[1]
                     and r.get('changes') == 32 and type(r.get('bytes')) is int and 0 < r['bytes'] <= 16384
                     and [v.get('boundary') for v in all_of('ms140_applied')] == [parent, end],
                     '32-change acceptance mismatch')
            else:
                r = one('ms140_limits_rejected')
                end = r.get('parent')
                need(r.get('case') == expected and at(end) and type(r.get('attempted')) is int
                     and r.get('confirmed') == end[1] < r['attempted']
                     and [v.get('boundary') for v in all_of('ms140_applied')] == [end],
                     'rejected transaction crossed parent')
                if expected == 'mutations':
                    need(r.get('changes') == 33 and r.get('guard') == 'transaction mutation limit'
                         and type(r.get('bytes')) is int and 0 < r['bytes'] <= 16384, 'wrong mutation guard')
                else:
                    need(r.get('changes') == 1 and r.get('guard') == 'postgres frame length'
                         and type(r.get('max_frame_bytes')) is int and r['max_frame_bytes'] > 16384, 'wrong frame guard')
            if expected != 'handoff':
                prior = parent if expected == 'accepted-32' else end
                drain = one('drain_result')
                need(at(prior) and at(end) and inspection.get('protection') == dict(
                        pin_cut=prior[1], cuts=[end[1]], acknowledged=[end[1], None, None])
                     and (drain.get('files'), drain.get('continuation'), drain.get('ready_tail')) == (0, 'Low', 709),
                     'missing protected parent or offline drain')
            need(at(end) and end[:2] == [inspection.get('sequence'), inspection.get('cut')]
                 and type(inspection.get('elapsed_ns')) is int and 0 <= inspection['elapsed_ns'] <= 20_000_000_000,
                 'missing or mismatched cold inspection')
    elif campaign == 'combined':
        required = ('ms140_combined_fault_hit', 'ms140_combined_recovered', 'ms140_combined_complete')
        hit, recovered, done = (one(e) for e in required)
        history, resolution = expected.split('-') if expected != 'unexpected' else ('', '')
        committed = resolution == 'lose'
        remote = one('ms140_combined_remote_held')
        need((remote.get('history') == history and remote.get('upstream') == 200
              and type(remote.get('confirmed')) is int and type(remote.get('cut')) is int
              and remote['confirmed'] < remote['cut']) if committed else not all_of('ms140_combined_remote_held'),
             'wrong combined hold')
        need(sum(m.get('outcome') == ('ambiguous' if committed else 'not_sent')
                 and m.get('method') == 'PUT' and m.get('status') == (200 if committed else None)
                 for m in mutations if type(m) is dict) == 1, 'missing combined upload')
        need(all(r.get('history') == history and r.get('committed') is committed for r in (hit, recovered, done))
             and hit.get('expected_resolution') == resolution and recovered.get('complete_child_selected') is committed
             and recovered.get('prepublication_invisible') is (not committed) and done.get('old_pin_released') is True,
             'combined fault or recovery mismatch')
    elif campaign == 'lineage':
        boot = one('ms140_lineage_rebootstrap')
        seed, tail = boot.get('initial'), boot.get('following')
        def valid_cut(c):
            return (type(c) is list and len(c) == 3
                    and all(type(n) is int and n >= 0 for n in c))
        need(valid_cut(seed) and valid_cut(tail) and seed[0] == 1 and tail[0] == 2
             and seed[1] < tail[1] and boot.get('old_cursor_refused') is True and boot.get('sql_query') == 1
             and type(boot.get('inspect_elapsed_ns')) is int and 0 <= boot['inspect_elapsed_ns'] <= 20_000_000_000
             and boot.get('protection') == dict(pin_cut=seed[1], cuts=[tail[1]],
                                                acknowledged=[tail[1], None, None]),
             'successor protection or continuation mismatch')
        delivered = [r.get('boundary') for r in all_of('ms140_applied')]
        required = ('ms140_lineage_rebootstrap',)
        if not same_source:
            need(boot.get('mode') == 'foreign-postgres' and boot.get('same_images') is True
                 and boot.get('reason') == expected.removesuffix('-new-source')
                 and delivered == [seed, tail], 'foreign source mismatch')
        else:
            required = ('ms140_lineage_pending_envelope', 'ms140_lineage_before_loss', 'ms140_lineage_fault_hit',
                        'ms140_lineage_old_head', 'ms140_lineage_fixture_slot_disposed', 'ms140_lineage_rebootstrap')
            pending_unit, before, hit, head, disposed, boot = (one(e) for e in required)
            start_cut, end_cut = head.get('pre_loss_acknowledged_boundary'), head.get('boundary')
            gap = head.get('gap_commit')
            need(all(events.count(e) == 1 for e in required)
                 and [events.index(e) for e in required] == sorted(events.index(e) for e in required),
                 'lineage events absent or out of order')
            need(valid_cut(start_cut) and valid_cut(end_cut) and start_cut[0] == 1 and end_cut[0] == 2
                 and pending_unit.get('acknowledged') == start_cut
                 and pending_unit.get('pending') == head.get('unacknowledged_boundary') == end_cut
                 and delivered == [start_cut, end_cut, seed, tail]
                 and head.get('protection') == dict(pin_cut=start_cut[1], cuts=[start_cut[1], end_cut[1]],
                                                     acknowledged=[start_cut[1], None, None])
                 and head.get('old_inventory') == stocks['initial'] and head.get('old_key_survived') is True
                 and before.get('confirmed') == end_cut[1] and before.get('boundary') == hit.get('boundary') == end_cut
                 and before.get('gap_commit') == hit.get('gap_commit') == gap
                 and type(gap) is int and valid_cut(seed) and start_cut[1] < end_cut[1] < gap <= seed[1]
                 and hit.get('inactive') is True and hit.get('reason') == disposed.get('reason') == expected
                 and disposed.get('confirmed') == head.get('confirmed') == hit.get('confirmed') in (None, end_cut[1])
                 and head.get('owner_excluded') is True and type(head.get('elapsed_ns')) is int
                 and 0 <= head['elapsed_ns'] <= 20_000_000_000, 'lineage fault or old head mismatch')
            need(switched and disposed.get('scope') == 'isolated-fixture-teardown'
                 and disposed.get('slot') == boot.get('slot_recreated') == 'wfslot'
                 and disposed.get('owner_excluded') is True and bool(disposed.get('system_identity'))
                 and disposed.get('system_identity') == boot.get('system_identity')
                 and boot.get('mode') == 'same-postgres-new-store' and boot.get('same_postgres_system') is True
                 and boot.get('old_key_survived') is True and boot.get('new_key_survived_through_close') is True
                 and boot.get('gap_commit') == gap and boot.get('gap_commit_in_seed') is True
                 and bool(boot.get('new_store')) and bool(boot.get('old_store'))
                 and successor.get('store') == boot.get('new_store')
                 and pin.get('bucket') == successor.get('predecessor') == head.get('old_store') == boot.get('old_store') != boot.get('new_store'),
                 'missing same-system rebootstrap')
    elif campaign == 'direct':
        required = ('ms140_direct_receipt', 'ms140_direct_results', 'ms140_direct_protection',
                    'ms140_direct_missing_required_object', 'ms140_direct_recovered')
        receipts, results = all_of('ms140_direct_receipt'), all_of('ms140_direct_results')
        missing, recovered = one('ms140_direct_missing_required_object'), one('ms140_direct_recovered')
        need(len(receipts) == len(results) == 4 and [r.get('sequence') for r in receipts] == [1, 2, 3, 4]
             and all(r.get('replayable') is True and r.get('xid') == 1
                     and type(r.get('parent')) is int and r.get('cut') == r['parent'] + 1
                     and r.get('cut') == result.get('cut') for r, result in zip(receipts, results))
             and all(receipts[i]['cut'] == receipts[i + 1]['parent'] for i in range(3)), 'direct receipts mismatch')
        need((missing.get('status'), missing.get('writes_during_failure'), missing.get('deletes_during_failure')) == (403, 0, 0)
             and recovered.get('boundaries') == [r.get('cut') for r in receipts[1:]]
             and recovered.get('final_token_present') is True and recovered.get('pin_released') is True,
             'direct recovery mismatch')
    elif campaign == 'reclaim':
        required = ('ms140_reclaim_sentinels_staged', 'ms140_reclaim_delete_failed', 'ms140_reclaim_cleanup',
                    'ms140_reclaim_recovery_interrupted', 'ms140_reclaim_low_drain', 'ms140_reclaim_cold',
                    'ms140_reclaim_low_reopen', 'ms140_reclaim_first_update', 'ms140_reclaim_settled')
        staged, failed, cleaned, interrupted, drained, cold, reopened, update, settled = (one(e) for e in required)
        eligible, failed_keys = staged.get('eligible'), failed.get('failed_keys')
        valid_keys = type(eligible) is list and bool(eligible) and all(type(k) is str for k in eligible)
        valid_failed = type(failed_keys) is list and bool(failed_keys) and all(type(k) is str for k in failed_keys)
        denied = [m for m in mutations if type(m) is dict and m.get('method') in ('DELETE', 'MULTI_DELETE')
                  and (m.get('outcome'), m.get('delivery'), m.get('status')) == ('response', 'delivered', 403)]
        need(failed.get('attempts') == denied_count, 'reclamation failure count mismatch')
        need(valid_keys and valid_failed and set(failed_keys) <= set(eligible) and failed.get('eligible') == eligible
             and type(failed.get('attempts')) is int and failed['attempts'] > 0 and bool(denied)
             and set(failed_keys) <= {k for m in denied for k in m.get('keys', [])}, 'reclamation fault mismatch')
        deleted = {k for m in mutations if type(m) is dict and m.get('method') in ('DELETE', 'MULTI_DELETE')
                   and m.get('outcome') == 'response' and m.get('delivery') == 'delivered'
                   and m.get('status') in (200, 204) and type(m.get('keys')) is list
                   and type(m.get('before')) is dict and type(m.get('after')) is dict
                   for k in m['keys'] if m['before'].get(k) is not None and m['after'].get(k) is None}
        need(valid_keys and set(eligible) <= deleted and set(eligible).isdisjoint(stocks['initial'])
             and type(staged.get('newer')) is str and staged['newer'] in stocks['initial'],
             'reclamation disappearance unverified')
        need(staged.get('objects') == failed.get('objects_before') == 256
             and type(failed.get('objects_after_failure')) is int and failed['objects_after_failure'] >= 192
             and type(cleaned.get('objects')) is int and cleaned['objects'] < 192
             and valid_keys and cleaned.get('removed') == len(eligible)
             and settled.get('reclaimed') == eligible and settled.get('retained_newer') == staged.get('newer')
             and type(settled.get('objects')) is int and 0 <= settled['objects'] < 18
             and type(settled.get('bytes')) is int and 0 <= settled['bytes'] < 13 * (1 << 20) // 4,
             'reclamation cleanup mismatch')
        need(interrupted.get('site') == 'owner-durable' and interrupted.get('mode') == 'inspect-stale'
             and (drained.get('continuation'), drained.get('ready_tail_before'), drained.get('ready_tail_after')) == ('Low', 896, 709)
             and (reopened.get('continuation'), reopened.get('ready_tail')) == ('Low', 328)
             and cold.get('source_disabled') is True and cold.get('predecessor_excluded') is True
             and type(cold.get('elapsed_ns')) is int and 0 <= cold['elapsed_ns'] <= 20_000_000_000
             and update.get('after') == update.get('consumer') and bool(update.get('before'))
             and update.get('before') != update.get('after') and bool(update.get('protected')),
             'reclamation recovery mismatch')
        positions = [next((i for i, r in enumerate(rows) if r['event'] == e), -1) for e in required]
        need(all(i >= 0 for i in positions) and positions == sorted(positions), 'reclamation ordering invalid')
    elif campaign == 'paired':
        required = ('ms130_equal_endpoint', 'ms130_distinguished_endpoint', 'ms130_cold', 'ms130_continuation')
        need(one('ms130_continuation').get('distinguished') is True, 'missing distinguishing continuation')
    elif campaign == 'sql':
        required = ('ms140_sql_view', 'ms140_sql_continued')
        continued, applied = one('ms140_sql_continued'), all_of('ms140_combined_applied')
        need(len(applied) == 2 and applied[0].get('snapshot') is True and applied[1].get('snapshot') is False
             and isinstance(applied[0].get('boundary'), list) and len(applied[0]['boundary']) == 3
             and continued.get('pinned') == applied[0]['boundary'][1]
             and continued.get('boundary') == applied[1].get('boundary') and rows.index(applied[1]) < rows.index(continued),
             'SQL pin or continuation mismatch')
        mode, query = expected.split('-') if expected != 'unexpected' else ('', '0')
        views = all_of('ms140_sql_view')
        need(bool(views) and all(v.get('query') == int(query) and v.get('direct') is (mode == 'direct') for v in views), 'SQL observations mismatch')
    elif campaign == 'faults':
        required = (('ms140_expiry_renewal_won', 'ms140_expiry_renewal_lost', 'ms140_fault_cold_worker')
                    if expected == 'expiry-renew-replay' else ('ms140_fault_hit', 'ms140_fault_resolved', 'ms140_fault_cold_worker', 'ms140_fault_retry'))
        cold, offline, drained, hit, resolved = (one(e) for e in ('ms140_fault_cold_worker',
            'ms140_fault_offline_drain', 'drain_result', 'ms140_fault_hit', 'ms140_fault_resolved'))
        held = one('ms140_held_stop')
        before_exit = () if expected == 'register-dropped' else ('ms140_fault_remote_held',)
        if before_exit:
            remote = one('ms140_fault_remote_held')
            need(remote.get('operation') == hit.get('operation') and remote.get('upstream') == 200,
                 'missing held remote response')
        else:
            need(not all_of('ms140_fault_remote_held'), 'dropped write reached storage')
        need(held.get('handlers') == held.get('operations') == 1
             and type(held.get('before')) is int and held['before'] == held.get('requests')
             and next((r.get('code') for r in all_of('ms140_exit')), None) == -9,
             'kill did not isolate the held WAL')
        sequence = ('ms140_fault_hit', *before_exit, 'ms140_held_stop', 'ms140_exit', 'drain', 'ms140_fault_resolved',
                    'ms140_fault_cold_worker', 'drain_result', 'ms140_fault_offline_drain', 'ms140_fault_resume')
        positions = [next((i for i, r in enumerate(rows) if r['event'] == e), -1) for e in sequence]
        need(all(i >= 0 for i in positions) and positions == sorted(positions), 'fault recovery ordering invalid')
        need(cold.get('source_disabled') is True and cold.get('local_state_shared') is False
             and type(cold.get('elapsed_ns')) is int and 0 <= cold['elapsed_ns'] <= 20_000_000_000,
             'cold boundary mismatch')
        need((offline.get('continuation'), offline.get('before_tail'), offline.get('after_tail'), offline.get('drain_calls')) == ('Low', 896, 709, 1)
             and (drained.get('files'), drained.get('continuation'), drained.get('ready_tail')) == (0, 'Low', 709),
             'offline drain mismatch')
        markers = [m for m in mutations if type(m) is dict and m.get('marker') is True and m.get('keys') == [hit.get('key')]]
        need(resolved.get('action') == ('drop' if drop else 'lose')
             and resolved.get('outcome') == ('not_sent' if drop else 'ambiguous')
             and resolved.get('upstream_status') == (None if drop else 200), 'fault resolution mismatch')
        need(len(markers) == 1 and hit.get('in_flight') == 1 and hit.get('withheld_reply') is True
             and resolved.get('marker') is True and hit.get('key') == resolved.get('key')
             and all(hit.get(k) == resolved.get(k) for k in ('operation', 'slot', 'request'))
             and bool(markers) and markers[0].get('keys') == [hit.get('key')]
             and markers[0].get('outcome') == resolved.get('outcome') and markers[0].get('status') == resolved.get('upstream_status')
             and markers[0].get('method') == 'PUT' and type(markers[0].get('before')) is dict
             and type(markers[0].get('after')) is dict and markers[0]['before'].get(hit.get('key')) is None
             and ((type(markers[0].get('after', {}).get(hit.get('key'))) is int
                   and markers[0]['after'][hit['key']] > 0) if resolved.get('action') == 'lose'
                  else markers[0].get('after', {}).get(hit.get('key')) is None)
             and resolved.get('selected') is (resolved.get('action') == 'lose'), 'fault marker mismatch')
        need(one('ms140_fault_negative').get('state_unchanged') is True
             and bool(all_of('ms140_fault_applied')) and bool(all_of('ms140_fault_oracle'))
             and bool(all_of('ms140_fault_view')), 'fault side effects missing')
        if expected == 'expiry-renew-replay':
            won, lost = one('ms140_expiry_renewal_won'), one('ms140_expiry_renewal_lost')
            times = [won.get(k) for k in ('registration_floor_ms', 'registration_upper_ms', 'renewed_at_upper_ms', 'replay_ms')]
            need(all(type(t) is int for t in times) and times[1] + 60_000 < times[3] < times[0] + 109_900
                 and times[2] == hit.get('selected_ms_upper') and lost.get('expired_at_upper_ms') == times[2] + 60_000,
                 'renewal interval mismatch')
            need(won.get('replay_idempotent') is True and lost.get('old_generation_denied') is True
                 and lost.get('generation') == 2 and type(lost.get('expiry_wait_ms')) is int
                 and type(lost.get('expired_at_upper_ms')) is int and lost['expiry_wait_ms'] >= lost['expired_at_upper_ms'],
                 'expiry recovery mismatch')
        else:
            retry = one('ms140_fault_retry')
            if expected != 'cancel-live-lost':
                need(retry.get('selected_before_retry') is (not drop), 'fault retry mismatch')
            else:
                need(retry.get('cancelled') is True and retry.get('healthy_slot') == 1
                     and retry.get('distinct_update') is True, 'fault retry mismatch')
    elif expected == 'verified-cold':
        required = ('ms140_transition_verified_before_crash', 'ms140_transition_verified_cold',
                    'ms140_transition_verified_reject_unverified', 'ms140_transition_verified_catchup',
                    'ms140_transition_verified_active')
        records = [one(e) for e in required]
        verified, cold, rejected, caught, active = records
        cuts = [r.get('boundary') for r in all_of('ms140_combined_applied') if r.get('slot') == 0]
        need(len(cuts) == 3 and all(type(c) is list and len(c) == 3 and c[0] == i for i, c in enumerate(cuts, 1))
             and all(r.get('operation') == 2 and r.get('pin_boundary') == cuts[0] for r in records)
             and all(r.get('boundary') == cuts[1] and r.get('active_generation') == 1 for r in records[:3])
             and cold.get('protection') == dict(pin_cut=cuts[0][1], cuts=[cuts[0][1], cuts[1][1]],
                                                 acknowledged=[cuts[0][1], None, None])
             and verified.get('ack_status') == 'pending' and cold.get('status') == 'pending'
             and cold.get('volatile_verification_invalidated') is True and rejected.get('status') == 'rejected'
             and caught.get('boundary') == active.get('boundary') == cuts[2]
             and caught.get('mapping') == 2 and caught.get('distinct_from_a') is True
             and active.get('generation') == 2 and active.get('plan') == 'indexed'
             and active.get('protected_pin') is True and type(active.get('elapsed_ms')) is int
             and 0 <= active['elapsed_ms'] <= 20_000, 'verified recovery mismatch')
    elif expected == 'auto-progress':
        required = ('ms140_transition_auto_started', 'ms140_transition_auto_verified',
                    'ms140_transition_auto_active', 'ms140_transition_auto_update')
        start_auto, verified, active, update = (one(e) for e in required)
        applied = all_of('ms140_combined_applied')
        copies = [[r.get('boundary') for r in applied if r.get('slot') == slot] for slot in (0, 1)]
        need(len(copies[0]) == 4 and copies[0] == copies[1]
             and start_auto.get('boundary') == copies[0][0] and start_auto.get('fault_unset') is True
             and verified.get('status') == 'verified' and verified.get('manual_progress_commands') == 0
             and verified.get('boundary') == active.get('boundary') == copies[0][2]
             and active.get('plan') == 'indexed' and active.get('generation') == 2
             and update.get('boundary') == copies[0][-1] and update.get('protected_pin') is True
             and update.get('indexed_view_verified') is True
             and start_auto.get('active_slots') == update.get('slots') == [0, 1]
             and type(verified.get('automatic_polls')) is int and verified['automatic_polls'] >= 1
             and [r.get('fault', 'missing') for r in all_of('start')] == [None], 'automatic progress mismatch')
    elif expected == 'lag-grace':
        required = ('ms140_transition_lag_pending', 'ms140_transition_lag_cancelled', 'ms140_transition_lag_result')
        queued, cancelled, outcome = (one(e) for e in required)
        cuts = [r.get('boundary') for r in all_of('ms140_combined_applied') if r.get('slot') == 0]
        need(len(cuts) == 5 and all(type(c) is list and len(c) == 3 and c[0] == i for i, c in enumerate(cuts, 1))
             and cuts == [r.get('boundary') for r in all_of('ms140_combined_applied') if r.get('slot') == 2]
             and queued.get('grace_ack_status') == 'pending'
             and queued.get('grace_ack_boundary') == cancelled.get('acknowledged_boundary') == cuts[1]
             and queued.get('snapshot_request') == cancelled.get('snapshot_request_before_retry') == 2
             and queued.get('grace_request') == cancelled.get('grace_request_before_retry') == 3
             and cancelled.get('snapshot_last_before_retry') == 1 and cancelled.get('grace_last_before_retry') == 2
             and cancelled.get('snapshot_last_after_a') == cancelled.get('grace_last_after_a') == 2
             and outcome.get('slot2_status') == 'Tail' and outcome.get('slot2_boundary') == cuts[4]
             and outcome.get('slot0_request') == outcome.get('slot2_request') == 6
             and outcome.get('slot0_last') == outcome.get('slot2_last') == 5
             and queued.get('boundary') == cancelled.get('head_before_d') == cuts[3]
             and queued.get('ack_status') == 'pending' and cancelled.get('source_cut_held') == cuts[3][1]
             and cancelled.get('reason') == 'capacity' and cancelled.get('status') == 'cancelled'
             and cancelled.get('d_queued') == outcome.get('slot0_boundary') == cuts[4]
             and outcome.get('slot0_status') == 'Tail' and outcome.get('only_disconnected_expired') is True
             and outcome.get('slot1_error') == outcome.get('slot1_pull_error') == 'RS_CURSOR_EXPIRED'
             and cancelled.get('response_elapsed_ms') == outcome.get('response_elapsed_ms')
             and type(outcome.get('response_elapsed_ms')) is int and 0 <= outcome['response_elapsed_ms'] <= 2000,
             'responsive or disconnected delivery mismatch')
    else:
        required = (('ms140_transition_drop', 'ms140_transition_recreated', 'ms140_transition_pin_observation')
                    if expected == 'replacement-drop' else ('ms140_transition_backfill_interrupted', 'ms140_transition_cold_cancelled'))
    need(all(all_of(e) for e in required), 'case-specific observation missing')
    if campaign == 'application':
        if expected == 'w19':
            need([(r.get('slot'), r.get('frames_before_revocation')) for r in all_of('ms140_group_replay_denied')]
                 == [(1, 0), (2, 2)] and one('ms140_group_additive').get('mapping') == 2
                 and one('ms140_group_expiry').get('error') == 'RS_CURSOR_EXPIRED', 'missing W19 denial or transition')
            need(all(all_of(e) for e in ('ms140_client_frame', 'ms140_client_bags', 'ms140_group_applied')),
                 'group client evidence missing')
        else:
            need(all(all_of(e) for e in ('ms140_signed_page', 'ms140_applied')),
                 'application client evidence missing')
    if campaign in ('combined', 'transitions', 'sql'):
        frames, bags, applied = (all_of(e) for e in ('ms140_client_frame', 'ms140_client_bags', 'ms140_combined_applied'))
        minimum = 2 if campaign == 'sql' else 3 if expected in ('replacement-drop', 'verified-cold') else 4
        need(len(bags) >= minimum and len(applied) == len(bags)
             and all(sum(f.get('kind') == kind for f in frames) >= len(bags) for kind in ('begin', 'rows', 'end'))
             and all(type(b.get('bags')) is dict and b.get('boundary') == a.get('boundary')
                     and b.get('slot') == a.get('slot') and rows.index(b) < rows.index(a)
                     for b, a in zip(bags, applied)), 'client transcript missing or mismatched')
    if campaign == 'transitions' and expected in ('replacement-drop', 'cancel-cold'):
        inspection = one('ms140_transition_inspection')
        if expected == 'replacement-drop':
            recreated, retirement = one('ms140_transition_recreated'), one('ms140_retirement_control')
            need((inspection.get('phase'), inspection.get('operation')) == ('dropped', 3)
                 and (retirement.get('before'), retirement.get('after')) == (1, 0)
                 and recreated.get('stale_cursor_rejected') is True and recreated.get('pin_released') is True,
                 'drop recovery evidence mismatch')
        else:
            interrupted, cancelled = one('ms140_transition_backfill_interrupted'), one('ms140_transition_cold_cancelled')
            need((inspection.get('phase'), inspection.get('operation')) == ('pending', 2)
                 and interrupted.get('pending_ack') is True and cancelled.get('cancelled_operation') == 2
                 and cancelled.get('healthy_subscriber_after_cancel') is True, 'cancellation recovery evidence mismatch')
    if (campaign == 'sql' or campaign == 'application' and expected not in ('sales', 'w19')
            or campaign == 'predecessors' and expected == 'publication'):
        elapsed = one('ms140_inspection_time').get('elapsed_ns')
        need(len(all_of('ms140_inspection_time')) == 1 and type(elapsed) is int
             and 0 <= elapsed <= 20_000_000_000, 'cold inspection deadline')
    counts = Counter(events)
    observations = {e: counts[e] for e in OBSERVATIONS if counts[e]}
    cold = one('ms140_cold')
    cold_inspection = cold.get('inspection', {})
    cold_sequence = cold_inspection.get('sequence') if type(cold_inspection) is dict else None
    details = []
    def synthetic(x):
        return (x is None or type(x) is int and -(1 << 63) <= x < (1 << 63)
                or type(x) is str and (x in ('North', 'South', 'West', 'Green', 'Zero')
                                       or re.fullmatch(r'-?[0-9]{1,20}(?:\.[0-9]{1,20})?', x) is not None))
    safe_fields = ('ordinal', 'snapshot', 'interrupted', 'boundary', 'before_move', 'moved', 'retracted', 'pin_boundary', 'replay', 'resnapshot',
                   'sequence', 'cut', 'generation', 'query', 'direct', 'committed', 'prepublication_invisible',
                   'complete_child_selected', 'old_pin_released', 'source_disabled', 'predecessor_excluded',
                   'drain_verified', 'local_state_shared', 'elapsed_ns', 'old_generation_denied', 'pending_ack',
                   'stale_cursor_rejected', 'healthy_subscriber_after_cancel', 'pin_released',
                   'volatile_verification_invalidated', 'elapsed_ms', 'verify_elapsed_ms', 'manual_progress_commands', 'automatic_polls', 'active_slots', 'fault_unset',
                   'source_cut_held', 'response_elapsed_ms', 'responsive_continued', 'only_disconnected_expired',
                   'handlers', 'operations', 'requests', 'upstream', 'same_images', 'same_postgres_system', 'old_cursor_refused', 'old_key_survived', 'gap_commit_in_seed',
                   'pre_loss_acknowledged_boundary', 'unacknowledged_boundary', 'gap_commit', 'initial', 'following',
                   'changes', 'bytes', 'max_frame_bytes', 'confirmed', 'attempted', 'parent', 'seed', 'a', 'b',
                   'pinned', 'lag', 'duplicate', 'slot', 'frames_before_revocation', 'last', 'earliest', 'mapping')
    def safe(value):
        return (type(value) is bool or (type(value) is int and 0 <= value < 1 << 64)
                or (type(value) is list and len(value) <= 3 and all(type(v) is int and 0 <= v < 1 << 64 for v in value)))
    for row in rows:
        if row['event'] in OBSERVATIONS and row['event'] != 'ms140_client_bags':
            selected = {k: row[k] for k in safe_fields if k in row and safe(row[k])}
            if row['event'] == 'ms140_lineage_rebootstrap' and row.get('mode') == 'foreign-postgres':
                selected.pop('gap_commit_in_seed', None)
            # Only synthetic values cross the trace boundary. Omit bindings and tokens.
            if row['event'] in ('ms140_client_frame', 'ms140_signed_page', 'ms140_applied') and 'rows' in row:
                data = row['rows']
                if (type(data) is not list or len(data) > 1024
                        or not all(type(item) is list and len(item) <= 8 and all(synthetic(x) for x in item)
                                   for item in data)):
                    need(False, 'unexpected synthetic row')
                    continue
                selected['rows'] = data
                if row['event'] == 'ms140_client_frame':
                    if row.get('kind') not in ('begin', 'rows', 'end') or row.get('member') not in (None, 'orders', 'balances', 'view'):
                        need(False, 'unexpected frame type')
                        continue
                    selected.update(kind=row['kind'], member=row.get('member'))
            if selected:
                details.append({'event': row['event'], **selected})
    return {'case': expected, 'status': 'incomplete' if issues else 'observed', 'issues': issues,
            'event_counts': observations, 'observations': details, 'cold_sequence': cold_sequence if type(cold_sequence) is int and cold_sequence >= 0 else None,
            'object_mutations': {k: outcomes[k] for k in ('success', 'conditional_412', 'lost', 'dropped', 'other')},
            'observed_highs': peaks, 'close_inventories': len(closes), 'final_objects': len(inv), 'final_bytes': sum(inv.values()) if all(type(v) is int and v >= 0 for v in inv.values()) else None,
            'pending_coverage': bool(pending_labels), 'failure_recorded': bool(all_of('failure')), 'cleanup_verified': bool(cleanup)}


def reduce_campaign(rows, campaign, pins):
    cases = []
    for row in rows:
        if row['event'] == 'fixture_start':
            cases.append([])
        if cases:
            cases[-1].append(row)
    reports, ids = [], set()
    for i, case in enumerate(cases):
        expected = SCHEDULES[campaign][i] if i < len(SCHEDULES[campaign]) else 'unexpected'
        report = reduce_case(case, campaign, expected, pins)
        fixture_id = case[0].get('fixture_id')
        if type(fixture_id) is not str or fixture_id in ids:
            report['issues'].append('fixture identity reused or missing'); report['status'] = 'incomplete'
        if type(fixture_id) is str:
            ids.add(fixture_id)
        if campaign == 'paired' and i % 2:
            try:
                compare(cases[i-1], case, ms140_query=(i + 1) // 2)
            except (ValueError, KeyError, TypeError):
                report['issues'].append('paired history discrepancy')
                report['status'] = 'incomplete'
            else:
                report['matched_pair'] = (i + 1) // 2
        reports.append(report)
    return {'campaign': campaign, 'campaign_complete': len(reports) == len(SCHEDULES[campaign]) and all(r['status'] == 'observed' for r in reports),
            'missing_cases': SCHEDULES[campaign][len(reports):], 'unexpected_fixtures': max(0, len(reports) - len(SCHEDULES[campaign])),
            'cases': reports, 'scope': 'schedule and accounting only; semantic review is separate'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('private_log', type=Path)
    parser.add_argument('--campaign', choices=SCHEDULES, required=True)
    for name in ('revision', 'tree', 'binary', 'postgresql-settings'):
        parser.add_argument('--' + name, required=True)
    args = parser.parse_args()
    pins = (args.revision, args.tree, args.binary, args.postgresql_settings)
    if not re.fullmatch(r'[0-9a-f]{40}', pins[0]) or any(not re.fullmatch(r'[0-9a-f]{64}', p) for p in pins[1:]):
        raise SystemExit('invalid expected pins')
    try:
        rows, digest = load(args.private_log)
        report = reduce_campaign(rows, args.campaign, pins)
        report['trace_sha256'] = digest
        report.update(revision=pins[0], source_tree_sha256=pins[1], binary_sha256=pins[2],
                      postgresql_settings_sha256=pins[3])
        print(json.dumps(report, sort_keys=True, allow_nan=False))
    except (OSError, UnicodeError, ValueError, TypeError, KeyError):
        raise SystemExit('invalid or unreadable private evidence') from None


if __name__ == '__main__':
    main()
