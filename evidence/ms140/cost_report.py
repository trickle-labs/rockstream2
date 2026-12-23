"""Reduce private MS-140 economics output to bounded, identifier-free observations."""
import argparse
from collections import Counter
import importlib.util
import json
import math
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
    timings = {}
    for event, field in [('ms140_economics_transaction', 'schedule_miss_ns'), ('ms140_economics_transaction', 'offer_to_verified_read_ns'), ('ms140_economics_transaction', 'commit_to_read_ns'), ('ms140_economics_delivery', 'commit_to_client_ns'), ('ms140_economics_replay', 'commit_to_client_ns'), ('ms140_economics_recovery', 'elapsed_ns'), ('ms140_economics_resnapshot', 'elapsed_ns'), ('ms140_control', 'latency_ns'), ('ms140_pull', 'latency_ns')]:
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
    for row in measures:
        roles = row.get('process_roles')
        worker = roles.get('worker') if type(roles) is dict else None
        if type(worker) is dict and number(worker.get('rss_kib')):
            worker_rss.append(worker['rss_kib'])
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
    return {'point': expected, 'status': 'incomplete' if issues else 'observed', 'issues': issues,
            'transactions_observed': len(transactions), 'delivered_units_observed': events['ms140_economics_delivery'] + events['ms140_economics_replay'], 'logical_mutations_reported': summary.get('logical_mutations') if number(summary.get('logical_mutations')) else None,
            'duration_ns': summary.get('elapsed_ns') if number(summary.get('elapsed_ns')) else None,
            'window_elapsed_ns': [r.get('elapsed_ns') if number(r.get('elapsed_ns')) else None for r in windows],
            'settlement': [{'window': r.get('window'), 'objects': r.get('objects'), 'bytes': r.get('bytes')} for r in debts if type(r.get('window')) is int and number(r.get('objects')) and number(r.get('bytes'))],
            'timings_ns': timings, 'delivery_state_samples': delivery_states,
            'object_operations_cumulative_through_worker_close': object_operations, 'pull_encoded_json_bytes': sum(pulls) if pulls is not None else None,
            'unit_encoded_json_bytes': sum(r['encoded_json_bytes'] for r in units) if valid_units else None,
            'duplicate_unit_bytes': sum(r['encoded_json_bytes'] for r in units if r['duplicate']) if valid_units else None,
            'snapshot_unit_bytes': sum(r['encoded_json_bytes'] for r in units if r['snapshot']) if valid_units else None,
            'control_counts': {op: {status: results.get((op, status), 0) for status in ('success', 'failure')} for op in ('register', 'ack', 'renew', 'cancel')} if valid_controls else None,
            'supervisor_cpu_seconds': summary.get('supervisor_cpu_seconds') if number(summary.get('supervisor_cpu_seconds')) else None,
            'supervisor_process_peak_rss_native_units': summary.get('supervisor_peak_rss') if number(summary.get('supervisor_peak_rss')) else None,
            'worker_sampled_peak_rss_kib': max(worker_rss, default=None),
            'missing_measurements': ['worker CPU and true peak RSS', 'PostgreSQL process tree CPU and peak RSS', 'Silo CPU and peak RSS', 'storage byte-time', 'per-role object operation and byte attribution', 'terminal obligation matching', 'queue and history high-water', 'admitted and drained rates', 'total lifecycle cost']}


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
    return {'scope': 'bounded observations; zero subscribers is a maintenance baseline, not equivalent delivery service; no lifecycle savings or qualification inferred',
            'campaign_complete': len(reports) == len(EXPECTED) and all(r['status'] == 'observed' for r in reports),
            'missing_points': EXPECTED[len(reports):], 'unexpected_fixtures': max(0, len(reports)-len(EXPECTED)), 'repetitions': reports}


def load(path):
    with path.open('rb') as source:
        data = source.read(LIMIT + 1)
    if len(data) > LIMIT:
        raise ValueError('input exceeds size limit')
    rows = []
    for line in data.decode('utf-8').splitlines():
        if line.startswith(('scenario ', 'inventory ', 'exit ')):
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
