"""Reduce completed paired MS-130 W5 logs; emits descriptive evidence as JSON."""
import argparse
import ast
from collections import Counter, defaultdict
import gzip
import json
import math
from pathlib import Path
import re


class EvidenceError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise EvidenceError(message)


def integer(value, label, minimum=0):
    require(type(value) is int and value >= minimum, f'invalid {label}')
    return value


def number(value, label):
    require(type(value) in (float, int) and math.isfinite(value) and value >= 0, f'invalid {label}')
    return value


def one(rows, event):
    found = [r for r in rows if r.get('event') == event]
    require(len(found) == 1, f'expected one {event}; got {len(found)}')
    return found[0]


def load(path):
    require(str(path).endswith(('.jsonl', '.jsonl.gz')), 'input must be .jsonl or .jsonl.gz')
    events, exits, inventories, scenarios = [], [], [], []
    size = 0
    opener = gzip.open if str(path).endswith('.gz') else open
    with opener(path, 'rb') as source:
        while raw := source.readline(min(1 << 20, (16 << 20) - size) + 1):
            size += len(raw)
            require(size <= 16 << 20 and len(raw) <= 1 << 20, 'log exceeds bound')
            line = raw.decode('utf-8')
            require(line.endswith('\n'), 'incomplete line')
            if line.startswith('scenario '):
                scenarios.append(line.strip().split(' ', 1)[1])
                continue
            if line.startswith('exit '):
                m = re.fullmatch(r'exit (init|resume) manual peak_rss_bytes (\d+) cpu_s ([0-9.]+) elapsed_s ([0-9.]+)\n', line)
                require(m is not None, 'unrecognized exit')
                exits.append(dict(mode=m[1], peak_rss_bytes=int(m[2]), cpu_s=float(m[3]), elapsed_s=float(m[4])))
            elif line.startswith('inventory '):
                try:
                    parts = line.split(' ', 2)
                    inventories.append((parts[1], ast.literal_eval(parts[2])))
                except (SyntaxError, ValueError) as exc:
                    raise EvidenceError('malformed inventory') from exc
            else:
                try:
                    value = json.loads(line)
                except ValueError as exc:
                    raise EvidenceError('malformed JSON') from exc
                require(type(value) is dict, 'non-object event')
                events.append(value)
    require(events and events[-1].get('supervisor') == 'cleanup' and events[-1].get('code') == 0
            and events[-1].get('ok') is True, 'missing successful supervisor completion')
    require(not any(e.get('event') in ('failure', 'reconciliation_required') or
                    e.get('supervisor') in ('failed', 'reconcile') or 'stop' in e or 'unrecognized' in e
                    or 'unrecognized_line' in e for e in events), 'failed or unrecognized trace')
    require([e['mode'] for e in exits] == ['init', 'resume'], 'missing process exit measurements')
    require(len(inventories) == 1 and type(inventories[0][1]) is dict, 'missing final inventory')
    require(len(scenarios) == 1 and scenarios[0] == inventories[0][0], 'scenario inventory mismatch')
    return events, exits, inventories[0][1], scenarios[0]


def bag(rows):
    require(type(rows) is list, 'invalid rows')
    result = Counter()
    for item in rows:
        require(type(item) is list and len(item) == 2 and type(item[0]) is list
                and type(item[1]) is int and item[1] > 0, 'invalid weighted row')
        row = tuple(item[0])
        require(row not in result, 'duplicate weighted row')
        result[row] = item[1]
    return result


def image_metrics(images, history):
    require(type(images) is list, 'missing cold source images')
    customers, orders = [], []
    for image in images:
        require(type(image) is dict and len(image) == 1, 'invalid source image')
        if 'C' in image:
            row = image['C']; require(type(row) is list and len(row) == 2, 'invalid customer image')
            customers.append(row)
        elif 'O' in image:
            row = image['O']; require(type(row) is list and len(row) == 3, 'invalid order image')
            require(all(type(v) is int for v in row), 'invalid order values')
            orders.append(row)
        else:
            raise EvidenceError('unknown source image')
    require(len({row[0] for row in customers}) == len(customers) and
            len({row[0] for row in orders}) == len(orders), 'duplicate source primary key')
    hidden = [row for row in orders if row[0] == 107]
    require(len(hidden) == (1 if history == 'present' else 0), 'hidden input does not match history')
    support = Counter((row[1], row[2]) for row in orders)
    return dict(customers=len(customers), orders=len(orders), hidden_orders=len(hidden),
                order_key_support=[[key, count] for key, count in sorted(Counter(row[1] for row in orders).items())],
                order_key_amount_multiplicities=[[key, amount, count] for (key, amount), count in sorted(support.items())])


def reduce_run(path):
    rows, exits, inventory, scenario_label = load(path)
    start, pin, scenario, cleanup = (one(rows, name) for name in ('fixture_start', 'fixture_pin', 'scenario_start', 'cleanup_verified'))
    query, history = scenario.get('query'), scenario.get('history')
    require(scenario.get('site') == 'w5' and type(query) is int and 1 <= query <= 7
            and history in ('present', 'absent'), 'not an MS-130 W5 case')
    require(start.get('case') == pin.get('case') == scenario_label == f'ms130-{query}' and start.get('count') == 5,
            'fixture identity mismatch')
    require(cleanup.get('fixture_id') == start.get('fixture_id') == pin.get('silo', {}).get('fixture_id'),
            'unverified cleanup identity')
    require(pin.get('postgresql_version') == '180007' and pin.get('starting_inventory') == {}, 'invalid fixture')
    pins = {key: pin.get(key) for key in ('source_revision', 'source_tree_sha256', 'binary_sha256',
                                          'postgresql_settings_sha256', 'postgresql_version', 'silo_image')}
    for key, length in (('source_revision', 40), ('source_tree_sha256', 64), ('binary_sha256', 64), ('postgresql_settings_sha256', 64)):
        require(type(pins[key]) is str and re.fullmatch(f'[0-9a-f]{{{length}}}', pins[key]), 'invalid pin')
    require(type(pins['silo_image']) is str and pins['silo_image'], 'missing image pin')
    require(start.get('revision') == pins['source_revision'] and start.get('binary_sha256') == pins['binary_sha256'], 'fixture pins disagree')
    wall = number(rows[-1].get('elapsed'), 'supervisor elapsed')
    require(all(any(r.get('event') == kind for r in rows) for kind in
                ('silo_teardown','silo_stop','silo_network_teardown')), 'missing teardown')
    require(one(rows, 'silo_teardown').get('removed') is True
            and one(rows, 'silo_network_teardown').get('removed') is True
            and one(rows, 'silo_stop').get('returncode') == 0, 'unverified teardown')
    drains = [r for r in rows if r.get('event') == 'drain']
    require(len(drains) == rows[-1].get('drains') == 4, 'missing supervised drains')
    for drain in drains:
        require(drain.get('failures') == {} and drain.get('transport_failure_events') == []
                and type(drain.get('wire')) is dict and drain['wire']
                and all(value.get('incomplete') == 0 for value in drain['wire'].values()),
                'failed or incomplete drain')
    controls = [r for r in rows if r.get('event') == 'ms130_control']
    control_signature = [(r.get('command', '').split()[:2], r.get('status')) for r in controls]
    for required in ((['build','1'],'pending'), (['verify','1'],'verified'), (['activate','1'],'active'),
                     (['build','2'],'pending'), (['verify','2'],'verified'), (['activate','2'],'rejected'),
                     (['activate','2'],'active'), (['build','3'],'pending'), (['cancel','3'],'cancelled'),
                     (['drop','4'],'dropped')):
        require(required in control_signature, f'missing lifecycle transition: {required}')
    require(sum(1 for command, status in control_signature if command == ['verify','2'] and status == 'verified') >= 2
            and sum(1 for command, status in control_signature if command == ['activate','2'] and status == 'rejected') >= 2,
            'missing stale activation and re-verification')
    for control in controls:
        result = control.get('result')
        require(type(result) is dict, 'missing control result')
        if control['status'] != 'rejected':
            for key in ('copied', 'applied', 'retained', 'activation_work'):
                integer(result.get(key), 'lifecycle '+key)
    control_metrics = [dict(command=r['command'], status=r['status'], latency_ns=integer(r.get('latency_ns'), 'control latency'),
                            access=r.get('result', {}).get('access'),
                            lifecycle={key: r.get('result', {}).get(key) for key in ('copied','applied','retained','activation_work')})
                       for r in controls]
    cold, equal, next_, continuation = (one(rows, name) for name in ('ms130_cold','ms130_equal_endpoint',
                                                                      'ms130_distinguished_endpoint','ms130_continuation'))
    for event in (cold, equal, next_, continuation):
        require(event.get('query') == query, 'query mismatch')
    require(equal.get('history') == next_.get('history') == history and continuation.get('distinguished') is True,
            'history or continuation mismatch')
    require(integer(equal.get('cut'), 'equal cut', 1) < integer(next_.get('cut'), 'next cut', 1)
            and integer(equal.get('sequence'), 'equal sequence', 1) < integer(next_.get('sequence'), 'next sequence', 1)
            and continuation.get('cut') == next_['cut'], 'endpoint identities do not advance')
    views = [r for r in rows if r.get('event') == 'ms130_view']
    require(views and all(r.get('query') == query for r in views), 'missing or mixed views')
    for endpoint in (equal, next_):
        require(any(v.get('cut') == endpoint['cut'] and v.get('sequence') == endpoint['sequence']
                    and type(v.get('value')) is dict and 'rows' in v['value'] and bag(v['value']['rows']) == bag(endpoint['rows'])
                    for v in views), 'endpoint has no matching observed view')
    access = [r.get('access') for r in views if r.get('access') is not None]
    require(access and all(type(a) is dict and all(type(a.get(k)) is int and a[k] >= 0
                  for k in ('affected_keys','copied_images','probes','visits')) for a in access), 'missing work/access counters')
    view_metrics = [dict(cut=v['cut'], sequence=v['sequence'], latency_ns=integer(v.get('latency_ns'), 'view latency'),
                         access=v.get('access'), distinct_rows=len(v['value']['rows']) if 'rows' in v['value'] else None,
                         occurrences=sum(v['value']['rows'][i][1] for i in range(len(v['value']['rows']))) if 'rows' in v['value'] else None)
                    for v in views]
    advances = [r for r in rows if r.get('event') == 'ms130_advance']
    observed = [r for r in rows if r.get('event') == 'observed']
    require(advances and observed, 'missing source advances')
    for advance in advances:
        require(advance.get('query') == query and integer(advance.get('mutations'), 'mutations', 1) <= 32
                and integer(advance.get('latency_ns'), 'source latency') >= 0
                and any(o.get('cut') == advance.get('cut') and o.get('stats', {}).get('sequence') == advance.get('sequence')
                        for o in observed), 'source advance lacks matched observation')
    cold_ns = integer(cold.get('ns'), 'cold timestamp', 1)
    following = [r for r in advances if integer(r.get('ns'), 'advance timestamp', 1) > cold_ns]
    require(following and following[0]['cut'] == next_['cut'], 'missing next change after cold inspection')
    cold_inspection = cold.get('inspection', {})
    require(cold_inspection.get('cut') == equal['cut'] and cold_inspection.get('sequence') == equal['sequence'], 'cold cut mismatch')
    require(cold.get('view', {}).get('cut') == equal['cut'] and bag(cold['view'].get('rows')) == bag(equal['rows']), 'cold view mismatch')
    images = image_metrics(cold_inspection.get('lineage', {}).get('images'), history)
    recovery_access = cold_inspection.get('access')
    require(type(recovery_access) is dict and all(type(recovery_access.get(k)) is int and recovery_access[k] >= 0
            for k in ('read_copied_rows', 'read_state_rows', 'recovery_result_rows', 'recovery_source_rows')), 'missing recovery access')
    maintenance = [r for r in rows if r.get('event') == 'lifecycle_maintenance']
    debt = one(rows, 'lifecycle_settled_debt')
    require(maintenance and maintenance[0].get('stage') == 'flush-collect'
            and any(r.get('stage') == 'age-collect' for r in maintenance), 'missing retirement maintenance')
    require(debt.get('cycle') == 1 and debt.get('ceiling_objects') == 18
            and 0 <= integer(debt.get('objects'), 'settled objects') < 18
            and integer(debt.get('bytes'), 'settled bytes') < integer(debt.get('ceiling_bytes'), 'settled byte ceiling', 1)
            and type(debt.get('reclaimed_previous_wal')) is list and debt['reclaimed_previous_wal'], 'invalid settlement or retirement')
    settlement_ns = integer(debt.get('ns'), 'settlement time') - integer(maintenance[0].get('ns'), 'maintenance time') + integer(maintenance[0].get('latency_ns'), 'flush latency')
    require(settlement_ns >= 0, 'negative settlement time')
    integer(inventory.get('peak_count'), 'peak objects'); integer(inventory.get('peak_bytes'), 'peak bytes')
    require(integer(inventory.get('live_count'), 'live objects') <= inventory['peak_count']
            and integer(inventory.get('live_bytes'), 'live bytes') <= inventory['peak_bytes'], 'invalid inventory peak')
    require(inventory.get('failed_deletes') == 0 and inventory.get('failed_reads') == 0
            and inventory.get('transport_failure_total') == 0 and inventory.get('containment_stops') == 0
            and inventory.get('operations_inflight') == 0 and inventory.get('wire_handler_iterations') == 0,
            'incomplete final inventory')
    wire = inventory.get('wire_operations')
    require(type(wire) is dict and wire, 'missing wire accounting')
    wire_summary = {}
    for operation, data in wire.items():
        require(type(operation) is str and type(data) is dict and data.get('incomplete') == 0, 'invalid wire operation')
        wire_summary[operation] = {key: integer(data.get(key), 'wire '+key) for key in ('requests','request_bytes','response_bytes')}
    request_budget = inventory.get('request_budget')
    require(type(request_budget) is dict, 'missing request budget')
    budget = {key: integer(request_budget.get(key), 'budget '+key) for key in ('total','product','control','cleanup')}
    high_water = [r for r in rows if r.get('event') == 'child_high_water']
    require(high_water, 'missing cumulative child resource measurements')
    for row in high_water:
        integer(row.get('cumulative_peak_rss_bytes'), 'child RSS', 1)
        number(row.get('cumulative_child_cpu_seconds'), 'child CPU')
    for row in exits:
        integer(row['peak_rss_bytes'], 'worker RSS', 1); number(row['cpu_s'], 'worker CPU'); number(row['elapsed_s'], 'worker wall')
    source_access = []
    for row in observed:
        stats = row.get('stats', {})
        require(type(stats.get('access')) is dict, 'missing source access')
        results = row.get('results')
        require(type(results) is dict and set(results) == {'sales','orders','r2','r3','r4','r5'}, 'missing sibling outcomes')
        source_access.append(dict(cut=row['cut'], sequence=stats.get('sequence'), access=stats['access'],
                                  objects=stats.get('objects'), bytes=stats.get('bytes'),
                                  results={name: {'cut': result.get('cut'), 'status': result.get('status'),
                                                  'failed': result.get('failed'), 'rows': len(result.get('rows', []))}
                                           for name, result in results.items()}))
    frozen = [r for r in observed if r['results']['orders'].get('status') == 'quarantined'
              and r['results']['r3'].get('status') == 'quarantined']
    require(len(frozen) >= 2 and frozen[-1]['cut'] > frozen[0]['cut'], 'missing frozen siblings and later progress')
    for name in ('orders','r3'):
        require(frozen[-1]['results'][name] == frozen[0]['results'][name], 'frozen sibling changed')
    require(all(frozen[-1]['results'][name].get('status') == 'active'
                and frozen[-1]['results'][name].get('cut') == frozen[-1]['cut']
                for name in ('sales','r2','r4','r5')), 'healthy siblings did not advance')
    return dict(path=str(path), query=query, history=history, pins=pins, fixture_id=start['fixture_id'],
                bucket=pin.get('bucket'), wall_s=wall, worker_exits=exits,
                cumulative_children=dict(cpu_s=high_water[-1]['cumulative_child_cpu_seconds'],
                                         peak_rss_bytes=max(r['cumulative_peak_rss_bytes'] for r in high_water)),
                physical=dict(peak_objects=inventory['peak_count'], peak_bytes=inventory['peak_bytes'],
                              final_objects=integer(inventory.get('live_count'), 'live objects'),
                              final_bytes=integer(inventory.get('live_bytes'), 'live bytes'),
                              requests=budget, wire=wire_summary),
                source_advances=[{k:r[k] for k in ('cut','sequence','mutations','latency_ns')} for r in advances],
                source_access=source_access, views=view_metrics, controls=control_metrics,
                cold=dict(latency_ns=integer(cold.get('latency_ns'), 'cold latency'), access=recovery_access, source_images=images),
                next_change={k:following[0][k] for k in ('cut','sequence','mutations','latency_ns')},
                retirement=dict(settlement_ns=settlement_ns, objects=debt['objects'], bytes=debt['bytes'],
                                reclaimed_wal_objects=len(debt['reclaimed_previous_wal']),
                                maintenance=[{k:r[k] for k in ('stage','latency_ns')} for r in maintenance]),
                equal_endpoint=equal, continuation_endpoint=next_)


def summarize(paths):
    require(len(paths) <= 14, 'too many histories for seven pairs')
    runs = [reduce_run(path) for path in paths]
    groups = defaultdict(dict)
    for run in runs:
        require(run['history'] not in groups[run['query']], 'duplicate history')
        groups[run['query']][run['history']] = run
    pairs = []
    for query, histories in sorted(groups.items()):
        require(set(histories) == {'present','absent'}, f'query {query}: incomplete pair')
        present, absent = histories['present'], histories['absent']
        require(present['pins'] == absent['pins'] and present['fixture_id'] != absent['fixture_id']
                and present['bucket'] != absent['bucket'], 'pair pin mismatch or shared fixture')
        require(bag(present['equal_endpoint']['rows']) == bag(absent['equal_endpoint']['rows'])
                and bag(present['continuation_endpoint']['rows']) != bag(absent['continuation_endpoint']['rows']),
                'histories do not distinguish equal outputs')
        pairs.append(dict(query=query, present=present, absent=absent))
    require(pairs, 'no paired runs')
    require(all(pair['present']['pins'] == pairs[0]['present']['pins'] for pair in pairs), 'mixed candidate pins')
    return dict(kind='descriptive MS-130 paired W5 process evidence', pairs=pairs,
                legend={
                    'wall_s':'whole supervised fixture, including setup and cleanup',
                    'worker_exits':'init and resume worker wait4 CPU, RSS and wall; CPU excludes inspect/drain workers',
                    'cumulative_children':'OS cumulative child CPU and maximum RSS, including non-worker children; not a per-worker sum',
                    'source_advances':'each latency includes source commit, independent oracle, feedback and observed results',
                    'views':'per-command latency and reported access snapshots; counters are not summed',
                    'controls':'per-command latency, reported work counters and access; includes durable and lifecycle work; snapshots are not summed',
                    'cold':'inspection plus drain latency; access reports copied and recovery rows; images count retained supports',
                    'next_change':'first composite source advance after cold inspection',
                    'physical':'final pre-cleanup inventory and cumulative wire operations; request budget and wire counts are distinct',
                    'retirement':'flush through first qualifying settled sample including age wait; reclaimed WAL object count',
                    'scope':'one bounded development fixture per history; no throughput, locality, steady-state or production claim'})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('logs', nargs='+', type=Path, help='completed .jsonl or .jsonl.gz paired runs')
    args = parser.parse_args()
    print(json.dumps(summarize(args.logs), indent=2, sort_keys=True, allow_nan=False))


if __name__ == '__main__':
    main()
