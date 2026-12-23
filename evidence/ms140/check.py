"""Sanitize and verify the bounded MS-140 sales discriminator observation."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re

REVISION = '8e2e359c0a1508e10919591ce966c20c4dccdcef'
TREE = 'fddeb94492924f78ea4f31d439228a5ab0f51f1428f30d7faafd3447bbe9f3b7'
BINARY = 'bb2ddca79b31012a91068328580b15db373807a6c832836d16d3d32b3537a434'
PG = '5c07ee5cf774cbd4a27ee152c00d361ae10d163b9804ddbdc5671640b7178086'
IMAGE = 'pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329'
RAW = 'cbc2b4e5484f0e1f8ade36f8e5503384a7803364e2ce75111669e5ea38e6db8f'


class EvidenceError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise EvidenceError(message)


def select(value, names):
    require(type(value) is dict and all(k in value for k in names), 'missing required evidence field')
    return {k: value[k] for k in names}


def sanitize(path):
    with Path(path).open('rb') as source:
        data = source.read((16 << 20) + 1)
    require(len(data) <= 16 << 20 and hashlib.sha256(data).hexdigest() == RAW, 'raw evidence digest mismatch')
    keys = {}
    base_time = None
    output = [{'event': 'artifact', 'raw_sha256': RAW,
               'limits': 'One first-discriminator run; three equal windows, long-run equilibrium and qualification were not demonstrated.'}]
    start = pin = cleanup = None

    def key(value):
        require(type(value) is str and value, 'invalid object identifier')
        if value not in keys:
            kind = ('wal' if '/wal/' in value else 'sst' if '/compacted/' in value else
                    'manifest' if value.endswith('.manifest') else
                    'compaction' if value.endswith('.compactions') else 'other')
            keys[value] = f'{kind}-{len(keys) + 1:04d}'
        return keys[value]

    def inventory(value):
        require(type(value) is dict, 'invalid inventory')
        return {key(k): v for k, v in value.items()}

    def puts(value):
        require(type(value) is list, 'invalid marker PUTs')
        return [[key(k), present, status] for k, present, status in value]

    fields = {
        'fixture_start': ('case', 'count', 'revision', 'binary_sha256', 'image'),
        'fixture_pin': ('source_revision', 'source_tree_sha256', 'binary_sha256', 'postgresql_settings_sha256',
                        'postgresql_version', 'silo_image', 'max_requests', 'max_seconds', 'object_ceiling', 'byte_ceiling',
                        'starting_inventory'),
        'health': ('setup_requests',), 'start': ('mode', 'fault', 'worker'),
        'ms140_control': ('slot', 'request', 'operation', 'success', 'latency_ns'),
        'ms140_pull': ('slot', 'bytes', 'latency_ns'),
        'ms140_applied': ('slot', 'boundary', 'duplicate', 'rows'),
        'ms140_signed_page': ('slot', 'boundary', 'interrupted', 'rows'),
        'ms140_partial': ('boundary', 'previous', 'partial_ack_rejected', 'revoked_denied', 'tamper_denied', 'wrong_scope_denied'),
        'ms140_worker_lost': ('slow', 'fast'), 'manual_stop': ('before', 'requests'),
        'child_high_water': ('cumulative_child_cpu_seconds', 'cumulative_peak_rss_bytes'),
        'drain': ('live', 'peak', 'request_budget', 'failed_deletes', 'failures', 'transport_failure_events', 'wire'),
        'drain_result': ('files', 'continuation', 'ready_tail', 'epoch', 'replay_after', 'next_wal'),
        'ms140_protected': ('slot', 'lag', 'successor'),
        'ms140_expired': ('slot', 'elapsed_ms', 'last', 'current'),
        'lifecycle_maintenance': ('cycle', 'stage', 'latency_ns'),
        'lifecycle_settled_debt': ('objects', 'bytes', 'ceiling_objects', 'ceiling_bytes', 'cycle'),
        'ms140_cold_survivor': ('boundary',), 'silo_teardown': ('removed',),
        'silo_stop': ('returncode',), 'silo_network_teardown': ('removed',), 'cleanup_verified': (),
    }
    ignored = {'postgres_disk_headroom', 'slot_initial', 'feedback', 'observed', 'access', 'drain_inventory'}
    for line in data.decode('utf-8').splitlines():
        if line.startswith('scenario '):
            require(line == 'scenario ms140', 'unexpected scenario'); continue
        if line.startswith('inventory '):
            require(line.startswith('inventory ms140 '), 'unexpected inventory'); continue
        if line.startswith('exit '):
            match = re.fullmatch(r'exit (init|resume) manual peak_rss_bytes (\d+) cpu_s ([0-9.]+) elapsed_s ([0-9.]+)', line)
            require(match is not None, 'invalid exit measurement')
            output.append({'event': 'worker_exit', 'mode': match[1], 'peak_rss_bytes': int(match[2]),
                           'cpu_s': float(match[3]), 'elapsed_s': float(match[4])})
            continue
        try:
            row = json.loads(line)
        except (ValueError, TypeError):
            raise EvidenceError('invalid raw record') from None
        require(type(row) is dict and type(row.get('event')) is str, 'invalid raw event')
        event = row['event']
        if event == 'fixture_start': start = row
        if event == 'fixture_pin': pin = row
        if event == 'cleanup_verified': cleanup = row
        if event in ignored:
            continue
        if event in fields:
            # Transport failures can contain paths; retain their presence, never their contents.
            if event == 'drain':
                require(row['failures'] == {} and row['transport_failure_events'] == [], 'transport failure')
            item = {'event': event, **select(row, fields[event])}
        elif event == 'oracle':
            value = row['expected']; lineage = value['lineage']
            item = {'event': event, 'boundary': [value['sequence'], value['cut'], lineage['receipt'][1]],
                    'images': lineage['images'], 'sales': value['sales']['rows']}
        elif event in ('ms140_store_open', 'ms140_store_close'):
            stats = row['stats']
            safe_stats = select(stats, ('live_count', 'live_bytes', 'peak_count', 'peak_bytes', 'failed_deletes',
                                        'containment_stops', 'transport_failure_total', 'operations_inflight',
                                        'wire_handler_iterations', 'request_budget', 'operations_by_class'))
            item = {'event': event, 'inventory': inventory(row['inventory']), 'stats': safe_stats}
            if event == 'ms140_store_close':
                item['truncated'] = row['truncated']; item['marker_puts'] = puts(row['marker_puts'])
                item['mutations'] = []
                for mutation in row['mutations']:
                    if base_time is None: base_time = mutation['started_ns']
                    entry = select(mutation, ('method', 'request_bytes', 'marker', 'status', 'delivery', 'outcome'))
                    entry.update(started_ns=mutation['started_ns'] - base_time, ended_ns=mutation['ended_ns'] - base_time,
                                 keys=[key(k) for k in mutation['keys']],
                                 before={key(k): v for k, v in mutation['before'].items()},
                                 after={key(k): v for k, v in mutation['after'].items()})
                    item['mutations'].append(entry)
        elif event == 'ms140_compaction':
            item = {'event': event, **select(row, ('runs', 'completed', 'highwaters')),
                    'required': [key(k) for k in row['required']], 'inventory': inventory(row['inventory'])}
        elif event == 'ms140_obsolete':
            item = {'event': event, **select(row, ('sequence', 'objects', 'remaining')),
                    'puts': puts(row['puts']), 'inventory': inventory(row['inventory'])}
        elif event == 'ms140_cold':
            cold = row['inspection']; value = cold['lineage']
            item = {'event': event, 'elapsed_ns': row['elapsed_ns'],
                    'boundary': [cold['sequence'], cold['cut'], value['receipt'][1]],
                    'sales': cold['sales']['rows'], 'lifecycle_status': row['lifecycle']['status']}
        elif event == 'ms140_after_settlement':
            item = {'event': event, 'view': select(row['view'], ('cut', 'sequence', 'generation', 'plan', 'query', 'types', 'scale', 'rows'))}
        else:
            raise EvidenceError('unexpected raw event')
        if 'ns' in row: item['ns'] = row['ns']
        output.append(item)
    require(start and pin and cleanup and start['fixture_id'] == cleanup['fixture_id'] == pin['silo']['fixture_id'],
            'cleanup identity mismatch')
    return output


def bag(rows, signed=False):
    require(type(rows) is list, 'invalid sales bag')
    result = Counter()
    for row in rows:
        require(type(row) is list and len(row) == (4 if signed else 3), 'invalid sales row')
        region, count, cents = row[:3]
        require(type(region) is str and type(count) is int and count > 0 and type(cents) is str
                and re.fullmatch(r'-?(0|[1-9][0-9]*)', cents), 'invalid sales type')
        weight = row[3] if signed else 1
        require(type(weight) is int and weight != 0, 'invalid weight')
        key = (region, count, cents)
        require(key not in result, 'duplicate row')
        result[key] = weight
    return result


def one(rows, name):
    found = [v for v in rows if v['event'] == name]
    require(len(found) == 1, 'missing or repeated ' + name)
    return found[0]


def verify(rows):
    require(type(rows) is list and rows and all(type(v) is dict and type(v.get('event')) is str for v in rows), 'invalid records')
    allowed = {'artifact', 'fixture_start', 'fixture_pin', 'health', 'start', 'ms140_control', 'ms140_pull',
               'ms140_applied', 'ms140_signed_page', 'ms140_partial', 'ms140_worker_lost', 'manual_stop',
               'child_high_water', 'drain', 'drain_result', 'ms140_protected', 'ms140_expired',
               'lifecycle_maintenance', 'lifecycle_settled_debt', 'ms140_cold_survivor', 'silo_teardown',
               'silo_stop', 'silo_network_teardown', 'cleanup_verified', 'oracle', 'ms140_store_open',
               'ms140_store_close', 'ms140_compaction', 'ms140_obsolete', 'ms140_cold',
               'ms140_after_settlement', 'worker_exit'}
    require(all(r['event'] in allowed for r in rows), 'unexpected or failed event')
    require(one(rows, 'artifact')['raw_sha256'] == RAW, 'raw digest mismatch')
    pin = one(rows, 'fixture_pin'); start = one(rows, 'fixture_start')
    require((pin['source_revision'], pin['source_tree_sha256'], pin['binary_sha256'], pin['postgresql_settings_sha256'],
             pin['postgresql_version'], pin['silo_image']) == (REVISION, TREE, BINARY, PG, '180007', IMAGE), 'pin mismatch')
    require((start['case'], start['count'], start['revision'], start['binary_sha256'], start['image']) ==
            ('ms140', 5, REVISION, BINARY, IMAGE) and pin['starting_inventory'] == {}, 'fixture mismatch')
    require((pin['max_requests'], pin['max_seconds'], pin['object_ceiling'], pin['byte_ceiling']) ==
            (8192, 180, 768, 48 << 20), 'fixture bounds mismatch')
    oracles = [r for r in rows if r['event'] == 'oracle']
    require(len(oracles) == 8, 'missing source cuts')
    expected = {}
    previous_cut = 0
    for seq, oracle in enumerate(oracles, 1):
        boundary = oracle['boundary']
        require(type(boundary) is list and len(boundary) == 3 and boundary[0] == seq
                and type(boundary[1]) is int and boundary[1] > previous_cut and type(boundary[2]) is int
                and (boundary[2] == 0 if seq == 1 else boundary[2] > 0), 'invalid boundary')
        previous_cut = boundary[1]
        customers, orders = {}, {}
        for image in oracle['images']:
            require(type(image) is dict and len(image) == 1, 'invalid image')
            if 'C' in image:
                v = image['C']; require(type(v) is list and len(v) == 2 and type(v[0]) is int and type(v[1]) is str and v[0] not in customers, 'invalid customer')
                customers[v[0]] = v[1]
            else:
                require('O' in image, 'invalid image kind')
                v = image['O']; require(type(v) is list and len(v) == 3 and all(type(x) is int for x in v) and v[0] not in orders, 'invalid order')
                orders[v[0]] = v[1:]
        totals = {}
        for customer, cents in orders.values():
            if customer in customers:
                region = customers[customer]; count, amount = totals.get(region, (0, 0)); totals[region] = count + 1, amount + cents
        raw = Counter({(region, n, str(cents)): 1 for region, (n, cents) in totals.items()})
        require(raw == bag(oracle['sales']), 'SQL and raw images differ')
        expected[seq] = (boundary, raw)
    require(expected[2][1] == expected[4][1] and expected[1][1] == expected[3][1] and expected[2][0] != expected[4][0], 'W5 mismatch')
    require(expected[4][1] == expected[5][1], 'no unchanged publication')
    pages = [r for r in rows if r['event'] == 'ms140_signed_page']
    require([(r['slot'], r['boundary'][0], r['interrupted']) for r in pages] == [
        (1, 1, False), (0, 2, True), (1, 2, False), (1, 3, False), (0, 2, False),
        (0, 3, False), (0, 4, False), (1, 4, False), (1, 5, False), (1, 5, False),
        (1, 6, False), (1, 7, False), (1, 8, False)], 'missing signed pages')
    for page in pages:
        seq = page['boundary'][0]; require(seq in expected and page['boundary'] == expected[seq][0], 'page boundary mismatch')
        prior = Counter() if seq == 1 else expected[seq-1][1]
        current = expected[seq][1]
        delta = Counter({k: current[k]-prior[k] for k in current.keys() | prior.keys() if current[k] != prior[k]})
        require(bag(page['rows'], True) == delta, 'signed page mismatch')
    for slot, order in ((0, [1, 2, 3, 4]), (1, [1, 2, 3, 4, 5, 5, 6, 7, 8])):
        applied = [r for r in rows if r['event'] == 'ms140_applied' and r['slot'] == slot]
        require([r['boundary'][0] for r in applied] == order, 'missing or reordered application')
        for r in applied:
            seq = r['boundary'][0]; require(r['boundary'] == expected[seq][0] and bag(r['rows'], True) == expected[seq][1], 'client bag mismatch')
        require([r['boundary'][0] for r in applied if r['duplicate']] == ([5] if slot == 1 else []), 'duplicate mismatch')
    require(any(p['slot'] == 0 and p['boundary'] == expected[2][0] and p['interrupted'] for p in pages), 'missing interrupted A')
    pulls = [r for r in rows if r['event'] == 'ms140_pull']
    require(Counter(r['slot'] for r in pulls) == Counter({0: 18, 1: 27, 2: 1})
            and all(type(r['bytes']) is int and 0 < r['bytes'] <= 8192
                    and type(r['latency_ns']) is int and r['latency_ns'] > 0 for r in pulls), 'pull accounting mismatch')
    controls = [r for r in rows if r['event'] == 'ms140_control']
    require([(r['slot'], r['request'], r['operation'], r['success']) for r in controls] == [
        (0, 1, 'register', True), (1, 1, 'register', True), (2, 1, 'register', True), (2, 2, 'revoke', True),
        (0, 2, 'ack', True), (1, 2, 'ack', True), (1, 3, 'ack', True), (1, 4, 'ack', True),
        (0, 3, 'ack', True), (0, 4, 'ack', True), (0, 5, 'ack', True), (1, 5, 'ack', True),
        (1, 6, 'ack', True), (1, 7, 'ack', True), (1, 8, 'ack', True), (1, 9, 'ack', True),
        (1, 10, 'cancel', True)], 'control sequence mismatch')
    partial = one(rows, 'ms140_partial'); lost = one(rows, 'ms140_worker_lost')
    require(partial['boundary'] == expected[2][0] and partial['previous'] == expected[1][0]
            and all(partial[k] is True for k in ('partial_ack_rejected', 'revoked_denied', 'tamper_denied', 'wrong_scope_denied'))
            and lost['slow'] == expected[1][0] and lost['fast'] == expected[3][0], 'missing fault controls')
    index = lambda name: next(i for i, r in enumerate(rows) if r['event'] == name)
    require(index('ms140_partial') < index('manual_stop') < index('ms140_worker_lost') < index('ms140_cold') < index('ms140_cold_survivor'), 'fault ordering')
    cold = one(rows, 'ms140_cold')
    require(cold['boundary'] == expected[3][0] and bag(cold['sales']) == expected[3][1]
            and cold['lifecycle_status'] == 'active' and type(cold['elapsed_ns']) is int
            and 0 < cold['elapsed_ns'] <= 20_000_000_000, 'cold recovery mismatch')
    protected = one(rows, 'ms140_protected')
    require(protected['slot'] == 0 and protected['successor'] == expected[5][0] and protected['lag'] == 3,
            'missing protected successor')
    drained = one(rows, 'drain_result')
    require(drained['files'] == 0 and drained['continuation'] == 'Low' and drained['ready_tail'] == 709
            and drained['next_wal'] == drained['replay_after'] + 1, 'offline drain mismatch')
    expired = one(rows, 'ms140_expired')
    require(type(expired['elapsed_ms']) is int and 0 <= expired['elapsed_ms'] < 60_000
            and expired['last'] == expected[4][0] and expired['current'] == expected[8][0] and expired['slot'] == 0, 'expiry mismatch')
    require(one(rows, 'ms140_cold_survivor')['boundary'] == expected[8][0], 'survivor missing')
    settled = one(rows, 'lifecycle_settled_debt')
    require(settled['objects'] == 15 and settled['objects'] < settled['ceiling_objects'] == 18
            and settled['bytes'] == 22680 and settled['bytes'] < settled['ceiling_bytes'], 'settlement mismatch')
    comp = one(rows, 'ms140_compaction')
    require(set(comp['runs']) & set(comp['completed']) and len(set(comp['required'])) == 9
            and set(comp['required']) <= set(comp['inventory'])
            and len(comp['inventory']) == settled['objects'] and sum(comp['inventory'].values()) == settled['bytes']
            and all(type(v) is int and v >= 0 for v in comp['highwaters'].values()), 'missing compaction protection')
    build = one(rows, 'ms140_after_settlement')['view']
    require((build['sequence'], build['cut'], build['generation'], build['plan'], build['query']) ==
            (8, expected[8][0][1], 2, 'indexed', 1) and index('lifecycle_settled_debt') < index('ms140_after_settlement'), 'fresh build mismatch')
    closes = [r for r in rows if r['event'] == 'ms140_store_close']
    require(len(closes) == 6 and all(r['truncated'] is False for r in closes), 'missing store inventory')
    require(one(rows, 'ms140_store_open')['inventory'] == {}, 'nonempty initial store')
    mutations = [m for r in closes for m in r['mutations']]
    require(len(mutations) == 191 and any(m['method'] == 'MULTI_DELETE' for m in mutations), 'missing object mutation attempts')
    for m in mutations:
        require(m['method'] in ('PUT', 'DELETE', 'MULTI_DELETE') and type(m['keys']) is list and m['keys']
                and type(m['request_bytes']) is int and m['request_bytes'] >= 0
                and type(m['started_ns']) is int and type(m['ended_ns']) is int and 0 <= m['started_ns'] <= m['ended_ns']
                and m['outcome'] == 'response' and m['delivery'] == 'delivered' and m['status'] in (200, 204, 412)
                and type(m['marker']) is bool and set(m['keys']) == set(m['before']) == set(m['after'])
                and all(re.fullmatch(r'(wal|sst|manifest|compaction|other)-[0-9]{4}', k) for k in m['keys'])
                and all(v is None or (type(v) is int and v >= 0) for v in list(m['before'].values()) + list(m['after'].values())),
                'mutation evidence incomplete')
    rejected = [m for m in mutations if m['status'] == 412]
    require(len(rejected) == 1 and rejected[0]['method'] == 'PUT'
            and rejected[0]['before'] == rejected[0]['after'], 'conditional-write outcome mismatch')
    for close in closes:
        stats = close['stats']; inv = close['inventory']
        require(len(inv) == stats['live_count'] and sum(inv.values()) == stats['live_bytes']
                and stats['peak_count'] < 768 and stats['peak_bytes'] < 48 << 20
                and stats['failed_deletes'] == stats['containment_stops'] == stats['transport_failure_total'] == 0
                and stats['operations_inflight'] == stats['wire_handler_iterations'] == 0, 'inventory or resource mismatch')
        budget = stats['request_budget']; require(budget['total'] <= 8192 and budget['product'] <= 8072
                and budget['control'] <= 120 and budget['cleanup'] <= 32 and budget['refused'] == 0, 'request budget')
    obsolete = one(rows, 'ms140_obsolete'); final = obsolete['inventory']
    require(len(final) == 20 and sum(final.values()) == 22944 and final == closes[-1]['inventory'], 'post-build inventory mismatch')
    observed_markers = Counter((m['keys'][0], m['marker'], m['status']) for m in mutations
                               if m['method'] == 'PUT' and m['marker'])
    require(observed_markers == Counter(tuple(p) for p in obsolete['puts'] if p[1]), 'marker PUT trace mismatch')
    marker_keys = {k for k, marked, status in obsolete['puts'] if marked and status is not None and 200 <= status < 300}
    latest = {k: marked for k, marked, status in obsolete['puts'] if status is not None and 200 <= status < 300}
    require(obsolete['sequence'] == 2 and obsolete['objects'] == len(marker_keys) == 11 and obsolete['remaining'] == 0
            and marker_keys - final.keys() and not any(marked and k in final for k, marked in latest.items()), 'obsolete marker remains')
    require(one(rows, 'silo_teardown')['removed'] is True and one(rows, 'silo_network_teardown')['removed'] is True
            and one(rows, 'silo_stop')['returncode'] == 0, 'cleanup failed')
    one(rows, 'cleanup_verified')
    require(index('ms140_obsolete') < index('silo_teardown') < index('silo_stop')
            < index('silo_network_teardown') < index('cleanup_verified'), 'cleanup ordering')
    drains = [r for r in rows if r['event'] == 'drain']
    require(len(drains) == 5 and all(r['failures'] == {} and r['transport_failure_events'] == []
            and r['failed_deletes'] == 0 and type(r['wire']) is dict and r['wire']
            and all(v['incomplete'] == 0 for v in r['wire'].values()) for r in drains),
            'drain failures or incomplete transport')
    exits = [r for r in rows if r['event'] == 'worker_exit']
    require([r['mode'] for r in exits] == ['init', 'resume', 'resume']
            and all(0 < r['peak_rss_bytes'] <= 384 << 20 and r['elapsed_s'] > 0 and r['cpu_s'] >= 0 for r in exits), 'worker measurements')
    return {'cuts': len(oracles), 'mutations': len(mutations), 'settled_objects': 15,
            'post_build_objects': 20, 'scope': 'first sales discriminator; no equilibrium or qualification claim'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('artifact', type=Path)
    parser.add_argument('--sanitize', type=Path, help='regenerate the artifact from the exact raw run')
    args = parser.parse_args()
    if args.sanitize:
        rows = sanitize(args.sanitize)
        verify(rows)
        args.artifact.write_text(''.join(json.dumps(row, separators=(',', ':'), ensure_ascii=True) + '\n' for row in rows))
    else:
        with args.artifact.open('rb') as source:
            data = source.read((16 << 20) + 1)
        require(len(data) <= 16 << 20, 'artifact exceeds bound')
        rows = [json.loads(line) for line in data.decode('utf-8').splitlines()]
    print(json.dumps(verify(rows), sort_keys=True))


if __name__ == '__main__':
    main()
