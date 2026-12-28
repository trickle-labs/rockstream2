"""Reduce one private MS-148 source trace. No bucket paths, application inputs or keys in the output."""
import argparse
import hashlib
import json
import os
import stat
from pathlib import Path
import runpy

from native_lifecycle_fixture import DEFAULT_DAEMON, PG_SETTINGS
from native_ms148_source import CASES, HANDOFF, proof, relation, require

DIAGNOSIS_ROOT = Path('/private/tmp')
ms147 = runpy.run_path(str(proof.ROOT / 'evidence/ms147/report.py'))


def same(left, right, label):
    require(json.dumps(left, sort_keys=True) == json.dumps(right, sort_keys=True), label)


def retained(row, variant, states):
    txs = row['transactions']
    same([row['variant'], len(txs)], [variant, 3], 'retained transactions')
    previous = row['probe_point']
    same(previous, states[0]['cut'], 'wrong source consistent point')
    oid = int(states[0]['source'].split(':')[-3])
    for i, tx in enumerate(txs):
        ddl = tx['ddl']
        if variant == 'clean' or not i:
            same(ddl, None, 'unexpected DDL')
        else:
            require(previous <= ddl['start'] < ddl['commit'] < ddl['end'] <= tx['start'], 'DDL order')
        require(previous <= tx['start'] < tx['commit'] < tx['end'], 'invalid WAL range')
        previous = tx['end']
        identity = 'd' if variant == 'identity' and i == 1 else 'f'
        attnum = 3 + i if variant == 'column' else 3
        schema = tx['catalog']
        same(schema, dict(oid=oid, identity=identity, columns=[
            [1, 'order_id', 20, -1, True], [2, 'customer_id', 20, -1, True],
            [attnum, 'amount', 1700, 1179654, True]]), 'historical catalog')
        same([tx['frames'], tx['update_tuple'], tx['relation']],
             ['BUC' if variant == 'clean' and i else 'BRUC', 'N' if identity == 'd' else 'O',
              relation(oid, identity).hex()], 'historical wire mapping')
        if not i or variant == 'clean':
            same(states[i + 1]['lineage']['receipt'][:2], [tx['end'], tx['xid']], 'retained receipt')
    require(len({t['xid'] for t in txs}) == 3, 'duplicate mapping transaction')


def verify_diagnosis(row, seed, inventory):
    root = Path(row['path'])
    require(root.parent == DIAGNOSIS_ROOT and root.name.startswith('ms148-unselected-')
            and stat.S_ISDIR(root.lstat().st_mode) and root.stat().st_uid == os.getuid()
            and stat.S_IMODE(root.stat().st_mode) == 0o700, 'diagnosis custody')

    def read(name, digest, bound):
        path = root / name
        info = path.lstat()
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.getuid()
                and info.st_size <= bound, 'diagnosis object custody')
        with path.open('rb') as stream:
            data = stream.read(bound + 1)
        same(hashlib.sha256(data).hexdigest(), digest, 'diagnosis digest')
        return data

    snapshot = json.loads(read('diagnosis.json', row['sha256'], 64 << 10))
    objects = snapshot['objects']
    same({k: v['size'] for k, v in objects.items()}, inventory, 'diagnosis inventory differs from proxy')
    same([snapshot['source'], snapshot['slot']['slot_name'], snapshot['status']['confirmed'],
          snapshot['status']['active'], len(objects)], [seed['source'], 'wfslot', seed['cut'], False,
                                                        row['count']], 'wrong diagnosis')
    require(row['cut'] == seed['cut'] and 0 < len(objects) < 18 and
            sum(v['size'] for v in objects.values()) < 3.25 * (1 << 20), 'diagnosis inventory')
    for i, key in enumerate(sorted(objects)):
        entry = objects[key]
        same(entry['index'], i, 'diagnosis order')
        same(len(read(str(i), entry['sha256'], entry['size'])), entry['size'], 'diagnosis size')


def feedback(row, slot, cut):
    same([row['slot'], row['cut'], row['active'], row['confirmed'], *row['positions']],
         [slot, cut, True] + [cut] * 4, 'wrong feedback')


def check_legacy(case, rows):
    def all_rows(name):
        return [r for r in rows if r['event'] == name]

    fixed = case == 'fixed'
    timeline = ('init oracle feedback observed resume rejected drain inspect-stale inspection schema_refusal'
                if fixed else
                'init oracle feedback observed oracle feedback observed resume oracle feedback observed '
                'drain inspect-stale inspection resume oracle feedback observed inspect-stale inspection '
                'resume oracle feedback observed inspect-stale inspection dropped resume rejected loss '
                'inspect-stale inspection request resnapshot gate resnapshot rejected oracle oracle seeded '
                'feedback ready feedback observed caught_up manual_stop inspect-stale inspection').split()
    modes = {'init', 'resume', 'drain', 'inspect-stale', 'resnapshot'}
    require(all(r['mode'] in modes for r in all_rows('start')), 'unknown legacy worker')
    # Only a worker start denotes exclusive drain. Routine transport samples share the name.
    same([r['mode'] if r['event'] == 'start' else r['event'] for r in rows
          if r['event'] == 'start' or (r['event'] != 'drain' and r['event'] in timeline)], timeline, 'legacy schedule')
    same([r['fault'] for r in all_rows('start')],
         ['manual', None, None, None] if fixed else [None] * 10 + ['snapshot', None, None], 'legacy selectors')
    states = [r['expected'] for r in all_rows('oracle')]
    cuts = [s['cut'] for s in states]
    same(cuts, sorted(set(cuts)), 'legacy order')
    same([s['lineage']['mapping'] for s in states], [1] if fixed else [1, 1] + [2] * 5, 'legacy mapping')
    def paired(name, expected):
        samples = all_rows(name)
        same(len(samples), len(expected), name)
        return zip(samples, expected)

    for r, state in paired('feedback', states):
        feedback(r, state['source'].split(':')[-2], state['cut'])
    for r, state in paired('observed', states if fixed else states[:5] + states[6:]):
        same(r['cut'], state['cut'], 'legacy observation')
        same(r['results'], {k: state[k] for k in ('sales', 'orders', 'r2', 'r3', 'r4', 'r5')}, 'legacy reads')
    for row, index in paired('inspection', [0] if fixed else [2, 3, 4, 4, 6]):
        actual = dict(row['actual'])
        require(actual.pop('epoch') > 0 and isinstance(actual.pop('access'), dict), 'legacy inspection')
        same(actual, states[index], 'legacy cold state')
    if fixed:
        row, = all_rows('schema_refusal')
        same([row['stage'], row['committed'], all_rows('rejected')[0]['reason']],
             ['live-and-resume', cuts[0], 'online source mapping'], 'fixed refusal')
        require(row['rejected'] > cuts[0] and row['status']['status'] == 'pending', 'fixed publication')
    else:
        same([s['lineage']['receipt'][2][0]['note'] for s in states[2:5]],
             [[None, 'first'], ['first', None], [None, '']], 'nullable values')
        same([r['reason'] for r in all_rows('rejected')],
             [f'replication slot missing (last committed cut {cuts[4]})', 'owner busy'], 'replacement guards')
        same([all_rows('dropped')[0]['cut'], all_rows('loss')[0]['cut'], all_rows('ready')[0]['cut'],
              all_rows('caught_up')[0]['cut']], [cuts[4], cuts[4], cuts[5], cuts[6]], 'replacement cuts')
        same(states[5]['lineage']['gap']['request'], all_rows('request')[0]['payload'], 'replacement binding')
    return dict(cuts=cuts)


def schedule(case):
    # Indexes name SQL cuts in increasing WAL order. Every warm selection must have
    # a distinct cut barrier and a matching server feedback observation, in that order.
    def warm(*indexes):
        return [step for i in indexes for step in (f'gate{i}', f'feedback{i}', f'warm{i}')]

    if case == 'ready':
        return ['init', 'sql0', 'sent0', 'ready0', *warm(0), 'sql1', *warm(1), 'sql2', *warm(2),
                'skipped_x', 'sql3', *warm(3), 'feedback3']
    if case in HANDOFF:
        order = ['init', 'scan', 'sql0', 'sql1', 'inactive', 'stream', 'sql2', 'skipped_x', 'active']
        if case.startswith('seed-'):
            order += ['active', 'kill', 'seed_fault', 'inactive']
            if case == 'seed-dropped':
                return order + ['unselected']
            order += ['inspect-stale', 'cold0', 'drain', 'resume']
        order += ['sent0', 'ready0', *warm(0)]
        if case == 'crash-x':
            order += ['after', 'feedback0', 'kill', 'inspect-stale', 'cold1', 'drain', 'resume', 'sent1', 'ready1']
        return order + warm(1, 2) + ['sql3', *warm(3), 'feedback3']
    mode, variant = case.split('-')
    startup = mode == 'startup'
    order = ['init', 'scan', 'sql0'] if startup else ['init', 'sql0', 'ready0', 'feedback0']
    order += ['sql1'] + (['sql2', 'sql3'] if variant == 'clean' else []) + ['retained']
    order += ['inactive'] if startup else ['resume']
    last = {'clean': 3, 'identity': 1, 'column': 0}[variant]
    if last:
        if startup:
            order += ['stream', 'active']
        order += ['sent0', 'ready0', *warm(*range(last + 1))]
    else:
        order += ['before_feedback']
    if variant != 'clean':
        order += ['refusal']
    order += ['mapping_stop']
    if startup and not last:
        return order + ['inactive', 'unselected']
    return order + ([] if startup else ['drain']) + ['inspect-stale', f'cold{last}']


def check_source(case, rows):
    states = [r['expected'] for r in rows if r['event'] == 'oracle']
    cuts = [s['cut'] for s in states]
    require(bool(cuts) and min(cuts) > 0 and cuts == sorted(set(cuts)), 'unordered oracle')
    slots = [r for r in rows if r['event'] == 'slot_initial']
    same([(r['slot'], r['confirmed']) for r in slots], [('wfslot', cuts[0])], 'slot consistent point')
    source = states[0]['source']
    require(source.endswith(f':wfslot:{cuts[0]}'), 'source binding')
    for i, state in enumerate(states):
        lineage = state['lineage']
        same([state['source'], state['sequence'], lineage['source'], lineage['mapping'],
              lineage['sequence'], lineage['cut'], lineage['floor'], lineage['receipt'][0]],
             [source, i + 1, source, 1, i + 1, cuts[i], cuts[i], cuts[i]], 'receipt or source identity')
        if not i:
            same([len(lineage['images']), lineage['receipt']], [32, [cuts[0], 0, []]], 'seed')
        else:
            require(lineage['receipt'][1] > 0 and len(lineage['receipt'][2]) == 1, 'empty change')
        for name in ('sales', 'orders', 'r2', 'r3', 'r4', 'r5'):
            same([state[name]['cut'], state[name]['source']], [cuts[i], source], 'group cut')
    if case in HANDOFF:
        sales = [[['North', 2, '3000'], ['South', 1, '700']], [['South', 3, '3700']],
                 [['South', 3, '4200']], [['South', 2, '3200']]]
        same([s['sales']['rows'] for s in states], sales[:len(states)], 'wrong handoff sales')
    order = []
    gates = {'handoff-after-final-scan': 'scan', 'handoff-after-stream-start': 'stream', 'after': 'after'}
    gates.update({f'ms148-source-cut {cut}': f'gate{i}' for i, cut in enumerate(cuts)})
    gates.update({f'ms148-source-sent {cut}': f'sent{i}' for i, cut in enumerate(cuts)})
    workers = []
    for row in rows:
        event = row['event']
        if event == 'start':
            mode = row['mode']
            require(mode in ('init', 'resume', 'inspect-stale', 'drain'), 'unknown worker')
            selector = None
            if mode == 'resume' or mode == 'init' and case == 'ready':
                selector = 'ms148-source-step'
            elif mode == 'init' and not case.startswith('reconnect'):
                selector = 'ms148-source-crash' if case == 'crash-x' else 'ms148-source-handoff'
            workers.append(mode)
            same([row['worker'], row['fault']], [len(workers), selector], 'wrong worker or selector')
            order.append(mode)
        elif event == 'ms140_exit':
            same([row['worker'], row['mode']], [len(workers), workers[-1]], 'wrong exit')
            require(row['code'] in (-9, 1), 'wrong exit code')
            order.append('kill' if row['code'] == -9 else 'refusal')
        elif event == 'oracle':
            order.append(f"sql{cuts.index(row['expected']['cut'])}")
        elif event == 'gate':
            order.append(gates[row['site']])
        elif event == 'feedback':
            cut = row['cut']
            feedback(row, 'wfslot', cut)
            order.append(f'feedback{cuts.index(cut)}')
        elif event == 'ms148_unconfirmed':
            same([row['confirmed'], row['positions']], [cuts[0], [None] * 3], 'premature feedback')
            order.append('active' if row['active'] else 'inactive')
        elif event == 'ms148_ready':
            order.append(f"ready{cuts.index(row['cut'])}")
        elif event == 'ms148_selected':
            actual = dict(row['actual'])
            require(actual.pop('epoch') > 0 and isinstance(actual.pop('access'), dict), 'inspection')
            i = cuts.index(actual['cut'])
            same(actual, states[i], 'selected state differs from SQL')
            order.append(('cold' if row['cold'] else 'warm') + str(i))
        elif event.startswith('ms148_') and event not in ('ms148_source_start', 'ms148_source_complete'):
            order.append(event.removeprefix('ms148_'))
            if event == 'ms148_retained':
                retained(row, case.split('-')[1], states)
            elif event == 'ms148_skipped_x':
                same(row['actual'], states[2]['sales']['rows'], 'skipped-X comparator')
                same(row['wrong'], [['North', 2, '3500'], ['South', 1, '700']], 'wrong skipped-X bag')
            elif event == 'ms148_mapping_stop':
                guard = {'clean': None, 'identity': 'relation identity',
                         'column': 'publication coverage: publication schema mismatch'}[case.split('-')[1]]
                same([row['guard'], row['cut']], [guard, cuts[0] if case.endswith('column') else cuts[-1]],
                     'wrong mapping boundary')
            elif event == 'ms148_seed_fault':
                lost = case == 'seed-lost'
                m = row['mutation']
                key, = m['keys']
                require('/wal/' in key and m['request_bytes'] > 0, 'missing seed WAL')
                same([row['selected'], m['method'], m['outcome'], m['status'], m['before'][key], m['after'][key]],
                     [True, 'PUT', 'ambiguous', 200, None, m['request_bytes']] if lost else
                     [False, 'PUT', 'not_sent', None, None, None], 'seed fault outcome')
                mutations = [m for r in rows if r['event'] == 'ms140_store_close' for m in r['mutations']]
                same(mutations.count(m), 1, 'seed mutation missing from proxy evidence')
            elif event == 'ms148_unselected':
                prior = [r for r in rows if r['event'] == 'ms140_store_close' and r['ns'] < row['ns']]
                verify_diagnosis(row, states[0], prior[-1]['inventory'])
            elif event == 'ms148_before_feedback':
                same(row['guard'], 'publication coverage: publication schema mismatch', 'premature feedback')
            else:
                raise AssertionError('unknown source event')
    same(order, schedule(case), 'wrong barrier, worker or feedback order')
    return dict(cuts=cuts, sequence=order)


def reduce_case(path, case, revision, tree, binary_sha256, expected_daemon):
    with path.open('rb') as stream:
        data = stream.read((32 << 20) + 1)
    require(len(data) <= 32 << 20 and data.endswith(b'\n'), 'overlong or truncated trace')
    if case == 'reference':
        rows, digest = ms147['ms145_report'].load(path)
        same(digest, hashlib.sha256(data).hexdigest(), 'changed reference trace')
    else:
        rows = [json.loads(line) for line in data.splitlines()
                if not line.startswith((b'scenario ', b'inventory ', b'exit '))]
    events = [r['event'] for r in rows]
    times = [r['ns'] for r in rows if r['event'] != 'worker_exit_sample']
    require(all(type(t) is int and t > 0 for t in times) and times == sorted(times)
            and times[-1] - times[0] < 480_000_000_000, 'time ordering or deadline')
    boundaries = ['ms148_source_start', 'fixture_start', 'fixture_pin', 'cleanup_verified', 'ms148_source_complete']
    same([e for e in events if e in boundaries], boundaries, 'missing or duplicate boundary')
    same([events[0], events[-1], rows[0]['case'], rows[-1]['case']],
         [boundaries[0], boundaries[-1], case, case], 'case identity')
    start, pin, cleanup = [rows[events.index(e)] for e in boundaries[1:4]]
    profile = {'fixed': 'lifecycle', 'nullable': 'note'}.get(case, 'ms140')
    same([start['fixture_id'], start['case'], start['count'], pin['case'], start['revision'], start['binary_sha256']],
         [cleanup['fixture_id'], profile, 5, profile, revision, binary_sha256], 'fixture identity')
    provenance = ms147['_extract_provenance'](rows, require)
    same(provenance, dict(source_revision=revision, source_tree_sha256=tree, binary_sha256=binary_sha256,
                          silo_image=proof.SILO_IMAGE, docker_daemon_id=expected_daemon.split()[0],
                          postgresql_version='180007', postgresql_settings_sha256=PG_SETTINGS), 'pins')
    ms147['_check_fixture_hygiene'](rows, require, require_store_close=profile == 'ms140')
    if case == 'reference':
        result = ms147['_reduce_case']('control32-0', 'control32', 0, rows)
        require(result['observed'], 'reference failed frozen reducer')
    elif case in ('fixed', 'nullable'):
        result = check_legacy(case, rows)
    else:
        result = check_source(case, rows)
    return dict(case=case, provenance=provenance, sha256=hashlib.sha256(data).hexdigest(),
                elapsed_ns=times[-1]-times[0], result=result)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('path', type=Path)
    parser.add_argument('case', choices=CASES)
    for name in ('revision', 'tree', 'binary_sha256'):
        parser.add_argument(name)
    parser.add_argument('--expected-daemon', default=DEFAULT_DAEMON)
    print(json.dumps(reduce_case(**vars(parser.parse_args())), sort_keys=True))
