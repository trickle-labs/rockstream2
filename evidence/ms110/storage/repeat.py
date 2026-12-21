"""Offline replay of private two-cohort records. Exit 2 means physical growth."""
import base64
import hashlib
import json
import sys
from itertools import groupby
from pathlib import Path


def check(ok, msg):
    if not ok:
        raise ValueError(msg)


def ulid_ms(value):
    alphabet = '0123456789ABCDEFGHJKMNPQRSTVWXYZ'
    check(len(value) == 26 and value[0] <= '7', 'ULID')
    result = 0
    for c in value:
        result = result * 32 + alphabet.index(c)
    return result >> 80


def refs(m):
    check(not m['segments'] and not m['external_dbs'], 'unsupported reference')
    return {v['sst']['id'] for v in m['l0']} | {
        v['sst']['id'] for run in m['compacted'] for v in run['sst_views']}


def active(manifest, manifests):
    checkpoints = {cp['manifest_id'] for cp in manifest['checkpoints']}
    selected = refs(manifest)
    for cp in checkpoints:
        selected.update(refs(manifests[cp]))
    return selected, checkpoints | {manifest['id']}


def ssts(keys):
    return {Path(k).stem for k in keys if '/compacted/' in k}


def vector(entries):
    return [len(entries), sum(v[0] for v in entries.values())]


def audit(raw):
    rows = [json.loads(line) for line in raw.splitlines()]
    events = [x for x in rows if isinstance(x, dict)]

    def kind(k):
        return [x for x in events if x['kind'] == k]

    def unique(k, field='request'):
        items = kind(k)
        by_id = {x[field]: x for x in items}
        check(len(by_id) == len(items), f'duplicate {k}')
        return by_id

    check(len(kind('finished')) == len(kind('complete')) == 1 and not kind('failed')
          and not kind('stopped_early'), 'incomplete record')
    q, a, meta = unique('request'), unique('response'), unique('metadata')
    total = kind('complete')[0]
    check(0 < total['attempts'] <= 2048 and q.keys() == a.keys() == set(range(1, total['attempts']+1)), 'requests')
    check(len(kind('control_result')) == total['direct']
          and all(x['status'] == 200 for x in kind('control_result')), 'control')
    puts = [z for z in q.values() if z['method'] == 'PUT']
    check(len(puts) == total['puts'] <= 224 and sum(z['bytes'] for z in puts) == total['put_bytes'] <= 8 << 20
          and sum('/wal/' in z['key'] for z in puts) == total['wal_puts'] <= 32, 'PUT charge')
    counts = [sum(z['key'].endswith('.compactions') and (z['step'] <= 4) == early for z in puts)
              for early in (True, False)]
    check(max(counts) < 32, 'compaction charge')
    captures = {z['request'] for z in puts if z['key'].endswith(('.manifest', '.compactions'))
                and a[z['request']]['status'] == 200}
    check(meta.keys() == captures, 'metadata capture')
    for i, x in meta.items():
        body = base64.b64decode(x['b64'], validate=True)
        check(hashlib.sha256(body).hexdigest() == q[i]['digest'] and len(body) == q[i]['bytes'], 'metadata digest')

    def versions(name):
        values = [x for x in rows if isinstance(x, list) and x[0] == name]
        check([x[1] for x in values] == list(range(1, 1+len(values)))
              and all(x[1] == x[2]['id'] for x in values), f'{name} revisions')
        check(sorted(int(Path(q[i]['key']).stem) for i in captures if q[i]['key'].endswith('.'+name))
              == [x[1] for x in values], f'{name} decoder coverage')
        return {x[1]: x[2] for x in values}

    m, c = versions('manifest'), versions('compactions')
    objects, deleted, denied = {}, {}, {}
    selected, pinned = set(), set()
    manifest_id = 0
    reports = unique('multi_delete', 'digest')
    for x in events:
        if x['kind'] == 'response':
            i = x['request']
            z = q[i]
            k, step = z['key'], z['step']
            check(z['ns'] <= x['ns'] and step == x['step'], 'request ordering')
            if z['method'] == 'PUT':
                if x['status'] == 412:
                    check(k.endswith(('.manifest', '.compactions', '.boundary')), 'unexpected conflict')
                    continue
                check(x['status'] == 200 and (k.endswith('.boundary') or (k not in objects and k not in deleted)),
                      f'PUT {i}')
                objects[k] = z['bytes']
                if k.endswith('.manifest'):
                    manifest_id += 1
                    check(int(Path(k).stem) == manifest_id, 'unordered manifest writes')
                    selected, pinned = active(m[manifest_id], m)
                    check(selected <= ssts(objects) and pinned <= {
                        int(Path(name).stem) for name in objects if name.endswith('.manifest')
                    }, f'missing protected input at manifest {manifest_id}')
            elif z['method'] in ('POST', 'DELETE'):
                targets = set(z['targets'])
                check(targets and targets <= objects.keys() and not any(k.endswith('.boundary') for k in targets),
                      f'delete {i}')
                check(selected.isdisjoint(ssts(targets)) and pinned.isdisjoint(
                    int(Path(k).stem) for k in targets if k.endswith('.manifest')), f'protected delete {i}')
                if step == 6:
                    check(x['status'] == 403 and x['injected'] == 'deletes', 'delete fault')
                    for target in targets:
                        denied.setdefault(target, []).append(i)
                    continue
                check(x['status'] in (200, 204), f'delete response {i}')
                if z['method'] == 'POST':
                    outcomes = reports.pop(z['digest'])['outcomes']
                    check(outcomes == dict.fromkeys(targets, 'Deleted'), f'per-key outcome {i}')
                for target in targets:
                    deleted[target] = (step, i)
                    del objects[target]
            else:
                check(z['method'] in ('GET', 'HEAD') and x['status'] in (200, 206, 304, 404), 'read status')
        elif x['kind'] == 'inventory':
            check({k:v[0] for k,v in x['entries'].items()} == objects, 'replayed inventory')
    check(not reports, 'unmatched delete report')
    inv = kind('inventory')
    exits, drains = unique('exit','step'), unique('drain','step')
    n = len(drains)
    check(len(inv) == 2*n == total['direct']-1 and not inv[0]['entries'], 'inventory count')
    expected = dict(source='fixture:1',cut=2,sequence=2,
                    sales=dict(cut=2,definition=1,status='active',rows=[['North',1,'11000']]),
                    orders=dict(cut=1,definition=1,status='quarantined',error_code='22003',
                                failed=2,rows=[[1,4000,4000],[2,-200,-200]]))
    check(exits.keys() == unique('cut','step').keys() == set(range(1,n+1))
          and all(x['status'] == 0 for x in exits.values())
          and all(x['result'] == expected for x in kind('cut')), 'cut')
    snapshots = {}
    for step in range(1, n+1):
        s = drains[step]['stats']
        current = inv[2*step-1]['entries']
        if step < n:
            check(current == inv[2*step]['entries'], f'quiet interval {step}')
        check(not s['operations_inflight'] and not s['wire_handler_iterations'] and not s['transport_failures']
              and s['requests'] == sum(z['step'] <= step for z in q.values())
              and vector(current) == [s['live_count'],s['live_bytes']], f'drain {step}')
        for method,v in s['operations'].items():
            wire = s['wire_operations'][method]
            check(wire['requests'] == v['requests'] and not wire['incomplete'] and not v['lost'], 'wire')
        head = max(int(Path(k).stem) for k in current if k.endswith('.manifest'))
        jobs = max(int(Path(k).stem) for k in current if k.endswith('.compactions'))
        check(m[head]['writer_epoch'] == step and c[jobs]['compactor_epoch'] == step, 'epoch')
        wal = [z for z in puts if z['step']==step and '/wal/' in z['key']]
        check([int(Path(z['key']).stem) for z in wal] == list(range(1 if step==1 else 2*step, 2*step+2))
              and wal[0]['bytes']==0 and all(0 < z['bytes'] <= 1<<20 for z in wal[1:])
              and m[head]['replay_after_wal_id']==2*step+1, 'WAL sequence or charge')
        check({k:v for k,v in m[head].items() if k != 'id'} == {k:v for k,v in m[head-1].items() if k != 'id'},
              f'close supersession {step}')
        protected, _ = active(m[head], m)
        check(protected == ssts(current), f'SST residual or missing dependency {step}')
        snapshots[step] = (current, head, jobs)
    return dict(records_sha256=hashlib.sha256(raw).hexdigest(), attempts=len(q), compaction_puts=counts,
                drains=[vector(e) for e,_,_ in snapshots.values()], resources=kind('resources')[0]), (
        snapshots, m, c, q, a, exits, deleted, denied)


def cycle(data, phase):
    snapshots, m, c, q, a, exits, deleted, _ = data
    before, adopted, _ = snapshots[phase-1]
    after, head, jobs = snapshots[phase]
    chosen = m[adopted]
    cp, = chosen['checkpoints']
    cohort = {v['sst']['id'] for v in m[cp['manifest_id']]['l0']}
    check(len(cohort) == 4 and not cohort.intersection(refs(chosen))
          and cohort <= ssts(before) and not m[head]['checkpoints'], f'adoption {phase}')
    check(chosen['last_compacted_l0_sst_view_id'] in cohort and not chosen['l0']
          and len(m[head]['l0']) == 1 and refs(m[head]) == ssts(after), f'watermark {phase}')
    retained = c[jobs]['recent_compactions']
    job, = [job for job in retained.values()
            if {src.get('SstView') for src in job['spec']['Tiered']['sources']} == cohort]
    states = [rev['recent_compactions'][job['id']]['status'] for rev in c.values()
              if job['id'] in rev['recent_compactions']]
    check([s for s,_ in groupby(states)] == ['Submitted','Scheduled','Running','Compacted','Completed']
          and job['status'] == 'Completed' and {s['id'] for s in job['output_ssts']} == refs(chosen) - refs(m[cp['manifest_id']]),
          f'compaction progress {phase}')
    phases = {name:t for t,name in exits[phase]['phases']}
    check(phases['collect'] - phases['settled'] >= 1200, 'pre-GC delay')
    scans = [z for z in q.values() if z['step'] == phase and z['method']=='GET' and not z['key']
             and any(p.endswith('/compacted/') for p in z['prefix']) and z['wall_ns']//10**6 >= phases['collect']]
    scan, = scans
    listed = ssts(a[scan['request']]['entries'])
    check(listed == cohort | refs(m[head]), 'SST GC input')
    for suffix, number in [('manifest',head-1), ('compactions',jobs)]:
        key = f'/{number:020}.{suffix}'
        reads = [z for z in q.values() if z['step'] == phase and z['key'].endswith(key)
                 and z['method'] == 'GET' and a[z['request']]['status'] == 200
                 and phases['collect'] <= z['wall_ns']//10**6 and a[z['request']]['ns'] <= scan['ns']]
        check(reads, 'GC read witness '+suffix)
        put, = [z for z in q.values() if z['method']=='PUT' and z['key'].endswith(key)
                and a[z['request']]['status']==200]
        check(put['digest'] == a[reads[-1]['request']]['digest'], 'GC read mismatch')
        check(not any(z['step'] == phase and z['method']=='PUT' and z['key'].endswith('.'+suffix)
                      and reads[-1]['ns'] < z['ns'] <= scan['ns'] for z in q.values()), 'unstable GC view')
    barriers = dict(min_age_ms=phases['collect']-1000, oldest_job_ms=min(map(ulid_ms, retained)),
                    newest_l0_ms=max(ulid_ms(v['sst']['id']) for v in m[head]['l0']))
    eligible = {s for s in listed - refs(m[head]) if ulid_ms(s) < min(barriers.values())}
    removed = {Path(k).stem:i for k,(step,i) in deleted.items() if step == phase and '/compacted/' in k}
    check(removed.keys() == eligible == cohort and all(q[i]['ns'] >= a[scan['request']]['ns'] for i in removed.values()),
          'SST eligibility or deletion')
    selected = {k:v for k,v in after.items() if '/compacted/' in k}
    residual = {k:v for k,v in after.items() if k.endswith(f'/{head-1:020}.manifest')}
    check(len(residual)==1 and len(after)==len(selected)+6 and sum(k.endswith('.boundary') for k in after)==2
          and sum(k.endswith('.compactions') for k in after)==1 and sum('/wal/' in k for k in after)==1
          and any(k.endswith(f"/{m[head]['replay_after_wal_id']:020}.sst") and v[0] for k,v in after.items()), 'post-close inventory')
    return dict(phase=phase, checkpoint=cp['manifest_id'], adoption=adopted, latest=head, jobs=jobs,
                barriers=barriers, deleted=removed, selected_ssts=vector(selected), close_residual=vector(residual),
                total=vector(after))


def summary(raw):
    result, data = audit(raw)
    snapshots, _, _, q, a, exits, deleted, denied = data
    check(len(snapshots) == 9 and denied, 'nine activations and delete fault required')
    for step,x in exits.items():
        requests = [z for z in q.values() if z['step']==step]
        puts = [z for z in requests if z['method']=='PUT']
        success = [z for z in puts if a[z['request']]['status']==200]
        check(x['budgets']==[[len(requests), len(puts), sum(z['bytes'] for z in puts),
                              len(success), sum(z['bytes'] for z in success)]], f'worker charges {step}')
    check(denied.keys() <= snapshots[6][0].keys() and all(k in deleted and deleted[k][0] > 6 for k in denied),
          'failed delete not recovered')
    result['denied_then_deleted'] = {k: [ids, deleted[k]] for k,ids in denied.items()}
    first, second = cycle(data,5), cycle(data,9)
    result['cycles'] = [first,second]
    result['non_increasing_total'] = all(x <= y for x,y in zip(second['total'],first['total']))
    result['non_increasing_close_residual'] = all(
        x <= y for x,y in zip(second['close_residual'],first['close_residual']))
    return result


if __name__ == '__main__':
    with Path(sys.argv[1]).open('rb') as f:
        raw = f.read((48 << 20)+1)
    check(len(raw) <= 48 << 20, 'trace size')
    result = summary(raw)
    print(json.dumps(result, indent=2))
    sys.exit(0 if result['non_increasing_total'] and result['non_increasing_close_residual'] else 2)
