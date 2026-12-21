"""Offline replay of four-cohort records. Exit 2 preserves any physical growth."""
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
    check(0 < total['attempts'] <= 4096 and q.keys() == a.keys() == set(range(1, total['attempts']+1)), 'requests')
    check(len(kind('control_result')) == total['direct']
          and all(x['status'] == 200 for x in kind('control_result')), 'control')
    puts = [z for z in q.values() if z['method'] == 'PUT']
    check(len(puts) == total['puts'] <= 384 and sum(z['bytes'] for z in puts) == total['put_bytes'] <= 8 << 20
          and sum('/wal/' in z['key'] for z in puts) == total['wal_puts'] <= 35, 'PUT charge')
    counts = [sum(z['key'].endswith('.compactions') and lo <= z['step'] <= hi for z in puts)
              for lo,hi in ((1,4), (5,8), (9,12), (13,17))]
    check(max(counts) < 32, 'compaction charge')
    captures = {z['request'] for z in puts if z['key'].endswith(('.manifest', '.compactions'))
                and a[z['request']]['status'] == 200}
    check(meta.keys() == captures, 'metadata capture')
    for i, x in meta.items():
        body = base64.b64decode(x['b64'], validate=True)
        check(hashlib.sha256(body).hexdigest() == q[i]['digest'] and len(body) == q[i]['bytes'], 'metadata digest')

    def versions(name):
        values = [x for x in rows if isinstance(x, list) and x[0] == name]
        check(1 <= len(values) <= 224 and [x[1] for x in values] == list(range(1, 1+len(values)))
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
    quiet = unique('quiet','step')
    timings = []
    check(quiet.keys() == set(range(2,n+1)), 'quiet events')
    for step in range(1, n+1):
        s = drains[step]['stats']
        current = inv[2*step-1]['entries']
        if step < n:
            seconds = 3.5 if step%4 == 0 else 1.2
            check(current == inv[2*step]['entries'] and quiet[step+1]['seconds']==seconds and
                  inv[2*step]['ns']-quiet[step+1]['ns'] >= seconds*10**9, f'quiet interval {step}')
        marks = {k:t for t,k in exits[step]['phases']}
        check(list(marks) == 'open restore commit flush settled collect close closed'.split()
              and sorted(marks.values()) == list(marks.values()) and exits[step]['seconds'] <= 20, 'timing')
        timings.append(dict(step=step, worker_seconds=exits[step]['seconds'],
                            settle_ms=marks['collect']-marks['settled'], gc_ms=marks['close']-marks['collect'],
                            quiet_seconds=(0 if step==1 else (inv[2*step-2]['ns']-quiet[step]['ns'])/10**9)))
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
        check(protected <= ssts(current) and (step in (12,16) or protected == ssts(current)),
              f'SST residual or missing dependency {step}')
        snapshots[step] = (current, head, jobs)
    resources, = kind('resources')
    check(not any(map(int,resources['events'].values())) and resources['peak']<=384<<20
          and resources['pids']=='max 0' and s['peak_inflight']<=32, 'process peak or limit event')
    return dict(timings=timings, peak=[s['peak_count'],s['peak_bytes'],s['peak_inflight']],
                wal_puts=total['wal_puts'], puts=total['puts'], put_bytes=total['put_bytes'],
                wire=s['wire_operations'], records_sha256=hashlib.sha256(raw).hexdigest(), attempts=len(q), compaction_puts=counts,
                drains=[vector(e) for e,_,_ in snapshots.values()], resources=resources), (
        snapshots, m, c, q, a, exits, deleted, denied)


def adoptions(data, phase):
    snapshots, m, c, _, _, _, _, _ = data
    step = phase-1
    prior = snapshots[step-1][2]
    old = set(c[prior]['recent_compactions'])
    jobs = {}
    for number in range(prior+1, snapshots[step][2]+1):
        for uid, job in c[number]['recent_compactions'].items():
            if uid not in old:
                jobs.setdefault(uid, []).append((number,job))
    check(len(jobs)==(2 if phase>=13 else 1), 'missing/extra compaction')
    changes = []
    for index, (uid, records) in enumerate(jobs.items()):
        states = [j['status'] for _,j in records]
        job = records[-1][1]
        check([s for s,_ in groupby(states)] == ['Submitted','Scheduled','Running','Compacted','Completed']
              and all(j['id']==uid and j['spec']==job['spec'] for _,j in records), 'job history')
        spec = job['spec']['Tiered']
        output, = job['output_ssts']
        new = output['id']
        adopted, = [i for i in m if m[i]['writer_epoch']==step and new in refs(m[i]) and new not in refs(m[i-1])]
        prior, current = m[adopted-1], m[adopted]
        check(any(cp['manifest_id']==adopted-1 for cp in current['checkpoints']), 'unprotected adoption')
        if index==0:
            sources = {v['id'] for v in prior['l0']}
            inputs = {v['sst']['id'] for v in prior['l0']}
            check(len(inputs)==len(spec['sources'])==4 and {x['SstView'] for x in spec['sources']}==sources
                  and current['last_compacted_l0_sst_view_id'] in sources and not current['l0'], 'L0 input')
        else:
            runs = prior['compacted']
            check(len(runs)==3 and len(current['compacted'])==2
                  and [x['SortedRun'] for x in spec['sources']]==[r['id'] for r in runs[:2]]
                  and spec['destination']==runs[1]['id'] and current['compacted'][-1]==runs[-1],
                  'consolidation inputs')
            inputs = {v['sst']['id'] for r in runs[:2] for v in r['sst_views']}
            check(len(inputs)==2 and changes[0]['output'] in inputs, 'consolidation lineage')
        destination, = [r for r in current['compacted'] if r['id']==spec['destination']]
        check([v['sst'] for v in destination['sst_views']]==[output]
              and refs(prior)-refs(current)==inputs and refs(current)-refs(prior)=={new}, 'adoption delta')
        changes.append(dict(job=uid, revisions=[i for i,_ in records], checkpoint=adopted-1,
                            adoption=adopted, inputs=sorted(inputs), output=new, spec=spec))
    return changes


def gc_pass(data, step):
    snapshots, m, c, q, a, exits, deleted, _ = data
    entries, head, jobs = snapshots[step]
    retained = c[jobs]['recent_compactions']
    phases = {name:t for t,name in exits[step]['phases']}
    if step%4==1:
        check(phases['collect'] - phases['settled'] >= 1200, 'pre-GC delay')
    scans = [z for z in q.values() if z['step']==step and z['method']=='GET' and not z['key']
             and any(p.endswith('/compacted/') for p in z['prefix']) and z['wall_ns']//10**6 >= phases['collect']]
    scan, = scans
    listed = ssts(a[scan['request']]['entries'])
    for suffix, number in [('manifest',head-1), ('compactions',jobs)]:
        key = f'/{number:020}.{suffix}'
        reads = [z for z in q.values() if z['step'] == step and z['key'].endswith(key)
                 and z['method'] == 'GET' and a[z['request']]['status'] == 200
                 and phases['collect'] <= z['wall_ns']//10**6 and a[z['request']]['ns'] <= scan['ns']]
        check(reads, 'GC read witness '+suffix)
        put, = [z for z in q.values() if z['method']=='PUT' and z['key'].endswith(key)
                and a[z['request']]['status']==200]
        check(put['digest'] == a[reads[-1]['request']]['digest'], 'GC read mismatch')
        check(not any(z['step'] == step and z['method']=='PUT' and z['key'].endswith('.'+suffix)
                      and reads[-1]['ns'] < z['ns'] <= scan['ns'] for z in q.values()), 'unstable GC view')
    newest = (max(ulid_ms(v['sst']['id']) for v in m[head]['l0']) if m[head]['l0']
              else ulid_ms(m[head]['last_compacted_l0_sst_view_id']))
    barriers = dict(min_age_ms=phases['collect']-1000, oldest_job_ms=min(map(ulid_ms, retained)),
                    newest_l0_ms=newest)
    protected, _ = active(m[head],m)
    eligible = {s for s in listed - protected if ulid_ms(s) < min(barriers.values())}
    removed = {Path(k).stem:i for k,(st,i) in deleted.items() if st == step and '/compacted/' in k}
    check(removed.keys()==eligible and listed == ssts(entries) | eligible
          and all(q[i]['ns'] >= a[scan['request']]['ns'] for i in removed.values()), 'SST eligibility or deletion')
    return dict(step=step, barriers=barriers, selected=sorted(refs(m[head])),
                checkpoint_only=sorted(protected-refs(m[head])), deleted=removed)


def cycle(data, phase):
    snapshots, m, c, q, a, _, deleted, _ = data
    entries, head, jobs = snapshots[phase]
    chosen = m[head]
    changes = adoptions(data, phase)
    check(list(c[jobs]['recent_compactions'])==[changes[-1]['job']] and not chosen['checkpoints']
          and len(chosen['l0'])==1 and len(chosen['compacted'])==(1 if phase==5 else 2)
          and refs(chosen)==ssts(entries), 'retained obligations')
    passes = [gc_pass(data,phase-1), gc_pass(data,phase)]
    retired = {s for change in changes for s in change['inputs']}
    check(retired == {s for gc in passes for s in gc['deleted']}, 'cohort not reclaimed')
    # Reconcile one of each surviving role. The duplicate manifest is created on close.
    sizes = {}
    for key, (size, _, _) in entries.items():
        file = Path(key)
        if '/compacted/' in key:
            role = 'l0'
            for run in chosen['compacted']:
                if file.stem in {v['sst']['id'] for v in run['sst_views']}:
                    role = 'run'+str(run['id'])
        elif key.endswith('.manifest'):
            role = {head:'manifest',head-1:'superseded'}[int(file.stem)]
        elif key.endswith('.compactions'):
            role = 'job'
        elif key.endswith('.boundary'):
            role = file.name
            last = max(z['request'] for z in q.values() if z['step']<=phase and z['method']=='PUT'
                       and z['key']==key and a[z['request']]['status']==200)
            value = a[last]['boundary']
            check(len(str(value))==size and hashlib.sha256(str(value).encode()).hexdigest()==q[last]['digest'],
                  'boundary encoding')
        else:
            role = 'wal'
            check(int(file.stem)==chosen['replay_after_wal_id'] and size>0, 'wrong WAL')
        check(role not in sizes, 'extra object '+role)
        sizes[role] = size
    expected = {'l0','run0','manifest','superseded','job','wal','manifest.boundary','compactions.boundary'}
    if phase>=9:
        expected.add('run1')
    check(sizes.keys()==expected and sizes['manifest']==sizes['superseded'], 'post-close shape')
    for step in (phase-1, phase):
        for key in snapshots[step][0]:
            if key not in entries:
                check(key in deleted and deleted[key][0]==phase, 'unreconciled debt')
    return dict(phase=phase, changes=changes, latest=head, jobs=jobs, gc=passes, sizes=sizes, total=vector(entries),
                selected_ssts=vector({k:v for k,v in entries.items() if '/compacted/' in k}),
                close_residual=[1,sizes['superseded']], tracker_bytes=len(chosen['sequence_tracker']))


def differential(data, first, second):
    snapshots, m, _, q, _, _, deleted, _ = data
    start, end = first['phase'], second['phase']
    before = snapshots[start][0]
    after = snapshots[end][0]
    old, new = first['sizes'], second['sizes']
    growth = {k: new[k]-old.get(k,0) for k in new if new[k]!=old.get(k,0)}
    check(old.keys() <= new.keys() and sum(growth.values())==second['total'][1]-first['total'][1],
          'unreconciled size delta')
    for key in before.keys()-after.keys():
        check(start < deleted[key][0] <= end, 'missing earlier object delete')
    for key in before.keys() & after.keys():
        check(key.endswith('.boundary') or (before[key]==after[key] and '/compacted/' in key),
              'unexpected retained object')
    # The only SST shared across drains is the initial mixed data run.
    seed, = m[first['latest']]['compacted'][-1]['sst_views']
    check(ssts(before) & ssts(after) == {seed['sst']['id']}, 'sorted run carry')
    check(m[first['latest']]['compacted'][-1]==m[second['latest']]['compacted'][-1], 'seed run changed')
    check(first['tracker_bytes']==second['tracker_bytes'], 'sequence tracker changed')
    reasons = {}
    if end==9:
        check(growth == dict(run1=345, manifest=216, superseded=216, job=8)
              and first['changes'][0]['spec']['destination']==0 and second['changes'][0]['spec']['destination']==1,
              'first run comparison')
        reasons.update(run1='new sorted run', manifest='second run descriptor', superseded='same descriptor on close',
                       job='tiered destination 0 to 1')
    elif end==13:
        # The owner is path:epoch. All three owner-only encodings cross the decimal width at epoch 10.
        owner = list(b'owner')
        for step in range(9,14):
            manifest = m[snapshots[step][1]]
            wal, = [z for z in q.values() if z['step']==step and z['method']=='PUT' and '/wal/' in z['key'] and z['bytes']]
            check(wal['bytes']==old['wal']+len(str(step))-1, 'owner WAL growth')
            for v in manifest['l0']:
                info = v['sst']['info']
                check(info['first_entry']==info['last_entry']==owner, 'owner-only L0 required')
        for role in ('wal','l0','run1'):
            check(growth.get(role)==1, 'unexpected owner encoding '+role)
            reasons[role] = 'owner epoch changes from one digit to two'
        for manifest in (m[first['latest']],m[second['latest']]):
            info = manifest['compacted'][0]['sst_views'][0]['sst']['info']
            check(info['first_entry']==info['last_entry']==owner, 'owner-only sorted run required')
        check(growth.get('job',0)<=0, 'unexpected compaction metadata growth')
        reasons['job'] = 'four L0 ULIDs replaced by two sorted run IDs'
    for key in ('manifest.boundary','compactions.boundary'):
        if key in growth:
            reasons[key] = 'verified decimal GC boundary length'
    unexplained = sorted(growth.keys()-reasons.keys())
    return dict(start=start, end=end, delta=[len(after)-len(before),sum(growth.values())], bytes_by_role=growth,
                reasons={k:v for k,v in reasons.items() if k in growth}, unexplained=unexplained,
                old_objects_reclaimed=len(before.keys()-after.keys()))


def summary(raw):
    result, data = audit(raw)
    snapshots, _, _, q, a, exits, deleted, denied = data
    check(len(snapshots)==17 and denied, 'seventeen activations and delete fault required')
    for step,x in exits.items():
        requests = [z for z in q.values() if z['step']==step]
        puts = [z for z in requests if z['method']=='PUT']
        success = [z for z in puts if a[z['request']]['status']==200]
        check(x['budgets']==[[len(requests), len(puts), sum(z['bytes'] for z in puts),
                              len(success), sum(z['bytes'] for z in success)]], f'worker charges {step}')
    check(denied.keys() <= snapshots[6][0].keys() and all(k in deleted and deleted[k][0]==7 for k in denied),
          'failed delete not recovered')
    result['denied_then_deleted'] = {k: [ids, deleted[k]] for k,ids in denied.items()}
    cycles = result['cycles'] = [cycle(data,i) for i in (5,9,13,17)]
    diffs = result['differentials'] = [differential(data,x,y) for x,y in zip(cycles, cycles[1:])]
    result['non_increasing_total'] = all(max(d['delta'])<=0 for d in diffs)
    result['non_increasing_close_residual'] = all(d['bytes_by_role'].get('superseded',0)<=0 for d in diffs)
    result['stable_last_two'] = not diffs[-1]['bytes_by_role'] and not any(d['unexplained'] for d in diffs)
    return result


if __name__ == '__main__':
    with Path(sys.argv[1]).open('rb') as f:
        raw = f.read((48 << 20)+1)
    check(len(raw) <= 48 << 20, 'trace size')
    result = summary(raw)
    print(json.dumps(result, indent=2))
    check(result['stable_last_two'], 'changed final inventory or unexplained growth')
    sys.exit(0 if result['non_increasing_total'] and result['non_increasing_close_residual'] else 2)
