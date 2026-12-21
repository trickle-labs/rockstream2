"""Fail closed on incomplete pressure records. Compare native manifests and observed physical effects."""
import base64
import hashlib
import json
import sys
from pathlib import Path

FROZEN = dict(cut=1, definition=1, status="quarantined", failed=2,
              error_code="22003", rows=[[1, 4000, 4000], [2, -200, -200]])

def wal(entries):
    return {int(Path(k).stem): v for k, v in entries.items() if "/wal/" in k}

def expected(cut):
    def check(value):
        if not value:
            raise ValueError("incomplete evidence")

    check(cut in (69,70))
    after = cut == 70
    result = dict(source="fixture:1", cut=cut, sequence=cut, orders=FROZEN,
                  sales=dict(cut=cut, definition=1, status="active",
                             rows=[["North", 2, "3800"]] if after else [["North", 1, "-4000"]]))
    images = [{"C":[1,"North"]}]
    if after:
        images.append({"C":[9,"North"]})
    order = {"O":[1,1,4000 if after else -4000]}
    images += [order, {"O":[2,9,-200]}]
    changes = [{"old":{"O":[1,1,-4000 if after else 4001]}, "new":order}]
    if after:
        changes.append({"old":None,"new":{"C":[9,"North"]}})
    head = dict(cut=cut, sequence=cut, receipt=[cut,cut-1,changes], orders_cut=1, failed=2)
    return dict(cut=result, images=images, head=head)


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def watermarks(tail, step):
    # Each owner has one zero-byte fence, and all but the second 67-file
    # interrupt also have an owner batch. The maintenance writer has no fence.
    epoch = {67:4,68:5}[tail]
    return {
        'fill':(1,6,5), 'first':(2,6,5), 'fence':(3,6,5), 'owner':(3,6,5),
        'refuse':(3,6,5), 'interrupt':(4,6,5), 'drain':(epoch,tail+6,tail+4),
        'stock':(epoch+1,tail+8,tail+5), 'verify':(epoch+3,tail+13,tail+8),
        'exhaust':(epoch+4,tail+15,tail+9), 'recover':(epoch+5,tail+17,tail+10)
    }[step]


def verify_denial(event, requests, responses):
    start, stamp = event['start'],event['stamp']
    check(start<stamp and event['left']==0 and event['control_left']>0 and
          event['attempted']==len(requests)+1 and event['close_denied'] is True, 'latches')
    check(all(z['wall_ns']<stamp or z['method'] not in ('PUT','POST','DELETE') for z in requests),
          'mutation dispatched after work denial')
    suffix = f"/manifest/{event['revision']:020}.manifest"
    probes = [z for z in requests if start<=z['wall_ns']<stamp and z['method']=='HEAD'
              and z['key'].endswith(suffix)]
    check(0<len(probes)==event['completed']<=event['initial']<=1024 and
          all(responses[z['request']]['status']==200 for z in probes), 'physical HEAD count')


def audit(raw):
    rows = [json.loads(line) for line in raw.splitlines()]
    events = [x for x in rows if type(x) == dict]
    def kind(k, step=None):
        return [x for x in events if x['kind']==k and (step is None or x.get('step')==step)]

    def one(k, step=None):
        matches = kind(k, step)
        check(len(matches)==1, (k,step))
        return matches[0]

    def unique(k):
        values = kind(k)
        result = {x['request']:x for x in values}
        check(len(result)==len(values), 'duplicate '+k)
        return result

    check(one('finished') and not kind('failed') and not kind('stopped_early'), 'incomplete')
    start = one('start')
    tail = start['tail']
    check(tail in (67,68), 'tail')
    steps = ['fill','first'] + (['fence','refuse'] if tail==67 else
                                 ['owner','refuse','interrupt']) + ['drain','stock','next','verify','exhaust','recover']
    check(start['schedule']==steps and [x['step'] for x in kind('worker')]==steps, 'schedule')
    check([x['step'] for x in kind('killed')]==[s for s in steps if s in ('fill','first','fence','owner','interrupt')], 'kills')
    q, a, meta = unique('request'), unique('response'), unique('metadata')
    total = one('complete')
    check(0<total['attempts']<=8192 and q.keys()==a.keys()==set(range(1,total['attempts']+1)), 'requests')
    control, ca = unique('control'), unique('control_result')
    check(0<total['direct']<=224 and control.keys()==ca.keys()==set(range(1,total['direct']+1))
          and all(x['status']==200 for x in ca.values()), 'direct controls')
    puts = {i:z for i,z in q.items() if z['method']=='PUT'}
    check(len(puts)==total['puts']<=224 and sum(z['bytes'] for z in puts.values())==total['put_bytes']<=8<<20, 'PUT')
    check(sum(z['key'].endswith('.compactions') for z in puts.values())==total['compaction_puts']<=48, 'compactions')
    check(meta.keys()=={i for i,z in puts.items() if z['key'].endswith(('.manifest','.compactions'))
                        and a[i]['status']==200}, 'capture')
    for i,x in meta.items():
        body = base64.b64decode(x['b64'], validate=True)
        check(hashlib.sha256(body).hexdigest()==q[i]['digest'] and len(body)==q[i]['bytes'], 'metadata digest')
    for name in ('compactions','manifest'):
        items = [x for x in rows if type(x)==list and x[0]==name]
        check([x[1] for x in items]==list(range(1,len(items)+1)) and all(x[1]==x[2]['id'] for x in items), name)
        check(sorted(int(Path(q[i]['key']).stem) for i in meta if q[i]['key'].endswith('.'+name))
              ==[x[1] for x in items], 'decoder')
    manifests = {x[1]:x[2] for x in items}
    view = one('adoption','fill')['view']
    check(any(m['last_compacted_l0_sst_view_id']==view and not m['l0'] and
              len(m['compacted'])==1 and m['last_l0_seq']==4 and
              m['replay_after_wal_id']==5 for m in manifests.values()), 'first L0 adoption')
    copies = [z for z in control.values() if z['source']]
    padding = {z['path'][1:] for z in copies}
    armed = one('armed')
    check(0<len(padding)==len(copies)==armed['copies']<=190 and {z['source'] for z in copies}=={armed['source']}, 'padding')
    protected = {v['sst']['id'] for m in manifests.values() for v in m['l0']}
    protected.update(v['sst']['id'] for m in manifests.values() for run in m['compacted'] for v in run['sst_views'])
    check(not protected.intersection(Path(k).stem for k in padding), 'reachable padding')
    denied = {k for i,z in q.items() if a[i].get('injected')=='deletes' and a[i]['status']==403 for k in z['targets']}
    check(denied==set(one('retained')['keys']) and padding.intersection(denied), 'denial')
    lists = [a[i]['entries'] for i,z in q.items() if z['step']=='fill' and z['method']=='GET' and not z['key']
             and not z['prefix'] and z['ns']>armed['ns']]
    check(lists and len(lists[0])==256 and padding<=lists[0].keys(), 'observed pressure')
    check(set(one('exit','fill')['known_errors'])=={'storage pressure','replay reserve'}, 'admissions')
    summary = []
    previous = {}
    for step in steps:
        exit = one('exit',step)
        interrupted = step in ('fill','first','owner','fence','interrupt')
        check(exit['seconds']<=20 and exit['status']==(-9 if interrupted else 1 if step in ('refuse','exhaust') else 0), 'status')
        requests = [i for i,z in q.items() if z['step']==step]
        check(all(a[i]['step']==step and a[i]['ns']>=q[i]['ns'] for i in requests),'request ordering')
        writes = [i for i in requests if i in puts]
        ok = [i for i in writes if a[i]['status']==200]
        delta = [len(requests),len(writes),sum(q[i]['bytes'] for i in writes),len(ok),sum(q[i]['bytes'] for i in ok)]
        check(one('drain',step)['charges']==delta, 'wire totals')
        if step in ('drain','stock','next','verify','recover'):
            check(exit['budgets']==[delta], 'charge mismatch')
        if step in ('fill','stock','next','verify','exhaust','recover'):
            value = one('state',step)['value'].copy()
            value.pop('replay_after')
            check(value==expected(70 if step in ('next','verify','exhaust','recover') else 69), 'state')
        if step=='exhaust':
            terminal = one('terminal',step)
            check(exit['budgets']==[[delta[0]+1,*delta[1:]]] and
                  'storage reserve exhausted' in exit['known_errors'] and
                  exit['stdout_sha256']==hashlib.sha256(b'').hexdigest(), 'terminal denial accounting')
            verify_denial(terminal, [q[i] for i in requests], a)
            check(not kind('result',step) and one('drain',step)['ns']<one('worker','recover')['ns']
                  and kind('inventory','recover')[0]['entries']==kind('inventory',step)[-1]['entries'],
                  'exhaust exclusion')
        if step=='recover':
            check(one('result',step)['value']==expected(70)['cut'], 'stock recovery')
        if step=='drain':
            check(one('result',step)['value']=={'drained':True}, 'drain response')
        entries = kind('inventory',step)[-1]['entries']
        check(len(entries)<=512 and sum(v[0] for v in entries.values())<=16<<20, 'live cap')
        m = manifests[max(int(Path(k).stem) for k in entries if k.endswith('.manifest'))]
        mark = (m['writer_epoch'],m['replay_after_wal_id'],m['last_l0_seq'])
        if step=='fill':
            live = {v['sst']['id'] for v in m['l0']}
            live.update(v['sst']['id'] for run in m['compacted'] for v in run['sst_views'])
            check(len(live)==2 and Path(armed['source']).stem in live and
                  {Path(k).stem for k in entries if '/compacted/' in k and k not in padding}==live,
                  'fixture copy source')
        if step=='next':
            check(mark in [({67:6,68:7}[tail],tail+10,tail+6),({67:6,68:7}[tail],tail+11,tail+7)],('next',mark))
        else:
            check(mark==watermarks(tail,step), (step,mark))
        if step in ('fill','first','fence','owner','refuse','interrupt','drain'):
            length = {'fill':64,'first':66}.get(step,tail)
            files = wal(entries)
            check(set(i for i in files if i>6)==set(range(7,7+length)), 'WAL range')
            check(all((files[i][0]==0)==(i in (71,73)) for i in range(7,7+length)), 'fence sequence')
            check(padding<=entries.keys() and denied<=entries.keys(), 'lost debt')
        if step in ('refuse','interrupt','drain'):
            check(not any('/wal/' in q[i]['key'] for i in writes) and wal(previous)==wal(entries), 'unexpected WAL')
        if step=='refuse':
            check(entries==previous and not writes and 'verified WAL requires exclusive native drain' in exit['known_errors'], 'refusal')
        if step=='stock':
            check(len(entries)<256 and padding.isdisjoint(entries), 'unpaid padding')
        previous = entries
        summary.append([step,*mark,len(entries),sum(v[0] for v in entries.values()),*delta])
    check(denied.isdisjoint(previous), 'unpaid debt')
    check(sum('/wal/' in z['key'] for z in puts.values())==total['wal_puts']==tail+17<=85, 'WAL count')
    return dict(tail=tail, padding=len(padding), denied=len(denied), requests=len(q), summary=summary)


if __name__=='__main__':
    print(json.dumps(audit(Path(sys.argv[1]).read_text())))
