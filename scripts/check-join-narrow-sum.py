#!/usr/bin/env python3
"""Independent raw and feasible PostgreSQL oracle for joined narrow SUM."""
from collections import Counter
import os,subprocess,sys
SQL='SELECT l.g, SUM(r.v) AS total FROM l JOIN r ON l.k = r.k GROUP BY l.g'
SCALAR='SELECT SUM(r.v) FROM l JOIN r ON l.k = r.k'
WRONG_SOURCE='SELECT SUM(l.id) FROM l JOIN r ON l.k = r.k'
WRONG_MULT='SELECT SUM(r.v) FROM r WHERE EXISTS (SELECT 1 FROM l WHERE l.k = r.k)'
WRONG_NULL='SELECT COALESCE(SUM(r.v), 0) FROM l JOIN r ON l.k = r.k'
def add(bag,changes):
    result=bag.copy()
    for row,w in changes:
        n=result[row]+w
        if n<0: raise ValueError('invalid retraction')
        if n: result[row]=n
        else: result.pop(row,None)
    return result
def raw(l,r):
    groups={};wrong=[]
    for (lk,g,lid),lw in l.items():
        for (rk,_rid,v),rw in r.items():
            if lk is None or rk is None or lk!=rk: continue
            total,count=groups.get(g,(0,0))
            if v is not None: total+=v*lw*rw;count+=lw*rw
            groups[g]=(total,count);wrong.extend([lid]*(lw*rw))
    group=','.join(f'{g}:{t if n else "NULL"}' for g,(t,n) in sorted(groups.items()))
    count=sum(n for _,n in groups.values());total=sum(t for t,_ in groups.values());scalar=str(total) if count else 'NULL'
    wrongsource=str(sum(wrong)) if wrong else 'NULL'
    wrongmult=[v for (k,_id,v),w in r.items() if v is not None and k is not None and any(lk==k and lw for (lk,_g,_id),lw in l.items()) for _ in range(w)]
    return group,scalar,wrongsource,str(sum(wrongmult)) if wrongmult else 'NULL',scalar if count else '0'
def lit(v): return 'NULL' if v is None else str(v)
def changes(table,columns,batch):
    output=[]
    for row,w in batch:
        if w>0: output.extend([f'INSERT INTO {table} VALUES ({",".join(map(lit,row))});']*w)
        else:
            where=' AND '.join(f'{c} IS NOT DISTINCT FROM {lit(v)}' for c,v in zip(columns,row))
            output.extend([f"DO $$ BEGIN DELETE FROM {table} WHERE ctid=(SELECT ctid FROM {table} WHERE {where} LIMIT 1); IF NOT FOUND THEN RAISE EXCEPTION 'missing before-image'; END IF; END $$;"]*(-w))
    return output
def query(cut):
    return f'''SELECT {cut} || '|' || COALESCE((SELECT string_agg(g::text || ':' || COALESCE(total::text,'NULL'),',' ORDER BY g) FROM ({SQL}) q),'')
    || '|' || COALESCE(({SCALAR})::text,'NULL') || '|' || COALESCE(({WRONG_SOURCE})::text,'NULL')
    || '|' || COALESCE(({WRONG_MULT})::text,'NULL') || '|' || ({WRONG_NULL})::text || '|' || pg_typeof(({SCALAR}))::text;'''
def history(minimum,maximum):
    return [([((1,9,1),1),((1,9,2),1)],[((1,1,minimum),1),((1,2,maximum),1),((1,3,None),1)]),
            ([((1,9,1),-1),((1,9,3),1)],[((1,1,minimum),-1),((1,4,0),1)]),
            ([],[((1,2,maximum),-1)]),([], [((1,4,0),-1)]),
            ([((1,9,2),-1),((1,9,3),-1)],[((1,3,None),-1)])]
def run(ty,minimum,maximum,raw_only):
    l,r=Counter(),Counter();out=[raw(l,r)];sql=['CREATE TEMP TABLE l (k bigint,g bigint,id bigint);',f'CREATE TEMP TABLE r (k bigint,id bigint,v {ty});',query(0)]
    for i,(dl,dr) in enumerate(history(minimum,maximum),1):
        sql.extend(['BEGIN;',*changes('l',('k','g','id'),dl),*changes('r',('k','id','v'),dr),'COMMIT;',query(i)])
        l,r=add(l,dl),add(r,dr);out.append(raw(l,r))
    assert [x[0] for x in out]==['','9:-2',f'9:{2*maximum}','9:0','9:NULL',''],out
    assert [x[1] for x in out]==['NULL','-2',str(2*maximum),'0','NULL','NULL'],out
    assert any(x[1]!=x[2] for x in out) and any(x[1]!=x[3] for x in out) and any(x[1]!=x[4] for x in out)
    assert not l and not r
    print(ty,'raw cuts',out,flush=True)
    cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','join_narrow_sum_postgres']
    emitted=subprocess.run(cargo+['--','--sql'],text=True,capture_output=True,check=True,env=os.environ).stdout.splitlines()
    assert emitted == [SQL,SCALAR,WRONG_SOURCE], emitted
    engine=subprocess.run(cargo,text=True,capture_output=True,check=True,env=os.environ).stdout.splitlines()
    selected=[line for line in engine if line.startswith(ty+'|')]
    expected_engine=[f'{ty}|{i}|{group}|{scalar}|{wrongsource}' for i,(group,scalar,wrongsource,_,_) in enumerate(out)]
    assert selected == expected_engine, (selected, expected_engine)
    print(ty, 'SQL-bound engine matches independent raw cuts')
    if raw_only:return
    result=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-q','-A','-t','-d','postgres'],input='\n'.join(sql),text=True,capture_output=True,check=True,env=os.environ).stdout.splitlines()
    expected=[f'{i}|{"|".join(row)}|bigint' for i,row in enumerate(out)]
    assert result==expected,(ty,result,expected)
    print(ty,'PostgreSQL literal SQL and controls match raw')
def main():
    if sys.argv[1:] not in ([],['--raw-only']):raise SystemExit('usage: check_join_narrow_sum.py [--raw-only]')
    m=2**63-1
    assert 4*m*m>2**127-1 and 2*m*m<2**127-1
    assert (2*m*m)-(2*m*m)==0 and -(m*m)<-(2**63)
    assert -m-1==-(2**63) and -m-2<-(2**63)
    print('weighted raw: nonNULL support 4*M^2 > i128; SUM 0 -> remove one +M: -M^2 (overflow); simultaneous remove all +/- leaves NULL; -M-1 is i64::MIN',flush=True)
    empty=Counter()
    try:add(empty,[((1,1,1),-1)]);raise AssertionError('invalid retraction accepted')
    except ValueError:assert not empty
    for ty,lo,hi in [('smallint',-(2**15),2**15-1),('integer',-(2**31),2**31-1)]:run(ty,lo,hi,sys.argv[1:]==['--raw-only'])
if __name__=='__main__':main()
