#!/usr/bin/env python3
"""Independent SQL/Counter snapshots. --raw-only requires no PostgreSQL."""
from collections import Counter
import os
import subprocess
import sys

PROJECTION = 'SELECT l.g, r.n FROM lefts l JOIN rights r ON l.k = r.k WHERE l.g = l.alt'
GROUPED = 'SELECT l.g, COUNT(r.n) AS n FROM lefts l JOIN rights r ON l.k = r.k WHERE l.g = l.alt GROUP BY l.g'
COMPUTED = 'SELECT l.g, COUNT(r.n) AS n FROM lefts l JOIN rights r ON (l.k = l.alt) = (r.k = r.alt) GROUP BY l.g'
WRONG_KEY = GROUPED.replace('l.k = r.k', 'l.k = r.alt')
WRONG_COUNT = GROUPED.replace('COUNT(r.n)', 'COUNT(*)')


def snapshots(lo, hi):
    # Each epoch is one atomic transaction; tuple columns are (k, alt, g/n).
    a=(lo,lo,lo); b=(hi,hi,hi); c=(1,0,0); d=(None,0,0); e=(0,None,0)
    x=(lo,lo,lo); y=(hi,hi,None); z=(1,1,1); w=(1,0,1); n=(None,0,0); q=(0,None,hi)
    return [([(a,2),(b,1),(c,1),(d,1),(e,1)], [(x,2),(y,1),(z,1),(w,1),(n,1),(q,1)]),
            ([(a,-1)], [(x,-1),(y,-1),((hi,hi,hi),1)]),
            ([(c,-1),((1,1,1),1)], [(w,-1)]),
            ([(a,-1),(b,-1),((1,1,1),-1),(d,-1),(e,-1)],
             [(x,-1),((hi,hi,hi),-1),(z,-1),(n,-1),(q,-1)])]


def eq(a,b):
    return None if a is None or b is None else a == b


def evaluate(left,right,kind):
    out = Counter()
    for (lk,la,lg), lw in left.items():
        for (rk,ra,rn), rw in right.items():
            join = eq(eq(lk,la),eq(rk,ra)) if kind == 'computed' else eq(lk,ra if kind == 'wrong_key' else rk)
            if join is not True or (kind != 'computed' and eq(lg,la) is not True):
                continue
            product=lw*rw
            if kind == 'projection':
                out[(lg,rn)]+=product
            else:
                out[(lg,)]+=0 if rn is None and kind != 'wrong_count' else product
    return tuple(sorted(out.items(), key=lambda x: repr(x[0])))


def apply(bag,delta):
    for row, weight in delta:
        value=bag[row]+weight
        if value < 0: raise AssertionError(('invalid before-image',row,weight,value))
        if value: bag[row]=value
        else: bag.pop(row,None)


def psql_literal(v): return 'NULL' if v is None else str(v)


def changes(table, entries):
    lines=[]
    for (k,a,v), weight in entries:
        if weight>0:
            lines += [f'INSERT INTO {table} VALUES ({psql_literal(k)},{psql_literal(a)},{psql_literal(v)});']*weight
        else:
            lines += [f'''DO $$ BEGIN DELETE FROM {table} WHERE ctid = (SELECT ctid FROM {table} WHERE k IS NOT DISTINCT FROM {psql_literal(k)} AND alt IS NOT DISTINCT FROM {psql_literal(a)} AND {'g' if table=='lefts' else 'n'} IS NOT DISTINCT FROM {psql_literal(v)} LIMIT 1); IF NOT FOUND THEN RAISE EXCEPTION 'missing before-image'; END IF; END $$;''']*(-weight)
    return lines


def main():
    if sys.argv[1:] not in ([],['--raw-only']): raise SystemExit('usage: oracle.py [--raw-only]')
    commands=[]; expected=[]
    for width,lo,hi in [('smallint',-32768,32767),('integer',-2147483648,2147483647)]:
        commands += [f'CREATE TEMP TABLE lefts (k {width},alt {width},g {width});',f'CREATE TEMP TABLE rights (k {width},alt {width},n {width});']
        left=Counter(); right=Counter()
        # Literal bags, independent of the Counter evaluator's implementation.
        frozen = {
            0: [(), (), ()],
            1: [(((lo,lo),4),((0,1),2),((hi,None),1)), (((lo,),4),((0,),2),((hi,),0)), (((lo,),6),((0,),1),((hi,),3))],
            2: [(((lo,lo),1),((0,1),2),((hi,hi),1)), (((lo,),1),((0,),2),((hi,),1)), (((lo,),3),((0,),1),((hi,),3))],
            3: [(((lo,lo),1),((1,1),1),((hi,hi),1)), (((lo,),1),((1,),1),((hi,),1)), (((lo,),3),((1,),3),((hi,),3))],
            4: [(), (), ()],
        }
        for cut in range(5):
            if cut:
                dl,dr=snapshots(lo,hi)[cut-1]
                commands += ['BEGIN;',*changes('lefts',dl),*changes('rights',dr),'COMMIT;']
                apply(left,dl);apply(right,dr)
            for name,sql in [('projection',PROJECTION),('grouped',GROUPED),('computed',COMPUTED),('wrong_key',WRONG_KEY),('wrong_count',WRONG_COUNT)]:
                values=evaluate(left,right,name)
                if name in ('projection','grouped','computed'):
                    index=('projection','grouped','computed').index(name)
                    assert dict(values)==dict(frozen[cut][index]), (width,cut,name,values)
                if cut==1 and name in ('wrong_key','wrong_count'):
                    assert dict(values)!=dict(frozen[cut][1]), (width,name,values)
                print(width,cut,name,values)
                for (row,count) in values:
                    display='|'.join('NULL' if v is None else str(v) for v in row)
                    expected.append(f'{width}|{cut}|{name}|{display}|{count}')
                if name=='projection':
                    query=f'SELECT g, n, count(*) AS c FROM ({sql}) q GROUP BY g,n'
                else:
                    query=f'SELECT g, n AS c FROM ({sql}) q'
                columns="COALESCE(g::text,'NULL') || '|' || " + ("COALESCE(n::text,'NULL') || '|' || " if name=='projection' else '') + 'c::text'
                commands.append(f"SELECT '{width}|{cut}|{name}|' || {columns} FROM ({query}) v;")
        assert not left and not right
        # Invalid before-image does not mutate the materialized source; an
        # actual engine transcript must separately check whole-epoch rollback.
        before=left.copy()
        try:
            apply(left,[((lo,lo,lo),-1)])
            raise AssertionError('invalid retraction accepted')
        except AssertionError as exc:
            assert exc.args[0][0]=='invalid before-image', exc
        assert left==before
        commands += ['DROP TABLE lefts;','DROP TABLE rights;']
    original_sql=subprocess.run(['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','narrow_join_postgres','--','--sql'],text=True,capture_output=True,check=True,env=os.environ).stdout.splitlines()
    assert original_sql == [PROJECTION,GROUPED,COMPUTED,WRONG_KEY,WRONG_COUNT], original_sql
    engine=subprocess.run(['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','narrow_join_postgres'],text=True,capture_output=True,check=True,env=os.environ)
    actual_engine=[line for line in engine.stdout.splitlines() if line]
    assert sorted(actual_engine)==sorted(expected),(actual_engine,expected)
    print('Incremental SQL-bound engine matches raw complete-cut bags')
    if not sys.argv[1:]:
        result=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),text=True,capture_output=True,check=True,env=os.environ)
        actual=[line for line in result.stdout.splitlines() if line]
        assert sorted(actual)==sorted(expected),(actual,expected)
        print('PostgreSQL matches independent complete-cut bags')

if __name__=='__main__': main()
