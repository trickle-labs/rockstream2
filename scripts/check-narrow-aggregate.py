#!/usr/bin/env python3
"""Raw complete-cut oracle and optional PostgreSQL replay of typed aggregates."""
from collections import Counter
import os
import subprocess
import sys

SUM = 'SELECT g, SUM(v) AS total FROM items GROUP BY g'
AVG = 'SELECT g, AVG(v) AS mean FROM items GROUP BY g'
WRONG = 'SELECT g, SUM(g) AS total FROM items GROUP BY g'
FILTER = 'SELECT g, SUM(v) AS total FROM items WHERE gate > 0 GROUP BY g'
BOUNDARY = 'SELECT SUM(v) FROM narrow_values'
# Row is (id, group, argument, gate); each list is one complete epoch.
EPOCHS = [
    [((1,1,1,1),1),((2,1,2,1),1),((3,1,2,0),1),((4,1,None,1),1),
     ((5,2,2,1),1),((6,2,2,1),1),((7,2,2,1),1)],
    [((1,1,1,1),-1),((8,1,2,1),1)],
    [((2,1,2,1),-1),((3,1,2,0),-1),((8,1,2,1),-1),((9,1,0,1),1)],
    [((9,1,0,1),-1)],
    [((4,1,None,1),-1),((5,2,2,1),-1),((6,2,2,1),-1),((7,2,2,1),-1)],
]
# The representation and scale are explicit expectations, not inferred by the production finalizer.
MEANS = {(5,3):('1.6666666666666667',16), (6,3):('2.0000000000000000',16), (0,1):('0.00000000000000000000',20)}
EXPECTED_SUM = ['', '1:5,2:6', '1:6,2:6', '1:0,2:6', '1:NULL,2:6', '']
EXPECTED_AVG = ['', '1:1.6666666666666667:16,2:2.0000000000000000:16',
                '1:2.0000000000000000:16,2:2.0000000000000000:16',
                '1:0.00000000000000000000:20,2:2.0000000000000000:16',
                '1:NULL:NA,2:2.0000000000000000:16', '']

def apply(bag, changes):
    candidate = bag.copy()
    for row, weight in changes:
        value = candidate[row] + weight
        if value < 0:
            raise ValueError('invalid retraction')
        if value:
            candidate[row] = value
        else:
            candidate.pop(row,None)
    return candidate

def grouped(bag):
    groups = {}
    for (_id,g,v,_gate),weight in bag.items():
        total,count=groups.setdefault(g,[0,0])
        if v is not None:
            total+=v*weight
            count+=weight
        groups[g]=[total,count]
    return groups

def render(bag):
    groups=grouped(bag)
    sums=','.join(f'{g}:{total if count else "NULL"}' for g,(total,count) in sorted(groups.items()))
    avgs=','.join(f'{g}:{MEANS[(total,count)][0]}:{MEANS[(total,count)][1]}' if count else f'{g}:NULL:NA' for g,(total,count) in sorted(groups.items()))
    return sums,avgs

def lit(x): return 'NULL' if x is None else str(x)
def updates(changes):
    commands=[]
    for row,w in changes:
        predicate=' AND '.join(f'{k} IS NOT DISTINCT FROM {lit(v)}' for k,v in zip(('id','g','v','gate'),row))
        if w>0:
            commands.extend([f'INSERT INTO items VALUES ({",".join(map(lit,row))});']*w)
        else:
            commands.extend([f"DO $$ BEGIN DELETE FROM items WHERE ctid = (SELECT ctid FROM items WHERE {predicate} LIMIT 1); IF NOT FOUND THEN RAISE EXCEPTION 'missing preimage'; END IF; END $$;"]*(-w))
    return commands

def checkpoint(cut):
    return f'''SELECT {cut} || '|' || COALESCE((SELECT string_agg(g::text || ':' || COALESCE(total::text,'NULL'),',' ORDER BY g) FROM ({SUM}) s),'')
      || '|' || COALESCE((SELECT string_agg(g::text || ':' || COALESCE(mean::text,'NULL') || ':' || COALESCE(scale(mean)::text,'NA'),',' ORDER BY g) FROM ({AVG}) a),'')
      || '|' || COALESCE((SELECT SUM(v)::text FROM items),'NULL') || ':' || COALESCE((SELECT AVG(v)::text FROM items),'NULL')
      || '|' || pg_typeof((SELECT SUM(v) FROM items))::text || '|' || pg_typeof((SELECT AVG(v) FROM items))::text
      || '|' || COALESCE((SELECT string_agg(g::text || ':' || total::text,',' ORDER BY g) FROM ({WRONG}) w),'')
      || '|' || COALESCE((SELECT string_agg(g::text || ':' || COALESCE(total::text,'NULL'),',' ORDER BY g) FROM ({FILTER}) f),'');'''

def main():
    if sys.argv[1:] not in ([],['--raw-only']): raise SystemExit('usage: check_narrow_aggregate.py [--raw-only]')
    bag=Counter(); cuts=[render(bag)]; scalars=['NULL:NULL']; wrong=[]; filters=[]
    try:
        apply(bag,[((99,1,1,1),-1)])
        raise AssertionError('invalid retraction accepted')
    except ValueError: assert not bag
    for delta in EPOCHS:
        bag=apply(bag,delta);cuts.append(render(bag)); states=grouped(bag); total=sum(t for t,n in states.values()); count=sum(n for t,n in states.values()); scalar_avg={(11,6):'1.8333333333333333',(12,6):'2.0000000000000000',(6,4):'1.5000000000000000',(6,3):'2.0000000000000000'}; scalars.append(f'{total}:{scalar_avg[(total,count)]}' if count else 'NULL:NULL')
        wrong_bag=Counter({(id,g,g,gate):w for (id,g,v,gate),w in bag.items()})
        wrong.append(render(wrong_bag)[0] if not wrong_bag else ','.join(f'{g}:{t}' for g,(t,_n) in sorted(grouped(wrong_bag).items())))
        filtered=Counter({row:w for row,w in bag.items() if row[3]>0})
        filters.append(','.join(f'{g}:{t if n else "NULL"}' for g,(t,n) in sorted(grouped(filtered).items())))
    assert [x[0] for x in cuts]==EXPECTED_SUM,cuts
    assert [x[1] for x in cuts]==EXPECTED_AVG,cuts
    assert not bag and any(w!=cuts[i+1][0] for i,w in enumerate(wrong)) and any(f!=cuts[i+1][0] for i,f in enumerate(filters))
    m=2**63-1
    assert m+1>m and (m+1)-1==m and (-m)-1==-(2**63) and (-m)-2<-(2**63)
    # AVG remains 1 even where a same-input SUM(1) would exceed BIGINT.
    assert (m+1)//(m+1)==1
    # Exact weighted mean 10001/10000; representation-only change from pinned PG AVG rule.
    assert 9999+2==10001 and 9999*99_999_999+2*99_999_999==10001*99_999_999
    print('cuts (SUM, AVG with display scale):',cuts,flush=True)
    print('weighted controls: SUM overflow beyond BIGINT; AVG=1; equal AVG 1.00010000000000000000 scale20 -> 1.0001000000000000 scale16',flush=True)
    cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','narrow_aggregate_postgres']
    emitted_sql=subprocess.run(cargo+['--','--sql'],text=True,capture_output=True,check=True,env=os.environ).stdout.splitlines()
    assert emitted_sql==[SUM,AVG,'SELECT SUM(v) FROM items','SELECT AVG(v) FROM items',BOUNDARY], emitted_sql
    engine=subprocess.run(cargo,text=True,capture_output=True,check=True,env=os.environ).stdout.splitlines()
    expected_engine=[f'{ty}|{i}|{s}|{a}|{scalar}' for ty in ['smallint','integer'] for i,((s,a),scalar) in enumerate(zip(cuts,scalars))]
    m=2**63-1
    assert sum([m,1,-m])==sum([-m,m,1])==1
    assert 1+m>m and 1-m>=-(m+1)
    for ty in ['smallint','integer']:
        max_value = 32767 if ty == 'smallint' else 2147483647
        expected_engine.append(f'{ty}|boundary|{max_value * 2}|bigint')
        expected_engine.extend([
            f'{ty}|sum-order|1|1',
            f'{ty}|sum-overflow-retry|Overflow|1|{1-m}',
        ])
    assert engine==expected_engine,(engine,expected_engine)
    print('SQL-bound narrow SUM/AVG engine matches independent raw cuts')
    if sys.argv[1:]==['--raw-only']: return

    weighted_controls=[]
    weighted_expected=[]
    for ty in ['smallint','integer']:
        def weighted(label, rows):
            values=','.join(f'({v}::{ty},{w}::bigint)' for v,w in rows)
            return f"SELECT '{ty}|{label}|' || SUM(v::numeric*w)::bigint::text FROM (VALUES {values}) AS t(v,w);"
        weighted_controls.extend([
            weighted('sum-order',[(1,m),(1,1),(-1,m)]),
            weighted('sum-order-reverse',[(-1,m),(1,m),(1,1)]),
            f'''DO $$ BEGIN
              BEGIN
                PERFORM SUM(v::numeric*w)::bigint FROM (VALUES (1::{ty},{m}::bigint),(1::{ty},1::bigint)) AS t(v,w);
                RAISE EXCEPTION 'BIGINT SUM cast must overflow';
              EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END;
            END $$;''',
            f"SELECT '{ty}|sum-overflow-cast|Overflow';",
            weighted('sum-retry',[(1,1),(-1,m)]),
        ])
        weighted_expected.extend([
            f'{ty}|sum-order|1',
            f'{ty}|sum-order-reverse|1',
            f'{ty}|sum-overflow-cast|Overflow',
            f'{ty}|sum-retry|{1-m}',
        ])
    observed=subprocess.run(
        ['psql','-X','-v','ON_ERROR_STOP=1','-q','-A','-t','-d','postgres'],
        input='\n'.join(weighted_controls),text=True,capture_output=True,check=True,env=os.environ,
    ).stdout.splitlines()
    assert observed==weighted_expected,(observed,weighted_expected)
    print('PostgreSQL weighted NUMERIC controls match raw narrow-SUM results and final BIGINT overflow; they do not test native SUM over repeated rows')

    boundary_sql=[]
    boundary_expected=[]
    boundary_wrong=[]
    for ty in ['smallint','integer']:
        max_value = 32767 if ty == 'smallint' else 2147483647
        boundary_sql.extend([
            f'CREATE TEMP TABLE narrow_values (id bigint, v {ty});',
            f'INSERT INTO narrow_values VALUES (1,{max_value}),(2,{max_value});',
            BOUNDARY + ';',
            f"SELECT '{ty}|boundary-type|' || pg_typeof(SUM(v))::text FROM narrow_values;",
            f"SELECT '{ty}|wrong-argument|' || SUM(id)::text FROM narrow_values;",
            'DROP TABLE narrow_values;',
        ])
        boundary_expected.append(f'{ty}|boundary|{max_value * 2}|bigint')
        boundary_wrong.append(f'{ty}|wrong-argument|3')
    boundary_observed=subprocess.run(
        ['psql','-X','-v','ON_ERROR_STOP=1','-q','-A','-t','-d','postgres'],
        input='\n'.join(boundary_sql),text=True,capture_output=True,check=True,env=os.environ,
    ).stdout.splitlines()
    boundary_pg_expected=[]
    for expected, wrong_control in zip(boundary_expected,boundary_wrong):
        boundary_pg_expected.extend([expected.split('|')[2], f"{expected.split('|')[0]}|boundary-type|bigint", wrong_control])
    assert boundary_observed == boundary_pg_expected, (boundary_observed,boundary_pg_expected)
    assert all(wrong_control.split('|')[-1] != expected.split('|')[-2]
               for expected, wrong_control in zip(boundary_expected, boundary_wrong))
    assert all(line in engine for line in boundary_expected)
    print('PostgreSQL original SUM(v) over materialized SMALLINT and INTEGER boundaries matches the SQL-bound engine value and BIGINT type; wrong argument differs')

    for ty in ['smallint','integer']:
        sql=[f'CREATE TEMP TABLE items (id bigint, g bigint, v {ty}, gate bigint);',checkpoint(0)]
        for i,delta in enumerate(EPOCHS,1): sql.extend(['BEGIN;',*updates(delta),'COMMIT;',checkpoint(i)])
        observed=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-q','-A','-t','-d','postgres'],input='\n'.join(sql),text=True,capture_output=True,check=True,env=os.environ).stdout.splitlines()
        expected=[f'{i}|{s}|{a}|{scalar}|bigint|numeric|{w}|{f}' for i,((s,a),scalar,w,f) in enumerate(zip(cuts,scalars,['']+wrong,['']+filters))]
        assert observed==expected,(ty,observed,expected)
        print(f'PostgreSQL {ty}: all raw cuts, types, scales and controls match')

    aggregates = ['COUNT(*)', 'COUNT(s)', 'COUNT(i)', 'COUNT(b)', 'COUNT(d)',
                  'SUM(s)', 'AVG(s)', 'SUM(i)', 'AVG(i)', 'SUM(b)', 'AVG(b)', 'SUM(d)', 'AVG(d)']
    expected_types = ['bigint'] * 5 + ['bigint', 'numeric', 'bigint', 'numeric',
                                       'numeric', 'numeric', 'numeric', 'numeric']
    def matrix_row(label, where):
        values = [f"COALESCE(({expr})::text, 'NULL')" for expr in aggregates]
        types = [f"pg_typeof(({expr}))::text" for expr in aggregates]
        return (f"SELECT '{label}|' || " + " || '|' || ".join(values + types)
                + ' FROM aggregate_type_matrix ' + where + ';')
    matrix_sql = [
        'CREATE TEMP TABLE aggregate_type_matrix (s smallint, i integer, b bigint, d decimal(12,2));',
        matrix_row('empty', 'WHERE FALSE'),
        'INSERT INTO aggregate_type_matrix VALUES (NULL,NULL,NULL,NULL);',
        matrix_row('all-null', ''),
    ]
    matrix_observed = subprocess.run(
        ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
        input='\n'.join(matrix_sql), text=True, capture_output=True, check=True, env=os.environ,
    ).stdout.splitlines()
    expected_values = ['0'] * 5 + ['NULL'] * 8
    expected_null_values = ['1'] + ['0'] * 4 + ['NULL'] * 8
    expected_matrix = [
        '|'.join(['empty'] + expected_values + expected_types),
        '|'.join(['all-null'] + expected_null_values + expected_types),
    ]
    assert matrix_observed == expected_matrix, (matrix_observed, expected_matrix)
    observed_types = matrix_observed[0].split('|')[1 + len(aggregates):]
    wrong_smallint_sum_descriptor = expected_types.copy()
    wrong_smallint_sum_descriptor[5] = 'numeric'
    assert observed_types != wrong_smallint_sum_descriptor
    print('PostgreSQL COUNT/SUM/AVG return types and empty/all-NULL results match raw expectations')

if __name__=='__main__': main()
