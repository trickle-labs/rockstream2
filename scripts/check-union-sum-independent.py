#!/usr/bin/env python3
"""Original UNION-role SUM SQL on independent PostgreSQL transaction cuts."""
import os
import subprocess
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
SQL=[
'SELECT u.k, SUM(t.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM s) u JOIN r t ON u.k=t.k GROUP BY u.k',
'SELECT SUM(t.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM s) u JOIN r t ON u.k=t.k',
'SELECT u.k, SUM(t.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM r) u JOIN r t ON u.k=t.k GROUP BY u.k',
'SELECT SUM(t.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM r) u JOIN r t ON u.k=t.k',
'SELECT u.k, SUM(t.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM s) u JOIN r t ON u.id=t.id GROUP BY u.k',
'SELECT u.k, SUM(u.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM s) u JOIN r t ON u.k=t.k GROUP BY u.k',
'SELECT a.k, SUM(t.amount) AS total FROM r a JOIN r t ON a.k=t.k GROUP BY a.k',
]
EXPECTED=['0||NULL||NULL','1|1:4.00,2:NULL|4.00|1:6.00,2:NULL|6.00','wrong|1:3.00,2:NULL|1:18.00,2:1.00','2|1:0.00,2:NULL|0.00|1:0.00,2:NULL|0.00','3|1:3.00,2:NULL|3.00|1:4.00,2:NULL|4.00','4|1:NULL,2:NULL|NULL|1:NULL,2:NULL|NULL','5||NULL||NULL']
def group(q):
    return "COALESCE((SELECT string_agg(k::text || ':' || COALESCE(total::text,'NULL'), ',' ORDER BY k) FROM ("+q+") x),'')"
def scalar(q): return "COALESCE(("+q+")::text,'NULL')"
def cut(i): return "SELECT '"+str(i)+"|' || "+" || '|' || ".join([group(SQL[0]),scalar(SQL[1]),group(SQL[2]),scalar(SQL[3])])+";"
def wrong(): return "SELECT 'wrong|' || "+group(SQL[4])+" || '|' || "+group(SQL[5])+";"
commands=['CREATE TEMP TABLE r(k bigint,id bigint,amount numeric(8,2));','CREATE TEMP TABLE s(k bigint,id bigint,amount numeric(8,2));',cut(0),
'BEGIN;','INSERT INTO r VALUES (1,1,1.00),(1,1,1.00),(1,2,-1.00),(2,3,NULL);','INSERT INTO s VALUES (1,4,5.00),(2,5,1.00);','COMMIT;',cut(1),wrong(),"SELECT 'branch|' || "+group(SQL[6])+";",
'BEGIN;','DELETE FROM r WHERE ctid=(SELECT ctid FROM r WHERE k=1 AND id=1 LIMIT 1);','INSERT INTO r VALUES (1,6,NULL);','DELETE FROM s WHERE k=1 AND id=4;','INSERT INTO s VALUES (1,7,-5.00);','COMMIT;',cut(2),
'BEGIN;','DELETE FROM r WHERE k=1 AND id=2;','COMMIT;',cut(3),
'BEGIN;','DELETE FROM r WHERE k=1 AND id=1;','COMMIT;',cut(4),
'BEGIN;','DELETE FROM r;','DELETE FROM s;','COMMIT;',cut(5),"SELECT pg_typeof(("+SQL[1]+"))::text;"]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','union_sum_sql_independent']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert pg==EXPECTED[:3]+['branch|1:3.00,2:NULL']+EXPECTED[3:]+['numeric'],pg
print('UNION SUM original SQL, PostgreSQL cuts and controls passed')

Q2_SQL = [
    'SELECT u.k, COUNT(u.x+1) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>0) u JOIN r t ON u.k=t.k GROUP BY u.k',
    'SELECT u.k, COUNT(u.x+1) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>0) u JOIN r t ON u.k=t.other GROUP BY u.k',
    'SELECT u.k, COUNT(u.x+1) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>1) u JOIN r t ON u.k=t.k GROUP BY u.k',
    'SELECT u.k, COUNT(u.amount) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>0) u JOIN r t ON u.k=t.k GROUP BY u.k',
    'SELECT u.k, COUNT(u.x+1) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>0) u JOIN r t ON u.k=t.k WHERE u.x>0 GROUP BY u.k',
    'SELECT u.k, COUNT(u.x+1) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>0) u JOIN r t ON u.k=t.k WHERE u.x>1 GROUP BY u.k',
]
Q2_EXPECTED = [
    '0||||||',
    '1|1:2:4.00||1:1:2.00|1:2:4.00|1:2:4.00|',
    '2|1:0:6.00||1:0:6.00|1:2:6.00||',
    '3|1:3:12.00||1:3:12.00|1:3:12.00||',
    '4||||||',
]
def q2_bag(query):
    return "COALESCE((SELECT string_agg(k::text||':'||n::text||':'||total::text,',' ORDER BY k) FROM (" + query + ") q),'')"
def q2_cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join(map(q2_bag,Q2_SQL)) + ';'
q2_commands = [
    'CREATE TEMP TABLE s(k bigint,x bigint,amount numeric(8,2),enabled boolean);',
    'CREATE TEMP TABLE r(k bigint,other bigint);', q2_cut(0),
    'BEGIN;', 'INSERT INTO s VALUES (1,1,2.00,true),(2,4,5.00,true);', 'INSERT INTO r VALUES (1,9);', 'COMMIT;', q2_cut(1),
    'BEGIN;', 'DELETE FROM s WHERE k=1 AND x=1;', 'INSERT INTO s VALUES (1,NULL,3.00,true);', 'INSERT INTO r VALUES (1,9);', 'COMMIT;', q2_cut(2),
    'BEGIN;', 'DELETE FROM s WHERE k=1 AND x IS NULL;', 'INSERT INTO s VALUES (1,0,4.00,true);', 'INSERT INTO r VALUES (1,9);', 'COMMIT;', q2_cut(3),
    'BEGIN;', 'DELETE FROM s;', 'DELETE FROM r;', 'COMMIT;', q2_cut(4),
]
q2_cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','q2_union_ordered_postgres']
assert subprocess.run(q2_cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==Q2_SQL
q2_engine=subprocess.run(q2_cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert q2_engine==Q2_EXPECTED,(q2_engine,Q2_EXPECTED)
assert Q2_EXPECTED[1].split('|')[5:] == ['1:2:4.00', '']
q2_pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(q2_commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert q2_pg==Q2_EXPECTED,q2_pg
print('Q2 ordered UNION join original SQL, PostgreSQL cuts and wrong key/branch/argument controls passed')
# Independent counterexample for omitting the simultaneous-change cross term.
# A contributes twice before the cut; N contributes once after it.
def join_q2(left, right):
    return {row: weight * right for row, weight in left.items()}
old_u = {('A', 1, 200): 2}
delta_u = {('A', 1, 200): -2, ('N', None, 300): 1}
wrong = join_q2(old_u, 1)
for terms in (join_q2(delta_u, 1), join_q2(old_u, 1)):
    for row, weight in terms.items(): wrong[row] = wrong.get(row, 0) + weight
wrong_count = sum(weight for (_, x, _), weight in wrong.items() if x is not None)
wrong_sum = sum(weight * cents for (_, _, cents), weight in wrong.items())
assert (wrong_count, wrong_sum) == (2, 700)
assert (wrong_count, wrong_sum) != (0, 600)
print('Q2 omitted join cross-term control detected')

# Independent original-SQL fixture retains its independently specified bags.
import runpy
union_avg = runpy.run_path(str(ROOT / 'fixtures/g1-union-avg/count-avg-oracle.py'))
avg_cargo = ['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','union_count_avg_postgres']
avg_queries = subprocess.run(avg_cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert avg_queries == union_avg['QUERIES']
avg_engine = subprocess.run(avg_cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert avg_engine == union_avg['EXPECTED'],(avg_engine,union_avg['EXPECTED'])
print('UNION-role COUNT/AVG accumulated incremental bags match independent PostgreSQL fixture')

# The independently authored singleton fixture has separate raw expected bags.
single_avg = runpy.run_path(str(ROOT / 'fixtures/g1-union-avg/single-avg-oracle.py'))
single_queries = subprocess.run(avg_cargo+['--','--singleton','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert single_queries == single_avg['QUERIES']
single_engine = subprocess.run(avg_cargo+['--','--singleton'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert single_engine == single_avg['EXPECTED'],(single_engine,single_avg['EXPECTED'])
print('UNION-role singleton AVG accumulated bags match independent PostgreSQL fixture')

# Reuse the independent UNION history with integer input columns.
union_integer_avg = runpy.run_path(str(ROOT / 'fixtures/g1-union-avg/count-avg-oracle.py'), init_globals={'INTEGER_INPUT': True})
integer_queries = subprocess.run(avg_cargo+['--','--integer','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert integer_queries == union_integer_avg['QUERIES']
integer_engine = subprocess.run(avg_cargo+['--','--integer'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert integer_engine == union_integer_avg['EXPECTED'], (integer_engine, union_integer_avg['EXPECTED'])
print('UNION-role integer AVG accumulated cuts match independent PostgreSQL fixture')

# The singleton SQL uses the same independently specified integer cuts.
single_integer_avg = runpy.run_path(str(ROOT / 'fixtures/g1-union-avg/single-avg-oracle.py'), init_globals={'INTEGER_INPUT': True})
single_integer_queries = subprocess.run(avg_cargo+['--','--singleton','--integer','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert single_integer_queries == single_integer_avg['QUERIES']
single_integer_engine = subprocess.run(avg_cargo+['--','--singleton','--integer'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert single_integer_engine == single_integer_avg['EXPECTED'], (single_integer_engine, single_integer_avg['EXPECTED'])
print('UNION-role singleton integer AVG accumulated cuts match independent PostgreSQL fixture')
