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
