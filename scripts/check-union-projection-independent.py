#!/usr/bin/env python3
"""Original projected UNION join SQL and independent PostgreSQL transactions."""
import os
import subprocess
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
SQL=[
'SELECT u.k FROM (SELECT k,id FROM r UNION ALL SELECT k,id FROM s) u JOIN r t ON u.k=t.k',
'SELECT u.k FROM (SELECT k,id FROM r UNION ALL SELECT k,id FROM r) u JOIN r t ON u.k=t.k',
'SELECT t.id,u.k,t.id FROM (SELECT k,id FROM r UNION ALL SELECT k,id FROM s) u JOIN r t ON u.k=t.k',
'SELECT u.k FROM (SELECT k,id FROM r UNION ALL SELECT k,id FROM s) u JOIN r t ON u.id=t.id',
'SELECT a.k FROM r a JOIN r t ON a.k=t.k',
]
EXPECTED=['0||||','1|7:6|7:8|1:7:1:3,2:7:2:3|NULL:1,7:2','2|7:4|7:8|2:7:2:2,4:7:4:2|NULL:1,7:2','3||||']
def one(q):
    return "COALESCE((SELECT string_agg(COALESCE(k::text,'NULL') || ':' || n::text, ',' ORDER BY k NULLS FIRST) FROM (SELECT k,count(*) n FROM ("+q+") x(k) GROUP BY k) z),'')"
def triple(q):
    return "COALESCE((SELECT string_agg(a::text || ':' || b::text || ':' || c::text || ':' || n::text, ',' ORDER BY a,b,c) FROM (SELECT a,b,c,count(*) n FROM ("+q+") x(a,b,c) GROUP BY a,b,c) z),'')"
def cut(i):return "SELECT '"+str(i)+"|' || "+" || '|' || ".join([one(SQL[0]),one(SQL[1]),triple(SQL[2]),one(SQL[3])])+";"
commands=['CREATE TEMP TABLE r(k bigint,id bigint NOT NULL);','CREATE TEMP TABLE s(k bigint,id bigint NOT NULL);',cut(0),
'BEGIN;','INSERT INTO r VALUES (7,1),(7,2),(NULL,9);','INSERT INTO s VALUES (7,3),(NULL,8);','COMMIT;',cut(1),"SELECT 'branch|' || "+one(SQL[4])+";",
'BEGIN;','DELETE FROM r WHERE k=7 AND id=1;','INSERT INTO r VALUES (7,4);','DELETE FROM s WHERE k=7 AND id=3;','INSERT INTO s VALUES (8,5);','COMMIT;',cut(2),
'BEGIN;','DELETE FROM r; DELETE FROM s;','COMMIT;',cut(3)]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','union_projection_sql_independent']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert pg==EXPECTED[:2]+['branch|7:4']+EXPECTED[2:],pg
print('original projected UNION join SQL, transactions and branch control passed')
