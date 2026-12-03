#!/usr/bin/env python3
"""PostgreSQL original SQL bag cuts for bounded Project(UNION ALL)."""
import os
import subprocess
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
SQL=[
'SELECT u.v,u.k,u.v FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u',
'SELECT u.k FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u',
'SELECT u.k FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM r) u',
'SELECT u.k,u.v,u.k FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u',
'SELECT v,k,v FROM r',
]
EXPECTED=['0||||','1|NULL:8:NULL:1,5:7:5:3,6:NULL:6:1|NULL:1,7:3,8:1|NULL:2,7:4|NULL:6:NULL:1,7:5:7:3,8:NULL:8:1','2|NULL:8:NULL:1,2:9:2:1,3:7:3:1,5:7:5:1,6:NULL:6:1|NULL:1,7:2,8:1,9:1|NULL:2,7:2,9:2|NULL:6:NULL:1,7:3:7:1,7:5:7:1,8:NULL:8:1,9:2:9:1','3||||']
def one(q):return "COALESCE((SELECT string_agg(COALESCE(a::text,'NULL') || ':' || n::text, ',' ORDER BY a NULLS FIRST) FROM (SELECT a,count(*) n FROM ("+q+") x(a) GROUP BY a) z),'')"
def triple(q):return "COALESCE((SELECT string_agg(COALESCE(a::text,'NULL') || ':' || COALESCE(b::text,'NULL') || ':' || COALESCE(c::text,'NULL') || ':' || n::text, ',' ORDER BY a NULLS FIRST,b NULLS FIRST,c NULLS FIRST) FROM (SELECT a,b,c,count(*) n FROM ("+q+") x(a,b,c) GROUP BY a,b,c) z),'')"
def cut(i):return "SELECT '"+str(i)+"|' || "+" || '|' || ".join([triple(SQL[0]),one(SQL[1]),one(SQL[2]),triple(SQL[3])])+";"
commands=['CREATE TEMP TABLE r(k bigint,v bigint);','CREATE TEMP TABLE s(k bigint,v bigint);',cut(0),
'BEGIN;','INSERT INTO r VALUES (7,5),(7,5),(NULL,6);','INSERT INTO s VALUES (7,5),(8,NULL);','COMMIT;',cut(1),"SELECT 'branch|' || "+triple(SQL[4])+";",
'BEGIN;','DELETE FROM r WHERE ctid=(SELECT ctid FROM r WHERE k=7 AND v=5 LIMIT 1);','INSERT INTO r VALUES (9,2);','DELETE FROM s WHERE k=7 AND v=5;','INSERT INTO s VALUES (7,3);','COMMIT;',cut(2),
'BEGIN;','DELETE FROM r; DELETE FROM s;','COMMIT;',cut(3)]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','standalone_union_project_sql']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert pg==EXPECTED[:2]+['branch|5:7:5:2,6:NULL:6:1']+EXPECTED[2:],pg
print('standalone UNION original SQL, transactions and branch control passed')
