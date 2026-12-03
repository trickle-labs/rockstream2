#!/usr/bin/env python3
"""Original standalone ordered-UNION SQL and PostgreSQL bag cuts."""
import os
import subprocess
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
SQL=[
'SELECT u.x+1 AS y FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM s) u WHERE u.enabled',
'SELECT u.x+1 AS y FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM r) u WHERE u.enabled',
'SELECT u.x+2 AS y FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM s) u WHERE u.enabled',
'SELECT u.x+1 AS y FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM s) u WHERE u.alt',
'SELECT x+1 AS y FROM r WHERE enabled',
]
EXPECTED=['0||||','1|NULL:1,2:3,3:1|NULL:2,2:4|NULL:1,3:3,4:1|10:1','2|NULL:1,2:3,3:1|NULL:2,2:2|NULL:1,3:3,4:1|10:1','3|2:3|2:2|3:3|','4||||']
def bag(q):return "COALESCE((SELECT string_agg(COALESCE(y::text,'NULL') || ':' || n::text, ',' ORDER BY y NULLS FIRST) FROM (SELECT y,count(*) n FROM ("+q+") x GROUP BY y) z),'')"
def cut(i):return "SELECT '"+str(i)+"|' || "+" || '|' || ".join(bag(q) for q in SQL[:4])+";"
commands=['CREATE TEMP TABLE r(x bigint,enabled boolean,alt boolean);','CREATE TEMP TABLE s(x bigint,enabled boolean,alt boolean);',cut(0),
'BEGIN;','INSERT INTO r VALUES (1,true,false),(1,true,false),(9,false,true),(NULL,true,false),(7,NULL,false);','INSERT INTO s VALUES (1,true,false),(2,true,false);','COMMIT;',cut(1),"SELECT 'branch|' || "+bag(SQL[4])+";",
'BEGIN;','DELETE FROM r WHERE ctid=(SELECT ctid FROM r WHERE x=1 LIMIT 1);','INSERT INTO s VALUES (1,true,false);','COMMIT;',cut(2),
'BEGIN;','DELETE FROM r WHERE x=9 OR x=7 OR x IS NULL;','DELETE FROM s WHERE x=2;','COMMIT;',cut(3),
'BEGIN;','DELETE FROM r; DELETE FROM s;','COMMIT;',cut(4)]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','ordered_union_sql_independent']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines();assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines();assert pg==EXPECTED[:2]+['branch|NULL:1,2:2']+EXPECTED[2:],pg
print('ordered UNION original SQL, transactions and controls passed')
