#!/usr/bin/env python3
"""Compare the literal SQL and physical transactions with PostgreSQL."""
import os
import subprocess
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SQL = [
    'SELECT id FROM items WHERE y = CAST(x AS DECIMAL(3,1))',
    'SELECT id FROM items WHERE CAST(x AS DECIMAL(3,1)) = CAST(x AS DECIMAL(3,1))',
    'SELECT id FROM items WHERE CAST(y AS DECIMAL(3,0)) = CAST(x AS DECIMAL(3,0))',
]
EXPECTED = ['0|||', '1|1:2,2:1|1:2,2:1,3:1,5:1|1:2,2:1,3:1', '2|1:1,2:1,6:1|1:1,2:1,3:1,5:1,6:1|1:1,2:1,3:1,6:1', '3|||']
def bag(q):
    return "COALESCE((SELECT string_agg(id::text || ':' || n::text, ',' ORDER BY id) FROM (SELECT id,count(*) n FROM (" + q + ") t GROUP BY id) s),'')"
def cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join(bag(q) for q in SQL) + ';'
commands = ['CREATE TEMP TABLE items(id bigint,x DECIMAL(4,2),y DECIMAL(3,1));',cut(0),
'BEGIN;', 'INSERT INTO items VALUES (1,1.25,1.3),(1,1.25,1.3),(2,-1.25,-1.3),(3,1.24,1.3),(4,NULL,1.3),(5,2.50,NULL);', 'COMMIT;',cut(1),
'BEGIN;', 'DELETE FROM items WHERE ctid=(SELECT ctid FROM items WHERE id=1 LIMIT 1);', 'INSERT INTO items VALUES (6,0,0);','COMMIT;',cut(2),
'BEGIN;', 'DELETE FROM items;', 'COMMIT;',cut(3)]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','decimal_cast_equality_sql']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert pg==EXPECTED,pg
print('DECIMAL cast equality original SQL and controls passed')
