#!/usr/bin/env python3
"""Original filtered COUNT expression SQL and wrong-argument control."""
import os
import subprocess
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SQL = [
    'SELECT COUNT(x+1) AS a, COUNT(x) AS b, SUM(y) AS s FROM t WHERE enabled',
    'SELECT COUNT(y) AS a, COUNT(x) AS b, SUM(y) AS s FROM t WHERE enabled',
]
EXPECTED = [
    '0|0,0,NULL:1|0,0,NULL:1',
    '1|1,1,4.50:1|3,1,4.50:1',
    '2|1,1,2.00:1|2,1,2.00:1',
    '3|0,0,NULL:1|0,0,NULL:1',
]
def bag(query):
    return "(SELECT a::text || ',' || b::text || ',' || COALESCE(s::text,'NULL') || ':1' FROM (" + query + ") AS q)"
def cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join(map(bag, SQL)) + ';'
commands = [
    'CREATE TEMP TABLE t(x bigint,y decimal(8,2),enabled boolean);', cut(0),
    'BEGIN;', 'INSERT INTO t VALUES (NULL,2.50,true),(NULL,2.50,true),(7,-0.50,true),(9,9.00,false),(8,8.00,NULL);', 'COMMIT;', cut(1),
    'BEGIN;', 'DELETE FROM t WHERE ctid=(SELECT ctid FROM t WHERE x IS NULL LIMIT 1);', 'DELETE FROM t WHERE x=9;', 'COMMIT;', cut(2),
    'BEGIN;', 'DELETE FROM t;', 'COMMIT;', cut(3),
]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','ordered_count_expr_postgres']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert pg==EXPECTED,pg
print('ordered COUNT expression original SQL and control passed')
