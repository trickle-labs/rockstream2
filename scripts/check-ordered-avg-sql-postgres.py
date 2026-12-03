#!/usr/bin/env python3
"""Original direct ordered AVG SQL and wrong-argument control."""
import os
import subprocess
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SQL = [
    'SELECT COUNT(x) AS n, AVG(y) AS a, SUM(z) AS s FROM t',
    'SELECT COUNT(x) AS n, AVG(z) AS a, SUM(z) AS s FROM t',
]
EXPECTED = [
    '0|0,NULL,NULL:1|0,NULL,NULL:1',
    '1|2,1.5000000000000000,8:1|2,4.0000000000000000,8:1',
    '2|1,1.00000000000000000000,8:1|1,4.0000000000000000,8:1',
    '3|0,NULL,NULL:1|0,NULL,NULL:1',
]
def bag(query):
    return "(SELECT n::text || ',' || COALESCE(a::text,'NULL') || ',' || COALESCE(s::text,'NULL') || ':1' FROM (" + query + ") AS q)"
def cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join(map(bag, SQL)) + ';'
commands = [
    'CREATE TEMP TABLE t(x bigint,y decimal(8,0),z decimal(8,0));', cut(0),
    'BEGIN;', 'INSERT INTO t VALUES (NULL,1,3),(7,2,NULL),(8,NULL,5);', 'COMMIT;', cut(1),
    'BEGIN;', 'DELETE FROM t WHERE x=7;', 'COMMIT;', cut(2),
    'BEGIN;', 'DELETE FROM t;', 'COMMIT;', cut(3),
]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','ordered_avg_sql_postgres']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert pg==EXPECTED,pg
print('ordered AVG original SQL and control passed')
