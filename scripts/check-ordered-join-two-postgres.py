#!/usr/bin/env python3
"""Replay original two-aggregate join SQL and independent source transactions."""
import os
import subprocess
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SQL = [
    'SELECT COUNT(a.x) AS c, SUM(b.y) AS s FROM l a JOIN r b ON a.k=b.k',
    'SELECT COUNT(a.k) AS c, SUM(b.y) AS s FROM l a JOIN r b ON a.k=b.k',
]
EXPECTED = ['0|0,NULL:1|0,NULL:1', '1|2,15.00:1|6,15.00:1', '2|1,5.00:1|2,5.00:1', '3|0,NULL:1|0,NULL:1']
def bag(query):
    return "(SELECT c::text || ',' || COALESCE(s::text,'NULL') || ':1' FROM (" + query + ") AS q)"
def cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join(map(bag, SQL)) + ';'
commands = ['CREATE TEMP TABLE l(k bigint,x bigint);', 'CREATE TEMP TABLE r(k bigint,y decimal(8,2));', cut(0),
 'BEGIN;', 'INSERT INTO l VALUES (1,NULL),(1,NULL),(1,7);', 'INSERT INTO r VALUES (1,2.50),(1,2.50);', 'COMMIT;', cut(1),
 'BEGIN;', 'DELETE FROM l WHERE ctid=(SELECT ctid FROM l WHERE x IS NULL LIMIT 1);', 'DELETE FROM r WHERE ctid=(SELECT ctid FROM r LIMIT 1);', 'COMMIT;', cut(2),
 'BEGIN;', 'DELETE FROM l; DELETE FROM r;', 'COMMIT;', cut(3)]
cargo = ['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','ordered_join_two_postgres']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert pg==EXPECTED,pg
print('ordered two-aggregate join original SQL and wrong-count control passed')
