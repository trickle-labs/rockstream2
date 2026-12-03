#!/usr/bin/env python3
"""Literal original SQL, transactional snapshots, and wrong-binding controls."""
import os
import subprocess
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SQL = [
    'SELECT SUM(y) AS s, COUNT(*) AS n, COUNT(x) AS c FROM t WHERE enabled',
    'SELECT SUM(z) AS s, COUNT(*) AS n, COUNT(x) AS c FROM t WHERE enabled',
    'SELECT SUM(y) AS s, COUNT(x) AS n, COUNT(x) AS c FROM t WHERE enabled',
    'SELECT SUM(y) AS s, COUNT(x) AS a, COUNT(*) AS b FROM t WHERE enabled',
]
EXPECTED = [
    '0|NULL,0,0:1|NULL,0,0:1|NULL,0,0:1|NULL,0,0:1',
    '1|4.50,3,1:1|18.00,3,1:1|4.50,1,1:1|4.50,1,3:1',
    '2|2.00,2,1:1|9.00,2,1:1|2.00,1,1:1|2.00,1,2:1',
    '3|2.50,1,0:1|9.00,1,0:1|2.50,0,0:1|2.50,0,1:1',
    '4|NULL,0,0:1|NULL,0,0:1|NULL,0,0:1|NULL,0,0:1',
]
def bag(query):
    return "(SELECT COALESCE(s::text,'NULL') || ',' || n::text || ',' || c::text || ':1' FROM (SELECT * FROM (" + query + ") AS q(s,n,c)) AS z)"
def cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join(map(bag,SQL)) + ';'
commands = ['CREATE TEMP TABLE t(x bigint,y decimal(8,2),z decimal(8,2),enabled boolean);',cut(0),
 'BEGIN;', 'INSERT INTO t VALUES (NULL,2.50,9.00,true),(NULL,2.50,9.00,true),(7,-0.50,NULL,true),(9,9.99,1.00,NULL);','COMMIT;',cut(1),
 'BEGIN;', 'DELETE FROM t WHERE ctid=(SELECT ctid FROM t WHERE x IS NULL LIMIT 1);','COMMIT;',cut(2),
 'BEGIN;', 'DELETE FROM t WHERE x=7;','COMMIT;',cut(3),
 'BEGIN;', 'DELETE FROM t;','COMMIT;',cut(4)]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','ordered_multi_postgres']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert pg==EXPECTED,pg
print('ordered multi-aggregate original SQL and controls passed')
