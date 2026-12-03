#!/usr/bin/env python3
"""Original filtered-join SQL snapshots and wrong-predicate control."""
import os
import subprocess
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SQL = [
    'SELECT COUNT(*) AS n, COUNT(r.y) AS c, SUM(r.y) AS s FROM lefts l JOIN rights r ON l.id=r.id WHERE l.flag+1>r.threshold',
    'SELECT COUNT(*) AS n, COUNT(r.y) AS c, SUM(r.y) AS s FROM lefts l JOIN rights r ON l.id=r.id WHERE l.flag>r.threshold',
]
EXPECTED = [
    '0|0,0,NULL:1|0,0,NULL:1',
    '1|2,1,3.00:1|0,0,NULL:1',
    '2|1,0,NULL:1|0,0,NULL:1',
    '3|0,0,NULL:1|0,0,NULL:1',
]
def bag(query):
    return "(SELECT n::text || ',' || c::text || ',' || COALESCE(s::text,'NULL') || ':1' FROM (" + query + ") AS q)"
def cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join(map(bag, SQL)) + ';'
commands = [
    'CREATE TEMP TABLE lefts(id bigint,flag bigint);',
    'CREATE TEMP TABLE rights(id bigint,threshold bigint,y decimal(8,2));', cut(0),
    'BEGIN;', 'INSERT INTO lefts VALUES (1,1),(1,0),(1,NULL);',
    'INSERT INTO rights VALUES (1,1,3.00),(1,1,NULL);', 'COMMIT;', cut(1),
    'BEGIN;', 'DELETE FROM rights WHERE y=3.00;', 'COMMIT;', cut(2),
    'BEGIN;', 'DELETE FROM lefts;', 'DELETE FROM rights;', 'COMMIT;', cut(3),
]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','ordered_filtered_join_postgres']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert pg==EXPECTED,pg
print('ordered filtered join original SQL and control passed')
