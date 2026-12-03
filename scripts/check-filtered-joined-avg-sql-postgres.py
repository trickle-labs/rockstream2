#!/usr/bin/env python3
"""Original joined ordered AVG SQL with wrong-argument and wrong-key controls."""
import os
import subprocess
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SQL = [
    'SELECT COUNT(l.x) AS n, AVG(r.y) AS a, SUM(r.z) AS s FROM lefts l JOIN rights r ON l.id=r.id WHERE l.x>0',
    'SELECT COUNT(l.x) AS n, AVG(r.z) AS a, SUM(r.z) AS s FROM lefts l JOIN rights r ON l.id=r.id WHERE l.x>0',
    'SELECT COUNT(l.x) AS n, AVG(r.y) AS a, SUM(r.z) AS s FROM lefts l JOIN rights r ON l.id=r.alt WHERE l.x>0',
]
EXPECTED = [
    '0|0,NULL,NULL:1|0,NULL,NULL:1|0,NULL,NULL:1',
    '1|2,2.0000000000000000,8:1|2,4.0000000000000000,8:1|0,NULL,NULL:1',
    '2|1,2.0000000000000000,4:1|1,4.0000000000000000,4:1|0,NULL,NULL:1',
    '3|0,NULL,NULL:1|0,NULL,NULL:1|0,NULL,NULL:1',
]
def bag(query):
    return "(SELECT n::text || ',' || COALESCE(a::text,'NULL') || ',' || COALESCE(s::text,'NULL') || ':1' FROM (" + query + ") AS q)"
def cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join(map(bag, SQL)) + ';'
commands = [
    'CREATE TEMP TABLE lefts(id bigint,x bigint);',
    'CREATE TEMP TABLE rights(id bigint,alt bigint,y decimal(8,0),z decimal(8,0));', cut(0),
    'BEGIN;', 'INSERT INTO lefts VALUES (1,NULL),(1,NULL),(1,7);', 'INSERT INTO rights VALUES (1,9,2,4),(1,9,2,4);', 'COMMIT;', cut(1),
    'BEGIN;', 'DELETE FROM lefts WHERE ctid=(SELECT ctid FROM lefts WHERE x IS NULL LIMIT 1);', 'DELETE FROM rights WHERE ctid=(SELECT ctid FROM rights LIMIT 1);', 'COMMIT;', cut(2),
    'BEGIN;', 'DELETE FROM lefts;', 'DELETE FROM rights;', 'COMMIT;', cut(3),
]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','filtered_joined_avg_sql_postgres']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert pg==EXPECTED,pg
print('joined ordered AVG original SQL and controls passed')
