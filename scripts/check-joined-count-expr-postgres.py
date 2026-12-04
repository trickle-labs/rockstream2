#!/usr/bin/env python3
"""Original joined COUNT(expression) SQL and wrong-argument control."""
import os
import subprocess
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SQL = [
    'SELECT COUNT(o.score+1) AS n, COUNT(*) AS c, SUM(o.amount) AS s FROM l JOIN o ON l.id=o.id WHERE l.enabled',
    'SELECT COUNT(o.amount) AS n, COUNT(*) AS c, SUM(o.amount) AS s FROM l JOIN o ON l.id=o.id WHERE l.enabled',
]
EXPECTED = [
    '0|0,0,NULL:1|0,0,NULL:1',
    '1|1,2,5:1|2,2,5:1',
    '2|2,2,3:1|2,2,3:1',
    '3|0,0,NULL:1|0,0,NULL:1',
]
def bag(query):
    return "(SELECT n::text || ',' || c::text || ',' || COALESCE(s::text,'NULL') || ':1' FROM (" + query + ") AS q)"
def cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join(map(bag, SQL)) + ';'
commands = [
    'CREATE TEMP TABLE l(id bigint,enabled boolean);',
    'CREATE TEMP TABLE o(id bigint,score bigint,amount decimal(8,0));',cut(0),
    'BEGIN;', 'INSERT INTO l VALUES (1,true),(2,false),(2,NULL);',
    'INSERT INTO o VALUES (1,1,2),(1,NULL,3),(2,5,5);', 'COMMIT;',cut(1),
    'BEGIN;', 'INSERT INTO l VALUES (3,true);', 'DELETE FROM o WHERE id=1 AND score IS NULL;',
    'INSERT INTO o VALUES (3,0,1);', 'COMMIT;',cut(2),
    'BEGIN;', 'DELETE FROM l;', 'DELETE FROM o;', 'COMMIT;',cut(3),
]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','joined_count_expr_postgres']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert pg==EXPECTED,pg
print('joined COUNT expression original SQL and control passed')
