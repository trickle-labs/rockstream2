#!/usr/bin/env python3
"""Joined COUNT SQL controls, including a BIGINT predicate boundary history."""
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

BOUNDARY_SQL = 'SELECT c.region, COUNT(*) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.score > 9223372036854775805 GROUP BY c.region'
BOUNDARY_EXPECTED = [
    '0|',
    '1|North:2',
    '2|North:1',
    '3|',
    'wrong-threshold|North:1',
    '4|North:1',
    '5|',
]
def boundary_cut(name, query=BOUNDARY_SQL):
    return f"SELECT '{name}|' || COALESCE(string_agg(region || ':' || n::text, ',' ORDER BY region), '') FROM ({query}) AS q;"

boundary_commands = [
    'CREATE TEMP TABLE customers (customer_id bigint, region text);',
    'CREATE TEMP TABLE orders (customer_id bigint, enabled boolean, score bigint);',
    boundary_cut('0'),
    'BEGIN;',
    "INSERT INTO customers VALUES (7, 'North');",
    'INSERT INTO orders VALUES (7, true, 9223372036854775806), (7, true, 9223372036854775806);',
    'COMMIT;',
    boundary_cut('1'),
    'BEGIN;',
    'DELETE FROM orders WHERE ctid = (SELECT ctid FROM orders WHERE score=9223372036854775806 LIMIT 1);',
    'COMMIT;',
    boundary_cut('2'),
    'BEGIN;',
    'DELETE FROM orders WHERE score=9223372036854775806;',
    'INSERT INTO orders VALUES (7, true, 9223372036854775805);',
    'COMMIT;',
    boundary_cut('3'),
    boundary_cut('wrong-threshold', BOUNDARY_SQL.replace('5805', '5804')),
    'BEGIN;',
    'DELETE FROM orders WHERE score=9223372036854775805;',
    'INSERT INTO orders VALUES (7, true, 9223372036854775806);',
    'COMMIT;',
    boundary_cut('4'),
    'BEGIN;',
    'DELETE FROM orders;',
    'DELETE FROM customers;',
    'COMMIT;',
    boundary_cut('5'),
]
boundary_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(boundary_commands), env=os.environ, text=True, capture_output=True, check=True,
).stdout.splitlines()
assert boundary_pg == BOUNDARY_EXPECTED, boundary_pg
print('joined BIGINT predicate boundary and one-lower control passed')
