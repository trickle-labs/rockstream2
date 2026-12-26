#!/usr/bin/env python3
"""Original SQL transaction transcript for post-join filtered DECIMAL SUM."""
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SQL = [
    'SELECT l.g, SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k WHERE l.flag + 1 > r.threshold GROUP BY l.g',
    'SELECT SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k WHERE l.flag + 1 > r.threshold',
    'SELECT l.g, SUM(r.other) AS total FROM left_items l JOIN right_items r ON l.k = r.k WHERE l.flag + 1 > r.threshold GROUP BY l.g',
    'SELECT l.g, SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k GROUP BY l.g',
]
EXPECTED = [
    '0||NULL||',
    '1|10:5.00|5.00|10:34.00|10:5.00,20:3.00,30:4.00',
    '2|10:5.00,50:NULL|5.00|10:34.00,50:5.00|10:5.00,20:3.00,30:4.00,50:NULL',
    '3|10:NULL,50:NULL|NULL|10:16.00,50:5.00|10:NULL,20:3.00,30:4.00,50:NULL',
    '4||NULL||',
    '5|10:0.00|0.00|10:0.00|10:0.00',
    '6|10:0.00|0.00|10:0.00|10:0.00,20:2.00',
    '7|10:1.00,20:2.00|3.00|10:0.00,20:3.00|10:1.00,20:2.00',
    '8|10:2.00|2.00|10:0.00|10:2.00',
    '9||NULL||',
]
def cut(i):
    grouped = lambda query: "COALESCE((SELECT string_agg(g::text || ':' || COALESCE(total::text,'NULL'), ',' ORDER BY g) FROM (" + query + ") q),'')"
    return "SELECT '" + str(i) + "|' || " + grouped(SQL[0]) + " || '|' || COALESCE((" + SQL[1] + ")::text,'NULL') || '|' || " + grouped(SQL[2]) + " || '|' || " + grouped(SQL[3]) + ";"
commands = [
    'CREATE TEMP TABLE left_items (k bigint, g bigint, flag bigint);',
    'CREATE TEMP TABLE right_items (k bigint, amount numeric(8,2), threshold bigint, other numeric(8,2));',
    cut(0),
    'BEGIN;', 'INSERT INTO left_items VALUES (1,10,2),(1,10,2),(2,20,NULL),(3,30,0);',
    'INSERT INTO right_items VALUES (1,2.50,1,9.00),(1,NULL,0,8.00),(2,3.00,0,7.00),(3,4.00,1,6.00);', 'COMMIT;', cut(1),
    'BEGIN;', 'INSERT INTO left_items VALUES (5,50,2);', 'INSERT INTO right_items VALUES (5,NULL,0,5.00);', 'COMMIT;', cut(2),
    'BEGIN;', 'DELETE FROM right_items WHERE k=1 AND amount=2.50;', 'COMMIT;', cut(3),
    'BEGIN;', 'DELETE FROM left_items; DELETE FROM right_items;', 'COMMIT;', cut(4),
    'BEGIN;',
    'INSERT INTO left_items VALUES (1,10,9223372036854775806),(1,10,9223372036854775806);',
    'INSERT INTO right_items VALUES (1,1.00,9223372036854775806,0),(1,-1.00,9223372036854775806,0),(2,2.00,9223372036854775807,3);',
    'COMMIT;', cut(5),
    'BEGIN;', 'UPDATE left_items SET k=2,g=20 WHERE ctid=(SELECT ctid FROM left_items WHERE k=1 LIMIT 1);',
    'COMMIT;', cut(6),
    'BEGIN;', 'DELETE FROM right_items WHERE amount=-1.00;',
    'UPDATE right_items SET threshold=9223372036854775806 WHERE k=2;', 'COMMIT;', cut(7),
    'BEGIN;', 'UPDATE left_items SET k=1,g=10 WHERE k=2;', 'COMMIT;', cut(8),
    'BEGIN;', 'DELETE FROM left_items; DELETE FROM right_items;', 'COMMIT;', cut(9),
    "SELECT pg_typeof((" + SQL[1] + "))::text;",
]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','postjoin_sum_sql_independent']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert pg==EXPECTED+['numeric'],(pg,EXPECTED)
print('original SQL grouped/scalar cuts, controls and PostgreSQL type match')

# Joined BIGINT expression SUM uses original SQL and independent snapshots.
EXPR_SQL = [
    'SELECT l.k, SUM(r.v+1) AS total FROM l JOIN r ON l.k=r.k GROUP BY l.k',
    'SELECT l.k, SUM(r.other+1) AS total FROM l JOIN r ON l.k=r.k GROUP BY l.k',
    'SELECT l.k, SUM(r.v+1) AS total FROM l JOIN r ON l.k=r.alt GROUP BY l.k',
]
EXPR_EXPECTED = ['0|||', '1|1:12|1:58|1:10', '2|1:3,2:4|1:19,2:5|1:5', '3|||']
def expr_bag(query):
    return "COALESCE((SELECT string_agg(k::text || ':' || COALESCE(total::text,'NULL'), ',' ORDER BY k) FROM (" + query + ") q),'')"
def expr_cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join(map(expr_bag, EXPR_SQL)) + ';'
expr_commands = [
    'CREATE TEMP TABLE l(k bigint); CREATE TEMP TABLE r(k bigint, alt bigint, v bigint, other bigint);', expr_cut(0),
    'BEGIN; INSERT INTO l VALUES (1),(1); INSERT INTO r VALUES (1,8,2,9),(1,8,2,9),(1,8,NULL,8),(9,1,4,7); COMMIT;', expr_cut(1),
    'BEGIN; DELETE FROM l WHERE ctid=(SELECT ctid FROM l WHERE k=1 LIMIT 1); INSERT INTO l VALUES (2); DELETE FROM r WHERE ctid=(SELECT ctid FROM r WHERE k=1 AND v=2 LIMIT 1); INSERT INTO r VALUES (2,9,3,4); COMMIT;', expr_cut(2),
    'BEGIN; DELETE FROM l; DELETE FROM r; COMMIT;', expr_cut(3),
    "SELECT pg_typeof(SUM(v+1))::text FROM r;",
]
expr_cargo = ['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','joined_sum_expression_postgres']
assert subprocess.run(expr_cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==EXPR_SQL
expr_engine = subprocess.run(expr_cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert expr_engine == EXPR_EXPECTED, (expr_engine,EXPR_EXPECTED)
expr_pg = subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(expr_commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert expr_pg == EXPR_EXPECTED+['numeric'], (expr_pg,EXPR_EXPECTED)
print('joined SUM(expression) original SQL, wrong argument/key and PostgreSQL type match')
