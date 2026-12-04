#!/usr/bin/env python3
"""Original ordered integer SUM SQL, full snapshots and wrong-argument controls."""
import os
import subprocess
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SQL = [
    'SELECT COUNT(*) AS n, SUM(s) AS a, SUM(i) AS b, SUM(v) AS c FROM t WHERE enabled',
    'SELECT COUNT(*) AS n, SUM(i) AS a, SUM(i) AS b, SUM(v) AS c FROM t WHERE enabled',
    'SELECT COUNT(v + 1) AS n, SUM(s) AS a, SUM(i) AS b, SUM(v) AS c FROM t WHERE enabled',
    'SELECT COUNT(k + 1) AS n, SUM(s) AS a, SUM(i) AS b, SUM(v) AS c FROM t WHERE enabled',
    'SELECT COUNT(*) AS n, SUM(a.s) AS a, SUM(a.i) AS b, SUM(a.v) AS c FROM t a JOIN r b ON a.k=b.k',
    'SELECT COUNT(*) AS n, SUM(a.i) AS a, SUM(a.i) AS b, SUM(a.v) AS c FROM t a JOIN r b ON a.k=b.k',
]
EXPECTED = [
    '0|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1',
    '1|3,4,7,-10:1|3,7,7,-10:1|2,4,7,-10:1|3,4,7,-10:1|5,17,16,-5:1|5,16,16,-5:1',
    '2|2,2,0,-5:1|2,0,0,-5:1|1,2,0,-5:1|2,2,0,-5:1|3,11,1,-3:1|3,1,1,-3:1',
    '3|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1',
]
def bag(query):
    return "(SELECT n::text || ',' || COALESCE(a::text,'NULL') || ',' || COALESCE(b::text,'NULL') || ',' || COALESCE(c::text,'NULL') || ':1' FROM (" + query + ") AS q)"
def cut(i):
    return "SELECT '"+str(i)+"|' || " + " || '|' || ".join(map(bag, SQL)) + ';'
commands = [
    'CREATE TEMP TABLE t(k bigint,s smallint,i integer,v bigint,enabled boolean);',
    'CREATE TEMP TABLE r(k bigint);', cut(0),
    'DO $$ BEGIN IF (SELECT pg_typeof(count(v + 1))::text FROM t) <> \'bigint\' OR (SELECT pg_typeof(sum(s))::text FROM t) <> \'bigint\' OR (SELECT pg_typeof(sum(i))::text FROM t) <> \'bigint\' OR (SELECT pg_typeof(sum(v))::text FROM t) <> \'numeric\' THEN RAISE EXCEPTION \'unexpected aggregate result type\'; END IF; END $$;',
    'BEGIN;', 'INSERT INTO t VALUES (1,2,7,-5,true),(1,2,7,-5,true),(1,NULL,-7,NULL,true),(1,4,8,3,false),(1,9,1,2,NULL);', 'INSERT INTO r VALUES (1);', 'COMMIT;', cut(1),
    'BEGIN;', 'DELETE FROM t WHERE ctid=(SELECT ctid FROM t WHERE s=2 LIMIT 1);', 'DELETE FROM t WHERE s=4;', 'COMMIT;', cut(2),
    'BEGIN;', 'DELETE FROM t;', 'DELETE FROM r;', 'COMMIT;', cut(3),
]
cargo=['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','ordered_integer_sum_postgres']
assert subprocess.run(cargo+['--','--sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==SQL
engine=subprocess.run(cargo,cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert engine==EXPECTED,(engine,EXPECTED)
pg=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines(); assert pg==EXPECTED,pg
print('ordered integer SUM original SQL and controls passed')

GROUPED_SQL = [
    'SELECT a.k, COUNT(*) AS n, SUM(a.i) AS x, SUM(a.v) AS y FROM t a JOIN r b ON a.k=b.k GROUP BY a.k',
    'SELECT a.k, COUNT(*) AS n, SUM(a.i) AS x, SUM(a.i) AS y FROM t a JOIN r b ON a.k=b.k GROUP BY a.k',
]
GROUPED_EXPECTED = ['0||', '1|1,2,5,2:1|1,2,5,5:1', '2|1,4,-6,-12:1|1,4,-6,-6:1', '3||']
def grouped_bag(query):
    return "COALESCE((SELECT string_agg(k::text || ',' || n::text || ',' || x::text || ',' || y::text || ':1', ';' ORDER BY k) FROM (" + query + ") AS q),'')"
def grouped_cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join(map(grouped_bag, GROUPED_SQL)) + ';'
grouped_commands = [
    'CREATE TEMP TABLE t(k bigint,i integer,v bigint);',
    'CREATE TEMP TABLE r(k bigint);', grouped_cut(0),
    'BEGIN;', 'INSERT INTO t VALUES (1,5,4),(1,NULL,-2);', 'INSERT INTO r VALUES (1);', 'COMMIT;', grouped_cut(1),
    'BEGIN;', 'DELETE FROM t WHERE i=5;', 'INSERT INTO t VALUES (1,-3,-4);', 'INSERT INTO r VALUES (1);', 'COMMIT;', grouped_cut(2),
    'BEGIN;', 'DELETE FROM t;', 'DELETE FROM r;', 'COMMIT;', grouped_cut(3),
]
assert subprocess.run(cargo+['--','--grouped-sql'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()==GROUPED_SQL
engine = subprocess.run(cargo+['--','--grouped'],cwd=ROOT,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert engine == GROUPED_EXPECTED, (engine, GROUPED_EXPECTED)
pg = subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(grouped_commands),env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert pg == GROUPED_EXPECTED, pg
print('grouped simultaneous integer SUM original SQL and wrong-argument control passed')
