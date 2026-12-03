#!/usr/bin/env python3
"""Original SQL and physical transactions for staged UNION COUNT."""
import os
import subprocess
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SQL = [
    'SELECT COUNT(u.x+1) AS n FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM s) u WHERE u.enabled',
    'SELECT COUNT(u.x+1) AS n FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM r) u WHERE u.enabled',
    'SELECT COUNT(*) AS n FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM s) u WHERE u.enabled',
    'SELECT COUNT(u.x+1) AS n FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM s) u WHERE u.alt',
    'SELECT u.x, COUNT(u.x+1) AS n FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM s) u WHERE u.enabled GROUP BY u.x',
    'SELECT COUNT(x+1) AS n FROM r WHERE enabled',
]
EXPECTED = ['0|0:1|0:1|0:1|0:1|', '1|4:1|4:1|5:1|1:1|NULL=0:1,1=3:1,2=1:1', '2|4:1|2:1|5:1|1:1|NULL=0:1,1=3:1,2=1:1', '3|3:1|2:1|3:1|0:1|1=3:1', '4|0:1|0:1|0:1|0:1|']
def scalar(q):
    return "(SELECT n::text || ':1' FROM (" + q + ") z)"
def grouped(q):
    return "COALESCE((SELECT string_agg(COALESCE(x::text,'NULL') || '=' || n::text || ':1', ',' ORDER BY x NULLS FIRST) FROM (" + q + ") z),'')"
def cut(i):
    return "SELECT '" + str(i) + "|' || " + " || '|' || ".join([*(scalar(q) for q in SQL[:4]), grouped(SQL[4])]) + ';'
commands = ['CREATE TEMP TABLE r(x bigint,enabled boolean,alt boolean);', 'CREATE TEMP TABLE s(x bigint,enabled boolean,alt boolean);', cut(0),
'BEGIN;', 'INSERT INTO r VALUES (1,true,false),(1,true,false),(9,false,true),(NULL,true,false),(7,NULL,false);', 'INSERT INTO s VALUES (1,true,false),(2,true,false);', 'COMMIT;', cut(1), "SELECT 'branch|' || " + scalar(SQL[5]) + ';',
'BEGIN;', 'DELETE FROM r WHERE ctid=(SELECT ctid FROM r WHERE x=1 LIMIT 1);', 'INSERT INTO s VALUES (1,true,false);', 'COMMIT;', cut(2),
'BEGIN;', 'DELETE FROM r WHERE x=9 OR x=7 OR x IS NULL;', 'DELETE FROM s WHERE x=2;', 'COMMIT;', cut(3),
'BEGIN;', 'DELETE FROM r; DELETE FROM s;', 'COMMIT;', cut(4)]
cargo = ['cargo', 'run', '--quiet', '--locked', '--offline', '-p', 'g1-verify', '--example', 'staged_union_count_sql_independent']
assert subprocess.run(cargo + ['--', '--sql'], cwd=ROOT, env=os.environ, text=True, capture_output=True, check=True).stdout.splitlines() == SQL
engine = subprocess.run(cargo, cwd=ROOT, env=os.environ, text=True, capture_output=True, check=True).stdout.splitlines()
assert engine == EXPECTED, (engine, EXPECTED)
pg = subprocess.run(['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'], input='\n'.join(commands), env=os.environ, text=True, capture_output=True, check=True).stdout.splitlines()
assert pg == EXPECTED[:2] + ['branch|2:1'] + EXPECTED[2:], pg
print('staged UNION COUNT original SQL, transactions and controls passed')
