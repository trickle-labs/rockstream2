#!/usr/bin/env python3
"""Independent small UNION-role COUNT/AVG history and original-SQL PostgreSQL oracle.

At each cut, (sum of non-null cents, non-null support) for the *correct*
query is hand-derived from the two logical source roles and join fanout:
  Q(empty)={}; cut 1: {10:(200,2),20:(300,1)};
  empty epoch: unchanged; cut 3: {NULL:(-200,2),10:(400,2)}; drain={}.
The raw history has two physical relations; repeated UNION branches reference
one physical S batch. PostgreSQL uses ordinary rows, not impractical weights.
"""
from fractions import Fraction
import os
import subprocess

BASE = "SELECT k, region, amount, other FROM s WHERE enabled UNION ALL SELECT k, region, amount, other FROM s WHERE k>1"
BASE_QUERIES = [
    f"SELECT u.region, COUNT(u.amount) AS n, AVG(u.amount) AS value FROM ({BASE}) u JOIN t ON u.k=t.k GROUP BY u.region",
    f"SELECT u.region, COUNT(u.other) AS n, AVG(u.other) AS value FROM ({BASE}) u JOIN t ON u.k=t.k GROUP BY u.region",
    "SELECT u.region, COUNT(u.amount) AS n, AVG(u.amount) AS value FROM (SELECT k, region, amount, other FROM s WHERE enabled UNION ALL SELECT k, region, amount, other FROM s WHERE k>2) u JOIN t ON u.k=t.k GROUP BY u.region",
    f"SELECT u.region, COUNT(u.amount) AS n, AVG(u.amount) AS value FROM ({BASE}) u JOIN t ON u.k=t.alt GROUP BY u.region",
]
MULTI_QUERIES = [
    f"SELECT AVG(u.amount) AS value, COUNT(u.region + 1) AS n, SUM(u.amount) AS total FROM ({BASE}) u JOIN t ON u.k=t.k WHERE u.k > 1 GROUP BY u.region",
    f"SELECT AVG(u.amount) AS value, COUNT(u.region + 1) AS n, SUM(u.amount) AS total FROM ({BASE}) u JOIN t ON u.k=t.k WHERE u.k > 2 GROUP BY u.region",
    f"SELECT AVG(u.amount) AS value, COUNT(*) AS n, SUM(u.amount) AS total FROM ({BASE}) u JOIN t ON u.k=t.k WHERE u.k > 1 GROUP BY u.region",
]
if globals().get('INTEGER_INPUT', False):
    MULTI_QUERIES = []
QUERIES = BASE_QUERIES + MULTI_QUERIES
# PostgreSQL numeric AVG output uses observable result scale, recorded separately
# from value. These are literal expectations rather than SQL rewritten from IR.
EXPECTED = [
    '0|||||||',
    '1|10:2:1.00000000000000000000:20,20:1:3.0000000000000000:16|10:2:9.0000000000000000:16,20:3:7.6666666666666667:16|10:2:1.00000000000000000000:20,20:0:NULL:NA|10:2:1.00000000000000000000:20|3.0000000000000000:16:3:3.00:2||3.0000000000000000:16:3:3.00:2',
    '2|10:2:1.00000000000000000000:20,20:1:3.0000000000000000:16|10:2:9.0000000000000000:16,20:3:7.6666666666666667:16|10:2:1.00000000000000000000:20,20:0:NULL:NA|10:2:1.00000000000000000000:20|3.0000000000000000:16:3:3.00:2||3.0000000000000000:16:3:3.00:2',
    '3|NULL:2:-1.00000000000000000000:20,10:2:2.0000000000000000:16|NULL:2:2.0000000000000000:16,10:2:9.0000000000000000:16|NULL:2:-1.00000000000000000000:20,10:2:2.0000000000000000:16|NULL:2:-1.00000000000000000000:20|-1.00000000000000000000:20:0:-2.00:2|-1.00000000000000000000:20:0:-2.00:2|-1.00000000000000000000:20:2:-2.00:2',
    '4|||||||',
]
if globals().get('INTEGER_INPUT', False):
    EXPECTED = ["|".join(line.split("|")[:5]) for line in EXPECTED]
assert Fraction(200, 2 * 100) == 1
assert Fraction(300, 1 * 100) == 3
assert Fraction(-200, 2 * 100) == -1
assert Fraction(400, 2 * 100) == 2
assert Fraction(2300, 3 * 100) == Fraction(23, 3)

def bag(query):
    return "COALESCE((SELECT string_agg(COALESCE(region::text,'NULL') || ':' || n::text || ':' || COALESCE(value::text,'NULL') || ':' || COALESCE(scale(value)::text,'NA'), ',' ORDER BY region NULLS FIRST) FROM (" + query + ") q),'')"

def multi_bag(query):
    return "COALESCE((SELECT string_agg(COALESCE(value::text,'NULL') || ':' || COALESCE(scale(value)::text,'NA') || ':' || n::text || ':' || COALESCE(total::text,'NULL') || ':' || COALESCE(scale(total)::text,'NA'), ',' ORDER BY value NULLS FIRST,n,total) FROM (" + query + ") q),'')"

def cut(n):
    outputs = [*map(bag, BASE_QUERIES), *map(multi_bag, MULTI_QUERIES)]
    return "SELECT '" + str(n) + "|' || " + " || '|' || ".join(outputs) + ";"

commands = [
    'CREATE TEMP TABLE s(k bigint,region bigint,enabled boolean,amount ' + ('integer' if globals().get('INTEGER_INPUT', False) else 'numeric(8,2)') + ',other ' + ('integer' if globals().get('INTEGER_INPUT', False) else 'numeric(8,2)') + ');',
    'CREATE TEMP TABLE t(k bigint,alt bigint);', cut(0),
    'BEGIN;',
    'INSERT INTO s VALUES (1,10,true,1.00,9.00),(1,10,true,1.00,9.00),(2,20,true,NULL,8.00),(2,20,false,3.00,7.00);',
    'INSERT INTO t VALUES (1,9),(2,1);', 'COMMIT;', cut(1),
    'BEGIN; COMMIT;', cut(2),
    'BEGIN;',
    'DELETE FROM s WHERE k=1; DELETE FROM s WHERE k=2 AND enabled=false;',
    'INSERT INTO s VALUES (1,10,true,2.00,9.00),(2,20,false,5.00,7.00),(3,NULL,true,-1.00,2.00);',
    'DELETE FROM t WHERE k=2; INSERT INTO t VALUES (1,9),(3,3);', 'COMMIT;', cut(3),
    'BEGIN; DELETE FROM s; DELETE FROM t; COMMIT;', cut(4),
    "SELECT pg_typeof(AVG(amount))::text FROM s;",
    "SELECT pg_typeof(COUNT(amount))::text FROM s;",
]
result = subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'], input='\n'.join(commands), env=os.environ, text=True, capture_output=True, check=True)
actual = result.stdout.splitlines()
assert actual == EXPECTED + ['numeric', 'bigint'], (actual, EXPECTED + ['numeric', 'bigint'])
assert EXPECTED[1].split('|')[1] != EXPECTED[1].split('|')[2]
assert EXPECTED[1].split('|')[1] != EXPECTED[1].split('|')[3]
assert EXPECTED[1].split('|')[1] != EXPECTED[1].split('|')[4]
if not globals().get('INTEGER_INPUT', False):
    assert EXPECTED[1].split('|')[5] != EXPECTED[1].split('|')[6]
    assert EXPECTED[3].split('|')[5] != EXPECTED[3].split('|')[7]
print('UNION-role COUNT/AVG original SQL, wrong argument/branch/key, empty epoch and type passed')
for line in actual: print(line)
