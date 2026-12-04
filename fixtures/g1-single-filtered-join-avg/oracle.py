#!/usr/bin/env python3
"""Independent PostgreSQL cuts for singleton filtered joined BIGINT AVG.

Only small materializable rows are used. Query is grouped; an all-NULL matched
argument preserves the group with NULL AVG. The caught overflow runs in a real
PL/pgSQL subtransaction, so both proposed writes roll back before corrected
transaction retry. No Rockstream production imports or engine-parity claim.
"""
import os
import subprocess

QUERY = 'SELECT l.region,AVG(r.v) AS value FROM l JOIN r ON l.k=r.k WHERE l.flag+1>0 GROUP BY l.region'
WRONG_ARG = 'SELECT l.region,AVG(r.other) AS value FROM l JOIN r ON l.k=r.k WHERE l.flag+1>0 GROUP BY l.region'
WRONG_KEY = 'SELECT l.region,AVG(r.v) AS value FROM l JOIN r ON l.alt=r.k WHERE l.flag+1>0 GROUP BY l.region'
QUERIES = [QUERY, WRONG_ARG, WRONG_KEY]
def bag(query):
    return "COALESCE((SELECT string_agg(region::text||':'||COALESCE(value::text,'NULL')||':'||COALESCE(scale(value)::text,'NA'),',' ORDER BY region) FROM (" + query + ") q),'')"
def cut(n):
    return "SELECT '" + str(n) + "|' || " + " || '|' || ".join(bag(q) for q in QUERIES) + ';'
commands = [
    'CREATE TEMP TABLE l(id bigint primary key,k bigint,alt bigint,region bigint,flag bigint);',
    'CREATE TEMP TABLE r(id bigint primary key,k bigint,v bigint,other bigint);',
    'CREATE TEMP TABLE observed_errors(state text);',cut(0),
    'BEGIN; INSERT INTO l VALUES(1,1,99,10,1); INSERT INTO r VALUES(10,1,NULL,7),(90,99,100,42); COMMIT;',cut(1),
    'BEGIN; INSERT INTO r VALUES(11,1,3,9),(12,1,3,9); COMMIT;',cut(2),
    'BEGIN; UPDATE l SET region=20 WHERE id=1; UPDATE r SET v=5 WHERE id=11; COMMIT;',cut(3),
    "DO $block$ BEGIN BEGIN UPDATE l SET region=30,flag=9223372036854775807 WHERE id=1; UPDATE r SET v=7 WHERE id=11; PERFORM * FROM ("+QUERY+") q; RAISE EXCEPTION 'expected overflow did not occur'; EXCEPTION WHEN numeric_value_out_of_range THEN INSERT INTO observed_errors VALUES(SQLSTATE); END; END $block$;",
    "SELECT 'error|'||COALESCE((SELECT string_agg(state,',') FROM observed_errors),'missing');",cut(4),
    'BEGIN; UPDATE l SET region=30,flag=2 WHERE id=1; UPDATE r SET v=7 WHERE id=11; COMMIT;',cut(5),
    'BEGIN; DELETE FROM l; DELETE FROM r; COMMIT;',cut(6),
    "SELECT pg_typeof(AVG(v))::text FROM r;",
]
EXPECTED = [
    '0|||',
    '1|10:NULL:NA|10:7.0000000000000000:16|10:100.0000000000000000:16',
    '2|10:3.0000000000000000:16|10:8.3333333333333333:16|10:100.0000000000000000:16',
    '3|20:4.0000000000000000:16|20:8.3333333333333333:16|20:100.0000000000000000:16',
    'error|22003',
    '4|20:4.0000000000000000:16|20:8.3333333333333333:16|20:100.0000000000000000:16',
    '5|30:5.0000000000000000:16|30:8.3333333333333333:16|30:100.0000000000000000:16',
    '6|||',
    'numeric',
]
result = subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True)
actual = result.stdout.splitlines()
assert actual == EXPECTED, (actual, EXPECTED, result.stderr)
assert EXPECTED[1].split('|')[1] != EXPECTED[1].split('|')[2]
assert EXPECTED[2].split('|')[1] != EXPECTED[2].split('|')[3]
print('query:', QUERY)
print('wrong-argument SQL:', WRONG_ARG)
print('wrong-key SQL:', WRONG_KEY)
print('\n'.join(actual))
