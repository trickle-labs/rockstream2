#!/usr/bin/env python3
"""Small original-SQL staged join AVG history; no Rockstream production imports.

Logical order is join -> filter enabled -> lossy projection(region,v,n) ->
filter v+1>0 -> grouped COUNT(n),AVG(v). A disabled BIGINT_MAX row checks the
first filter's masking; a NULL v checks SQL unknown at the second. All weights
are materializable ordinary rows, not the independently supplied M^2 fixture.
"""
import os
import subprocess

INNER = 'SELECT l.region,r.v,r.n FROM l JOIN r ON l.k=r.k WHERE r.enabled'
QUERY = f'SELECT p.region,COUNT(p.n) AS n,AVG(p.v) AS value FROM ({INNER}) p WHERE p.v+1>0 GROUP BY p.region'
WRONG_KEY_INNER = 'SELECT l.region,r.v,r.n FROM l JOIN r ON l.alt=r.k WHERE r.enabled'
WRONG_KEY = f'SELECT p.region,COUNT(p.n) AS n,AVG(p.v) AS value FROM ({WRONG_KEY_INNER}) p WHERE p.v+1>0 GROUP BY p.region'
WRONG_ARG = f'SELECT p.region,COUNT(p.n) AS n,AVG(p.n) AS value FROM ({INNER}) p WHERE p.v+1>0 GROUP BY p.region'

def rendered(query):
    return "COALESCE((SELECT string_agg(region::text||':'||n::text||':'||COALESCE(value::text,'NULL')||':'||COALESCE(scale(value)::text,'NA'),',' ORDER BY region) FROM ("+query+") q),'')"
def cut(i):
    return f"SELECT '{i}|' || " + " || '|' || ".join(rendered(q) for q in [QUERY,WRONG_KEY,WRONG_ARG]) + ';'

commands = [
 'CREATE TEMP TABLE l(id bigint primary key,k bigint,alt bigint,region bigint);',
 'CREATE TEMP TABLE r(id bigint primary key,k bigint,enabled boolean,v bigint,n bigint);',
 'CREATE TEMP TABLE observed_errors(state text);', cut(0),
 'BEGIN; INSERT INTO l VALUES(1,1,99,10);',
 'INSERT INTO r VALUES(11,1,true,1,9),(12,1,true,1,NULL),(13,1,true,NULL,5),(14,1,false,9223372036854775807,7); COMMIT;',cut(1),
 'BEGIN; UPDATE l SET region=20 WHERE id=1; UPDATE r SET v=3 WHERE id=11; COMMIT;',cut(2),
 # PL/pgSQL exception block is a real subtransaction: a failing original query
 # rolls back both preceding changes, then records the caught SQLSTATE.
 "DO $block$ BEGIN BEGIN UPDATE l SET region=30 WHERE id=1; UPDATE r SET enabled=true WHERE id=14; PERFORM * FROM ("+QUERY+") q; RAISE EXCEPTION 'expected overflow did not occur'; EXCEPTION WHEN numeric_value_out_of_range THEN INSERT INTO observed_errors VALUES (SQLSTATE); END; END $block$;",
 "SELECT 'error|'||COALESCE((SELECT string_agg(state,',') FROM observed_errors),'missing');",cut(3),
 'BEGIN; UPDATE l SET region=30 WHERE id=1; UPDATE r SET enabled=true,v=6 WHERE id=14; COMMIT;',cut(4),
 'BEGIN; DELETE FROM l; DELETE FROM r; COMMIT;',cut(5),
 "SELECT pg_typeof(AVG(v))::text||','||pg_typeof(COUNT(n))::text FROM r;",
]
EXPECTED = [
 '0|||',
 '1|10:1:1.00000000000000000000:20||10:1:9.0000000000000000:16',
 '2|20:1:2.0000000000000000:16||20:1:9.0000000000000000:16',
 'error|22003',
 '3|20:1:2.0000000000000000:16||20:1:9.0000000000000000:16',
 '4|30:2:3.3333333333333333:16||30:2:8.0000000000000000:16',
 '5|||',
 'numeric,bigint',
]
result=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True)
actual=result.stdout.splitlines()
assert actual==EXPECTED,(actual,EXPECTED,result.stderr)
assert EXPECTED[1].split('|')[1]!=EXPECTED[1].split('|')[2]
assert EXPECTED[1].split('|')[1]!=EXPECTED[1].split('|')[3]
print('original SQL:',QUERY)
print('wrong-key SQL:',WRONG_KEY)
print('wrong-argument SQL:',WRONG_ARG)
print('\n'.join(actual))
