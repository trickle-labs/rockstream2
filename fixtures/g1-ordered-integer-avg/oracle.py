#!/usr/bin/env python3
"""Independent SQL/Fraction history for ordered signed-integer AVG.

No production implementation imports. The raw expected non-NULL supports and
integer sums are specified independently for each complete cut. PostgreSQL
receives the original SQL and ordinary materializable rows, not huge weights.
"""
from fractions import Fraction
import os
import subprocess

FROM = ' FROM l JOIN r ON l.k=r.k WHERE l.enabled'
GROUP = 'SELECT l.region, COUNT(r.v) AS n, AVG(r.v) AS value' + FROM + ' GROUP BY l.region'
SCALAR = 'SELECT COUNT(r.v) AS n, AVG(r.v) AS value' + FROM
WRONG_ARG = 'SELECT l.region, COUNT(r.other) AS n, AVG(r.other) AS value' + FROM + ' GROUP BY l.region'
WRONG_KEY = 'SELECT l.region, COUNT(r.v) AS n, AVG(r.v) AS value FROM l JOIN r ON l.k=r.alt WHERE l.enabled GROUP BY l.region'
QUERIES = [GROUP, SCALAR, WRONG_ARG, WRONG_KEY]

def leading(n):
    assert n >= 0
    weight = 0
    while n >= 10_000:
        n //= 10_000
        weight += 1
    return weight, n

def avg_integer(total, count):
    if count == 0:
        return 'NULL:NA'
    assert count > 0
    sw, sf = leading(abs(total))
    cw, cf = leading(count)
    scale = min(1000, max(0, 16 - 4 * (sw - cw - int(sf <= cf))))
    value = Fraction(total, count)
    scaled = abs(value.numerator) * 10**scale
    coefficient, remainder = divmod(scaled, value.denominator)
    if remainder * 2 >= value.denominator:
        coefficient += 1
    sign = '-' if value < 0 and coefficient != 0 else ''
    if scale:
        digits = str(coefficient).rjust(scale + 1, '0')
        return f'{sign}{digits[:-scale]}.{digits[-scale:]}:{scale}'
    return f'{sign}{coefficient}:0'

def grouped(rows):
    return ','.join(f'{region}:{count}:{avg_integer(total,count)}' for region,count,total in rows)

def scalar(count,total):
    return f'{count}:{avg_integer(total,count)}'

# Each tuple is (group, count of non-NULL arguments, exact integer sum).
# Branch multiplicities come from physical bag copies and join fanout.
RAW = [
    ([], (0,0), [], []),
    ([(10,4,2),(20,1,-1)], (5,1), [(10,6,40),(20,1,4)], [(10,2,-2)]),
    ([(10,4,2),(20,1,-1)], (5,1), [(10,6,40),(20,1,4)], [(10,2,-2)]),
    ([(10,3,1),(30,2,2)], (5,3), [(10,4,25),(30,2,13)], [(10,1,-2),(30,1,4)]),
    ([], (0,0), [], []),
]
EXPECTED = [f'{cut}|{grouped(g)}|{scalar(*s)}|{grouped(a)}|{grouped(k)}' for cut,(g,s,a,k) in enumerate(RAW)]
assert EXPECTED == [
    '0||0:NULL:NA||',
    '1|10:4:0.50000000000000000000:20,20:1:-1.00000000000000000000:20|5:0.20000000000000000000:20|10:6:6.6666666666666667:16,20:1:4.0000000000000000:16|10:2:-1.00000000000000000000:20',
    '2|10:4:0.50000000000000000000:20,20:1:-1.00000000000000000000:20|5:0.20000000000000000000:20|10:6:6.6666666666666667:16,20:1:4.0000000000000000:16|10:2:-1.00000000000000000000:20',
    '3|10:3:0.33333333333333333333:20,30:2:1.00000000000000000000:20|5:0.60000000000000000000:20|10:4:6.2500000000000000:16,30:2:6.5000000000000000:16|10:1:-2.0000000000000000:16,30:1:4.0000000000000000:16',
    '4||0:NULL:NA||',
]
assert EXPECTED[1].split('|')[1] != EXPECTED[1].split('|')[3]
assert EXPECTED[1].split('|')[1] != EXPECTED[1].split('|')[4]

def group_sql(query):
    return "COALESCE((SELECT string_agg(COALESCE(region::text,'NULL') || ':' || n::text || ':' || COALESCE(value::text,'NULL') || ':' || COALESCE(scale(value)::text,'NA'), ',' ORDER BY region NULLS FIRST) FROM (" + query + ") q),'')"

def scalar_sql(query):
    return "(SELECT n::text || ':' || COALESCE(value::text,'NULL') || ':' || COALESCE(scale(value)::text,'NA') FROM (" + query + ") q)"

def cut(n):
    return "SELECT '" + str(n) + "|' || " + " || '|' || ".join([group_sql(GROUP),scalar_sql(SCALAR),group_sql(WRONG_ARG),group_sql(WRONG_KEY)]) + ';'

def cmp_sql(name, vals):
    exprs=[]
    for ty in ['smallint','integer','bigint','numeric(20,0)']:
        a = f'AVG(v::{ty})'
        exprs.append(f"{a}::text || ':' || scale({a})::text")
    return f"SELECT '{name}|' || " + " || '|' || ".join(exprs) + f' FROM (VALUES {vals}) x(v);'

def wide_sql(name, vals):
    a='AVG(v::bigint)'; b='AVG(v::numeric(20,0))'
    return f"SELECT '{name}|' || {a}::text || ':' || scale({a})::text || '|' || {b}::text || ':' || scale({b})::text FROM (VALUES {vals}) x(v);"

commands = [
    'CREATE TEMP TABLE l(k bigint,region bigint,enabled boolean);',
    'CREATE TEMP TABLE r(k bigint,alt bigint,v integer,other integer);', cut(0),
    'BEGIN; INSERT INTO l VALUES (1,10,true),(1,10,true),(2,20,true),(3,30,false);',
    'INSERT INTO r VALUES (1,9,1,8),(1,9,0,5),(1,9,NULL,7),(2,1,-1,4),(3,3,4,9); COMMIT;',cut(1),
    'BEGIN; COMMIT;',cut(2),
    'BEGIN; DELETE FROM l WHERE ctid=(SELECT ctid FROM l WHERE k=1 LIMIT 1); DELETE FROM l WHERE k IN (2,3);',
    'INSERT INTO l VALUES (2,30,true),(3,30,true); DELETE FROM r WHERE k=2; INSERT INTO r VALUES (2,1,-2,4),(1,9,0,5); COMMIT;', cut(3),
    'BEGIN; DELETE FROM l; DELETE FROM r; COMMIT;',cut(4),
    cmp_sql('one_third','(1),(0),(0)'),
    cmp_sql('five_thirds','(1),(2),(2)'),
    wide_sql('bigint_min',"('-9223372036854775808'::bigint)"),
    wide_sql('bigint_cancel',"('-9223372036854775808'::bigint),('9223372036854775807'::bigint)"),
    "SELECT pg_typeof(AVG(v::smallint))::text || ',' || pg_typeof(AVG(v::integer))::text || ',' || pg_typeof(AVG(v::bigint))::text || ',' || pg_typeof(AVG(v::numeric(20,0)))::text FROM r;",
]
type_expected = [
    'one_third|' + '|'.join([avg_integer(1,3)]*4),
    'five_thirds|' + '|'.join([avg_integer(5,3)]*4),
    'bigint_min|' + '|'.join([avg_integer(-(2**63),1)]*2),
    'bigint_cancel|' + '|'.join([avg_integer(-1,2)]*2),
    'numeric,numeric,numeric,numeric',
]
# Direct AVG/SUM sharing the ordered aggregate state. Each pair is
# (exact integer sum, non-NULL count); the SUM argument is NULL when
# its own support is zero, independently of the AVG(other) support.
DIRECT_QUERIES = [
    'SELECT AVG(v) AS value, SUM(v) AS total FROM d',
    'SELECT AVG(other) AS value, SUM(v) AS total FROM d',
]
DIRECT_RAW = [
    ((0,0),(0,0),None),
    ((2,3),(30,4),2),
    ((2,3),(30,4),2),
    ((0,3),(24,4),0),
    ((0,0),(7,1),None),
    ((0,0),(0,0),None),
]
def direct_part(avg_state, total):
    return avg_integer(*avg_state) + ':' + ('NULL' if total is None else str(total))
DIRECT_EXPECTED = [f'{cut}|{direct_part(a,total)}|{direct_part(b,total)}' for cut,(a,b,total) in enumerate(DIRECT_RAW)]
assert DIRECT_EXPECTED == [
    '0|NULL:NA:NULL|NULL:NA:NULL',
    '1|0.66666666666666666667:20:2|7.5000000000000000:16:2',
    '2|0.66666666666666666667:20:2|7.5000000000000000:16:2',
    '3|0.00000000000000000000:20:0|6.0000000000000000:16:0',
    '4|NULL:NA:NULL|7.0000000000000000:16:NULL',
    '5|NULL:NA:NULL|NULL:NA:NULL',
]
assert DIRECT_EXPECTED[1].split('|')[1] != DIRECT_EXPECTED[1].split('|')[2]
def direct_part_sql(query):
    return "(SELECT COALESCE(value::text,'NULL') || ':' || COALESCE(scale(value)::text,'NA') || ':' || COALESCE(total::text,'NULL') FROM (" + query + ") q)"
def direct_cut(n):
    return "SELECT '" + str(n) + "|' || " + " || '|' || ".join(map(direct_part_sql,DIRECT_QUERIES)) + ';'
commands.extend([
    'CREATE TEMP TABLE d(v integer,other integer);', direct_cut(0),
    'BEGIN; INSERT INTO d VALUES (1,9),(1,9),(0,5),(NULL,7); COMMIT;', direct_cut(1),
    'BEGIN; COMMIT;', direct_cut(2),
    'BEGIN; DELETE FROM d WHERE ctid=(SELECT ctid FROM d WHERE v=1 LIMIT 1); INSERT INTO d VALUES (-1,3); COMMIT;', direct_cut(3),
    'BEGIN; DELETE FROM d WHERE v IS NOT NULL; COMMIT;', direct_cut(4),
    'BEGIN; DELETE FROM d; COMMIT;', direct_cut(5),
    "SELECT pg_typeof(AVG(v))::text || ',' || pg_typeof(SUM(v))::text FROM d;",
])
result=subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'],input='\n'.join(commands),env=os.environ,text=True,capture_output=True,check=True)
actual=result.stdout.splitlines()
assert actual == EXPECTED + type_expected + DIRECT_EXPECTED + ['numeric,bigint'], (actual,EXPECTED+type_expected+DIRECT_EXPECTED+['numeric,bigint'])
print('joined and direct integer AVG original SQL, controls, types and rational cuts passed')
for line in actual: print(line)
