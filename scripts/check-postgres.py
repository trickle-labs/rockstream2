#!/usr/bin/env python3
"""Replay the frozen transaction log into PostgreSQL and compare exact cuts."""
import csv
import os
from pathlib import Path
import subprocess

root = Path(__file__).resolve().parent.parent

def rows(name):
    with (root / 'fixtures' / 'w1g' / name).open(newline='') as f:
        return list(csv.reader(line for line in f if not line.startswith('#')))

transactions = rows('transactions.csv')
expected = rows('expected.csv')
for row in transactions:
    if len(row) != 6 or int(row[0]) not in range(4):
        raise ValueError('invalid fixture epoch')
for row in expected:
    if len(row) != 4 or row[1] not in ('North', 'South'):
        raise ValueError('invalid expected region')
    if int(row[0]) not in range(5):
        raise ValueError('invalid expected cut')
w1_tables = ['CREATE TEMP TABLE customers (customer_id bigint primary key, region text COLLATE "C" NOT NULL);',
       'CREATE TEMP TABLE orders (order_id bigint primary key, customer_id bigint NOT NULL, amount numeric(18,2) NOT NULL);']
sql = list(w1_tables)
query = (root / 'fixtures' / 'w1g' / 'query.sql').read_text().strip().removesuffix(';')
# Retain #275's W1-specific wrong-key control on the original SQL.
wrong_key = query.replace('c.customer_id = o.customer_id', 'c.customer_id = o.order_id')
if wrong_key == query:
    raise ValueError('W1-G wrong-key control did not change the query')

def check(cut):
    values = [f"('{r[1]}', {int(r[2])}::bigint, {int(r[3])}::numeric / 100)" for r in expected if int(r[0]) == cut]
    want = 'VALUES ' + ','.join(values) if values else 'SELECT NULL::text, NULL::bigint, NULL::numeric WHERE false'
    sql.append(f"DO $$ BEGIN IF EXISTS (({query}) EXCEPT ALL ({want})) OR EXISTS (({want}) EXCEPT ALL ({query})) THEN RAISE EXCEPTION 'W1-G cut {cut} mismatch'; END IF; END $$;")
    if cut == 1:
        sql.append(f"DO $$ BEGIN IF NOT EXISTS (({query}) EXCEPT ALL ({wrong_key})) AND NOT EXISTS (({wrong_key}) EXCEPT ALL ({query})) THEN RAISE EXCEPTION 'W1-G wrong-key control did not differ'; END IF; END $$;")

    sql.append(f"""SELECT '{cut}|' || COALESCE(string_agg(
        region || ':' || order_count::text || ':' || (revenue * 100)::bigint::text,
        ',' ORDER BY region COLLATE "C"), '') FROM ({query}) AS result_rows;""")

check(0)
for epoch in range(4):
    sql.append('BEGIN;')
    for e, table, weight, identifier, value, cents in transactions:
        if int(e) != epoch:
            continue
        identifier = int(identifier)
        if table == 'customer':
            if value not in ('North', 'South'):
                raise ValueError('invalid fixture region')
            predicate = f"customer_id={identifier} AND region='{value}'"
            vals = f"{identifier}, '{value}'"
            target = 'customers'
        else:
            if table != 'order':
                raise ValueError('invalid fixture table')
            predicate = f'order_id={identifier} AND customer_id={int(value)} AND amount={int(cents)}::numeric/100'
            vals = f'{identifier}, {int(value)}, {int(cents)}::numeric/100'
            target = 'orders'
        if weight == '1':
            sql.append(f'INSERT INTO {target} VALUES ({vals});')
        else:
            if weight != '-1':
                raise ValueError('invalid fixture weight')
            sql.append(f"DO $$ BEGIN DELETE FROM {target} WHERE {predicate}; IF NOT FOUND THEN RAISE EXCEPTION 'missing preimage'; END IF; END $$;")
    sql.append('COMMIT;')
    check(epoch + 1)
sql.append("DO $$ BEGIN IF (SELECT count(*) FROM orders) <> 0 THEN RAISE EXCEPTION 'empty COUNT mismatch'; END IF; END $$;")
sql.append('''
DO $$ BEGIN
  IF (1.25::numeric(3,2))::numeric(2,1) <> 1.3 OR
     (-1.25::numeric(3,2))::numeric(2,1) <> -1.3 OR
     (1.24::numeric(3,2))::numeric(2,1) <> 1.2 OR
     (-1.24::numeric(3,2))::numeric(2,1) <> -1.2 OR
     (9.94::numeric(3,2))::numeric(2,1) <> 9.9 OR
     (9::numeric(2,0))::numeric(3,2) <> 9.00 OR
     (1e-1000::numeric(1,1000))::numeric(1,-1000) <> 0 OR
     (0::numeric(1,-1000))::numeric(1,1000) <> 0 OR
     (0.5::numeric(38,38))::numeric(1,0) <> 1 OR
     (-0.5::numeric(38,38))::numeric(1,0) <> -1 OR
     (1e-39::numeric(38,39))::numeric(1,0) <> 0 OR
     (150::numeric(2,-1))::numeric(2,-2) <> 200 OR
     (-150::numeric(2,-1))::numeric(2,-2) <> -200 OR
     (0.00010::numeric(2,5))::numeric(1,4) <> 0.0001
  THEN RAISE EXCEPTION 'decimal cast rounding mismatch'; END IF;
  BEGIN
    PERFORM (9.95::numeric(3,2))::numeric(2,1);
    RAISE EXCEPTION 'decimal cast must overflow';
  EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END;
  BEGIN
    PERFORM (1e1000::numeric(1,-1000))::numeric(38,1000);
    RAISE EXCEPTION 'decimal cast across extreme scales must overflow';
  EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END;
END $$;
''')
w1_postgres = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(sql), text=True, stdout=subprocess.PIPE, check=True, env=os.environ,
).stdout.splitlines()
w1_general = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'w1g'],
    cwd=root, text=True, stdout=subprocess.PIPE, check=True, env=os.environ,
).stdout.splitlines()
if len(w1_postgres) != 5 or w1_general != w1_postgres:
    raise AssertionError(f'W1-G complete cuts differ: G1={w1_general!r}, PostgreSQL={w1_postgres!r}')
print('PostgreSQL original W1-G SQL matches all five G1 and frozen cuts')

# W5, single writer. Capture the actual row images from PostgreSQL 18 DML.
# Buffer until psql has committed all four transactions. No slot or WAL feedback.
def check_repeated_changes():
    customer = """RETURNING pg_current_xact_id(), 'customer',
        old.customer_id, old.region, NULL, new.customer_id, new.region, NULL;"""
    order = """RETURNING pg_current_xact_id(), 'order',
        old.order_id, old.customer_id, (old.amount*100)::bigint,
        new.order_id, new.customer_id, (new.amount*100)::bigint;"""
    seed = f"""
        INSERT INTO customers VALUES (1,'North'),(2,'South') {customer}
        INSERT INTO orders VALUES (101,1,10),(102,1,20),(103,2,7) {order}"""
    forward = f"""
        UPDATE customers SET region='South' WHERE customer_id=1 {customer}
        UPDATE orders SET amount=25 WHERE order_id=102 {order}
        DELETE FROM orders WHERE order_id=103 {order}
        INSERT INTO orders VALUES (104,2,4) {order}"""
    reverse = f"""
        UPDATE customers SET region='North' WHERE customer_id=1 {customer}
        UPDATE orders SET amount=20 WHERE order_id=102 {order}
        DELETE FROM orders WHERE order_id=104 {order}
        INSERT INTO orders VALUES (103,2,7) {order}"""
    capture = list(w1_tables)
    for statement in (seed, forward, reverse, forward):
        capture.extend(['BEGIN;', statement, 'COMMIT;', f"""
            SELECT 'cut', string_agg(region || ':' || order_count::text || ':' ||
                (revenue*100)::bigint::text, ',' ORDER BY region COLLATE "C")
            FROM ({query}) AS results;"""])
    output = subprocess.run(
        ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
        input='\n'.join(capture), text=True, stdout=subprocess.PIPE, check=True, timeout=30,
    ).stdout.splitlines()
    if len(output) != 21:
        raise AssertionError('expected 17 PostgreSQL mutations and four result bags')

    images = []
    xids = set()
    records = iter(output)
    for epoch, count in enumerate((5, 4, 4, 4)):
        transaction = set()
        for _ in range(count):
            xid, table, old_id, old_value, old_cents, new_id, new_value, new_cents = next(records).split('|')
            transaction.add(int(xid))
            if old_id:
                images.append(f'{epoch},{table},-1,{old_id},{old_value},{old_cents}')
            if new_id:
                images.append(f'{epoch},{table},1,{new_id},{new_value},{new_cents}')
        if len(transaction) != 1 or transaction & xids:
            raise AssertionError(f'wrong transaction boundary at W5 ordinal {epoch}')
        xids.update(transaction)
        expected_bag = w1_postgres[1 + epoch % 2].split('|', 1)[1]
        if next(records) != f'cut|{expected_bag}':
            raise AssertionError(f'PostgreSQL W5 result mismatch at ordinal {epoch}')

    result = subprocess.run(
        ['cargo', 'test', '--locked', '-p', 'rock-runtime', '--test', 'w1g_fused_isolated',
         '--', '--ignored', '--exact', 'continuations::postgres_repeated_changes', '--nocapture'],
        cwd=root, env=dict(os.environ, ROCKSTREAM_W5_IMAGES='\n'.join(images)),
        text=True, stdout=subprocess.PIPE,
    )
    print(result.stdout, end='')
    result.check_returncode()
    if 'W5 verified four committed cuts and replay' not in result.stdout:
        raise AssertionError('W5 runtime replay did not complete')

check_repeated_changes()

# Same-source typed UNION ALL reference compared with original SQL.
union_query = 'SELECT a AS v FROM union_items UNION ALL SELECT b AS v FROM union_items'
union_wrong = 'SELECT a AS v FROM union_items UNION ALL SELECT a AS v FROM union_items'
union_count_query = f'SELECT COUNT(u.v) FROM ({union_query}) AS u'
union_count_wrong = f'SELECT COUNT(*) FROM ({union_query}) AS u'
def union_cut(label, query):
    return f"SELECT '{label}|' || COALESCE(string_agg(COALESCE(v::text, 'NULL') || ':' || n::text, ',' ORDER BY v NULLS FIRST), '') FROM (SELECT v, count(*) AS n FROM ({query}) AS u GROUP BY v) AS bag;"
def union_count_cut(label, query):
    return f"SELECT '{label}|' || n::text FROM ({query}) AS result(n);"
union_commands = [
    'CREATE TEMP TABLE union_items (a bigint, b bigint);', union_cut('0', union_query),
    'INSERT INTO union_items VALUES (1,NULL),(1,NULL),(2,5);',
    union_cut('1', union_query), union_cut('wrong', union_wrong),
    'DELETE FROM union_items WHERE ctid IN (SELECT ctid FROM union_items WHERE a=1 LIMIT 1);',
    'DELETE FROM union_items WHERE a=2; INSERT INTO union_items VALUES (3,7);',
    union_cut('2', union_query), 'DELETE FROM union_items;', union_cut('3', union_query),
    union_count_cut('c0', union_count_query),
    'INSERT INTO union_items VALUES (1,NULL),(1,NULL),(2,5);',
    union_count_cut('c1', union_count_query), union_count_cut('cwrong', union_count_wrong),
    'DELETE FROM union_items WHERE ctid IN (SELECT ctid FROM union_items WHERE a=1 LIMIT 1);',
    'DELETE FROM union_items WHERE a=2; INSERT INTO union_items VALUES (3,7);',
    union_count_cut('c2', union_count_query), 'DELETE FROM union_items;',
    union_count_cut('c3', union_count_query),
]
union_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(union_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
union_ref = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'union_all_reference'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(union_pg) != 10 or union_ref != union_pg[:2] + union_pg[3:5]
        or union_pg[1][2:] == union_pg[2][6:]):
    raise AssertionError(f'UNION ALL cuts or wrong-branch control failed: reference={union_ref!r}, postgres={union_pg!r}')
print('PostgreSQL same-source UNION ALL reference cuts and wrong-branch control passed')
union_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'union_all_sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if union_sql != union_pg or union_pg[6][3:] == union_pg[7][7:]:
    raise AssertionError(f'SQL-bound UNION/COUNT cuts or negative control failed: engine={union_sql!r}, postgres={union_pg!r}')
print('PostgreSQL SQL-bound UNION ALL and COUNT complete cuts and negative controls passed')
# Distinct physical sources, nullable widening and independent wrong-column controls.
distinct_union = 'SELECT x.a AS v FROM left_items x UNION ALL SELECT y.b FROM right_items y'
distinct_wrong = 'SELECT x.a AS v FROM left_items x UNION ALL SELECT y.other FROM right_items y'
distinct_count = f'SELECT COUNT(u.v) FROM ({distinct_union}) AS u'
distinct_count_wrong = f'SELECT COUNT(*) FROM ({distinct_union}) AS u'
distinct_commands = [
    'CREATE TEMP TABLE left_items (a bigint NOT NULL, other bigint NOT NULL);',
    'CREATE TEMP TABLE right_items (b bigint, other bigint NOT NULL);',
    union_cut('0', distinct_union), union_count_cut('c0', distinct_count),
    'INSERT INTO left_items VALUES (1,9),(1,9),(2,8); INSERT INTO right_items VALUES (NULL,7),(2,6);',
    union_cut('1', distinct_union), union_count_cut('c1', distinct_count),
    union_cut('wrong', distinct_wrong), union_count_cut('cwrong', distinct_count_wrong),
    'DELETE FROM left_items WHERE ctid IN (SELECT ctid FROM left_items WHERE a=1 LIMIT 1);',
    'INSERT INTO left_items VALUES (3,9); DELETE FROM right_items WHERE b IS NULL; INSERT INTO right_items VALUES (3,7);',
    union_cut('2', distinct_union), union_count_cut('c2', distinct_count),
    'DELETE FROM left_items; DELETE FROM right_items;',
    union_cut('3', distinct_union), union_count_cut('c3', distinct_count),
]
distinct_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(distinct_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
distinct_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'union_distinct_sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(distinct_pg) != 10:
    raise AssertionError(f'distinct UNION unexpected PostgreSQL cuts: {distinct_pg!r}')
distinct_ordered = [distinct_pg[i] for i in (0, 2, 4, 6, 8, 1, 3, 5, 7, 9)]
if (distinct_sql != distinct_ordered or distinct_ordered[1][2:] == distinct_ordered[2][6:]
        or distinct_ordered[6][3:] == distinct_ordered[7][7:]):
    raise AssertionError(f'distinct SQL-bound UNION/COUNT mismatch: engine={distinct_sql!r}, postgres={distinct_ordered!r}')
print('PostgreSQL distinct-source SQL UNION ALL and COUNT cuts and negative controls passed')
# Typed joined DECIMAL SUM reference compared with independently evaluated SQL.
join_sum_query = 'SELECT l.g, SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k GROUP BY l.g'
join_sum_wrong = 'SELECT l.g, SUM(r.other) AS total FROM left_items l JOIN right_items r ON l.k = r.k GROUP BY l.g'
def join_sum_cut(label, query):
    return f"SELECT '{label}|' || COALESCE(string_agg(g::text || ':' || COALESCE((total * 100)::bigint::text, 'NULL'), ',' ORDER BY g), '') FROM ({query}) AS q;"
join_sum_commands = [
    'CREATE TEMP TABLE left_items (k bigint, g bigint);',
    'CREATE TEMP TABLE right_items (k bigint, amount numeric(18,2), other numeric(18,2));',
    join_sum_cut('0', join_sum_query),
    'INSERT INTO left_items VALUES (1,10),(1,10),(2,20),(3,40);',
    'INSERT INTO right_items VALUES (1,2.50,9.00),(1,NULL,8.00),(2,5.00,7.00),(3,NULL,6.00);',
    join_sum_cut('1', join_sum_query), join_sum_cut('wrong', join_sum_wrong),
    'UPDATE left_items SET g=30 WHERE k=1;',
    'UPDATE right_items SET amount=-1.25 WHERE k=1 AND amount IS NOT NULL;',
    join_sum_cut('2', join_sum_query),
    'DELETE FROM left_items; DELETE FROM right_items;', join_sum_cut('3', join_sum_query),
]
join_sum_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(join_sum_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
join_sum_ref = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_sum_reference'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(join_sum_pg) != 5 or join_sum_ref != join_sum_pg[:2] + join_sum_pg[3:]
        or join_sum_pg[1][2:] == join_sum_pg[2][6:]):
    raise AssertionError(f'joined SUM cuts or wrong-column control failed: reference={join_sum_ref!r}, postgres={join_sum_pg!r}')
print('PostgreSQL original joined DECIMAL SUM reference cuts and wrong-column control passed')

# Compare SQL-bound incremental SUM cuts against independent original SQL. Each
# two-source cut is one PostgreSQL transaction; this does not test concurrency.
join_sum_global = 'SELECT SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k'
join_sum_projected = 'SELECT SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k GROUP BY l.g'
def sql_sum_grouped(label, query):
    return f"SELECT '{label}|grouped|' || COALESCE(string_agg(g::text || ':' || COALESCE(total::text,'NULL'), ',' ORDER BY g), '') FROM ({query}) x;"
def sql_sum_global(label):
    return f"SELECT '{label}|ungrouped|' || COALESCE(total::text,'NULL') FROM ({join_sum_global}) x;"
def sql_sum_projected(label):
    return f"SELECT '{label}|projected|' || COALESCE(string_agg(v || ':' || n::text, ',' ORDER BY v COLLATE \"C\"), '') FROM (SELECT COALESCE(total::text,'NULL') v, count(*) n FROM ({join_sum_projected}) x GROUP BY total) y;"
def sql_sum_cut(label):
    return [sql_sum_grouped(label, join_sum_query), sql_sum_global(label), sql_sum_projected(label)]
sql_sum_commands = [
    'CREATE TEMP TABLE left_items (k bigint, g bigint);',
    'CREATE TEMP TABLE right_items (k bigint, amount numeric(18,2), other numeric(18,2));',
    *sql_sum_cut('0'),
    'BEGIN;',
    'INSERT INTO left_items VALUES (1,10),(1,10),(2,20),(3,40);',
    'INSERT INTO right_items VALUES (1,2.50,9.00),(1,NULL,8.00),(2,5.00,7.00),(3,NULL,6.00);',
    'COMMIT;', *sql_sum_cut('1'), sql_sum_grouped('wrong', join_sum_wrong),
    'BEGIN;', 'UPDATE left_items SET g=30 WHERE k=1;',
    'UPDATE right_items SET amount=-1.25 WHERE k=1 AND amount IS NOT NULL;',
    'COMMIT;', *sql_sum_cut('2'),
    'BEGIN;', 'DELETE FROM left_items; DELETE FROM right_items;', 'COMMIT;', *sql_sum_cut('3'),
    'BEGIN;', 'INSERT INTO left_items VALUES (5,50);',
    'INSERT INTO right_items VALUES (5,0.00,1.00),(5,NULL,2.00);', 'COMMIT;',
    sql_sum_grouped('zero', join_sum_query),
    'DELETE FROM right_items WHERE k=5 AND amount=0.00;', sql_sum_grouped('null', join_sum_query),
    'BEGIN;', 'DELETE FROM left_items WHERE k=5; DELETE FROM right_items WHERE k=5;', 'COMMIT;',
    sql_sum_grouped('absent', join_sum_query),
]
sql_sum_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(sql_sum_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
sql_sum_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_sum_sql_postgres'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(sql_sum_pg) != 16 or sql_sum_engine[:16] != sql_sum_pg or sql_sum_pg[3].split('|', 2)[2] == sql_sum_pg[6].split('|', 2)[2]:
    raise AssertionError(f'SQL-bound joined SUM cuts or wrong-column control failed: engine={sql_sum_engine!r}, postgres={sql_sum_pg!r}')
print('PostgreSQL original SQL-bound joined SUM cuts and wrong-column control passed')

# Extreme declared scales remain exact through original SQL and the SQL-bound engine.
extreme_grouped = 'SELECT l.g, SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k GROUP BY l.g'
extreme_global = 'SELECT SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k'
extreme_wrong = 'SELECT l.g, SUM(r.other) AS total FROM left_items l JOIN right_items r ON l.k = r.k GROUP BY l.g'
def visible_numeric(value):
    return (f"CASE WHEN {value} IS NULL THEN 'NULL' ELSE "
            f"scale({value})::text || ':' || ({value})::text END")
def extreme_cut(scale, cut, wrong=False):
    grouped_query = extreme_wrong if wrong else extreme_grouped
    return (f"SELECT 'extreme|{scale}|{cut}|grouped=' || COALESCE((SELECT string_agg(g::text || ':' || {visible_numeric('total')}, ',' ORDER BY g) FROM ({grouped_query}) q), '') "
            f"|| '|global=' || COALESCE((SELECT {visible_numeric('total')} FROM ({extreme_global}) q), 'NULL');")
extreme_commands = []
for scale in (-1000, 1000):
    pos = f'2e{-scale}'
    neg = f'-3e{-scale}'
    decoy = f'7e{-scale}'
    extreme_commands.extend([
        f'CREATE TEMP TABLE left_items (k bigint, g bigint);',
        f'CREATE TEMP TABLE right_items (k bigint, amount numeric(38,{scale}), other numeric(38,{scale}));',
        extreme_cut(scale, 0),
        'BEGIN;', 'INSERT INTO left_items VALUES (1,9);',
        f'INSERT INTO right_items VALUES (1,{pos},{decoy});', 'COMMIT;', extreme_cut(scale, 1),
        extreme_cut(scale, 1, wrong=True),
        'BEGIN;', f'DELETE FROM right_items WHERE k=1 AND amount={pos};',
        f'INSERT INTO right_items VALUES (1,{neg},{decoy});', 'COMMIT;', extreme_cut(scale, 2),
        'BEGIN;', 'DELETE FROM left_items; DELETE FROM right_items;', 'COMMIT;', extreme_cut(scale, 3),
        'DROP TABLE left_items; DROP TABLE right_items;',
    ])
extreme_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(extreme_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
extreme_engine = sql_sum_engine[16:]
if len(extreme_pg) != 10 or len(extreme_engine) != 8:
    raise AssertionError(f'extreme-scale joined SUM transcript length: engine={len(extreme_engine)}, postgres={len(extreme_pg)}')
for index, (engine_line, pg_line) in enumerate(zip(extreme_engine, [line for i, line in enumerate(extreme_pg) if i not in (2, 7)])):
    if engine_line != pg_line:
        raise AssertionError(f'extreme-scale cut {index}: engine={engine_line!r}, postgres={pg_line!r}')
for scale_index in (0, 5):
    correct = extreme_pg[scale_index + 1]
    wrong = extreme_pg[scale_index + 2]
    if correct == wrong:
        raise AssertionError(f'extreme-scale wrong-argument control did not differ: {correct!r}')
print('PostgreSQL original joined DECIMAL SUM display scales and exact values at -1000 and +1000 match SQL-bound engine at Q(empty), populated, replacement and drained cuts; wrong-argument controls differ')

# Run the bound SQL through the engine and compare its emitted changes at each
# complete cut with the original SQL independently replayed in PostgreSQL.
observed = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'projection'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(observed) != 11:
    raise ValueError('invalid SQL-to-engine transcript length')

original = 'SELECT region, amount + 1 AS result FROM orders WHERE amount > 0'
qualified = 'SELECT o.region, o.amount + 1 AS result FROM orders AS o WHERE o.amount > 0'
def projection_cut(cut, query):
    return (
        f"SELECT '{cut}|' || COALESCE(string_agg(region || ':' || result::text || ':' || n::text, "
        f"',' ORDER BY region COLLATE \"C\", result), '') FROM "
        f"(SELECT region, result, count(*) AS n FROM ({query}) AS result_rows "
        f"GROUP BY region, result) AS grouped;"
    )

projection_sql = [
    'CREATE TEMP TABLE orders (region text COLLATE "C" NOT NULL, amount bigint);',
    projection_cut(0, original),
    projection_cut(0, qualified),
    "INSERT INTO orders VALUES ('A',2),('A',2),('B',NULL),('C',-1);",
    projection_cut(1, original),
    projection_cut(1, qualified),
    'BEGIN;',
    "DELETE FROM orders WHERE ctid = (SELECT ctid FROM orders WHERE region='A' AND amount=2 LIMIT 1);",
    "INSERT INTO orders VALUES ('B',4),('B',4);",
    'COMMIT;',
    projection_cut(2, original),
    projection_cut(2, qualified),
    'BEGIN;',
    "DELETE FROM orders WHERE region='A' AND amount=2;",
    "INSERT INTO orders VALUES ('D',3);",
    'COMMIT;',
    projection_cut(3, original),
    projection_cut(3, qualified),
    'BEGIN; COMMIT;',
    projection_cut(4, original),
    projection_cut(4, qualified),
    "INSERT INTO orders VALUES ('Y',9223372036854775807);",
    f"DO $$ BEGIN BEGIN PERFORM result FROM ({original}) AS result_rows; "
    "RAISE EXCEPTION 'expected projection overflow'; "
    "EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END; END $$;",
    "DELETE FROM orders WHERE region='Y';",
    'CREATE TEMP TABLE names (first bigint, second bigint);',
    'INSERT INTO names VALUES (11,29);',
    'SELECT second FROM names;',
]
postgres_run = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(projection_sql), text=True, capture_output=True, env=os.environ,
)
if postgres_run.returncode != 0:
    raise RuntimeError(f'PostgreSQL projection query failed: {postgres_run.stderr.strip()}')
postgres = postgres_run.stdout.splitlines()
if len(postgres) != 11 or observed[:5] != postgres[:10:2] or observed[5:10] != postgres[1:10:2]:
    raise AssertionError(f'SQL projection cuts differ: engine={observed[:10]!r}, postgres={postgres[:10]!r}')
binding = observed[10].split('|')
if len(binding) != 3 or binding[0] != 'binding' or binding[1] != postgres[10] or binding[2] == postgres[10]:
    raise AssertionError(f'SQL wrong-binding control failed: engine={observed[10]!r}, postgres={postgres[10]!r}')
print('PostgreSQL original-SQL projection cuts and wrong-binding control passed')

# The CAST SQL is independently replayed against the same input cuts.
cast_observed = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'decimal_cast_postgres'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
cast_original = 'SELECT CAST(v AS NUMERIC(4,1)) AS x FROM t'
cast_wrong = 'SELECT CAST(other AS NUMERIC(4,1)) AS x FROM t'
def cast_cut(cut, query):
    return (
        f"SELECT '{cut}|' || COALESCE(string_agg(k || ':' || n::text, ',' ORDER BY k COLLATE \"C\"), '') "
        f"FROM (SELECT COALESCE((x * 10)::numeric(4,0)::text, 'N') AS k, count(*) AS n "
        f"FROM ({query}) AS cast_rows GROUP BY x) AS grouped;"
    )
cast_sql = ['CREATE TEMP TABLE t (v numeric(8,2), other numeric(8,2));']
def cast_check(cut):
    cast_sql.extend([cast_cut(cut, cast_original), cast_cut(cut, cast_wrong)])
cast_check(0)
cast_sql.append('INSERT INTO t VALUES (1.23,7.77),(1.24,8.88),(1.24,8.88),(-1.25,9.99),(NULL,1.11);')
cast_check(1)
cast_sql.extend([
    'DELETE FROM t WHERE ctid = (SELECT ctid FROM t WHERE v=1.24 LIMIT 1);',
    'DELETE FROM t WHERE v=-1.25;',
])
cast_check(2)
cast_sql.append('DELETE FROM t;')
cast_check(3)
cast_postgres = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(cast_sql), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(cast_observed) != 8 or len(cast_postgres) != 8 or
        cast_observed[:4] != cast_postgres[::2] or cast_observed[4:] != cast_postgres[1::2] or
        cast_observed[1] == cast_postgres[3]):
    raise AssertionError(f'SQL decimal CAST cuts or wrong-binding control failed: engine={cast_observed!r}, postgres={cast_postgres!r}')
print('PostgreSQL original-SQL decimal CAST cuts and wrong-binding control passed')

# Original CAST-to-Greater predicate, with a same-typed wrong-column control.
cast_predicate_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'decimal_cast_postgres', '--', '--predicate-sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
def cast_predicate_cut(cut, query):
    return f"SELECT '{cut}|' || COALESCE(string_agg((v * 100)::bigint::text || ':' || n::text, ',' ORDER BY v), '') FROM (SELECT v, count(*) AS n FROM ({query}) q GROUP BY v) bag;"
cast_predicate_commands = [
    'CREATE TEMP TABLE t (v numeric(8,2), threshold numeric(4,1), other numeric(4,1));',
    cast_predicate_cut(0, cast_predicate_sql),
    'INSERT INTO t VALUES (1.25,1.2,1.4),(1.25,1.2,1.4),(-1.25,-1.2,-1.4),(NULL,1.2,1.4),(1.25,NULL,1.4);',
    cast_predicate_cut(1, cast_predicate_sql),
    cast_predicate_cut(1, 'SELECT v FROM t WHERE CAST(v AS NUMERIC(4,1)) > other'),
    'DELETE FROM t WHERE ctid IN (SELECT ctid FROM t WHERE v=1.25 AND threshold=1.2 LIMIT 1);',
    cast_predicate_cut(2, cast_predicate_sql),
    "DO $$ BEGIN BEGIN PERFORM CAST(999.95::numeric(8,2) AS numeric(4,1)); RAISE EXCEPTION 'expected cast overflow'; EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END; END $$;",
]
cast_predicate_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(cast_predicate_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
cast_predicate_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'decimal_cast_postgres', '--', '--predicate'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(cast_predicate_pg) != 4 or cast_predicate_engine != [cast_predicate_pg[0],cast_predicate_pg[1],cast_predicate_pg[3]] or
        cast_predicate_pg[1] == cast_predicate_pg[2]):
    raise AssertionError(f'CAST predicate cuts or wrong-column control failed: engine={cast_predicate_engine!r}, postgres={cast_predicate_pg!r}')
print('PostgreSQL original-SQL CAST predicate cuts, overflow and wrong-column control passed')

# Same-descriptor DECIMAL ordering, using the exact original SQL for every scale.
decimal_greater_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'decimal_greater', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
decimal_greater_wrong = 'SELECT id FROM items WHERE b > a'
def decimal_greater_cut(cut, query):
    return (f"SELECT '{cut}|' || COALESCE(string_agg(id::text || ':' || n::text, ',' ORDER BY id), '') "
            f'FROM (SELECT id, count(*) AS n FROM ({query}) AS rows(id) GROUP BY id) AS bag;')
for scale in (-1000, 2, 1000):
    def d(coefficient):
        return f'{coefficient}e{-scale}'
    decimal_greater_commands = [
        f'CREATE TEMP TABLE items (id bigint NOT NULL, a numeric(38,{scale}), b numeric(38,{scale}));',
        decimal_greater_cut(0, decimal_greater_sql),
        'BEGIN;',
        f'INSERT INTO items VALUES (1,{d(2)},{d(1)}),(1,{d(2)},{d(1)}),(2,{d(-2)},{d(-1)}),(3,NULL,{d(0)}),(4,{d(1)},{d(1)}),(5,{d(-1)},{d(-2)});',
        'COMMIT;',
        decimal_greater_cut(1, decimal_greater_sql), decimal_greater_cut(1, decimal_greater_wrong),
        'BEGIN;',
        'DELETE FROM items WHERE ctid=(SELECT ctid FROM items WHERE id=1 LIMIT 1);',
        'DELETE FROM items WHERE id=2;',
        f'INSERT INTO items VALUES (2,{d(2)},{d(-1)});',
        'COMMIT;',
        decimal_greater_cut(2, decimal_greater_sql),
        'DELETE FROM items;',
        decimal_greater_cut(3, decimal_greater_sql),
    ]
    decimal_greater_pg = subprocess.run(
        ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
        input='\n'.join(decimal_greater_commands), text=True, capture_output=True, check=True, env=os.environ,
    ).stdout.splitlines()
    decimal_greater_engine = subprocess.run(
        ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'decimal_greater', '--', str(scale)],
        cwd=root, text=True, capture_output=True, check=True, env=os.environ,
    ).stdout.splitlines()
    if (len(decimal_greater_pg) != 5 or decimal_greater_engine != decimal_greater_pg[:2] + decimal_greater_pg[3:] or
            decimal_greater_pg[1] == decimal_greater_pg[2]):
        raise AssertionError(f'DECIMAL ordering SQL or wrong-column control failed at scale {scale}: engine={decimal_greater_engine!r}, postgres={decimal_greater_pg!r}')
print('PostgreSQL original-SQL same-descriptor DECIMAL ordering cuts and wrong-column controls passed')

# These are the original SQL texts used by the SQL-to-reference transcript,
# evaluated directly by PostgreSQL against the independent input history.
count_queries = [
    'SELECT COUNT(*) AS n FROM orders',
    'SELECT COUNT(amount) FROM orders',
    'SELECT region, COUNT(amount) FROM orders GROUP BY region',
    'SELECT COUNT(amount) AS n FROM orders GROUP BY region',
    'SELECT region AS r, COUNT(*) AS n FROM orders WHERE amount > 0 GROUP BY region',
    'SELECT COUNT(other) AS n FROM orders',
    'SELECT COUNT(region) AS n FROM orders',
    'SELECT region AS r, COUNT(region) AS n FROM orders GROUP BY region',
]
count_sql = ['CREATE TEMP TABLE orders (region text COLLATE "C", amount bigint, other bigint);']
for cut in range(4):
    if cut == 1:
        count_sql.append("INSERT INTO orders VALUES ('A',2,NULL),('A',2,NULL),('A',NULL,9),(NULL,NULL,8),('B',4,NULL);")
    elif cut == 2:
        count_sql.extend([
            "DELETE FROM orders WHERE ctid = (SELECT ctid FROM orders WHERE region='A' AND amount=2 LIMIT 1);",
            "DELETE FROM orders WHERE region IS NULL;",
            "INSERT INTO orders VALUES ('B',NULL,7);",
        ])
    elif cut == 3:
        count_sql.append('DELETE FROM orders;')
    for index, query in enumerate(count_queries):
        record = "'I' || n::text"
        if index in (2, 4, 7):
            record = "(CASE WHEN r IS NULL THEN 'N' ELSE 'T' || r END) || '|' || 'I' || n::text"
        columns = '(r,n)' if index in (2, 4, 7) else '(n)'
        count_sql.append(
            f"SELECT '{cut}:{index}:' || COALESCE(string_agg(record, ',' ORDER BY record COLLATE \"C\"), '') "
            f"FROM (SELECT {record} AS record FROM ({query}) AS result_rows{columns}) AS encoded;"
        )
count_sql.append("SELECT pg_typeof(COUNT(region))::text FROM orders;")
count_postgres = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(count_sql), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
count_reference = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'rock-sql', '--example', 'count'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(count_postgres) != len(count_queries) * 4 + 1 or count_reference != count_postgres[:-1]:
    raise AssertionError(f'COUNT SQL/reference mismatch: reference={count_reference!r}, postgres={count_postgres!r}')
if count_postgres[-1] != 'bigint':
    raise AssertionError(f'COUNT(text) result type was {count_postgres[-1]!r}, expected bigint')
def count_bag(cut, query_index):
    return count_postgres[cut * len(count_queries) + query_index].split(':', 2)[2]
if count_bag(1, 1) == count_bag(1, 5):
    raise AssertionError('COUNT wrong-column negative control was not distinguishable')
if count_bag(1, 0) == count_bag(1, 6):
    raise AssertionError('COUNT(text) and COUNT(*) negative control were not distinguishable')
if 'N|I0' not in count_bag(1, 7):
    raise AssertionError('COUNT(text) omitted the present all-NULL group')
print('PostgreSQL original-SQL COUNT cuts, text result type, NULL group, and controls passed')

# Compare the unfiltered global and grouped COUNT transcripts through the original SQL.
direct_count_incremental = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'count_incremental'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
direct_count_pg = [
    f'{example_index}:{cut}:{count_bag(cut, query_index)}'
    for example_index, query_index in enumerate((1, 2))
    for cut in range(4)
]
if direct_count_incremental != direct_count_pg:
    raise AssertionError(
        f'COUNT incremental SQL mismatch: engine={direct_count_incremental!r}, postgres={direct_count_pg!r}'
    )
if direct_count_incremental[1] == f'0:1:{count_bag(1, 5)}':
    raise AssertionError('COUNT incremental wrong-column control was not distinguishable')
print('PostgreSQL original-SQL incremental COUNT cuts and wrong-column control passed')

# Compare the original SQL directly, without deriving it from the bound plan.
join_observed = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_reference'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
join_query = 'SELECT l.value AS a, r.value AS b FROM lefts l JOIN rights r ON l.id = r.id'
wrong_join = 'SELECT l.value AS a, r.value AS b FROM lefts l JOIN rights r ON l.value = r.id'
def join_bag(query):
    return ("SELECT COALESCE(string_agg(a::text || ':' || b::text || ':' || n::text, ',' ORDER BY a, b), '') "
            f'FROM (SELECT a, b, count(*) AS n FROM ({query}) AS rows GROUP BY a, b) AS bag;')
join_sql = [
    'CREATE TEMP TABLE lefts (id bigint, value bigint NOT NULL);',
    'CREATE TEMP TABLE rights (id bigint, value bigint NOT NULL);',
    'INSERT INTO lefts VALUES (5,11),(5,11),(NULL,77);',
    'INSERT INTO rights VALUES (5,29),(5,29),(5,29),(NULL,88);',
    join_bag(join_query), join_bag(wrong_join),
]
join_run = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(join_sql), text=True, capture_output=True, env=os.environ,
)
if join_run.returncode != 0:
    raise RuntimeError(f'PostgreSQL join query failed: {join_run.stderr.strip()}')
join_postgres = join_run.stdout.splitlines()
if len(join_postgres) != 2 or join_observed != [join_postgres[0]] or join_postgres[0] == join_postgres[1]:
    raise AssertionError(f'join binding mismatch or wrong-key control failed: reference={join_observed!r}, postgres={join_postgres!r}')
print('PostgreSQL original-SQL join and wrong-key control passed')

# Observe actual incremental deltas through the original bound SQL at each cut.
incremental_join_query = 'SELECT l.value, r.value FROM lefts l JOIN rights r ON l.id = r.id'
incremental_join = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_incremental'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
def incremental_join_cut(cut, query):
    return (f"SELECT '{cut}|' || COALESCE(string_agg(a::text || ':' || b::text || ':' || n::text, ',' ORDER BY a, b), '') "
            f'FROM (SELECT a, b, count(*) AS n FROM ({query}) AS rows(a, b) GROUP BY a, b) AS bag;')
incremental_join_sql = [
    'CREATE TEMP TABLE lefts (id bigint, value bigint NOT NULL);',
    'CREATE TEMP TABLE rights (id bigint, value bigint NOT NULL);',
    incremental_join_cut(0, incremental_join_query),
    'BEGIN;',
    'INSERT INTO lefts VALUES (5,11),(5,11),(NULL,77);',
    'INSERT INTO rights VALUES (5,29),(5,29),(5,29),(NULL,88);',
    'COMMIT;',
    incremental_join_cut(1, incremental_join_query), incremental_join_cut(1, wrong_join),
    'BEGIN;',
    'DELETE FROM lefts WHERE ctid = (SELECT ctid FROM lefts WHERE id=5 AND value=11 LIMIT 1);',
    'INSERT INTO lefts VALUES (6,12);',
    'DELETE FROM rights WHERE ctid = (SELECT ctid FROM rights WHERE id=5 AND value=29 LIMIT 1);',
    'INSERT INTO rights VALUES (6,30);',
    'COMMIT;',
    incremental_join_cut(2, incremental_join_query),
    'BEGIN;',
    'DELETE FROM lefts WHERE id=5 AND value=11;',
    'DELETE FROM rights WHERE id=6 AND value=30;',
    'COMMIT;',
    incremental_join_cut(3, incremental_join_query),
    'BEGIN; COMMIT;',
    incremental_join_cut(4, incremental_join_query),
    'BEGIN;',
    'INSERT INTO rights VALUES (2,0);',
    'COMMIT;',
    incremental_join_cut(5, incremental_join_query),
    'BEGIN;',
    'INSERT INTO lefts VALUES (2,0);',
    'DELETE FROM rights WHERE id=2 AND value=0;',
    'COMMIT;',
    incremental_join_cut(6, incremental_join_query),
]
incremental_join_run = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(incremental_join_sql), text=True, capture_output=True, env=os.environ,
)
if incremental_join_run.returncode != 0:
    raise RuntimeError(f'PostgreSQL incremental join comparison failed: {incremental_join_run.stderr.strip()}')
incremental_join_postgres = incremental_join_run.stdout.splitlines()
if (len(incremental_join_postgres) != 8 or
        incremental_join != incremental_join_postgres[:2] + incremental_join_postgres[3:] or
        incremental_join_postgres[1] == incremental_join_postgres[2]):
    raise AssertionError(f'incremental join cuts or wrong-key control failed: engine={incremental_join!r}, postgres={incremental_join_postgres!r}')
print('PostgreSQL original-SQL incremental join cuts, minimized generated cross-term replay, and wrong-key control passed')

# Compare join/COUNT binding to the original SQL, not the bound plan.
join_count_reference = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_count_reference'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
join_count_incremental = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_count_incremental'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
join_count_sql = 'SELECT l.id, COUNT(r.value) FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.id'
wrong_count_sql = 'SELECT l.id, COUNT(r.id) FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.id'
def join_count_cut(cut, query):
    return (f"SELECT '{cut}|' || COALESCE(string_agg(id::text || ':' || n::text || ':' || w::text, ',' ORDER BY id, n), '') "
            f'FROM (SELECT id, n, count(*) AS w FROM ({query}) AS result(id,n) GROUP BY id,n) AS bag;')
join_count_commands = [
    'CREATE TEMP TABLE lefts (id bigint, value bigint);',
    'CREATE TEMP TABLE rights (id bigint, value bigint);',
    join_count_cut(0, join_count_sql),
    'INSERT INTO lefts VALUES (5,11),(5,11),(NULL,77);',
    'INSERT INTO rights VALUES (5,29),(5,29),(5,29),(5,NULL);',
    join_count_cut(1, join_count_sql), join_count_cut(1, wrong_count_sql),
    'DELETE FROM lefts WHERE ctid=(SELECT ctid FROM lefts WHERE id=5 LIMIT 1);',
    'DELETE FROM lefts WHERE id IS NULL;',
    'INSERT INTO lefts VALUES (6,12);',
    'DELETE FROM rights WHERE value=29;',
    'INSERT INTO rights VALUES (6,30);',
    join_count_cut(2, join_count_sql),
]
join_count_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(join_count_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(join_count_pg) != 4 or join_count_reference != join_count_pg[:2] + join_count_pg[3:]
        or join_count_incremental != join_count_pg[:2] + join_count_pg[3:]
        or join_count_pg[1] == join_count_pg[2]):
    raise AssertionError(f'join COUNT mismatch or wrong-column control failed: reference={join_count_reference!r}, incremental={join_count_incremental!r}, postgres={join_count_pg!r}')
print('PostgreSQL original-SQL join COUNT reference/incremental cuts and wrong-column control passed')

# Exercise the original filtered join SQL, including a wrong-side filter control.
filtered_join_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'filtered_join_count_postgres'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
filtered_join_sql = 'SELECT l.id, COUNT(*) FROM lefts l JOIN rights r ON l.id = r.id WHERE r.value > 1 GROUP BY l.id'
wrong_filter_sql = 'SELECT l.id, COUNT(*) FROM lefts l JOIN rights r ON l.id = r.id WHERE l.value > 1 GROUP BY l.id'
filtered_join_commands = [
    'CREATE TEMP TABLE lefts (id bigint, value bigint);',
    'CREATE TEMP TABLE rights (id bigint, value bigint);',
    join_count_cut(0, filtered_join_sql),
    'BEGIN;',
    'INSERT INTO lefts VALUES (5,0),(5,0),(NULL,77);',
    'INSERT INTO rights VALUES (5,2),(5,2),(5,2),(5,NULL);',
    'COMMIT;',
    join_count_cut(1, filtered_join_sql), join_count_cut(1, wrong_filter_sql),
    'BEGIN;',
    'DELETE FROM lefts WHERE ctid=(SELECT ctid FROM lefts WHERE id=5 LIMIT 1);',
    'DELETE FROM lefts WHERE id IS NULL;',
    'INSERT INTO lefts VALUES (6,3);',
    'DELETE FROM rights WHERE ctid IN (SELECT ctid FROM rights WHERE id=5 AND value=2 LIMIT 2);',
    'INSERT INTO rights VALUES (6,2);',
    'COMMIT;',
    join_count_cut(2, filtered_join_sql),
]
filtered_join_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(filtered_join_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
def filtered_join_cuts_match(pg, engine):
    return len(pg) == 4 and engine == pg[:2] + pg[3:] and pg[1] != pg[2]
if not filtered_join_cuts_match(filtered_join_pg, filtered_join_engine):
    raise AssertionError(f'filtered join COUNT mismatch or wrong-filter control failed: engine={filtered_join_engine!r}, postgres={filtered_join_pg!r}')
filtered_join_bad_initial = filtered_join_engine.copy()
filtered_join_bad_initial[0] = '0|unexpected:1'
if filtered_join_cuts_match(filtered_join_pg, filtered_join_bad_initial):
    raise AssertionError('filtered join COUNT checker failed to detect incorrect initial output')
print('PostgreSQL original-SQL filtered join COUNT cuts and wrong-filter control passed')

# Direct-source BIGINT SUM: submit original SQL and compare complete bags.
sum_queries = [
    'SELECT SUM(amount) AS total FROM orders',
    'SELECT o.region AS r, SUM(o.amount) AS total FROM orders AS o GROUP BY o.region',
]
sum_commands = ['CREATE TEMP TABLE orders (region text COLLATE "C", amount bigint, other bigint);']
for cut in range(4):
    if cut == 1:
        sum_commands.append("INSERT INTO orders VALUES ('A',2,NULL),('A',2,NULL),('A',NULL,9),(NULL,NULL,8),('B',4,NULL);")
    elif cut == 2:
        sum_commands.extend([
            "DELETE FROM orders WHERE ctid = (SELECT ctid FROM orders WHERE region='A' AND amount=2 LIMIT 1);",
            'DELETE FROM orders WHERE region IS NULL;',
            "INSERT INTO orders VALUES ('B',NULL,7);",
        ])
    elif cut == 3:
        sum_commands.append('DELETE FROM orders;')
    for index, query in enumerate(sum_queries):
        columns = '(total)' if index == 0 else '(region,total)'
        encoded_sum = "CASE WHEN total IS NULL THEN 'N' ELSE 'I' || total::text END"
        encoded = f'({encoded_sum})' if index == 0 else f"(CASE WHEN region IS NULL THEN 'N' ELSE 'T' || region END) || '|' || ({encoded_sum})"
        sum_commands.append(f"SELECT '{cut}:{index}:' || COALESCE(string_agg(record, ',' ORDER BY record COLLATE \"C\"), '') FROM (SELECT {encoded} AS record FROM ({query}) AS result{columns}) AS encoded;")
    if cut == 1:
        sum_commands.append("SELECT 'wrong:' || SUM(other)::text FROM orders;")
sum_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(sum_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
wrong = sum_pg.pop(4)
if wrong != 'wrong:17' or sum_pg[2] != '1:0:I8':
    raise AssertionError('SUM wrong-column control was not distinguishable')
sum_reference = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'rock-sql', '--example', 'sum'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
direct_sum_incremental = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'sum_incremental'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if sum_reference != sum_pg or direct_sum_incremental != sum_pg:
    raise AssertionError(
        f'SUM SQL mismatch: reference={sum_reference!r}, incremental={direct_sum_incremental!r}, postgres={sum_pg!r}'
    )
print('PostgreSQL original-SQL SUM reference/incremental cuts and wrong-column control passed')

# Same source is replayed once; the original SQL reads both aliases.
self_join_query = 'SELECT a.id, COUNT(*) FROM items a JOIN items b ON a.id = b.id GROUP BY a.id'
wrong_self_join = 'SELECT a.id, COUNT(*) FROM items a JOIN items b ON a.id = b.id AND a.v <> b.v GROUP BY a.id'
def self_join_cut(cut, query):
    return (f"SELECT '{cut}|' || COALESCE(string_agg(id::text || ':' || n::text || ':' || w::text, ',' ORDER BY id,n), '') "
            f'FROM (SELECT id,n,count(*) AS w FROM ({query}) AS result(id,n) GROUP BY id,n) AS bag;')
self_join_sql = [
    'CREATE TEMP TABLE items (id bigint, v bigint);',
    self_join_cut(0, self_join_query),
    'INSERT INTO items VALUES (5,11),(5,11),(5,29),(5,29),(5,29),(NULL,88),(NULL,88),(NULL,88),(NULL,88);',
    self_join_cut(1, self_join_query), self_join_cut(1, wrong_self_join),
    'DELETE FROM items WHERE id=5 AND v=11;',
    self_join_cut(2, self_join_query),
    'INSERT INTO items VALUES (5,11);',
    self_join_cut(3, self_join_query),
]
self_join_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(self_join_sql), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
self_join_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'self_join_count'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(self_join_pg) != 5 or self_join_engine != self_join_pg[:2] + self_join_pg[3:] or self_join_pg[1] == self_join_pg[2]:
    raise AssertionError(f'self-join cuts or wrong-pair control failed: engine={self_join_engine!r}, postgres={self_join_pg!r}')
print('PostgreSQL original-SQL self-join COUNT cuts and wrong-pair control passed')

# Different source positions require two indexes but one source history.
different_self_query = 'SELECT COUNT(*) FROM items a JOIN items b ON a.id = b.v'
wrong_different_self = 'SELECT COUNT(*) FROM items a JOIN items b ON a.id = b.id'
def different_self_cut(cut, query):
    return f"SELECT '{cut}|' || n::text || ':1' FROM ({query}) AS result(n);"
different_self_commands = [
    'CREATE TEMP TABLE items (id bigint, v bigint);',
    different_self_cut(0, different_self_query),
    'INSERT INTO items VALUES (1,2),(1,2),(2,1),(2,1),(2,1);',
    different_self_cut(1, different_self_query), different_self_cut(1, wrong_different_self),
    'DELETE FROM items WHERE ctid=(SELECT ctid FROM items WHERE id=1 AND v=2 LIMIT 1);',
    different_self_cut(2, different_self_query),
    'INSERT INTO items VALUES (NULL,99);',
    different_self_cut(3, different_self_query),
]
different_self_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(different_self_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
different_self_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'self_join_different'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(different_self_pg) != 5 or different_self_engine != different_self_pg[:2] + different_self_pg[3:] or different_self_pg[1] == different_self_pg[2]:
    raise AssertionError(f'different-key self-join mismatch or wrong-key control failed: engine={different_self_engine!r}, postgres={different_self_pg!r}')
print('PostgreSQL original-SQL different-key self-join COUNT cuts and wrong-key control passed')

# Original Decimal SUM SQL across declared positive and negative extreme scales.
decimal_sum_query = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'rock-sql', '--example', 'sum_decimal', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
wrong_decimal_sum_query = 'SELECT SUM(other) FROM items'
def decimal_sum_cut(index, cut, query):
    return f"SELECT '{index}:{cut}:' || COALESCE('I' || total::text, 'N') FROM ({query}) AS result(total);"
decimal_sum_commands = []
for index, (precision, scale, amount, other) in enumerate([
    (8, 2, '1.23', '4.56'),
    (1, -1000, '1e1000', '2e1000'),
    (1, 1000, '1e-1000', '2e-1000'),
]):
    decimal_sum_commands.extend([
        f'CREATE TEMP TABLE items (amount numeric({precision},{scale}), other numeric({precision},{scale}));',
        decimal_sum_cut(index, 0, decimal_sum_query),
        f'INSERT INTO items VALUES ({amount},{other}),({amount},{other});',
        decimal_sum_cut(index, 1, decimal_sum_query),
        decimal_sum_cut(index, 1, wrong_decimal_sum_query),
        'DROP TABLE items;',
    ])
decimal_sum_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(decimal_sum_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
decimal_sum_reference = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'rock-sql', '--example', 'sum_decimal'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(decimal_sum_pg) != 9 or decimal_sum_reference != [line for i, line in enumerate(decimal_sum_pg) if i % 3 != 2] or any(decimal_sum_pg[i] == decimal_sum_pg[i + 1] for i in [1, 4, 7]):
    raise AssertionError(f'DECIMAL SUM cuts or wrong-column control failed: reference={decimal_sum_reference!r}, postgres={decimal_sum_pg!r}')
print('PostgreSQL original-SQL DECIMAL SUM cuts and wrong-column controls passed')

# Incremental grouped DECIMAL SUM uses the exact bound SQL and repeated keys.
decimal_incremental_query = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'decimal_sum_incremental', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
wrong_decimal_incremental = 'SELECT SUM(other), g, g FROM items GROUP BY g'
def decimal_incremental_cut(index, cut, query):
    return (f"SELECT '{index}:{cut}:' || COALESCE(string_agg(COALESCE('I' || total::text, 'N') || ':' || g::text || ':' || g2::text || ':' || w::text, ',' ORDER BY g), '') "
            f'FROM (SELECT total,g,g2,count(*) AS w FROM ({query}) AS result(total,g,g2) GROUP BY total,g,g2) AS bag;')
decimal_incremental_commands = []
for index, (precision, scale, amount, other) in enumerate([
    (8, 2, '1.23', '4.56'),
    (1, -1000, '1e1000', '2e1000'),
    (1, 1000, '1e-1000', '2e-1000'),
]):
    delete_one = f"DO $$ BEGIN DELETE FROM items WHERE ctid=(SELECT ctid FROM items WHERE amount={amount} LIMIT 1); IF NOT FOUND THEN RAISE EXCEPTION 'missing decimal preimage'; END IF; END $$;"
    decimal_incremental_commands.extend([
        f'CREATE TEMP TABLE items (g bigint, amount numeric({precision},{scale}), other numeric({precision},{scale}));',
        decimal_incremental_cut(index, 0, decimal_incremental_query),
        f'INSERT INTO items VALUES (1,{amount},{other}),(1,{amount},{other}),(1,NULL,{other});',
        decimal_incremental_cut(index, 1, decimal_incremental_query),
        decimal_incremental_cut(index, 1, wrong_decimal_incremental),
        delete_one, decimal_incremental_cut(index, 2, decimal_incremental_query),
        delete_one, decimal_incremental_cut(index, 3, decimal_incremental_query),
        "DO $$ BEGIN DELETE FROM items WHERE amount IS NULL; IF NOT FOUND THEN RAISE EXCEPTION 'missing NULL preimage'; END IF; END $$;",
        decimal_incremental_cut(index, 4, decimal_incremental_query),
        'DROP TABLE items;',
    ])
decimal_incremental_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(decimal_incremental_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
decimal_incremental_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'decimal_sum_incremental'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(decimal_incremental_pg) != 18 or decimal_incremental_engine != [line for i, line in enumerate(decimal_incremental_pg) if i % 6 != 2] or any(decimal_incremental_pg[i] == decimal_incremental_pg[i + 1] for i in [1, 7, 13]):
    raise AssertionError(f'DECIMAL incremental SUM mismatch or wrong-column control: engine={decimal_incremental_engine!r}, postgres={decimal_incremental_pg!r}')
print('PostgreSQL original-SQL incremental DECIMAL SUM cuts and wrong-column controls passed')

# Execute the exact SQL bound by the filtered SUM engine at every cut.
filtered_sum_query = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'sum_filter_incremental', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
wrong_filtered_sum = 'SELECT g, SUM(v) FROM t WHERE flag >= 0 GROUP BY g'
def filtered_sum_cut(index, cut, query):
    return (f"SELECT '{index}:{cut}:' || COALESCE(string_agg(g::text || ':' || COALESCE('I' || total::text, 'N') || ':' || w::text, ',' ORDER BY g), '') "
            f'FROM (SELECT g,total,count(*) AS w FROM ({query}) AS result(g,total) GROUP BY g,total) AS bag;')
filtered_sum_commands = []
for index, (kind, value, excluded, unknown) in enumerate([
    ('bigint', '123', '99', '88'), ('numeric(8,2)', '1.23', '0.99', '0.88'),
]):
    filtered_sum_commands.extend([
        f'CREATE TEMP TABLE t (g bigint, flag bigint, v {kind});',
        filtered_sum_cut(index, 0, filtered_sum_query),
        f'INSERT INTO t VALUES (1,1,{value}),(1,1,{value}),(1,2,NULL),(1,0,{excluded}),(1,NULL,{unknown});',
        filtered_sum_cut(index, 1, filtered_sum_query),
        filtered_sum_cut(index, 1, wrong_filtered_sum),
        'DELETE FROM t WHERE flag=1 OR flag=0 OR flag IS NULL;',
        filtered_sum_cut(index, 2, filtered_sum_query),
        'DELETE FROM t WHERE flag=2;',
        filtered_sum_cut(index, 3, filtered_sum_query),
        'DROP TABLE t;',
    ])
filtered_sum_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(filtered_sum_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
filtered_sum_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'sum_filter_incremental'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(filtered_sum_pg) != 10 or filtered_sum_engine != [line for i, line in enumerate(filtered_sum_pg) if i % 5 != 2] or any(filtered_sum_pg[i] == filtered_sum_pg[i + 1] for i in [1, 6]):
    raise AssertionError(f'filtered SUM mismatch or wrong-filter control: engine={filtered_sum_engine!r}, postgres={filtered_sum_pg!r}')
print('PostgreSQL original-SQL filtered SUM cuts and wrong-filter controls passed')

# BIGINT AVG reference scale and rounding, independently evaluated in PostgreSQL.
avg_commands = ['CREATE TEMP TABLE avg_input (v bigint);']
avg_inserts = [[], ['NULL'], ['1', '2', '2'], ['0'], ['999999999999999999', '999999999999999998'], ['-999999999999999999', '-999999999999999998']]
for index, values in enumerate(avg_inserts):
    avg_commands.append('DELETE FROM avg_input;')
    if values:
        avg_commands.append('INSERT INTO avg_input VALUES ' + ','.join(f'({value})' for value in values) + ';')
    avg_commands.append(f"SELECT '{index}:' || COALESCE('I' || avg(v)::text, 'N') FROM avg_input;")
avg_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(avg_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
avg_reference = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'avg_bigint_reference'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if avg_reference != avg_pg:
    raise AssertionError(f'BIGINT AVG mismatch: reference={avg_reference!r}, postgres={avg_pg!r}')
print('PostgreSQL BIGINT AVG reference scale and rounding comparisons passed')

# Submit the exact DECIMAL AVG SQL used by the incremental transcript.
avg_decimal_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'avg_decimal_sql', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
avg_decimal_reference = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'avg_decimal_reference'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
avg_decimal_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'avg_decimal_sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
def avg_decimal_cut(cut, query):
    return f"SELECT '{cut}|' || COALESCE('I' || value::text, 'N') FROM ({query}) AS result(value);"
avg_decimal_commands = [
    'CREATE TEMP TABLE items (v numeric(22,20), other numeric(22,20));',
    avg_decimal_cut(0, avg_decimal_sql),
    'BEGIN;',
    'INSERT INTO items VALUES (1.00000000000000000001,4),(0,4),(NULL,4),(NULL,4);',
    'COMMIT;',
    avg_decimal_cut(1, avg_decimal_sql),
    avg_decimal_cut(1, 'SELECT AVG(other) FROM items'),
    'BEGIN;',
    "DO $$ BEGIN DELETE FROM items WHERE v=1.00000000000000000001; IF NOT FOUND THEN RAISE EXCEPTION 'missing decimal AVG preimage'; END IF; END $$;",
    'INSERT INTO items VALUES (-1.00000000000000000001,4);',
    'COMMIT;',
    avg_decimal_cut(2, avg_decimal_sql),
    'DELETE FROM items WHERE v IS NOT NULL;',
    avg_decimal_cut(3, avg_decimal_sql),
    'DELETE FROM items;',
    avg_decimal_cut(4, avg_decimal_sql),
]
avg_decimal_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(avg_decimal_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(avg_decimal_pg) != 6 or avg_decimal_reference != avg_decimal_pg[:2] + avg_decimal_pg[3:] or
        avg_decimal_engine != avg_decimal_pg[:2] + avg_decimal_pg[3:] or
        avg_decimal_pg[1] == avg_decimal_pg[2]):
    raise AssertionError(f'DECIMAL AVG SQL or wrong-column control failed: reference={avg_decimal_reference!r}, postgres={avg_decimal_pg!r}')
print('PostgreSQL original-SQL DECIMAL AVG reference and incremental cuts, ties and wrong-column control passed')

# Exercise PostgreSQL's DECIMAL AVG scale selection at both declared-scale limits.
avg_decimal_extreme_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'avg_decimal_sql', '--', '--extreme-sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if avg_decimal_extreme_sql != [
    'SELECT AVG(v) AS mean FROM avg_negative_scale',
    'SELECT AVG(v) AS mean FROM avg_positive_scale',
]:
    raise AssertionError(f'extreme DECIMAL AVG SQL changed: {avg_decimal_extreme_sql!r}')
avg_decimal_extreme_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'avg_decimal_sql', '--', '--extreme'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
avg_negative_digits = '3' * 1000
avg_positive_tie = '0.' + '0' * 999 + '1'
avg_negative_tie = '-0.' + '0' * 999 + '1'
expected_avg_decimal_extreme_engine = [
    'negative|empty|N', f'negative|populated|I{avg_negative_digits}@0',
    'positive|empty|N', f'positive|populated|I{avg_positive_tie}@1000',
]
if avg_decimal_extreme_engine != expected_avg_decimal_extreme_engine:
    raise AssertionError(
        f'extreme DECIMAL AVG engine/raw mismatch: {avg_decimal_extreme_engine!r} != {expected_avg_decimal_extreme_engine!r}'
    )
def avg_decimal_extreme_cut(label, stage, query):
    return (f"SELECT '{label}|{stage}|' || CASE WHEN mean IS NULL THEN 'N' "
            f"ELSE 'I' || mean::text || '@' || scale(mean)::text END FROM ({query}) AS result(mean);")
avg_decimal_extreme_wrong_sql = [
    'SELECT AVG(other) AS mean FROM avg_negative_scale',
    'SELECT AVG(other) AS mean FROM avg_positive_scale',
]
avg_decimal_extreme_commands = [
    'CREATE TEMP TABLE avg_negative_scale (v numeric(1,-1000), other numeric(1,-1000));',
    'CREATE TEMP TABLE avg_positive_scale (v numeric(1,1000), other numeric(1,1000));',
    avg_decimal_extreme_cut('negative', 'empty', avg_decimal_extreme_sql[0]),
    avg_decimal_extreme_cut('positive', 'empty', avg_decimal_extreme_sql[1]),
    "INSERT INTO avg_negative_scale VALUES ('1e1000','-1e1000'), ('0','0'), ('0','0');",
    "INSERT INTO avg_positive_scale VALUES ('1e-1000','-1e-1000'), ('0','0');",
    avg_decimal_extreme_cut('negative', 'populated', avg_decimal_extreme_sql[0]),
    avg_decimal_extreme_cut('negative', 'wrong', avg_decimal_extreme_wrong_sql[0]),
    avg_decimal_extreme_cut('positive', 'populated', avg_decimal_extreme_sql[1]),
    avg_decimal_extreme_cut('positive', 'wrong', avg_decimal_extreme_wrong_sql[1]),
]
avg_decimal_extreme_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(avg_decimal_extreme_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
expected_avg_decimal_extreme_pg = [
    'negative|empty|N', 'positive|empty|N',
    f'negative|populated|I{avg_negative_digits}@0', f'negative|wrong|I-{avg_negative_digits}@0',
    f'positive|populated|I{avg_positive_tie}@1000', f'positive|wrong|I{avg_negative_tie}@1000',
]
if avg_decimal_extreme_pg != expected_avg_decimal_extreme_pg:
    raise AssertionError(
        f'PostgreSQL extreme DECIMAL AVG scale/rounding mismatch: {avg_decimal_extreme_pg!r} != {expected_avg_decimal_extreme_pg!r}'
    )
print('PostgreSQL original-SQL DECIMAL AVG at scales -1000/+1000 matches raw scale/rounding expectations and wrong-argument controls')

# The typed joined AVG reference is compared with original SQL, not a SQL
# binder or runtime transcript. Weighted overflow cases remain separate.
join_avg_grouped = 'SELECT l.g, AVG(r.v) AS a FROM avg_left l JOIN avg_right r ON l.k = r.k GROUP BY l.g'
join_avg_global = 'SELECT AVG(r.v) AS a FROM avg_left l JOIN avg_right r ON l.k = r.k'
join_avg_wrong = 'SELECT l.g, AVG(r.other) AS a FROM avg_left l JOIN avg_right r ON l.k = r.k GROUP BY l.g'
def join_avg_group(cut, label, query):
    return f"SELECT '{cut}|{label}|' || COALESCE(string_agg(g::text || ':' || COALESCE(a::text || '@' || scale(a)::text, 'NULL'), ',' ORDER BY g), '') FROM ({query}) q;"
def join_avg_all(cut):
    return f"SELECT '{cut}|global|' || COALESCE(a::text || '@' || scale(a)::text, 'NULL') FROM ({join_avg_global}) q;"
join_avg_commands = [
    'CREATE TEMP TABLE avg_left (k bigint, g bigint);',
    'CREATE TEMP TABLE avg_right (k bigint, id bigint, v numeric(22,20), other numeric(22,20));',
    join_avg_group(0, 'grouped', join_avg_grouped), join_avg_all(0),
    'BEGIN;', 'INSERT INTO avg_left VALUES (1,1),(2,2),(3,3);',
    'INSERT INTO avg_right VALUES (1,1,1.00000000000000000001,4),(1,2,0,4),(1,3,NULL,4),(2,4,-1.00000000000000000001,4),(2,5,0,4),(3,6,NULL,4);',
    'COMMIT;', join_avg_group(1, 'grouped', join_avg_grouped), join_avg_all(1), join_avg_group(1, 'wrong', join_avg_wrong),
    'BEGIN;', 'DELETE FROM avg_right WHERE id IN (1,2);',
    'UPDATE avg_right SET v=1.00000000000000000001 WHERE id=4;', 'COMMIT;',
    join_avg_group(2, 'grouped', join_avg_grouped), join_avg_all(2),
    'BEGIN;', 'DELETE FROM avg_left; DELETE FROM avg_right;', 'COMMIT;',
    join_avg_group(3, 'grouped', join_avg_grouped), join_avg_all(3),
]
join_avg_expected = [
    '0|grouped|', '0|global|NULL',
    '1|grouped|1:0.50000000000000000001@20,2:-0.50000000000000000001@20,3:NULL',
    '1|global|0.00000000000000000000@20',
    '1|wrong|1:4.00000000000000000000@20,2:4.00000000000000000000@20,3:4.00000000000000000000@20',
    '2|grouped|1:NULL,2:0.50000000000000000001@20,3:NULL',
    '2|global|0.50000000000000000001@20', '3|grouped|', '3|global|NULL',
]
join_avg_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(join_avg_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
join_avg_reference = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_avg_reference_postgres'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
join_avg_incremental_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_avg_incremental_postgres', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if join_avg_incremental_sql != [join_avg_grouped, join_avg_global, join_avg_wrong]:
    raise AssertionError(f'joined AVG incremental SQL mismatch: {join_avg_incremental_sql!r}')
join_avg_incremental = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_avg_incremental_postgres'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (join_avg_pg != join_avg_expected or join_avg_reference != join_avg_expected or join_avg_incremental != join_avg_expected
        or join_avg_pg[2].split('|', 2)[2] == join_avg_pg[4].split('|', 2)[2]
        or [line.replace('@20', '@16') for line in join_avg_reference] == join_avg_pg):
    raise AssertionError(f'joined AVG raw, PostgreSQL or negative control mismatch: reference={join_avg_reference!r}, incremental={join_avg_incremental!r}, postgres={join_avg_pg!r}')
print('PostgreSQL original-SQL joined DECIMAL AVG reference cuts and controls passed')

# Tie the joined DECIMAL AVG runtime's extreme-scale cases to its SQL binder
# and PostgreSQL transcript at the same complete cuts.
join_avg_extreme_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_avg_incremental_postgres', '--', '--extreme-sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if join_avg_extreme_sql != [
    'SELECT l.g, AVG(r.v) AS a FROM avg_left_negative l JOIN avg_right_negative r ON l.k = r.k GROUP BY l.g',
    'SELECT l.g, AVG(r.other) AS a FROM avg_left_negative l JOIN avg_right_negative r ON l.k = r.k GROUP BY l.g',
    'SELECT l.g, AVG(r.v) AS a FROM avg_left_positive l JOIN avg_right_positive r ON l.k = r.k GROUP BY l.g',
    'SELECT l.g, AVG(r.other) AS a FROM avg_left_positive l JOIN avg_right_positive r ON l.k = r.k GROUP BY l.g',
]:
    raise AssertionError(f'joined extreme DECIMAL AVG SQL changed: {join_avg_extreme_sql!r}')
def join_avg_extreme_cut(label, stage, query):
    return (f"SELECT '{label}|{stage}|' || COALESCE(string_agg(g::text || ':' || "
            f"COALESCE(a::text || '@' || scale(a)::text, 'NULL'), ',' ORDER BY g), '') FROM ({query}) q;")
join_avg_extreme_commands = [
    'CREATE TEMP TABLE avg_left_negative (k bigint, g bigint);',
    'CREATE TEMP TABLE avg_right_negative (k bigint, id bigint, v numeric(1,-1000), other numeric(1,-1000));',
    'CREATE TEMP TABLE avg_left_positive (k bigint, g bigint);',
    'CREATE TEMP TABLE avg_right_positive (k bigint, id bigint, v numeric(1,1000), other numeric(1,1000));',
    join_avg_extreme_cut('negative', 'empty', join_avg_extreme_sql[0]),
    join_avg_extreme_cut('negative-wrong', 'empty', join_avg_extreme_sql[1]),
    join_avg_extreme_cut('positive', 'empty', join_avg_extreme_sql[2]),
    join_avg_extreme_cut('positive-wrong', 'empty', join_avg_extreme_sql[3]),
    'BEGIN;',
    "INSERT INTO avg_left_negative VALUES (1,7);",
    "INSERT INTO avg_right_negative VALUES (1,1,'1e1000','-1e1000'),(1,2,0,0),(1,3,0,0);",
    "INSERT INTO avg_left_positive VALUES (1,7);",
    "INSERT INTO avg_right_positive VALUES (1,1,'1e-1000','-1e-1000'),(1,2,0,0);",
    'COMMIT;',
    join_avg_extreme_cut('negative', 'populated', join_avg_extreme_sql[0]),
    join_avg_extreme_cut('negative-wrong', 'populated', join_avg_extreme_sql[1]),
    join_avg_extreme_cut('positive', 'populated', join_avg_extreme_sql[2]),
    join_avg_extreme_cut('positive-wrong', 'populated', join_avg_extreme_sql[3]),
    'BEGIN;',
    'DELETE FROM avg_left_negative; DELETE FROM avg_right_negative;',
    'DELETE FROM avg_left_positive; DELETE FROM avg_right_positive;',
    'COMMIT;',
    join_avg_extreme_cut('negative', 'drained', join_avg_extreme_sql[0]),
    join_avg_extreme_cut('negative-wrong', 'drained', join_avg_extreme_sql[1]),
    join_avg_extreme_cut('positive', 'drained', join_avg_extreme_sql[2]),
    join_avg_extreme_cut('positive-wrong', 'drained', join_avg_extreme_sql[3]),
]
join_avg_extreme_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(join_avg_extreme_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
negative_avg = '3' * 1000
positive_tie = '0.' + '0' * 999 + '1'
negative_tie = '-0.' + '0' * 999 + '1'
join_avg_extreme_expected = [
    'negative|empty|', 'negative-wrong|empty|', 'positive|empty|', 'positive-wrong|empty|',
    f'negative|populated|7:{negative_avg}@0', f'negative-wrong|populated|7:-{negative_avg}@0',
    f'positive|populated|7:{positive_tie}@1000', f'positive-wrong|populated|7:{negative_tie}@1000',
    'negative|drained|', 'negative-wrong|drained|', 'positive|drained|', 'positive-wrong|drained|',
]
join_avg_extreme_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_avg_incremental_postgres', '--', '--extreme'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if join_avg_extreme_pg != join_avg_extreme_expected or join_avg_extreme_engine != join_avg_extreme_expected:
    raise AssertionError(
        f'joined extreme DECIMAL AVG mismatch: engine={join_avg_extreme_engine!r}, '
        f'postgres={join_avg_extreme_pg!r}, expected={join_avg_extreme_expected!r}'
    )
print('PostgreSQL original-SQL joined DECIMAL AVG scales -1000/+1000, ties-away, wrong-argument controls and retractions passed')

# BIGINT AVG finalization: small real AVG and weighted scale-boundary division.
# The latter avoids expanding nearly a trillion identical input rows.
avg_runtime_sql = """
SELECT avg(v)::text FROM (VALUES (1::bigint), (2::bigint), (2::bigint)) AS t(v);
SELECT (sum(v::numeric * w) / sum(w)::numeric)::text FROM (VALUES (1::bigint,9999::bigint), (2::bigint,1::bigint)) AS t(v,w);
SELECT (sum(v::numeric * w) / sum(w)::numeric)::text FROM (VALUES (1::bigint,999899990001::bigint), (2::bigint,99999999::bigint)) AS t(v,w);
"""
avg_runtime_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input=avg_runtime_sql, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if avg_runtime_pg != ['1.6666666666666667', '1.00010000000000000000', '1.0001000000000000']:
    raise AssertionError(f'BIGINT AVG runtime raw expectations differ from PostgreSQL: {avg_runtime_pg!r}')
print('PostgreSQL BIGINT AVG and weighted scale-boundary expectations passed')

# Same-descriptor DECIMAL column equality: original bound SQL at complete cuts.
decimal_eq_query = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'decimal_equality', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
def decimal_eq_cut(index, cut, query):
    return (f"SELECT '{index}:{cut}:' || COALESCE(string_agg(id::text || ':' || n::text, ',' ORDER BY id), '') "
            f'FROM (SELECT id,count(*) AS n FROM ({query}) AS selected GROUP BY id) AS bag;')
decimal_eq_commands = []
for index, (precision, scale, negative, positive) in enumerate([
    (38, 2, '-' + '9' * 36 + '.99', '9' * 36 + '.99'), (1, -1000, '-1e1000', '1e1000'), (1, 1000, '-1e-1000', '1e-1000'),
]):
    decimal_eq_commands.extend([
        f'CREATE TEMP TABLE items (id bigint, a numeric({precision},{scale}), b numeric({precision},{scale}));',
        decimal_eq_cut(index, 0, decimal_eq_query),
        f'INSERT INTO items VALUES (1,{negative},{negative}),(1,{negative},{negative}),(2,{negative},{positive}),(3,NULL,{positive}),(4,0,0);',
        decimal_eq_cut(index, 1, decimal_eq_query),
        decimal_eq_cut(index, 1, 'SELECT id FROM items WHERE a <> b'),
        "DO $$ BEGIN DELETE FROM items WHERE ctid=(SELECT ctid FROM items WHERE id=1 LIMIT 1); IF NOT FOUND THEN RAISE EXCEPTION 'missing decimal equality preimage'; END IF; DELETE FROM items WHERE id=2; IF NOT FOUND THEN RAISE EXCEPTION 'missing excluded preimage'; END IF; END $$;",
        decimal_eq_cut(index, 2, decimal_eq_query),
        "DO $$ BEGIN DELETE FROM items WHERE id=1; IF NOT FOUND THEN RAISE EXCEPTION 'missing equality preimage'; END IF; DELETE FROM items WHERE id=3; IF NOT FOUND THEN RAISE EXCEPTION 'missing null preimage'; END IF; END $$;",
        decimal_eq_cut(index, 3, decimal_eq_query),
        'DROP TABLE items;',
    ])
decimal_eq_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(decimal_eq_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
decimal_eq_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'decimal_equality'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(decimal_eq_pg) != 15 or decimal_eq_engine != [line for i, line in enumerate(decimal_eq_pg) if i % 5 != 2] or any(decimal_eq_pg[i] == decimal_eq_pg[i+1] for i in [1,6,11]):
    raise AssertionError(f'DECIMAL equality mismatch or wrong-filter control: engine={decimal_eq_engine!r}, postgres={decimal_eq_pg!r}')
print('PostgreSQL original-SQL same-descriptor DECIMAL equality and wrong-filter controls passed')

# Bind and submit the same original BIGINT AVG SQL at each complete snapshot.
avg_sql_queries = [subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'avg_sql_reference', '--', f'--sql-{index}'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip() for index in range(3)]
def avg_sql_cut(cut, index, query):
    if index != 1:
        return f"SELECT '{cut}:{index}:' || COALESCE('I' || value::text, 'N') FROM ({query}) AS result(value);"
    return (f"SELECT '{cut}:1:' || COALESCE(string_agg('G' || g::text || '|' || COALESCE('I' || value::text, 'N'), ',' ORDER BY g), '') "
            f'FROM ({query}) AS result(g,value);')
avg_sql_commands = ['CREATE TEMP TABLE items (g bigint, v bigint, other bigint);']
for cut in range(3):
    if cut == 1:
        avg_sql_commands.append('INSERT INTO items VALUES (1,1,9),(1,2,9),(1,2,9),(2,NULL,4);')
    elif cut == 2:
        avg_sql_commands.append("DO $$ BEGIN DELETE FROM items WHERE v=1; IF NOT FOUND THEN RAISE EXCEPTION 'missing AVG preimage'; END IF; END $$;")
    for index, query in enumerate(avg_sql_queries):
        avg_sql_commands.append(avg_sql_cut(cut, index, query))
    if cut == 1:
        avg_sql_commands.append(avg_sql_cut(cut, 0, 'SELECT AVG(other) FROM items'))
        avg_sql_commands.append(avg_sql_cut(cut, 2, 'SELECT AVG(other + 1) FROM items'))
        avg_sql_commands.append(avg_sql_cut(cut, 2, 'SELECT AVG(v) FROM items'))
avg_sql_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(avg_sql_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
avg_sql_reference = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'avg_sql_reference'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(avg_sql_pg) != 12 or
    avg_sql_reference != [line for i, line in enumerate(avg_sql_pg) if i not in (6, 7, 8)] or
    avg_sql_pg[3] == avg_sql_pg[6] or avg_sql_pg[5] in (avg_sql_pg[7], avg_sql_pg[8])):
    raise AssertionError(f'bound BIGINT AVG SQL mismatch or wrong-column control: reference={avg_sql_reference!r}, postgres={avg_sql_pg!r}')
print('PostgreSQL original-SQL BIGINT AVG reference cuts and wrong-column control passed')

# Key-dropping direct SUM: execute the exact bound query at complete cuts.
collapsed_sum_query = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'sum_collapsing', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
collapsed_sum_expr_query = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'sum_collapsing', '--', '--sql-expr'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
def collapsed_sum_cut(kind, cut, query):
    return (
        f"SELECT '{kind}:{cut}|' || COALESCE(string_agg(record, ',' ORDER BY record COLLATE \"C\"), '') "
        f"FROM (SELECT COALESCE('I' || total::text, 'N') || ':' || count(*)::text AS record "
        f"FROM ({query}) AS result(total) GROUP BY total) AS grouped;"
    )
collapsed_sum_commands = []
for kind, ty in enumerate(['bigint', 'numeric(8,2)', 'bigint']):
    query = collapsed_sum_expr_query if kind == 2 else collapsed_sum_query
    wrong_query = 'SELECT SUM(other + 1) FROM items GROUP BY g' if kind == 2 else 'SELECT SUM(other) FROM items GROUP BY g'
    collapsed_sum_commands.extend([
        f'CREATE TEMP TABLE items (g bigint, v {ty}, other {ty});',
        collapsed_sum_cut(kind, 0, query),
        'BEGIN;',
        'INSERT INTO items VALUES (1,4,8),(2,4,9),(NULL,NULL,7);',
        'COMMIT;',
        collapsed_sum_cut(kind, 1, query),
        collapsed_sum_cut(kind, 1, wrong_query),
        'BEGIN;',
        "DO $$ DECLARE n bigint; BEGIN DELETE FROM items WHERE g=1 AND v=4 AND other=8; GET DIAGNOSTICS n = ROW_COUNT; IF n <> 1 THEN RAISE EXCEPTION 'missing SUM preimage'; END IF; END $$;",
        'INSERT INTO items VALUES (1,5,6);',
        'COMMIT;',
        collapsed_sum_cut(kind, 2, query),
        'BEGIN;',
        "DO $$ DECLARE n bigint; BEGIN DELETE FROM items WHERE (g=1 AND v=5 AND other=6) OR (g=2 AND v=4 AND other=9) OR (g IS NULL AND v IS NULL AND other=7); GET DIAGNOSTICS n = ROW_COUNT; IF n <> 3 THEN RAISE EXCEPTION 'missing SUM preimages'; END IF; END $$;",
        'COMMIT;',
        collapsed_sum_cut(kind, 3, query),
        'DROP TABLE items;',
    ])
collapsed_sum_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(collapsed_sum_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
collapsed_sum_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'sum_collapsing'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(collapsed_sum_pg) != 15 or
    collapsed_sum_engine != [line for i, line in enumerate(collapsed_sum_pg) if i not in (2, 7, 12)] or
    any(collapsed_sum_pg[i] == collapsed_sum_pg[i + 1] for i in (1, 6, 11))):
    raise AssertionError(f'collapsed SUM cuts or wrong-column control failed: engine={collapsed_sum_engine!r}, postgres={collapsed_sum_pg!r}')
print('PostgreSQL original-SQL key-dropping BIGINT/DECIMAL and BIGINT expression SUM cuts and wrong-column controls passed')

# SQL-bound filtered AVG: compare original SQL complete cuts and wrong controls.
avg_where_queries = [subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'avg_where_postgres', '--', f'--sql-{index}'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip() for index in range(2)]
def avg_where_cut(kind, cut, query):
    return (
        f"SELECT '{kind}:{cut}|' || COALESCE(string_agg(record, ',' ORDER BY record COLLATE \"C\"), '') "
        f"FROM (SELECT COALESCE('I' || value::text, 'N') || ':' || count(*)::text AS record "
        f"FROM ({query}) AS result(value) GROUP BY value) AS grouped;"
    )
avg_where_commands = []
for kind, ty in enumerate(['bigint', 'numeric(8,2)']):
    wrong_filter = ('SELECT AVG(v + 1) FROM items WHERE NOT flag GROUP BY g' if kind == 0
                    else 'SELECT AVG(v) FROM items WHERE NOT flag GROUP BY g')
    wrong_arg = ('SELECT AVG(other + 1) FROM items WHERE flag GROUP BY g' if kind == 0
                 else 'SELECT AVG(other) FROM items WHERE flag GROUP BY g')
    avg_where_commands.extend([
        f'CREATE TEMP TABLE items (g bigint NOT NULL, v {ty}, other {ty}, flag boolean);',
        avg_where_cut(kind, 0, avg_where_queries[kind]),
        'INSERT INTO items VALUES (1,1,8,true),(2,1,9,true),(3,NULL,7,true),(4,99,6,false),(5,99,5,NULL);',
        avg_where_cut(kind, 1, avg_where_queries[kind]),
        avg_where_cut(kind, 1, wrong_filter),
        avg_where_cut(kind, 1, wrong_arg),
        "DO $$ BEGIN DELETE FROM items WHERE g=1; IF NOT FOUND THEN RAISE EXCEPTION 'missing AVG preimage'; END IF; END $$;",
        avg_where_cut(kind, 2, avg_where_queries[kind]),
        'DROP TABLE items;',
    ])
avg_where_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(avg_where_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
avg_where_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'avg_where_postgres'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(avg_where_pg) != 10 or
    avg_where_engine != [line for i, line in enumerate(avg_where_pg) if i not in (2, 3, 7, 8)] or
    any(avg_where_pg[i] == avg_where_pg[j] for i, j in [(1, 2), (1, 3), (6, 7), (6, 8)])):
    raise AssertionError(f'filtered AVG cuts or wrong controls failed: engine={avg_where_engine!r}, postgres={avg_where_pg!r}')
print('PostgreSQL original-SQL filtered AVG cuts and wrong-filter/argument controls passed')

# Original SQL with a total computed join key, plus wrong-key controls.
computed_key_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'computed_key_postgres', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
wrong_threshold = 'SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v > 1) = r.enabled'
wrong_side = 'SELECT COUNT(*) FROM lefts l JOIN rights r ON (r.id > 0) = r.enabled'
def computed_key_cut(cut, query):
    return f"SELECT '{cut}|' || n::text || ':1' FROM ({query}) AS result(n);"
computed_key_commands = [
    'CREATE TEMP TABLE lefts (id bigint NOT NULL, v bigint);',
    'CREATE TEMP TABLE rights (id bigint NOT NULL, enabled boolean);',
    computed_key_cut(0, computed_key_sql),
    'INSERT INTO lefts VALUES (1,1),(1,1),(2,-1),(3,NULL);',
    'INSERT INTO rights VALUES (1,true),(1,true),(1,true),(2,false);',
    computed_key_cut(1, computed_key_sql),
    computed_key_cut(1, wrong_threshold),
    computed_key_cut(1, wrong_side),
    "DO $$ BEGIN DELETE FROM lefts WHERE ctid=(SELECT ctid FROM lefts WHERE id=1 LIMIT 1); IF NOT FOUND THEN RAISE EXCEPTION 'missing left preimage'; END IF; DELETE FROM rights WHERE ctid=(SELECT ctid FROM rights WHERE id=1 LIMIT 1); IF NOT FOUND THEN RAISE EXCEPTION 'missing right preimage'; END IF; END $$;",
    computed_key_cut(2, computed_key_sql),
]
computed_key_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(computed_key_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
computed_key_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'computed_key_postgres'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(computed_key_pg) != 5 or computed_key_engine != [computed_key_pg[i] for i in (0, 1, 4)] or
    computed_key_pg[1] in (computed_key_pg[2], computed_key_pg[3])):
    raise AssertionError(f'computed-key COUNT or wrong-key controls failed: engine={computed_key_engine!r}, postgres={computed_key_pg!r}')
print('PostgreSQL original-SQL computed-key COUNT and wrong-key controls passed')

# Direct COUNT(expression): submit the exact SQL bound by the Rust transcript.
count_expr_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'count_expression', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
wrong_count_expr_sql = 'SELECT COUNT(other + 1) FROM items WHERE flag > 0 GROUP BY g'
def count_expr_cut(cut, query):
    return (f"SELECT '{cut}|' || COALESCE(string_agg(n::text || ':' || multiplicity::text, ',' ORDER BY n), '') "
            f"FROM (SELECT n, count(*) AS multiplicity FROM ({query}) AS q(n) GROUP BY n) AS groups;")
count_expr_commands = [
    'CREATE TEMP TABLE items (g bigint, v bigint, flag bigint, other bigint);',
    count_expr_cut(0, count_expr_sql),
    'BEGIN;',
    'INSERT INTO items VALUES (1,4,1,9),(2,4,1,8),(3,NULL,1,7),(4,9223372036854775807,0,8),(5,9223372036854775807,NULL,9);',
    'COMMIT;',
    count_expr_cut(1, count_expr_sql),
    count_expr_cut(1, wrong_count_expr_sql),
    f"DO $$ BEGIN INSERT INTO items VALUES (6,9223372036854775807,1,NULL); PERFORM * FROM ({count_expr_sql}) AS q; RAISE EXCEPTION 'COUNT expression must overflow'; EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END $$;",
    'BEGIN;',
    "DO $$ DECLARE n bigint; BEGIN DELETE FROM items WHERE g=1 AND v=4 AND flag=1 AND other=9; GET DIAGNOSTICS n = ROW_COUNT; IF n <> 1 THEN RAISE EXCEPTION 'missing COUNT preimage'; END IF; END $$;",
    'INSERT INTO items VALUES (1,NULL,1,9);',
    'COMMIT;',
    count_expr_cut(2, count_expr_sql),
    'BEGIN;',
    "DO $$ DECLARE n bigint; BEGIN DELETE FROM items; GET DIAGNOSTICS n = ROW_COUNT; IF n <> 5 THEN RAISE EXCEPTION 'unexpected COUNT preimage count'; END IF; END $$;",
    'COMMIT;',
    count_expr_cut(3, count_expr_sql),
]
count_expr_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(count_expr_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
count_expr_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'count_expression'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(count_expr_pg) != 5 or count_expr_engine != count_expr_pg[:2] + count_expr_pg[3:] or count_expr_pg[1] == count_expr_pg[2]:
    raise AssertionError(f'COUNT expression cuts or wrong-column control failed: engine={count_expr_engine!r}, postgres={count_expr_pg!r}')
print('PostgreSQL original-SQL COUNT(expression) cuts and wrong-column control passed')

# Original filtered join COUNT(expression), including a distinguishable wrong argument.
filtered_count_query = 'SELECT c.region, COUNT(o.score + 1) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled GROUP BY c.region'
filtered_count_wrong = 'SELECT c.region, COUNT(o.customer_id + 1) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled GROUP BY c.region'
filtered_count_generated_query = 'SELECT t.region, COUNT(t.adjusted) AS n FROM (SELECT c.region, o.score + 1 AS adjusted, o.customer_id AS customer_id FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled) t GROUP BY t.region'
filtered_count_generated_wrong = 'SELECT t.region, COUNT(t.customer_id + 1) AS n FROM (SELECT c.region, o.score + 1 AS adjusted, o.customer_id AS customer_id FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled) t GROUP BY t.region'
def filtered_count_cut(label, query):
    return f"SELECT '{label}|' || COALESCE(string_agg(region || ':' || n::text, ',' ORDER BY region), '') FROM ({query}) AS q;"
filtered_count_commands = [
    'CREATE TEMP TABLE customers (customer_id bigint, region text);',
    'CREATE TEMP TABLE orders (customer_id bigint, enabled boolean, score bigint);',
    filtered_count_cut('0', filtered_count_query),
    'BEGIN;',
    "INSERT INTO customers VALUES (7,'North');",
    'INSERT INTO orders VALUES (7,true,NULL),(7,true,NULL),(7,false,9223372036854775807);',
    'COMMIT;',
    filtered_count_cut('1', filtered_count_query),
    filtered_count_cut('wrong', filtered_count_wrong),
    'BEGIN;',
    "UPDATE customers SET region='South' WHERE customer_id=7;",
    'UPDATE orders SET score=4 WHERE enabled AND score IS NULL;',
    'COMMIT;',
    filtered_count_cut('2', filtered_count_query),
    'BEGIN;',
    "UPDATE customers SET region='East' WHERE customer_id=7;",
    'UPDATE orders SET enabled=true WHERE NOT enabled;',
    f"DO $$ BEGIN PERFORM * FROM ({filtered_count_query}) AS q; RAISE EXCEPTION 'filtered COUNT expression must overflow'; EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END $$;",
    'ROLLBACK;',
    filtered_count_cut('rollback', filtered_count_query),
    'BEGIN;',
    "UPDATE customers SET region='East' WHERE customer_id=7;",
    'UPDATE orders SET enabled=true, score=6 WHERE NOT enabled;',
    'COMMIT;',
    filtered_count_cut('3', filtered_count_query),
    'BEGIN;',
    'DELETE FROM customers;',
    'DELETE FROM orders;',
    'COMMIT;',
    filtered_count_cut('4', filtered_count_query),
]
filtered_count_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(filtered_count_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
filtered_count_engine_output = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'filtered_join_count_expr'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
filtered_count_engine = [line for line in filtered_count_engine_output if not line.startswith('g')]
filtered_count_generated_engine = [line for line in filtered_count_engine_output if line.startswith('g')]
def filtered_count_cuts_match(pg, engine):
    return (
        len(pg) == 7
        and pg[:4] + pg[5:] == engine
        and pg[4] == 'rollback|South:2'
        and pg[1][2:] != pg[2][6:]
    )
if not filtered_count_cuts_match(filtered_count_pg, filtered_count_engine):
    raise AssertionError(f'original filtered join COUNT(expression) or wrong-argument control failed: engine={filtered_count_engine!r}, postgres={filtered_count_pg!r}')
filtered_count_bad_initial = filtered_count_engine.copy()
filtered_count_bad_initial[0] = '0|unexpected:0'
if filtered_count_cuts_match(filtered_count_pg, filtered_count_bad_initial):
    raise AssertionError('filtered COUNT checker failed to detect incorrect initial output')
print('PostgreSQL original filtered join COUNT(expression) cuts and wrong-argument control passed')

# Replay one retained generated history through the same original SQL.
filtered_count_fixture_path = root / 'fixtures' / 'g1' / 'filtered-join-count-expression' / 'transactions.csv'
with filtered_count_fixture_path.open(newline='') as fixture_file:
    filtered_count_transactions = list(csv.reader(line for line in fixture_file if not line.startswith('#')))
for row in filtered_count_transactions:
    if len(row) != 6 or int(row[0]) not in range(4) or int(row[2]) == 0:
        raise ValueError('invalid generated filtered COUNT fixture epoch or weight')
    if row[1] == 'customer':
        if row[3] not in ('North', 'South', 'East', 'West') or row[4:] != ['', '']:
            raise ValueError('invalid generated filtered COUNT customer row')
    elif row[1] == 'order':
        if row[3] != '' or row[4] not in ('true', 'false') or row[5] == '':
            raise ValueError('invalid generated filtered COUNT order row')
        if row[5] != 'NULL':
            int(row[5])
    else:
        raise ValueError('invalid generated filtered COUNT relation')

filtered_count_generated_commands = [
    'CREATE TEMP TABLE customers (customer_id bigint, region text);',
    'CREATE TEMP TABLE orders (customer_id bigint, enabled boolean, score bigint);',
    filtered_count_cut('g0', filtered_count_generated_query),
]
for epoch in range(4):
    filtered_count_generated_commands.append('BEGIN;')
    for row_epoch, relation, weight, region, enabled, score in filtered_count_transactions:
        if int(row_epoch) != epoch:
            continue
        weight = int(weight)
        if relation == 'customer':
            target = 'customers'
            predicate = f"customer_id=7 AND region='{region}'"
            values = f"7, '{region}'"
        else:
            target = 'orders'
            score_predicate = 'score IS NULL' if score == 'NULL' else f'score={int(score)}'
            predicate = f'customer_id=7 AND enabled={enabled} AND {score_predicate}'
            score_value = 'NULL' if score == 'NULL' else str(int(score))
            values = f'7, {enabled}, {score_value}'
        if weight > 0:
            filtered_count_generated_commands.extend(
                f'INSERT INTO {target} VALUES ({values});' for _ in range(weight)
            )
        else:
            deleted = -weight
            filtered_count_generated_commands.append(
                f"DO $$ DECLARE deleted_rows bigint; BEGIN DELETE FROM {target} "
                f"WHERE ctid IN (SELECT ctid FROM {target} WHERE {predicate} LIMIT {deleted}); "
                f"GET DIAGNOSTICS deleted_rows = ROW_COUNT; IF deleted_rows <> {deleted} "
                "THEN RAISE EXCEPTION 'generated filtered COUNT retraction mismatch'; END IF; END $$;"
            )
    filtered_count_generated_commands.append('COMMIT;')
    filtered_count_generated_commands.append(filtered_count_cut(f'g{epoch + 1}', filtered_count_generated_query))
    if epoch == 0:
        filtered_count_generated_commands.append(filtered_count_cut('gwrong', filtered_count_generated_wrong))
filtered_count_generated_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(filtered_count_generated_commands), text=True, capture_output=True,
    check=True, env=os.environ,
).stdout.splitlines()
filtered_count_generated_pg_cuts = [
    line for line in filtered_count_generated_pg if not line.startswith('gwrong|')
]
filtered_count_generated_wrong = next(
    line for line in filtered_count_generated_pg if line.startswith('gwrong|')
)
if (filtered_count_generated_engine != filtered_count_generated_pg_cuts
        or filtered_count_generated_pg_cuts[1].partition('|')[2]
        == filtered_count_generated_wrong.partition('|')[2]):
    raise AssertionError(
        'generated original filtered join COUNT SQL or wrong-argument control failed: '
        f'engine={filtered_count_generated_engine!r}, postgres={filtered_count_generated_pg!r}'
    )
print('PostgreSQL original SQL matches the retained generated filtered join COUNT history and wrong-argument control')

# Filtered self-join with distinct alias keys and a wrong-key control.
self_expr_query = 'SELECT a.left_key, COUNT(b.score + 1) AS n FROM items a JOIN items b ON a.left_key = b.right_key WHERE b.enabled GROUP BY a.left_key'
self_expr_wrong = 'SELECT a.left_key, COUNT(b.score + 1) AS n FROM items a JOIN items b ON a.left_key = b.left_key WHERE b.enabled GROUP BY a.left_key'
def self_expr_cut(label, query):
    return f"SELECT '{label}|' || COALESCE(string_agg(left_key::text || ':' || n::text, ',' ORDER BY left_key), '') FROM ({query}) AS q;"
self_expr_commands = [
    'CREATE TEMP TABLE items (left_key bigint, right_key bigint, enabled boolean, score bigint);',
    self_expr_cut('0', self_expr_query),
    'INSERT INTO items VALUES (1,2,true,4),(2,1,false,9223372036854775807);',
    self_expr_cut('1', self_expr_query), self_expr_cut('wrong', self_expr_wrong),
    'UPDATE items SET enabled=true, score=6 WHERE left_key=2;',
    self_expr_cut('2', self_expr_query),
    'DELETE FROM items;', self_expr_cut('3', self_expr_query),
]
self_expr_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(self_expr_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
self_expr_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'filtered_self_join_expression'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
def self_expr_cuts_match(pg, engine):
    return len(pg) == 5 and engine == pg[:2] + pg[3:] and pg[1][2:] != pg[2][6:]
if not self_expr_cuts_match(self_expr_pg, self_expr_engine):
    raise AssertionError(f'filtered self-join cuts or wrong-key control failed: engine={self_expr_engine!r}, postgres={self_expr_pg!r}')
self_expr_bad_initial = self_expr_engine.copy()
self_expr_bad_initial[0] = '0|unexpected:1'
if self_expr_cuts_match(self_expr_pg, self_expr_bad_initial):
    raise AssertionError('filtered self-join checker failed to detect incorrect initial output')
print('PostgreSQL original filtered different-key self-join COUNT(expression) and wrong-key control passed')

# Typed grouped BIGINT AVG followed by a key-dropping projection. This checks
# the engine and reference; SQL binding of AVG is not exercised here.
avg_projection_query = 'SELECT AVG(v) FROM avg_projection_items GROUP BY g'
avg_projection_wrong = 'SELECT AVG(other) FROM avg_projection_items GROUP BY g'
def avg_projection_cut(label, query):
    return f"SELECT '{label}:' || COALESCE(string_agg(COALESCE('I' || x::text, 'N'), ',' ORDER BY COALESCE('I' || x::text, 'N')), '') FROM ({query}) AS q(x);"
avg_projection_commands = [
    'CREATE TEMP TABLE avg_projection_items (g bigint, v bigint, other bigint);',
    avg_projection_cut('0', avg_projection_query),
    'BEGIN;',
    'INSERT INTO avg_projection_items VALUES (1,1,9),(1,1,9),(1,2,9),(1,2,9),(2,1,8),(2,2,8),(NULL,NULL,7);',
    'COMMIT;',
    avg_projection_cut('1', avg_projection_query),
    avg_projection_cut('wrong', avg_projection_wrong),
    'BEGIN;',
    'DELETE FROM avg_projection_items WHERE ctid IN (SELECT ctid FROM avg_projection_items WHERE g=1 AND v=2 AND other=9 LIMIT 1);',
    'DELETE FROM avg_projection_items WHERE g=2 AND v=2 AND other=8;',
    'INSERT INTO avg_projection_items VALUES (2,4,8);',
    'COMMIT;',
    avg_projection_cut('2', avg_projection_query),
    'BEGIN;',
    'DELETE FROM avg_projection_items;',
    'COMMIT;',
    avg_projection_cut('3', avg_projection_query),
]
avg_projection_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(avg_projection_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
avg_projection_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'avg_projection_postgres'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(avg_projection_pg) != 5:
    raise AssertionError(f'unexpected projected AVG PostgreSQL output: {avg_projection_pg!r}')
avg_projection_negative = avg_projection_pg.pop(2)
if avg_projection_pg != avg_projection_engine or avg_projection_negative.removeprefix('wrong:') == avg_projection_pg[1].removeprefix('1:'):
    raise AssertionError(f'projected AVG mismatch or wrong-column control failed: engine={avg_projection_engine!r}, postgres={avg_projection_pg!r}, wrong={avg_projection_negative!r}')
print('PostgreSQL grouped projected BIGINT AVG cuts and wrong-column control passed')

# Submit the original composite-key SQL, independently of the binder's plan.
composite_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'composite_join_sql', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
composite_wrong_sql = 'SELECT l.value, r.value FROM lefts l JOIN rights r ON l.id = r.id'
def composite_sql_cut(label, query):
    return f"SELECT '{label}|' || COALESCE(string_agg(a::text || ':' || b::text || ':' || n::text, ',' ORDER BY a,b), '') FROM (SELECT a,b,count(*) n FROM ({query}) AS q(a,b) GROUP BY a,b) AS bag;"
composite_sql_commands = [
    'CREATE TEMP TABLE lefts (id bigint, value bigint);',
    'CREATE TEMP TABLE rights (id bigint, value bigint);',
    composite_sql_cut('0', composite_sql),
    'BEGIN;',
    'INSERT INTO lefts VALUES (5,10),(5,10),(5,20),(NULL,10);',
    'INSERT INTO rights VALUES (5,10),(5,10),(5,10),(5,20),(NULL,10);',
    'COMMIT;',
    composite_sql_cut('1', composite_sql),
    composite_sql_cut('wrong', composite_wrong_sql),
    'BEGIN;',
    'DELETE FROM lefts WHERE ctid IN (SELECT ctid FROM lefts WHERE id=5 AND value=10 LIMIT 1);',
    'INSERT INTO rights VALUES (5,10);',
    'DELETE FROM rights WHERE id=5 AND value=20;',
    'COMMIT;',
    composite_sql_cut('2', composite_sql),
    'BEGIN;',
    'DELETE FROM lefts;',
    'DELETE FROM rights;',
    'COMMIT;',
    composite_sql_cut('3', composite_sql),
]
composite_sql_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(composite_sql_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
composite_sql_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'composite_join_sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(composite_sql_pg) != 5:
    raise AssertionError(f'unexpected composite SQL PostgreSQL output: {composite_sql_pg!r}')
composite_sql_negative = composite_sql_pg.pop(2)
if composite_sql_pg != composite_sql_engine or composite_sql_negative.removeprefix('wrong|') == composite_sql_pg[1].removeprefix('1|'):
    raise AssertionError(f'composite SQL mismatch or missing-key control failed: engine={composite_sql_engine!r}, postgres={composite_sql_pg!r}, wrong={composite_sql_negative!r}')
print('PostgreSQL original composite-key SQL cuts and missing-key control passed')
# Independent typed composite-key join transcript.
composite_query = 'SELECT l.v AS a, r.v AS b FROM composite_left l JOIN composite_right r ON l.k1 = r.k1 AND l.k2 = r.k2'
composite_wrong = 'SELECT l.v AS a, r.v AS b FROM composite_left l JOIN composite_right r ON l.k1 = r.k1'
def composite_cut(label, query):
    return f"SELECT '{label}|' || COALESCE(string_agg(a::text || ':' || b::text || ':' || n::text, ',' ORDER BY a, b), '') FROM (SELECT a, b, count(*) AS n FROM ({query}) AS q GROUP BY a,b) AS bag;"
composite_commands = [
    'CREATE TEMP TABLE composite_left (k1 bigint, k2 bigint, v bigint);',
    'CREATE TEMP TABLE composite_right (k1 bigint, k2 bigint, v bigint);',
    composite_cut('0', composite_query),
    'BEGIN;',
    'INSERT INTO composite_left VALUES (1,1,10),(1,1,10),(1,2,11),(1,NULL,12);',
    'INSERT INTO composite_right VALUES (1,1,20),(1,1,20),(1,2,21),(1,NULL,22);',
    'COMMIT;',
    composite_cut('1', composite_query),
    composite_cut('wrong', composite_wrong),
    'BEGIN;',
    'DELETE FROM composite_left WHERE ctid IN (SELECT ctid FROM composite_left WHERE k1=1 AND k2=1 AND v=10 LIMIT 1);',
    'INSERT INTO composite_left VALUES (1,2,10);',
    'DELETE FROM composite_right WHERE ctid IN (SELECT ctid FROM composite_right WHERE k1=1 AND k2=1 AND v=20 LIMIT 1);',
    'INSERT INTO composite_right VALUES (1,2,20);',
    'COMMIT;',
    composite_cut('2', composite_query),
    'BEGIN;',
    'DELETE FROM composite_left;',
    'DELETE FROM composite_right;',
    'COMMIT;',
    composite_cut('3', composite_query),
]
composite_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(composite_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
composite_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'join_composite_postgres'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(composite_pg) != 5:
    raise AssertionError(f'unexpected composite join PostgreSQL output: {composite_pg!r}')
composite_negative = composite_pg.pop(2)
if composite_pg != composite_engine or composite_negative.removeprefix('wrong|') == composite_pg[1].removeprefix('1|'):
    raise AssertionError(f'composite join mismatch or missing-key control failed: engine={composite_engine!r}, postgres={composite_pg!r}, wrong={composite_negative!r}')
print('PostgreSQL typed composite join cuts and missing-key control passed')

# The exact SQL is supplied to both the binder and PostgreSQL independently.
negative_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'negative_literal_sql', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
negative_wrong = 'SELECT other + (-5) FROM items WHERE other > -(2147483648)'
def negative_cut(label, query):
    return f"SELECT '{label}|' || COALESCE(string_agg(x::text || ':' || n::text, ',' ORDER BY x), '') FROM (SELECT x, count(*) AS n FROM ({query}) AS q(x) GROUP BY x) AS bag;"
negative_commands = [
    'CREATE TEMP TABLE items (v bigint, other bigint);',
    negative_cut('0', negative_sql),
    'BEGIN;',
    'INSERT INTO items VALUES (-2,7),(-2,7),(6,7),(NULL,7),(-2147483648,7);',
    'COMMIT;',
    negative_cut('1', negative_sql),
    negative_cut('wrong', negative_wrong),
    'BEGIN;',
    'DELETE FROM items WHERE ctid IN (SELECT ctid FROM items WHERE v=-2 AND other=7 LIMIT 1);',
    'INSERT INTO items VALUES (3,9);',
    'COMMIT;',
    negative_cut('2', negative_sql),
    'BEGIN;',
    'DELETE FROM items;',
    'COMMIT;',
    negative_cut('3', negative_sql),
    "SELECT pg_typeof(-2147483648)::text || '|' || pg_typeof(-2147483649)::text || '|' || pg_typeof(-(9223372036854775808))::text || '|' || pg_typeof(-9223372036854775809)::text;",
]
negative_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(negative_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
negative_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'negative_literal_sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(negative_pg) != 6 or negative_pg.pop() != 'integer|bigint|bigint|numeric':
    raise AssertionError(f'negative literal PostgreSQL type boundary mismatch: {negative_pg!r}')
negative_control = negative_pg.pop(2)
if negative_pg != negative_engine or negative_control.removeprefix('wrong|') == negative_pg[1].removeprefix('1|'):
    raise AssertionError(f'negative literal cuts or wrong-column control failed: engine={negative_engine!r}, postgres={negative_pg!r}, wrong={negative_control!r}')
negative_overflow = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose', '-q', '-A', '-t', '-d', 'postgres'],
    input='SELECT (-9223372036854775804)::bigint + (-5);', text=True, capture_output=True, env=os.environ,
)
if negative_overflow.returncode == 0 or '22003' not in negative_overflow.stderr:
    raise AssertionError(f'PostgreSQL BIGINT underflow was not reported: {negative_overflow!r}')
print('PostgreSQL original negative literal SQL cuts, types, underflow and wrong-column control passed')

# Constant arithmetic is checked before the first row, unlike a filtered
# column addition. Keep the original SQL in sync with rock-sql/tests/binding.rs.
constant_overflow = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose', '-q', '-A', '-t', '-d', 'postgres'],
    input="""CREATE TEMP TABLE orders (amount bigint);
SELECT COUNT(9223372036854775807 + 0), SUM(amount) FROM orders WHERE amount > 0;
SELECT COUNT(9223372036854775807 + 1), SUM(amount) FROM orders WHERE amount > 0;
""", text=True, capture_output=True, env=os.environ,
)
if (constant_overflow.stdout.splitlines() != ['0|'] or constant_overflow.returncode != 3
        or '22003' not in constant_overflow.stderr):
    raise AssertionError(f'PostgreSQL empty-input BIGINT control failed: {constant_overflow!r}')
print('PostgreSQL empty-input BIGINT constant and overflow checks passed')

union_constant_overflow = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose', '-q', '-A', '-t', '-d', 'postgres'],
    input="""CREATE TEMP TABLE orders (amount bigint);
SELECT COUNT(*) FROM (
    SELECT 9223372036854775807 + 1 AS x FROM orders
    UNION ALL SELECT amount FROM orders
) d;
""",
    text=True,
    capture_output=True,
    env=os.environ,
    check=False,
)
if (
    union_constant_overflow.returncode != 3
    or '22003:' not in union_constant_overflow.stderr
    or union_constant_overflow.stdout
):
    raise AssertionError(f'PostgreSQL derived UNION BIGINT overflow was not reported: {union_constant_overflow!r}')
print('PostgreSQL empty-input derived UNION BIGINT overflow check passed')

# Exact original SQL for the selected SMALLINT/INTEGER projection and filter.
narrow_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'narrow_sql', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
narrow_group_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'narrow_sql', '--', '--group-sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
def narrow_group_cut(cut, query):
    return f"SELECT '{cut}|' || COALESCE(string_agg(COALESCE(s::text,'N') || ':' || n::text, ',' ORDER BY s NULLS FIRST), '') FROM ({query}) grouped;"
def narrow_cut(cut, query):
    return f"SELECT '{cut}|' || COALESCE(string_agg(COALESCE(s::text,'N') || ':' || COALESCE(i::text,'N') || ':' || n::text, ',' ORDER BY s NULLS FIRST, i NULLS FIRST), '') FROM (SELECT s, i, count(*) AS n FROM ({query}) q GROUP BY s,i) bag;"
narrow_commands = [
    'CREATE TEMP TABLE items (s smallint, s2 smallint, i integer);',
    narrow_cut(0, narrow_sql),
    narrow_group_cut(0, narrow_group_sql),
    'INSERT INTO items VALUES (-32768,-32768,-2147483648),(-32768,-32768,-2147483648),(32767,0,2147483647),(NULL,NULL,NULL),(32767,32767,NULL);',
    narrow_cut(1, narrow_sql),
    narrow_cut(1, 'SELECT s, i FROM items WHERE s = s'),
    f"SELECT pg_typeof(s)::text || '|' || pg_typeof(i)::text FROM ({narrow_sql}) q LIMIT 1;",
    narrow_group_cut(1, narrow_group_sql),
    narrow_group_cut(1, 'SELECT s, COUNT(*) AS n FROM items GROUP BY s'),
    'DELETE FROM items WHERE ctid IN (SELECT ctid FROM items WHERE s=-32768 LIMIT 1); INSERT INTO items VALUES (0,0,2147483647);',
    narrow_cut(2, narrow_sql),
    narrow_group_cut(2, narrow_group_sql),
]
narrow_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(narrow_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
narrow_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'narrow_sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
narrow_group_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'narrow_sql', '--', '--group'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(narrow_pg) != 9 or narrow_pg[4] != 'smallint|integer' or
        narrow_engine != [narrow_pg[0], narrow_pg[2], narrow_pg[7]] or narrow_pg[2] == narrow_pg[3] or
        narrow_group_engine != [narrow_pg[1], narrow_pg[5], narrow_pg[8]] or narrow_pg[5] == narrow_pg[6]):
    raise AssertionError(f'narrow SQL cuts/types or wrong controls failed: engine={narrow_engine!r}, grouped={narrow_group_engine!r}, postgres={narrow_pg!r}')
print('PostgreSQL original-SQL narrow projection/filter and grouped COUNT cuts, types and wrong controls passed')

# SQL-bound UNION -> JOIN -> COUNT engine cuts compared with the original SQL.
union_join_count_sql = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'union_join_count_postgres', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
union_join_count_wrong_branch = 'SELECT COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujr) u JOIN ujr t ON u.k = t.k'
union_join_count_wrong_key = 'SELECT COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujs) u JOIN ujr t ON u.k = t.id'
union_join_count_wrong_count = 'SELECT COUNT(*) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujs) u JOIN ujr t ON u.k = t.k'
def union_join_count_cut(cut, query):
    return f"SELECT '{cut}|' || n::text FROM ({query}) result(n);"
union_join_count_commands = [
    'CREATE TEMP TABLE ujr (k bigint, id bigint, v bigint);',
    'CREATE TEMP TABLE ujs (k bigint, id bigint, v bigint);',
    union_join_count_cut(0, union_join_count_sql),
    'INSERT INTO ujr VALUES (7,1,1); INSERT INTO ujs VALUES (7,2,NULL);',
    union_join_count_cut(1, union_join_count_sql),
    union_join_count_cut(1, union_join_count_wrong_branch),
    union_join_count_cut(1, union_join_count_wrong_key),
    union_join_count_cut(1, union_join_count_wrong_count),
    'INSERT INTO ujr VALUES (7,1,1);', union_join_count_cut(2, union_join_count_sql),
    'DELETE FROM ujr WHERE ctid IN (SELECT ctid FROM ujr WHERE k=7 AND id=1 AND v=1 LIMIT 1); DELETE FROM ujs;',
    union_join_count_cut(3, union_join_count_sql),
]
union_join_count_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'],
    input='\n'.join(union_join_count_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
union_join_count_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'union_join_count_postgres'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(union_join_count_pg) != 7 or
        union_join_count_engine != [union_join_count_pg[i] for i in (0, 1, 5, 6)] or
        any(union_join_count_pg[1] == union_join_count_pg[i] for i in (2, 3, 4))):
    raise AssertionError(f'UNION join COUNT cuts or wrong controls failed: engine={union_join_count_engine!r}, postgres={union_join_count_pg!r}')
print('PostgreSQL original-SQL UNION join COUNT bound-engine cuts and wrong-branch/key/COUNT controls passed')

# Compare the exact original filtered COUNT query used by the incremental plan.
filtered_direct_query = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'count_filter_incremental', '--', '--query'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
filtered_direct_incremental = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'count_filter_incremental'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
def filtered_direct_count_cut(cut, query):
    return (f"SELECT '{cut}|' || COALESCE(string_agg(record, ',' ORDER BY record COLLATE \"C\"), '') "
            "FROM (SELECT (CASE WHEN g IS NULL THEN 'N' ELSE 'I' || g::text END) || ':' || n::text AS record "
            f'FROM ({query}) AS result(g, n)) AS encoded;')
filtered_direct_sql = ['CREATE TEMP TABLE t (g bigint, v bigint);', filtered_direct_count_cut(0, filtered_direct_query),
    'INSERT INTO t VALUES (1,2),(1,2),(2,3),(1,1),(NULL,NULL);',
    filtered_direct_count_cut(1, filtered_direct_query),
    filtered_direct_count_cut('wrong', 'SELECT g, COUNT(v) FROM t WHERE v >= 1 GROUP BY g'),
    'DELETE FROM t WHERE ctid = (SELECT ctid FROM t WHERE g=1 AND v=2 LIMIT 1);',
    'INSERT INTO t VALUES (NULL,2);', filtered_direct_count_cut(2, filtered_direct_query),
    'DELETE FROM t;', filtered_direct_count_cut(3, filtered_direct_query)]
filtered_direct_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(filtered_direct_sql), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if (len(filtered_direct_pg) != 5 or filtered_direct_incremental != filtered_direct_pg[:2] + filtered_direct_pg[3:]
        or filtered_direct_pg[2] != 'wrong|I1:3,I2:1'):
    raise AssertionError(f'filtered COUNT mismatch or wrong-filter control failed: incremental={filtered_direct_incremental!r}, postgres={filtered_direct_pg!r}')
print('PostgreSQL original-SQL filtered COUNT incremental cuts and wrong-filter control passed')


# Key-dropping COUNT: preserve the exact SQL bound by the engine.
collapsed_count_query = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'count_collapsed', '--', '--sql'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.strip()
wrong_collapsed_count = 'SELECT COUNT(v) FROM items GROUP BY v'
def collapsed_count_cut(cut, query):
    return (f"SELECT '{cut}|' || COALESCE(string_agg(n::text || ':' || w::text, ',' ORDER BY n), '') "
            f'FROM (SELECT n, count(*) AS w FROM ({query}) AS result(n) GROUP BY n) AS bag;')
collapsed_count_commands = [
    'CREATE TEMP TABLE items (g bigint, v bigint);',
    collapsed_count_cut(0, collapsed_count_query),
    'INSERT INTO items VALUES (1,10),(1,10),(2,10),(2,10),(3,NULL);',
    collapsed_count_cut(1, collapsed_count_query), collapsed_count_cut(1, wrong_collapsed_count),
    'DELETE FROM items WHERE ctid=(SELECT ctid FROM items WHERE g=1 AND v=10 LIMIT 1);',
    collapsed_count_cut(2, collapsed_count_query),
    'DELETE FROM items WHERE g=2 AND v=10;',
    collapsed_count_cut(3, collapsed_count_query),
    'DELETE FROM items WHERE g=1 OR g=3;',
    collapsed_count_cut(4, collapsed_count_query),
]
collapsed_count_pg = subprocess.run(
    ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
    input='\n'.join(collapsed_count_commands), text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
collapsed_count_engine = subprocess.run(
    ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'count_collapsed'],
    cwd=root, text=True, capture_output=True, check=True, env=os.environ,
).stdout.splitlines()
if len(collapsed_count_pg) != 6 or collapsed_count_engine != collapsed_count_pg[:2] + collapsed_count_pg[3:] or collapsed_count_pg[1] == collapsed_count_pg[2]:
    raise AssertionError(f'collapsed COUNT cuts or wrong-group control failed: engine={collapsed_count_engine!r}, postgres={collapsed_count_pg!r}')
print('PostgreSQL original-SQL key-dropping COUNT cuts and wrong-group control passed')

# Independently authored raw oracle and original derived-join SQL controls.
subprocess.run(['python3', str(root / 'scripts' / 'check-derived-join-sql.py')],
               cwd=root, check=True, env=os.environ)
# Compare original narrow-width SQL to both independent raw bags and actual engine cuts.
subprocess.run(['python3', '-B', str(root / 'scripts/check-narrow-join-postgres.py')], cwd=root, check=True, env=os.environ)
subprocess.run(['python3', '-B', str(root / 'scripts/check-narrow-union-join-postgres.py')], cwd=root, check=True, env=os.environ)

# Compare ordered UNION-role joins against independent raw bags and original PostgreSQL SQL.
subprocess.run(['python3', '-B', str(root / 'scripts/check-ordered-union-join-postgres.py')], cwd=root, check=True, env=os.environ)
# Original SQL joined BIGINT SUM against raw and incremental cuts.
subprocess.run(['python3', '-B', str(root / 'scripts/check-join-bigint-sum.py')], cwd=root, check=True, env=os.environ)

# Original narrow SUM/AVG SQL against independent raw and engine cuts.
subprocess.run(['python3', '-B', str(root / 'scripts/check-narrow-aggregate.py')], cwd=root, check=True, env=os.environ)

# Original joined narrow SUM SQL against independent raw and engine cuts.
subprocess.run(['python3', '-B', str(root / 'scripts/check-join-narrow-sum.py')], cwd=root, check=True, env=os.environ)

subprocess.run(['python3', '-B', str(root / 'scripts/check-postjoin-sum-independent.py')], cwd=root, check=True, env=os.environ)
subprocess.run(['python3', '-B', str(root / 'scripts/check-union-sum-independent.py')], cwd=root, check=True, env=os.environ)
subprocess.run(['python3', '-B', str(root / 'scripts/check-union-projection-independent.py')], cwd=root, check=True, env=os.environ)
subprocess.run(['python3', '-B', str(root / 'scripts/check-standalone-union-project-sql.py')], cwd=root, check=True, env=os.environ)
subprocess.run(['python3', '-B', str(root / 'scripts/check-ordered-union-sql-independent.py')], cwd=root, check=True, env=os.environ)
subprocess.run(['python3', '-B', str(root / 'scripts/check-staged-union-count-sql-independent.py')], cwd=root, check=True, env=os.environ)

# Original SQL same-descriptor DECIMAL cast equality and independent controls.
subprocess.run(['python3', '-B', str(root / 'scripts/check-decimal-cast-equality-sql.py')], cwd=root, check=True, env=os.environ)

# Original SQL ordered aggregate slots, complete cuts and binding controls.
subprocess.run(['python3', '-B', str(root / 'scripts/check-ordered-multi-postgres.py')], cwd=root, check=True, env=os.environ)

# Original SQL joined ordered aggregate pair and wrong-column control.
subprocess.run(['python3', '-B', str(root / 'scripts/check-ordered-join-two-postgres.py')], cwd=root, check=True, env=os.environ)

# Original SQL four-slot direct aggregate and wrong-column control.
subprocess.run(['python3', '-B', str(root / 'scripts/check-ordered-four-postgres.py')], cwd=root, check=True, env=os.environ)

# Original SQL filtered joined ordered aggregates and wrong-predicate control.
subprocess.run(['python3', '-B', str(root / 'scripts/check-ordered-filtered-join-postgres.py')], cwd=root, check=True, env=os.environ)

# Original SQL direct ordered AVG and wrong-argument control.
subprocess.run(['python3', '-B', str(root / 'scripts/check-ordered-avg-sql-postgres.py')], cwd=root, check=True, env=os.environ)

# Original SQL filtered ordered AVG and wrong-predicate control.
subprocess.run(['python3', '-B', str(root / 'scripts/check-ordered-avg-filter-sql-postgres.py')], cwd=root, check=True, env=os.environ)

# Original SQL joined ordered AVG and wrong-argument/key controls.
subprocess.run(['python3', '-B', str(root / 'scripts/check-joined-ordered-avg-sql-postgres.py')], cwd=root, check=True, env=os.environ)

# Original filtered ordered COUNT expression and wrong-argument control.
subprocess.run(['python3', '-B', str(root / 'scripts/check-ordered-count-expr-postgres.py')], cwd=root, check=True, env=os.environ)

# Original SQL filtered joined ordered AVG with wrong-argument/key controls.
subprocess.run(['python3', '-B', str(root / 'scripts/check-filtered-joined-avg-sql-postgres.py')], cwd=root, check=True, env=os.environ)
# Original SQL joined COUNT(expression) and wrong-argument control.
subprocess.run(['python3', '-B', str(root / 'scripts/check-joined-count-expr-postgres.py')], cwd=root, check=True, env=os.environ)

subprocess.run(['python3', '-B', str(root / 'scripts/check-ordered-integer-sum-postgres.py')], cwd=root, check=True, env=os.environ)

# Independent original SQL and integer rational expectations for ordered AVG.
import runpy
integer_avg = runpy.run_path(str(root / 'fixtures/g1-ordered-integer-avg/oracle.py'))
integer_avg_cargo = ['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','ordered_integer_avg_postgres']
integer_avg_queries = subprocess.run(integer_avg_cargo+['--','--sql'],cwd=root,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert integer_avg_queries == integer_avg['QUERIES']
integer_avg_engine = subprocess.run(integer_avg_cargo,cwd=root,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert integer_avg_engine == integer_avg['EXPECTED'], (integer_avg_engine, integer_avg['EXPECTED'])
integer_avg_direct_queries = subprocess.run(integer_avg_cargo+['--','--direct-sql'],cwd=root,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert integer_avg_direct_queries == integer_avg['DIRECT_QUERIES']
integer_avg_direct = subprocess.run(integer_avg_cargo+['--','--direct'],cwd=root,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert integer_avg_direct == integer_avg['DIRECT_EXPECTED'], (integer_avg_direct, integer_avg['DIRECT_EXPECTED'])
print('Ordered integer AVG accumulated bags match independent original SQL')

# Typed post-join stages against independently specified original SQL; this
# checks engine output and error class, not SQL binding of the typed plan.
staged_avg = runpy.run_path(str(root / 'fixtures/g1-postjoin-stages-avg/oracle.py'))
staged_avg_cargo = ['cargo','run','--quiet','--locked','--offline','-p','g1-verify','--example','postjoin_staged_avg_postgres']
staged_avg_sql = subprocess.run(staged_avg_cargo+['--','--sql'],cwd=root,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert staged_avg_sql == [staged_avg['QUERY'], staged_avg['WRONG_KEY'], staged_avg['WRONG_ARG']]
staged_avg_engine = subprocess.run(staged_avg_cargo,cwd=root,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
staged_avg_expected = [('error|Overflow' if line == 'error|22003' else line) for line in staged_avg['EXPECTED'][:-1]]
assert staged_avg_engine == staged_avg_expected, (staged_avg_engine, staged_avg_expected)
print('Typed staged AVG cuts and overflow match independent PostgreSQL SQL')
staged_avg_bound = subprocess.run(staged_avg_cargo+['--','--bound'],cwd=root,env=os.environ,text=True,capture_output=True,check=True).stdout.splitlines()
assert staged_avg_bound == staged_avg_expected, (staged_avg_bound, staged_avg_expected)
print('SQL-bound staged AVG cuts and overflow match independent PostgreSQL SQL')
