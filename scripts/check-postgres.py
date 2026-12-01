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
sql = ['CREATE TEMP TABLE customers (id bigint primary key, region text COLLATE "C" NOT NULL);',
       'CREATE TEMP TABLE orders (id bigint primary key, customer bigint NOT NULL, amount numeric(18,2) NOT NULL);']
query = 'SELECT c.region, count(*)::bigint AS n, sum(o.amount) AS revenue FROM customers c JOIN orders o ON c.id=o.customer GROUP BY c.region'

def check(cut):
    values = [f"('{r[1]}', {int(r[2])}::bigint, {int(r[3])}::numeric / 100)" for r in expected if int(r[0]) == cut]
    want = 'VALUES ' + ','.join(values) if values else 'SELECT NULL::text, NULL::bigint, NULL::numeric WHERE false'
    sql.append(f"DO $$ BEGIN IF EXISTS (({query}) EXCEPT ALL ({want})) OR EXISTS (({want}) EXCEPT ALL ({query})) THEN RAISE EXCEPTION 'W1-G cut {cut} mismatch'; END IF; END $$;")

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
            predicate = f"id={identifier} AND region='{value}'"
            vals = f"{identifier}, '{value}'"
            target = 'customers'
        else:
            if table != 'order':
                raise ValueError('invalid fixture table')
            predicate = f'id={identifier} AND customer={int(value)} AND amount={int(cents)}::numeric/100'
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
subprocess.run(['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-d', 'postgres'], input='\n'.join(sql), text=True, check=True, env=os.environ)
print('PostgreSQL W1-G complete-cut comparisons passed')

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

# Fixed-seed raw snapshots generate bounded, valid complete transactions.
# PostgreSQL executes the original SQL independently at every cut.
import random
from collections import Counter

history_query = 'SELECT region, amount + 1 AS result FROM orders WHERE amount > 0'
history_seed = 0x14500005
rng = random.Random(history_seed)
for history_number in range(3):
    snapshots = [Counter({('A', 2): 2, ('B', None): 1, ('C', -1): 1}),
                 Counter({('A', 2): 1, ('B', 3): 2}), Counter(), Counter()]
    for _ in range(6):
        values = [(rng.choice(('A', 'B', 'C')), rng.choice((None, -1, 0, 1, 2, 3)))
                  for _ in range(rng.randrange(0, 9))]
        snapshots.append(Counter(values))
    previous = Counter()
    encoded = []
    expected_history = ['0|']
    history_sql = ['CREATE TEMP TABLE orders (region text COLLATE "C" NOT NULL, amount bigint);',
                   projection_cut(0, history_query)]
    for epoch, snapshot in enumerate(snapshots):
        delta = Counter(snapshot)
        delta.subtract(previous)
        changes = sorted(((region, amount, weight) for (region, amount), weight in delta.items() if weight),
                         key=lambda change: (change[0], -99 if change[1] is None else change[1]))
        encoded.append(';'.join(f'{region}:{"null" if amount is None else amount}:{weight}'
                                for region, amount, weight in changes) or '-')
        history_sql.append('BEGIN;')
        for region, amount, weight in changes:
            sql_amount = 'NULL' if amount is None else str(amount)
            if weight > 0:
                history_sql.append(f"INSERT INTO orders SELECT '{region}', {sql_amount} FROM generate_series(1,{weight});")
            else:
                history_sql.append(
                    "DO $$ DECLARE removed bigint; BEGIN "
                    f"DELETE FROM orders WHERE ctid IN (SELECT ctid FROM orders WHERE region='{region}' "
                    f"AND amount IS NOT DISTINCT FROM {sql_amount} LIMIT {-weight}); "
                    f"GET DIAGNOSTICS removed = ROW_COUNT; IF removed <> {-weight} THEN "
                    "RAISE EXCEPTION 'generated missing preimage'; END IF; END $$;"
                )
        history_sql.extend(('COMMIT;', projection_cut(epoch + 1, history_query)))
        bag = Counter()
        for (region, amount), weight in snapshot.items():
            if amount is not None and amount > 0:
                bag[(region, amount + 1)] += weight
        expected_history.append(f'{epoch + 1}|' + ','.join(f'{region}:{value}:{weight}'
                                 for (region, value), weight in sorted(bag.items())))
        previous = snapshot
    history_input = '\n'.join(encoded) + '\n'
    command = ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'projection_history']
    actual_history = subprocess.run(command, cwd=root, input=history_input, text=True,
                                    capture_output=True, check=True, env=os.environ).stdout.splitlines()
    wrong_history = subprocess.run(command + ['--', '--wrong-filter'], cwd=root, input=history_input,
                                   text=True, capture_output=True, check=True, env=os.environ).stdout.splitlines()
    history_run = subprocess.run(['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
                                 input='\n'.join(history_sql), text=True, capture_output=True, env=os.environ)
    if history_run.returncode != 0:
        raise RuntimeError(f'generated PostgreSQL replay failed: seed={history_seed} history={history_number} changes={encoded!r}: {history_run.stderr}')
    postgres_history = history_run.stdout.splitlines()
    if actual_history != expected_history or postgres_history != expected_history:
        raise AssertionError(f'generated history mismatch: seed={history_seed} history={history_number} changes={encoded!r} expected={expected_history!r} engine={actual_history!r} postgres={postgres_history!r}')
    if wrong_history == postgres_history:
        raise AssertionError(f'wrong-filter control survived: seed={history_seed} history={history_number} changes={encoded!r}')
print(f'PostgreSQL generated histories and wrong-filter controls passed (seed={history_seed})')
