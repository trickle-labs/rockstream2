#!/usr/bin/env python3
"""Independent raw and PostgreSQL complete-cut oracle; no engine dependencies."""
from collections import Counter
import os
import subprocess
import sys

M = 2**63 - 1
MIN = -(2**63)
SQL_GROUPED = 'SELECT l.k, SUM(r.v) AS total FROM l JOIN r ON l.k = r.k GROUP BY l.k'
SQL_UNGROUPED = 'SELECT SUM(r.v) AS total FROM l JOIN r ON l.k = r.k'
WRONG_MULTIPLICITY = 'SELECT SUM(r.v) FROM r WHERE EXISTS (SELECT 1 FROM l WHERE l.k = r.k)'
WRONG_SOURCE = 'SELECT SUM(l.id) FROM l JOIN r ON l.k = r.k'
WRONG_NULL = 'SELECT COALESCE(SUM(r.v), 0) FROM l JOIN r ON l.k = r.k'
# (left deltas, right deltas); each element is one atomic source epoch.
EPOCHS = [
    ([((1, 1), 1), ((1, 2), 1)], [((1, 1, MIN), 1), ((1, 2, M), 1), ((1, 3, None), 1)]),
    ([((1, 1), -1), ((1, 3), 1)], [((1, 1, MIN), -1), ((1, 4, 0), 1)]),
    ([], [((1, 2, M), -1)]),
    ([], [((1, 4, 0), -1)]),
    ([((1, 2), -1), ((1, 3), -1)], [((1, 3, None), -1)]),
]
EXPECTED = ['', '1:-2:0', '1:18446744073709551614:0', '1:0:0', '1:NULL:NA', '']
EXPECTED_UNGROUPED = ['NULL', '-2', '18446744073709551614', '0', 'NULL', 'NULL']

def apply(bag, changes):
    # Validate all before committing, including duplicate rows in a batch.
    after = bag.copy()
    for row, weight in changes:
        new = after[row] + weight
        if new < 0:
            raise ValueError(f'invalid retraction: {row}')
        if new:
            after[row] = new
        else:
            after.pop(row, None)
    return after

def raw(left, right):
    groups = {}
    wrong_multiplicity = []
    wrong_source = []
    for (lk, lid), lw in left.items():
        for (rk, _rid, value), rw in right.items():
            if lk is None or rk is None or lk != rk:
                continue
            state = groups.setdefault(lk, [0, 0])
            if value is not None:
                state[0] += value * lw * rw
                state[1] += lw * rw
            wrong_source.extend([lid] * (lw * rw))
    for (rk, _rid, value), rw in right.items():
        if value is not None and rk is not None and any(lk is not None and lk == rk and lw > 0 for (lk, _), lw in left.items()):
            wrong_multiplicity.extend([value] * rw)
    rendered = ','.join(f'{k}:{total if nonnull else "NULL"}:{"0" if nonnull else "NA"}' for k, (total, nonnull) in sorted(groups.items()))
    total = sum(value for value, count in groups.values() if count)
    has_nonnull = any(count for _, count in groups.values())
    scalar = str(total) if has_nonnull else 'NULL'
    return rendered, scalar, str(sum(wrong_multiplicity)) if wrong_multiplicity else 'NULL', str(sum(wrong_source)) if wrong_source else 'NULL', scalar if has_nonnull else '0'

def lit(x):
    return 'NULL' if x is None else str(x)

def commands(table, columns, changes):
    result = []
    for values, weight in changes:
        where = ' AND '.join(f'{name} IS NOT DISTINCT FROM {lit(value)}' for name, value in zip(columns, values))
        if weight > 0:
            result.extend([f'INSERT INTO {table} VALUES ({",".join(map(lit, values))});'] * weight)
        else:
            result.extend([f"DO $$ BEGIN DELETE FROM {table} WHERE ctid = (SELECT ctid FROM {table} WHERE {where} LIMIT 1); IF NOT FOUND THEN RAISE EXCEPTION 'missing preimage'; END IF; END $$;"] * -weight)
    return result

def checkpoint(cut):
    # The grouped expression is the unchanged literal SQL, embedded as a derived table.
    return f'''SELECT {cut} || '|' || COALESCE((SELECT string_agg(k::text || ':' || COALESCE(total::text,'NULL') || ':' || COALESCE(scale(total)::text,'NA'), ',' ORDER BY k) FROM ({SQL_GROUPED}) grouped), '')
      || '|' || COALESCE(({SQL_UNGROUPED})::text,'NULL')
      || '|' || COALESCE(({WRONG_MULTIPLICITY})::text,'NULL')
      || '|' || COALESCE(({WRONG_SOURCE})::text,'NULL')
      || '|' || ({WRONG_NULL})::text
      || '|' || pg_typeof(({SQL_UNGROUPED}))::text;'''

def main():
    if sys.argv[1:] not in ([], ['--raw-only']):
        raise SystemExit('usage: check_join_bigint_sum.py [--raw-only]')
    left, right = Counter(), Counter()
    raw_cuts = [(0, *raw(left, right))]
    sql = ['CREATE TEMP TABLE l (k bigint, id bigint);', 'CREATE TEMP TABLE r (k bigint, id bigint, v bigint);', checkpoint(0)]
    # An invalid retraction must not change a raw input before any successful epoch.
    try:
        apply(left, [((1, 999), -1)])
        raise AssertionError('invalid raw retraction unexpectedly accepted')
    except ValueError:
        assert not left and not right
    for i, (dl, dr) in enumerate(EPOCHS, 1):
        sql.append('BEGIN;')
        sql.extend(commands('l', ('k', 'id'), dl))
        sql.extend(commands('r', ('k', 'id', 'v'), dr))
        sql.append('COMMIT;')
        left, right = apply(left, dl), apply(right, dr)
        raw_cuts.append((i, *raw(left, right)))
        sql.append(checkpoint(i))
    assert [r[1] for r in raw_cuts] == EXPECTED, raw_cuts
    assert [r[2] for r in raw_cuts] == EXPECTED_UNGROUPED, raw_cuts
    assert not left and not right
    assert any(row[2] != row[3] for row in raw_cuts), 'multiplicity control is ineffective'
    assert any(row[2] != row[4] for row in raw_cuts), 'wrong-source control is ineffective'
    assert any(row[2] != row[5] for row in raw_cuts), 'NULL control is ineffective'
    print('raw cuts (cut, grouped, scalar, wrong-multiplicity, wrong-source, NULL-as-zero):', raw_cuts, flush=True)
    cargo = ['cargo', 'run', '--quiet', '--locked', '--offline', '-p', 'g1-verify', '--example', 'join_bigint_sum_postgres']
    engine_sql = subprocess.run(cargo + ['--', '--sql'], text=True, capture_output=True, check=True, env=os.environ).stdout.splitlines()
    assert engine_sql == [SQL_GROUPED, SQL_UNGROUPED, WRONG_SOURCE], engine_sql
    engine = subprocess.run(cargo, text=True, capture_output=True, check=True, env=os.environ).stdout.splitlines()
    expected_engine = [f'{cut}|{grouped}|{scalar}|{wrong_source}' for cut, grouped, scalar, _, wrong_source, _ in raw_cuts]
    assert engine == expected_engine, (engine, expected_engine)
    print('SQL-bound engine matches independent raw cuts')
    if sys.argv[1:] == ['--raw-only']:
        return
    proc = subprocess.run(['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'], input='\n'.join(sql), text=True, capture_output=True, check=True, env=os.environ)
    observed = [line.split('|') for line in proc.stdout.splitlines() if line.strip()]
    expected = [[str(cut), *values, 'numeric'] for cut, *values in raw_cuts]
    assert observed == expected, (observed, expected)
    print('PostgreSQL literal grouped and ungrouped SQL, type, scale and negative controls match raw cuts')

if __name__ == '__main__':
    main()
