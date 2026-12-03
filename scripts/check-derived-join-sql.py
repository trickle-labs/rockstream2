#!/usr/bin/env python3
"""Independent raw-bag and PostgreSQL complete-cut oracle for the literal query."""
from collections import Counter
import os
from pathlib import Path
import subprocess
import sys

SQL = "SELECT COUNT(t.x) FROM (SELECT r.value + 1 AS x FROM lefts l JOIN rights r ON l.id = r.id WHERE l.value > 0) AS t WHERE t.x > 0"
WRONG_COLUMN = SQL.replace('r.value + 1', 'l.value + 1')
WRONG_FILTER = SQL.replace('l.value > 0', 'l.value >= 0')
# All deltas in one list are applied as a single transaction on both tables.
EPOCHS = [
    ([((1, 1), 2), ((1, 0), 1), ((1, None), 1), ((2, 2), 1), ((None, 1), 1)],
     [((1, 1), 2), ((1, -1), 1), ((1, None), 1), ((2, 0), 1), ((None, 1), 1)]),
    ([((1, 1), -1), ((1, 2), 1)], [((1, 1), -1), ((1, 2), 1)]),
    ([((1, 0), -1), ((1, 1), 1)], [((1, -1), -1), ((1, 0), 1)]),
    ([((1, 1), -2), ((1, 2), -1), ((1, None), -1), ((2, 2), -1), ((None, 1), -1)],
     [((1, 1), -1), ((1, 2), -1), ((1, 0), -1), ((1, None), -1), ((2, 0), -1), ((None, 1), -1)]),
]
EXPECTED = [0, 5, 5, 10, 0]

def calculate(left, right, wrong_column=False, wrong_filter=False):
    total = 0
    for (lk, lv), lw in left.items():
        for (rk, rv), rw in right.items():
            if lk is None or rk is None or lk != rk or lv is None:
                continue
            if not (lv >= 0 if wrong_filter else lv > 0):
                continue
            v = lv if wrong_column else rv
            x = None if v is None else v + 1
            if x is not None and x > 0:
                total += lw * rw
    return total

def apply(bag, changes):
    for row, weight in changes:
        n = bag[row] + weight
        if n < 0:
            raise AssertionError(f'invalid raw retraction {row}: {n}')
        if n:
            bag[row] = n
        else:
            bag.pop(row, None)

def literal(value):
    return 'NULL' if value is None else str(value)

def write_changes(table, changes):
    commands = []
    for (key, value), weight in changes:
        if weight > 0:
            commands.extend([f'INSERT INTO {table} VALUES ({literal(key)},{literal(value)});'] * weight)
        else:
            # Delete exactly one duplicate occurrence, and reject missing before-images.
            commands.extend([f'''DO $$ BEGIN
                DELETE FROM {table} WHERE ctid = (SELECT ctid FROM {table}
                  WHERE id IS NOT DISTINCT FROM {literal(key)} AND value IS NOT DISTINCT FROM {literal(value)} LIMIT 1);
                IF NOT FOUND THEN RAISE EXCEPTION 'missing before-image'; END IF;
              END $$;'''] * -weight)
    return commands

def checkpoint(cut):
    return f"SELECT {cut} || '|' || ({SQL}) || '|' || ({WRONG_COLUMN}) || '|' || ({WRONG_FILTER});"

def main():
    if sys.argv[1:] not in ([], ['--raw-only']):
        raise SystemExit('usage: check_ordered_sql.py [--raw-only]')
    left, right = Counter(), Counter()
    raw = [(0, calculate(left, right), calculate(left, right, True), calculate(left, right, wrong_filter=True))]
    commands = ['CREATE TEMP TABLE lefts (id bigint, value bigint);',
                'CREATE TEMP TABLE rights (id bigint, value bigint);', checkpoint(0)]
    for epoch, (dl, dr) in enumerate(EPOCHS):
        commands.append('BEGIN;')
        commands.extend(write_changes('lefts', dl))
        commands.extend(write_changes('rights', dr))
        commands.append('COMMIT;')
        apply(left, dl)
        apply(right, dr)
        raw.append((epoch + 1, calculate(left, right), calculate(left, right, True), calculate(left, right, wrong_filter=True)))
        commands.append(checkpoint(epoch + 1))
    assert [r[1] for r in raw] == EXPECTED, raw
    assert not left and not right
    assert any(r[1] != r[2] for r in raw), 'wrong-column control did not diverge'
    assert any(r[1] != r[3] for r in raw), 'wrong-filter control did not diverge'
    print('raw rows (cut, correct, wrong-column, wrong-filter):', raw, flush=True)
    if sys.argv[1:] == ['--raw-only']:
        return
    root = Path(__file__).resolve().parent.parent
    example = ['cargo', 'run', '--quiet', '--locked', '-p', 'g1-verify', '--example', 'derived_join_count_postgres']
    bound_sql = subprocess.run(example + ['--', '--sql'], cwd=root, text=True, capture_output=True, check=True, env=os.environ).stdout.strip()
    assert bound_sql == SQL, (bound_sql, SQL)
    engine = subprocess.run(example, cwd=root, text=True, capture_output=True, check=True, env=os.environ).stdout.splitlines()
    assert engine == [f'{cut}|{count}' for cut, count, _, _ in raw], (engine, raw)
    proc = subprocess.run(['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-q', '-A', '-t', '-d', 'postgres'],
                          input='\n'.join(commands), text=True, capture_output=True, check=True, env=os.environ)
    observed = [tuple(map(int, line.split('|'))) for line in proc.stdout.splitlines() if line.strip()]
    assert observed == raw, (observed, raw)
    print('PostgreSQL original SQL and negative controls match all raw cuts')

if __name__ == '__main__':
    main()
