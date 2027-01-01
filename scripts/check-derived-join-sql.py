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

    # Independent PostgreSQL discriminator for constant overflow through used
    # derived outputs. Keep unused and row-dependent cuts as explicit controls.
    ddl = 'CREATE TEMP TABLE lefts (id bigint, value bigint); CREATE TEMP TABLE rights (id bigint, value bigint);'
    matched = 'INSERT INTO lefts VALUES (1,-1); INSERT INTO rights VALUES (1,-1);'

    def check_sql(label, sql, state=None, expected=()):
        result = subprocess.run(
            ['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose', '-qAt', '-d', 'postgres'],
            input=sql,
            text=True,
            capture_output=True,
            env=os.environ,
            check=False,
        )
        rows = result.stdout.splitlines()
        if state is not None:
            assert result.returncode == 3 and f'{state}:' in result.stderr and not rows, (label, result)
        else:
            assert result.returncode == 0 and rows == list(expected), (label, result)

    derived = 'SELECT 9223372036854775807+1 AS x FROM lefts l JOIN rights r ON l.id=r.id'
    union_join = ('FROM (SELECT value FROM lefts UNION ALL SELECT value FROM rights) l '
                  'JOIN rights r ON l.value=r.value')
    cases = [
        ('unused', f'SELECT COUNT(*) FROM ({derived}) d', 0, 1),
        ('used', f'SELECT COUNT(d.x) FROM ({derived}) d', '22003', '22003'),
        ('star-sum', f'SELECT COUNT(*), SUM(d.x) FROM ({derived}) d', '22003', '22003'),
        ('avg', f'SELECT AVG(d.x), COUNT(*) FROM ({derived}) d', '22003', '22003'),
        ('repeat', f'SELECT COUNT(d.x), COUNT(d.x) FROM ({derived}) d', '22003', '22003'),
        ('group-only', f'SELECT COUNT(*) FROM ({derived}) d GROUP BY d.x', '22003', '22003'),
        ('predicate', f'SELECT COUNT(*) FROM ({derived}) d WHERE d.x>0', '22003', '22003'),
        ('outer-false', f'SELECT COUNT(d.x) FROM ({derived}) d WHERE false', '22003', '22003'),
        ('inner-false', ('SELECT COUNT(d.x) FROM (SELECT 9223372036854775807+1 AS x '
                         'FROM lefts l JOIN rights r ON l.id=r.id WHERE false) d WHERE false'), '22003', '22003'),
        ('inner-false-alone', ('SELECT COUNT(d.x) FROM (SELECT 9223372036854775807+1 AS x '
                               'FROM lefts l JOIN rights r ON l.id=r.id WHERE false) d'), '22003', '22003'),
        ('outer-split', ('SELECT COUNT(d.x+1) FROM (SELECT 9223372036854775807 AS x '
                         'FROM lefts l JOIN rights r ON l.id=r.id) d'), '22003', '22003'),
        ('nested-predicate', ('SELECT COUNT(*) FROM (SELECT 9223372036854775807 AS x '
                              'FROM lefts l JOIN rights r ON l.id=r.id) d WHERE d.x+1>0'), '22003', '22003'),
        ('two-cols', ('SELECT COUNT(d.x+d.y) FROM (SELECT 9223372036854775807 AS x, 2147483648 AS y '
                      'FROM lefts l JOIN rights r ON l.id=r.id) d'), '22003', '22003'),
        ('unused-col', ('SELECT COUNT(d.y) FROM (SELECT 9223372036854775807+1 AS x, l.value AS y '
                        'FROM lefts l JOIN rights r ON l.id=r.id) d'), 0, 1),
        ('ambiguous', ('SELECT COUNT(d.x) FROM (SELECT 9223372036854775807+1 AS x, l.value AS x '
                       'FROM lefts l JOIN rights r ON l.id=r.id) d'), '42702', '42702'),
        ('safe', ('SELECT COUNT(d.x) FROM (SELECT 9223372036854775807+0 AS x '
                  'FROM lefts l JOIN rights r ON l.id=r.id) d'), 0, 1),
        ('constant-right', ('SELECT COUNT(d.x) FROM (SELECT l.value+(9223372036854775807+1) AS x '
                            'FROM lefts l JOIN rights r ON l.id=r.id) d'), '22003', '22003'),
        ('row-left', ('SELECT COUNT(d.x) FROM (SELECT (l.value+9223372036854775807)+1 AS x '
                       'FROM lefts l JOIN rights r ON l.id=r.id) d'), 0, 1),
        ('union-used', f'SELECT COUNT(d.x) FROM (SELECT 9223372036854775807+1 AS x {union_join}) d', '22003', '22003'),
        ('union-unused', f'SELECT COUNT(*) FROM (SELECT 9223372036854775807+1 AS x {union_join}) d', 0, 2),
        ('union-split', f'SELECT COUNT(d.x+1) FROM (SELECT 9223372036854775807 AS x {union_join}) d', '22003', '22003'),
        ('inner-outer-alias', ('SELECT COUNT(d.x+1) FROM (SELECT l.value AS x, 9223372036854775807+1 AS v '
                               'FROM lefts l JOIN rights r ON l.id=r.id) d'), 0, 1),
    ]
    cuts = (('empty', ''), ('matching', matched))
    for index, (cut, seed) in enumerate(cuts):
        for label, query, empty, full in cases:
            wanted = (empty, full)[index]
            check_sql(f'{cut} {label}', ddl + seed + query + ';',
                      state=wanted if isinstance(wanted, str) else None,
                      expected=() if isinstance(wanted, str) else (str(wanted),))
    print('PostgreSQL resolved derived-join 22-case, 44-cut constant-use matrix passed')

if __name__ == '__main__':
    main()
