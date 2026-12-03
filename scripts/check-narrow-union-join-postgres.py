#!/usr/bin/env python3
"""Compare original narrow UNION-join SQL and emitted engine cuts to raw bags."""
import os
import subprocess
import sys

cargo = ['cargo', 'run', '--quiet', '--locked', '--offline', '-p', 'g1-verify', '--example', 'narrow_union_join_postgres']
def run(args):
    return subprocess.run(args, text=True, capture_output=True, check=True, env=os.environ).stdout.splitlines()
queries = [
    'SELECT COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujs) u JOIN ujr t ON u.k = t.k',
    'SELECT u.k, COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujs) u JOIN ujr t ON u.k = t.k GROUP BY u.k',
    'SELECT COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujr) u JOIN ujr t ON u.k = t.k',
    'SELECT u.k, COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujr) u JOIN ujr t ON u.k = t.k GROUP BY u.k',
    'SELECT COUNT(*) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujs) u JOIN ujr t ON u.k = t.k',
    'SELECT COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujs) u JOIN ujr t ON u.k = t.id',
]
assert run(cargo + ['--', '--sql']) == queries
frozen = [
    ('0', 'empty', '0', 'empty', '0', '0'), ('1', '1', '2', '2', '2', '0'),
    ('4', '4', '8', '8', '6', '0'), ('1', '1', '2', '2', '1', '0'),
    ('0', 'empty', '0', 'empty', '0', '0'),
]
expected = [f'{width}|{cut}|{i}|{value}' for width in ('smallint', 'integer') for cut, values in enumerate(frozen) for i, value in enumerate(values)]
actual = run(cargo)
assert actual == expected, (actual, expected)
print('Narrow UNION-join SQL-bound engine matches raw cuts')
if sys.argv[1:] == ['--raw-only']:
    raise SystemExit(0)
if sys.argv[1:]:
    raise SystemExit('usage: check-narrow-union-join-postgres.py [--raw-only]')
commands = []
for width, lo, hi in [('smallint', -32768, 32767), ('integer', -2147483648, 2147483647)]:
    commands += [f'CREATE TEMP TABLE ujr (k {width}, id {width}, v {width});', f'CREATE TEMP TABLE ujs (k {width}, id {width}, v {width});']
    for cut in range(5):
        if cut == 1:
            commands += ['BEGIN;', f'INSERT INTO ujr VALUES ({lo},1,{hi});', f'INSERT INTO ujs VALUES ({lo},2,NULL);', 'COMMIT;']
        elif cut == 2:
            commands += ['BEGIN;', f'INSERT INTO ujr VALUES ({lo},1,{hi});', 'COMMIT;']
        elif cut == 3:
            commands += ['BEGIN;', 'DELETE FROM ujr WHERE ctid=(SELECT ctid FROM ujr LIMIT 1);', 'DELETE FROM ujs;', 'COMMIT;']
        elif cut == 4:
            commands += ['BEGIN;', 'DELETE FROM ujr;', 'COMMIT;']
        for i, query in enumerate(queries):
            # Every grouped bag here contains at most one row; its key is independently checked.
            if i in (1, 3):
                value = f"COALESCE((SELECT CASE WHEN k = {lo} THEN n::text ELSE 'wrong-key' END FROM ({query}) AS q(k,n)), 'empty')"
            else:
                value = f'({query})::text'
            commands.append(f"SELECT '{width}|{cut}|{i}|' || {value};")
    commands += ['DROP TABLE ujr;', 'DROP TABLE ujs;']
result = subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','-qAt','-d','postgres'], input='\n'.join(commands), text=True, capture_output=True, check=True, env=os.environ).stdout.splitlines()
assert result == expected, (result, expected)
print('Narrow UNION-join original PostgreSQL SQL matches raw and engine cuts')
