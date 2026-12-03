#!/usr/bin/env python3
"""Original SQL and engine cuts checked against independently fixed bags."""
import os
import subprocess
import sys

queries = [
    'SELECT COUNT(d.v) FROM (SELECT u.v AS v, t.id AS rid FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k WHERE t.id>0) d WHERE d.rid>0',
    'SELECT COUNT(d.v) FROM (SELECT t.v AS v, t.id AS rid FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k WHERE t.id>0) d WHERE d.rid>0',
    'SELECT COUNT(t.x) FROM (SELECT u.v + 1 AS x FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r z ON u.k=z.k WHERE z.v > 0) t WHERE t.x > 1',
]
frozen = [(0, 4, 6, 0), (0, 3, 6, 0), (0, 2, 4, 0)]
expected = [f'{cut}|{i}|{value}' for i, cuts in enumerate(frozen) for cut, value in enumerate(cuts)]
cargo = ['cargo', 'run', '--quiet', '--locked', '--offline', '-p', 'g1-verify', '--example', 'ordered_union_join_postgres']
def run(args, **kwargs):
    return subprocess.run(args, text=True, capture_output=True, check=True, env=os.environ, **kwargs).stdout.splitlines()
if sys.argv[1:] != ['--pg-only']:
    assert not sys.argv[1:], 'usage: check-ordered-union-join-postgres.py [--pg-only]'
    assert run(cargo + ['--', '--sql']) == queries
    assert run(cargo) == expected
commands = ['CREATE TEMP TABLE r (k bigint, id bigint, v bigint);', 'CREATE TEMP TABLE s (k bigint, id bigint, v bigint);']
transactions = [
    'BEGIN; INSERT INTO r VALUES (1,1,10),(1,2,NULL); INSERT INTO s VALUES (1,3,20); COMMIT;',
    'BEGIN; INSERT INTO r VALUES (1,1,10); DELETE FROM s WHERE id=3; COMMIT;',
    'BEGIN; DELETE FROM r; COMMIT;',
]
for cut in range(4):
    if cut: commands.append(transactions[cut - 1])
    for i, query in enumerate(queries):
        commands.append(f"SELECT '{cut}|{i}|' || ({query})::text;")
actual = run(['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-qAt', '-d', 'postgres'], input='\n'.join(commands))
assert actual == sorted(expected, key=lambda x: (int(x.split('|')[0]), int(x.split('|')[1]))), (actual, expected)
print('Original PostgreSQL SQL matches the frozen bags')
