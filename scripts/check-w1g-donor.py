#!/usr/bin/env python3
"""Check captured v1 JoinOp output against the normalized donor cut ledger."""
import ast
import csv
import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent
actual_path = Path(sys.argv[1]) if len(sys.argv) == 2 else root / 'fixtures/w1g/donor-join-actual.txt'
if len(sys.argv) > 2:
    raise SystemExit('usage: check-w1g-donor.py [donor-test-transcript]')
actual = {}
for line in actual_path.read_text().splitlines():
    if line.startswith('cut '):
        name, data = line.split(': ', 1)
        cut = int(name.removeprefix('cut '))
        if cut in actual:
            raise ValueError(f'duplicate donor cut {cut}')
        actual[cut] = ast.literal_eval(data)
expected = {cut: {} for cut in range(5)}
with (root / 'fixtures/w1g/donor-join-cuts.csv').open(newline='') as stream:
    for row in csv.reader(line for line in stream if not line.startswith('#')):
        cut, a, b, c, d, weight = map(int, row)
        key = (a, b, c, d)
        if key in expected[cut] or weight == 0:
            raise ValueError(f'invalid donor ledger row {row}')
        expected[cut][key] = weight
if actual != expected:
    raise ValueError(f'donor transcript differs: actual={actual!r}, expected={expected!r}')
print('pinned donor transcript matches all five join-only cuts')
