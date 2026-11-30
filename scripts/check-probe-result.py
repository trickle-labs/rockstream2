#!/usr/bin/env python3
"""Fail if the selected storage evidence is missing or did not succeed."""
import os
import sys

selection = os.environ.get('SELECTION')
expected = {'run': 'success', 'skip': 'skipped'}.get(selection)
outcomes = [os.environ.get(name) for name in ('PROBE_OUTCOME', 'SILO_OUTCOME')]
if (os.environ.get('INSTALL_OUTCOME') != 'success' or os.environ.get('PG_VERSION_OUTCOME') != 'success'
        or os.environ.get('FAST_OUTCOME') != 'success'
        or os.environ.get('SELECTION_OUTCOME') != 'success' or expected is None
        or outcomes != [expected] * 2):
    print(f'Incomplete check evidence: install={os.environ.get("INSTALL_OUTCOME")!r}, '
          f'postgres_version={os.environ.get("PG_VERSION_OUTCOME")!r}, '
          f'fast={os.environ.get("FAST_OUTCOME")!r}, selection={selection!r}, '
          f'selection_outcome={os.environ.get("SELECTION_OUTCOME")!r}, probe_and_silo={outcomes!r}', file=sys.stderr)
    sys.exit(1)
print(f'Storage evidence: {selection} ({expected})')
