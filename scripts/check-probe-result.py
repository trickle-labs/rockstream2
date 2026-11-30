#!/usr/bin/env python3
"""Fail if the selected storage evidence is missing or did not succeed."""
import os
import sys

selection = os.environ.get('SELECTION')
expected = {'run': 'success', 'skip': 'skipped'}.get(selection)
outcomes = [os.environ.get(name) for name in ('INSTALL_OUTCOME', 'PROBE_OUTCOME', 'SILO_OUTCOME')]
if os.environ.get('SELECTION_OUTCOME') != 'success' or expected is None or outcomes != [expected] * 3:
    print(f'Incomplete storage evidence: selection={selection!r}, outcomes={outcomes!r}', file=sys.stderr)
    sys.exit(1)
print(f'Storage evidence: {selection} ({expected})')
