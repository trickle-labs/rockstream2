"""Compare two completed, independently supervised MS-130 history logs."""
import argparse
import json
from collections import Counter
from pathlib import Path


def compare(left, right, *, ms140_query=None):
    def one(events, kind):
        found = [event for event in events if event.get('event') == kind]
        if len(found) != 1:
            raise ValueError(f'expected one {kind} record')
        return found[0]

    def bag(rows):
        if type(rows) is not list:
            raise ValueError('invalid bag')
        out = Counter()
        for item in rows:
            if (type(item) is not list or len(item) != 2 or type(item[0]) is not list
                    or type(item[1]) is not int or item[1] <= 0):
                raise ValueError('invalid weighted row')
            row = tuple(item[0])
            if row in out:
                raise ValueError('duplicate weighted row')
            out[row] = item[1]
        return out

    pins = [one(events, 'fixture_pin') for events in (left, right)]
    for key in ('case', 'source_revision', 'source_tree_sha256', 'binary_sha256',
                'postgresql_settings_sha256', 'postgresql_version', 'silo_image'):
        if not pins[0].get(key) or pins[0].get(key) != pins[1].get(key):
            raise ValueError(f'pin mismatch: {key}')
    if pins[0]['postgresql_version'] != '180007' or pins[0].get('bucket') == pins[1].get('bucket'):
        raise ValueError('invalid PostgreSQL version or shared fixture')
    endpoints = []
    histories = set()
    for events in (left, right):
        if ms140_query is None:
            start = one(events, 'scenario_start')
            query, history = start.get('query'), start.get('history')
            if (start.get('site') != 'w5' or type(query) is not int or query not in range(1, 8)
                    or history not in ('present', 'absent') or pins[0]['case'] != f'ms130-{query}'):
                raise ValueError('invalid scenario')
        else:
            start = one(events, 'ms140_case')
            end = one(events, 'ms140_case_complete')
            query = ms140_query
            if (type(query) is not int or query not in range(1, 8) or pins[0]['case'] != 'ms140'
                    or start.get('campaign') != 'paired' or end.get('campaign') != 'paired'
                    or start.get('case') != end.get('case')
                    or start.get('case') not in (f'{query}-present', f'{query}-absent')):
                raise ValueError('invalid paired replay')
            history = start['case'].split('-')[1]
        equal = one(events, 'ms130_equal_endpoint')
        next_ = one(events, 'ms130_distinguished_endpoint')
        one(events, 'cleanup_verified')
        if any(event.get('event') in ('failure', 'reconciliation_required') for event in events):
            raise ValueError('failed or incomplete fixture')
        for event in (equal, next_):
            if (event.get('query') != query or event.get('history') != history
                    or type(event.get('cut')) is not int or type(event.get('sequence')) is not int):
                raise ValueError('invalid endpoint identity')
        if not 0 < equal['cut'] < next_['cut'] or not 0 < equal['sequence'] < next_['sequence']:
            raise ValueError('non-advancing endpoint')
        histories.add(history)
        endpoints.append((bag(equal['rows']), bag(next_['rows'])))
    if histories != {'present', 'absent'} or endpoints[0][0] != endpoints[1][0] or endpoints[0][1] == endpoints[1][1]:
        raise ValueError('paired histories do not distinguish equal endpoints')
    return pins[0]['case']


def read(path):
    if path.stat().st_size > 16 << 20:
        raise ValueError('log exceeds 16 MiB')
    events = []
    with path.open() as source:
        for line in source:
            if len(line) > 1 << 20:
                raise ValueError('log line exceeds 1 MiB')
            if line.startswith('{'):
                event = json.loads(line)
                if type(event) is not dict:
                    raise ValueError('invalid event')
                events.append(event)
    return events


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('present', type=Path)
    parser.add_argument('absent', type=Path)
    args = parser.parse_args()
    print(f'{compare(read(args.present), read(args.absent))}: paired histories distinguished')
