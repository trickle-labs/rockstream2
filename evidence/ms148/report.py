"""Independent accounting oracle for the fixed Phase A component transcript."""
import json
import re
import sys


def reduce_trace(trace):
    if len(trace) > 4096:
        raise ValueError('oversized trace')
    lines = iter(trace.splitlines())

    def expect(expected):
        if next(lines, None) != expected:
            raise ValueError(f'expected {expected}')

    updates = {}
    for n in (32, 256, 1024):
        # Three sales and paired keys, catalog, head, N source keys.
        start = 8192 - (n + 8)
        count = (start - 129) // 4 + 1
        expect(f'data n={n} start={start} tx={count} left={start - 4 * count}')
        updates[n] = count

    def inventory(heads, puts, deletes):
        # No replay suffix in these flushed fixtures. Exclude owner.
        used = 1024 + 6 + 1 + len(heads) + sum(puts) + sum(deletes)
        expect('sst ' + json.dumps([used, heads, puts, deletes], separators=(',', ':')))
        return 8192 - used

    work = []
    for drain, separate in (('false', 'false'), ('true', 'false'), ('false', 'true')):
        turns = 1 if drain == 'true' else 1024 // 32 + 1
        left = 8192 - 1032
        for op in range(1, 4):
            left -= 2 * (1024 + 1)
            expect(f'build drain={drain} start=7160 op={op} turns={turns} left={left}')
        expect(f'refused op=4 left={left}')
        heads = list(range(1, 8)) if separate == 'true' else [1, 2, 4, 6, 7]
        verified = inventory(heads, [0, 1024, 0, 1024, 0, 1024, 0], [0, 0, 1024, 0, 1024, 0, 1024])
        expect(f'after flush separate={separate} left={left} verified={verified}')
        fresh = inventory([7], [0] * 7, [0] * 7)
        row = re.fullmatch(rf'after compaction fresh={fresh} verify_only=([1-9][0-9]{{0,9}})',
                           next(lines, ''))
        # Even the single online head incurs at least the reversal charge.
        if not row or not 32 ** 3 <= int(row[1]) <= 2_000_000_000:
            raise ValueError('invalid compaction or verification work')
        work.append(int(row[1]))
    expect('component complete')
    if next(lines, None) is not None:
        raise ValueError('trailing events')
    return {'admitted_updates': updates, 'verification_only_work': work}


if __name__ == '__main__':
    print(json.dumps(reduce_trace(sys.stdin.buffer.read(4097).decode('ascii'))))
