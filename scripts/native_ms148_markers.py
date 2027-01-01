"""Check independent artifacts for debug-only MS-148 instrumentation."""
import argparse
from mmap import ACCESS_READ, mmap
from pathlib import Path


def check(gated, ordinary, release, *, ledger=False):
    names = [b'ms148-source-' + i for i in (b'handoff', b'step', b'crash', b'cut', b'sent')]
    if ledger:
        names.extend([b'verified_remaining', b'startup_compacted', b'activation_charged',
                      b'pending_denial', b'startup_remaining'])
    for path, enabled in ((gated, True), (ordinary, False), (release, False)):
        with path.open('rb') as stream, mmap(stream.fileno(), 0, access=ACCESS_READ) as data:
            for marker in names:
                if (data.find(marker) >= 0) != enabled:
                    raise AssertionError(f'{path} marker {marker!r} expected enabled={enabled}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for label in ('gated', 'ordinary', 'release'):
        parser.add_argument(label, type=Path)
    parser.add_argument('--ledger', action='store_true', help='also check the Phase C ledger')
    check(**vars(parser.parse_args()))
