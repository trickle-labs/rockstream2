#!/usr/bin/env python3
"""Select the storage probe from a complete PR diff; uncertain changes run it."""
import subprocess
import sys


def select(base, head):
    try:
        subprocess.run(['git', 'merge-base', '--is-ancestor', base, head],
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        result = subprocess.run(
            ['git', 'diff', '--no-renames', '--name-status', '-z', base, head, '--'],
            check=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        ).stdout.split(b'\0')
    except (OSError, subprocess.CalledProcessError):
        return 'run'
    if not result or result[-1] != b'':
        return 'run'
    fields = result[:-1]
    if not fields or len(fields) % 2:
        return 'run'
    # Only the existing kernel implementation is proven independent of the probe.
    return 'skip' if all(
        fields[i] == b'M' and fields[i + 1] == b'crates/w1g-kernel/src/lib.rs'
        for i in range(0, len(fields), 2)
    ) else 'run'


if __name__ == '__main__':
    print(select(*sys.argv[1:]) if len(sys.argv) == 3 else 'run')
