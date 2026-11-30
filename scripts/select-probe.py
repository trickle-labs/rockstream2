#!/usr/bin/env python3
"""Select the storage probe from a complete PR diff; uncertain changes run it."""
import subprocess
import sys

# Reviewed dependency identities. Drift disables the exemption until re-reviewed.
DEPENDENCIES = {
    'probes/g0-2': '00ef05faa87ef30f3755751edb714ad0a9385c09',
    'crates/w1g-oracle': '198e715ac2391aa39d69ab6d347f4505307ed61d',
    'fixtures/w1g': '88725436837f4a907bce75f44121bf31b2160115',
    'Cargo.toml': 'a8cd44067aeb2ce7b13de663921dae8071f0feae',
    'Cargo.lock': '54d24a0f1bc827004691a744465e8794fc9b9f2a',
    'rust-toolchain.toml': 'b17b266180e6e18c3ddf16b5707519b2aa35c5af',
    'crates/w1g-kernel/Cargo.toml': 'fd9b5569fbfaa99952ed04bc6d7f48ff6b6399ae',
    'scripts/check-silo.sh': '2bbfa82c9f7fb66147bd19bfe4670a282030b4c0',
    'scripts/check-probe-result.py': 'e5f7110355bd6d00766e6f0d584b73094233ec93',
    'scripts/check-fast.sh': '8f7a23c2e4f760898cbca06a9700f6b4a11771a2',
    'scripts/check-dependencies.py': '80ff5a9a6e0d63da81615b2b612bed875afa7090',
    'scripts/check-cross-term.py': 'd9b864abe34af1719a1a1831ce1e84e72a9cf9be',
    'scripts/check-postgres.py': '37715ac9d6aa87852864f1ace52ad3873de9133b',
    'tests': 'c2f7c3a87f10bc935d3ec3b9cfd096e1108d8923',
    '.github/workflows/fast.yml': 'ca47df36360f7ba6f78163d34271839498759362',
}


def select(base, head):
    try:
        # Cargo discovers repository-level configuration even outside the probe tree.
        if subprocess.check_output(['git', 'ls-tree', '-z', base, '--', '.cargo'],
                                   stderr=subprocess.DEVNULL):
            return 'run'
        kernel = subprocess.check_output(
            ['git', 'ls-tree', '-r', '-z', base, '--', 'crates/w1g-kernel'],
            stderr=subprocess.DEVNULL,
        ).split(b'\0')
        entries = {}
        for entry in kernel:
            if not entry:
                continue
            metadata, separator, path = entry.partition(b'\t')
            fields = metadata.split()
            if not separator or len(fields) != 3 or path in entries:
                return 'run'
            entries[path] = fields[:2]
        if entries != {
            b'crates/w1g-kernel/Cargo.toml': [b'100644', b'blob'],
            b'crates/w1g-kernel/src/lib.rs': [b'100644', b'blob'],
        }:
            return 'run'
        for path, expected in DEPENDENCIES.items():
            actual = subprocess.check_output(['git', 'rev-parse', f'{base}:{path}'],
                                             stderr=subprocess.DEVNULL, text=True).strip()
            if actual != expected:
                return 'run'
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
