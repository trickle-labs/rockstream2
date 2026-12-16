#!/usr/bin/env python3
"""Audit all Cargo lockfiles; accept only reviewed unmaintained findings."""
import datetime
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tempfile

# Owner: repository maintainer (grove). Review before 2026-12-31; see the
# individual reasons and scope in docs/development/dependency-maintenance.md.
EXPIRY = datetime.date(2026, 12, 31)
EXCEPTIONS = {
    'Cargo.lock': {
        ('RUSTSEC-2026-0543', 'chrono', '0.4.45'),
        ('RUSTSEC-2026-0542', 'humantime', '2.4.0'),
        ('RUSTSEC-2024-0449', 'unsafe-libyaml', '0.2.11'),
    },
    'probes/g0-2/slate/Cargo.lock': {
        ('RUSTSEC-2026-0543', 'chrono', '0.4.45'),
        ('RUSTSEC-2025-0141', 'bincode', '1.3.3'),
        ('RUSTSEC-2026-0542', 'humantime', '2.4.0'),
        ('RUSTSEC-2024-0436', 'paste', '1.0.15'),
        ('RUSTSEC-2024-0449', 'unsafe-libyaml', '0.2.11'),
    },
    'probes/p55a/datafusion/Cargo.lock': {
        ('RUSTSEC-2026-0543', 'chrono', '0.4.45'),
        ('RUSTSEC-2026-0555', 'chrono-tz', '0.10.4'),
        ('RUSTSEC-2026-0542', 'humantime', '2.4.0'),
    },
}


def validate(report, lockfile, today):
    database = report['database']
    revision = database['last-commit']
    if (not isinstance(database['advisory-count'], int) or database['advisory-count'] < 1
            or not isinstance(report['lockfile']['dependency-count'], int)
            or report['lockfile']['dependency-count'] < 1
            or not isinstance(revision, str) or not re.fullmatch(r'[0-9a-f]{40}', revision)
            or not database['last-updated']):
        raise ValueError('missing advisory database revision or update time')
    print(f"{lockfile}: RustSec database {revision}, updated {database['last-updated']}", flush=True)
    settings = report['settings']
    if (settings['ignore'] or settings['target_arch'] or settings['target_os']
            or settings['severity'] is not None
            or not {'unmaintained', 'unsound', 'notice'} <= set(settings['informational_warnings'])):
        raise ValueError('audit unexpectedly filters findings')
    vulnerabilities = report['vulnerabilities']
    if vulnerabilities['found'] is not False or vulnerabilities['count'] != 0 or vulnerabilities['list']:
        raise ValueError('vulnerability findings present')
    for kind, warnings in report['warnings'].items():
        for warning in warnings:
            advisory, package = warning['advisory'], warning['package']
            identity = (advisory['id'], package['name'], package['version'])
            if (kind != 'unmaintained' or warning['kind'] != kind
                    or advisory['informational'] != kind
                    or advisory['package'] != package['name']
                    or package['source'] != 'registry+https://github.com/rust-lang/crates.io-index'
                    or identity not in EXCEPTIONS[lockfile]):
                raise ValueError(f'unreviewed advisory: {kind} {identity}')
            if today > EXPIRY:
                raise ValueError('unmaintained advisory dispositions expired')
            print(f'{lockfile}: scoped unmaintained disposition {identity}, expires {EXPIRY}', flush=True)


def validate_tracked_lockfiles(root):
    result = subprocess.run(
        ['git', 'ls-files', '-z'], cwd=root, capture_output=True, check=False,
    )
    if result.returncode:
        raise ValueError(f'git ls-files exited {result.returncode}')
    tracked = {
        os.fsdecode(path) for path in result.stdout.split(b'\0')
        if path and Path(os.fsdecode(path)).name == 'Cargo.lock'
    }
    audited = set(EXCEPTIONS)
    if tracked != audited:
        unscanned = sorted(tracked - audited)
        stale = sorted(audited - tracked)
        raise ValueError(f'tracked Cargo.lock roots differ from audit roots; '
                         f'unscanned={unscanned}, no-longer-tracked={stale}')


def main(scanner):
    failed = False
    root = Path.cwd()
    try:
        validate_tracked_lockfiles(root)
    except (OSError, ValueError) as error:
        print(f'Cargo.lock root check failed: {error}', file=sys.stderr)
        return 1
    # cargo-audit loads configuration from cwd or CARGO_HOME; use neither
    # project nor user configuration and start with an empty database directory.
    with tempfile.TemporaryDirectory(prefix='rockstream-audit-') as directory:
        env = dict(os.environ, CARGO_HOME=directory)
        for lockfile in EXCEPTIONS:
            print(f'Auditing {lockfile}', flush=True)
            try:
                result = subprocess.run(
                    [scanner, 'audit', '--json', '--no-yanked',
                     '--url', 'https://github.com/RustSec/advisory-db',
                     '--db', str(Path(directory) / 'advisory-db'),
                     '--file', str(root / lockfile)],
                    cwd=directory, env=env, capture_output=True, text=True, check=False,
                )
                if result.stderr:
                    print(result.stderr, file=sys.stderr, end='')
                if result.returncode:
                    print(result.stdout, file=sys.stderr, end='')
                    raise ValueError(f'cargo audit exited {result.returncode}')
                validate(json.loads(result.stdout), lockfile, datetime.datetime.now(datetime.timezone.utc).date())
            except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
                print(f'{lockfile}: audit failed: {error}', file=sys.stderr)
                failed = True
    print('Yanked-version checks are not included in this advisory scan.')
    return int(failed)


if __name__ == '__main__':
    if len(sys.argv) != 2:
        sys.exit("usage: audit-dependencies.py /path/to/cargo-audit")
    sys.exit(main(sys.argv[1]))
