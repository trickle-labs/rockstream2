#!/usr/bin/env python3
"""Audit tracked Cargo lockfiles and the G2 npm lock with narrow dispositions."""
import datetime
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tempfile
from urllib.parse import urlparse

# Owner: repository maintainer (grove). Review before 2026-12-31; see the
# individual reasons and scope in docs/development/dependency-maintenance.md.
EXPIRY = datetime.date(2026, 12, 31)
NPM_TAR_EXPIRY = datetime.date(2027, 1, 31)
NPM_LOCK = 'models/g2/package-lock.json'
NPM_TAR_VERSION = '7.5.24'
NPM_TAR_ADVISORIES = {
    'GHSA-25mm-r35j-6hgm': ('high', '>=7.5.22 <8.0.0'),
    'GHSA-mhqm-9wj8-w7r4': ('high', '<8.0.0'),
    'GHSA-jmj2-9c5q-vw73': ('high', '>=7.5.5 <8.0.0'),
    'GHSA-hqgx-p3r3-2cfg': ('high', '<8.0.0'),
    'GHSA-gvrf-jx37-rjv5': ('high', '<8.0.0'),
    'GHSA-6wwr-g865-f46r': ('high', '>=7.5.22 <8.0.0'),
    'GHSA-4pf9-5fpx-xmr6': ('high', '>=7.5.5 <8.0.0'),
    'GHSA-3wwj-8j6r-q339': ('high', '>=7.5.5 <8.0.0'),
    'GHSA-98v3-7xjr-fg83': ('high', '>=7.5.22 <8.0.0'),
    'GHSA-wpwg-r92p-fjjh': ('high', '<8.0.0'),
    'GHSA-rgjp-p5j7-w36x': ('high', '>=7.5.0 <8.0.0'),
    'GHSA-qv2w-fc3h-pm27': ('high', '<8.0.0'),
    'GHSA-p96f-8xj2-g85p': ('moderate', '>=7.0.0 <8.0.0'),
    'GHSA-mpg7-vg3p-wc3m': ('high', '<8.0.0'),
    'GHSA-ffhw-4r4q-5cwv': ('high', '<8.0.0'),
    'GHSA-7c32-79xj-j3jp': ('high', '<8.0.2'),
    'GHSA-72fp-85cc-g945': ('high', '>=7.5.22 <8.0.0'),
    'GHSA-xm6h-2993-3ch9': ('high', '<8.0.0'),
    'GHSA-9hmx-4f52-v64x': ('high', '<8.0.0'),
    'GHSA-9239-v992-p74f': ('high', '<8.0.0'),
    'GHSA-5qxq-cgm8-6j7r': ('high', '<8.0.0'),
    'GHSA-343g-5v7x-x325': ('high', '<8.0.0'),
}
EXCEPTIONS = {
    'Cargo.lock': {
        ('RUSTSEC-2026-0543', 'chrono', '0.4.45'),
        ('RUSTSEC-2024-0449', 'unsafe-libyaml', '0.2.11'),
    },
    'probes/g0-2/slate/Cargo.lock': {
        ('RUSTSEC-2026-0543', 'chrono', '0.4.45'),
        ('RUSTSEC-2025-0141', 'bincode', '1.3.3'),
        ('RUSTSEC-2024-0436', 'paste', '1.0.15'),
        ('RUSTSEC-2024-0449', 'unsafe-libyaml', '0.2.11'),
    },
    'probes/p55a/datafusion/Cargo.lock': {
        ('RUSTSEC-2026-0543', 'chrono', '0.4.45'),
        ('RUSTSEC-2026-0555', 'chrono-tz', '0.10.4'),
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
        if warnings is None:
            continue
        if not isinstance(warnings, list):
            raise ValueError(f'invalid cargo-audit warning list: {kind}')
        if kind == 'yanked':
            if warnings:
                raise ValueError(f'yanked crate versions found: {[warning.get("package") for warning in warnings]}')
            continue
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


def validate_npm(report, lock_root, returncode, today):
    vulnerabilities = report.get('vulnerabilities')
    if not isinstance(vulnerabilities, dict):
        raise ValueError(f'npm audit returned no vulnerability map: {vulnerabilities!r}')
    for name, finding in vulnerabilities.items():
        if isinstance(finding, dict):
            print(f'{NPM_LOCK}: npm finding {name} severity={finding.get("severity")} '
                  f'range={finding.get("range")} nodes={finding.get("nodes")}', flush=True)

    lockfile = lock_root / NPM_LOCK
    lock = json.loads(lockfile.read_text())
    packages = lock.get('packages', {})
    tar_nodes = {
        path: package.get('version')
        for path, package in packages.items()
        if path == 'node_modules/tar' or path.endswith('/node_modules/tar')
    }
    if tar_nodes != {'node_modules/tar': NPM_TAR_VERSION}:
        raise ValueError(f'tar exception is obsolete or out of scope: {tar_nodes}')
    if today > NPM_TAR_EXPIRY:
        raise ValueError(f'tar advisory disposition expired on {NPM_TAR_EXPIRY}')

    if set(vulnerabilities) != {'tar'}:
        raise ValueError(f'tar exception is obsolete or new npm findings appeared: '
                         f'{sorted(vulnerabilities) if isinstance(vulnerabilities, dict) else vulnerabilities}')
    finding = vulnerabilities['tar']
    if (finding.get('severity') != 'high'
            or finding.get('range') != '<=8.0.1'
            or finding.get('nodes') != ['node_modules/tar']
            or finding.get('fixAvailable') is not True):
        raise ValueError('tar aggregate finding changed; remove or re-review its disposition')
    via = finding.get('via')
    if not isinstance(via, list) or len(via) != len(NPM_TAR_ADVISORIES):
        raise ValueError('tar advisory set changed; remove or re-review its disposition')

    seen = set()
    reported = []
    for advisory in via:
        if not isinstance(advisory, dict) or advisory.get('name') != 'tar':
            raise ValueError(f'unreviewed npm advisory record: {advisory!r}')
        url = advisory.get('url', '')
        parsed_url = urlparse(url)
        ghsa = parsed_url.path.rsplit('/', 1)[-1]
        if (parsed_url.scheme != 'https' or parsed_url.netloc != 'github.com'
                or parsed_url.path != f'/advisories/{ghsa}'
                or parsed_url.params or parsed_url.query or parsed_url.fragment):
            raise ValueError(f'unreviewed npm advisory URL: {url!r}')
        expected = NPM_TAR_ADVISORIES.get(ghsa)
        identity = (advisory.get('severity'), advisory.get('range'))
        if expected is None or identity != expected or ghsa in seen:
            raise ValueError(f'unreviewed or changed npm advisory: {ghsa} {identity}')
        seen.add(ghsa)
        reported.append((ghsa, *identity))
    if seen != set(NPM_TAR_ADVISORIES):
        raise ValueError(f'tar advisory set changed: missing={sorted(set(NPM_TAR_ADVISORIES) - seen)}')
    if returncode != 1:
        raise ValueError(f'npm audit exit status {returncode} did not match the reviewed findings')
    for ghsa, severity, affected in reported:
        print(f'{NPM_LOCK}: excepted advisory {ghsa} tar@{NPM_TAR_VERSION} '
              f'{severity} {affected} expires {NPM_TAR_EXPIRY}', flush=True)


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
                    [scanner, 'audit', '--json', '--deny', 'yanked',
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
                if re.search(r"could(?:n't| not) check if the package is yanked", result.stderr):
                    raise ValueError('cargo-audit could not verify yanked package status')
                validate(json.loads(result.stdout), lockfile, datetime.datetime.now(datetime.timezone.utc).date())
            except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
                print(f'{lockfile}: audit failed: {error}', file=sys.stderr)
                failed = True
    print(f'Auditing {NPM_LOCK}', flush=True)
    try:
        result = subprocess.run(
            ['npm', 'audit', '--package-lock-only', '--ignore-scripts', '--no-fund', '--json'],
            cwd=root / 'models/g2', capture_output=True, text=True, check=False,
        )
        if result.stderr:
            print(result.stderr, file=sys.stderr, end='')
        validate_npm(
            json.loads(result.stdout), root, result.returncode,
            datetime.datetime.now(datetime.timezone.utc).date(),
        )
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        print(f'{NPM_LOCK}: audit failed: {error}', file=sys.stderr)
        failed = True
    return int(failed)


if __name__ == '__main__':
    if len(sys.argv) != 2:
        sys.exit("usage: audit-dependencies.py /path/to/cargo-audit")
    sys.exit(main(sys.argv[1]))
