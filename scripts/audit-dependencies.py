#!/usr/bin/env python3
"""Audit every tracked Cargo and npm lockfile without filtering findings."""
import datetime
import base64
import hashlib
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tempfile

# Owner: repository maintainer (grove). Review by 2027-01-18; see the
# individual reasons and scope in docs/development/dependency-maintenance.md.
EXPIRY = datetime.date(2027, 1, 18)
NPM_LOCK = 'models/g2/package-lock.json'
NPM_SOURCE_LOCK = 'models/g2/quint-compat-source/package-lock.json'
NPM_LOCKS = {NPM_LOCK, NPM_SOURCE_LOCK}
NPM_PACKAGE = '@rockstream/quint-compat'
NPM_PACKAGE_VERSION = '0.35.1-rockstream.2'
NPM_ARTIFACT = 'rockstream-quint-compat-0.35.1-rockstream.2.tgz'
NPM_ARTIFACT_SHA256 = '1cbcd384c0f282405fa8b21beae981f0be844388f8a008137e37aa818e5bb581'
NPM_TAR_VERSION = '8.2.3'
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
    npm_locks = {
        os.fsdecode(path) for path in result.stdout.split(b'\0')
        if path and Path(os.fsdecode(path)).name == 'package-lock.json'
    }
    if npm_locks != NPM_LOCKS:
        raise ValueError(f'tracked npm lock roots differ from audit roots; '
                         f'unscanned={sorted(npm_locks - NPM_LOCKS)}, '
                         f'missing={sorted(NPM_LOCKS - npm_locks)}')


def validate_npm(report, lock_root, returncode, npm_lock=NPM_LOCK):
    if returncode != 0:
        raise ValueError(f'npm audit exited {returncode}')
    if not isinstance(report, dict) or report.get('auditReportVersion') != 2:
        raise ValueError('npm audit report is missing or has an unsupported version')
    vulnerabilities = report.get('vulnerabilities')
    if not isinstance(vulnerabilities, dict) or vulnerabilities:
        raise ValueError(f'npm vulnerabilities present or report malformed: {vulnerabilities!r}')
    metadata = report.get('metadata')
    if not isinstance(metadata, dict):
        raise ValueError('npm audit report has no metadata')
    vulnerability_counts = metadata.get('vulnerabilities')
    expected_counts = {'info', 'low', 'moderate', 'high', 'critical', 'total'}
    if (not isinstance(vulnerability_counts, dict)
            or set(vulnerability_counts) != expected_counts
            or any(type(count) is not int or count != 0 for count in vulnerability_counts.values())):
        raise ValueError('npm audit report has findings or incomplete vulnerability counts')

    lockfile = lock_root / npm_lock
    lock = json.loads(lockfile.read_text())
    packages = lock.get('packages')
    if not isinstance(packages, dict) or '' not in packages:
        raise ValueError(f'{npm_lock} has no complete packages map')
    package_json = json.loads((lockfile.parent / 'package.json').read_text())
    if (packages[''].get('name') != package_json.get('name')
            or packages[''].get('version') != package_json.get('version')
            or any(packages[''].get(field, {}) != package_json.get(field, {})
                   for field in ('dependencies', 'devDependencies'))):
        raise ValueError(f'{npm_lock} and its package manifest disagree')
    dependency_counts = metadata.get('dependencies')
    expected_dependency_counts = {'prod', 'dev', 'optional', 'peer', 'peerOptional', 'total'}
    if (not isinstance(dependency_counts, dict)
            or set(dependency_counts) != expected_dependency_counts
            or any(type(count) is not int or count < 0 for count in dependency_counts.values())
            or dependency_counts['total'] != len(packages) - 1):
        raise ValueError(f'{npm_lock} audit scan is incomplete or disagrees with its lockfile')

    if npm_lock == NPM_LOCK:
        artifact_ref = f'file:./{NPM_ARTIFACT}'
        if package_json.get('dependencies') != {NPM_PACKAGE: artifact_ref}:
            raise ValueError('G2 package manifest does not pin the compatibility artifact')
        artifact_path = lock_root / 'models/g2' / NPM_ARTIFACT
        artifact = artifact_path.read_bytes()
        if hashlib.sha256(artifact).hexdigest() != NPM_ARTIFACT_SHA256:
            raise ValueError('Quint compatibility artifact SHA-256 mismatch')
        package_path = f'node_modules/{NPM_PACKAGE}'
        installed_package = packages.get(package_path)
        if (not isinstance(installed_package, dict)
                or installed_package.get('version') != NPM_PACKAGE_VERSION
                or installed_package.get('resolved') != f'file:{NPM_ARTIFACT}'):
            raise ValueError('G2 lockfile has a different Quint compatibility package identity')
        integrity = 'sha512-' + base64.b64encode(hashlib.sha512(artifact).digest()).decode('ascii')
        if installed_package.get('integrity') != integrity:
            raise ValueError('G2 lockfile integrity does not match the compatibility artifact')
    elif (npm_lock == NPM_SOURCE_LOCK
          and (package_json.get('name') != NPM_PACKAGE
               or package_json.get('version') != NPM_PACKAGE_VERSION
               or package_json.get('license') != 'Apache 2.0'
               or package_json.get('engines', {}).get('node') != '>=22')):
        raise ValueError('pinned Quint source build manifest identity or runtime is incorrect')

    tar_nodes = {
        path: package.get('version')
        for path, package in packages.items()
        if path == 'node_modules/tar' or path.endswith('/node_modules/tar')
    }
    if not tar_nodes or set(tar_nodes.values()) != {NPM_TAR_VERSION}:
        raise ValueError(f'{npm_lock} graph contains missing or vulnerable tar versions: {tar_nodes}')
    print(f'{npm_lock}: clean npm audit; {dependency_counts["total"]} dependencies, '
          f'tar@{NPM_TAR_VERSION}' +
          (f', artifact SHA-256 {NPM_ARTIFACT_SHA256}' if npm_lock == NPM_LOCK else ''), flush=True)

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
    for npm_lock in sorted(NPM_LOCKS):
        print(f'Auditing {npm_lock}', flush=True)
        try:
            result = subprocess.run(
                ['npm', 'audit', '--package-lock-only', '--ignore-scripts', '--no-fund', '--json'],
                cwd=root / Path(npm_lock).parent, capture_output=True, text=True, check=False,
            )
            if result.stderr:
                print(result.stderr, file=sys.stderr, end='')
            validate_npm(json.loads(result.stdout), root, result.returncode, npm_lock)
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
            print(f'{npm_lock}: audit failed: {error}', file=sys.stderr)
            failed = True
    return int(failed)


if __name__ == '__main__':
    if len(sys.argv) != 2:
        sys.exit("usage: audit-dependencies.py /path/to/cargo-audit")
    sys.exit(main(sys.argv[1]))
