"""Select the docs lane only for a proven, narrow integration-tree diff."""
import json
import os
import re
import subprocess
import sys

SHA = re.compile(r'[0-9a-f]{40}')
# Evidence prose can be nested at arbitrary depth. Keep integrity bundles full.
DOC = re.compile(rb'(?:docs/(?:adr|planning|reference)/[A-Za-z0-9_-]+|'
                 rb'evidence/(?:[A-Za-z0-9_-][A-Za-z0-9_.-]*/)*'
                 rb'[A-Za-z0-9_-][A-Za-z0-9_.-]*)\.md')
MODIFIED = re.compile(rb':100644 100644 [0-9a-f]{40} [0-9a-f]{40} M')


def docs_only(raw, evidence_tree=b''):
    fields = raw.split(b'\0')
    if len(fields) < 3 or fields[-1] or len(fields) % 2 != 1:
        return False
    paths = fields[1:-1:2]
    if not all(MODIFIED.fullmatch(header) and DOC.fullmatch(path)
               and path.rsplit(b'/', 1)[-1] != b'AGENTS.md'
               for header, path in zip(fields[0:-1:2], paths)):
        return False
    evidence = [path for path in paths if path.startswith(b'evidence/')]
    if not evidence:
        return True

    # The tracked integration tree, not the working directory, determines
    # whether a report belongs to an integrity bundle. Unknown inventory is full.
    if not evidence_tree.endswith(b'\0'):
        return False
    tracked = set(evidence_tree[:-1].split(b'\0'))
    if (not all(path.startswith(b'evidence/') for path in tracked)
            or not set(evidence) <= tracked):
        return False
    protected = tuple(path.rpartition(b'/')[0] + b'/' for path in tracked
                      if (path.rsplit(b'/', 1)[-1].lower().startswith(b'sha256sums')
                          or path.lower().endswith(b'.sha256')))
    return not any(path.startswith(protected) for path in evidence)


def git(*args):
    return subprocess.check_output(['git', *args], timeout=10)


def select(env):
    if env.get('GITHUB_EVENT_NAME') != 'pull_request' or env.get('GITHUB_RUN_ATTEMPT') != '1':
        return 'full'
    try:
        with open(env['GITHUB_EVENT_PATH'], encoding='utf-8') as event:
            pr = json.load(event)['pull_request']
        base, head, merge = pr['base']['sha'], pr['head']['sha'], env['GITHUB_SHA']
        if not all(SHA.fullmatch(sha) for sha in (base, head, merge)):
            return 'full'
        if git('rev-parse', 'HEAD').decode().strip() != merge:
            return 'full'
        if git('show', '-s', '--format=%P', 'HEAD').decode().split() != [base, head]:
            return 'full'
        raw = git('diff', '--raw', '--no-abbrev', '--no-renames', '--no-ext-diff',
                  '--no-textconv', '--ignore-submodules=none', '-z', base, merge, '--')
        evidence_tree = b''
        if b'\0evidence/' in raw:
            evidence_tree = git('ls-tree', '--full-tree', '-r', '-z', '--name-only',
                                merge, '--', 'evidence/')
        return 'docs' if docs_only(raw, evidence_tree) else 'full'
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as error:
        print(f'Fast selection uncertain; using full baseline: {error}', file=sys.stderr)
        return 'full'


if __name__ == '__main__':
    print(select(os.environ))
