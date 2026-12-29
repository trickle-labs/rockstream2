"""Select the docs lane only for a proven, narrow integration-tree diff."""
import json
import os
import re
import subprocess
import sys

SHA = re.compile(r'[0-9a-f]{40}')
# Only reviewed prose paths. Nested evidence may contain checksummed inputs.
DOC = re.compile(rb'(?:docs/(?:adr|planning|reference)/[A-Za-z0-9_-]+|'
                 rb'evidence/ms[0-9]+/README)\.md')
MODIFIED = re.compile(rb':100644 100644 [0-9a-f]{40} [0-9a-f]{40} M')


def docs_only(raw):
    fields = raw.split(b'\0')
    if len(fields) < 3 or fields[-1] or len(fields) % 2 != 1:
        return False
    return all(MODIFIED.fullmatch(header) and DOC.fullmatch(path)
               for header, path in zip(fields[0:-1:2], fields[1:-1:2]))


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
        return 'docs' if docs_only(raw) else 'full'
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as error:
        print(f'Fast selection uncertain; using full baseline: {error}', file=sys.stderr)
        return 'full'


if __name__ == '__main__':
    print(select(os.environ))
