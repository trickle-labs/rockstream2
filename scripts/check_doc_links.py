"""Check tracked local Markdown links and supported anchors with pinned Lychee."""
import hashlib
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory, TemporaryFile
from urllib.parse import unquote_to_bytes, urlsplit

VERSION = '0.24.2'
DIGESTS = {
    'af111b5890746a863e60b4929720ab383337843ed15b701515871aa6e8817c2b',  # macOS arm64
    'db236f940ad0dbe02b8c3e12ac0f7b7dcae15be02bb5fb1868def5026b5e01e7',  # macOS x86-64
    '5c44b077feb43359fb7ad0fd60452e33e1ed8a7bfdbfe6fdad029a020252943b',  # Linux x86-64 musl
    '29bc0ac5c5ac3cfe9c312a5783a94f8fca33118d1a7bb687323eab0b52735f79',  # Linux arm64 musl
}
MAX_FILE = 4 * 1024 * 1024
MAX_TOTAL = 32 * 1024 * 1024
MAX_OUTPUT = 16 * 1024 * 1024
MAX_TOOL = 64 * 1024 * 1024


def verified_tool(path):
    if path is None or not Path(path).is_file():
        raise ValueError(f'install the official Lychee {VERSION} binary on PATH')
    with open(path, 'rb') as source:
        data = source.read(MAX_TOOL + 1)
    if len(data) > MAX_TOOL or hashlib.sha256(data).hexdigest() not in DIGESTS:
        raise ValueError(f'Lychee binary does not match the pinned {VERSION} release')
    return str(Path(path).resolve())


def bounded_run(args, *, cwd, env=None):
    def limit_output():
        resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_OUTPUT, MAX_OUTPUT))

    with TemporaryFile() as stdout, TemporaryFile() as stderr:
        result = subprocess.run(args, cwd=cwd, env=env, stdout=stdout, stderr=stderr,
                                timeout=30, preexec_fn=limit_output)
        if stdout.tell() >= MAX_OUTPUT or stderr.tell() >= MAX_OUTPUT:
            raise ValueError('command output exceeded the documentation-check limit')
        stdout.seek(0)
        stderr.seek(0)
        out = stdout.read().decode('utf-8')
        err = stderr.read().decode('utf-8')
        if result.returncode or err:
            raise ValueError(f'command failed or warned: {(out + err)[:4096]}')
        return out


def check(root, binary):
    root = Path(root).resolve(strict=True)
    listed = bounded_run(['git', 'ls-files', '-z'], cwd=root).split('\0')
    tracked = [Path(name) for name in listed if name]
    paths = {root / path for path in tracked}
    for path in tracked:
        paths.update((root / path).parents)
    files = [path for path in tracked if path.name.lower().endswith(('.md', '.markdown'))]
    if not files:
        raise ValueError('no tracked Markdown files')

    def validate(path, source=False):
        path.relative_to(root)
        resolved = path.resolve(strict=True)
        resolved.relative_to(root)
        if path not in paths or resolved not in paths:
            raise ValueError(f'untracked path: {path}')
        if not resolved.is_file() and (source or not resolved.is_dir()):
            raise ValueError(f'unsupported file type: {path}')
        return resolved

    decoded = set()
    def read_utf8(path):
        if path in decoded:
            return 0
        with open(path, 'rb') as source:
            data = source.read(MAX_FILE + 1)
        if len(data) > MAX_FILE:
            raise ValueError(f'document exceeds {MAX_FILE} bytes: {path}')
        data.decode('utf-8')
        decoded.add(path)
        return len(data)

    total = 0
    for path in files:
        total += read_utf8(validate(root / path, source=True))
        if total > MAX_TOTAL:
            raise ValueError(f'document text exceeds {MAX_TOTAL} bytes')
    with TemporaryDirectory(prefix='rockstream-lychee-') as neutral:
        options = [binary, '--config', '/dev/null', '--offline', '--no-progress', '--root-dir', str(root)]
        inputs = [str(root / path) for path in files]
        if any(any(char in name for char in '*?[]{}\\\n\r') for name in inputs):
            raise ValueError('unsupported glob or newline in Markdown input path')
        def run(*args):
            return bounded_run(options + list(args) + ['--'] + inputs, cwd=neutral, env={})
        found = run('--dump-inputs').splitlines()
        if len(found) != len(inputs) or set(found) != set(inputs):
            raise ValueError('Lychee did not consume the exact tracked Markdown inputs')
        for line in run('--dump').splitlines():
            url = urlsplit(line)
            if url.scheme != 'file' or url.netloc:
                raise ValueError(f'unexpected dumped URL: {line}')
            target = Path(unquote_to_bytes(url.path).decode('utf-8'))
            if '%' in str(target.relative_to(root)):
                raise ValueError('ambiguous percent in local target')
            resolved = validate(target)
            if url.fragment:
                if ':~:' in url.fragment or target.suffix.lower() not in ('.md', '.markdown', '.html', '.htm'):
                    raise ValueError(f'unsupported fragment target: {line}')
                total += read_utf8(resolved)
                if total > MAX_TOTAL:
                    raise ValueError(f'document text exceeds {MAX_TOTAL} bytes')
        return run('--include-fragments=anchor-only')


def main():
    try:
        root_out = bounded_run(['git', 'rev-parse', '--show-toplevel'], cwd=Path.cwd())
        if not root_out.endswith('\n'):
            raise ValueError('invalid Git root output')
        print(check(root_out[:-1], verified_tool(shutil.which('lychee'))), end='')
        print('External URLs, undefined references and semantic/contract consistency were not checked')
    except (OSError, UnicodeError, ValueError, subprocess.SubprocessError) as error:
        print(f'documentation check failed: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
