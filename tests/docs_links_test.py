import importlib.util
import os
import re
import shlex
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

spec = importlib.util.spec_from_file_location('doc_links', Path(__file__).resolve().parent.parent / 'scripts/check_doc_links.py')
doc_links = importlib.util.module_from_spec(spec)
spec.loader.exec_module(doc_links)
BINARY = shutil.which('lychee')


class DocLinks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        global BINARY
        BINARY = doc_links.verified_tool(BINARY)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        subprocess.run(['git', 'init', '-q'], cwd=self.root, check=True)

    def write(self, path, content):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content if isinstance(content, bytes) else content.encode())

    def stage(self):
        subprocess.run(['git', 'add', '-A'], cwd=self.root, check=True)

    def test_pinned_binary_and_reject_wrong_binary(self):
        self.assertEqual(doc_links.verified_tool(BINARY), str(Path(BINARY).resolve()))
        wrong = self.root / 'wrong'
        wrong.write_text('not a release binary')
        with self.assertRaises(ValueError):
            doc_links.verified_tool(wrong)
        with self.assertRaises(ValueError):
            doc_links.verified_tool(None)

    def test_suite_never_executes_an_unverified_binary(self):
        fake = self.root / 'lychee'
        marker = self.root / 'executed'
        fake.write_text(f'#!/bin/sh\nprintf called > {shlex.quote(str(marker))}\nexit 1\n')
        fake.chmod(0o755)
        subprocess.run([str(fake)], check=False)
        self.assertTrue(marker.exists(), 'fake executable must be runnable for this control')
        marker.unlink()
        env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ['PATH'])
        result = subprocess.run([sys.executable, str(Path(__file__)), 'DocLinks.test_links_fragments_and_fenced_examples'],
                                env=env, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(marker.exists(), 'unverified binary was executed')

    def test_documented_bootstrap_stops_on_setup_or_checksum_failure(self):
        readme = Path(__file__).resolve().parent.parent / 'README.md'
        match = re.search(r'```sh\n(lychee_archive=.*?)\n```', readme.read_text(), re.S)
        self.assertIsNotNone(match)
        curl_marker, tar_marker = self.root / 'curl-called', self.root / 'tar-called'
        curl = self.root / 'curl'
        curl.write_text(f'#!/bin/sh\nprintf called > {shlex.quote(str(curl_marker))}\n'
                        'while [ "$#" -gt 0 ]; do if [ "$1" = -o ]; then shift; target=$1; fi; shift; done\n'
                        'printf invalid > "$target"\n')
        tar = self.root / 'tar'
        tar.write_text(f'#!/bin/sh\nprintf called > {shlex.quote(str(tar_marker))}\n')
        for path in (curl, tar): path.chmod(0o755)
        env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ['PATH'], TMPDIR=str(self.root))
        result = subprocess.run(['sh', '-c', match.group(1)], env=env, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('checksum mismatch', result.stderr)
        self.assertTrue(curl_marker.exists())
        self.assertFalse(tar_marker.exists())
        curl_marker.unlink()
        mktemp = self.root / 'mktemp'
        mktemp.write_text('#!/bin/sh\nexit 7\n')
        mktemp.chmod(0o755)
        result = subprocess.run(['sh', '-c', match.group(1)], env=env, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(curl_marker.exists())
        self.assertFalse(tar_marker.exists())

    def test_links_fragments_and_fenced_examples(self):
        self.write('readme.md', '[good](with%20space.md#title) [ref][r] ![img](image.png)\n\n[r]: with%20space.md\n\n```\n[ignore](missing.md)\n```\n')
        self.write('with space.md', '# Title\n')
        self.write('image.png', b'fixture')
        self.stage()
        self.assertIn('0 Errors', doc_links.check(self.root, BINARY))

    def test_missing_path_reference_anchor_and_entity(self):
        for text, extras in (
            ('[bad](missing.md)', {}),
            ('[bad][r]\n\n[r]: missing.md', {}),
            ('[bad](target.md#missing)', {'target.md': '# Existing'}),
            ('[bad](file&#46;md)', {'file&': 'decoy'}),
            ('[bad](%ZZ.md)', {'%ZZ.md': 'decoy'}),
            ('[bad](../outside.md)', {}),
        ):
            with self.subTest(text=text), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp).resolve()
                subprocess.run(['git', 'init', '-q'], cwd=root, check=True)
                (root / 'readme.md').write_text(text)
                for path, contents in extras.items(): (root / path).write_text(contents)
                subprocess.run(['git', 'add', '-A'], cwd=root, check=True)
                with self.assertRaises((ValueError, OSError)) as error:
                    doc_links.check(root, BINARY)
                if '#missing' in text:
                    self.assertIn('missing', str(error.exception))
                    self.assertIn('readme.md', str(error.exception))

    def test_untracked_and_escaping_symlink_fail(self):
        self.write('readme.md', '[bad](target)')
        self.write('target', 'untracked')
        subprocess.run(['git', 'add', 'readme.md'], cwd=self.root, check=True)
        with self.assertRaises(ValueError): doc_links.check(self.root, BINARY)
        (self.root / 'target').unlink()
        (self.root / 'target').symlink_to('/etc/passwd')
        self.stage()
        with self.assertRaises(ValueError): doc_links.check(self.root, BINARY)

    def test_hostile_config_and_ignore_do_not_suppress_or_execute(self):
        self.write('readme.md', '[bad](missing.md)')
        self.write('.lycheeignore', '.*\n')
        marker = self.root / 'marker'
        helper = self.root / 'helper.sh'
        helper.write_text(f'#!/bin/sh\ntouch "{marker}"\n')
        helper.chmod(0o755)
        self.write('lychee.toml', f'exclude = [".*"]\npreprocess = {{ command = "{helper}" }}\n')
        self.stage()
        with self.assertRaises((ValueError, OSError)): doc_links.check(self.root, BINARY)
        self.assertFalse(marker.exists())

    def test_unsupported_source_names_and_nonregular_files_fail(self):
        self.write('a[1].md', '[bad](missing.md)')
        self.stage()
        with self.assertRaises(ValueError): doc_links.check(self.root, BINARY)
        (self.root / 'a[1].md').unlink()
        self.write('readme.md', '# valid')
        self.stage()
        (self.root / 'readme.md').unlink()
        os.mkfifo(self.root / 'readme.md')
        with self.assertRaises(ValueError): doc_links.check(self.root, BINARY)

    def test_invalid_utf8_unsupported_fragment_and_target_fifo_fail(self):
        for name, contents, target in (
            ('bad source', b'[bad](file-\xff.md)', None),
            ('bad html fragment', b'[bad](target.html#missing)', ('target.html', b'\xff<html></html>')),
            ('unsupported fragment', b'[bad](target.txt#missing)', ('target.txt', b'text')),
            ('target fifo', b'[bad](target.md#missing)', ('target.md', b'# heading')),
        ):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp).resolve()
                subprocess.run(['git', 'init', '-q'], cwd=root, check=True)
                (root / 'readme.md').write_bytes(contents)
                if target: (root / target[0]).write_bytes(target[1])
                subprocess.run(['git', 'add', '-A'], cwd=root, check=True)
                if name == 'target fifo':
                    (root / 'target.md').unlink()
                    os.mkfifo(root / 'target.md')
                with self.assertRaises((ValueError, UnicodeError)): doc_links.check(root, BINARY)

    def test_total_limit_stops_before_reading_more_sources(self):
        import builtins
        from unittest.mock import patch
        for name in ('a.md', 'b.md', 'c.md'):
            self.write(name, 'xx')
        self.stage()
        opened = []
        original = builtins.open
        def capture(path, *args, **kwargs):
            if Path(path).suffix == '.md': opened.append(Path(path).name)
            return original(path, *args, **kwargs)
        with patch.object(doc_links, 'MAX_TOTAL', 1), patch('builtins.open', side_effect=capture):
            with self.assertRaisesRegex(ValueError, 'document text exceeds'):
                doc_links.check(self.root, BINARY)
        self.assertEqual(opened, ['a.md'])

    def test_warn_and_output_exhaustion_fail(self):
        with self.assertRaisesRegex(ValueError, 'warned'):
            doc_links.bounded_run([sys.executable, '-c', 'import sys; print("[WARN] ignored", file=sys.stderr)'], cwd=self.root)
        with self.assertRaises(ValueError):
            doc_links.bounded_run([sys.executable, '-c', 'import os; os.write(1, b"x" * (17 * 1024 * 1024))'], cwd=self.root)


if __name__ == '__main__':
    unittest.main()
