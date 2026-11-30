import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { chmodSync, mkdtempSync, mkdirSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

const script = resolve(dirname(fileURLToPath(import.meta.url)), '../scripts/check-doc-links.mjs');
function fixture(t, files) {
  const dir = mkdtempSync(join(tmpdir(), 'rockstream-docs-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  execFileSync('git', ['init', '-q', dir]);
  for (const [name, content] of Object.entries(files)) {
    const path = join(dir, name);
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, content);
  }
  execFileSync('git', ['-C', dir, 'add', '.']);
  return dir;
}
function check(dir, env = process.env) {
  return spawnSync(process.execPath, [script], { cwd: dir, env, encoding: 'utf8' });
}

test('checks inline, reference and image paths while ignoring fenced examples', t => {
  const dir = fixture(t, {
    'nested/readme.md': '[inline](../with%20space.md#unchecked) [ref][r] ![image](../pic.png)\n\n[r]: ../with%20space.md\n\n```\n[example](missing.md)\n```\n',
    'with space.md': '# Target\n',
    'pic.png': 'fixture',
  });
  const result = check(dir);
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /Checked 3 relative Markdown targets/);
  assert.match(result.stdout, /fragments.*not checked/i);
});

test('fails on missing, renamed or deleted tracked targets', t => {
  const dir = fixture(t, {
    'readme.md': '[missing](absent.md) [ref][r] ![image](gone.png)\n\n[r]: old.md\n',
    'old.md': '# old\n',
    'gone.png': 'old image',
  });
  unlinkSync(join(dir, 'old.md'));
  unlinkSync(join(dir, 'gone.png'));
  const result = check(dir);
  assert.equal(result.status, 1);
  for (const name of ['absent.md', 'old.md', 'gone.png']) assert.match(result.stderr, new RegExp(name));
});

test('fails on a broken reference-style link', t => {
  const dir = fixture(t, { 'readme.md': '[reference][id]\n\n[id]: missing.md\n' });
  const result = check(dir);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /Invalid relative target: readme\.md: missing\.md/);
});

test('checks uppercase and .markdown filenames', t => {
  const dir = fixture(t, {
    'UPPER.MD': '[bad](missing.md)\n',
    'extra.markdown': '[also bad](missing-again.md)\n',
  });
  const result = check(dir);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /UPPER\.MD: missing\.md/);
  assert.match(result.stderr, /extra\.markdown: missing-again\.md/);
});

test('fails on malformed escapes, paths outside the checkout and escaping symlinks', t => {
  const dir = fixture(t, { 'readme.md': '[bad](%ZZ.md) [escape](../outside.md) [link](escape.md)\n' });
  symlinkSync('/etc/passwd', join(dir, 'escape.md'));
  execFileSync('git', ['-C', dir, 'add', 'escape.md']);
  const result = check(dir);
  assert.equal(result.status, 1);
  for (const name of ['%ZZ.md', '../outside.md', 'escape.md']) assert.ok(result.stderr.includes(name));
});

test('does not accept an untracked local target', t => {
  const dir = fixture(t, { 'readme.md': '[target](only-local.md)\n' });
  writeFileSync(join(dir, 'only-local.md'), '# untracked\n');
  const result = check(dir);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /only-local\.md/);
});

test('does not read a tracked Markdown symlink outside the checkout', t => {
  const dir = fixture(t, { 'readme.md': '# Safe\n' });
  symlinkSync('/etc/passwd', join(dir, 'outside.md'));
  execFileSync('git', ['-C', dir, 'add', 'outside.md']);
  const result = check(dir);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /outside\.md: cannot read or parse Markdown/);
});

test('fails when there are no tracked Markdown files', t => {
  const dir = fixture(t, { 'tracked.txt': 'not Markdown' });
  const result = check(dir);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /no tracked Markdown files/);
});

test('fails closed on non-UTF-8 tracked filenames', t => {
  const dir = fixture(t, { 'readme.md': '# Safe\n', '\uFFFD.md': '# Also safe\n' });
  const bin = join(dir, 'bin');
  mkdirSync(bin);
  const git = join(bin, 'git');
  writeFileSync(git, '#!/bin/sh\nif [ "$1" = rev-parse ]; then pwd; else printf "readme.md\\0\\377.md\\0\\357\\277\\275.md\\0"; fi\n');
  chmodSync(git, 0o755);
  const result = check(dir, { ...process.env, PATH: `${bin}:${process.env.PATH}` });
  assert.notEqual(result.status, 0);
});

test('checks the checkout whose root name has trailing whitespace', t => {
  const parent = mkdtempSync(join(tmpdir(), 'rockstream-docs-roots-'));
  t.after(() => rmSync(parent, { recursive: true, force: true }));
  for (const [name, contents] of [['repo', '# Safe\n'], ['repo ', '[bad](missing.md)\n']]) {
    const dir = join(parent, name);
    mkdirSync(dir);
    execFileSync('git', ['init', '-q', dir]);
    writeFileSync(join(dir, 'readme.md'), contents);
    execFileSync('git', ['-C', dir, 'add', 'readme.md']);
  }
  const result = check(join(parent, 'repo '));
  assert.equal(result.status, 1);
  assert.match(result.stderr, /missing\.md/);
});

test('preserves a leading BOM in a tracked filename', t => {
  const dir = fixture(t, { '\uFEFFreadme.md': '[bad](missing.md)\n' });
  writeFileSync(join(dir, 'readme.md'), '# Untracked decoy\n');
  const result = check(dir);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /missing\.md/);
});

test('rejects ambiguous HTML entities in relative link destinations', t => {
  const dir = fixture(t, {
    'readme.md': '[bad](file&#46;md) [named](foo&amp;bar.md)\n',
    'file&': 'decoy',
    'foo&amp;bar.md': '# Decoy\n',
  });
  const result = check(dir);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /file&#46;md/);
  assert.match(result.stderr, /foo&amp;bar\.md/);
});

test('rejects a tracked Markdown source replaced by a FIFO', t => {
  const dir = fixture(t, { 'fifo.md': '# tracked\n' });
  unlinkSync(join(dir, 'fifo.md'));
  execFileSync('mkfifo', [join(dir, 'fifo.md')]);
  const result = spawnSync(process.execPath, [script], { cwd: dir, encoding: 'utf8', timeout: 5000 });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /fifo\.md: cannot read or parse Markdown/);
});

test('fails closed on invalid UTF-8 Markdown content', t => {
  const dir = fixture(t, { 'readme.md': '# temporary\n', 'file-\uFFFD.md': '# Decoy\n' });
  const invalid = Buffer.concat([Buffer.from('[bad](file-'), Buffer.from([0xff]), Buffer.from('.md)\n')]);
  writeFileSync(join(dir, 'readme.md'), invalid);
  const result = check(dir);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /readme\.md: cannot read or parse Markdown/);
});
