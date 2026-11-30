import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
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
function check(dir) {
  return spawnSync(process.execPath, [script], { cwd: dir, encoding: 'utf8' });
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
