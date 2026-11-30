#!/usr/bin/env node
// Check relative Markdown link targets; fragments, HTML and external URLs are not validated.
import { marked } from 'marked';
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync, realpathSync, statSync } from 'node:fs';
import { dirname, isAbsolute, relative, resolve, sep } from 'node:path';

const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
const rootOutput = decoder.decode(execFileSync('git', ['rev-parse', '--show-toplevel']));
if (!rootOutput.endsWith('\n')) throw new Error('invalid Git root output');
const root = realpathSync(rootOutput.slice(0, -1));
const tracked = decoder.decode(execFileSync('git', ['ls-files', '-z'], { cwd: root }))
  .split('\0').filter(Boolean);
const paths = new Set(tracked);
paths.add('');
for (const file of tracked) {
  for (let dir = dirname(file); dir !== '.'; dir = dirname(dir)) paths.add(dir);
}
const files = tracked.filter(file => /\.(?:md|markdown)$/i.test(file));
if (!files.length) throw new Error('no tracked Markdown files to check');
let checked = 0;
const failures = [];
const outside = path => {
  const rel = relative(root, path);
  return rel === '..' || rel.startsWith(`..${sep}`) || isAbsolute(rel);
};

for (const file of files) {
  let tokens;
  try {
    const source = realpathSync(resolve(root, file));
    if (outside(source) || !paths.has(relative(root, source)) || !statSync(source).isFile()) {
      throw new Error('invalid Markdown source');
    }
    tokens = marked.lexer(decoder.decode(readFileSync(source)));
  } catch {
    failures.push(`${file}: cannot read or parse Markdown`);
    continue;
  }
  marked.walkTokens(tokens, token => {
    if (token.type !== 'link' && token.type !== 'image') return;
    const href = token.href;
    if (!href || href.startsWith('#') || href.startsWith('/') || /^[a-z][a-z\d+.-]*:/i.test(href)) return;
    if (href.includes('&')) {
      failures.push(`${file}: ${href} (ambiguous HTML entity)`);
      return;
    }
    const pathname = href.split(/[?#]/, 1)[0];
    if (!pathname) return;
    checked++;
    try {
      const target = resolve(root, dirname(file), decodeURIComponent(pathname));
      const relativeTarget = relative(root, target);
      if (outside(target) || !paths.has(relativeTarget) || !existsSync(target)) {
        failures.push(`${file}: ${href}`);
      } else if (outside(realpathSync(target)) || !paths.has(relative(root, realpathSync(target)))) {
        failures.push(`${file}: ${href}`);
      }
    } catch {
      failures.push(`${file}: ${href}`);
    }
  });
}
if (failures.length) {
  for (const failure of failures) console.error(`Invalid relative target: ${failure}`);
  process.exitCode = 1;
} else {
  console.log(`Checked ${checked} relative Markdown targets in ${files.length} tracked Markdown files`);
  console.log('Undefined references, fragments, root-relative links, external URLs, HTML links and semantic consistency were not checked');
}
