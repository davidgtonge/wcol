// `npx wcol`: what it prints, where, and how it exits.

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { test } from 'node:test';
import { HITS, TINY } from './files.js';

/** Run the command with `args`: its exit status, output and errors. */
function wcol(...args) {
  const cli = join(import.meta.dirname, '../cli.js');
  const { status, stdout, stderr } = spawnSync(process.execPath, [cli, ...args], {
    encoding: 'utf8',
    maxBuffer: 2 ** 28,
  });
  return { status, stdout, stderr };
}

test('it prints the answer as JSON, of a table named after its file', () => {
  const answer = { columns: ['id', 's'], rows: [[1, 'apple']] };
  const printed = { status: 0, stdout: `${JSON.stringify(answer)}\n`, stderr: '' };
  assert.deepEqual(wcol(TINY, 'SELECT id, s FROM tiny ORDER BY id LIMIT 1'), printed);
  const named = wcol(TINY, 'SELECT id, s FROM t WHERE id = 1', '--table', 't', '--threads', '1');
  assert.deepEqual(named, printed);
});

test('it prints as many rows as its cap', () => {
  const rows = (...cap) =>
    JSON.parse(wcol(HITS, 'SELECT WatchID FROM h', '--table', 'h', ...cap).stdout).rows.length;
  assert.equal(rows(), 100_000);
  assert.equal(rows('--row-cap', '7'), 7);
  assert.equal(rows('--row-cap', '0'), 500_000);
});

test('it reads an integer column as the date it is told', () => {
  const sql = 'SELECT MIN(EventDate) AS d FROM h';
  const { stdout } = wcol(HITS, sql, '--table', 'h', '--types', 'EventDate=DATE');
  assert.match(stdout, /^\{"columns":\["d"\],"rows":\[\["2013-07-\d\d"\]\]\}\n$/);
});

test('it exits with 1 for a query that fails, and with 2 for what is not one', () => {
  const failed = wcol(TINY, 'SELECT nope FROM tiny');
  assert.deepEqual(failed, { status: 1, stdout: '', stderr: 'unknown column\n' });
  for (const args of [[], [TINY], [TINY, 'SELECT 1', '--threads', 'x'], [TINY, 'a', '--what']]) {
    const { status, stdout, stderr } = wcol(...args);
    assert.deepEqual([status, stdout], [2, '']);
    assert.ok(stderr.length > 0);
  }
  assert.match(wcol('--help').stdout, /^usage: wcol/);
});
