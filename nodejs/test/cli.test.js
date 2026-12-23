// `npx wcol`: what it prints, where, and how it exits.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import { wcol } from './command.js';
import { HITS, TINY } from './files.js';

test('it prints the answer as JSON, and its time apart from it', async () => {
  const { status, stdout, stderr } = await wcol(TINY, 'SELECT id, s FROM hits WHERE id = 1');
  assert.equal(status, 0);
  assert.equal(stdout, '{"columns":["id","s"],"rows":[[1,"apple"]]}\n');
  assert.match(stderr, /^\d+\.\d ms, \d+ tasks on \d+ workers\n$/);
});

test('it takes the options of the native command', async () => {
  const sql = 'SELECT EventDate FROM h';
  const options = ['--table', 'h', '--types', 'EventDate=DATE', '--row-cap', '7', '--threads', '0'];
  const { stdout, stderr } = await wcol(HITS, sql, ...options);
  const { rows, ...rest } = JSON.parse(stdout);
  assert.equal(rows.length, 7);
  assert.match(rows[0][0], /^2013-07-\d\d$/);
  assert.deepEqual(rest, { columns: ['EventDate'], truncated: true });
  assert.match(stderr, / on one thread\n$/);
});

test('it prints an answer of any size whole', async () => {
  const { stdout } = await wcol(HITS, 'SELECT WatchID, URL FROM hits', '--row-cap', '0');
  assert.equal(JSON.parse(stdout).rows.length, 500_000);
});

test('it exits with 1, and says why, if it has no answer', async () => {
  const failed = await wcol(TINY, 'SELECT nope FROM hits');
  assert.deepEqual(failed, { status: 1, stdout: '', stderr: 'unknown column\n' });
  const mistyped = await wcol();
  assert.match(mistyped.stderr, /^usage: wcol <file\.parquet> <sql> /);
  assert.deepEqual([mistyped.status, mistyped.stdout], [1, '']);
});
