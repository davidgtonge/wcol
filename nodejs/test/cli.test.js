// `npx @wcol/node`: what it prints, where, and how it exits.

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setTimeout } from 'node:timers/promises';
import { CLI, wcol } from './command.js';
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

const noSignals = process.platform === 'win32' && 'Windows has no signals';

test('stopped as it writes files, it leaves none', { skip: noSignals }, async () => {
  for (const signal of /** @type {const} */ (['SIGINT', 'SIGTERM'])) {
    const folder = mkdtempSync(join(tmpdir(), 'wcol-'));
    const sql = 'SELECT * FROM hits ORDER BY URL';
    const child = spawn(process.execPath, [CLI, HITS, sql, '--output', join(folder, 'out/')]);
    const ended = once(child, 'exit');
    while (readdirSync(folder).length === 0) {
      assert.equal(child.exitCode, null, 'it ended too soon');
      await setTimeout(1);
    }
    child.kill(signal);
    assert.deepEqual(await ended, [null, signal]);
    assert.deepEqual(readdirSync(folder), []);
    rmSync(folder, { recursive: true });
  }
});

test('it exits with 1, and says why, if it has no answer', async () => {
  const failed = await wcol(TINY, 'SELECT nope FROM hits');
  assert.deepEqual(failed, { status: 1, stdout: '', stderr: 'unknown column\n' });
  const mistyped = await wcol();
  assert.match(mistyped.stderr, /^usage: wcol <file\.parquet \| file\.csv> /);
  assert.deepEqual([mistyped.status, mistyped.stdout], [1, '']);
});
