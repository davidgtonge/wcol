// `npx @wcol/node`: what it prints, where, and how it exits.

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { createServer } from 'node:http';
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

test('it reads a small file at a URL in one request', async (t) => {
  const file = readFileSync(TINY);
  const server = createServer((request, response) => {
    const [, from, to] = /^bytes=(\d*)-(\d*)$/.exec(request.headers.range ?? '') ?? assert.fail();
    const start = from === '' ? Math.max(0, file.length - Number(to)) : Number(from);
    const end = from === '' ? file.length : Math.min(Number(to) + 1, file.length);
    const range = `bytes ${start}-${end - 1}/${file.length}`;
    response.writeHead(206, { 'content-range': range, etag: '"1"' }).end(file.subarray(start, end));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  const { port } = /** @type {import('node:net').AddressInfo} */ (server.address());
  const url = `http://127.0.0.1:${port}/tiny.parquet`;
  const { stdout, stderr } = await wcol(url, 'SELECT id, s FROM hits WHERE id = 1');
  assert.equal(stdout, '{"columns":["id","s"],"rows":[[1,"apple"]]}\n');
  assert.ok(stderr.endsWith(` workers, 1 request for ${file.length} bytes\n`), stderr);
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
  assert.deepEqual(failed, { status: 1, stdout: '', stderr: 'unknown column "nope"\n' });
  const mistyped = await wcol();
  assert.match(mistyped.stderr, /^usage: wcol <file\.parquet \| file\.csv> /);
  assert.deepEqual([mistyped.status, mistyped.stdout], [1, '']);
});
