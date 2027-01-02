// The example server and its client, on ClickBench's sample.

import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { join } from 'node:path';
import { test } from 'node:test';
import { promisify } from 'node:util';
import { askAll } from '../examples/clickbench.js';
import { serve } from '../examples/server.js';
import { connect } from '../index.js';
import { CLICKBENCH, json, LIMITS, mayTie, same } from './expected.js';
import { HITS } from './files.js';
import { apart, noted } from './runs.js';

const example = (name) => join(import.meta.dirname, '../examples', name);

/** A server of `tables`, until the test ends, and where it takes queries. */
async function served(t, tables) {
  const db = connect(tables, LIMITS);
  const server = serve(db).listen(0, '127.0.0.1');
  t.after(() => {
    server.close();
    return db.close();
  });
  await once(server, 'listening');
  return { server, url: `http://127.0.0.1:${server.address().port}/query` };
}

test('ClickBench, asked all at once, runs one query at a time and gets its answers', async (t) => {
  const runs = noted(t);
  const { url } = await served(t, CLICKBENCH[0].tables);
  const answers = await askAll(url);
  assert.deepEqual(runs.map(({ sql }) => sql).sort(), CLICKBENCH.map(({ sql }) => sql).sort());
  assert.ok(apart(runs));
  // The client's order is the one they ran in.
  assert.deepEqual(answers.map(({ query }) => CLICKBENCH[query].sql), runs.map(({ sql }) => sql));
  let tied = 0;
  for (const { query, rows } of answers) {
    const { id, sql } = CLICKBENCH[query];
    const expected = (await json(CLICKBENCH[query])).rows;
    if (same(rows.map(Object.values), expected)) continue;
    assert.ok(mayTie(sql) && rows.length === expected.length, `${id} ${sql}`);
    tied++;
  }
  assert.ok(tied < 3, `${tied} of 43 tied`);
});

test('a client that goes away takes its query with it', async (t) => {
  const runs = noted(t);
  const { server, url } = await served(t, { hits: Array(4).fill(HITS) });
  const post = (body, signal) => fetch(url, { method: 'POST', body, signal });
  const [reading, waiting] = [new AbortController(), new AbortController()];
  const sorted = 'SELECT URL, Title, Referer FROM hits ORDER BY Title DESC, URL';
  const read = post(sorted, reading.signal);
  while (runs.length === 0) await new Promise(setImmediate);
  const asked = once(server, 'request');
  const left = Promise.allSettled([read, post('SELECT 1', waiting.signal)]);
  const [, waits] = await asked;
  const count = post('SELECT COUNT(*) AS n, SUM(WatchID) AS sum FROM hits');
  // The server may see clients go in any order, and one that waits would get its turn if the
  // query before it had stopped by then.
  const gone = once(waits, 'close');
  waiting.abort();
  await gone;
  reading.abort();
  await left;
  const [{ n, sum }] = await (await count).json();
  assert.equal(n, 2_000_000);
  // A sum past 2^53 keeps its digits.
  assert.match(sum, /^\d{17,}$/);
  assert.deepEqual(runs.map(({ sql }) => sql.slice(0, 12)), ['SELECT URL, ', 'SELECT COUNT']);
});

test('what a query fails with is the reply', async (t) => {
  const { url } = await served(t, { hits: HITS });
  const failed = await fetch(url, { method: 'POST', body: 'SELECT nope FROM hits' });
  assert.equal(failed.status, 400);
  assert.deepEqual(await failed.json(), { code: 'WCOL_BAD_INPUT', error: 'unknown column "nope"' });
  assert.equal((await fetch(url)).status, 404);
});

test('both run as programs', async (t) => {
  const server = spawn(process.execPath, [example('server.js'), HITS, '0']);
  t.after(() => server.kill());
  const [line] = await once(server.stdout.setEncoding('utf8'), 'data');
  const args = [example('clickbench.js'), line.trim()];
  const { stdout } = await promisify(execFile)(process.execPath, args);
  const lines = stdout.trim().split('\n');
  assert.equal(lines.length, 44);
  assert.match(lines[0], /^Q\d+ +waited +0 ms, ran +\d+ ms, \d+ rows$/);
  assert.match(lines[43], /^43 queries in \d+ ms$/);
});
