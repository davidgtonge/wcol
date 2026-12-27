// A connection: its queue, its files, and its end.

import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import {
  copyFileSync,
  mkdtempSync,
  readFileSync,
  renameSync,
  rmSync,
  truncateSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, test } from 'node:test';
import { promisify } from 'node:util';
import { connect, query } from '../index.js';
import { HITS, TINY, TYPES } from './files.js';
import { collect, parquetFiles, threads, within } from './process.js';
import { apart, noted } from './runs.js';

const COUNT = 'SELECT COUNT(*) AS n FROM t';
const LONG = 'SELECT WatchID, URL, Title, Referer FROM t';
const closed = { name: 'WcolError', code: 'WCOL_CLOSED' };
const reason = new Error('enough');

const folder = mkdtempSync(join(tmpdir(), 'wcol-connect-'));
after(() => rmSync(folder, { recursive: true }));
/** A copy of `file` that a test may change. */
function copy(file, name) {
  const path = join(folder, name);
  copyFileSync(file, path);
  return path;
}

test('queries asked at once run one at a time, in order', async (t) => {
  const runs = noted(t);
  const db = connect({ t: HITS });
  const sqls = Array.from({ length: 12 }, (_, n) => `SELECT ${n} AS n, MAX(URL) AS u FROM t`);
  const answers = await Promise.all(sqls.map((sql) => db.query(sql).all()));
  assert.deepEqual(answers.map(([{ n }]) => n), sqls.map((_, n) => n));
  assert.deepEqual(runs.map(({ sql }) => sql), sqls);
  assert.ok(apart(runs));
  await db.close();
});

test('a query that fails, is left or is aborted lets the next one run', async (t) => {
  const runs = noted(t);
  const db = connect({ t: HITS });
  const leave = async () => {
    for await (const row of db.query(LONG)) if (row) return 'left';
  };
  const running = new AbortController();
  const abort = async () => {
    for await (const row of db.query(LONG, { signal: running.signal })) if (row) running.abort(reason);
  };
  const waiting = new AbortController();
  const waited = db.query(LONG, { signal: waiting.signal }).all();
  const asked = [
    waited,
    db.query('SELECT nope FROM t').all(),
    leave(),
    abort(),
    db.query('not SQL', { signal: waiting.signal }).all(),
    db.query(COUNT, { signal: AbortSignal.abort(reason) }).all(),
    db.query(COUNT).all(),
  ];
  setTimeout(() => waiting.abort(reason), 1);
  const ended = await Promise.allSettled(asked);
  assert.deepEqual(ended.map(({ value, reason }) => value ?? reason.code ?? reason), [
    reason,
    'WCOL_BAD_INPUT',
    'left',
    reason,
    reason,
    reason,
    [{ n: 500_000 }],
  ]);
  // The two that were aborted before their turn never ran.
  assert.deepEqual(runs.map(({ sql }) => sql), [LONG, 'SELECT nope FROM t', LONG, LONG, COUNT]);
  assert.ok(apart(runs));
  await db.close();
});

test('an unread query blocks no other, and one forgotten half read does until it is garbage', async () => {
  const db = connect({ t: HITS });
  const unread = db.query(LONG);
  const forget = async () => {
    const rows = db.query(LONG)[Symbol.asyncIterator]();
    assert.equal((await rows.next()).done, false);
  };
  await forget();
  let answer;
  const next = db.query(COUNT).all().then((rows) => (answer = rows));
  const answered = async () => {
    await collect();
    return answer !== undefined;
  };
  assert.ok(await within(10, answered));
  assert.deepEqual(await next, [{ n: 500_000 }]);
  assert.equal((await unread.all()).length, 500_000);
  await db.close();
});

test('a signal ends the wait of a query inside the loop it waits for', async () => {
  const db = connect({ t: HITS });
  const loop = async () => {
    for await (const row of db.query(LONG)) {
      if (row) await db.query(COUNT, { signal: AbortSignal.timeout(50) }).all();
    }
  };
  await assert.rejects(loop(), { name: 'TimeoutError' });
  assert.deepEqual(await db.query(COUNT).all(), [{ n: 500_000 }]);
  await db.close();
});

test('it closes once the queries asked of it have ended, and takes no more', async () => {
  const db = connect({ t: HITS, u: TINY });
  const unread = db.query(COUNT);
  const asked = [db.query(COUNT).all(), db.query('SELECT COUNT(*) AS n FROM u').all()];
  const closing = db.close();
  await assert.rejects(db.query(COUNT).all(), closed);
  await assert.rejects(unread.all(), closed);
  assert.deepEqual(await Promise.all(asked), [[{ n: 500_000 }], [{ n: 8 }]]);
  await closing;
  await db.close();
  assert.equal(parquetFiles() ?? 0, 0);
  await connect({ t: TINY }).close();
});

test('its files stay open between queries, and no thread does', async (t) => {
  const idle = threads();
  const db = connect({ t: HITS, u: [TINY, TINY] });
  assert.equal(parquetFiles() ?? 0, 0);
  await db.query(COUNT).all();
  assert.ok(await within(5, () => threads() <= idle));
  if (parquetFiles() === undefined) t.diagnostic('this system does not say which files are open');
  else assert.equal(parquetFiles(), 3);
  await db.close();
  assert.equal(parquetFiles() ?? 0, 0);
});

test('a query reads the files as they are when it starts', async () => {
  const path = copy(TINY, 'changes.parquet');
  const db = connect({ t: path });
  const rows = async () => (await db.query(COUNT).all())[0].n;
  assert.equal(await rows(), 8);
  // Written to where it is.
  copyFileSync(TYPES, path);
  assert.equal(await rows(), 40);
  // Another file in its place. Windows does not let one replace a file that is open.
  if (process.platform !== 'win32') {
    renameSync(copy(TINY, 'other.parquet'), path);
    assert.equal(await rows(), 8);
  }
  truncateSync(path, 10);
  await assert.rejects(rows(), { code: 'WCOL_BAD_INPUT', message: /changes\.parquet: / });
  copyFileSync(TINY, path);
  assert.equal(await rows(), 8);
  await db.close();
});

test('a file written to while a query reads it fails the query', async () => {
  const path = copy(HITS, 'read.parquet');
  const db = connect({ t: path });
  for (const answer of [db.query(LONG), query({ t: path }, LONG)]) {
    const read = async () => {
      let first = true;
      for await (const row of answer) {
        // The bytes it had, which no query can know. A copy on Windows would keep the time of its
        // last write too.
        if (row && first) writeFileSync(path, readFileSync(HITS));
        first = false;
      }
    };
    await assert.rejects(read(), { code: 'WCOL_RETRYABLE', message: /it changed while a query read it/ });
  }
  await db.close();
});

test('a file that lost its name while a query reads it does not', async (t) => {
  if (process.platform === 'win32') return t.skip('Windows does not take the name of an open file');
  const path = copy(HITS, 'unlinked.parquet');
  const db = connect({ t: path });
  let rows = 0;
  for await (const row of db.query(LONG)) {
    if (rows === 0) rmSync(path);
    rows += row ? 1 : 0;
  }
  assert.equal(rows, 500_000);
  await db.close();
});

test('what cannot be asked is refused at once', () => {
  const typed = (message) => ({ name: 'TypeError', message });
  assert.throws(() => connect({}), typed(/one table/));
  assert.throws(() => connect({ t: TINY }, { memory: 0 }), typed(/memory/));
  assert.throws(() => connect({ t: TINY }).query(), typed(/SQL/));
});

test('a process waits for the queries it reads, and not for a connection left open', async () => {
  const child = async (body) => {
    const index = JSON.stringify(new URL('../index.js', import.meta.url).href);
    const head = `import { connect } from ${index}; const db = connect({ t: ${JSON.stringify(HITS)} });`;
    const args = ['--input-type=module', '-e', `${head}\n${body}`];
    return (await promisify(execFile)(process.execPath, args, { timeout: 20_000 })).stdout;
  };
  const long = `db.query(${JSON.stringify(LONG)})`;
  const count = `db.query(${JSON.stringify(COUNT)}).all()`;
  // The second waits for the first to stop, with nothing else to keep the process up.
  const turns = `for await (const row of ${long}) break; console.log((await ${count})[0].n);`;
  assert.equal(await child(turns), '500000\n');
  assert.equal(await child(`for await (const row of ${long}) break; await db.close(); console.log("closed");`), 'closed\n');
});

test('a connection forgotten open closes its files once it is garbage', async () => {
  await (async () => connect({ t: TINY }).query(COUNT).all())();
  const shut = async () => {
    await collect();
    return (parquetFiles() ?? 0) === 0;
  };
  assert.ok(await within(10, shut));
});
