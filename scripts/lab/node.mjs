// LAB, never merged. node.mjs DIR THREADS BYTES: one connection of @wcol/node, kept open. Each line
// of its input is a query and a count of runs, as JSON; it runs the query once untimed, then so many
// times, and answers with the fastest in ms and the rows.
import { createInterface } from 'node:readline';
import { connect } from '../../nodejs/index.js';

const [dir, threads, memory] = process.argv.slice(2);
const names = 'lineitem orders customer part partsupp supplier nation region'.split(' ');
const db = connect(Object.fromEntries(names.map((n) => [n, `${dir}/${n}.parquet`])), { threads: +threads, memory: +memory });
for await (const line of createInterface({ input: process.stdin })) {
  const { sql, runs } = JSON.parse(line);
  let [best, rows] = [Infinity, []];
  try {
    for (let at = 0; at <= runs; at++) {
      const from = performance.now();
      rows = await db.query(sql).all();
      if (at) best = Math.min(best, performance.now() - from);
    }
    console.log(JSON.stringify({ ms: best, rows: rows.map((r) => Object.values(r)) }, (_, v) => (typeof v === 'bigint' ? `${v}` : v)));
  } catch (why) {
    console.log(JSON.stringify({ failed: `${why.code}: ${why.message}` }));
  }
}
await db.close();
