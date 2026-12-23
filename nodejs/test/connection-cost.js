// What a connection saves a query against `query()`, which opens its files each time:
//
//   node nodejs/test/connection-cost.js
//
// Both ways ask the same in turn, in this process, and each time here is the middle of its runs.

import { connect, query } from '../index.js';
import { CLICKBENCH } from './expected.js';
import { HITS } from './files.js';

const limits = { threads: 4, memory: 2 ** 30 };
const COUNT = 'SELECT COUNT(*) FROM hits';
const RARE = 'SELECT COUNT(*) FROM hits WHERE UserID = 1';
const { hits } = CLICKBENCH[0].tables;
const all = CLICKBENCH.map(({ sql }) => sql);

/** @type {{ name: string, tables: any, sqls: string[], runs: number }[]} */
const asked = [
  { name: 'COUNT(*)', tables: { hits }, sqls: [COUNT], runs: 301 },
  { name: 'COUNT(*) of 100 files', tables: { hits: Array(100).fill(HITS) }, sqls: [COUNT], runs: 101 },
  { name: 'COUNT(*) WHERE', tables: { hits }, sqls: [RARE], runs: 101 },
  { name: "ClickBench's 43", tables: { hits }, sqls: all, runs: 7 },
];

const middle = (/** @type {number[]} */ values) => values.sort((a, b) => a - b)[values.length >> 1];
/** The middle time of `runs` runs of each of `ways`, in turn. */
async function timed(runs, ways) {
  const times = ways.map(() => []);
  for (let run = 0; run < runs; run++) {
    for (const [at, way] of ways.entries()) {
      const from = performance.now();
      await way();
      times[at].push(performance.now() - from);
    }
  }
  return times.map(middle);
}

const table = {};
for (const { name, tables, sqls, runs } of asked) {
  const db = connect(tables, limits);
  let [each, kept] = [0, 0];
  for (const sql of sqls) {
    const ways = [() => query(tables, sql, limits).all(), () => db.query(sql).all()];
    // The first of each reads files the system has not cached.
    await timed(1, ways);
    const [one, two] = await timed(runs, ways);
    each += one;
    kept += two;
  }
  await db.close();
  const ms = (/** @type {number} */ time) => Number(time.toFixed(3));
  table[name] = { 'query() ms': ms(each), 'connection ms': ms(kept), 'saved ms a query': ms((each - kept) / sqls.length) };
}
console.table(table);
