// What it costs to bring an answer into JavaScript, each way, on a million rows:
//
//   node nodejs/test/cost.js <the `wcol` command> [rounds]
//
// Each way runs in a process of its own, a round of each after the other. `cpu` is what that
// process used on all of its threads, the query's included; the command's own is not in it.

import { execFileSync, spawn } from 'node:child_process';
import { HITS } from './files.js';

const QUERIES = {
  numbers: 'SELECT WatchID, UserID, EventTime, RegionID, CounterID, ResolutionWidth FROM hits',
  text: 'SELECT WatchID, EventTime, RegionID, URL, Title FROM hits',
};
const files = [HITS, HITS];
const threads = 4;

const read = {
  async rows(query, _, sql) {
    let sum = 0;
    for await (const row of query({ hits: files }, sql, { threads })) sum += row.RegionID;
    return sum;
  },
  async columns(query, _, sql) {
    let sum = 0;
    for await (const { rows, columns } of query({ hits: files }, sql, { threads }).columns()) {
      const { values } = columns.find(({ name }) => name === 'RegionID');
      for (let row = 0; row < rows; row++) sum += values[row];
    }
    return sum;
  },
  async json(_, events, sql) {
    const request = { table: 'hits', files, types: {}, sql, threads, rowCap: 0 };
    for await (const [, text] of events(request, undefined)) return added(text);
  },
  async command(_, __, sql, wcol) {
    // The command reads one file: its answer twice is as many rows.
    let sum = 0;
    for (const file of files) {
      const args = [file, sql, '--table', 'hits', '--threads', `${threads}`, '--row-cap', '0'];
      const child = spawn(wcol, args, { stdio: ['ignore', 'pipe', 'ignore'] });
      sum += added(Buffer.concat(await child.stdout.toArray()).toString());
    }
    return sum;
  },
};

/** Every RegionID of a JSON answer, added. */
function added(/** @type {string} */ text) {
  const { columns, rows } = JSON.parse(text);
  const at = columns.indexOf('RegionID');
  return rows.reduce((sum, row) => sum + row[at], 0);
}

const [command, ...rest] = process.argv.slice(2);
if (command === '--one') {
  const [way, name, wcol] = rest;
  const [{ query }, { events }] = [await import('../index.js'), await import('../events.js')];
  const [from, used] = [performance.now(), process.cpuUsage()];
  const sum = await read[way](query, events, QUERIES[name], wcol);
  const wall = performance.now() - from;
  const { user, system } = process.cpuUsage(used);
  const peak = process.resourceUsage().maxRSS / 1024;
  console.log(JSON.stringify({ sum, wall, cpu: (user + system) / 1000, peak }));
} else {
  const rounds = Number(rest[0] ?? 5);
  const middle = (values) => Math.round(values.sort((a, b) => a - b)[values.length >> 1]);
  for (const name of Object.keys(QUERIES)) {
    const runs = Object.fromEntries(Object.keys(read).map((way) => [way, []]));
    for (let round = 0; round < rounds; round++) {
      for (const way of Object.keys(read)) {
        const args = [import.meta.filename, '--one', way, name, command];
        runs[way].push(JSON.parse(execFileSync(process.execPath, args, { encoding: 'utf8' })));
      }
    }
    const sums = new Set(Object.values(runs).flatMap((run) => run.map(({ sum }) => sum)));
    if (sums.size !== 1) throw new Error(`answers differ: ${[...sums]}`);
    console.log(`${name}, 1,000,000 rows, the middle of ${rounds} runs:`);
    const measured = Object.entries(runs).map(([way, run]) => {
      const of = (what) => middle(run.map((one) => one[what]));
      return [way, { 'wall ms': of('wall'), 'cpu ms': of('cpu'), 'peak MiB': of('peak') }];
    });
    console.table(Object.fromEntries(measured));
  }
}
