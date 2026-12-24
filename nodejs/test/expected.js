// The answers that the package's are compared with: the JSON the `wcol` command prints.

import { QUERIES } from '../examples/clickbench.js';
import { TYPES } from '../examples/server.js';
import { wcol } from './command.js';
import { HITS } from './files.js';

export const LIMITS = { threads: 2, memory: 2 ** 30 };
export const CLICKBENCH = QUERIES.map((sql, n) => {
  return { id: `Q${n}`, sql, tables: { hits: { files: [HITS], types: TYPES } } };
});

/** The JSON's parsed answer, all of its rows, or an error that says what the command said. */
export async function json({ sql, tables }) {
  const args = ['--row-cap', '0', '--threads', `${LIMITS.threads}`, '--memory', `${LIMITS.memory}`];
  for (const [name, { files }] of Object.entries(tables)) args.push('--source', `${name}=${files}`);
  const typed = Object.entries(tables.hits?.types ?? {}).map(([column, type]) => `${column}=${type}`);
  if (typed.length > 0) args.push('--types', typed.join());
  const { status, stdout, stderr } = await wcol(...args, sql);
  if (status !== 0) throw new Error(stderr.trimEnd());
  return JSON.parse(stdout);
}

const lines = (rows) => rows.map((row) => JSON.stringify(row)).sort();
const near = (x, y) =>
  x === y || (typeof x === 'number' && Math.abs(x - y) <= 1e-9 * Math.max(Math.abs(x), Math.abs(y)));

/** Whether `ours` are the rows `theirs`, in some order: threads add doubles in any. */
export function same(ours, theirs) {
  const [a, b] = [lines(ours), lines(theirs)];
  if (a.length !== b.length) return false;
  if (a.every((line, at) => line === b[at])) return true;
  const values = (line) => JSON.parse(line);
  return a.every((line, at) => values(line).every((x, i) => near(x, values(b[at])[i])));
}

/** Whether which rows `sql` gives, of those that tie, is its run's to choose. */
export const mayTie = (sql) => /LIMIT|ROW_NUMBER|LAG|LEAD|FIRST_VALUE|LAST_VALUE/i.test(sql);
