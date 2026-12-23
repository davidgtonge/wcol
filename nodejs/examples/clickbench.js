// Sends ClickBench's 43 queries to `server.js` all at once, and prints how long each one waited
// for its turn and how long it then ran:
//
//   node nodejs/examples/clickbench.js [http://127.0.0.1:3000/query]

import { readFileSync } from 'node:fs';

const LIST = new URL('../../clickbench/wcol/queries.sql', import.meta.url);
export const QUERIES = readFileSync(LIST, 'utf8').trim().split('\n');

/**
 * The server's answers, in the order they came. It runs one query at a time, so each ran from the
 * answer before it to its own.
 */
export async function askAll(/** @type {string} */ url) {
  const from = performance.now();
  const ask = async (/** @type {string} */ sql, /** @type {number} */ query) => {
    const response = await fetch(url, { method: 'POST', body: sql });
    const rows = /** @type {any} */ (await response.json());
    if (!response.ok) throw new Error(`Q${query}: ${rows.error}`);
    return { query, rows, ended: performance.now() - from };
  };
  const answers = await Promise.all(QUERIES.map(ask));
  answers.sort((a, b) => a.ended - b.ended);
  return answers.map(({ query, rows, ended }, at) => {
    const waited = at === 0 ? 0 : answers[at - 1].ended;
    return { query, rows, waited, ran: ended - waited };
  });
}

if (process.argv[1] === import.meta.filename) {
  const answers = await askAll(process.argv[2] ?? 'http://127.0.0.1:3000/query');
  const ms = (/** @type {number} */ time) => `${time.toFixed(0).padStart(6)} ms`;
  for (const { query, rows, waited, ran } of answers) {
    const name = `Q${query}`.padEnd(4);
    console.log(`${name} waited ${ms(waited)}, ran ${ms(ran)}, ${rows.length} rows`);
  }
  const total = answers.reduce((sum, { ran }) => sum + ran, 0);
  console.log(`${answers.length} queries in ${ms(total).trim()}`);
}
