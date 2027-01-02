// When queries ran, as the add-on saw it: what shows how many did at once.

import { addon } from '../native.js';

/**
 * Note each query of test `t` from here on: its SQL, and when it started and said its last.
 * @param {import('node:test').TestContext} t
 * @returns {{ sql: string, from: number, to?: number }[]}
 */
export function noted(t) {
  const { start } = addon;
  /** @type {{ sql: string, from: number, to?: number }[]} */
  const runs = [];
  t.mock.method(addon, 'start', (connection, request, on) => {
    const run = { sql: JSON.parse(request).sql, from: performance.now() };
    runs.push(run);
    return start(connection, request, (...event) => {
      if (event[0] === 'ended' || event[0] === 'failed') run.to = performance.now();
      on(...event);
    });
  });
  return runs;
}

/** The most of `runs` that had started and not ended at one time. */
export const together = (runs) =>
  Math.max(...runs.map(({ from }) => runs.filter((run) => run.from <= from && !(run.to <= from)).length));

/** Whether each of `runs` had ended before the next one started. */
export const apart = (runs) => together(runs) === 1;
