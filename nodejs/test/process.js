// What this process holds, by the system's own count.

import { execFileSync } from 'node:child_process';
import { readdirSync, readlinkSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';

const run = (/** @type {string} */ command, /** @type {string[]} */ ...args) =>
  execFileSync(command, args, { encoding: 'utf8' });

export function threads() {
  switch (process.platform) {
    case 'linux':
      return readdirSync('/proc/self/task').length;
    case 'darwin':
      return run('ps', '-M', '-p', `${process.pid}`).trim().split('\n').length - 1;
    default:
      return Number(
        run('powershell', '-NoProfile', '-Command', `(Get-Process -Id ${process.pid}).Threads.Count`),
      );
  }
}

/** MiB of memory this process holds. macOS counts what it was given back in the resident size
 * until it needs it, so there this is the process's footprint. */
export function held() {
  if (process.platform !== 'darwin') return Math.round(process.memoryUsage().rss / 2 ** 20);
  const [, size, unit] = /Footprint: (\d+) (\w+)/.exec(run('footprint', `${process.pid}`)) ?? [];
  return Number(size) * { KB: 2 ** -10, MB: 1, GB: 2 ** 10 }[unit];
}

/** Parquet files this process has open, or `undefined` where the system does not say. */
export function parquetFiles() {
  switch (process.platform) {
    case 'linux': {
      const target = (/** @type {string} */ fd) => {
        try {
          return readlinkSync(`/proc/self/fd/${fd}`);
        } catch {
          return '';
        }
      };
      return readdirSync('/proc/self/fd').filter((fd) => target(fd).endsWith('.parquet')).length;
    }
    case 'darwin':
      return run('lsof', '-p', `${process.pid}`).split('\n').filter((line) => line.endsWith('.parquet'))
        .length;
    default:
      return undefined;
  }
}

setFlagsFromString('--expose-gc');
/** Collect garbage, and let what it freed clean up. */
export async function collect() {
  const gc = runInNewContext('gc');
  for (let round = 0; round < 3; round++) {
    gc();
    await sleep(10);
  }
}

/** Wait until `done` holds, for `seconds` at most: whether it does. */
export async function within(seconds, done) {
  const until = performance.now() + seconds * 1000;
  while (!(await done())) {
    if (performance.now() > until) return false;
    await sleep(20);
  }
  return true;
}
