import { execFile } from 'node:child_process';
import { join } from 'node:path';

export const CLI = join(import.meta.dirname, '../cli.js');

/**
 * Run the package's `wcol` command with `args`: its exit code, and what it printed.
 * @returns {Promise<{ status: number | string, stdout: string, stderr: string }>}
 */
export const wcol = (/** @type {string[]} */ ...args) =>
  new Promise((resolve) => {
    execFile(process.execPath, [CLI, ...args], { maxBuffer: 2 ** 29 }, (error, stdout, stderr) =>
      resolve({ status: error?.code ?? 0, stdout, stderr }),
    );
  });
