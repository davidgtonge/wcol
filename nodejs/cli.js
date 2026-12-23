#!/usr/bin/env node
import { basename, extname } from 'node:path';
import { parseArgs } from 'node:util';

const USAGE = `usage: wcol <file.parquet> <sql> [options]

  wcol hits.parquet 'SELECT COUNT(*) FROM hits'

The table is named after the file. The answer prints as JSON.

  --table NAME           name the table NAME
  --threads N            threads to use (default: one for each core)
  --memory BYTES         memory to use (default: three quarters of what there is, or more)
  --row-cap N            print at most N rows (default: 100000; 0 prints all)
  --types COLUMN=TYPE,…  read an integer column as DATE or TIMESTAMP_S`;

/** What was typed is not a query. */
class Usage extends Error {}

/** `flag`'s value as a whole number, or `undefined` if it was not given. */
function whole(/** @type {string} */ flag, /** @type {string | undefined} */ value) {
  if (value !== undefined && !/^\d+$/.test(value)) throw new Usage(`--${flag} needs a number`);
  return value === undefined ? undefined : Number(value);
}

function asked() {
  const text = /** @type {const} */ ({ type: 'string' });
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      table: text,
      threads: text,
      memory: text,
      'row-cap': text,
      types: text,
      help: { type: 'boolean', short: 'h' },
    },
  });
  const [file, sql, ...rest] = positionals;
  if (values.help) return undefined;
  if (sql === undefined || rest.length > 0) throw new Usage(USAGE);
  const types = (values.types?.split(',') ?? []).map((item) => item.split('='));
  return {
    table: values.table ?? basename(file, extname(file)),
    files: [file],
    types: Object.fromEntries(types),
    sql,
    threads: whole('threads', values.threads),
    memory: whole('memory', values.memory),
    rowCap: whole('row-cap', values['row-cap']) ?? 100_000,
  };
}

/** Whether `error` is about what was typed. */
const mistyped = (/** @type {any} */ error) =>
  error instanceof Usage || error.code?.startsWith('ERR_PARSE_ARGS');

try {
  const request = asked();
  if (request) {
    // Loaded here, so that a machine it does not run on gets a message.
    const { events } = await import('./events.js');
    for await (const [, json] of events(request, undefined)) process.stdout.write(`${json}\n`);
  } else {
    console.log(USAGE);
  }
} catch (error) {
  console.error(/** @type {Error} */ (error).message);
  process.exitCode = mistyped(error) ? 2 : 1;
}
