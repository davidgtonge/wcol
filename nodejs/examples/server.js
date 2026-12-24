// ClickBench's table behind HTTP, on one connection: queries asked at once run one at a time, each
// with the whole machine. It has no login. It is an example, for your own machine.
//
//   node nodejs/examples/server.js data/hits_subset_500k.parquet [port]
//   curl http://127.0.0.1:3000/query -d 'SELECT COUNT(*) AS n FROM hits'

import { createServer } from 'node:http';
import { text } from 'node:stream/consumers';
import { connect } from '@wcol/node';

/**
 * The file has these as integers.
 * @type {{ [column: string]: 'DATE' | 'TIMESTAMP_S' }}
 */
export const TYPES = {
  EventDate: 'DATE',
  EventTime: 'TIMESTAMP_S',
  ClientEventTime: 'TIMESTAMP_S',
  LocalEventTime: 'TIMESTAMP_S',
};

/** An integer past 2^53 is text, as in the `wcol` command: as a number it would lose digits. */
const integer = (/** @type {bigint} */ value) =>
  Number.isSafeInteger(Number(value)) ? Number(value) : String(value);
const json = (/** @type {unknown} */ body) =>
  JSON.stringify(body, (_, value) => (typeof value === 'bigint' ? integer(value) : value));

/** A server whose `POST /query` answers the SQL in its body with an array of rows. */
export const serve = (/** @type {import('@wcol/node').Connection} */ db) =>
  createServer(async (request, response) => {
    const reply = (/** @type {number} */ status, /** @type {unknown} */ body) =>
      response.writeHead(status, { 'content-type': 'application/json' }).end(`${json(body)}\n`);
    if (request.method !== 'POST' || request.url !== '/query') {
      return reply(404, { error: 'POST your SQL to /query' });
    }
    // Stops the query, or takes it out of the queue, if its client goes away.
    const gone = new AbortController();
    response.on('close', () => gone.abort());
    try {
      const sql = await text(request);
      // All at once, so that a client that reads slowly does not hold up the next query.
      reply(200, await db.query(sql, { signal: gone.signal }).all());
    } catch (error) {
      const { code, message } = /** @type {import('@wcol/node').WcolError} */ (error);
      const theirs = code === 'WCOL_REFUSED' || code === 'WCOL_BAD_INPUT';
      reply(theirs ? 400 : 500, { code, error: message });
    }
  });

if (process.argv[1] === import.meta.filename) {
  const [file, port = '3000'] = process.argv.slice(2);
  if (!file) {
    console.error('usage: node nodejs/examples/server.js <hits.parquet> [port]');
    process.exit(1);
  }
  const db = connect({ hits: { files: file, types: TYPES } });
  const server = serve(db).listen(Number(port), '127.0.0.1', () => {
    const { port } = /** @type {import('node:net').AddressInfo} */ (server.address());
    console.log(`http://127.0.0.1:${port}/query`);
  });
  process.once('SIGINT', () => {
    server.close();
    void db.close();
  });
}
