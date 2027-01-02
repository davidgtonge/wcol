// A stand-in for S3 and for a web server, on this machine, for keys that are made up: no test asks
// AWS.

import { once } from 'node:events';
import { closeSync, openSync, readSync, statSync } from 'node:fs';
import { createServer } from 'node:http';
import { devNull } from 'node:os';

const KEY = 'MADE-UP-ID';
export const SECRET = 'made-up/secret';

/** So many bytes of `file` from `start`, and no more: most requests are for little of a large one. */
function part(file, start, length) {
  const bytes = Buffer.alloc(length);
  const open = openSync(file);
  readSync(open, bytes, 0, length, start);
  closeSync(open);
  return bytes;
}

/**
 * A server of `files`, paths by their names after `s3://`, until test `t` ends. This process knows
 * of it as S3 until then, and of nothing of AWS. At `url`, each name is a file of the web too.
 */
export async function bucket(t, files) {
  const kept = { ...process.env };
  const served = {
    files,
    url: '',
    /** The names asked for, one a request. */
    asked: [],
    /** From this request on, a file is another version. */
    changesAt: Infinity,
    /** From this request on, it takes requests and says nothing. */
    silentAt: Infinity,
  };
  const server = createServer((request, response) => {
    const url = new URL(request.url, 'http://stand-in');
    const name = decodeURIComponent(url.pathname).slice(1);
    const at = served.asked.push(name) - 1;
    if (at >= served.silentAt) return;
    const reply = (status, headers, body) =>
      response.writeHead(status, { ...headers, 'content-length': body.length }).end(body);
    const refuse = (status, code) => reply(status, {}, `<Error><Code>${code}</Code></Error>`);
    const signed = request.headers.authorization?.includes(`Credential=${KEY}/`);
    if (!signed && !url.searchParams.has('signature')) return refuse(403, 'AccessDenied');
    if (!Object.hasOwn(served.files, name)) return refuse(404, 'NoSuchKey');
    const etag = `"${at >= served.changesAt}"`;
    if ((request.headers['if-match'] ?? etag) !== etag) return refuse(412, 'PreconditionFailed');
    const { size } = statSync(served.files[name]);
    const [, first, last] = /^bytes=(\d*)-(\d*)$/.exec(request.headers.range);
    const start = first === '' ? Math.max(0, size - Number(last)) : Number(first);
    const end = first === '' ? size : Math.min(size, Number(last) + 1);
    const body = part(served.files[name], start, end - start);
    const range = `bytes ${start}-${end - 1}/${size}`;
    reply(206, { 'content-range': range, etag }, body);
  });
  await once(server.listen(0, '127.0.0.1'), 'listening');
  served.url = `http://127.0.0.1:${server.address().port}`;
  for (const name of Object.keys(process.env)) if (name.startsWith('AWS_')) delete process.env[name];
  Object.assign(process.env, {
    AWS_ACCESS_KEY_ID: KEY,
    AWS_SECRET_ACCESS_KEY: SECRET,
    AWS_REGION: 'auto',
    AWS_ENDPOINT_URL_S3: served.url,
    AWS_CONFIG_FILE: devNull,
    AWS_SHARED_CREDENTIALS_FILE: devNull,
    AWS_EC2_METADATA_DISABLED: 'true',
  });
  t.after(() => {
    for (const name of Object.keys(process.env)) if (name.startsWith('AWS_')) delete process.env[name];
    Object.assign(process.env, kept);
    server.close();
    server.closeAllConnections();
  });
  return served;
}
