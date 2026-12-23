/**
 * A URL source's host is checked against `WCOL_URL_SOURCE_HOSTS` once, so its reads must not
 * follow a redirect to a host that was not. The reads run in workerd, where a Worker's `fetch`
 * follows redirects unless told otherwise; Node's reads go through `node:http`.
 */
import { strict as assert } from "node:assert";
import http from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { convertV4MiniflareOptions, Miniflare } from "miniflare";
import { HttpRangeSource } from "../src/runtime/host/ports/http-range.ts";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

/** A Worker that answers the size of the object at `?url=`, or why it could not read it. */
const worker = `
  import { HttpRangeSource } from "./src/runtime/host/ports/http-range.ts";
  export default {
    async fetch(request) {
      const source = new HttpRangeSource(new URL(request.url).searchParams.get("url"));
      return new Response(await source.contentLength().then(String, (error) => error.message));
    },
  };
`;

let mf: Miniflare;
const servers: http.Server[] = [];

/** A server on a port of its own, as another host would be. */
async function serve(answer: http.RequestListener): Promise<string> {
  const server = http.createServer(answer);
  servers.push(server);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

before(async () => {
  const built = await build({
    stdin: { contents: worker, resolveDir: root, loader: "ts" },
    bundle: true,
    write: false,
    format: "esm",
    platform: "neutral",
  });
  mf = new Miniflare(convertV4MiniflareOptions({
    modules: [{ type: "ESModule", path: "worker.js", contents: built.outputFiles[0]!.text }],
    compatibilityDate: "2026-01-01",
  }));
});

after(async () => {
  await mf.dispose();
  for (const server of servers) {
    server.closeAllConnections();
    server.close();
  }
});

describe("a URL source", () => {
  it("is not read from where its host redirects to", async () => {
    let reads = 0;
    const unlisted = await serve((_request, response) => {
      reads += 1;
      response.writeHead(206, { "Content-Range": "bytes 92-99/100", ETag: '"v1"' }).end("12345678");
    });
    const listed = await serve((_request, response) => response.writeHead(302, { Location: `${unlisted}/t.parquet` }).end());
    const inWorker = async (url: string) => (await mf.dispatchFetch(`http://worker/?url=${encodeURIComponent(url)}`)).text();
    const inNode = (url: string) => new HttpRangeSource(url).contentLength().then(String, (error: Error) => error.message);

    for (const size of [inWorker, inNode]) {
      reads = 0;
      assert.equal(await size(`${listed}/t.parquet`), `size of ${listed}/t.parquet: redirected (status 302), and redirects are not followed`);
      assert.equal(reads, 0);
      // The same object is readable by its own URL.
      assert.equal(await size(`${unlisted}/t.parquet`), "100");
    }
  });
});
