import { strict as assert } from "node:assert";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, it } from "node:test";
import { build } from "esbuild";
import { convertV4MiniflareOptions, Miniflare } from "miniflare";
import { LOCAL_COMPATIBILITY } from "../scripts/build-workers.ts";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

/**
 * The Workers RPC behaviour behind the silent scan hang: on deployed Workers, an RPC that is
 * given a streaming ReadableStream and throws without reading it never settled for the
 * caller, so `acceptScanEdge` returns a typed refusal instead. Miniflare settles the thrown
 * case too, so only the refusal the code relies on is pinned here. And an error thrown over RPC
 * keeps its class, which decides whether the job is retried.
 */
describe("Durable Object RPC", () => {
  it("settles a returned refusal and a read stream, and keeps a thrown error's class", { timeout: 60_000 }, async () => {
    const outfile = path.join(root, "cloudflare", "dist", "rpc-stream-reject-worker.js");
    await build({
      entryPoints: [path.join(root, "tests", "rpc-stream-reject-worker.ts")],
      outfile,
      bundle: true,
      format: "esm",
      platform: "neutral",
      external: ["cloudflare:workers"],
    });
    const mf = new Miniflare(convertV4MiniflareOptions({
      modulesRoot: path.join(root, "cloudflare", "dist"),
      modules: [{ type: "ESModule", path: outfile }],
      ...LOCAL_COMPATIBILITY,
      durableObjects: {
        CALLEE: { className: "Callee", useSQLite: true },
        CALLER: { className: "Caller", useSQLite: true },
      },
    }));
    try {
      const outcome = async (mode: string) => (await (await mf.dispatchFetch(`http://rpc.test/${mode}`)).json()) as {
        settled: boolean;
        value?: unknown;
        error?: string;
      };
      const read = await outcome("read");
      assert.deepEqual(read, { settled: true, value: { accepted: true, bytes: 64 * 64 * 1024 } });
      const returned = await outcome("return");
      assert.deepEqual(returned, { settled: true, value: { accepted: false, error: "not the active node session" } });
      const thrown = await outcome("throw");
      assert.deepEqual(thrown, { settled: true, value: { error: "wcs: unsupported encoding", errorClass: "refused" } });
    } finally {
      await mf.dispose();
    }
  });
});
