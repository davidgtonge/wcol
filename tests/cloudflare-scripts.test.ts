/** The scripts that act on a deployed coordinator, run against a fake one on this machine. */
import { strict as assert } from "node:assert";
import { execFile } from "node:child_process";
import http from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";
import { describe, it } from "node:test";
import { ROOT } from "../scripts/harness.ts";

type Ran = { code: number; stdout: string; stderr: string; requests: { target: string; body: unknown }[] };

/** Run `script` against a coordinator that answers every request with `answer`. */
async function runAgainst(answer: unknown, script: string, args: string[], env: Record<string, string>): Promise<Ran> {
  const requests: Ran["requests"] = [];
  const server = http.createServer(async (request, response) => {
    let text = "";
    for await (const chunk of request) text += chunk;
    requests.push({ target: `${request.method} ${request.url}`, body: text ? JSON.parse(text) : undefined });
    response.setHeader("content-type", "application/json").end(JSON.stringify(answer));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  try {
    return await new Promise((resolve) => {
      execFile(
        process.execPath,
        ["--import", "tsx", path.join(ROOT, "scripts", script), ...args],
        // Only this environment: no Cloudflare account or token reaches the script.
        { cwd: ROOT, env: { PATH: process.env.PATH ?? "", WCOL_BASE_URL: base, ...env } },
        (error, stdout, stderr) => resolve({ code: error ? Number(error.code ?? -1) : 0, stdout, stderr, requests }),
      );
    });
  } finally {
    server.close();
  }
}

describe("cf-shutdown-dos.ts", () => {
  const shutdown = (...args: string[]) =>
    runAgainst({ ok: true, targets: 1, purged: 1 }, "cf-shutdown-dos.ts", args, { WCOL_SHUTDOWN_SECRET: "test" });

  it("purges the jobs it is given", { timeout: 60_000 }, async () => {
    const ran = await shutdown("k-abc", "k-def");
    assert.equal(ran.code, 0, ran.stderr);
    assert.deepEqual(ran.requests.map((request) => (request.body as { jobIds: string[] }).jobIds), [["k-abc", "k-def"]]);
  });

  it("purges nothing when an id is mistyped or none is given", { timeout: 60_000 }, async () => {
    for (const [args, message] of [
      [["k-abc,"], /not job ids: "k-abc,"/],
      [["k-abc", "k-def'"], /not job ids: "k-def'"/],
      [["k-abc", "--all"], /not job ids: "--all"/],
      [[], /pass --all for every job/],
    ] as const) {
      const ran = await shutdown(...args);
      assert.notEqual(ran.code, 0);
      assert.match(ran.stderr, message);
      assert.deepEqual(ran.requests, []);
    }
  });
});

describe("cf-production-jobs.ts", () => {
  /** Q1 (13,701 on the 500k sample), against a coordinator that answers `answer`. */
  const queryOne = (answer: Record<string, unknown>) =>
    runAgainst({ jobId: "j", stages: [], ...answer }, "cf-production-jobs.ts", [], { STAGE: "a", ONLY: "Q1" });

  it("exits 0 only when every query ran and answered as DuckDB does", { timeout: 120_000 }, async () => {
    const right = await queryOne({ state: "completed", rows: [[13_701]] });
    assert.equal(right.code, 0, right.stdout + right.stderr);
    const different = await queryOne({ state: "completed", rows: [[13_702]] });
    assert.match(different.stdout, /DuckDB mismatch/);
    assert.equal(different.code, 1);
    const failed = await queryOne({ state: "failed", error: "no" });
    assert.match(failed.stdout, /"ok":false/);
    assert.equal(failed.code, 1);
  });
});
