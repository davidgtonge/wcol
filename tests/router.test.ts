import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { createRouter } from "../cloudflare/src/router.ts";
import { type ErrorClass, WcolError } from "../src/runtime/error-class.ts";

describe("exact router", () => {
  it("matches method and path, and answers a thrown handler with its class", async () => {
    const router = createRouter();
    router.get("/jobs", (_request, url) => Response.json({ jobId: url.searchParams.get("jobId") }));
    router.post("/jobs", async (request) => {
      const body = (await request.json()) as { ok?: boolean };
      if (!body.ok) throw new Error(`bad ${"x".repeat(600)}`);
      return Response.json({ ok: true });
    });

    const found = await router.fetch(new Request("http://do/jobs?jobId=j1"));
    assert.equal(found.status, 200);
    assert.deepEqual(await found.json(), { jobId: "j1" });

    const posted = await router.fetch(
      new Request("http://do/jobs", { method: "POST", body: JSON.stringify({ ok: true }) }),
    );
    assert.equal(posted.status, 200);

    const missing = await router.fetch(new Request("http://do/jobs/other"));
    assert.equal(missing.status, 404);
    assert.deepEqual(await missing.json(), { error: "not found", errorClass: "bad_input" });

    const wrongMethod = await router.fetch(new Request("http://do/jobs", { method: "PUT" }));
    assert.equal(wrongMethod.status, 404);

    const failed = await router.fetch(
      new Request("http://do/jobs", { method: "POST", body: JSON.stringify({ ok: false }) }),
    );
    // A failure WCOL did not class is the platform's, which another request may not meet.
    assert.equal(failed.status, 503);
    const answer = (await failed.json()) as { error: string; errorClass: string };
    assert.equal(answer.error.length, 500);
    assert.ok(answer.error.startsWith("bad "));
    assert.equal(answer.errorClass, "retryable");
  });

  it("answers each class of failure with that class and its status", async () => {
    const statuses: readonly [ErrorClass, number][] = [["bad_input", 400], ["refused", 422], ["retryable", 503], ["bug", 500]];
    for (const [errorClass, status] of statuses) {
      const router = createRouter();
      router.get("/jobs", () => {
        throw new WcolError(errorClass, "the cause");
      });
      const failed = await router.fetch(new Request("http://do/jobs"));
      assert.equal(failed.status, status);
      assert.deepEqual(await failed.json(), { error: "the cause", errorClass });
    }
  });
});
