import assert from "node:assert/strict";
import { test } from "node:test";
import { openTask, planTasks, scanStreams } from "./helpers/planned-tasks.ts";
import { chunksOf, readableFrom } from "./helpers/streams.ts";

test("abort is not EOF", async (t) => {
  const planned = await planTasks(t, {
    columns: "i::BIGINT AS k",
    scans: 2,
    scanRows: 2048,
    sql: "SELECT k FROM t",
  });
  const [first] = await scanStreams(planned);
  const pool = await openTask(planned.root, { inputs: 2, outputs: 1 }, planned.readAt);
  // One input whole, the other never sent: the output has rows, and no end.
  pool.attachInput(0, readableFrom(first!));
  const output = pool.outputStreams[0]!;
  const reader = output.getReader();
  assert.equal((await reader.read()).done, false);
  reader.releaseLock();
  pool.abort(new Error("boom"));
  await assert.rejects(pool.finished, /boom/);
  await assert.rejects(chunksOf(output), /boom/, "the output's reader sees the abort, not an end");
  await pool.close();
});
