/** The pool's flow control, by the tasks a query plans: many ports, and slots the host leaves full. */
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { concatBytes } from "../src/runtime/host/bytes.ts";
import { pumpReadableToWriter } from "../src/runtime/host/pool-streams.ts";
import { openTask, planTasks, scanStreams } from "./helpers/planned-tasks.ts";
import { chunksOf, readableFrom } from "./helpers/streams.ts";

describe("stream pool flow control", { concurrency: 1 }, () => {
  test("100 input streams all reach the output", async (t) => {
    const scans = 100;
    const scanRows = 2048;
    const planned = await planTasks(t, {
      columns: `i::BIGINT AS k, (i % ${scanRows} = 0)::INTEGER AS kept`,
      scans,
      scanRows,
      sql: "SELECT k FROM t WHERE kept = 1",
    });
    const streams = await scanStreams(planned);
    const pool = await openTask(planned.root, { inputs: scans, outputs: 1 }, planned.readAt);
    const output = chunksOf(pool.outputStreams[0]!);
    await Promise.all(
      streams.map((chunks, port) => pumpReadableToWriter(readableFrom(chunks), pool.inputStreams[port]!.getWriter())),
    );
    const keys = planned.rowsOf(concatBytes(await output)).map(([k]) => Number(k));
    assert.deepEqual(
      keys.sort((a, b) => a - b),
      Array.from({ length: scans }, (_, scan) => scan * scanRows),
    );
    await pool.finished;
    await pool.close();
  });

  test("an output left unread holds back no other port's stream", async (t) => {
    const outputs = 64;
    // Each port's groups fit in its slot, so the scan never waits for the unread one.
    const planned = await planTasks(t, {
      columns: "i::BIGINT AS k",
      scans: 2,
      scanRows: 8192,
      sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k",
      hashReducers: outputs,
    });
    const pool = await openTask(planned.scans[0]!, { inputs: 0, outputs }, planned.readAt);
    const [unread, ...others] = pool.outputStreams;
    const read = await Promise.all(others.map((stream) => chunksOf(stream)));
    assert.ok(read.every((chunks) => chunks.length > 0), "every other port has its groups, and its end");
    assert.ok((await chunksOf(unread!)).length > 0, "the port left unread still has its groups");
    await pool.finished;
    await pool.close();
  });

  test("write() waits while the output is full", async (t) => {
    const scanRows = 200 * 1024;
    const planned = await planTasks(t, {
      columns: "i::BIGINT AS k",
      scans: 2,
      scanRows,
      sql: "SELECT k FROM t",
    });
    const [first, second] = (await scanStreams(planned)).map(concatBytes);
    const pool = await openTask(planned.root, { inputs: 2, outputs: 1 }, planned.readAt);
    pool.attachInput(1, readableFrom([second!]));

    // More than the pool's slots hold, in pieces that cut its frames.
    const piece = 16 * 1024;
    const pieces = Math.ceil(first!.byteLength / piece);
    let written = 0;
    const writing = (async () => {
      const writer = pool.inputStreams[0]!.getWriter();
      for (let at = 0; at < first!.byteLength; at += piece) {
        await writer.write(first!.subarray(at, at + piece));
        written += 1;
      }
      await writer.close();
    })();
    const settled = async (): Promise<number> => {
      for (let seen = -1; seen !== written; await sleep(50)) seen = written;
      return written;
    };
    const held = await settled();
    assert.ok(held < pieces, `all ${pieces} pieces were written with the output unread`);

    const keys = planned.rowsOf(concatBytes(await chunksOf(pool.outputStreams[0]!))).map(([k]) => Number(k));
    await writing;
    assert.equal(written, pieces);
    assert.equal(keys.length, 2 * scanRows);
    assert.equal(new Set(keys).size, 2 * scanRows);
    await pool.finished;
    await pool.close();
  });
});
