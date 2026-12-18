/**
 * A task's output into its sink, on every host: the node reducer, the container reducer's
 * object and the in-process adapter all write through here. The output goes straight in when
 * the task writes what the sink takes (a range worker's Parquet, a root's rows), or through the
 * shard export the plan puts after the task on its slot, run beside it on its Wasm and reading
 * what it writes through a bounded pipe. A failure on either side ends the other, and aborts
 * the sink, before it is thrown.
 */

import { createPoolInputLatch } from "./pool-streams.ts";
import { createBoundedBytePipe, type BoundedBytePipeOptions } from "./ports/rpc.ts";
import { runStreamPool } from "./run-stream-pool.ts";
import type { PoolWasm } from "./wasm-stream.ts";

/** Where a task's output goes, and what the sink says it wrote once finished. */
export type Sink<T> = {
  writePort(port: number, chunk: Uint8Array): Promise<void>;
  finish(): Promise<T>;
  abort(error: unknown): Promise<void>;
};

/** The shard export a task's rows go through when the task does not write its sink's format. */
export type ShardExport = {
  wasm: PoolWasm;
  program: Uint8Array;
  pipe: BoundedBytePipeOptions;
  yieldNow(): Promise<void>;
};

/** A started export: the task writes into it, then ends it, or fails it. */
export type TaskExport<T> = {
  write(port: number, chunk: Uint8Array): Promise<void>;
  /** The task finished: the export takes the rest, and the sink finishes. */
  end(): Promise<T>;
  /** Stop the export and abort the sink; resolves once both have stopped. A finished sink stays. */
  fail(error: unknown): Promise<void>;
};

export function startTaskExport<T>(sink: Sink<T>, through?: ShardExport): TaskExport<T> {
  let settled = false;
  const abortSink = async (error: unknown) => {
    if (settled) return;
    settled = true;
    await sink.abort(error).catch(() => undefined);
  };
  const finish = async () => {
    const written = await sink.finish();
    settled = true;
    return written;
  };
  if (!through) return { write: (port, chunk) => sink.writePort(port, chunk), end: finish, fail: abortSink };
  const pipe = createBoundedBytePipe(through.pipe);
  const writer = pipe.writable.getWriter();
  void writer.closed.catch(() => undefined);
  const latch = createPoolInputLatch();
  latch.attachInput(0, pipe.readable);
  const exporting = runStreamPool({
    wasm: through.wasm,
    plan: through.program,
    layout: { inputs: 1, outputs: 1 },
    inputLatch: latch,
    host: { writePort: (port, chunk) => sink.writePort(port, chunk), yield: through.yieldNow },
  });
  // A failed export reads no more: the task's next write fails with it rather than waiting.
  exporting.catch((error: unknown) => pipe.abort(error));
  return {
    write: (_port, chunk) => writer.write(chunk),
    end: async () => {
      await writer.close();
      latch.sealInput(0);
      await exporting;
      return finish();
    },
    fail: async (error) => {
      pipe.abort(error);
      latch.abort(error);
      await exporting.catch(() => undefined);
      await abortSink(error);
    },
  };
}

/** Run a task (`run`, writing through `write`) into its sink; resolves with what the sink wrote. */
export async function exportTaskOutput<T>(
  sink: Sink<T>,
  through: ShardExport | undefined,
  run: (write: (port: number, chunk: Uint8Array) => Promise<void>) => Promise<unknown>,
): Promise<T> {
  const output = startTaskExport(sink, through);
  try {
    await run(output.write);
    return await output.end();
  } catch (error) {
    await output.fail(error);
    throw error;
  }
}
