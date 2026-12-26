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
type ShardExport = {
  wasm: PoolWasm;
  program: Uint8Array;
  pipe: BoundedBytePipeOptions;
  yieldNow(): Promise<void>;
};

/** A started export: the task writes into it, then ends it, or fails it. */
type TaskExport<T> = {
  write(port: number, chunk: Uint8Array): Promise<void>;
  /** The task finished: the export takes the rest, and the sink finishes. Fails as the export did, if it has. */
  end(): Promise<T>;
  /**
   * Stop the export and abort the sink; resolves once both have stopped. A sink that is
   * finishing is waited for, and a finished sink stays.
   */
  fail(error: unknown): Promise<void>;
};

/**
 * Where an export's sink is. A sink is told to finish or to abort, never both at once: only a
 * finish that failed is followed by an abort.
 *
 *     writing ──> ended
 *        └──────────┴──> aborted
 */
type SinkState<T> =
  | { readonly kind: "writing" }
  /** Finishing, or finished: `result` is what the sink wrote. */
  | { readonly kind: "ended"; readonly result: Promise<T> }
  /** Aborted with `error`; `stopped` settles once the sink has let go. */
  | { readonly kind: "aborted"; readonly error: unknown; readonly stopped: Promise<void> };

export function startTaskExport<T>(sink: Sink<T>, through?: ShardExport): TaskExport<T> {
  let state: SinkState<T> = { kind: "writing" };
  const abort = (error: unknown): Promise<void> => {
    const stopped = sink.abort(error).catch(() => undefined);
    state = { kind: "aborted", error, stopped };
    return stopped;
  };
  const abortSink = async (error: unknown): Promise<void> => {
    switch (state.kind) {
      case "writing":
        return abort(error);
      case "ended":
        // Its finish aborts it, if it fails.
        await state.result.catch(() => undefined);
        return;
      case "aborted":
        return state.stopped;
    }
  };
  const finish = (): Promise<T> => {
    switch (state.kind) {
      case "writing": {
        const result = (async () => sink.finish())().catch(async (error: unknown) => {
          await abort(error);
          throw error;
        });
        state = { kind: "ended", result };
        return result;
      }
      case "ended":
        return state.result;
      case "aborted":
        return Promise.reject(state.error);
    }
  };
  if (!through) return { write: (port, chunk) => sink.writePort(port, chunk), end: finish, fail: abortSink };
  const pipe = createBoundedBytePipe(through.pipe);
  const writer = pipe.writable.getWriter();
  void writer.closed.catch(() => undefined);
  const latch = createPoolInputLatch(1);
  latch.accept(0, pipe.readable);
  const exporting = runStreamPool({
    wasm: through.wasm,
    plan: through.program,
    layout: { inputs: 1, outputs: 1 },
    inputLatch: latch,
    host: { writePort: (port, chunk) => sink.writePort(port, chunk), yield: through.yieldNow },
  });
  // A failed export reads no more: the task's next write fails with it rather than waiting.
  exporting.catch((error: unknown) => pipe.abort(error));
  // A write or a close that fails met a pipe the export's failure cut: that failure is the one to tell.
  const intoExport = (sent: Promise<void>): Promise<void> =>
    sent.catch(async (met: unknown) => {
      await exporting;
      throw met;
    });
  return {
    write: (_port, chunk) => intoExport(writer.write(chunk)),
    end: async () => {
      await intoExport(writer.close());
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
