import type { StreamRunStats } from "./wasm-stream.ts";
import { createStreamPool, type StreamPool } from "./stream-pool.ts";
import { readResidentMemory } from "./resident-graph.ts";
import type { RunStreamPoolOptions, WcolHost } from "./host-types.ts";
import {
  createPoolSpillDriver,
  deleteSpillRuns,
  emptySpillIo,
  type PoolSpillDriver,
} from "./spill-r2-pool-driver.ts";
import { present, WcolError } from "../error-class.ts";
import { untilAborted } from "../concurrency.ts";

export type { RunStreamPoolOptions, WcolHost } from "./host-types.ts";

/**
 * The rows the tasks sharing an isolate hold before they spill, in a join or a window whose rows
 * part by a key: a quarter of its 128 MB, whose rest holds their tables, ports and pipes, and the
 * module itself. A sort does not spill, so it holds all its rows, whatever this says.
 */
const ROW_MEMORY_BYTES = 32 * 1024 * 1024;

function wirePoolOutputs(pool: StreamPool, host: WcolHost, outputs: number): Promise<void>[] {
  return Array.from({ length: outputs }, async (_, port) => {
    const reader = present(pool.outputStreams[port], `output port ${port}`).getReader();
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        if (value.byteLength > 0) {
          await host.writePort(port, value);
          pool.wake();
        }
      }
      await host.closePort?.(port);
    } catch (error) {
      pool.abort(error);
      throw error;
    } finally {
      reader.releaseLock();
    }
  });
}

/** Run one task program that does not scan on the stream pool. */
export async function runStreamPool(options: RunStreamPoolOptions): Promise<StreamRunStats> {
  const { host, wasm } = options;
  const { spill } = host;
  const spillIo = spill ? emptySpillIo() : undefined;
  let spillDriver: PoolSpillDriver | undefined;
  let pollIterations = 0;

  const pool = createStreamPool({
    inputs: options.layout.inputs,
    outputs: options.layout.outputs,
    wasm,
    residentMemoryLimitBytes: options.residentMemoryLimitBytes,
    graph: { program: options.plan, budgetShare: options.budgetShare },
    hostBytes: options.hostBytes,
    readAt: options.readAt,
    rowMemoryBytes: spill ? options.rowMemoryBytes ?? ROW_MEMORY_BYTES / (options.budgetShare ?? 1) : undefined,
    yieldToEventLoop: () => host.yield(),
    onSpillExec: spill
      ? async (handle) => {
          spillDriver ??= createPoolSpillDriver(wasm, handle, spill, spillIo, options.hostBytes);
          await spillDriver.advance();
          pollIterations += 1;
          const { profile } = pool.stats();
          options.onProgress?.({
            pollIterations,
            inputBytes: profile.inputBytes,
            outputBytes: profile.outputBytes,
            wasmMemoryBytes: wasm.memory.buffer.byteLength,
            spillRuns: spillIo?.commits ?? 0,
          });
        }
      : undefined,
  });

  const { signal } = options;
  const onAbort = () => pool.abort(signal?.reason);
  if (signal?.aborted) onAbort();
  signal?.addEventListener("abort", onAbort, { once: true });
  let retained = false;
  try {
    options.inputLatch?.bind(pool);
    options.onPoolReady?.(pool);
    const owner = options.onResidentReady;
    if (pool.resident && !owner) throw new WcolError("bug", "resident plan requires a graph owner");
    // A pool that has finished may still be writing its output: a stopped task does not wait for that.
    await untilAborted(Promise.all([pool.resident ? pool.ready : pool.finished, ...wirePoolOutputs(pool, host, options.layout.outputs)]), signal);
    if (pool.resident && owner) {
      owner({
        metadata: pool.response(),
        memory: () => readResidentMemory((kind, bytes) => pool.request(kind, bytes), wasm),
        request: (kind, bytes) => pool.request(kind, bytes),
        release: () => pool.close(),
      });
      retained = true;
    }
    const { profile } = pool.stats();
    return {
      inputsEndedAt: pool.inputsEndedAt(),
      outputBytes: profile.outputBytes,
      // The host counts the runs it commits.
      spillRuns: spillIo?.commits ?? 0,
      spillDiag: spillIo && { pollIterations, io: spillIo },
    };
  } catch (error) {
    options.onFailure?.(error);
    throw error;
  } finally {
    signal?.removeEventListener("abort", onAbort);
    if (!retained) await pool.close();
    // Only a task that spilled has runs to delete: the others skip the R2 LIST.
    if (spillDriver && spill) {
      // Uploads run in the background: let them land before listing what to delete.
      await spillDriver.settle();
      // Scratch cleanup must not replace the task's own outcome.
      await deleteSpillRuns(spill.bucket, spill.keyPrefix).catch((error: unknown) => {
        console.warn(JSON.stringify({ event: "spill_cleanup_failed", prefix: spill.keyPrefix, error: String(error) }));
      });
    }
  }
}
