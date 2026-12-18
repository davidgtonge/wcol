/**
 * A hash reducer's Parquet export, wherever the reducer runs: in this object's Wasm
 * (`reducer.ts`) or in a container (`reducer-container.ts`), whose output is the reducer's.
 */
import { runStreamPool } from "../../../src/runtime/host/run-stream-pool.ts";
import { createPoolInputLatch } from "../../../src/runtime/host/pool-streams.ts";
import { finishParquetShard, ParquetUploadSink, type ParquetShardPart } from "../../../src/runtime/host/parquet-upload-sink.ts";
import type { WcolStreamWasm } from "../../../src/runtime/host/wasm-stream.ts";
import { r2BindingSession } from "../r2.ts";
import { eventLoopYield, outputBucketFor } from "./program.ts";
import type { GraphTaskEnv, PrepareReducerParams } from "./types.ts";

/** What an exporting reducer writes: its program's rows through `program`, to `objectKey`. */
export type ReducerExport = {
  readonly taskId: number;
  readonly objectKey: string;
  /** A range worker's own program writes Parquet; a hash shard's rows go through this one. */
  readonly program: Uint8Array;
  readonly rangeWorker: boolean;
};

/** The export a reducer was prepared with, if any. */
export function reducerExport(params: PrepareReducerParams): ReducerExport | undefined {
  const { exportProgram, exportObjectKey } = params;
  if (!exportProgram || !exportObjectKey) return undefined;
  return { taskId: params.taskId, objectKey: exportObjectKey, program: exportProgram, rangeWorker: exportProgram === params.program };
}

/** A port the reducer writes its output to. */
type WritePort = (port: number, chunk: Uint8Array) => Promise<void>;

/**
 * Run the reducer (`run`) into its export and upload the Parquet part, returning its receipt.
 * A range worker writes Parquet itself, straight to the upload; a hash shard's rows go
 * through the export program, run on `wasm`. A failure on either side ends the other, and
 * aborts the upload, before it is thrown.
 */
export async function exportReducerOutput(
  env: GraphTaskEnv,
  wasm: () => Promise<WcolStreamWasm>,
  target: ReducerExport,
  run: (write: WritePort) => Promise<unknown>,
): Promise<ParquetShardPart> {
  const sink = new ParquetUploadSink(r2BindingSession(outputBucketFor(env, ""), target.objectKey), target.objectKey);
  try {
    if (target.rangeWorker) await run(sink.writePort);
    else await throughExportProgram(await wasm(), target.program, sink.writePort, run);
    return await finishParquetShard(sink, target.objectKey, target.taskId);
  } catch (error) {
    await sink.abort(error).catch(() => undefined);
    throw error;
  }
}

/** Run the reducer with its output piped into a pool of `program` that writes to `write`. */
async function throughExportProgram(
  wasm: WcolStreamWasm,
  program: Uint8Array,
  write: WritePort,
  run: (write: WritePort) => Promise<unknown>,
): Promise<void> {
  const latch = createPoolInputLatch();
  const rows = new TransformStream<Uint8Array, Uint8Array>();
  latch.attachInput(0, rows.readable);
  const writer = rows.writable.getWriter();
  const exported = runStreamPool({
    wasm,
    plan: program,
    layout: { inputs: 1, outputs: 1 },
    inputLatch: latch,
    host: { writePort: write, yield: eventLoopYield },
  });
  // A failed export fails the reducer's next write rather than leaving it waiting.
  exported.catch((error: unknown) => writer.abort(error)).catch(() => undefined);
  try {
    await run((_port, chunk) => writer.write(chunk));
    await writer.close();
    latch.sealInput(0);
  } catch (error) {
    await writer.abort(error).catch(() => undefined);
    latch.abort(error);
    await exported.catch(() => undefined);
    throw error;
  }
  await exported;
}
