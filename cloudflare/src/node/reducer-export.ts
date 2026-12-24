/**
 * A reducer's Parquet output, wherever the reducer runs: in this object's Wasm (`reducer.ts`)
 * or in a container (`reducer-container.ts`), whose output this object uploads (the container
 * has no R2 binding). Its objects go to R2 as the plan lays them out, through the shard export
 * after the reducer when the plan has one (`exportTaskOutput`, as every host exports).
 */
import type { ExportObject } from "../../../src/runtime/host/hive-upload-sink.ts";
import { exportSink } from "../../../src/runtime/host/hive-upload-sink.ts";
import { exportTaskOutput } from "../../../src/runtime/host/task-export.ts";
import type { WcolStreamWasm } from "../../../src/runtime/host/wasm-stream.ts";
import { r2BindingSession } from "../r2.ts";
import { eventLoopYield, outputBucketFor } from "./program.ts";
import type { GraphTaskEnv, PreparedOutput } from "./types.ts";

/** What a reducer may have written that its shard export has yet to read. */
const SHARD_EXPORT_PIPE_BYTES = 1024 * 1024;

/** Run the reducer (`run`) into its Parquet output; resolves with the objects it uploaded. */
export async function exportReducerOutput(
  env: GraphTaskEnv,
  wasm: () => Promise<WcolStreamWasm>,
  taskId: number,
  output: Extract<PreparedOutput, { kind: "parquet" }>,
  run: (write: (port: number, chunk: Uint8Array) => Promise<void>) => Promise<unknown>,
): Promise<ExportObject[]> {
  const bucket = outputBucketFor(env, output.outputBucket);
  const sink = exportSink(output.layout, (key) => r2BindingSession(bucket, key), output.objectKey);
  const through = output.exportProgram && {
    wasm: await wasm(),
    program: output.exportProgram,
    pipe: { maxBufferedBytes: SHARD_EXPORT_PIPE_BYTES, owner: `task-${taskId}-export` },
    yieldNow: eventLoopYield,
  };
  // The Hive sink's methods are on its prototype: called through it, not taken off it.
  return exportTaskOutput(
    { writePort: (port, chunk) => sink.writePort(port, chunk), finish: () => sink.finish(), abort: (error) => sink.abort(error) },
    through,
    run,
  );
}
