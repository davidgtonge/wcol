/** Node tasks that take no edges: resident, Parquet shard and concat. */
import { type ResidentGraph } from "../../../src/runtime/host/resident-graph.ts";
import { r2BindingSession } from "../r2.ts";
import { exportSink, type ExportObject } from "../../../src/runtime/host/hive-upload-sink.ts";
import { runConcatProgram } from "../../../src/runtime/host/run-parquet-concat.ts";
import { type NodeWasm } from "./session.ts";
import {
  type GraphTaskEnv,
  type RunProgramOptions,
  type RunResidentTaskOnNodeOptions,
  type RunParquetShardParams,
  type RunConcatTaskParams,
} from "./types.ts";
import { outputBucketFor, runProgram } from "./program.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";

export type { NodeRunHooks } from "./types.ts";

/** Load a resident plan through the same engine and retain its stream-pool handle. */
export async function runResidentTaskOnNode(options: RunResidentTaskOnNodeOptions): Promise<ResidentGraph> {
  let resident: ResidentGraph | undefined;
  try {
    await runProgram({
      ...options,
      write: () => { throw new WcolError("bug", "resident plan emitted a byte stream"); },
      chunks: () => 0,
      poolLayout: { inputs: 0, outputs: 1 },
      onResidentReady: (graph) => { resident = graph; },
    });
    if (!resident) throw new WcolError("bug", "task plan is not resident");
    return resident;
  } catch (error) {
    await resident?.release();
    throw error;
  }
}

/** Write one edgeless export task's Parquet: one object, or Hive files for a `partitionBy` plan. */
export async function runParquetShardTaskOnNode(options: {
  env: GraphTaskEnv;
  wasm: NodeWasm;
  params: RunParquetShardParams;
  background: RunProgramOptions["background"];
  onActivity?: () => void;
  signal?: AbortSignal;
}): Promise<{ objects: ExportObject[] }> {
  const { env, params, background, onActivity, signal } = options;
  const bucket = outputBucketFor(env, params.outputBucket);
  const sink = exportSink(params.layout, (key) => r2BindingSession(bucket, key), params.objectKey);
  let written = 0;
  try {
    await runProgram({
      wasm: options.wasm,
      env,
      params,
      write: (port, chunk) => {
        written += 1;
        return sink.writePort(port, chunk);
      },
      chunks: () => written,
      background,
      onActivity,
      signal,
      poolLayout: { inputs: 0, outputs: 1 },
    });
    return { objects: await sink.finish() };
  } catch (error) {
    await sink.abort(error);
    throw error;
  }
}

export async function runConcatTaskOnNode(options: {
  env: GraphTaskEnv;
  wasm: NodeWasm;
  params: RunConcatTaskParams;
  signal?: AbortSignal;
}): Promise<{ bytes: number }> {
  const bucket = outputBucketFor(options.env, options.params.outputBucket);
  const wasm = await options.wasm.load();
  const bytes = await runConcatProgram({
    wasm,
    program: options.params.program,
    bucket,
    sourceKeys: options.params.sourceKeys,
    outputKey: options.params.outputKey,
    writeSession: r2BindingSession(bucket, options.params.outputKey),
    signal: options.signal,
  });
  return { bytes };
}
