import type { GraphPlan } from "./job-replay.ts";

const OP_COORDINATOR = 13;
const OP_FINALIZE = 15;
/** Rust `OP_FINALISE_V2`: the v2 host's finaliser, a range's rows included. */
const OP_FINALISE_V2 = 20;
/** Rust `OP_SHARD_EXPORT`: one reducer's final groups written as Parquet frame by frame. */
const OP_SHARD_EXPORT = 17;
/** Byte of a v2 finaliser program after its header and producer count: its input's kind. */
const FINALISE_INPUT_AT = 10;
/** Rust `FinaliseInput::Stream`: one reducer's final groups, streamed. Only a shard export reads it. */
const FINALISE_INPUT_STREAM = 1;

/** Whether `program` writes one reducer's final groups as they come: a shard export. */
function isShardExport(program: Uint8Array): boolean {
  switch (program[5]) {
    case OP_SHARD_EXPORT:
      return true;
    case OP_FINALISE_V2:
      return program[FINALISE_INPUT_AT] === FINALISE_INPUT_STREAM;
    default:
      return false;
  }
}

export function localExportProgram(plan: GraphPlan, reducerTaskId: number): Uint8Array | undefined {
  const edge = plan.edges.find((item) => item.from === reducerTaskId && item.partition === undefined);
  if (!edge) return undefined;
  const task = plan.tasks.find((item) => item.id === edge.to);
  if (!task || !isShardExport(task.program)) return undefined;
  return task.program;
}

/**
 * Range-sort workers: coordinator or finaliser tasks that take hash partitions and send nothing
 * on, one Parquet writer per partition. Each takes one input port per scan, so its producer
 * count is the scan count, not 1. The planner picks shard writers by the same shape
 * (`parquet_export_shard_task_ids`).
 */
export function partitionParquetWriterTasks(plan: GraphPlan): number[] {
  const partitionTargets = new Set(
    plan.edges.filter((edge) => edge.partition !== undefined).map((edge) => edge.to),
  );
  const sendsOn = new Set(plan.edges.map((edge) => edge.from));
  const writers = plan.tasks
    .filter((task) => {
      if (!partitionTargets.has(task.id) || sendsOn.has(task.id)) return false;
      const opcode = task.program[5];
      return opcode === OP_COORDINATOR || opcode === OP_FINALIZE || opcode === OP_FINALISE_V2;
    })
    .map((task) => task.id)
    .sort((left, right) => left - right);
  return writers.length > 1 ? writers : [];
}

export function hashShardedParquetExport(plan: GraphPlan, reducerTaskIds: number[]): boolean {
  if (plan.rootOutput !== "parquet" || reducerTaskIds.length === 0) return false;
  return reducerTaskIds.every((id) => localExportProgram(plan, id) != null);
}

export function rangeSortParquetExport(plan: GraphPlan): boolean {
  return plan.rootOutput === "parquet" && partitionParquetWriterTasks(plan).length > 1;
}
