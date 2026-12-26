/**
 * Run opcode-11 page copy on a node isolate (the coordinator has no node Wasm): ReadAt
 * indexes map to `sourceKeys` in order. A single-file export's shards are joined here.
 */

import { createLimiter } from "../../../src/runtime/concurrency.ts";
import type { ObjectPart } from "../../../src/runtime/coordinator/run-graph.ts";
import { planConcatProgram } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import { finalizerObjectKeyJobs } from "../../../src/runtime/host/parquet-attempt-key.ts";
import { FOOTER_READS, outputBucket, writtenFooter } from "./plan.ts";
import type { GraphJobContext } from "./context.ts";
import { graphNodeStub } from "../node/session.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";

async function runConcatOnNode(
  ctx: GraphJobContext,
  jobId: string,
  attempt: number,
  task: { program: Uint8Array; sourceKeys: string[]; outputKey: string; outputBucket: string },
): Promise<number> {
  const slot = 0;
  const done = await graphNodeStub(ctx.env, jobId, attempt, slot).runConcatTask({
    jobId,
    executionAttempt: attempt,
    deployId: ctx.env.WCOL_DEPLOY_ID ?? "",
    slot,
    ...task,
  });
  return done.bytes;
}

export async function runQueryConcatFinalizer(
  ctx: GraphJobContext,
  jobId: string,
  attempt: number,
  shardParts: ObjectPart[],
  output: { bucket: string; prefix: string },
  partitionOrder: readonly number[],
): Promise<ObjectPart> {
  const ordered = partitionOrder.map((taskId) => {
    const part = shardParts.find((item) => item.taskId === taskId);
    if (!part) throw new WcolError("bug", `missing durable shard for task ${taskId}`);
    return part;
  });
  const wasm = await ctx.wasm.load();
  const bucket = outputBucket(ctx.env);
  // Only each shard's footer is read, a few shards at a time: there can be hundreds.
  const limit = createLimiter(FOOTER_READS);
  const footers = await Promise.all(
    ordered.map((part) =>
      limit(async () => {
        const { size, footer } = await writtenFooter(bucket, part.objectKey);
        return { fileSize: size, footer };
      }),
    ),
  );
  const program = planConcatProgram(wasm, footers);
  const outputKey = finalizerObjectKeyJobs(jobId, attempt);
  const bytes = await runConcatOnNode(ctx, jobId, attempt, {
    program,
    sourceKeys: ordered.map((part) => part.objectKey),
    outputKey,
    outputBucket: output.bucket,
  });
  return {
    objectKey: outputKey,
    partitionValues: [],
    bytes,
    parts: 1,
    taskId: 0xffff_fffe,
  };
}
