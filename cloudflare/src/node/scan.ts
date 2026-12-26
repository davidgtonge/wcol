/** Hash scans: read sources, partition rows, and push each partition to its reducer. */
import { claimingReadAt } from "../../../src/runtime/host/claim-read.ts";
import { coloOnce, isolateId } from "../colo.ts";
import { sha256Hex } from "../digest.ts";
import { runScanStreamPool } from "../../../src/runtime/host/run-scan-stream-pool.ts";
import { createIsolatePeak, joinIsolate } from "./isolate-load.ts";
import { createScanEdges } from "../../../src/runtime/host/scan-edges.ts";
import { type PoolStats } from "../../../src/runtime/host/stream-pool.ts";
import { reducerStub, type ReducerRuntime } from "./session.ts";
import { type GraphTaskEnv, type RunTaskHandle, type RunTaskOnNodeOptions } from "./types.ts";
import type { EdgeAdmit, ScanReceipt } from "./receipts.ts";
import { traceObjectKey } from "./records.ts";
import { eventLoopYield, nextUnitFromCoordinator, sourceReader, streamed } from "./program.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";

/** Partition id is the port. An array index is never a fallback. */
export function destinationForPort<T extends { partition: number }>(destinations: readonly T[], port: number): T {
  const dest = destinations.find((item) => item.partition === port);
  if (!dest) throw new WcolError("bug", `hash scan missing destination ${port}`);
  return dest;
}

/** Send one partition's stream, a scan's or a join's, to the task that takes it. */
export async function acceptHashPartition(
  env: GraphTaskEnv,
  params: {
    jobId: string;
    executionAttempt: number;
    step: number | undefined;
    scanTaskId: number;
    scanIndex: number;
    dest: { slot: number };
    partition: number;
    stream: ReadableStream<Uint8Array>;
    reducerRuntime: ReducerRuntime;
  },
): Promise<void> {
  const stub = reducerStub(env, params.jobId, params.executionAttempt, params.dest.slot, params.reducerRuntime);
  await stub.acceptScanEdge({
    jobId: params.jobId,
    executionAttempt: params.executionAttempt,
    step: params.step,
    scanTaskId: params.scanTaskId,
    scanIndex: params.scanIndex,
    partition: params.partition,
    stream: params.stream,
  });
}

/** One hash scan: Rust opens a pipe only for partitions that receive rows. */
export async function runTaskOnNode(options: RunTaskOnNodeOptions): Promise<RunTaskHandle> {
  const { env, params, durableObjectId, waitUntil, hooks, timing } = options;
  const destinations = [...params.hashDestinations].sort((a, b) => a.partition - b.partition);
  if (destinations.length === 0) {
    throw new WcolError("bug", "node runTask requires hash destinations");
  }
  // Asked now so the answer is in hand when the scan reports; one fetch per isolate.
  const colo = coloOnce();
  const admits: EdgeAdmit[] = [];
  let bytes = 0;
  const scanAbort = new AbortController();
  hooks?.signal?.addEventListener("abort", () => scanAbort.abort(hooks.signal?.reason), { once: true });
  const sendPartition = (port: number, stream: ReadableStream<Uint8Array>): Promise<void> => {
    const dest = destinationForPort(destinations, port);
    const sentAt = Date.now();
    const admitted = () => {
      admits.push({ partition: port, waitMs: Date.now() - sentAt, sentAt });
    };
    return acceptHashPartition(env, {
      jobId: params.jobId,
      executionAttempt: params.executionAttempt,
      step: params.step,
      scanTaskId: params.taskId,
      scanIndex: params.hashScanIndex,
      dest,
      partition: port,
      stream,
      reducerRuntime: params.reducerRuntime,
    }).then(admitted, (error: unknown) => {
      admitted();
      throw error;
    });
  };
  const runScan = async (write: (chunk: Uint8Array) => Promise<void>): Promise<void> => {
    const rpcAt = Date.now();
    if (params.trace) {
      if (!env.OUTPUT) throw new WcolError("bug", "R2 output binding is missing for a dispatch trace");
      const programSha256 = await sha256Hex(params.program);
      await env.OUTPUT.put(
        traceObjectKey(params.jobId, params.taskId),
        JSON.stringify({ durableObjectId, slot: params.slot, taskId: params.taskId, hashScan: true, programSha256 }),
      );
    }
    const wasm = await options.wasm.load();
    const wasmAt = Date.now();
    const partitionCount = Math.max(...destinations.map((d) => d.partition)) + 1;
    // A reducer holds each accept open until its stream ends, so a pipe left open would keep
    // that call, and the reducer's isolate, alive after the attempt is gone.
    const edges = createScanEdges(`scan-${params.taskId}`, scanAbort, sendPartition);
    const leaveIsolate = joinIsolate("scan", params.taskId, () => ({
      wasmBytes: wasm.memory.buffer.byteLength,
      hostBytes: edges.pool.used,
    }));
    const isolatePeak = createIsolatePeak();
    const readers = params.sources.map((source) => sourceReader(env, source));
    const claims = { asked: 0, granted: 0 };
    let pool: PoolStats | undefined;
    let poolDoneAt = 0;
    try {
      pool = await runScanStreamPool({
        signal: scanAbort.signal,
        wasm,
        program: params.program,
        partitionCount,
        readAt: claimingReadAt(
          async (source, offset, length) => {
            const reader = readers[source];
            if (!reader) throw new WcolError("bug", `ReadAt source ${source} out of range`);
            return reader.read(Number(offset), length);
          },
          async () => {
            claims.asked += 1;
            const unit = await nextUnitFromCoordinator(env, params.jobId, params.executionAttempt, params.taskId);
            if (unit !== null) claims.granted += 1;
            return unit;
          },
        ),
        yieldToEventLoop: () => {
          isolatePeak.observe();
          hooks?.onActivity?.();
          return eventLoopYield();
        },
        onPartitionStream: edges.open,
      }).catch((error: unknown) => {
        scanAbort.abort(error);
        throw error;
      });
      poolDoneAt = Date.now();
      bytes = pool.profile.outputBytes;
      await edges.settled();
    } finally {
      leaveIsolate();
    }
    // PROFILE: one line per scan. Wasm finished producing at `poolDoneAt`; reducers had
    // consumed every partition at `endAt`. Logs only: no billed writes.
    const fields = {
      event: "scan_profile",
      jobId: params.jobId,
      attempt: params.executionAttempt,
      scanIndex: params.hashScanIndex,
      ...timing,
      rpcAt,
      wasmAt,
      poolDoneAt,
      endAt: Date.now(),
      partitions: edges.opened().length,
      claims,
      profile: pool.profile,
      steps: pool.steps,
      maxStepMs: pool.maxStepMs,
      maxSyncMs: pool.maxSyncMs,
      // Linear memory never shrinks, so this is the scan's peak.
      wasmMemoryBytes: wasm.memory.buffer.byteLength,
      // Edge bytes buffered in this scan's pipes: its host bytes outside Wasm.
      pipePeakBytes: edges.pool.peakUsed,
      isolatePeak: isolatePeak.peak(),
    };
    // Off the critical path: the colo lookup is one fetch per isolate.
    void coloOnce().then((colo) => console.log(JSON.stringify({ ...fields, colo, isolate: isolateId() })));
    await write(
      new TextEncoder().encode(
        JSON.stringify({
          openedPartitions: edges.opened(),
          bytes,
          // Bytes each opened partition sent to its reducer, by partition.
          partitionBytes: edges.partitionBytes(),
          colo: await colo,
          invokedSlots: [params.slot],
          admits,
          sourceReads: pool.profile.reads,
          sourceReadBytes: pool.profile.readBytes,
        } satisfies ScanReceipt),
      ),
    );
  };
  const body = streamed(
    {
      env,
      wasm: options.wasm,
      jobId: params.jobId,
      attempt: params.executionAttempt,
      taskId: params.taskId,
      slot: params.slot,
      waitUntil,
      ownsSession: hooks?.ownsSession ?? (() => true),
      // The coordinator waits on a scan's receipt, so its failure is one too.
      onFailure: "receipt",
    },
    runScan,
  );
  return { invokedSlots: [params.slot], body };
}
