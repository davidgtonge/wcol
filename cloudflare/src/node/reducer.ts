/**
 * Tasks that take edges (hash reducers, joins, range workers, a gather's root): hold the ingress
 * session, accept scan edges, and run the program into the task's output.
 */
import { createReducerIngressSession } from "../../../src/runtime/host/scan-edge-session.ts";
import { createHostBytes } from "../../../src/runtime/host/host-bytes.ts";
import { createScanEdges } from "../../../src/runtime/host/scan-edges.ts";
import { portCount } from "../../../src/runtime/coordinator/run-graph.ts";
import { drainReadable } from "../../../src/runtime/host/ports/rpc.ts";
import { createPoolInputLatch } from "../../../src/runtime/host/pool-streams.ts";
import { EDGE_READ_AHEAD, portBytes } from "../../../src/runtime/host/port-budget.ts";
import {
  releaseHashIngress,
  type AcceptScanEdgeParams,
  type HashAttemptParams,
  type HashIngressHolder,
  type PreparedOutput,
  type PrepareReducerParams,
  type PrepareReducerHandle,
  type PrepareReducerOnNodeOptions,
  type GraphTaskEnv,
  type RunProgramOptions,
  type RunTaskParams,
} from "./types.ts";
import { traceObjectKey } from "./records.ts";
import { runProgram, streamed } from "./program.ts";
import { exportReducerOutput } from "./reducer-export.ts";
import { acceptHashPartition, destinationForPort } from "./scan.ts";

function requireHashSession(holder: HashIngressHolder, params: HashAttemptParams) {
  const session = holder.session;
  if (!session) throw new Error("reducer ingress session is missing");
  session.assertAttempt(params.jobId, params.executionAttempt);
  return session;
}

/** Where a task's output ports go, and how many chunks they have taken. */
type OutputPorts = Pick<RunProgramOptions, "write" | "closePort" | "chunks">;

/** Run a task whose output ports are edges, until the tasks they reach have taken all of them. */
async function runIntoEdges(
  env: GraphTaskEnv,
  params: PrepareReducerParams,
  holder: HashIngressHolder,
  output: Extract<PreparedOutput, { kind: "edges" }>,
  run: (ports: OutputPorts, outputs: number) => Promise<unknown>,
): Promise<void> {
  // Releasing the task cuts these edges with those it takes, so no accept is left open.
  const abort = new AbortController();
  holder.edges ??= new Set();
  const held = holder.edges.add(abort);
  const edges = createScanEdges(`task-${params.taskId}`, abort, (partition, stream) =>
    acceptHashPartition(env, {
      jobId: params.jobId,
      executionAttempt: params.executionAttempt,
      step: params.step,
      scanTaskId: params.taskId,
      scanIndex: output.input,
      dest: destinationForPort(output.destinations, partition),
      partition,
      stream,
      reducerRuntime: output.reducerRuntime,
    }),
  );
  try {
    let sent = 0;
    const write = async (partition: number, chunk: Uint8Array): Promise<void> => {
      await edges.write(partition, chunk);
      sent += 1;
    };
    await run({ write, closePort: edges.close, chunks: () => sent }, portCount(output.destinations));
    await edges.settled();
  } catch (error) {
    abort.abort(error);
    throw error;
  } finally {
    held.delete(abort);
  }
}

export async function prepareReducerOnNode(options: PrepareReducerOnNodeOptions): Promise<PrepareReducerHandle> {
  const { env, params, holder, durableObjectId, waitUntil, background, hooks } = options;
  if (holder.session) holder.session.assertAttempt(params.jobId, params.executionAttempt);
  else {
    holder.session = createReducerIngressSession({
      jobId: params.jobId,
      executionAttempt: params.executionAttempt,
      expectedScans: params.expectedScans,
    });
  }
  const session = holder.session;
  const runParams: RunTaskParams = {
    jobId: params.jobId,
    executionAttempt: params.executionAttempt,
    step: params.step,
    deployId: params.deployId,
    heartbeatMs: params.heartbeatMs,
    taskId: params.taskId,
    slot: params.slot,
    program: params.program,
    sources: params.sources,
    failTaskId: params.failTaskId,
    trace: params.trace,
    etags: params.etags,
  };
  const inputLatch = createPoolInputLatch();
  holder.stream = inputLatch;
  const hostBytes = createHostBytes();
  holder.hostBytes = hostBytes;
  session.readyToAccept();
  const meta = { env, wasm: options.wasm, jobId: params.jobId, attempt: params.executionAttempt, taskId: params.taskId, slot: params.slot };
  const owns = hooks?.ownsSession ?? (() => true);
  const releaseOwned = () => {
    if (owns()) releaseHashIngress(holder);
  };
  if (params.program.byteLength === 0) {
    return {
      ready: true,
      invokedSlots: [params.slot],
      body: streamed(waitUntil, meta, async () => undefined, releaseOwned, owns),
    };
  }
  const body = streamed(
    waitUntil,
    meta,
    async (write, chunks) => {
      if (params.trace) {
        if (!env.OUTPUT) throw new Error("R2 output binding is missing for a dispatch trace");
        await env.OUTPUT.put(
          traceObjectKey(params.jobId, params.taskId),
          JSON.stringify({ durableObjectId, slot: params.slot, taskId: params.taskId, hashReducer: true }),
        );
      }
      const runTask = (ports: OutputPorts, outputs: number) =>
        runProgram({
          wasm: options.wasm,
          env,
          params: runParams,
          ...ports,
          onActivity: hooks?.onActivity,
          onFailure: hooks?.onFailure,
          background,
          inputLatch,
          hostBytes,
          poolLayout: { inputs: session.expectedScans, outputs },
        });
      const runReducer = (writePort: RunProgramOptions["write"]) => runTask({ write: writePort, chunks }, 1);
      try {
        const output = params.output ?? { kind: "body" };
        if (output.kind === "body") {
          await runReducer(async (_port, chunk) => write(chunk));
          return;
        }
        if (output.kind === "edges") {
          await runIntoEdges(env, params, holder, output, runTask);
          return;
        }
        const objects = await exportReducerOutput(env, () => options.wasm.load(), params.taskId, output, runReducer);
        await write(new TextEncoder().encode(JSON.stringify({ objects })));
      } catch (error) {
        hooks?.onFailure?.(error);
        throw error;
      }
    },
    releaseOwned,
    owns,
  );
  return { ready: true, invokedSlots: [params.slot], body };
}

/**
 * Hold the accept RPC open until the reducer has consumed this edge. If it
 * returns at once, the reducer DO has no request in flight while it ingests;
 * the runtime then routes later accepts to a fresh instance, which has no
 * session and rejects them, while the original keeps running.
 */
export async function acceptScanEdgeOnNode(
  holder: HashIngressHolder,
  params: AcceptScanEdgeParams,
): Promise<{ accepted: true }> {
  const session = requireHashSession(holder, params);
  const hostBytes = holder.hostBytes;
  const relay = new TransformStream<Uint8Array, Uint8Array>(
    {
      // Counted out by the stream pool once copied into Wasm.
      transform(chunk, controller) {
        hostBytes?.add("edges", chunk.byteLength);
        controller.enqueue(chunk);
      },
    },
    undefined,
    new ByteLengthQueuingStrategy({ highWaterMark: portBytes(EDGE_READ_AHEAD, session.expectedScans) }),
  );
  // Released with the reducer: a stalled or orphaned edge must not hold this RPC open.
  const edge = new AbortController();
  holder.edges ??= new Set();
  holder.edges.add(edge);
  try {
    // The caller cancels nothing on failure: `refuseScanEdge` reads the stream to its end.
    const consumed = params.stream.pipeTo(relay.writable, { signal: edge.signal, preventCancel: true });
    try {
      session.acceptScanEdge(params.scanIndex, relay.readable);
      holder.stream?.attachInput(params.scanIndex, relay.readable);
    } catch (error) {
      edge.abort(error);
      await consumed.catch(() => undefined);
      throw error;
    }
    await consumed;
    return { accepted: true };
  } finally {
    holder.edges.delete(edge);
  }
}

/**
 * Release a scan edge this reducer will not consume. Cancelling the transferred stream does
 * not end the accept call: it stayed open, with no CPU, until the isolate was reset, and
 * enough of them ran later jobs on that object out of memory. Read to the end instead; the
 * refused scan fails on the accept's error and aborts its pipes, which ends the stream.
 */
export function refuseScanEdge(stream: ReadableStream<Uint8Array>): void {
  if (stream.locked) return;
  void drainReadable(stream).catch(() => undefined);
}


export function waitConsumeReadyOnNode(holder: HashIngressHolder, params: HashAttemptParams): Promise<void> {
  if (params.scanIndex == null) throw new Error("waitConsumeReady needs scanIndex");
  return requireHashSession(holder, params).waitConsumeReady(params.scanIndex);
}

export function completeScanOnNode(holder: HashIngressHolder, params: HashAttemptParams): void {
  if (params.scanIndex == null) throw new Error("completeScan needs scanIndex");
  const session = requireHashSession(holder, params);
  session.completeScan(params.scanIndex);
  holder.stream?.sealInput(params.scanIndex);
}

export function sealReducerOnNode(holder: HashIngressHolder, params: HashAttemptParams): void {
  const session = requireHashSession(holder, params);
  session.seal();
  for (let index = 0; index < session.expectedScans; index++) holder.stream?.sealInput(index);
}

export function abortHashAttemptOnNode(holder: HashIngressHolder, params: HashAttemptParams & { error?: string }): void {
  const session = holder.session;
  if (session && (session.jobId !== params.jobId || session.executionAttempt !== params.executionAttempt)) return;
  releaseHashIngress(holder, new Error(params.error ?? "hash attempt aborted"));
}
