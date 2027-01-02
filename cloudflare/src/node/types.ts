import type { ContainerInstance } from "./containers.ts";
import type { AttemptGraph, JobAttempt, NodeWasm, ReducerRuntime } from "./session.ts";
import { WcolError, type ErrorReceipt } from "../../../src/runtime/error-class.ts";
import type { OutputLayout } from "../../../src/runtime/execution-graph.ts";
import type { HostBytes } from "../../../src/runtime/host/host-bytes.ts";
import type { PoolInputLatch } from "../../../src/runtime/host/pool-streams.ts";
import type { ResidentGraph } from "../../../src/runtime/host/resident-graph.ts";
import type { SpillIo } from "../../../src/runtime/host/spill-r2-pool-driver.ts";
import type { StreamPool } from "../../../src/runtime/host/stream-pool.ts";
import type { R2Env } from "../r2.ts";
import type { ExportObject } from "../../../src/runtime/host/hive-upload-sink.ts";

/** One object a job names: an R2 binding name and key, or an http(s) URL. */
export type GraphJobSource = { url: string } | { bucket: string; key: string };

/** A source as a task reads it: only the version `etag` names, or whatever is there when it is null. */
export type TaskSource = GraphJobSource & { etag: string | null };

export type HashScanDestination = { partition: number; slot: number; taskId?: number };

/** What a node is given to run any task's program. */
export type TaskParams = AttemptGraph & {
  /** The coordinator's deploy; a node instance from another deploy resets itself. */
  deployId: string;
  /** How often, at most, the task's progress beats on its coordinator (`coordinator/renewal.ts`). */
  heartbeatMs: number;
  taskId: number;
  slot: number;
  program: Uint8Array;
  sources: TaskSource[];
  failTaskId?: number;
  trace?: boolean;
};

/** A hash scan: its edges go to `destinations`, as input `scanIndex` of each. */
export type RunTaskParams = TaskParams & {
  /** Where the tasks its edges reach run. */
  reducerRuntime: ReducerRuntime;
  destinations: HashScanDestination[];
  scanIndex: number;
};

export type ResidentKMeansLoadParams = TaskParams & {
  sessionId: string;
  /** First global barrier the resident is expected to execute after reload. */
  startIteration: number;
};

export type ResidentKMeansRoundParams = {
  jobId: string;
  executionAttempt: number;
  sessionId: string;
  iteration: number;
  globalState: Uint8Array;
};

export type ResidentKMeansNormalizeParams = {
  jobId: string;
  executionAttempt: number;
  sessionId: string;
  normalization: Uint8Array;
};

export type ResidentKMeansReleaseParams = {
  jobId: string;
  executionAttempt: number;
  sessionId: string;
};

export type RunParquetShardParams = TaskParams & {
  objectKey: string;
  /** The bucket it writes to, as the coordinator names it (`sinkTarget`): `output`, or that of a table appended to. */
  outputBucket: string;
  /** The plan's output layout: `hive` splits the task's rows by `partitionBy` values. */
  layout: OutputLayout;
};

export type RunConcatTaskParams = {
  jobId: string;
  executionAttempt: number;
  /** The coordinator's deploy; a node instance from another deploy resets itself. */
  deployId: string;
  slot: number;
  program: Uint8Array;
  sourceKeys: string[];
  outputKey: string;
  outputBucket: string;
};

export type PrepareTaskParams = TaskParams & {
  inputs: number;
  /** Container reducers start on this instance type; node reducers ignore it. */
  containerInstance?: ContainerInstance;
  /** Where the task's output goes. */
  output: PreparedOutput;
};

/**
 * A prepared task's output: its RPC body, edges it sends as input `input` of the tasks they
 * reach, as a scan does (the body then only ends once they are taken), or Parquet objects it uploads (through the shard
 * export the plan puts after it, `exportProgram`, when set); the body then carries only the
 * receipt, `{ objects }`. A body that fails tells its reader nothing: `abortAttempt` does.
 */
export type PreparedOutput =
  | { kind: "body" }
  | { kind: "edges"; input: number; destinations: HashScanDestination[]; reducerRuntime: ReducerRuntime }
  | {
      kind: "parquet";
      objectKey: string;
      /** The bucket it writes to, as the coordinator names it (`sinkTarget`): `output`, or that of a table appended to. */
      outputBucket: string;
      layout: OutputLayout;
      exportProgram?: Uint8Array;
    };

export type AcceptEdgeParams = AttemptGraph & {
  scanTaskId: number;
  scanIndex: number;
  partition: number;
  stream: ReadableStream<Uint8Array>;
};

/** Input `scanIndex` of the graph's task has had every edge it will get. */
export type CompleteScanParams = AttemptGraph & { scanIndex: number };

export type RunTaskHandle = {
  invokedSlots: number[];
  body: ReadableStream<Uint8Array>;
};

export type PrepareTaskHandle = {
  ready: true;
  invokedSlots: number[];
  body: ReadableStream<Uint8Array>;
};

/** Where a reducer runs, for the console: its data centre and runtime. */
export type ReducerPlacementFacts =
  | { colo: string; runtime: "node" }
  | { colo: string; runtime: "container"; instance: ContainerInstance; readyMs: number };

/** What the object of a task that takes edges answers, a node (`node.ts`) or a container (`reducer-container.ts`). */
export type ReducerNode = {
  /** Answers once the object runs, whatever it does: asked before a call that cannot be sent again. */
  reach(): Promise<void>;
  prepareTask(params: PrepareTaskParams): Promise<PrepareTaskHandle>;
  acceptEdge(params: AcceptEdgeParams): Promise<{ accepted: true }>;
  completeScan(params: CompleteScanParams): Promise<void>;
  /** For the session of one graph's task, not for whatever its attempt runs on the node. */
  sealInputs(params: AttemptGraph): Promise<void>;
  /** Stop the attempt here. Answers with the first failure its tasks had here before this. */
  abortAttempt(params: JobAttempt & { error?: string }): Promise<ErrorReceipt | undefined>;
  /** Asked after `prepareTask`, off the job's critical path. */
  placement(): Promise<ReducerPlacementFacts>;
};

/** What a node object answers: it runs every kind of task. */
export type GraphTaskNode = ReducerNode & {
  runTask(params: RunTaskParams): Promise<RunTaskHandle>;
  loadResidentKMeans(params: ResidentKMeansLoadParams): Promise<{ moments: Uint8Array }>;
  normalizeResidentKMeans(params: ResidentKMeansNormalizeParams): Promise<{ ready: true }>;
  runResidentKMeansRound(params: ResidentKMeansRoundParams): Promise<Uint8Array>;
  releaseResidentKMeans(params: ResidentKMeansReleaseParams): Promise<void>;
  runParquetShardTask(params: RunParquetShardParams): Promise<{ objects: ExportObject[] }>;
  runConcatTask(params: RunConcatTaskParams): Promise<{ bytes: number }>;
};

export type GraphTaskEnv = R2Env & {
  WCOL_NODE: DurableObjectNamespace;
  /** Container-backed hash reducers (`reducer-container.ts`), for jobs that ask for them. */
  WCOL_REDUCER_CONTAINER?: DurableObjectNamespace;
  WCOL_COORDINATOR: DurableObjectNamespace;
  WCOL_DISPATCH_TRACE?: string;
  /** Maximum peak bytes for resident feature storage; default 40 MiB. */
  WCOL_RESIDENT_MEMORY_BYTES?: string;
  /** Set per deploy on both workers (scripts/deploy-worker.ts). */
  WCOL_DEPLOY_ID?: string;
  /** How long an idle reducer container of the shared objects is kept (`kept-container.ts`). Default 300; 0: not at all. */
  WCOL_CONTAINER_IDLE_SECONDS?: string;
  /** Optional first-create placement for graph slot objects (Wrangler var). */
  WCOL_DO_LOCATION_HINT?: string;
};

export type RunProgramOptions = {
  env: GraphTaskEnv;
  wasm: NodeWasm;
  params: TaskParams;
  poolLayout: { inputs: number; outputs: number };
  write: (port: number, chunk: Uint8Array) => void | Promise<void>;
  chunks: () => number;
  closePort?: (port: number) => void | Promise<void>;
  onActivity?: () => void;
  onFailure?: (error: unknown) => void;
  /** Stops the task when its execution is released from the node: its pool fails with the signal's reason. */
  signal?: AbortSignal;
  /**
   * Keep the object in memory until a diagnostic write lands. The task does not wait for it,
   * and it does not hold the node (`PrepareTaskOnNodeOptions.waitUntil` does).
   */
  background: (write: Promise<unknown>) => void;
  inputLatch?: PoolInputLatch;
  onPoolReady?: (pool: StreamPool) => void;
  onResidentReady?: (graph: ResidentGraph) => void;
  /** When the node RPC arrived (before claiming the node), for the task profile. */
  rpcAt?: number;
  /** The task's host-byte ledger; a reducer's edges count into it before the run starts. */
  hostBytes?: HostBytes;
};

export type RunTaskOnNodeOptions = {
  /** When the RPC entered the node, the node was claimed, and its lease alarm was set. */
  timing?: { enteredAt: number; claimedAt: number; armedAt: number };
  env: GraphTaskEnv;
  wasm: NodeWasm;
  params: RunTaskParams;
  durableObjectId: string;
  waitUntil: (promise: Promise<unknown>) => void;
  hooks?: NodeRunHooks;
};

export type PrepareTaskOnNodeOptions = {
  env: GraphTaskEnv;
  wasm: NodeWasm;
  params: PrepareTaskParams;
  holder: HashIngressHolder;
  durableObjectId: string;
  waitUntil: (promise: Promise<unknown>) => void;
  background: RunProgramOptions["background"];
  hooks?: NodeRunHooks;
};

export type RunResidentTaskOnNodeOptions = {
  env: GraphTaskEnv;
  wasm: NodeWasm;
  params: TaskParams;
  background: RunProgramOptions["background"];
  onActivity?: () => void;
  signal?: AbortSignal;
  rpcAt?: number;
};

export type NodeRunHooks = {
  onActivity?: () => void;
  /** Told the task's failure when it happens, before the clean-up and records that wait on R2. */
  onFailure?: (error: unknown) => void;
  /** Fires when the node releases this execution (abort, lease expiry, failure). */
  signal?: AbortSignal;
};

/** The attempt prepared on a node, and what its task's inputs take. */
export type HashSession = {
  readonly jobId: string;
  readonly executionAttempt: number;
  readonly latch: PoolInputLatch;
  /** The task's host-byte ledger: each accepted edge counts the bytes it relays. */
  readonly hostBytes: HostBytes;
};

export type HashIngressHolder = {
  session: HashSession | null;
  /**
   * One per edge still piping in or out. An accept RPC stays open until its stream
   * is consumed, so releasing the reducer must end these pipes; otherwise the scan's
   * accept (and the scan) stays open, and the instance is never evicted.
   */
  readonly edges: Set<AbortController>;
};

export function emptyHashIngress(): HashIngressHolder {
  return { session: null, edges: new Set() };
}

/** Drop streams, ports and open edge pipes so the isolate can hibernate. */
export function releaseHashIngress(holder: HashIngressHolder, error?: unknown): void {
  const reason = error ?? new WcolError("retryable", "hash ingress released");
  for (const edge of holder.edges) edge.abort(reason);
  holder.edges.clear();
  holder.session?.latch.abort(reason);
  holder.session = null;
}

export type IsolateProgress = {
  at: number;
  wallMs: number;
  pollIterations?: number;
  inputBytes: number;
  outputBytes: number;
  wasmMemoryBytes: number;
  spillRuns?: number;
  yieldCount?: number;
};

/** `t{task}-slots.json`: written by every node program when it ends. Epoch ms. */
export type TaskTimingRecord = {
  slots: number[];
  outcome: "ok" | "failed";
  startedAt: number;
  /** When every input had ended (reducers); after this the task only finishes (eg. spill merge). */
  inputsEndedAt?: number;
  endedAt: number;
  wasmLoadMs: number;
  writeWaitMs: number;
  yieldCount: number;
  spillRuns: number;
  /** The task's largest Wasm memory: linear memory never shrinks. */
  wasmMemoryBytes: number;
  /** Source range reads (a scan's R2 GETs of the input) and their bytes. */
  sourceReads?: number;
  sourceReadBytes?: number;
  /** A reducer's spill run uploads and reads (R2 PUTs and GETs). */
  spillIo?: SpillIo;
};

export type GraphDoLocationHint = "wnam" | "enam" | "sam" | "weur" | "eeur" | "apac" | "oc" | "afr" | "me";
