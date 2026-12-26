import type { HostBytes } from "./host-bytes.ts";
import type { PoolWasm } from "./wasm-stream.ts";
import type { SpillBucket } from "./ports/r2-bucket.ts";
import type { PoolInputLatch } from "./pool-streams.ts";
import type { SourceReadAt, StreamPool } from "./stream-pool.ts";
import type { ResidentGraph } from "./resident-graph.ts";

/**
 * Where a task's spill runs live: under `keyPrefix` in `bucket`. Rust names runs per partition
 * only, so without a prefix of its own every task, job and attempt would write the same keys.
 */
export type SpillStore = { readonly bucket: SpillBucket; readonly keyPrefix: string };

/** Where a task's output goes and its spill runs live, and how it gives the event loop a turn. */
export type WcolHost = {
  writePort(port: number, bytes: Uint8Array): void | Promise<void>;
  closePort?(port: number): void | Promise<void>;
  yield(): Promise<void>;
  /** Without it the host does not spill: a task that must, fails. */
  spill?: SpillStore;
};

export type RunStreamPoolOptions = {
  wasm: PoolWasm;
  plan: Uint8Array;
  host: WcolHost;
  /** Tasks sharing this isolate's memory, this one included; see the stream pool's `graph`. */
  budgetShare?: number;
  /** The bytes of rows the isolate's tasks hold before they spill, on a host that spills. */
  rowMemoryBytes?: number;
  /** Counts the host's edge, spill-upload and spill read-ahead bytes. */
  hostBytes?: HostBytes;
  /** Cap peak resident feature allocations, including normalization overlap. */
  residentMemoryLimitBytes?: number;
  /** Ingress / egress mailbox counts for the stream pool. */
  layout: { inputs: number; outputs: number };
  /** Binds to the pool synchronously when it opens (for scan edges that may arrive before wasm load). */
  inputLatch?: PoolInputLatch;
  /** Called synchronously right after the pool is created. */
  onPoolReady?: (pool: StreamPool) => void;
  /** Takes ownership of a planned resident graph after its initial load. */
  onResidentReady?: (graph: ResidentGraph) => void;
  /** The task's source reads, if its program makes any. */
  readAt?: SourceReadAt;
  /** Stops the task: its pool fails with the signal's reason. */
  signal?: AbortSignal;
  /** Told of a failure as it happens: the call rejects only once its spill runs are cleaned up. */
  onFailure?: (error: unknown) => void;
  onProgress?: (info: {
    pollIterations: number;
    inputBytes: number;
    outputBytes: number;
    wasmMemoryBytes: number;
    /** Spill runs the host has committed so far. */
    spillRuns: number;
  }) => void;
};
