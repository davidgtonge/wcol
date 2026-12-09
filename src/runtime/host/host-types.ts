import type { HostBytes } from "./host-bytes.ts";
import type { PoolWasm } from "./wasm-stream.ts";
import type { R2OutputBucket } from "./ports/r2-bucket.ts";
import type { PoolInputLatch } from "./pool-streams.ts";
import type { SourceReadAt, StreamPool } from "./stream-pool.ts";
import type { ResidentGraph } from "./resident-graph.ts";

export type WcolHost = {
  readAt?: SourceReadAt;
  writePort(port: number, bytes: Uint8Array): void | Promise<void>;
  /** Not called by the runtime; kept until the node host stops passing it. */
  openPort?(port: number): void | Promise<void>;
  closePort?(port: number): void | Promise<void>;
  yield(): Promise<void>;
  spillR2Bucket?: R2OutputBucket;
  /**
   * Prefix for spill run object keys. Rust names runs per partition only, so
   * without a per-task prefix every job and attempt writes the same keys.
   */
  spillKeyPrefix?: string;
};

export type RunWcolEngineOptions = {
  wasm: PoolWasm;
  plan: Uint8Array;
  host: WcolHost;
  scratchBytes?: number;
  /** Tasks sharing this isolate's memory, this one included; see the stream pool's `graph`. */
  budgetShare?: number;
  /** Counts the host's edge, spill-upload and spill read-ahead bytes. */
  hostBytes?: HostBytes;
  /** Cap peak resident feature allocations, including normalization overlap. */
  residentMemoryLimitBytes?: number;
  /** Ingress / egress mailbox counts for the stream pool. */
  layout: { inputs: number; outputs: number };
  inputSizeKiB?: number;
  outputSizeKiB?: number;
  /** Binds to the pool synchronously when it opens (for scan edges that may arrive before wasm load). */
  inputLatch?: PoolInputLatch;
  /** Called synchronously right after the pool is created. */
  onPoolReady?: (pool: StreamPool) => void;
  /** Takes ownership of a planned resident graph after its initial load. */
  onResidentReady?: (graph: ResidentGraph) => void;
  readAt?: SourceReadAt;
  yieldToEventLoop?: () => Promise<void>;
  onProgress?: (info: {
    pollIterations: number;
    inputBytes: number;
    outputBytes: number;
    wasmMemoryBytes: number;
    /** Spill runs the host has committed so far. */
    spillRuns: number;
  }) => void;
};
