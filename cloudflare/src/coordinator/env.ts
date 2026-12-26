/** The coordinator Worker's bindings and `WCOL_*` variables. Types only. */
import type { GraphTaskEnv } from "../node/node.ts";
import type { R2OutputBucket } from "../r2.ts";

export type GraphJobEnv = GraphTaskEnv & {
  OUTPUT?: R2OutputBucket;
  /** Sync budget for `json` jobs, in ms (default 10 000). */
  WCOL_JOB_SYNC_MS?: string;
  /** Upper bound on scan nodes per job (default 32); a request's `maxNodes` is clamped to it. */
  WCOL_MAX_NODES?: string;
  /** Largest explicit `hashReducers` a job may ask for (default 128). */
  WCOL_MAX_REDUCERS?: string;
  /** Largest container instance a job may ask for (default `standard-3`). */
  WCOL_MAX_CONTAINER_INSTANCE?: string;
  /** Comma-separated hostnames URL sources may name; unset refuses URL sources. */
  WCOL_URL_SOURCE_HOSTS?: string;
  /** Iceberg catalogs by name, as JSON (`iceberg.ts`); each one's token is the secret `WCOL_ICEBERG_TOKEN_<NAME>`. */
  WCOL_ICEBERG_CATALOGS?: string;
  /** This worker's own coordinator namespace. */
  WCOL_COORDINATOR?: { idFromName(name: string): unknown; get(id: unknown, options?: { locationHint: string }): unknown };
  /** Node Worker deploy id; must match `wcol-node` for Wasm invalidation. */
  WCOL_NODE_WASM_BUILD?: string;
  /** This deploy; node calls carry it so stale node instances reset (scripts/deploy-worker.ts). */
  WCOL_DEPLOY_ID?: string;
  /**
   * Cap on concurrent RPC/stream establishment (default 6). Burst smoother, not a
   * documented Durable Object RPC hard cap.
   */
  WCOL_DISPATCH_CONCURRENCY?: string;
  /** Concurrent ingress streams at a reducer (default 8). */
  WCOL_MAX_ACTIVE_INGRESS?: string;
  /** Concurrent hash-exchange scans (default 16). Does not bypass the scan window. */
  WCOL_MAX_ACTIVE_SCANS?: string;
  WCOL_JSON_MAX_BYTES?: string;
  WCOL_DISPATCH_TRACE?: string;
  /** `1` lets a request fail a task of its own first attempt (`failFirstAttemptTaskId`). Tests only: never set in production. */
  WCOL_FAULT_INJECTION?: string;
  /** An attempt no task has beaten for this long is stalled (`renewal.ts`). Default 90s. */
  WCOL_STALL_MS?: string;
};
