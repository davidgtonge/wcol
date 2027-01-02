/**
 * What a job's code is handed on its coordinator: the object's storage, bounded, its alarm, its
 * bindings, and what it keeps in memory between requests.
 */
import type { ObjectWasm } from "../wasm.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";
import type { StageTimeline } from "../../../src/runtime/coordinator/stage-timeline.ts";
import type { WorkQueues } from "../../../src/runtime/coordinator/unit-claims.ts";
import type { GraphJobEnv } from "./env.ts";
import type { LiveGraph, TaskFacts } from "./live.ts";
import type { JobRequest } from "./job-request.ts";
import type { JobSettings } from "./settings.ts";

/** Durable Object values stay small. Payloads move on the WCS stream, not in storage. */
export const MAX_DO_VALUE_BYTES = 64 * 1024;

/** A stored value's size: its JSON, with byte arrays (stored as bytes) at their length. */
export function encodedValueBytes(value: unknown): number {
  let binary = 0;
  const text = JSON.stringify(value, (_key, field: unknown) => {
    if (!ArrayBuffer.isView(field)) return field;
    binary += field.byteLength;
    return null;
  });
  return new TextEncoder().encode(text ?? "").byteLength + binary;
}

export function assertDoValue(key: string, value: unknown): void {
  const bytes = encodedValueBytes(value);
  if (bytes > MAX_DO_VALUE_BYTES) {
    throw new WcolError("bug", `durable object value ${key} is ${bytes} bytes; limit is ${MAX_DO_VALUE_BYTES}`);
  }
}

type PutStorage = {
  put(key: string, value: unknown): Promise<unknown>;
};

/** Rejects `put` of a JSON value larger than 64 KiB. Other methods pass through. */
export function boundStorage<T extends PutStorage>(storage: T): T {
  return new Proxy(storage, {
    get(target, prop, receiver): unknown {
      if (prop === "put") {
        return (key: string, value: unknown) => {
          assertDoValue(key, value);
          return target.put(key, value);
        };
      }
      const value = Reflect.get(target, prop, receiver);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}

/**
 * When each running attempt of this job last heard from one of its tasks, by `attemptKey`
 * (`renewal.ts`). In memory, as the scan work queues are: an attempt ends if this object restarts.
 */
export type Liveness = Map<string, number>;

export type JobStore = {
  get(key: string): Promise<unknown>;
  put(key: string, value: unknown): Promise<void>;
  setAlarm(time: number): Promise<void>;
};

export type GraphJobContext = {
  env: GraphJobEnv;
  store: JobStore;
  transaction<T>(run: (txn: JobStore) => Promise<T>): Promise<T>;
  setAlarm(time: number): Promise<void>;
  getAlarm(): Promise<number | null>;
  deleteAlarm(): Promise<void>;
  waitUntil(promise: Promise<unknown>): void;
  /** Scan work queues for this job's attempts (in memory on the coordinator). */
  work: WorkQueues;
  /** The last job's latest attempt, for the console's live view (in memory on the coordinator). */
  live: Map<string, LiveAttempt>;
  /** The requests being admitted, each of which may become this coordinator's job (in memory on the coordinator). */
  admitting: Set<JobRequest>;
  /** JSON answers being stored after their request was answered, by key (in memory on the coordinator). */
  storing: Map<string, Promise<unknown>>;
  /** When each running attempt last heard from a task (in memory on the coordinator). */
  liveness: Liveness;
  /** This object's coordinator Wasm: planning and the attempt's coordinator tasks. Dropped after each attempt. */
  wasm: Pick<ObjectWasm, "load" | "reset">;
  /** The numeric `WCOL_*` settings, parsed from `env` once. */
  settings: JobSettings;
};

/** What the console's live view reads of a running or finished attempt. */
export type LiveAttempt = {
  attempt: number;
  startedAt: number;
  graph: LiveGraph;
  timeline: StageTimeline;
  /** What each task has reported: scans when they end, reducers once prepared. */
  facts: Map<number, TaskFacts>;
  coordinatorColo: string | null;
  /** Size of the job's source objects, for the console's funnel. */
  sourceBytes: number;
};
