/**
 * The coordinator's numeric `WCOL_*` settings, read once as it builds a job's context, with
 * one rule: unset or blank takes the default, and anything else must be a whole number of at
 * least the setting's least value, or the request fails naming the variable. Pure: no I/O.
 */
import { DEFAULT_LIMITS } from "../../../src/runtime/coordinator/run-graph.ts";
import type { GraphJobEnv } from "./env.ts";
import { JSON_MAX_BYTES, STALL_MS } from "./record.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";

export type JobSettings = {
  /** RPCs and streams an attempt opens at once (`WCOL_DISPATCH_CONCURRENCY`). */
  readonly dispatchConcurrency: number;
  /** Scan streams a reducer reads at once when a job does not say (`WCOL_MAX_ACTIVE_INGRESS`). */
  readonly maxActiveIngress: number;
  /** Scans an attempt runs at once (`WCOL_MAX_ACTIVE_SCANS`). */
  readonly maxActiveScans: number;
  /** How long a JSON request waits for its answer, in ms (`WCOL_JOB_SYNC_MS`); 0: never. */
  readonly jobSyncMs: number;
  /** An attempt no task has beaten for this long is stalled, in ms (`WCOL_STALL_MS`). */
  readonly stallMs: number;
  /** The largest JSON answer, in bytes (`WCOL_JSON_MAX_BYTES`). */
  readonly jsonMaxBytes: number;
};

type NumericSetting =
  | "WCOL_DISPATCH_CONCURRENCY"
  | "WCOL_MAX_ACTIVE_INGRESS"
  | "WCOL_MAX_ACTIVE_SCANS"
  | "WCOL_JOB_SYNC_MS"
  | "WCOL_STALL_MS"
  | "WCOL_JSON_MAX_BYTES";

/** `env`'s setting `name`, by the rule above. */
export function wholeSetting<Name extends string>(
  env: { readonly [name in Name]?: string },
  name: Name,
  fallback: number,
  least: number,
): number {
  const raw = env[name]?.trim();
  if (!raw) return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < least) {
    throw new WcolError("bug", `${name} must be a whole number of at least ${least}, not ${JSON.stringify(env[name])}`);
  }
  return value;
}

export function jobSettings(env: Pick<GraphJobEnv, NumericSetting>): JobSettings {
  const read = (name: NumericSetting, fallback: number, least: number) => wholeSetting(env, name, fallback, least);
  return {
    dispatchConcurrency: read("WCOL_DISPATCH_CONCURRENCY", DEFAULT_LIMITS.openingConcurrency, 1),
    maxActiveIngress: read("WCOL_MAX_ACTIVE_INGRESS", DEFAULT_LIMITS.maxActiveIngress, 1),
    maxActiveScans: read("WCOL_MAX_ACTIVE_SCANS", DEFAULT_LIMITS.maxActiveScans, 1),
    jobSyncMs: read("WCOL_JOB_SYNC_MS", 10_000, 0),
    stallMs: read("WCOL_STALL_MS", STALL_MS, 1_000),
    jsonMaxBytes: read("WCOL_JSON_MAX_BYTES", JSON_MAX_BYTES, 1),
  };
}
