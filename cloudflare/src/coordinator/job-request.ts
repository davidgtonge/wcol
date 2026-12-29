/**
 * A `POST /jobs` body, parsed once at the coordinator. The planner reads the body text
 * itself (`jobSources`, `planJob`); this is what the host reads of it: the job's id, its
 * fan-out and where its reducers run, each checked against this deployment's limits.
 * Pure: no I/O.
 */
import { CONTAINER_INSTANCES, type ContainerInstance } from "../node/containers.ts";
import type { JobSource } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import { containerPlanKnobs, parseReducerRequest, type ReducerRequest } from "./reducer-choice.ts";
import type { GraphJobEnv } from "./env.ts";
import { parseJsonObject } from "../http.ts";
import { wholeSetting } from "./settings.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";

export type JobRequest = {
  /** The body as the planner reads it. */
  readonly body: string;
  readonly fields: Readonly<Record<string, unknown>>;
  readonly jobId: string;
  /**
   * Fault injection for retry tests (`"failFirstAttemptTaskId": "n<id>"`): that task's first attempt
   * fails mid-stream. Only a deployment that sets `WCOL_FAULT_INJECTION` takes it.
   */
  readonly failTaskId?: number;
  /** Scans to plan, at most `WCOL_MAX_NODES`. */
  readonly maxNodes: number;
  readonly minBytesPerNode?: number;
  readonly hashReducers?: number;
  /** The reducers this deployment would run where the request gives no count. Not the caller's to say. */
  readonly preferredReducers?: number;
  /** The most reducers to plan in all: `WCOL_MAX_REDUCERS`. */
  readonly maxReducers: number;
  readonly targetGroupBytes?: number;
  /** Concurrent streams a reducer may hold; omitted uses `WCOL_MAX_ACTIVE_INGRESS`. */
  readonly maxActiveIngress?: number;
  readonly reducers: ReducerRequest;
};

/** What one job may ask of this deployment. */
export type JobLimits = {
  readonly maxNodes: number;
  readonly maxReducers: number;
  readonly maxContainerInstance: ContainerInstance;
  /** Hostnames URL sources may name. Empty: URL sources are refused. */
  readonly urlSourceHosts: ReadonlySet<string>;
  /** Whether a request may ask for a task to fail (`WCOL_FAULT_INJECTION=1`): tests only. */
  readonly faultInjection: boolean;
};

export type ParsedJobRequest = { kind: "ok"; request: JobRequest } | { kind: "invalid"; error: string };

/** This deployment's limits. A setting it cannot read fails the request, naming it, rather than lift a limit. */
export function jobLimits(
  env: Pick<GraphJobEnv, "WCOL_MAX_NODES" | "WCOL_MAX_REDUCERS" | "WCOL_MAX_CONTAINER_INSTANCE" | "WCOL_URL_SOURCE_HOSTS" | "WCOL_FAULT_INJECTION">,
): JobLimits {
  // `standard-4` (4 vCPU, 12 GiB) only where a deployment says so.
  const largest = env.WCOL_MAX_CONTAINER_INSTANCE?.trim() || "standard-3";
  const maxContainerInstance = CONTAINER_INSTANCES.find((name) => name === largest);
  if (!maxContainerInstance) {
    throw new WcolError("bug", `WCOL_MAX_CONTAINER_INSTANCE must be one of ${CONTAINER_INSTANCES.join(", ")}, not ${JSON.stringify(largest)}`);
  }
  return {
    maxNodes: wholeSetting(env, "WCOL_MAX_NODES", 32, 1),
    maxReducers: wholeSetting(env, "WCOL_MAX_REDUCERS", 128, 1),
    maxContainerInstance,
    urlSourceHosts: new Set(
      (env.WCOL_URL_SOURCE_HOSTS ?? "")
        .split(",")
        .map((host) => host.trim().toLowerCase())
        .filter((host) => host.length > 0),
    ),
    faultInjection: env.WCOL_FAULT_INJECTION === "1",
  };
}

export function parseJobRequest(body: string, limits: JobLimits): ParsedJobRequest {
  const parsed = parseJsonObject(body);
  if (parsed.kind === "invalid") return parsed;
  const fields = parsed.value;
  if (typeof fields.jobId !== "string" || fields.jobId.length === 0) return { kind: "invalid", error: "jobId required" };
  const most = {
    maxNodes: Number.MAX_SAFE_INTEGER,
    minBytesPerNode: 2 ** 32 - 1, // The planner reads it as 32 bits.
    hashReducers: limits.maxReducers,
    targetGroupBytes: Number.MAX_SAFE_INTEGER,
    maxActiveIngress: 64,
  };
  const counts: { [name in keyof typeof most]?: number } = {};
  for (const name of Object.keys(most) as (keyof typeof most)[]) {
    const count = fields[name] ?? 0;
    if (typeof count !== "number" || !Number.isSafeInteger(count) || count < 0 || count > most[name]) {
      return { kind: "invalid", error: `${name} must be a whole number of at most ${most[name]}` };
    }
    // 0 is no count: the planner chooses, as when the field is left out.
    if (count > 0) counts[name] = count;
  }
  const reducers = parseReducerRequest(fields);
  if ("error" in reducers) return { kind: "invalid", error: reducers.error };
  if (CONTAINER_INSTANCES.indexOf(reducers.instance) > CONTAINER_INSTANCES.indexOf(limits.maxContainerInstance)) {
    return { kind: "invalid", error: `reducerInstance must be at most ${limits.maxContainerInstance}` };
  }
  const fail = fields.failFirstAttemptTaskId ?? undefined;
  if (fail !== undefined && !(typeof fail === "string" && /^n\d+$/.test(fail))) {
    return { kind: "invalid", error: 'failFirstAttemptTaskId must be "n" and a task id' };
  }
  if (fail !== undefined && !limits.faultInjection) {
    return { kind: "invalid", error: "failFirstAttemptTaskId is for tests: this deployment does not set WCOL_FAULT_INJECTION" };
  }
  return {
    kind: "ok",
    request: {
      body,
      fields,
      jobId: fields.jobId,
      failTaskId: fail === undefined ? undefined : Number(fail.slice(1)),
      ...counts,
      // `WCOL_MAX_NODES` is the bound: a request may ask for fewer scans, not more.
      maxNodes: Math.min(counts.maxNodes ?? limits.maxNodes, limits.maxNodes),
      maxReducers: limits.maxReducers,
      reducers,
    },
  };
}

/**
 * The request as accepted at `nowMs`, which its SQL reads as `CURRENT_TIMESTAMP` in every graph of
 * every attempt: a request that says when is of its own time. The planner checks that one.
 */
export function acceptedAt(request: JobRequest, nowMs: number): JobRequest {
  if (request.fields.now != null) return request;
  const fields = { ...request.fields, now: nowMs * 1000 };
  return { ...request, fields, body: JSON.stringify(fields) };
}

/** The request as the planner sees it for container reducers on `instance`. */
export function withContainerReducers(request: JobRequest, instance: ContainerInstance): JobRequest {
  const { targetGroupBytes, preferredReducers } = containerPlanKnobs(request, instance);
  const fields = { ...request.fields, targetGroupBytes };
  return { ...request, targetGroupBytes, preferredReducers, fields, body: JSON.stringify(fields) };
}

/** Why `sources` may not be read here, or null. Checked before any source is fetched. */
export function refuseUrlSources(sources: readonly JobSource[], limits: JobLimits): string | null {
  for (const source of sources) {
    if (!("url" in source)) continue;
    let host: string;
    try {
      host = new URL(source.url).hostname.toLowerCase();
    } catch {
      return `source URL is not valid: ${source.url}`;
    }
    if (!limits.urlSourceHosts.has(host)) {
      return limits.urlSourceHosts.size === 0
        ? "URL sources are disabled here (WCOL_URL_SOURCE_HOSTS is unset)"
        : `source host ${host} is not in WCOL_URL_SOURCE_HOSTS`;
    }
  }
  return null;
}
