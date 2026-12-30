/**
 * Where a job's hash reducers run: node Durable Objects or containers. A pure decision from
 * the request and the planner's estimate of the aggregate's group state.
 *
 * Node reducers wake in under 200 ms but hold 16 MiB of groups each, at most 128 of them;
 * past that they spill to R2. Container reducers take 2–6 s to start but hold the instance's
 * memory and spill to local disk. So containers win only when the groups would not fit.
 */
import { binaryBytes } from "../format.ts";
import { CONTAINER_INSTANCES, containerGroupBytes, DEFAULT_CONTAINER_INSTANCE, type ContainerInstance } from "../node/containers.ts";

const MIB = 1024 * 1024;
/** Groups node reducers keep in memory: 128 reducers × the 16 MiB default target. */
export const NODE_REDUCER_MEMORY_BYTES = 128 * 16 * MIB;
/**
 * Reducers for a container job that does not fix a count. Measured on Q32 (full hits,
 * basic instances): 32 reducers ran in 8.9 s, 64 in 6.8 s.
 */
export const CONTAINER_REDUCERS = 64;

/** What the request asked for: a runtime, or `auto` to let the estimate decide. */
export type ReducerRequest = { runtime: (typeof REDUCER_RUNTIMES)[number]; instance: ContainerInstance };

const REDUCER_RUNTIMES = ["auto", "node", "container"] as const;

export type ReducerChoice =
  | { runtime: "node"; reason: string }
  | { runtime: "container"; instance: ContainerInstance; reason: string };

export function parseReducerRequest(row: Record<string, unknown>): ReducerRequest | { error: string } {
  const runtime = REDUCER_RUNTIMES.find((name) => name === (row.reducers ?? "auto"));
  if (!runtime) return { error: `reducers must be one of ${REDUCER_RUNTIMES.join(", ")}` };
  const instance = CONTAINER_INSTANCES.find((name) => name === (row.reducerInstance ?? DEFAULT_CONTAINER_INSTANCE));
  if (!instance) return { error: `reducerInstance must be one of ${CONTAINER_INSTANCES.join(", ")}` };
  return { runtime, instance };
}

/** `groupBytes` is the planner's estimate under node budgets; 0 means no aggregate. */
export function chooseReducers(request: ReducerRequest, groupBytes: number): ReducerChoice {
  const estimate = `estimated group state ${binaryBytes(groupBytes)}`;
  switch (request.runtime) {
    case "node":
      return { runtime: "node", reason: "requested node reducers" };
    case "container":
      return { runtime: "container", instance: request.instance, reason: `requested container reducers (${request.instance})` };
    case "auto":
      return groupBytes > NODE_REDUCER_MEMORY_BYTES
        ? {
            runtime: "container",
            instance: request.instance,
            reason: `${estimate} exceeds the ${binaryBytes(NODE_REDUCER_MEMORY_BYTES)} node reducers hold in memory`,
          }
        : { runtime: "node", reason: groupBytes > 0 ? `${estimate} fits node reducers` : "no hash aggregate" };
  }
}

/**
 * What the planner is told for container reducers: the instance's group budget, unless the
 * request set its own, and `CONTAINER_REDUCERS`, which gives way to the request's count and to
 * the output streams a scan has.
 */
export function containerPlanKnobs(
  request: { readonly targetGroupBytes?: number },
  instance: ContainerInstance,
): { targetGroupBytes: number; preferredReducers: number } {
  return {
    targetGroupBytes: request.targetGroupBytes ?? containerGroupBytes(instance),
    preferredReducers: CONTAINER_REDUCERS,
  };
}
