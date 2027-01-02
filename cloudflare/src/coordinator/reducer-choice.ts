/**
 * Where a job's hash reducers run: node Durable Objects or containers. A pure decision from
 * the request and whether the planner gave the job hash reducers.
 *
 * The planner merges few groups in one task, and that stays on a node: nothing starts for it.
 * Many groups it spreads over hash reducers, and those run in containers, which hold the
 * instance's memory, spill to local disk, and wait for the next query
 * (`WCOL_CONTAINER_IDLE_SECONDS`). On full hits (2027-01-02, one run each) containers took 98 s
 * for the 29 ClickBench queries with hash reducers and Durable Objects 232 s.
 */
import { CONTAINER_INSTANCES, containerGroupBytes, DEFAULT_CONTAINER_INSTANCE, type ContainerInstance } from "../node/containers.ts";

/**
 * Reducers for a container job that does not fix a count. Measured on Q32 (full hits,
 * basic instances): 32 reducers ran in 8.9 s, 64 in 6.8 s.
 */
export const CONTAINER_REDUCERS = 64;

/** What the request asked for: a runtime, or `auto` to let the plan decide. */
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

/** What `auto` decides by: whether the job has hash reducers as planned for nodes, and whether this deployment has containers, which `wrangler dev` has not. */
export type ReducerFacts = { readonly hashed: boolean; readonly containers: boolean };

export function chooseReducers({ runtime, instance }: ReducerRequest, { hashed, containers }: ReducerFacts): ReducerChoice {
  switch (runtime) {
    case "node":
      return { runtime, reason: "requested node reducers" };
    case "container":
      return { runtime, instance, reason: `requested container reducers (${instance})` };
    case "auto":
      if (!hashed) return { runtime: "node", reason: "the plan has no hash reducers" };
      return containers
        ? { runtime: "container", instance, reason: "the plan has hash reducers" }
        : { runtime: "node", reason: "this deployment has no containers" };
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
