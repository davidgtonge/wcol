/**
 * One query job, whatever the host: its graph through the runner (for a late job, the pick
 * graph and then the read-back planned from what it printed), then its answer: the client
 * JSON, or the objects a Parquet export wrote. Attempts, recovery and publication are the
 * host's; so is where each graph's tasks run.
 */

import type { ExecutionPlan } from "./execution-graph.ts";
import type { GraphPlan } from "./job-replay.ts";
import { planJob, planLateRead, resultJson, type JobPlan, type JobPlanRequest } from "./plan-dispatch.ts";
import { rootBytes, sinkObjects, type GraphResult, type ObjectPart } from "./run-graph.ts";
import type { WcolStreamWasm } from "../host/wasm-stream.ts";

export type QueryPlan = Extract<JobPlan, { kind: "json" | "parquet" }>;

export type JobAnswer = { kind: "json"; text: string } | { kind: "parquet"; outputs: ObjectPart[] };

/** What a host does for a job: run one of its graphs, and plan a late job's read-back. */
export type JobGraphs = {
  run(graph: GraphPlan): Promise<GraphResult>;
  planReadBack(picked: Uint8Array): ExecutionPlan | Promise<ExecutionPlan>;
};

function boundedJson(text: string, byteCap: number): string {
  if (new TextEncoder().encode(text).byteLength > byteCap) throw new Error(`json result exceeds ${byteCap} bytes`);
  return text;
}

/** Run a planned query job's graphs on `graphs` and answer it; `byteCap` bounds a JSON answer. */
export async function runJob(wasm: WcolStreamWasm, plan: QueryPlan, graphs: JobGraphs, byteCap: number): Promise<JobAnswer> {
  if (plan.graph.kind === "footer") {
    if (plan.kind !== "json") throw new Error("a footer answer is a JSON answer");
    return { kind: "json", text: boundedJson(resultJson(wasm, plan.graph, plan.graph.rows, plan.rowCap), byteCap) };
  }
  let graph: GraphPlan = plan.graph;
  if (plan.late) {
    const read = await graphs.planReadBack(rootBytes(graph, await graphs.run(graph)));
    if (read.kind !== "graph") throw new Error("a late read plans no graph");
    graph = read;
  }
  const result = await graphs.run(graph);
  switch (plan.kind) {
    case "json": {
      const bytes = rootBytes(graph, result);
      if (bytes.byteLength > byteCap) throw new Error(`json result exceeds ${byteCap} bytes`);
      return { kind: "json", text: boundedJson(resultJson(wasm, graph, bytes, plan.rowCap), byteCap) };
    }
    case "parquet":
      return { kind: "parquet", outputs: sinkObjects(result) };
  }
}

/**
 * One object a query reads where it runs: its size, its range reads, and the version of its
 * bytes where the host can name one: two sources of one version read the same bytes.
 */
export type QuerySource = { size: number; read: (offset: number, length: number) => Promise<Uint8Array>; version?: string };

/** A host that plans where it runs (a browser, Node): it admits a plan, then runs its graphs. */
export type QueryHost = {
  /** A source's footer bytes: read, or kept from an earlier query of the same version. */
  footer(source: QuerySource): Promise<Uint8Array>;
  /** The plan as this host runs it, or a clear error saying why it does not. */
  admit(plan: JobPlan): QueryPlan;
  run(graph: GraphPlan): Promise<GraphResult>;
};

export type QueryRun = { answer: JobAnswer; plan: QueryPlan; planMs: number; runMs: number };

/**
 * A query planned and run here: the sources' footers, the plan, the host's admission, the
 * graphs and the answer. `request` is the planner request without its footers.
 */
export async function runQuery(
  wasm: WcolStreamWasm,
  request: Omit<JobPlanRequest, "footers">,
  sources: readonly QuerySource[],
  host: QueryHost,
  byteCap: number,
): Promise<QueryRun> {
  const planStarted = performance.now();
  const footers = await Promise.all(sources.map(async (source) => ({ fileSize: source.size, footer: await host.footer(source) })));
  const planRequest: JobPlanRequest = { ...request, footers };
  const plan = host.admit(planJob(wasm, planRequest));
  const runStarted = performance.now();
  const answer = await runJob(wasm, plan, { run: host.run, planReadBack: (picked) => planLateRead(wasm, planRequest, picked) }, byteCap);
  return { answer, plan, planMs: runStarted - planStarted, runMs: performance.now() - runStarted };
}
