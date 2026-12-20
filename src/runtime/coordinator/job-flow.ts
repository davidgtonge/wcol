/**
 * One query job, whatever the host: its graphs through the runner, each step's first and the
 * next planned from the rows it printed, then its answer: the client JSON, or the objects a
 * Parquet export wrote. Attempts, recovery and publication are the host's; so is where each
 * graph's tasks run.
 */

import type { GraphPlan } from "./job-replay.ts";
import { planJob, resultJson, type JobPlan, type JobPlanRequest } from "./plan-dispatch.ts";
import { rootBytes, sinkObjects, type GraphResult, type ObjectPart } from "./run-graph.ts";
import type { WcolStreamWasm } from "../host/wasm-stream.ts";

export type QueryPlan = Extract<JobPlan, { kind: "json" | "parquet" }>;

/** A Parquet export's answer names the graph that wrote its objects, its last. */
export type JobAnswer = { kind: "json"; text: string } | { kind: "parquet"; outputs: ObjectPart[]; graph: GraphPlan };

/**
 * What a host does for a job: run one of its graphs, and plan its next from `steps`, the root
 * rows of its steps run so far, in order (`planJob`).
 */
export type JobGraphs = {
  run(graph: GraphPlan): Promise<GraphResult>;
  planNext(steps: readonly Uint8Array[]): QueryPlan | Promise<QueryPlan>;
};

function boundedJson(text: string, byteCap: number): string {
  if (new TextEncoder().encode(text).byteLength > byteCap) throw new Error(`json result exceeds ${byteCap} bytes`);
  return text;
}

/**
 * Run a planned query job's graphs on `graphs` and answer it; `byteCap` bounds a JSON answer.
 * Each step's root rows are kept until the job ends: the planner bounds them.
 */
export async function runJob(wasm: WcolStreamWasm, first: QueryPlan, graphs: JobGraphs, byteCap: number): Promise<JobAnswer> {
  let plan = first;
  const steps: Uint8Array[] = [];
  while (plan.step) {
    if (plan.graph.kind !== "graph") throw new Error("a step plans no graph");
    steps.push(rootBytes(plan.graph, await graphs.run(plan.graph)));
    plan = await graphs.planNext(steps);
  }
  if (plan.graph.kind === "footer") {
    if (plan.kind !== "json") throw new Error("a footer answer is a JSON answer");
    return { kind: "json", text: boundedJson(resultJson(wasm, plan.graph, plan.graph.rows, plan.rowCap), byteCap) };
  }
  const graph: GraphPlan = plan.graph;
  const result = await graphs.run(graph);
  switch (plan.kind) {
    case "json": {
      const bytes = rootBytes(graph, result);
      if (bytes.byteLength > byteCap) throw new Error(`json result exceeds ${byteCap} bytes`);
      return { kind: "json", text: boundedJson(resultJson(wasm, graph, bytes, plan.rowCap), byteCap) };
    }
    case "parquet":
      return { kind: "parquet", outputs: sinkObjects(result), graph };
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
  const planNext = (steps: readonly Uint8Array[]) => host.admit(planJob(wasm, planRequest, steps));
  const answer = await runJob(wasm, plan, { run: host.run, planNext }, byteCap);
  return { answer, plan, planMs: runStarted - planStarted, runMs: performance.now() - runStarted };
}
