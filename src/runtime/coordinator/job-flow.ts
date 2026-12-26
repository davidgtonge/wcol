/**
 * One query job, whatever the host: its graphs through the runner, each step's first and the
 * next planned from the rows it printed or the table it wrote, then its answer: the client
 * JSON, or the objects a Parquet export wrote. Attempts, recovery and publication are the
 * host's; so are where each graph's tasks run and where a step's table is kept.
 */

import type { GraphPlan } from "./job-replay.ts";
import { encodeFooters, planJob, readParquetFooter, resultJson, type JobPlan, type JobPlanRequest } from "./plan-dispatch.ts";
import { rootBytes, sinkObjects, type GraphResult, type ObjectPart } from "./run-graph.ts";
import { createLimiter } from "../concurrency.ts";
import { WcolError } from "../error-class.ts";
import type { WcolStreamWasm } from "../host/wasm-stream.ts";

export type QueryPlan = Extract<JobPlan, { kind: "json" | "parquet" }>;

/** A Parquet export's answer names the graph that wrote its objects, its last. */
export type JobAnswer = { kind: "json"; text: string } | { kind: "parquet"; outputs: ObjectPart[]; graph: GraphPlan };

/**
 * What a host does for a job: run one of its graphs, the step of index `step` if one; keep the
 * table a step wrote as the job's sources after those it has, and give its objects' footers
 * (`encodeFooters`); and plan its next graph from `steps`, what its steps gave so far, in order
 * (`planJob`).
 */
export type JobGraphs = {
  run(graph: GraphPlan, step?: number): Promise<GraphResult>;
  keep(table: GraphResult): Promise<Uint8Array>;
  planNext(steps: readonly Uint8Array[]): QueryPlan | Promise<QueryPlan>;
};

/** Footers read at once: a query may name any number of files. */
const FOOTER_READS = 8;

const tooLarge = (byteCap: number) => new WcolError("bad_input", `json result exceeds ${byteCap} bytes`);

function boundedJson(text: string, byteCap: number): string {
  if (new TextEncoder().encode(text).byteLength > byteCap) throw tooLarge(byteCap);
  return text;
}

/**
 * Run a planned query job's graphs on `graphs` and answer it; `byteCap` bounds a JSON answer.
 * Each step's root rows are kept until the job ends: the planner bounds them. A step whose
 * graph writes Parquet writes a table, which the host keeps.
 */
export async function runJob(wasm: WcolStreamWasm, first: QueryPlan, graphs: JobGraphs, byteCap: number): Promise<JobAnswer> {
  let plan = first;
  const steps: Uint8Array[] = [];
  while (plan.step) {
    if (plan.graph.kind !== "graph") throw new WcolError("bug", "a step plans no graph");
    const result = await graphs.run(plan.graph, steps.length);
    steps.push(plan.graph.rootOutput === "parquet" ? await graphs.keep(result) : rootBytes(plan.graph, result));
    plan = await graphs.planNext(steps);
  }
  if (plan.graph.kind === "footer") {
    if (plan.kind !== "json") throw new WcolError("bug", "a footer answer is a JSON answer");
    return { kind: "json", text: boundedJson(resultJson(wasm, plan.graph, plan.graph.rows, plan.rowCap), byteCap) };
  }
  const graph: GraphPlan = plan.graph;
  const result = await graphs.run(graph);
  switch (plan.kind) {
    case "json": {
      const bytes = rootBytes(graph, result);
      if (bytes.byteLength > byteCap) throw tooLarge(byteCap);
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
export type QuerySource = {
  size: number;
  read: (offset: number, length: number) => Promise<Uint8Array>;
  version?: string;
  /** Set where each read gives bytes nothing else holds, which a host may then give away. */
  fresh?: true;
};

/** A one-source query's own source among those its graphs read (`QueryHost.run`). */
export const QUERY_SOURCE = 0;

/**
 * A host that plans where it runs (a browser, Node): it admits a plan, then runs its graphs
 * over `sources`, the query's and then the tables its steps wrote, which it holds in memory.
 */
export type QueryHost = {
  /** A source's footer bytes: read, or kept from an earlier query of the same version. */
  footer(source: QuerySource): Promise<Uint8Array>;
  /** The plan as this host runs it, or a clear error saying why it does not. */
  admit(plan: JobPlan): QueryPlan;
  run(graph: GraphPlan, sources: readonly QuerySource[]): Promise<GraphResult>;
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
  const limit = createLimiter(FOOTER_READS);
  const footers = await Promise.all(
    sources.map((source) => limit(async () => ({ fileSize: source.size, footer: await host.footer(source) }))),
  );
  const planRequest: JobPlanRequest = { ...request, footers };
  const plan = host.admit(planJob(wasm, planRequest));
  const runStarted = performance.now();
  const planNext = (steps: readonly Uint8Array[]) => host.admit(planJob(wasm, planRequest, steps));
  const kept = [...sources];
  const keep = async (table: GraphResult) => {
    const footers = [];
    for (const { taskId, output } of table.sinks) {
      if (output.kind !== "bytes") throw new WcolError("bug", `task ${taskId} wrote a step's table elsewhere than here`);
      const { bytes } = output;
      const read = async (offset: number, length: number) => bytes.subarray(offset, offset + length);
      kept.push({ size: bytes.byteLength, read });
      footers.push({ fileSize: bytes.byteLength, footer: await readParquetFooter(read, bytes.byteLength) });
    }
    return encodeFooters(footers);
  };
  const answer = await runJob(wasm, plan, { run: (graph) => host.run(graph, kept), keep, planNext }, byteCap);
  return { answer, plan, planMs: runStarted - planStarted, runMs: performance.now() - runStarted };
}
