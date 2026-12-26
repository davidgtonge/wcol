import type { WcolStreamWasm } from "../../../src/runtime/host/wasm-stream.ts";
import { createLimiter } from "../../../src/runtime/concurrency.ts";
import {
  type JobPlan,
  type JobPlanRequest,
  type JobSourceLocation,
  planJob,
  readParquetFooter,
} from "../../../src/runtime/coordinator/plan-dispatch.ts";
import { decodeExecutionPlanWire, type ExecutionPlan } from "../../../src/runtime/execution-graph.ts";
import type { QueryPlan } from "../../../src/runtime/coordinator/job-flow.ts";
import { assertNoStreamFanOut, isFullyColocated, type GraphPlan } from "../../../src/runtime/coordinator/job-replay.ts";
import { present, WcolError } from "../../../src/runtime/error-class.ts";
import { HttpRangeSource } from "../../../src/runtime/host/ports/http-range.ts";
import { R2RangeSource } from "../../../src/runtime/host/ports/r2-read.ts";
import { sha256Hex } from "../digest.ts";
import { sourceBucket, type GraphJobSource } from "../node/node.ts";
import type { R2OutputBucket } from "../r2.ts";
import { jobLimits, parseJobRequest, type JobRequest } from "./job-request.ts";
import type { IcebergAppend } from "./iceberg-append.ts";
import type { GraphJobContext } from "./context.ts";
import type { GraphJobEnv } from "./env.ts";
import { descriptorKey, graphObjectKey, type JobDescriptor, type PinnedSource, toTaskSource } from "./record.ts";
import type { JobSettings } from "./settings.ts";

/**
 * Pin each source's etag and size, and keep the immutable graph in R2.
 * Planning stays in `planJob`.
 */

/** Footer reads in flight at once: a job may name hundreds of objects. */
export const FOOTER_READS = 16;

export type Prepared = {
  plan: JobPlan;
  graph: GraphPlan | null;
  graphWire: Uint8Array;
  descriptor: JobDescriptor;
  sources: GraphJobSource[];
};

export function outputBucket(env: GraphJobEnv): R2OutputBucket {
  if (!env.OUTPUT) throw new WcolError("bug", "R2 output binding is missing");
  return env.OUTPUT;
}

/** An R2 object's size and etag, or null when it does not exist. */
export async function objectHead(bucket: R2OutputBucket, key: string): Promise<{ size: number; etag: string } | null> {
  // A binding without `head` (a test fake) answers a one-byte ranged read instead.
  const head = bucket.head ? await bucket.head(key) : await bucket.get(key, { range: { suffix: 1 } });
  if (!head || head.body === null) return null;
  return { size: head.size ?? 0, etag: head.etag || String(head.httpEtag ?? "").replaceAll('"', "") };
}

/** Footer thrift, object size, and the etag that later reads must match. */
export async function readFooter(
  env: GraphJobEnv,
  location: JobSourceLocation,
): Promise<{ fileSize: number; footer: Uint8Array; etag: string }> {
  if ("url" in location) {
    const http = new HttpRangeSource(location.url);
    const fileSize = await http.contentLength();
    const footer = await readParquetFooter((offset, length) => http.read(offset, length), fileSize);
    return { fileSize, footer, etag: http.validator() ?? "" };
  }
  const bucket = sourceBucket(env, location.bucket);
  const head = await objectHead(bucket, location.key);
  if (!head) throw new WcolError("bad_input", `object not found: ${location.bucket}/${location.key}`);
  const { size: fileSize, etag } = head;
  if (!fileSize) throw new WcolError("bad_input", `object has no size: ${location.bucket}/${location.key}`);
  // An etag names one immutable version, so its footer can be reused across jobs
  // (and fetched by tooling: R2 has no ranged reads from outside a Worker).
  const cacheKey = etag ? footerCacheKey(location.bucket, location.key, etag) : null;
  const cached = cacheKey && env.OUTPUT ? await env.OUTPUT.get(cacheKey) : null;
  if (cached && cached.body !== null) {
    return { fileSize, footer: new Uint8Array(await cached.arrayBuffer()), etag };
  }
  const range = new R2RangeSource(bucket, location.key, etag || undefined);
  const footer = await readParquetFooter((offset, length) => range.read(offset, length), fileSize);
  if (cacheKey && env.OUTPUT) await env.OUTPUT.put(cacheKey, footer);
  return { fileSize, footer, etag };
}

/**
 * The size, etag and Parquet footer of an object the job wrote: a shard, or a step's table.
 * Not kept in the footer cache, as the object goes with the job.
 */
export async function writtenFooter(bucket: R2OutputBucket, key: string): Promise<{ size: number; etag: string; footer: Uint8Array }> {
  const head = await objectHead(bucket, key);
  if (!head) throw new WcolError("retryable", `object missing: ${key}`);
  const range = new R2RangeSource(bucket, key, head.etag || undefined);
  return { ...head, footer: await readParquetFooter((offset, length) => range.read(offset, length), head.size) };
}

/** `_footers/{bucket}/{key}/{etag}.bin`: the Parquet footer of one object version. */
export function footerCacheKey(bucket: string, key: string, etag: string): string {
  return `_footers/${bucket}/${key}/${etag}.bin`;
}

/** A source with its etag, size and footer, read once per submission. */
export type PinnedFooter = PinnedSource & { footer: Uint8Array };

/** Read each source's footer, pinning the etag and size later reads must match. */
export async function pinSources(env: GraphJobEnv, locations: readonly JobSourceLocation[]): Promise<PinnedFooter[]> {
  const limit = createLimiter(FOOTER_READS);
  return Promise.all(
    locations.map((location) =>
      limit(async () => {
        const read = await readFooter(env, location);
        return { location, etag: read.etag, size: read.fileSize, footer: read.footer };
      }),
    ),
  );
}

/**
 * A job's sources as it planned them: the objects, the Iceberg tables whose files some of them
 * are, and the append it makes.
 */
export type PinnedTables = { objects: readonly PinnedFooter[]; icebergTables: readonly string[]; append?: IcebergAppend };

/** Plan `request` over its pinned sources. No I/O beyond loading the planner. */
export async function planPinned(
  wasm: WcolStreamWasm,
  settings: JobSettings,
  request: JobRequest,
  { objects, icebergTables, append }: PinnedTables,
  fingerprint: string,
): Promise<Prepared> {
  const plan = planJob(wasm, planRequest(request, objects.map((item) => ({ fileSize: item.size, footer: item.footer })), icebergTables, append));
  const graph = plan.graph.kind === "graph" ? plan.graph : null;
  if (graph) assertNoStreamFanOut(graph);
  const descriptor: JobDescriptor = {
    fingerprint,
    sources: objects.map(({ location, etag, size }) => ({ location, etag, size })),
    icebergTables,
    append,
    rowCap: plan.kind === "json" ? plan.rowCap : 0,
    byteCap: settings.jsonMaxBytes,
    kind: plan.kind,
    bucket: plan.kind === "parquet" ? plan.bucket : undefined,
    prefix: plan.kind === "parquet" ? plan.prefix : undefined,
    modelName: plan.kind === "model" ? plan.name : undefined,
    modelOptions: plan.kind === "model" ? plan.options : undefined,
    stepBody: plan.kind !== "model" && plan.step ? request.body : undefined,
  };
  return { plan, graph, graphWire: plan.graphWire, descriptor, sources: objects.map((item) => toTaskSource(item.location)) };
}

export function unpinned(descriptor: JobDescriptor): boolean {
  return descriptor.sources.some((source) => !source.etag);
}

export function allowUnpinned(plan: JobPlan, settings: JobSettings): boolean {
  if (plan.kind !== "json" || plan.graph.kind !== "graph") return false;
  if (!isFullyColocated(plan.graph)) return false;
  return settings.jobSyncMs > 0;
}

async function putImmutable(bucket: R2OutputBucket, key: string, bytes: Uint8Array, digest: string): Promise<void> {
  const created = await bucket.put(key, bytes, { onlyIf: { etagDoesNotMatch: "*" } });
  if (created == null) {
    const existing = await bucket.get(key);
    if (!existing || existing.body == null) throw new WcolError("retryable", `immutable object missing after conditional put: ${key}`);
    const stored = new Uint8Array(await existing.arrayBuffer());
    if ((await sha256Hex(stored)) !== digest) throw new WcolError("bug", `immutable object ${key} does not match ${digest}`);
    return;
  }
  const verified = await bucket.get(key);
  if (!verified || verified.body == null) throw new WcolError("retryable", `immutable object missing: ${key}`);
  if ((await sha256Hex(new Uint8Array(await verified.arrayBuffer()))) !== digest) {
    throw new WcolError("bug", `immutable object ${key} failed verification`);
  }
}

export async function writeImmutable(env: GraphJobEnv, jobId: string, prepared: Prepared, digest: string): Promise<void> {
  const bucket = outputBucket(env);
  const descriptorBytes = new TextEncoder().encode(JSON.stringify(prepared.descriptor));
  await Promise.all([
    putImmutable(bucket, graphObjectKey(jobId, digest), prepared.graphWire, digest),
    sha256Hex(descriptorBytes).then((descriptorDigest) => putImmutable(bucket, descriptorKey(jobId, digest), descriptorBytes, descriptorDigest)),
  ]);
  const { graph } = prepared;
  if (env.WCOL_DISPATCH_TRACE === "1" && graph) {
    const tasks = await Promise.all(
      graph.tasks.map(async (task) => ({
        taskId: task.id,
        slot: task.slot,
        programSha256: await sha256Hex(task.program),
        kind: task.id === graph.rootTaskId && graph.edges.length > 0 ? "finalizer" : "scan",
      })),
    );
    await bucket.put(`_jobs/${jobId}/planned-${digest}.json`, JSON.stringify({ tasks }), {
      onlyIf: { etagDoesNotMatch: "*" },
    });
  }
}

async function objectBytes(bucket: R2OutputBucket, key: string): Promise<Uint8Array | null> {
  const object = await bucket.get(key);
  if (!object || object.body == null) return null;
  return new Uint8Array(await object.arrayBuffer());
}

export async function loadDescriptor(ctx: GraphJobContext, jobId: string, digest: string): Promise<JobDescriptor> {
  const bytes = await objectBytes(outputBucket(ctx.env), descriptorKey(jobId, digest));
  // Written once, beside the first attempt, from a plan held in memory: no later attempt can
  // write it again, so a job without it is lost, and trying again finds the same.
  if (!bytes) throw new WcolError("bug", "job descriptor missing");
  return JSON.parse(new TextDecoder().decode(bytes)) as JobDescriptor;
}

export async function pinsMatch(ctx: GraphJobContext, descriptor: JobDescriptor): Promise<boolean> {
  for (const source of descriptor.sources) {
    if (!source.etag) return false;
    if ("url" in source.location) {
      const http = new HttpRangeSource(source.location.url, { etag: source.etag });
      const size = await http.contentLength();
      if (http.validator() !== source.etag || size !== source.size) return false;
    } else {
      const head = await sourceBucket(ctx.env, source.location.bucket).get(source.location.key, {
        range: { suffix: 1 },
        onlyIf: { etagMatches: source.etag },
      });
      if (!head || head.body === null) return false;
      if (head.size != null && head.size !== source.size) return false;
    }
  }
  return true;
}

function storedPlan(descriptor: JobDescriptor, executable: ExecutionPlan, graphWire: Uint8Array): JobPlan {
  if (descriptor.kind === "parquet") {
    return {
      kind: "parquet",
      bucket: descriptor.bucket ?? "",
      prefix: descriptor.prefix ?? "",
      graph: executable,
      graphWire,
      step: descriptor.stepBody != null,
    };
  }
  if (descriptor.kind === "model") {
    if (!descriptor.modelName || !descriptor.modelOptions) throw new WcolError("bug", "model job descriptor is incomplete");
    return { kind: "model", name: descriptor.modelName, options: descriptor.modelOptions, graph: executable, graphWire };
  }
  return { kind: "json", step: descriptor.stepBody != null, rowCap: descriptor.rowCap, graph: executable, graphWire };
}

/** A job as recovery runs it: its immutable graph, read back from R2 once. */
export async function loadPrepared(ctx: GraphJobContext, jobId: string, descriptor: JobDescriptor, digest: string): Promise<Prepared> {
  const graphWire = await objectBytes(outputBucket(ctx.env), graphObjectKey(jobId, digest));
  // As the descriptor: no attempt writes it again.
  if (!graphWire) throw new WcolError("bug", "job graph missing");
  const decoded = decodeExecutionPlanWire(graphWire);
  return {
    plan: storedPlan(descriptor, decoded, graphWire),
    graph: decoded.kind === "graph" ? decoded : null,
    graphWire,
    descriptor,
    sources: descriptor.sources.map((source) => toTaskSource(source.location)),
  };
}

export function readSources(env: GraphJobEnv, pinned: PinnedSource[]) {
  const readers = pinned.map((source) => {
    if ("url" in source.location) {
      const http = new HttpRangeSource(source.location.url, { etag: source.etag || null });
      return (offset: number, length: number) => http.read(offset, length);
    }
    const range = new R2RangeSource(sourceBucket(env, source.location.bucket), source.location.key, source.etag || undefined);
    return (offset: number, length: number) => range.read(offset, length);
  });
  return (source: number, offset: bigint | number, length: number) => {
    const read = readers[source];
    if (!read) throw new WcolError("bug", `ReadAt source ${source} out of range`);
    return read(Number(offset), length);
  };
}

/** The planner request for a job: the same for each of its graphs. */
export function planRequest(
  request: Pick<JobRequest, "body" | "maxNodes" | "minBytesPerNode" | "hashReducers">,
  footers: { fileSize: number; footer: Uint8Array }[],
  icebergTables: readonly string[] | undefined,
  append: IcebergAppend | undefined,
): JobPlanRequest {
  return {
    body: request.body,
    footers,
    icebergTables,
    appendTarget: append?.target,
    maxNodes: request.maxNodes,
    minBytesPerNode: request.minBytesPerNode,
    hashReducers: request.hashReducers,
  };
}

/** Footers of a job's pinned sources. A source whose etag changed fails the job. */
export async function pinnedFooters(
  env: GraphJobEnv,
  sources: PinnedSource[],
): Promise<{ fileSize: number; footer: Uint8Array }[]> {
  const pinned = await pinSources(env, sources.map((source) => source.location));
  return pinned.map((read, index) => {
    if (read.etag !== present(sources[index], `pinned source ${index}`).etag) throw new WcolError("bad_input", "a job source changed while the job ran");
    return { fileSize: read.size, footer: read.footer };
  });
}

/** The next graph of a job of steps, planned from `steps`, what its steps run so far gave. */
export async function planNext(ctx: GraphJobContext, prepared: Prepared, steps: readonly Uint8Array[]): Promise<QueryPlan> {
  const { stepBody } = prepared.descriptor;
  if (stepBody == null) throw new WcolError("bug", "not a job of steps");
  const job = parseJobRequest(stepBody, jobLimits(ctx.env));
  if (job.kind === "invalid") throw new WcolError("bug", `stored job request is invalid: ${job.error}`);
  const footers = await pinnedFooters(ctx.env, prepared.descriptor.sources);
  const plan = planJob(await ctx.wasm.load(), planRequest(job.request, footers, prepared.descriptor.icebergTables, prepared.descriptor.append), steps);
  if (plan.kind !== prepared.plan.kind) throw new WcolError("bug", `a ${prepared.plan.kind} job planned a ${plan.kind} graph`);
  if (plan.kind === "model") throw new WcolError("bug", "a model runs no steps");
  if (plan.graph.kind === "graph") assertNoStreamFanOut(plan.graph);
  return plan;
}
