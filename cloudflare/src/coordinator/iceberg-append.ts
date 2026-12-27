/**
 * Appending a job's Parquet files to an Iceberg table. What the files, the manifests and the
 * commit hold is the planner's (`icebergAppendStep`, `iceberg_append.rs`); this does the I/O.
 *
 * The commit is a publication (`publish.ts`). An attempt writes the manifest of its files,
 * stages what it added, and marks the job `publishing`; from then the job only ever commits
 * that, under the snapshot id its descriptor recorded before anything was written. Each try
 * loads the table first: if it has the snapshot, the commit was made, whatever became of its
 * answer; if not, the try builds on the head it just loaded and asserts it, so of two requests
 * of the same head at most one applies, and one of an older head no longer can.
 */
import { createLimiter } from "../../../src/runtime/concurrency.ts";
import { type IcebergName, icebergAppendStep } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import type { ObjectPart } from "../../../src/runtime/coordinator/run-graph.ts";
import { classOf, messageOf, present, WcolError } from "../../../src/runtime/error-class.ts";
import { attemptObjectKeyJobs, taskIdHex } from "../../../src/runtime/host/parquet-attempt-key.ts";
import type { WcolStreamWasm } from "../../../src/runtime/host/wasm-stream.ts";
import { r2Bucket, sourceBucket } from "../node/node.ts";
import type { R2OutputBucket } from "../r2.ts";
import { type CatalogTable, catalogError, catalogTable, fileLocation, icebergCatalog, metadataReader } from "./iceberg.ts";
import { FOOTER_READS, outputBucket, writtenFooter } from "./plan.ts";
import type { GraphJobContext } from "./context.ts";
import type { GraphJobEnv } from "./env.ts";
import { type IcebergAppend, jobBucket, type JobDescriptor } from "./record.ts";

/**
 * Where the target's text says its files go. Only the planner reads the rest: parsed and written
 * again here its numbers would change, `1.0` to `1`, and the table would not be the target.
 */
function targetPaths(append: IcebergAppend): { data: string; metadata: string } {
  const target = JSON.parse(append.target) as { "data-path": string; "metadata-path": string };
  return { data: target["data-path"], metadata: target["metadata-path"] };
}

/** What an attempt staged for its commit. */
type Staged = {
  /** The manifest and what it adds; null when the result has no rows, which commits nothing. */
  added: { path: string; length: number; files: number; records: number; bytes: number } | null;
};

/** What a finished append added. */
export type Appended = { snapshotId?: string; files: number; rows: number; bytes: number };

/** Commits one publication tries: each after the one before lost to another writer, or went unanswered. */
const COMMIT_TRIES = 4;

const stagedKey = (jobId: string, attempt: number) => `_jobs/${jobId}/a${attempt}/append.json`;

/** A positive 63-bit number, as snapshot ids are. */
function newSnapshotId(): string {
  const [random = 0n] = crypto.getRandomValues(new BigUint64Array(1));
  return String((random >> 1n) || 1n);
}

/** The append to `name`, refused if the table cannot take one. Reads the catalog, writes nothing. */
export async function planAppend(env: GraphJobEnv, wasm: WcolStreamWasm, name: IcebergName): Promise<IcebergAppend> {
  const table = await catalogTable(env, name);
  const { answer } = icebergAppendStep<{ target: string }>(wasm, { op: "target" }, [await table.load()]);
  const append = { name, target: answer.target, snapshotId: newSnapshotId() };
  const paths = targetPaths(append);
  // Before the job runs: its files must be in buckets this deployment has.
  for (const path of [paths.data, paths.metadata]) {
    sourceBucket(env, fileLocation(table.catalog, `${path}/x`).bucket);
  }
  return append;
}

/** Where the sinks of a graph of `prepared`'s job write, each to its own key. */
export type SinkTarget = { readonly bucket: string; readonly store: R2OutputBucket; readonly key: (taskId: number) => string };

/**
 * An append's files go in the table's data folder, named for the job, its snapshot, the
 * attempt and the task, so that no two writers share one. Everything else a job writes, its
 * steps' tables included, goes in its own bucket under `_jobs/`.
 */
export function sinkTarget(env: GraphJobEnv, descriptor: JobDescriptor, jobId: string, attempt: number, step: number | undefined): SinkTarget {
  const append = descriptor.kind === "parquet" && step === undefined ? descriptor.append : undefined;
  if (!append) {
    const bucket = jobBucket(descriptor);
    return {
      bucket,
      store: r2Bucket(env, bucket),
      key: (taskId) => attemptObjectKeyJobs(jobId, taskId, attempt, step),
    };
  }
  const data = dataLocation(env, append);
  return {
    bucket: data.bucket,
    store: data.store,
    key: (taskId) => `${data.prefix}wcol-${jobId}-${append.snapshotId}-a${attempt}-t${taskIdHex(taskId)}.parquet`,
  };
}

/** The table's data folder: its path, and where that is. `prefix` starts its files' keys: empty at a bucket's root. */
function dataLocation(env: GraphJobEnv, append: IcebergAppend) {
  const { data: path } = targetPaths(append);
  const { bucket, key } = fileLocation(icebergCatalog(env, append.name.catalog), `${path}/x`);
  return { path, bucket, prefix: key.slice(0, -"x".length), store: sourceBucket(env, bucket) };
}

/** Put `bytes` at `path`, a file of a table of `append`'s catalog that nothing holds yet. */
async function putNew(env: GraphJobEnv, append: IcebergAppend, path: string, bytes: Uint8Array): Promise<void> {
  const { bucket, key } = fileLocation(icebergCatalog(env, append.name.catalog), path);
  if ((await sourceBucket(env, bucket).put(key, bytes, { onlyIf: { etagDoesNotMatch: "*" } })) == null) {
    throw new WcolError("bug", `${path} is already there`);
  }
}

/**
 * Write the manifest of `outputs`, `attempt`'s data files, and stage what it adds. Nothing of
 * the table changes. The staged body.
 */
export async function stageAppend(ctx: GraphJobContext, jobId: string, append: IcebergAppend, outputs: ObjectPart[], attempt: number): Promise<string> {
  const data = dataLocation(ctx.env, append);
  const limit = createLimiter(FOOTER_READS);
  const written = await Promise.all(
    outputs.map(({ objectKey }) =>
      limit(async () => {
        const { size, footer } = await writtenFooter(data.store, objectKey);
        return { objectKey, path: `${data.path}/${objectKey.slice(data.prefix.length)}`, length: size, footer };
      }),
    ),
  );
  const wasm = await ctx.wasm.load();
  const { answer, file } = icebergAppendStep<{ added: Omit<NonNullable<Staged["added"]>, "path"> | null; empty: number[] }>(
    wasm,
    { op: "manifest", target: append.target, snapshotId: append.snapshotId, files: written.map(({ path, length }) => ({ path, length })) },
    written.map((item) => item.footer),
  );
  let staged: Staged = { added: null };
  if (answer.added) {
    const path = `${targetPaths(append).metadata}/wcol-${jobId}-${append.snapshotId}-a${attempt}-m0.avro`;
    await putNew(ctx.env, append, path, file);
    staged = { added: { ...answer.added, path } };
  }
  // A scan that kept no row wrote a file the table is not given.
  if (answer.empty.length > 0) await data.store.delete?.(answer.empty.map((at) => present(written[at], `written file ${at}`).objectKey));
  const body = JSON.stringify(staged);
  await outputBucket(ctx.env).put(stagedKey(jobId, attempt), body);
  return body;
}

/** What `attempt` staged. */
async function readStaged(ctx: GraphJobContext, jobId: string, attempt: number): Promise<string> {
  const found = await outputBucket(ctx.env).get(stagedKey(jobId, attempt));
  if (!found || found.body == null) throw new WcolError("bug", `staged ${stagedKey(jobId, attempt)} is missing`);
  return found.text();
}

/**
 * What came of a commit sent. `conflict` and `rejected` did not apply; `unanswered` may have.
 * `rejected` is also how some catalogs answer a commit whose sequence number or row ids another
 * branch's commit has taken since: requirements assert the main branch, not those.
 */
type Sent = { kind: "committed" | "conflict" } | { kind: "rejected"; error: WcolError } | { kind: "unanswered"; why: string };

/** Post `body`. Throws if the catalog refused the request itself, which left the table as it was. */
async function postCommit(table: CatalogTable, body: string): Promise<Sent> {
  let response: Response;
  try {
    response = await table.update(body);
  } catch (error) {
    return { kind: "unanswered", why: messageOf(error) };
  }
  await response.body?.cancel().catch(() => undefined);
  if (response.ok) return { kind: "committed" };
  if (response.status === 409) return { kind: "conflict" };
  const error = catalogError(response.status, `a commit to ${table.what}`);
  if (error.errorClass === "retryable") return { kind: "unanswered", why: error.message };
  if (response.status === 400) return { kind: "rejected", error };
  throw error;
}

/** What the append of `added` under `append`'s snapshot id added to the table. */
const appendedBy = (append: IcebergAppend, added: NonNullable<Staged["added"]>): Appended => ({
  snapshotId: append.snapshotId,
  files: added.files,
  rows: added.records,
  bytes: added.bytes,
});

const NOTHING: Appended = { files: 0, rows: 0, bytes: 0 };

/**
 * What `attempt`'s append added, if it is made: the table has the job's snapshot, or the result
 * had no rows to commit. Reads only.
 */
export async function committedAppend(ctx: GraphJobContext, jobId: string, attempt: number, append: IcebergAppend): Promise<Appended | undefined> {
  const { added } = JSON.parse(await readStaged(ctx, jobId, attempt)) as Staged;
  if (!added) return NOTHING;
  const table = await catalogTable(ctx.env, append.name);
  const step = { op: "head", target: append.target, snapshotId: append.snapshotId };
  const { answer: head } = icebergAppendStep<{ committed: boolean }>(await ctx.wasm.load(), step, [await table.load()]);
  return head.committed ? appendedBy(append, added) : undefined;
}

/**
 * Commit what `attempt` staged, unless the table already has the job's snapshot. Idempotent.
 * A retryable failure may leave the snapshot in the table: trying again finds it there.
 */
export async function commitAppend(
  ctx: GraphJobContext,
  jobId: string,
  attempt: number,
  append: IcebergAppend,
  staged = undefined as string | undefined,
): Promise<Appended> {
  const { added } = JSON.parse(staged ?? (await readStaged(ctx, jobId, attempt))) as Staged;
  if (!added) return NOTHING;
  const appended = appendedBy(append, added);
  const step = { target: append.target, snapshotId: append.snapshotId };
  try {
    const table = await catalogTable(ctx.env, append.name);
    const wasm = await ctx.wasm.load();
    let last: Sent | undefined;
    let builtOn: string | undefined;
    for (let sent = 0; ; sent++) {
      const loaded = await table.load();
      const { answer: head } = icebergAppendStep<{ committed: true } | { committed: false; manifestList: string | null; state: string }>(wasm, { op: "head", ...step }, [loaded]);
      if (head.committed) return appended;
      if (last?.kind === "rejected" && head.state === builtOn) throw last.error;
      if (sent === COMMIT_TRIES) break;
      builtOn = head.state;
      if (sent > 0) await new Promise((resolve) => setTimeout(resolve, 100 * 2 ** sent * Math.random()));
      const read = metadataReader(ctx.env, table.catalog);
      const base = head.manifestList ? await read({ path: head.manifestList }) : new Uint8Array();
      // Named for this try alone: it holds only on the head it was made for.
      const manifestList = `${targetPaths(append).metadata}/snap-${append.snapshotId}-${attempt}-${crypto.randomUUID()}.avro`;
      const { answer, file } = icebergAppendStep<{ request: string }>(
        wasm,
        { op: "commit", ...step, added, manifestList, nowMs: Date.now(), jobId },
        [loaded, base],
      );
      await putNew(ctx.env, append, manifestList, file);
      last = await postCommit(table, answer.request);
      if (last.kind === "committed") return appended;
    }
    throw new WcolError(
      "retryable",
      last?.kind === "unanswered" ? `a commit went unanswered (${last.why}), the last of ${COMMIT_TRIES}` : `other writers committed first ${COMMIT_TRIES} times`,
    );
  } catch (error) {
    const message = messageOf(error);
    // Whatever failed, a commit sent before it may have applied, or yet apply.
    throw new WcolError(classOf(error), `appending snapshot ${append.snapshotId}: ${message}; if the table has that snapshot, it has the job's rows`);
  }
}
