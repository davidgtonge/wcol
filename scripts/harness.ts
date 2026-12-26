/**
 * What the build and the ClickBench runners share: the repository root, assertions, job
 * polling, and DuckDB's rows for the oracle.
 */
import path from "node:path";
import { fileURLToPath } from "node:url";
import type { Miniflare } from "miniflare";

export const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

export function assert(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message);
}

export type HashSchedule = { openedEdges?: number };

/** One stage of a job's timeline (`timing.json`), in ms from the job's first span. */
export type StageSummary = { stage: string; count: number; failed: number; fromMs: number; toMs: number; totalMs: number; maxMs: number };

/** What `POST /jobs` and `GET /jobs/:id` answer, as far as the runners read it. */
export type JobRecord = {
  jobId?: string;
  state?: string;
  error?: string;
  errorClass?: string;
  executionAttempt?: number;
  nodeCount?: number;
  rows?: unknown[][];
  truncated?: boolean;
  result?: { rows?: unknown[][]; truncated?: boolean };
  outputObjects?: number;
  outputBytes?: number;
  /** When the job was recorded (after planning) and last updated (its end, once it has ended). */
  createdAt?: number;
  updatedAt?: number;
  reducerRuntime?: string;
  /** The attempt whose `timing.json` the `schedule` and `stages` are of: not always the job's last. */
  timingAttempt?: number;
  schedule?: HashSchedule;
  stages?: StageSummary[];
};

/** `POST /jobs` on local Workers. An answer that is not JSON is the record's error. */
export async function postJob(mf: Miniflare, body: unknown): Promise<{ status: number; body: JobRecord }> {
  const response = await mf.dispatchFetch("http://wcol.local/jobs", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  const text = await response.text();
  let parsed: JobRecord = {};
  try {
    parsed = JSON.parse(text) as JobRecord;
  } catch {
    parsed = { error: text.slice(0, 800) };
  }
  return { status: response.status, body: parsed };
}

export type GetJob = (jobId: string) => Promise<JobRecord>;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** Poll until the job completes or fails; throws once `timeoutMs` passes first. */
export async function waitForJob(get: GetJob, jobId: string, timeoutMs: number, pollMs = 400): Promise<JobRecord> {
  const started = Date.now();
  for (;;) {
    const record = await get(jobId);
    if (record.state === "completed" || record.state === "failed") return record;
    if (Date.now() - started > timeoutMs) throw new Error(`job ${jobId} timed out in ${record.state ?? "unknown"}`);
    await sleep(pollMs);
  }
}

/**
 * `timing.json` is written in the background after each attempt ends: poll briefly for the
 * record with the stages (and a hash job's schedule) of the attempt the job ended on, not of
 * one that failed before it. At the deadline, the record as it is.
 */
export async function timedRecord(get: GetJob, jobId: string, pollMs: number, waitMs = 5_000): Promise<JobRecord> {
  const deadline = Date.now() + waitMs;
  for (;;) {
    const record = await get(jobId);
    if ((record.stages && record.timingAttempt === record.executionAttempt) || Date.now() > deadline) return record;
    await sleep(pollMs);
  }
}

export const jobRows = (record: JobRecord): unknown[][] => record.rows ?? record.result?.rows ?? [];

/** Only a grouped or distinct query hash-partitions; an ungrouped approx sketch does not. */
export function hashPartitions(sql: string): boolean {
  return /\bgroup\s+by\b/i.test(sql) || /count\s*\(\s*distinct\b/i.test(sql);
}

/** Cells as the oracle compares them. */
export function asText(rows: readonly unknown[][]): string[][] {
  return rows.map((row) => row.map((value) => (value === null ? "null" : String(value))));
}

/**
 * DuckDB over one local Parquet file as `hits`. Capped: an uncapped DuckDB oracle on full
 * hits once exhausted the machine. `threads` fixes its thread count, as a benchmark does. It
 * keeps the file's Parquet metadata between queries, as WCOL's native hosts keep its footer, and
 * reads text that a file does not mark as such, as ClickBench's `hits` in parts does not, as text.
 */
export async function localDuckDb(file: string, threads?: number): Promise<(sql: string) => Promise<string[][]>> {
  const { DuckDBInstance } = await import("@duckdb/node-api");
  const duck = await (await DuckDBInstance.create(":memory:")).connect();
  await duck.run(`SET memory_limit='${process.env.ORACLE_MEMORY ?? "4GB"}'`);
  if (threads !== undefined) await duck.run(`SET threads=${threads}`);
  await duck.run("SET parquet_metadata_cache=true");
  await duck.run("SET binary_as_string=true");
  await duck.run(`CREATE VIEW hits AS SELECT * FROM read_parquet('${file.replaceAll("'", "''")}')`);
  return async (sql) => asText((await duck.runAndReadAll(sql)).getRows() as unknown[][]);
}
