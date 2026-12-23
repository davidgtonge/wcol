/**
 * Running `native_bench` (rust/wcol/src/bin/native_bench.rs) for the scripts that compare it
 * with DuckDB: its build, its input and what it reports.
 */
import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { assert, ROOT } from "./harness.ts";

/** The process's memory over the counted run, as the OS counts it (`null` where it does not say). */
export type Process = {
  footprint_start_bytes: number;
  footprint_peak_bytes: number;
  engine_at_footprint_peak_bytes: number;
  resident_start_bytes: number;
  resident_peak_bytes: number;
  reclaimable_at_resident_peak_bytes: number;
};

/** What `native_bench`'s counted run measured. */
export type Counted = {
  peak_bytes: number;
  allocations: number;
  task_open_bytes: number[];
  task_heap_bytes: number[];
  task_held_bytes: number[];
  process: Process | null;
};

/** One query's report, `Run` being what the caller reads of a timed run. */
export type Reported<Run> =
  | { name: string; status: "ok"; plan_ms: number; counted: Counted; runs: Run[]; answer: { rows: unknown[][]; truncated?: boolean } }
  | { name: string; status: "refused" | "plan failed" | "run failed"; why: string };

/** Which of `native_bench`'s runs each of WCOL's fields comes from, for the report. */
export const FIELDS = {
  counted:
    "peak_bytes (engine memory, within what its graphs reserved or the run fails), allocations, task_open_bytes, " +
    "task_heap_bytes and task_held_bytes (each task's most heap, within the floor and grants it held or the run fails), " +
    "and process (footprint and resident as the OS counts them, " +
    "sampled every millisecond; the margin is footprint less engine bytes at the footprint peak): one run before the timed " +
    "ones, counting every allocation",
  timed: "every other field: the fastest of the timed runs, with counting off",
};

/** A DuckDB run on full hits once took the machine: anything near its size needs the user's OK. */
const MAX_FILE_BYTES = 1 << 30;

export function checkBenchFile(file: string): void {
  assert(fs.existsSync(file), `missing ${file}`);
  assert(fs.statSync(file).size <= MAX_FILE_BYTES, `${file} is over 1 GiB: ask before running DuckDB on it`);
}

/** Build `native_bench` for release, and give its path. */
export function buildNativeBench(): string {
  const rust = path.join(ROOT, "rust");
  execFileSync("cargo", ["build", "--release", "-p", "wcol", "--features", "native,alloc-track-native", "--bin", "native_bench"], {
    cwd: rust,
    stdio: "inherit",
  });
  return path.join(process.env.CARGO_TARGET_DIR ?? path.join(rust, "target"), "release/native_bench");
}

/** What `bench`, run with `args`, reports of each of `queries`. */
export function runNativeBench<Run>(bench: string, args: readonly string[], queries: readonly unknown[]): Reported<Run>[] {
  const ran = spawnSync(bench, args, {
    input: queries.map((query) => JSON.stringify(query)).join("\n"),
    maxBuffer: 256 << 20,
    encoding: "utf8",
  });
  assert(ran.status === 0, `native_bench exited ${ran.status}: ${ran.stderr}`);
  return ran.stdout
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line) as Reported<Run>);
}
