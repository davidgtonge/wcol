/**
 * Hash reducer counts against the planner's default (`docs/native-host.md` stage 4).
 *
 *   npm run bench:partitions -- file.parquet
 *
 * Env: `COUNTS` (`4,8,16,32,64`), `THREADS` (4), `MEMORY` (bytes, 2 GiB), `RUNS` (3),
 * `ONLY` (the aggregation queries that plan hash reducers: Q4, Q5, Q8 to Q16, Q30 to Q33),
 * `BENCH` (another `native_bench` to run instead of building this tree's; a first timed run
 * that reports `probe` samples has them kept in the report), `TARGET` (`planned`: each count
 * keeps the planner's group target per reducer, 16 MiB; `split`: each count's reducers share
 * the budget, `targetGroupBytes` the budget over the count).
 *
 * For each query, the planner's default and then each count (`{"hashReducers": N}`) run in
 * turn, each in its own `native_bench` process on `THREADS` workers and as many scans, under
 * the `MEMORY` budget: one counted run for the engine's peak, then `RUNS` timed runs with
 * counting off. Each process holds the shared bench lock (`flock`), so no two timed runs
 * overlap, and starts only if the one-minute load is under 3 once it holds the lock (else it
 * lets the lock go and waits). `/usr/bin/time -l` gives its peak resident memory and
 * footprint, and a watchdog kills it past 6 GiB resident or under 20 GiB of free disk. Every
 * count's answer is checked against the default's. The report goes to `data/native-partitions/`.
 */
import { execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { clickbenchQueries } from "./clickbench-catalog.ts";
import { assert, ROOT } from "./harness.ts";

const LOCK = "/Users/addmaple/sites/dtonge/wcol-phase6/data/bench.lock";
const MAX_LOAD = 3;
const MAX_RESIDENT = 6 * 2 ** 30;
/** The brief's floor for free disk: spill goes to the temporary directory. */
const MIN_FREE_DISK = 20 * 2 ** 30;
const AGGREGATIONS = "Q4,Q5,Q8,Q9,Q10,Q11,Q12,Q13,Q14,Q15,Q16,Q30,Q31,Q32,Q33";

type Run = {
  ms: number;
  cpu_ms: number;
  spilled_bytes: number;
  grants: number;
  refusals: number;
  granted_bytes: number;
  reserved_peak_bytes: number;
  floor_bytes: number;
  idle_ms: number;
  task_kind: string[];
  pipeline: { reduce: Reduce };
  probe?: number[][];
  probe_ns?: number;
};

/** The reducers' counters, summed: `new_groups` is the distinct groups when nothing spills. */
type Reduce = {
  new_groups: number;
  old_groups: number;
  upsert_ms: number;
  grow_ms: number;
  release_ms: number;
  output_ms: number;
};

type Reported =
  | {
      status: "ok";
      counted: { peak_bytes: number };
      runs: Run[];
      answer: { rows: unknown[][] };
    }
  | { status: string; why: string };

type Cell = {
  query: string;
  reducers: number | "default";
  status: string;
  why?: string;
  planned?: number;
  ms?: number;
  fastest_ms?: number;
  cpu_ms?: number;
  engine_peak_bytes?: number;
  resident_bytes?: number;
  /** Peak `ri_phys_footprint`: resident keeps pages freed across runs in one process. */
  footprint_bytes?: number;
  spilled_bytes?: number;
  grants?: number;
  refusals?: number;
  granted_bytes?: number;
  reserved_peak_bytes?: number;
  floor_bytes?: number;
  idle_ms?: number;
  reduce?: Reduce;
  same_answer?: boolean;
  probe?: number[][];
  probe_ns?: number;
  load: { locked: number; after: number };
};

const file = path.resolve(ROOT, process.argv[2] ?? "");
assert(fs.existsSync(file), "usage: native-partitions.ts file.parquet");
const counts = (process.env.COUNTS ?? "4,8,16,32,64").split(",").map(Number);
const threads = Number(process.env.THREADS ?? 4);
const memory = Number(process.env.MEMORY ?? 2 ** 31);
const runs = Number(process.env.RUNS ?? 3);
const split = (process.env.TARGET ?? "planned") === "split";
assert(
  ["planned", "split"].includes(process.env.TARGET ?? "planned"),
  "TARGET is planned or split",
);
const only = new Set((process.env.ONLY ?? AGGREGATIONS).split(","));
assert(
  counts.every((n) => Number.isInteger(n) && n > 0),
  "COUNTS must be positive integers",
);

const queries = clickbenchQueries(ROOT).filter((query) => only.has(query.name));
queries.sort((a, b) => Number(a.name.slice(1)) - Number(b.name.slice(1)));
assert(queries.length > 0, "no queries selected");

function build(): string {
  const rust = path.join(ROOT, "rust");
  const features = [
    "--features",
    "native,alloc-track-native",
    "--bin",
    "native_bench",
  ];
  execFileSync("cargo", ["build", "--release", "-p", "wcol", ...features], {
    cwd: rust,
    stdio: "inherit",
  });
  return path.join(
    process.env.CARGO_TARGET_DIR ?? path.join(rust, "target"),
    "release/native_bench",
  );
}
const bench = process.env.BENCH ?? build();

const load = () => os.loadavg()[0];
const freeDisk = () => {
  const disk = fs.statfsSync(os.tmpdir());
  return disk.bavail * disk.bsize;
};
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function quiet(): Promise<void> {
  while (load() >= MAX_LOAD) await sleep(15_000);
}

/** Resident bytes of `pid` and every process under it. */
function treeResident(pid: number): number {
  const rows = execFileSync("ps", ["-ax", "-o", "pid=,ppid=,rss="], {
    encoding: "utf8",
  })
    .trim()
    .split("\n")
    .map((line) => line.trim().split(/\s+/).map(Number));
  const tree = new Set([pid]);
  for (let grew = true; grew;) {
    grew = false;
    for (const [child, parent] of rows) {
      if (tree.has(parent) && !tree.has(child)) {
        tree.add(child);
        grew = true;
      }
    }
  }
  return rows
    .filter(([child]) => tree.has(child))
    .reduce((sum, [, , kib]) => sum + kib * 1024, 0);
}

/** Under the lock: print the load, and give the lock back (exit 75) unless it is under 3. */
const GATE = `load=$(sysctl -n vm.loadavg | awk '{print $2}'); echo "locked load $load" >&2
awk -v l="$load" 'BEGIN { exit !(l >= ${MAX_LOAD}) }' && exit 75; exec "$@"`;
const BUSY = 75;

type Ran = {
  reported: Reported | { status: "busy"; why: string };
  resident: number;
  footprint: number;
  locked: number;
};

/** One query in its own process, under the lock: its report line, peak resident and footprint. */
function runOne(
  sql: string,
  name: string,
  hints: string | undefined,
): Promise<Ran> {
  const args = [
    LOCK,
    "/bin/sh",
    "-c",
    GATE,
    "sh",
    "/usr/bin/time",
    "-l",
    bench,
    file,
    "--runs",
    String(runs),
    "--nodes",
    String(threads),
    "--threads",
    String(threads),
    "--memory",
    String(memory),
  ];
  if (hints !== undefined) args.push("--hints", hints);
  return new Promise((resolve, reject) => {
    const child = spawn("flock", args, { stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    let killed = false;
    child.stdout.on("data", (chunk) => (stdout += chunk));
    child.stderr.on("data", (chunk) => (stderr += chunk));
    let why = "";
    const watch = setInterval(() => {
      if (child.pid === undefined) return;
      why =
        treeResident(child.pid) > MAX_RESIDENT
          ? "past 6 GiB resident"
          : freeDisk() < MIN_FREE_DISK
            ? "under 20 GiB free disk"
            : "";
      if (why !== "") {
        killed = true;
        execFileSync("pkill", ["-KILL", "-P", String(child.pid)]);
        child.kill("SIGKILL");
      }
    }, 1000);
    child.on("error", reject);
    child.on("close", (code) => {
      clearInterval(watch);
      const resident = Number(
        /(\d+)\s+maximum resident set size/.exec(stderr)?.[1] ?? 0,
      );
      const footprint = Number(
        /(\d+)\s+peak memory footprint/.exec(stderr)?.[1] ?? 0,
      );
      const locked = Number(
        /locked load ([\d.]+)/.exec(stderr)?.[1] ?? Number.NaN,
      );
      const done = (reported: Ran["reported"]) =>
        resolve({ reported, resident, footprint, locked });
      if (killed) return done({ status: "killed", why });
      if (code === BUSY) return done({ status: "busy", why: `load ${locked}` });
      const line = stdout.trim().split("\n").at(-1);
      if (line === undefined || line === "")
        return done({ status: "crashed", why: stderr.slice(-2000) });
      done(JSON.parse(line) as Reported);
    });
    // A gate that gives the lock back closes stdin unread.
    child.stdin.on("error", () => {});
    child.stdin.end(JSON.stringify({ name, sql }) + "\n");
  });
}

const median = (values: number[]) =>
  [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)];
const sortedRows = (rows: unknown[][]) =>
  rows
    .map((row) => JSON.stringify(row))
    .sort()
    .join("\n");

const cells: Cell[] = [];
for (const query of queries) {
  let expected: string | undefined;
  for (const reducers of ["default" as const, ...counts]) {
    assert(freeDisk() >= MIN_FREE_DISK, "under 20 GiB of free disk: stopped");
    const target =
      split && reducers !== "default"
        ? { targetGroupBytes: Math.floor(memory / reducers) }
        : {};
    const hints =
      reducers === "default"
        ? undefined
        : JSON.stringify({ hashReducers: reducers, ...target });
    let ran: Ran;
    do {
      await quiet();
      ran = await runOne(query.sql, query.name, hints);
    } while (ran.reported.status === "busy");
    const { reported, resident, footprint, locked } = ran;
    const cell: Cell = {
      query: query.name,
      reducers,
      status: reported.status,
      resident_bytes: resident,
      footprint_bytes: footprint,
      load: { locked, after: load() },
    };
    if (reported.status === "ok" && "runs" in reported) {
      const timed = reported.runs;
      const fastest = timed.reduce((best, run) =>
        run.ms < best.ms ? run : best,
      );
      const rows = sortedRows(reported.answer.rows);
      expected ??= rows;
      const {
        new_groups,
        old_groups,
        upsert_ms,
        grow_ms,
        release_ms,
        output_ms,
      } = fastest.pipeline.reduce;
      Object.assign(cell, {
        planned: fastest.task_kind.filter((kind) => kind === "reducer").length,
        ms: median(timed.map((run) => run.ms)),
        fastest_ms: fastest.ms,
        cpu_ms: fastest.cpu_ms,
        engine_peak_bytes: reported.counted.peak_bytes,
        spilled_bytes: fastest.spilled_bytes,
        grants: fastest.grants,
        refusals: fastest.refusals,
        granted_bytes: fastest.granted_bytes,
        reserved_peak_bytes: fastest.reserved_peak_bytes,
        floor_bytes: fastest.floor_bytes,
        idle_ms: fastest.idle_ms,
        reduce: {
          new_groups,
          old_groups,
          upsert_ms,
          grow_ms,
          release_ms,
          output_ms,
        },
        same_answer: rows === expected,
        probe: timed[0].probe,
        probe_ns: timed[0].probe_ns,
      });
    } else if ("why" in reported) {
      cell.why = reported.why.slice(0, 500);
    }
    cells.push(cell);
    const mib = (bytes?: number) => ((bytes ?? 0) / 2 ** 20).toFixed(0);
    console.log(
      [
        query.name.padEnd(4),
        String(reducers).padStart(7),
        cell.status === "ok"
          ? `${String(cell.planned).padStart(4)} reducers ${cell.ms?.toFixed(0).padStart(7)} ms` +
            ` engine ${mib(cell.engine_peak_bytes).padStart(5)} footprint ${mib(cell.footprint_bytes).padStart(5)}` +
            ` resident ${mib(cell.resident_bytes).padStart(5)} MiB spill ${mib(cell.spilled_bytes).padStart(6)} MiB` +
            ` floors ${mib(cell.floor_bytes).padStart(5)} MiB grants ${cell.grants}/${cell.refusals} ${mib(cell.granted_bytes)} MiB` +
            `${cell.same_answer ? "" : " ANSWER DIFFERS"}`
          : `${cell.status}: ${cell.why ?? ""}`,
        `load ${locked.toFixed(2)}->${cell.load.after.toFixed(2)}`,
      ].join("  "),
    );
  }
}

const out = path.join(ROOT, "data/native-partitions");
fs.mkdirSync(out, { recursive: true });
const report = path.join(
  out,
  `${split ? "split-" : ""}${path.basename(file, ".parquet")}-${new Date().toISOString().replaceAll(":", "-")}.json`,
);
fs.writeFileSync(
  report,
  JSON.stringify({
    file,
    bench,
    threads,
    memory,
    runs,
    counts,
    target: split ? "split" : "planned",
    cells,
  }),
);
console.log(`report: ${report}`);
