/**
 * Instructions of the 43 ClickBench queries on the 500k sample in several `native_bench` builds,
 * counted as the speed gate counts them (`scripts/speed-gate.ts`): one thread, one scan.
 *
 *   node scripts/startup-lab/instructions43.ts <bench>...
 */
import { spawn } from "node:child_process";
import os from "node:os";
import { clickbenchQueries } from "../clickbench-catalog.ts";
import { ROOT } from "../harness.ts";

const benches = process.argv.slice(2);
const valgrind = ["--tool=cachegrind", "--cache-sim=no", "--vex-guest-chase=no", "--cachegrind-out-file=/dev/null"];
const queries = clickbenchQueries(ROOT);

const count = (bench: string, query: { name: string; sql: string }) =>
  new Promise<number>((resolve, reject) => {
    const args = [...valgrind, bench, `${ROOT}/data/hits_subset_500k.parquet`, "--runs", "1", "--nodes", "1"];
    const child = spawn("valgrind", args, { stdio: ["pipe", "pipe", "pipe"] });
    let stderr = "";
    let stdout = "";
    child.stdout.on("data", (chunk) => (stdout += chunk));
    child.stderr.on("data", (chunk) => (stderr += chunk));
    child.on("close", (code) => {
      const refs = /I\s+refs:\s+([\d,]+)/.exec(stderr)?.[1];
      if (code !== 0 || refs === undefined || !stdout.includes('"status":"ok"')) reject(new Error(`${query.name}: ${code} ${stdout.slice(0, 200)} ${stderr.slice(-400)}`));
      else resolve(Number(refs.replaceAll(",", "")));
    });
    child.stdin.end(JSON.stringify({ name: query.name, sql: query.sql }));
  });

const jobs = queries.flatMap((query) => benches.map((bench) => ({ query, bench })));
const counts = new Map<string, number>();
const next = async (): Promise<void> => {
  const job = jobs.shift();
  if (job === undefined) return;
  counts.set(`${job.query.name} ${job.bench}`, await count(job.bench, job.query));
  return next();
};
await Promise.all(Array.from({ length: os.cpus().length }, next));

const totals = benches.map(() => 0);
for (const { name } of queries) {
  const row = benches.map((bench) => counts.get(`${name} ${bench}`) ?? Number.NaN);
  row.forEach((n, i) => (totals[i] = (totals[i] ?? 0) + n));
  const change = row.map((n) => `${(((n - (row[0] ?? n)) / (row[0] ?? n)) * 100).toFixed(3)}%`);
  console.log([name, ...row.map((n, i) => `${n} (${change[i]})`)].join("\t"));
}
console.log(["all", ...totals.map((n) => `${n} (${(((n - (totals[0] ?? n)) / (totals[0] ?? n)) * 100).toFixed(4)}%)`)].join("\t"));
