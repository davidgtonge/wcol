/**
 * Check each answer of a ClickBench entry's `./query` against DuckDB's, under the ladder's
 * oracle rules (`scripts/clickbench-oracle.ts`).
 *
 *   npx tsx scripts/clickbench-entry/answers.ts <entry dir> [report.jsonl]
 *
 * The entry dir holds `query`, `queries.sql` and `hits.parquet`, as after its benchmark, or a
 * directory of that name with the table in parts. Every query runs through `./query` first, once,
 * its answer taken from its stdout; only then does DuckDB (`@duckdb/node-api`, `ORACLE_MEMORY`,
 * 4GB by default) open the file, so the two never hold memory at once. Fails if any answer is
 * missing or differs. DuckDB on full hits once took a laptop down, so a file over 1 GiB, and one
 * in parts, is only read on CI.
 */
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { expectedSql, oracleFor, rowsMatch } from "../clickbench-oracle.ts";
import { asText, assert, localDuckDb } from "../harness.ts";

type Answer = { rows: unknown[][]; truncated?: boolean };
type Ran = { name: string; sql: string } & ({ answer: Answer } | { why: string });
type Checked = { name: string; status: "match" | "wrong" | "failed"; why?: string };

const MAX_LOCAL_BYTES = 1 << 30;

const [dir, report] = process.argv.slice(2);
assert(dir !== undefined, "usage: answers.ts <entry dir> [report.jsonl]");
const file = path.resolve(dir, "hits.parquet");
const inParts = fs.statSync(file).isDirectory();
assert(
  (!inParts && fs.statSync(file).size <= MAX_LOCAL_BYTES) || process.env.CI === "true",
  `${file} is over 1 GiB or in parts: DuckDB reads it only on CI`,
);

const queries = fs
  .readFileSync(path.join(dir, "queries.sql"), "utf8")
  .split("\n")
  .filter((line) => line.trim().length > 0);

function run(sql: string, at: number): Ran {
  const name = `Q${at}`;
  const start = performance.now();
  const ran = spawnSync("./query", { cwd: dir, input: `${sql}\n`, encoding: "utf8", maxBuffer: 256 << 20 });
  console.log(`${name.padEnd(4)} ran ${((performance.now() - start) / 1000).toFixed(1)} s`);
  if (ran.status !== 0) return { name, sql, why: `exit ${ran.status ?? ran.signal}: ${ran.stderr.trim().slice(-300)}` };
  return { name, sql, answer: JSON.parse(ran.stdout) as Answer };
}

const ran = queries.map(run);
const duck = await localDuckDb(inParts ? `${file}/*.parquet` : file);
const checked: Checked[] = [];
for (const query of ran) {
  if (!("answer" in query)) {
    checked.push({ name: query.name, status: "failed", why: query.why });
    continue;
  }
  const oracle = oracleFor(query.sql.replace(/;\s*$/, ""));
  const ours = asText(query.answer.rows);
  const expected = await duck(expectedSql(oracle, ours));
  const status = !query.answer.truncated && rowsMatch(ours, expected, oracle) ? "match" : "wrong";
  const why = status === "wrong" ? `${JSON.stringify(ours).slice(0, 300)} vs DuckDB ${JSON.stringify(expected).slice(0, 300)}` : undefined;
  checked.push({ name: query.name, status, why });
}

for (const query of checked) console.log(`${query.name.padEnd(4)} ${query.status}${query.why ? `  ${query.why}` : ""}`);
if (report !== undefined) fs.writeFileSync(report, checked.map((query) => JSON.stringify(query)).join("\n") + "\n");
const bad = checked.filter((query) => query.status !== "match");
console.log(`${checked.length - bad.length} of ${checked.length} answers match DuckDB's`);
if (bad.length > 0) process.exit(1);
