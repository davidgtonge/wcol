/**
 * DuckDB's answers to the feature matrix's cases (`tests/fixtures/features/cases.jsonl`), cached
 * beside them in `answers.jsonl` so that its test (`rust/wcol/tests/runtime/feature_matrix.rs`)
 * needs no DuckDB:
 *
 *   npx tsx scripts/feature-matrix-answers.ts
 *
 * Run it after adding or changing a case, or a fixture. A case's file is a view named `hits`, and
 * DuckDB runs its `duckdb` spelling where it has one, else the ClickBench oracle's
 * (`clickbench-oracle.ts`): `approx_count_distinct` counted exactly, a limited ORDER BY's ties
 * broken by every output column, and ClickBench's day numbers and integer seconds. The first line
 * names the DuckDB that answered (`@duckdb/node-api`, as `package-lock.json` pins it). Then each
 * case's answer, one a line, as a WCOL job prints it: booleans as 0 and 1, integers past 2^53 and
 * non-finite floats as strings, DECIMALs as numbers, any other type as DuckDB's text; or the
 * first line of DuckDB's error. With it, how the test compares: in order or as a multiset, the
 * columns that are WCOL's estimates, and whether only the row count is checked.
 *
 * DuckDB reads only files in this repository under 100 MiB: never full hits, which once took
 * the machine.
 */
import fs from "node:fs";
import path from "node:path";
import { DuckDBDecimalValue, DuckDBInstance } from "@duckdb/node-api";
import { oracleFor } from "./clickbench-oracle.ts";
import { assert, ROOT } from "./harness.ts";

type Case = {
  id: string;
  file: string;
  sql: string;
  /** DuckDB's own spelling, run as written. */
  duckdb?: string;
  /** "count": only the row count is checked (an unordered LIMIT has many right answers). */
  check?: "count";
};

type Cell = number | string | null;

const DIR = path.join(ROOT, "tests/fixtures/features");
const MAX_FILE_BYTES = 100 << 20;
const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);

/** `value` as a WCOL job prints it. */
function printed(value: unknown): Cell {
  if (value === null) return null;
  if (typeof value === "boolean") return value ? 1 : 0;
  if (typeof value === "bigint") return value <= MAX_SAFE && value >= -MAX_SAFE ? Number(value) : String(value);
  if (typeof value === "number") {
    if (Number.isNaN(value)) return "NaN";
    if (!Number.isFinite(value)) return value > 0 ? "Infinity" : "-Infinity";
    return value;
  }
  if (value instanceof DuckDBDecimalValue) return Number(value.toString());
  return String(value);
}

/** The repository file `file` names, checked small enough for DuckDB. */
function fixture(file: string): string {
  const full = path.resolve(ROOT, file);
  assert(full.startsWith(ROOT + path.sep), `${file} is outside the repository`);
  assert(fs.statSync(full).size <= MAX_FILE_BYTES, `${file} is over 100 MiB: DuckDB runs only on small files`);
  return full;
}

const cases = fs
  .readFileSync(path.join(DIR, "cases.jsonl"), "utf8")
  .split("\n")
  .filter((line) => line.length > 0)
  .map((line) => JSON.parse(line) as Case);
const duck = await (await DuckDBInstance.create(":memory:")).connect();
await duck.run("SET memory_limit='2GB'");
await duck.run("SET threads=2");
// WCOL's date functions are UTC; DuckDB's TIMESTAMPTZ functions follow this setting.
await duck.run("SET TimeZone='UTC'");
const version = String((await duck.runAndReadAll("SELECT version()")).getRows()[0]![0]);

const lines = [JSON.stringify({ duckdb: version })];
for (const c of cases) {
  const file = fixture(c.file).replaceAll("'", "''");
  await duck.run(`CREATE OR REPLACE VIEW hits AS SELECT * FROM read_parquet('${file}')`);
  // A grouped LIMIT without ORDER BY has no one answer (the oracle checks it by members, or
  // refuses one whose keys are not output columns): only its row count is checked.
  const oracle = (() => {
    try {
      return oracleFor(c.sql);
    } catch {
      return undefined;
    }
  })();
  const answer = oracle?.kind === "answer" ? oracle : undefined;
  const sql = c.duckdb ?? answer?.sql ?? c.sql;
  const check = c.check ?? (answer ? undefined : "count");
  try {
    const rows = (await duck.runAndReadAll(sql)).getRows().map((row) => row.map(printed));
    const ordered = answer?.ordered || undefined;
    const estimates = answer && answer.estimates.length > 0 ? answer.estimates : undefined;
    lines.push(JSON.stringify({ id: c.id, ordered, estimates, check, rows }));
  } catch (err) {
    const message = String((err as Error).message ?? err).replaceAll(ROOT + path.sep, "");
    const error = message.split("\n")[0]!.slice(0, 300);
    lines.push(JSON.stringify({ id: c.id, error }));
  }
}
fs.writeFileSync(path.join(DIR, "answers.jsonl"), lines.join("\n") + "\n");
console.log(`${cases.length} answers from DuckDB ${version}`);
