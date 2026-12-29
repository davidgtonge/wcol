/**
 * DuckDB's answers to the feature matrix's cases (`tests/fixtures/features/cases.jsonl`, then the
 * randomized ClickBench queries of `random-clickbench.jsonl`), cached beside them in
 * `answers.jsonl` so that its test (`rust/wcol/tests/runtime/feature_matrix.rs`) needs no DuckDB:
 *
 *   DUCKDB=/path/to/duckdb npx tsx scripts/feature-matrix-answers.ts
 *
 * `DUCKDB` is DuckDB's command line, `duckdb` if not given, and must be the version ClickBench
 * publishes ([`VERSION`]).
 *
 * Run it after adding or changing a case, or a fixture. A case's file is a view named `hits`, or
 * each of its `tables` one of its own name, and
 * DuckDB runs its `duckdb` spelling where it has one, else the ClickBench oracle's
 * (`clickbench-oracle.ts`): `approx_count_distinct` counted exactly, a limited ORDER BY's ties
 * broken by every output column, and ClickBench's day numbers and integer seconds. The first line
 * names the DuckDB that answered. Then each case's answer, one a line, as a WCOL job prints it:
 * booleans as 0 and 1, integers past 2^53 and non-finite floats as strings, DECIMALs as numbers,
 * any other type as DuckDB's text; or the first line of DuckDB's error. With it, how the test
 * compares: in order or as a multiset, the columns that are WCOL's estimates, and whether only the
 * row count is checked.
 *
 * A randomized ClickBench query (`randomized`) reads `hits` as ClickBench's DuckDB table types it,
 * its times a TIMESTAMP and its day numbers a DATE, and runs as ClickBench's DuckDB translation
 * spells it (its `duckdb`). Its top-level ORDER BY with a LIMIT gains every output column, as WCOL
 * breaks ties at a LIMIT, and is then checked in order; without a LIMIT, as a multiset.
 *
 * DuckDB reads only files in this repository under 100 MiB: never full hits, which once took
 * the machine.
 */
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { asked, cases, FEATURES, type Marks } from "./feature-matrix-cases.ts";
import { assert, ROOT } from "./harness.ts";

type Cell = number | string | null;

const MAX_FILE_BYTES = 100 << 20;
/** The DuckDB whose times ClickBench publishes. */
const VERSION = "v2.0.1";
// WCOL's date functions are UTC; DuckDB's TIMESTAMPTZ functions follow TimeZone.
const SETTINGS = "SET memory_limit='2GB'; SET threads=2; SET TimeZone='UTC';";

/** The cell DuckDB's quote mode prints as `literal`, a SQL literal, as a WCOL job prints it. It
 * prints a FLOAT in fewer digits than the double a WCOL job prints, so a case that outputs one
 * casts it in its `duckdb`. */
function printed(literal: string): Cell {
  if (literal.startsWith("'")) return literal.slice(1, -1).replaceAll("''", "'");
  if (literal === "NULL") return null;
  if (literal === "true" || literal === "false") return literal === "true" ? 1 : 0;
  if (literal === "nan" || literal === "-nan") return "NaN";
  if (literal === "inf" || literal === "-inf") return literal.replace("inf", "Infinity");
  const value = Number(literal);
  assert(!Number.isNaN(value), `DuckDB printed ${literal}, which is no literal`);
  return /^-?\d+$/.test(literal) && !Number.isSafeInteger(value) ? literal : value;
}

/** The rows of `text`, DuckDB's quote mode: a comma between cells and a line a row, but for the
 * commas and lines in a quoted cell. */
function rowsOf(text: string): Cell[][] {
  const rows: Cell[][] = [[]];
  const cell = /('[^']*(?:''[^']*)*'|[^',\n]+)([,\n])/y;
  while (cell.lastIndex < text.length) {
    const at = cell.lastIndex;
    const found = cell.exec(text);
    assert(found, `DuckDB printed no cell at ${text.slice(at, at + 80)}`);
    rows.at(-1)!.push(printed(found[1]!));
    if (found[2] === "\n") rows.push([]);
  }
  return rows.slice(0, -1);
}

/** DuckDB's rows for `sql` after `setup`, or its error's first line. */
function duckdb(setup: string, sql: string): { rows: Cell[][] } | { error: string } {
  const input = [".bail on", ".headers off", ".mode quote", SETTINGS, setup, `${sql};`, ""].join("\n");
  const { status, stdout, stderr, error } = spawnSync(process.env.DUCKDB ?? "duckdb", ["-no-init"], {
    input,
    encoding: "utf8",
    maxBuffer: 1 << 30,
  });
  if (error) throw error;
  if (status === 0) return { rows: rowsOf(stdout) };
  const message = stderr.replaceAll(ROOT + path.sep, "").split("\n")[0]!.slice(0, 300);
  assert(/^\w.* Error: /.test(message), `DuckDB did not run: ${message}`);
  return { error: message };
}

/** The repository file `file` names, checked small enough for DuckDB. */
function fixture(file: string): string {
  const full = path.resolve(ROOT, file);
  assert(full.startsWith(ROOT + path.sep), `${file} is outside the repository`);
  assert(fs.statSync(full).size <= MAX_FILE_BYTES, `${file} is over 100 MiB: DuckDB runs only on small files`);
  return full;
}

/** ClickBench's DuckDB table types its times and days; the sample stores seconds and day numbers. */
const CLICKBENCH_TYPES =
  "* REPLACE (make_timestamp(EventTime * 1000000) AS EventTime, make_timestamp(ClientEventTime * 1000000) AS ClientEventTime, " +
  "make_timestamp(LocalEventTime * 1000000) AS LocalEventTime, DATE '1970-01-01' + EventDate::INTEGER AS EventDate)";

const running = duckdb("", "SELECT version()");
assert("rows" in running && running.rows[0]![0] === VERSION, `the answers are DuckDB ${VERSION}'s, not ${JSON.stringify(running)}`);

const lines = [JSON.stringify({ duckdb: VERSION })];
for (const c of cases()) {
  const columns = c.randomized ? CLICKBENCH_TYPES : "*";
  assert(c.tables || c.file, `${c.id} names no file`);
  const tables = c.tables ?? { hits: [c.file!] };
  const view = Object.entries(tables)
    .map(([name, files]) => {
      const list = files.map((file) => `'${fixture(file).replaceAll("'", "''")}'`).join(", ");
      return `CREATE VIEW ${name} AS SELECT ${columns} FROM read_parquet([${list}]);`;
    })
    .join("\n");
  const { sql, marks } = asked(c);
  lines.push(answerOf(c.id, view, sql, marks));
}

/** DuckDB's rows for `sql` over `view` as an answer line, with how they compare, or its error. */
function answerOf(id: string, view: string, sql: string, marks: Marks): string {
  const answer = duckdb(view, sql);
  return JSON.stringify("rows" in answer ? { id, ...marks, ...answer } : { id, ...answer });
}

fs.writeFileSync(path.join(FEATURES, "answers.jsonl"), lines.join("\n") + "\n");
console.log(`${lines.length - 1} answers from DuckDB ${VERSION}`);
