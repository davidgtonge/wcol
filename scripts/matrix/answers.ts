/**
 * Each engine's answer as text rows, and its verdict against DuckDB's reference answer.
 * Pure: the runner (`run.ts`) gets the reference (`reference.ts`) and records the verdict.
 *
 * - **WCOL** is checked under the oracle's own rules (`clickbench-oracle.ts`), as CI checks it:
 *   its ties at a LIMIT are broken the oracle's way, so its rows must match in place.
 * - **Other engines** answer ClickBench's text for their own entry, in their own types: dates
 *   as `YYYY-MM-DD`, minutes as timestamps, floats summed in their own order. Their cells are
 *   put in the reference's form first (`canonical`), floats compared to 12 significant
 *   digits. They break ties as they like, so rows tied on the ORDER BY keys compare as a set,
 *   and at the LIMIT (or an OFFSET) any rows with the key there are right (`match_at_tie`). Where the keys are
 *   not output columns, a tie at the LIMIT cannot be told from a wrong row: `unchecked`.
 */
import { orderColumns, rowsMatch, type Oracle } from "../clickbench-oracle.ts";
import type { Correctness, Engine } from "./schema.ts";

/** Rows of CSV as DuckDB's CLI prints them (`.mode csv`, no header). */
export function parseCsv(text: string): string[][] {
  const rows: string[][] = [];
  let row: string[] = [];
  let cell = "";
  let quoted = false;
  for (let at = 0; at < text.length; at++) {
    const char = text[at]!;
    if (quoted) {
      if (char === '"' && text[at + 1] === '"') {
        cell += '"';
        at += 1;
      } else if (char === '"') quoted = false;
      else cell += char;
    } else if (char === '"') quoted = true;
    else if (char === ",") {
      row.push(cell);
      cell = "";
    } else if (char === "\n") {
      row.push(cell);
      rows.push(row);
      row = [];
      cell = "";
    } else if (char !== "\r") cell += char;
  }
  if (cell.length > 0 || row.length > 0) rows.push([...row, cell]);
  return rows;
}

/** Rows of ClickHouse's TabSeparated output: `\N` is NULL, and `\t`, `\n`, `\\` are escaped. */
export function parseTsv(text: string): string[][] {
  const unescape = (cell: string) =>
    cell === "\\N"
      ? "null"
      : cell.replace(/\\(.)/g, (_, char: string) => ({ t: "\t", n: "\n", r: "\r", "0": "\0", "\\": "\\", "'": "'", b: "\b", f: "\f" })[char] ?? char);
  return text
    .split("\n")
    .filter((line, at, lines) => line.length > 0 || at < lines.length - 1)
    .map((line) => line.split("\t").map(unescape));
}

/** A cell in the reference's form: a date as its day number, a timestamp as its seconds since
 * the epoch (UTC), a fraction to 12 significant digits. */
export function canonical(cell: string): string {
  if (/^\d{4}-\d{2}-\d{2}$/.test(cell)) return String(Date.parse(`${cell}T00:00:00Z`) / 86_400_000);
  if (/^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}$/.test(cell)) return String(Date.parse(`${cell.replace(" ", "T")}Z`) / 1000);
  return fraction(cell);
}

const fraction = (cell: string): string => {
  if (!/^-?\d*\.\d+(e[-+]?\d+)?$|^-?\d+(\.\d+)?e[-+]?\d+$/i.test(cell)) return cell;
  const value = Number(cell);
  return Number.isInteger(value) ? String(value) : String(Number(value.toPrecision(12)));
};

const textOf = (rows: readonly string[][]) => rows.map((row) => row.join("\u0000"));

/** Whether two row lists hold the same rows, in any order. */
const sameSet = (ours: string[][], expected: string[][], oracle: Oracle) =>
  rowsMatch(ours, expected, oracle.kind === "answer" ? { ...oracle, ordered: false } : oracle);

/** `rows` cut into runs of equal ORDER BY keys. */
function runsOf(rows: readonly string[][], columns: readonly number[]): string[][][] {
  const runs: string[][][] = [];
  let key: string | undefined;
  for (const row of rows) {
    const next = columns.map((column) => row[column]).join("\u0000");
    if (next !== key) runs.push([]);
    runs[runs.length - 1]!.push(row);
    key = next;
  }
  return runs;
}

/** The verdict on an engine's answer. `sql` is the reference query's text (ClickBench's), which
 * names the ORDER BY keys; `expected` the reference rows for `oracle`. */
export function verdict(engine: Engine, sql: string, oracle: Oracle, ours: string[][], expected: string[][]): Correctness {
  if (engine === "wcol") return rowsMatch(ours, expected, oracle) ? "match" : "differs";
  const mine = ours.map((row) => row.map(canonical));
  const theirs = expected.map((row) => row.map(canonical));
  if (rowsMatch(mine, theirs, oracle)) return "match";
  if (oracle.kind !== "answer" || mine.length !== theirs.length) return "differs";
  const limited = /\blimit\s+\d+/i.test(sql);
  const columns = orderColumns(sql);
  if (columns === null) return limited ? "unchecked" : "differs";
  if (!limited || columns.length === 0) return "differs";
  // Runs of tied keys compare as sets; the last run, at the LIMIT, by its keys alone, and so
  // does the first after an OFFSET, which may cut a run of ties too.
  const cutFirst = /\boffset\s+\d+/i.test(sql);
  const ourRuns = runsOf(mine, columns);
  const theirRuns = runsOf(theirs, columns);
  if (ourRuns.length !== theirRuns.length) return "differs";
  const keysOf = (rows: string[][]) => rows.map((row) => columns.map((column) => row[column]!));
  const last = theirRuns.length - 1;
  const fits = theirRuns.every((run, at) => {
    const our = ourRuns[at]!;
    if (our.length !== run.length) return false;
    return at < last && !(cutFirst && at === 0) ? sameSet(our, run, oracle) : rowsMatch(keysOf(our), keysOf(run), { kind: "answer", sql: "", ordered: false, estimates: [] });
  });
  if (!fits) return "differs";
  return textOf(mine).join("\n") === textOf(theirs).join("\n") ? "match" : "match_at_tie";
}
