/**
 * How the ladder checks a ClickBench answer against DuckDB. A query's oracle is DuckDB SQL
 * that has one right answer to compare with ours:
 *
 * - `approx_count_distinct` is computed exactly, and our estimate may be off by `tolerance`.
 *   The two engines' sketches differ, so comparing estimate with estimate checks nothing.
 * - A query with no `ORDER BY` has no row order, so rows compare as a multiset.
 * - A top-k with ties at the cut has many right answers. At a LIMIT, WCOL orders rows by the
 *   query's ORDER BY keys, then by every output column in select order, ascending with NULLs
 *   last (`break_ties_at_limit` in the planner). The oracle appends the same columns,
 *   `, 1, 2, …, n`, which DuckDB orders the same way. A late read (a wide `SELECT … ORDER BY
 *   … LIMIT k`, `late_rows.rs`) still picks its rows by the ORDER BY keys alone.
 * - `EventDate` is stored as days since 1970-01-01 (UINT16), and WCOL compares it with date
 *   literals as day numbers; DuckDB will not cast the literal, so it gets the day number.
 *
 * A grouped `LIMIT` with no `ORDER BY` (Q17) has no one right answer: any `limit` groups are.
 * Its oracle checks ours as members instead: `limit` distinct groups, each with DuckDB's values
 * for its keys. The SQL that checks them names our keys (`expectedSql`), so it cannot be
 * computed ahead of our answer, nor cached: on full hits such a query goes unchecked.
 */

export type Oracle =
  | {
      readonly kind: "answer";
      readonly sql: string;
      readonly ordered: boolean;
      /** Output columns that are our estimates, allowed `APPROX_TOLERANCE` relative error. */
      readonly estimates: readonly number[];
    }
  | {
      readonly kind: "members";
      /** The query without its LIMIT: every group, which is never run whole. */
      readonly grouped: string;
      readonly limit: number;
      /** Each group key: its DuckDB expression, and its output column. */
      readonly keys: readonly { readonly sql: string; readonly at: number }[];
    };

const APPROX_TOLERANCE = 0.05;
const APPROX_SLACK = 2;

export function oracleFor(sql: string): Oracle {
  const limit = /\blimit\s+(\d+)\s*;?\s*$/i.exec(sql);
  if (limit && !/\border\s+by\b/i.test(sql) && /\bgroup\s+by\b/i.test(sql)) {
    return membersOf(sql, Number(limit[1]));
  }
  const estimates = selectList(sql).flatMap((item, index) => (/\bapprox_count_distinct\s*\(/i.test(item) ? [index] : []));
  const ordered = /\border\s+by\b/i.test(sql);
  let oracle = duckSql(sql).replace(/\bapprox_count_distinct\s*\(\s*([^)]+?)\s*\)/gi, "count(DISTINCT $1)");
  // ORDER BY ALL has every output column as its keys, so it needs no more of them.
  const byAll = /\border\s+by\s+all\b[^()]*$/i.test(sql);
  if (ordered && !byAll && /\blimit\b/i.test(oracle)) oracle = withTieBreak(oracle);
  // An order by estimates is not one DuckDB's exact counts must share, and rows tied on a
  // key that is not an output column may come in any order, so neither is checked in place.
  const checkOrder = ordered && estimates.length === 0 && (byAll || orderKeysSelected(sql));
  return { kind: "answer", sql: oracle, ordered: checkOrder, estimates };
}

/** The members oracle of `sql`, a grouped query with `LIMIT limit` and no ORDER BY. Each GROUP
 * BY key must be an output column, by its select item or its ordinal. */
function membersOf(sql: string, limit: number): Oracle {
  const items = selectList(sql).map((item) => item.trim());
  const group = /\bgroup\s+by\s+([\s\S]*?)\s+limit\b/i.exec(sql);
  if (!group) throw new Error(`no GROUP BY before the LIMIT of ${sql}`);
  const keys = group[1]!.split(",").map((key) => {
    const text = key.trim();
    const at = /^\d+$/.test(text) ? Number(text) - 1 : items.findIndex((item) => item.toLowerCase() === text.toLowerCase());
    if (at < 0 || at >= items.length) throw new Error(`group key ${text} is not an output column of ${sql}`);
    return { sql: items[at]!, at };
  });
  const grouped = duckSql(sql).replace(/\s+limit\s+\d+\s*;?\s*$/i, "");
  return { kind: "members", grouped, limit, keys };
}

/** The DuckDB SQL whose rows ours must match: the oracle's own, or, for members, the groups our
 * rows name, by their keys' text (`null` as NULL). */
export function expectedSql(oracle: Oracle, ours: readonly string[][]): string {
  if (oracle.kind === "answer") return oracle.sql;
  if (ours.length === 0) return `SELECT * FROM (${oracle.grouped}) LIMIT 0`;
  const literal = (cell: string) => (cell === "null" ? "NULL" : `'${cell.replaceAll("'", "''")}'`);
  const names = oracle.keys.map((_, index) => `k${index}`);
  const values = ours.map((row) => `(${oracle.keys.map((key) => literal(row[key.at] ?? "null")).join(", ")})`);
  const on = oracle.keys.map((key, index) => `CAST(${key.sql} AS VARCHAR) IS NOT DISTINCT FROM ours.${names[index]}`);
  const ourKeys = `WITH ours AS (SELECT * FROM (VALUES ${values.join(", ")}) AS t(${names.join(", ")})) `;
  return ourKeys + oracle.grouped.replace(/\bfrom\s+hits\b/i, `FROM hits SEMI JOIN ours ON ${on.join(" AND ")}`);
}

/** `sql` as DuckDB runs it on this file, unchanged otherwise: date literals as day numbers,
 * and ClickBench's `toDateTime` of integer seconds as a UTC timestamp, whose minute WCOL
 * answers as seconds again. ClickBench's own text takes `extract(minute FROM …)` and
 * `DATE_TRUNC('minute', …)` of the seconds themselves, as WCOL does; DuckDB needs the
 * `toDateTime` its entry adds. */
export function duckSql(sql: string): string {
  return sql
    .replace(
      /(EventDate\s*(?:>=|<=|<>|=|<|>)\s*)'(\d{4}-\d{2}-\d{2})'/g,
      (_, head: string, date: string) => `${head}${Date.parse(`${date}T00:00:00Z`) / 86_400_000}`,
    )
    .replace(/\b(extract\(minute FROM |DATE_TRUNC\('minute', )(\w+)\)/gi, "$1toDateTime($2))")
    .replace(/\btoDateTime\((\w+)\)/g, "make_timestamp($1 * 1000000)")
    .replace(
      /\bDATE_TRUNC\('minute', (make_timestamp\(\w+ \* 1000000\))\)/g,
      "CAST(epoch(date_trunc('minute', $1)) AS BIGINT)",
    );
}

/** Whether every top-level ORDER BY key is an output column: an ordinal, alias or item. */
function orderKeysSelected(sql: string): boolean {
  const order = /\border\s+by\s+([\s\S]*?)(?:\s+(?:limit|offset)\b|;|$)/i.exec(sql);
  if (!order) return true;
  const normal = (text: string) => text.trim().replace(/\s+/g, " ").toLowerCase();
  const outputs = selectList(sql).flatMap((item) => {
    const alias = /\s+as\s+(\w+)\s*$/i.exec(item);
    return alias ? [normal(alias[1]!), normal(item.slice(0, alias.index))] : [normal(item)];
  });
  return order[1]!
    .split(",")
    .map((key) => normal(key.replace(/(\s+(asc|desc))?(\s+nulls\s+(first|last))?\s*$/i, "")))
    .every((key) => /^\d+$/.test(key) || outputs.includes(key));
}

/** Append `, 1, 2, …, n` (every output column) to the top-level ORDER BY. */
function withTieBreak(sql: string): string {
  const columns = selectList(sql).length;
  const positions = Array.from({ length: columns }, (_, index) => index + 1).join(", ");
  return sql.replace(/(\border\s+by\s+[\s\S]*?)(\s+(?:limit|offset)\b)/i, `$1, ${positions}$2`);
}

/** What ends a SELECT list: its FROM, or without one, whatever follows. */
const LIST_END = /^\s(from|where|union|intersect|except|order|limit|offset)\s/i;

/** The comma-separated items of the first SELECT list, or of the first row of a VALUES. */
function selectList(sql: string): string[] {
  const list = /\bselect\b|^\s*values\s*\(/i.exec(sql);
  if (!list) return [];
  const body = sql.slice(list.index + list[0].length);
  const items: string[] = [];
  let depth = 0;
  let start = 0;
  let index = 0;
  for (; index < body.length; index++) {
    const char = body[index];
    if (char === "(") depth += 1;
    else if (char === ")") depth -= 1;
    else if (depth === 0 && char === ",") {
      items.push(body.slice(start, index));
      start = index + 1;
    } else if (depth === 0 && LIST_END.test(body.slice(index))) break;
    if (depth < 0) break;
  }
  return [...items, body.slice(start, index)];
}

function cellMatches(ours: string, expected: string, estimate: boolean): boolean {
  if (ours === expected) return true;
  const a = Number(ours);
  const b = Number(expected);
  if (!Number.isFinite(a) || !Number.isFinite(b)) return false;
  // A sketch of a few dozen values can be off by one or two, which is more than 5%.
  return estimate ? Math.abs(a - b) <= Math.max(APPROX_TOLERANCE * Math.abs(b), APPROX_SLACK) : a === b;
}

const byText = (left: string[], right: string[]): number => {
  const a = left.join("\u0000");
  const b = right.join("\u0000");
  return a < b ? -1 : a > b ? 1 : 0;
};

/** Ordered rows compare in place; unordered ones sorted by their exact cells first. Members are
 * `limit` rows, as the table has more groups than that, so a missing or repeated group is a
 * missing row. */
export function rowsMatch(ours: string[][], expected: string[][], oracle: Oracle): boolean {
  if (ours.length !== expected.length) return false;
  if (oracle.kind === "members" && ours.length !== oracle.limit) return false;
  const estimates = oracle.kind === "answer" ? oracle.estimates : [];
  const estimate = (col: number) => estimates.includes(col);
  const exact = (row: string[]) => row.filter((_, col) => !estimate(col));
  const sorted = (rows: string[][]) => [...rows].sort((left, right) => byText(exact(left), exact(right)));
  const ordered = oracle.kind === "answer" && oracle.ordered;
  const [a, b] = ordered ? [ours, expected] : [sorted(ours), sorted(expected)];
  return a.every(
    (row, index) => row.length === b[index]!.length && row.every((cell, col) => cellMatches(cell, b[index]![col]!, estimate(col))),
  );
}
