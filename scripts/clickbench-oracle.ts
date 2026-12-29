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
  const order = outerOrder(sql);
  let oracle = duckSql(sql).replace(/\bapprox_count_distinct\s*\(\s*([^)]+?)\s*\)/gi, "count(DISTINCT $1)");
  // ORDER BY ALL has every output column as its keys, so it needs no more of them.
  const byAll = order !== undefined && /^\s*all\b/i.test(order.keys[0]!);
  if (!byAll) oracle = withTieBreak(oracle);
  // An order by estimates is not one DuckDB's exact counts must share, so it is not checked.
  const checkOrder = order !== undefined && estimates.length === 0 && (byAll || ordersRows(sql, order.keys));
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

/** `sql` with what its parentheses and quotes hold blanked, each character in its place: the clauses
 * of the outer query, whatever those nested in it have. */
function outerOnly(sql: string): string {
  let depth = 0;
  return sql.replace(/'[^']*'|"[^"]*"|[()]|[^'"()]+/g, (text) => {
    if (text === ")") depth -= 1;
    const shown = depth === 0 && !/^['"]/.test(text);
    if (text === "(") depth += 1;
    return shown ? text : "_".repeat(text.length);
  });
}

/** The keys of the outer ORDER BY, and where they end, if there is one. */
function outerOrder(sql: string): { keys: string[]; end: number; cut: boolean } | undefined {
  const outer = outerOnly(sql);
  const order = /\border\s+by\s+([\s\S]*?)(\s+(?:limit|offset)\b|\s*;|\s*$)/i.exec(outer);
  if (!order) return undefined;
  const end = order.index + order[0].length - order[2]!.length;
  return { keys: listed(sql, outer, end - order[1]!.length, end), end, cut: /limit|offset/i.test(order[2]!) };
}

/** Whether the outer ORDER BY, of `keys`, leaves its rows one order. Rows tied on a key that is no
 * output column may come in any, so each key is one: an ordinal, alias or item, or any column where
 * a `*` is one. Or every output column is a key, so that rows still tied are alike. */
function ordersRows(sql: string, keys: readonly string[]): boolean {
  const normal = (text: string) => text.trim().replace(/\s+/g, " ").toLowerCase();
  const outputs = selectList(sql).map((item, index) => {
    const alias = /\s+as\s+(\w+)\s*$/i.exec(item);
    const named = alias ? [normal(alias[1]!), normal(item.slice(0, alias.index))] : [normal(item)];
    return [String(index + 1), ...named];
  });
  const names = outputs.flat();
  const all = names.some((name) => /^(\w+\.)?\*$/.test(name));
  const by = keys.map((key) => normal(key.replace(/(\s+(asc|desc))?(\s+nulls\s+(first|last))?\s*$/i, "")));
  return (
    by.every((key) => /^\d+$/.test(key) || names.includes(key) || (all && /^[\w.]+$/.test(key))) ||
    (outputs.length > 0 && outputs.every((output) => output.some((name) => by.includes(name))))
  );
}

/** `sql`, its outer ORDER BY with every output column (`1, 2, …, n`) after its keys, where a LIMIT
 * or OFFSET follows it. */
export function withTieBreak(sql: string): string {
  const order = outerOrder(sql);
  if (!order?.cut) return sql;
  const positions = selectList(sql).map((_, index) => index + 1);
  return `${sql.slice(0, order.end)}, ${positions.join(", ")}${sql.slice(order.end)}`;
}

/** The items of the outer SELECT list, or of the first row of a VALUES. A UNION's are its first
 * operand's. */
function selectList(sql: string): string[] {
  const outer = outerOnly(sql);
  const list = /\bselect(\s+distinct)?\b/i.exec(outer);
  if (!list) {
    const inner = /^\s*(?:values\s*)?\((_*)\)/i.exec(outer);
    if (!inner) return [];
    const at = inner[0].length - 1 - inner[1]!.length;
    const text = sql.slice(at, at + inner[1]!.length);
    return /^\s*\(/.test(outer) ? selectList(text) : listed(text, outerOnly(text), 0, text.length);
  }
  const start = list.index + list[0].length;
  // Its FROM ends it, or without one, whatever follows.
  const end = /\s(from|where|union|intersect|except|order|limit|offset)\s/i.exec(outer.slice(start));
  return listed(sql, outer, start, end ? start + end.index : sql.length);
}

/** The comma-separated items of `sql` from `start` to `end`, where `outer` has their commas. */
function listed(sql: string, outer: string, start: number, end: number): string[] {
  const items: string[] = [];
  let from = start;
  for (let at = start; at < end; at++) {
    if (outer[at] !== ",") continue;
    items.push(sql.slice(from, at));
    from = at + 1;
  }
  return [...items, sql.slice(from, end)];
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
