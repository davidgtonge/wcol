/** The Benchmarks page's data: the newest CI run in docs/results, its chart and its table. */

import fs from "node:fs";
import path from "node:path";

export type BenchRow = {
  readonly query: string;
  readonly wcolMs: number;
  readonly duckdbMs: number;
  /** WCOL's time over DuckDB's, 10 ms added to both, as ClickBench does. */
  readonly ratio: number;
  readonly matched: boolean;
};

/** One bench.yml run on one CPU architecture. */
export type BenchRun = {
  readonly file: string;
  readonly run: string;
  readonly commit: string;
  readonly cpu: string;
  readonly rows: readonly BenchRow[];
};

/** The columns this page reads; bench-csv.ts writes them. */
type Column = "run" | "commit" | "arch" | "machine" | "query" | "wcol_ms" | "duckdb_ms" | "wcol_answer";

export function parseCsv<Name extends string>(text: string): Record<Name, string>[] {
  const cells = (line: string) => [...line.matchAll(/(?:^|,)(?:"([^"]*)"|([^,]*))/g)].map((m) => m[1] ?? m[2] ?? "");
  const [header = "", ...lines] = text.trim().split("\n");
  const names = cells(header);
  return lines.map((line) => {
    const values = cells(line);
    return Object.fromEntries(names.map((name, i) => [name, values[i]])) as Record<Name, string>;
  });
}

function runOf(file: string, arch: string, all: readonly Record<Column, string>[]): BenchRun {
  const rows = all.filter((row) => row.arch === arch);
  const first = rows[0];
  if (!first) throw new Error(`no ${arch} rows in ${file}`);
  return {
    file,
    run: first.run,
    commit: first.commit,
    cpu: first.machine.split(", ")[1] ?? first.machine,
    rows: rows.map((row) => {
      const [wcolMs, duckdbMs] = [Number(row.wcol_ms), Number(row.duckdb_ms)];
      return { query: row.query, wcolMs, duckdbMs, ratio: (wcolMs + 10) / (duckdbMs + 10), matched: row.wcol_answer === "match" };
    }),
  };
}

/** The newest run in `dir`: GitHub's run ids grow with time. */
export function latestRun(dir: string): { x86: BenchRun; arm: BenchRun } {
  const newest = fs
    .readdirSync(dir)
    .filter((file) => /^ci-full-hits-\w+\.csv$/.test(file))
    .map((file) => ({ file, rows: parseCsv<Column>(fs.readFileSync(path.join(dir, file), "utf8")) }))
    .sort((a, b) => Number(b.rows[0]?.run) - Number(a.rows[0]?.run))[0];
  if (!newest) throw new Error(`no ci-full-hits-*.csv in ${dir}`);
  return { x86: runOf(newest.file, "x86-64", newest.rows), arm: runOf(newest.file, "arm64", newest.rows) };
}

export function geomean(rows: readonly BenchRow[]): number {
  return Math.exp(rows.reduce((sum, row) => sum + Math.log(row.ratio), 0) / rows.length);
}

export function totalSeconds(run: BenchRun, engine: "wcolMs" | "duckdbMs"): string {
  return `${(run.rows.reduce((sum, row) => sum + row[engine], 0) / 1000).toFixed(1)} s`;
}

/** Each query's ratio on a log scale: a filled dot for x86-64, a hollow one for arm64. */
export function ratioChart(x86: BenchRun, arm: BenchRun): string {
  // Drawn at a phone's width, and scaled up from there.
  const [width, left, top, rowHeight] = [350, 34, 20, 12.5];
  const bottom = top + x86.rows.length * rowHeight;
  const [low, high] = [Math.log(0.025), Math.log(2.3)];
  const x = (ratio: number) => (left + ((Math.log(ratio) - low) / (high - low)) * (width - left)).toFixed(1);
  const grid = [0.05, 0.1, 0.25, 0.5, 1, 2].map(
    (tick) =>
      `<line class="${tick === 1 ? "one" : "grid"}" x1="${x(tick)}" x2="${x(tick)}" y1="${top}" y2="${bottom}"/><text x="${x(tick)}" y="${top - 7}" text-anchor="middle">${tick}×</text>`,
  );
  const rows = x86.rows.map((row, i) => {
    const y = top + (i + 0.5) * rowHeight;
    const other = arm.rows[i];
    if (other?.query !== row.query) throw new Error(`${row.query} is missing on arm64`);
    const dot = (ratio: number, arch: string) => `<circle class="${arch} ${ratio < 1 ? "win" : "loss"}" cx="${x(ratio)}" cy="${y}" r="3"/>`;
    return `<text x="${left - 8}" y="${y + 3.5}" text-anchor="end">${row.query}</text>${dot(row.ratio, "x86")}${dot(other.ratio, "arm")}`;
  });
  return `<svg class="chart" viewBox="0 0 ${width} ${bottom + 4}" role="img" aria-label="WCOL's time over DuckDB's for each of the ${x86.rows.length} queries">
${[...grid, ...rows].join("\n")}
</svg>`;
}

export function timingsTable(x86: BenchRun, arm: BenchRun): string {
  const cells = (row: BenchRow | undefined) =>
    row ? `<td>${row.wcolMs.toFixed(1)}</td><td>${row.duckdbMs.toFixed(0)}</td><td>${row.ratio.toFixed(2)}</td>` : "";
  return `<table>
<thead><tr><th>Query</th><th>x86-64 WCOL</th><th>DuckDB</th><th>Ratio</th><th>arm64 WCOL</th><th>DuckDB</th><th>Ratio</th></tr></thead>
<tbody>
${x86.rows.map((row, i) => `<tr><td>${row.query}</td>${cells(row)}${cells(arm.rows[i])}</tr>`).join("\n")}
</tbody>
</table>`;
}
