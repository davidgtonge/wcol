/** The Scaling page: how the engines' times and failures change with memory and cores, from docs/results/scaling-grid.csv. */

import fs from "node:fs";
import { parseCsv } from "./bench.ts";
import { GITHUB, MAIN } from "./pages.ts";

export const ENGINES = ["wcol", "duckdb", "clickhouse"] as const;
export type Engine = (typeof ENGINES)[number];
/** The runner and its method are on a branch of their own, in draft pull request #75. */
const METHOD = `${GITHUB}/blob/f37e657df0ced23344d103f8f59100968a34c10b/docs/matrix.md`;
export const NAME: Readonly<Record<Engine, string>> = { wcol: "WCOL", duckdb: "DuckDB", clickhouse: "ClickHouse" };

type Answer = {
  readonly query: string;
  /** Why the engine gave no answer; `null` if it gave one. */
  readonly failure: string | null;
  /** The faster of the second and third tries. */
  readonly ms: number;
};

/** One engine at one number of cores and one memory limit. */
export type Cell = {
  readonly engine: Engine;
  readonly version: string;
  readonly dates: readonly string[];
  readonly cores: number;
  readonly memoryMib: number;
  /** What the engine was told to use of the limit. */
  readonly budgetMib: number;
  readonly answers: readonly Answer[];
  /** How many of the queries it answered. */
  readonly finished: number;
  /** `null` unless it answered them all. */
  readonly seconds: number | null;
};

export type Grid = { readonly machine: string; readonly cells: readonly Cell[] };

type Column = "date" | "engine" | "version" | "machine" | "cores" | "memory_mib" | "budget_mib" | "query" | "status" | "try2_ms" | "try3_ms";

/** An `incorrect_answer` is an answer all the same: the page names the one there is. */
const FAILURE: Readonly<Record<string, string | null>> = {
  ok: null,
  incorrect_answer: null,
  out_of_memory: "out of memory",
  planning_refusal: "refused: needs more memory",
  timeout: "stopped after 300 s",
  execution_failure: "failed",
};

function answerOf(row: Record<Column, string>): Answer {
  const failure = FAILURE[row.status];
  if (failure === undefined) throw new Error(`${row.query}: unknown status ${row.status}`);
  return { query: row.query, failure, ms: Math.min(Number(row.try2_ms), Number(row.try3_ms)) };
}

export function readGrid(file: string): Grid {
  const rows = parseCsv<Column>(fs.readFileSync(file, "utf8"));
  const cellOf = (row: Record<Column, string>) => `${row.engine} ${row.cores} ${row.memory_mib}`;
  const cells = [...new Set(rows.map(cellOf))].map((cell): Cell => {
    const group = rows.filter((row) => cellOf(row) === cell);
    const { engine, version, cores, memory_mib, budget_mib } = group[0]!;
    const answers = group.map(answerOf);
    const finished = answers.filter((answer) => answer.failure === null).length;
    return {
      engine: engine as Engine,
      version,
      dates: group.map((row) => row.date),
      cores: Number(cores),
      memoryMib: Number(memory_mib),
      budgetMib: Number(budget_mib),
      answers,
      finished,
      seconds: finished === answers.length ? answers.reduce((sum, answer) => sum + answer.ms, 0) / 1000 : null,
    };
  });
  return { machine: rows[0]!.machine, cells };
}

const memoryName = (mib: number) => (mib < 1024 ? `${mib} MiB` : `${mib / 1024} GiB`);
const coresName = (cores: number) => `${cores} core${cores === 1 ? "" : "s"}`;
const distinct = (values: readonly number[]) => [...new Set(values)].sort((a, b) => a - b);
/** A cell's result as text: its total time, or how many queries it finished. */
const resultText = (cell: Cell) => (cell.seconds === null ? `${cell.finished} of ${cell.answers.length}` : `${cell.seconds.toFixed(1)} s`);

/** An engine's mark: each has its own shape as well as its colour. */
function mark(engine: Engine, x: number, y: number, look: "solid" | "hollow"): string {
  const r = 4.5;
  const shape = {
    wcol: `<circle cx="${x}" cy="${y}" r="${r}"`,
    duckdb: `<rect x="${x - r + 0.5}" y="${y - r + 0.5}" width="${2 * r - 1}" height="${2 * r - 1}"`,
    clickhouse: `<path d="M${x} ${y - r - 0.5}L${x + r + 0.5} ${y + r - 0.5}H${x - r - 0.5}Z"`,
  }[engine];
  return `${shape} class="${engine} ${look}"/>`;
}

const legend = `<p class="legend">${ENGINES.map((engine) => `<span><svg viewBox="0 0 24 12" aria-hidden="true"><path class="${engine} line" d="M1 6H23"/>${mark(engine, 12, 6, "solid")}</svg>${NAME[engine]}</span>`).join("")}</p>`;

/** Positions moved apart, as little as will do, until none is closer than `gap` to the next. */
function spread(positions: readonly number[], gap: number): number[] {
  const moved = [...positions];
  const order = moved.map((_, i) => i).sort((a, b) => positions[a]! - positions[b]!);
  for (let pass = 0; pass < 20; pass++) {
    for (let i = 1; i < order.length; i++) {
      const [above, below] = [order[i - 1]!, order[i]!];
      const short = gap - (moved[below]! - moved[above]!);
      if (short <= 0) continue;
      moved[above]! -= short / 2;
      moved[below]! += short / 2;
    }
  }
  return moved;
}

/** Every panel is drawn at a phone's width, in the same units, so that text is one size. */
const WIDTH = 340;

/** What a line chart's horizontal axis shows. */
type Axis = { readonly label: string; readonly of: (cell: Cell) => number; readonly ticks: readonly number[]; readonly tick: (value: number) => string; readonly name: (value: number) => string };

/**
 * Total time against memory or cores, a line an engine. Both axes are on a log scale: a step up is
 * twice the time. A cell without a total is a hollow mark above the plot.
 */
function linePanel(title: string, cells: readonly Cell[], axis: Axis, [least, most]: readonly [number, number]): string {
  const unfinished = cells.filter((cell) => cell.seconds === null);
  const [left, right, top] = [38, WIDTH - 98, unfinished.length === 0 ? 26 : 60];
  const bottom = top + 160;
  const [first, last] = [Math.log2(axis.ticks[0]!), Math.log2(axis.ticks.at(-1)!)];
  const x = (value: number) => Math.round((left + 14 + ((Math.log2(value) - first) / (last - first)) * (right - left - 14)) * 10) / 10;
  const y = (seconds: number) => Math.round((bottom - (Math.log2(seconds / least) / Math.log2(most / least)) * (bottom - top)) * 10) / 10;
  const times = Array.from({ length: 12 }, (_, i) => 5 * 2 ** i).filter((seconds) => seconds >= least && seconds <= most);
  const grid = times.map((seconds) => `<line class="grid" x1="${left}" x2="${right}" y1="${y(seconds)}" y2="${y(seconds)}"/><text x="${left - 6}" y="${y(seconds) + 3.5}" text-anchor="end">${seconds} s</text>`);
  const ticks = axis.ticks.map((value) => `<text x="${x(value)}" y="${bottom + 18}" text-anchor="middle">${axis.tick(value)}</text>`);
  const strip = unfinished.length === 0 ? "" : `<text x="${left}" y="30">Did not finish all ${cells[0]!.answers.length}</text>`;
  const lines = ENGINES.map((engine) => {
    const done = cells.filter((cell) => cell.engine === engine && cell.seconds !== null).sort((a, b) => axis.of(a) - axis.of(b));
    return { engine, points: done.map((cell) => ({ x: x(axis.of(cell)), y: y(cell.seconds!), seconds: cell.seconds! })) };
  }).filter((line) => line.points.length > 0);
  const labels = spread(lines.map((line) => line.points.at(-1)!.y), 14);
  const marks = lines.map(({ engine, points }, i) => {
    const end = points.at(-1)!;
    return `<path class="${engine} line" d="M${points.map((point) => `${point.x} ${point.y}`).join("L")}"/>
${points.map((point) => mark(engine, point.x, point.y, "solid")).join("")}
<text class="end" x="${end.x + 10}" y="${labels[i]! + 3.5}">${NAME[engine]} <tspan>${end.seconds.toFixed(0)} s</tspan></text>`;
  });
  const failed = unfinished.map((cell) => mark(cell.engine, x(axis.of(cell)) + (ENGINES.indexOf(cell.engine) - 1) * 10, 43, "hollow"));
  // Pointing at a column, or tapping it, shows its numbers: styles alone do it (scaling.css).
  const step = (right - left) / axis.ticks.length;
  const readouts = distinct(cells.map(axis.of)).map((value) => {
    const here = ENGINES.flatMap((engine) => cells.filter((cell) => cell.engine === engine && axis.of(cell) === value));
    const [at, boxWidth] = [x(value), 146];
    const boxLeft = at + 10 + boxWidth > WIDTH ? at - 10 - boxWidth : at + 10;
    const rows = here.map((cell, i) => `${mark(cell.engine, boxLeft + 13, top + 36 + i * 17, cell.seconds === null ? "hollow" : "solid")}<text x="${boxLeft + 23}" y="${top + 40 + i * 17}">${NAME[cell.engine]}</text><text class="value" x="${boxLeft + boxWidth - 8}" y="${top + 40 + i * 17}" text-anchor="end">${resultText(cell)}</text>`);
    return `<g class="readout" tabindex="-1" role="img" aria-label="${title}, ${axis.name(value)}: ${here.map((cell) => `${NAME[cell.engine]} ${resultText(cell)}`).join(", ")}">
<rect class="hit" x="${at - step / 2}" y="${top - 26}" width="${step}" height="${bottom - top + 50}"/>
<g class="shown"><line x1="${at}" x2="${at}" y1="${top}" y2="${bottom}"/><rect x="${boxLeft}" y="${top + 4}" width="${boxWidth}" height="${26 + here.length * 17}" rx="4"/><text class="value" x="${boxLeft + 8}" y="${top + 20}">${axis.name(value)}</text>${rows.join("")}</g>
</g>`;
  });
  return `<svg viewBox="0 0 ${WIDTH} ${bottom + 36}" role="group" aria-label="${title}">
<text class="title" x="0" y="11">${title}</text>
${[strip, ...grid, ...ticks, ...marks, ...failed].join("\n")}
<text x="${left}" y="${bottom + 34}">${axis.label}</text>
${readouts.join("\n")}
</svg>`;
}

/** Which queries each engine finished, at the memory limits where one of them did not finish all. */
function finishedPanel(cores: number, limits: readonly number[], cells: readonly Cell[]): string {
  const [left, right, top] = [66, WIDTH - 26, 38];
  const count = cells[0]!.answers.length;
  const step = (right - left) / count;
  const groupHeight = 72;
  const title = coresName(cores);
  const ticks = [0, 10, 20, 30, 40].map((query) => `<text x="${left + (query + 0.5) * step}" y="${top - 8}" text-anchor="middle">Q${query}</text>`);
  const groups = limits.map((memoryMib, g) => {
    const y = top + g * groupHeight;
    const here = ENGINES.flatMap((engine) => cells.filter((cell) => cell.engine === engine && cell.memoryMib === memoryMib));
    if (here.length === 0) return `<text x="0" y="${y + 13}">${memoryName(memoryMib)}: not measured</text>`;
    const rows = here.map((cell, i) => {
      const rowY = y + 20 + i * 15;
      const marks = cell.answers.map((answer, q) => {
        const at = `x="${(left + q * step + 0.6).toFixed(1)}" y="${rowY}" width="${(step - 1.2).toFixed(1)}" height="10"`;
        return answer.failure === null ? `<rect class="${cell.engine} solid" ${at}/>` : `<rect class="missing" ${at}><title>${answer.query}: ${answer.failure}</title></rect>`;
      });
      return `<text x="0" y="${rowY + 9}">${NAME[cell.engine]}</text>${marks.join("")}<text class="value" x="${WIDTH}" y="${rowY + 9}" text-anchor="end">${cell.finished}</text>`;
    });
    return `<text class="limit" x="0" y="${y + 13}">${memoryName(memoryMib)}</text>${rows.join("\n")}`;
  });
  const label = cells.map((cell) => `${memoryName(cell.memoryMib)}, ${NAME[cell.engine]}: ${cell.finished} of ${count}`).join("; ");
  return `<svg viewBox="0 0 ${WIDTH} ${top + limits.length * groupHeight}" role="img" aria-label="Queries finished with ${title}. ${label}">
<text class="title" x="0" y="11">${title}</text>
${[...ticks, ...groups].join("\n")}
</svg>`;
}

/** Queries in order, runs of them shortened: "Q4, Q8 to Q11". */
function shortened(queries: readonly string[]): string {
  const runs: number[][] = [];
  for (const query of queries.map((name) => Number(name.slice(1)))) {
    if (runs.at(-1)?.at(-1) === query - 1) runs.at(-1)!.push(query);
    else runs.push([query]);
  }
  return runs.flatMap((run) => (run.length > 2 ? [`Q${run[0]} to Q${run.at(-1)}`] : run.map((query) => `Q${query}`))).join(", ");
}

const table = (head: readonly string[], rows: readonly (readonly string[])[]) =>
  `<div class="scroll"><table>
<thead><tr>${head.map((cell) => `<th>${cell}</th>`).join("")}</tr></thead>
<tbody>
${rows.map((row) => `<tr>${row.map((cell) => `<td>${cell}</td>`).join("")}</tr>`).join("\n")}
</tbody>
</table></div>`;

/** The queries `slow` lost most time on to `fast`, together at least four fifths of the time between their totals. */
function costliest(slow: Cell, fast: Cell): { readonly queries: readonly string[]; readonly seconds: number } {
  const lost = slow.answers.map((answer, i) => ({ query: answer.query, seconds: (answer.ms - fast.answers[i]!.ms) / 1000 })).sort((a, b) => b.seconds - a.seconds);
  const enough = 0.8 * (slow.seconds! - fast.seconds!);
  let seconds = 0;
  const queries: string[] = [];
  for (const one of lost) {
    if (seconds >= enough) break;
    seconds += one.seconds;
    queries.push(one.query);
  }
  return { queries, seconds };
}

const fasterOn = (one: Cell, other: Cell) => one.answers.filter((answer, i) => answer.ms < other.answers[i]!.ms).length;
const listed = (items: readonly string[]) => (items.length < 2 ? items.join() : `${items.slice(0, -1).join(", ")} and ${items.at(-1)}`);
const versionOf = (cells: readonly Cell[], engine: Engine) => cells.find((cell) => cell.engine === engine)!.version;

/** The days the cells were measured, such as "20 and 21 December". */
export function daysOf(cells: readonly Cell[]): string {
  const days = [...new Set(cells.flatMap((cell) => cell.dates))].sort().map((date) => new Date(date).toLocaleDateString("en-GB", { day: "numeric", month: "long", timeZone: "UTC" }));
  const month = days[0]!.split(" ")[1]!;
  return days.every((day) => day.endsWith(month)) ? `${listed(days.map((day) => day.split(" ")[0]!))} ${month}` : listed(days);
}

/** The budgets: three quarters of the limit, and the limits where they were something else. */
function budgets(cells: readonly Cell[]): string {
  const others = distinct(cells.filter((cell) => cell.budgetMib !== cell.memoryMib * 0.75).map((cell) => cell.memoryMib)).map((mib) => {
    const [budget, ...more] = distinct(cells.filter((cell) => cell.memoryMib === mib).map((cell) => cell.budgetMib));
    if (more.length > 0) throw new Error(`the engines' budgets differ at ${mib} MiB`);
    return `${memoryName(budget!)} of ${memoryName(mib)}`;
  });
  return `three quarters of it${others.length > 0 ? `, but ${listed(others)}` : ""}`;
}

/** Cells by cores, such as "1 core with 1 GiB and 2 GiB; 2 cores with 4 GiB". */
const configurations = (cells: readonly Cell[]) =>
  distinct(cells.map((cell) => cell.cores))
    .map((cores) => `${coresName(cores)} with ${listed(distinct(cells.filter((cell) => cell.cores === cores).map((cell) => cell.memoryMib)).map(memoryName))}`)
    .join("; ");

export function scaling({ machine, cells }: Grid): string {
  const cellAt = (engine: Engine, cores: number, memoryMib: number): Cell => {
    const cell = cells.find((one) => one.engine === engine && one.cores === cores && one.memoryMib === memoryMib);
    if (!cell) throw new Error(`no ${engine} at ${cores} cores and ${memoryMib} MiB`);
    return cell;
  };
  const seconds = (engine: Engine, cores: number, memoryMib: number) => `${cellAt(engine, cores, memoryMib).seconds!.toFixed(0)}&nbsp;s`;
  /** How many times as fast an engine is on 6 cores as on `from`. */
  const speedup = (engine: Engine, memoryMib: number, from: number) => (cellAt(engine, from, memoryMib).seconds! / cellAt(engine, 6, memoryMib).seconds!).toFixed(1);
  const wcol = cells.filter((cell) => cell.engine === "wcol");
  const allCores = distinct(cells.map((cell) => cell.cores));
  const totals = cells.flatMap((cell) => cell.seconds ?? []);
  const range = [Math.min(...totals) * 0.95, Math.max(...totals) * 1.1] as const;

  const byMemory: Axis = { label: "Memory limit, GiB", of: (cell) => cell.memoryMib, ticks: distinct(cells.map((cell) => cell.memoryMib)), tick: (mib) => `${mib / 1024}`, name: memoryName };
  const byCores: Axis = { label: "Cores", of: (cell) => cell.cores, ticks: allCores, tick: String, name: coresName };
  const memoryPanels = allCores.map((cores) => linePanel(coresName(cores), cells.filter((cell) => cell.cores === cores), byMemory, range));
  const corePanels = [2048, 4096].map((mib) => linePanel(memoryName(mib), cells.filter((cell) => cell.memoryMib === mib), byCores, range));

  const failing = cells.filter((cell) => cell.seconds === null);
  const failingLimits = distinct(failing.map((cell) => cell.memoryMib)).reverse();
  const finishedPanels = distinct(failing.map((cell) => cell.cores)).map((cores) =>
    finishedPanel(cores, failingLimits, cells.filter((cell) => cell.cores === cores && failingLimits.includes(cell.memoryMib))),
  );

  const totalsTable = table(
    ["Cores", "Memory", ...ENGINES.map((engine) => NAME[engine])],
    wcol.map(({ cores, memoryMib }) => [`${cores}`, memoryName(memoryMib), ...ENGINES.map((engine) => resultText(cellAt(engine, cores, memoryMib)))]),
  );
  const failuresTable = table(
    ["Cores", "Memory", "Engine", "Queries it did not finish"],
    failing.map((cell) => {
      const missing = cell.answers.filter((answer) => answer.failure !== null);
      const reasons = [...new Set(missing.map((answer) => answer.failure))].map((reason) => `${shortened(missing.filter((answer) => answer.failure === reason).map((answer) => answer.query))} (${reason})`);
      return [`${cell.cores}`, memoryName(cell.memoryMib), NAME[cell.engine], reasons.join("; ")];
    }),
  );

  const [wcolMost, clickhouseMost] = [cellAt("wcol", 6, 32768), cellAt("clickhouse", 6, 32768)];
  const gap = costliest(wcolMost, clickhouseMost);
  const clickhouseAhead = wcol.filter((cell) => {
    const { seconds } = cellAt("clickhouse", cell.cores, cell.memoryMib);
    return seconds !== null && cell.seconds !== null && seconds < cell.seconds;
  });

  return `<link rel="stylesheet" href="/scaling.css">
<h1>Scaling</h1>
<p>How long do ClickBench's 43 queries take as an engine gets more memory and more cores, and which engines still finish when it has little? We ran WCOL, DuckDB and ClickHouse on one machine, under the same limits.</p>
<p>With plenty of memory, ClickHouse is the fastest. On 6 cores with 32 GiB it took ${seconds("clickhouse", 6, 32768)}, WCOL ${seconds("wcol", 6, 32768)} and DuckDB ${seconds("duckdb", 6, 32768)}. With less memory, WCOL slows down the least. On 6 cores with 2 GiB it took ${seconds("wcol", 6, 2048)}, ClickHouse ${seconds("clickhouse", 6, 2048)} and DuckDB ${seconds("duckdb", 6, 2048)}.</p>
${legend}

<h2>More memory</h2>
<figure>
<div class="panels">
${memoryPanels.join("\n")}
</div>
<figcaption>Total time for the 43 queries. Lower is faster, and each line on the scale is twice the time of the line below it. A hollow mark above a chart is an engine that did not finish every query there, so it has no total. Point at a chart, or tap it, for the exact numbers.</figcaption>
</figure>
<details>
<summary>The numbers in a table</summary>
<p>Total time, or how many of the 43 queries the engine finished:</p>
${totalsTable}
</details>

<h2>More cores</h2>
<figure>
<div class="panels">
${corePanels.join("\n")}
</div>
<figcaption>The same totals by number of cores, with 2 GiB and with 4 GiB. Memory stays the same as cores are added, so each core has less of it.</figcaption>
</figure>
<p>With 2 GiB, going from 1 core to 6 made WCOL ${speedup("wcol", 2048, 1)} times as fast, DuckDB ${speedup("duckdb", 2048, 1)} and ClickHouse ${speedup("clickhouse", 2048, 1)}. With 32 GiB the order is different: going from 4 cores to 6 made DuckDB ${speedup("duckdb", 32768, 4)} times as fast, ClickHouse ${speedup("clickhouse", 32768, 4)} and WCOL ${speedup("wcol", 32768, 4)}.</p>

<h2>Little memory</h2>
<figure>
<div class="panels">
${finishedPanels.join("\n")}
</div>
<figcaption>Each block is a query, from Q0 to Q42. An empty block is one the engine did not finish. The number is how many it did.</figcaption>
</figure>
<p>All three engines finished every query in the other configurations. ClickHouse is a server, and at 256 MiB the server alone takes most of the memory.</p>
<details>
<summary>Which queries failed, and why</summary>
${failuresTable}
</details>

<h2>Where WCOL is behind</h2>
<p>ClickHouse's total was lower than WCOL's in ${clickhouseAhead.length} of the ${wcol.length} configurations: ${configurations(clickhouseAhead)}.</p>
<p>On 6 cores with 32 GiB, ClickHouse was faster than WCOL on ${fasterOn(clickhouseMost, wcolMost)} of the 43 queries. ${gap.queries.length} of them, ${listed(gap.queries)}, make up ${gap.seconds.toFixed(0)} of the ${(wcolMost.seconds! - clickhouseMost.seconds!).toFixed(0)} seconds between the two. They group by columns with many different values, such as URLs and user IDs.</p>
<p>A few slow queries decide a total. On 6 cores with 4 GiB WCOL's total is lower than ClickHouse's, yet ClickHouse was still faster on ${fasterOn(cellAt("clickhouse", 6, 4096), cellAt("wcol", 6, 4096))} of the 43.</p>

<h2>How we measured</h2>
<ul>
<li>The machine: ${machine} of memory. The data is ClickBench's single Parquet file: 14.8 GB and 100 million rows.</li>
<li>WCOL is commit <a href="${GITHUB}/commit/${wcol[0]!.version}">${wcol[0]!.version}</a>, DuckDB is ${versionOf(cells, "duckdb")} and ClickHouse is ${versionOf(cells, "clickhouse")}. We measured all three on ${daysOf(cells)}.</li>
<li>Each engine ran one thread a core, with no swap. The memory limit is a hard one, and it covers the engine's file cache too. We told each engine to use ${budgets(cells)}.</li>
<li>Each query ran three times, the first with the file out of the cache. We show the faster of the second and third. A run was stopped after 300 seconds.</li>
<li>We checked the answers against a stored set of DuckDB's. WCOL's all matched. ClickHouse's answer to Q3 is wrong, because its sum overflows, and its time still counts here. Q24 is checked for WCOL only: it sorts by a column it does not return, so we cannot tell a tie in another order from a mistake.</li>
</ul>
<p>These are our own runs, not ClickBench results. See <a href="${MAIN}/docs/results/scaling-grid.csv">every measurement in one CSV file</a> and <a href="${METHOD}">the full method</a>.</p>`;
}
