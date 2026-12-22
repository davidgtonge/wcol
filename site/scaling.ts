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
  /** The first try, with the file out of the cache. */
  readonly coldMs: number;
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
  /** The total of the queries' times, and of their first tries: `null` unless it answered them all. */
  readonly seconds: number | null;
  readonly coldSeconds: number | null;
  readonly startupMs: number;
  /** The most of its own memory, without the file cache, and the most on disk at one time, that a query took. */
  readonly peakMemoryMib: number;
  readonly peakSpillMib: number;
};

export type Grid = { readonly machine: string; readonly cells: readonly Cell[] };

type Column = "date" | "engine" | "version" | "machine" | "cores" | "memory_mib" | "budget_mib" | "query" | "status" | "try1_ms" | "try2_ms" | "try3_ms" | "startup_ms" | "peak_memory_mib" | "peak_spill_mib";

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
  return { query: row.query, failure, ms: Math.min(Number(row.try2_ms), Number(row.try3_ms)), coldMs: Number(row.try1_ms) };
}

export function readGrid(file: string): Grid {
  const rows = parseCsv<Column>(fs.readFileSync(file, "utf8"));
  const cellOf = (row: Record<Column, string>) => `${row.engine} ${row.cores} ${row.memory_mib}`;
  const cells = [...new Set(rows.map(cellOf))].map((cell): Cell => {
    const group = rows.filter((row) => cellOf(row) === cell);
    const { engine, version, cores, memory_mib, budget_mib, startup_ms } = group[0]!;
    const answers = group.map(answerOf);
    const finished = answers.filter((answer) => answer.failure === null).length;
    const total = (of: (answer: Answer) => number) => (finished === answers.length ? answers.reduce((sum, answer) => sum + of(answer), 0) / 1000 : null);
    return {
      engine: engine as Engine,
      version,
      dates: group.map((row) => row.date),
      cores: Number(cores),
      memoryMib: Number(memory_mib),
      budgetMib: Number(budget_mib),
      answers,
      finished,
      seconds: total((answer) => answer.ms),
      coldSeconds: total((answer) => answer.coldMs),
      startupMs: Number(startup_ms),
      peakMemoryMib: Math.max(...group.map((row) => Number(row.peak_memory_mib))),
      peakSpillMib: Math.max(...group.map((row) => Number(row.peak_spill_mib))),
    };
  });
  return { machine: rows[0]!.machine, cells };
}

const memoryName = (mib: number) => (mib < 1024 ? `${mib} MiB` : `${mib / 1024} GiB`);
const coresName = (cores: number) => `${cores} core${cores === 1 ? "" : "s"}`;
const distinct = (values: readonly number[]) => [...new Set(values)].sort((a, b) => a - b);
const middleOf = (values: readonly number[]) => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)]!;
/** One of a cell's totals as text, or how many queries it finished. */
const totalText = (cell: Cell, seconds: number | null) => (seconds === null ? `${cell.finished} of ${cell.answers.length}` : `${seconds.toFixed(1)} s`);
const resultText = (cell: Cell) => totalText(cell, cell.seconds);
const lookOf = (cell: Cell): Look => (cell.finished === cell.answers.length ? "solid" : "hollow");

/** Hollow: the engine did not finish every query. */
type Look = "solid" | "hollow";

/** An engine's mark: each has its own shape as well as its colour. */
function mark(engine: Engine, x: number, y: number, look: Look): string {
  const r = 4.5;
  const shape = {
    wcol: `<circle cx="${x}" cy="${y}" r="${r}"`,
    duckdb: `<rect x="${x - r + 0.5}" y="${y - r + 0.5}" width="${2 * r - 1}" height="${2 * r - 1}"`,
    clickhouse: `<path d="M${x} ${y - r - 0.5}L${x + r + 0.5} ${y + r - 0.5}H${x - r - 0.5}Z"`,
  }[engine];
  return `${shape} class="${engine} ${look}"/>`;
}

const legend = (engines: readonly Engine[], name: (engine: Engine) => string) =>
  `<p class="legend">${engines.map((engine) => `<span><svg viewBox="0 0 24 12" aria-hidden="true"><path class="${engine} line" d="M1 6H23"/>${mark(engine, 12, 6, "solid")}</svg>${name(engine)}</span>`).join("")}</p>`;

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
const BOX = 146;

/** One engine's number in a chart. */
type Item = { readonly engine: Engine; readonly look: Look; readonly text: string };

/** Exact numbers, shown with `guide` while `hit` is pointed at or tapped: styles alone do it (scaling.css). */
function readout(label: string, title: string, items: readonly Item[], hit: { readonly x: number; readonly y: number; readonly width: number; readonly height: number }, guide: string, box: { readonly x: number; readonly y: number }): string {
  const rows = items.map(({ engine, look, text }, i) => {
    const y = box.y + 32 + i * 17;
    return `${mark(engine, box.x + 13, y, look)}<text x="${box.x + 23}" y="${y + 4}">${NAME[engine]}</text><text class="value" x="${box.x + BOX - 8}" y="${y + 4}" text-anchor="end">${text}</text>`;
  });
  return `<g class="readout" tabindex="-1" role="img" aria-label="${label}, ${title}: ${items.map((item) => `${NAME[item.engine]} ${item.text}`).join(", ")}">
<rect class="hit" x="${hit.x}" y="${hit.y}" width="${hit.width}" height="${hit.height}"/>
<g class="shown">${guide}<rect x="${box.x}" y="${box.y}" width="${BOX}" height="${26 + items.length * 17}" rx="4"/><text class="value" x="${box.x + 8}" y="${box.y + 16}">${title}</text>${rows.join("")}</g>
</g>`;
}

/** What a line chart's horizontal axis shows. */
type Axis = { readonly label: string; readonly of: (cell: Cell) => number; readonly ticks: readonly number[]; readonly tick: (value: number) => string; readonly name: (value: number) => string };

/** What a line chart's vertical axis shows. */
type Measure = {
  /** `null` where the cell has no value. */
  readonly of: (cell: Cell) => number | null;
  readonly text: (cell: Cell) => string;
  /** Where a value is between the bottom of the plot, 0, and its top, 1. */
  readonly height: (value: number) => number;
  readonly ticks: readonly number[];
  readonly tick: (value: number) => string;
  /** The value at the end of a line. */
  readonly end: (value: number) => string;
  readonly guide?: (x: (value: number) => number, y: (value: number) => number) => string;
};

/** A measure against memory or cores, a line an engine. A cell without a value is a hollow mark above the plot. */
function linePanel(title: string, cells: readonly Cell[], axis: Axis, measure: Measure): string {
  const unfinished = cells.filter((cell) => measure.of(cell) === null);
  const [left, right, top] = [38, WIDTH - 98, unfinished.length === 0 ? 26 : 60];
  const bottom = top + 160;
  const [first, last] = [Math.log2(axis.ticks[0]!), Math.log2(axis.ticks.at(-1)!)];
  const x = (value: number) => Math.round((left + 14 + ((Math.log2(value) - first) / (last - first)) * (right - left - 14)) * 10) / 10;
  const y = (value: number) => Math.round((bottom - measure.height(value) * (bottom - top)) * 10) / 10;
  const grid = measure.ticks.map((value) => `<line class="grid" x1="${left}" x2="${right}" y1="${y(value)}" y2="${y(value)}"/><text x="${left - 6}" y="${y(value) + 3.5}" text-anchor="end">${measure.tick(value)}</text>`);
  const ticks = axis.ticks.map((value) => `<text x="${x(value)}" y="${bottom + 18}" text-anchor="middle">${axis.tick(value)}</text>`);
  const strip = unfinished.length === 0 ? "" : `<text x="${left}" y="30">Did not finish all ${cells[0]!.answers.length}</text>`;
  const lines = ENGINES.map((engine) => {
    const own = cells.filter((cell) => cell.engine === engine).sort((a, b) => axis.of(a) - axis.of(b));
    const points = own.flatMap((cell) => {
      const value = measure.of(cell);
      return value === null ? [] : [{ x: x(axis.of(cell)), y: y(value), value, look: lookOf(cell) }];
    });
    return { engine, points };
  }).filter((line) => line.points.length > 0);
  const labels = spread(lines.map((line) => line.points.at(-1)!.y), 14);
  /** Names stay above the axis. */
  const lift = Math.max(0, Math.max(...labels) - bottom);
  const marks = lines.map(({ engine, points }, i) => {
    const end = points.at(-1)!;
    return `<path class="${engine} line" d="M${points.map((point) => `${point.x} ${point.y}`).join("L")}"/>
${points.map((point) => mark(engine, point.x, point.y, point.look)).join("")}
<text class="end" x="${end.x + 10}" y="${labels[i]! - lift + 3.5}">${NAME[engine]} <tspan>${measure.end(end.value)}</tspan></text>`;
  });
  const failed = unfinished.map((cell) => mark(cell.engine, x(axis.of(cell)) + (ENGINES.indexOf(cell.engine) - 1) * 10, 43, "hollow"));
  const step = (right - left) / axis.ticks.length;
  const readouts = distinct(cells.map(axis.of)).map((value) => {
    const items = ENGINES.flatMap((engine) => cells.filter((cell) => cell.engine === engine && axis.of(cell) === value)).map((cell): Item => ({ engine: cell.engine, look: lookOf(cell), text: measure.text(cell) }));
    const at = x(value);
    return readout(title, axis.name(value), items, { x: at - step / 2, y: top - 26, width: step, height: bottom - top + 50 }, `<line x1="${at}" x2="${at}" y1="${top}" y2="${bottom}"/>`, { x: at + 10 + BOX > WIDTH ? at - 10 - BOX : at + 10, y: top + 4 });
  });
  return `<svg viewBox="0 0 ${WIDTH} ${bottom + 36}" role="group" aria-label="${title}">
<text class="title" x="0" y="11">${title}</text>
${[strip, ...grid, ...ticks, measure.guide?.(x, y) ?? "", ...marks, ...failed].join("\n")}
<text x="${left}" y="${bottom + 34}">${axis.label}</text>
${readouts.join("\n")}
</svg>`;
}

/** A configuration and its engines' values: `null` where an engine has none. */
type Row = { readonly cores: number; readonly memoryMib: number; readonly items: readonly (Item & { readonly value: number | null })[] };
type Scale = {
  readonly range: readonly [number, number];
  readonly ticks: readonly number[];
  readonly tick: (value: number) => string;
  /** A value where the meaning turns, and what lies on each side of it. */
  readonly turn?: { readonly at: number; readonly below: string; readonly above: string };
};

/** A row a configuration, its engines' marks along one log scale. An engine without a value is a hollow mark in a column of its own. */
function rowsPanel(title: string, rows: readonly Row[], { range: [least, most], ticks, tick, turn }: Scale): string {
  const unfinished = rows.some((row) => row.items.some((item) => item.value === null));
  const [left, right, top, rowHeight] = [94, WIDTH - (unfinished ? 62 : 14), unfinished ? 44 : turn ? 34 : 26, 22];
  const x = (value: number) => Math.round((left + (Math.log2(value / least) / Math.log2(most / least)) * (right - left)) * 10) / 10;
  const groups = distinct(rows.map((row) => row.cores));
  const placed = rows.map((row, i) => ({ ...row, name: `${coresName(row.cores)}, ${memoryName(row.memoryMib)}`, y: top + 12 + i * rowHeight + groups.indexOf(row.cores) * 8 }));
  const bottom = placed.at(-1)!.y + 12;
  const grid = ticks.map((value) => `<line class="grid" x1="${x(value)}" x2="${x(value)}" y1="${top}" y2="${bottom}"/><text x="${x(value)}" y="${bottom + 14}" text-anchor="middle">${tick(value)}</text>`);
  const sides = turn ? `<line class="turn" x1="${x(turn.at)}" x2="${x(turn.at)}" y1="${top - 12}" y2="${bottom}"/><text x="${x(turn.at) - 6}" y="${top - 5}" text-anchor="end">${turn.below}</text><text x="${x(turn.at) + 6}" y="${top - 5}">${turn.above}</text>` : "";
  const marks = placed.map(({ name, y, items }) => {
    const done = items.flatMap((item) => (item.value === null ? [] : [{ ...item, x: x(item.value) }]));
    // Marks that would cover one another move apart, up and down.
    const crowded = done.some((one) => done.some((other) => one !== other && Math.abs(one.x - other.x) < 9));
    const lane = (i: number) => (crowded ? -4 + (8 * i) / (items.length - 1) : 0);
    return [
      `<text x="0" y="${y + 4}">${name}</text><line class="grid" x1="${left}" x2="${right}" y1="${y}" y2="${y}"/>`,
      ...done.map((item) => mark(item.engine, item.x, y + lane(items.findIndex(({ engine }) => engine === item.engine)), item.look)),
      ...items.filter((item) => item.value === null).map((item) => mark(item.engine, WIDTH - 33 + ENGINES.indexOf(item.engine) * 13, y, "hollow")),
    ].join("");
  });
  const readouts = placed.map(({ name, y, items }) => {
    const height = 26 + items.length * 17;
    const guide = `<line x1="${left}" x2="${right}" y1="${y}" y2="${y}"/>`;
    return readout(title, name, items, { x: 0, y: y - rowHeight / 2, width: WIDTH, height: rowHeight }, guide, { x: left + 40, y: y + 12 + height > bottom ? y - 12 - height : y + 12 });
  });
  return `<svg viewBox="0 0 ${WIDTH} ${bottom + 18}" role="group" aria-label="${title}">
<text class="title" x="0" y="11">${title}</text>
${unfinished ? `<text x="${WIDTH}" y="25" text-anchor="end">Did not</text><text x="${WIDTH}" y="38" text-anchor="end">finish all</text>` : ""}
${[...grid, sides, ...marks, ...readouts].join("\n")}
</svg>`;
}

/** Each engine's startup: a bar to the middle of its configurations' times, and a line from the least to the most. */
function startupPanel(cells: readonly Cell[]): string {
  const [left, right, top, rowHeight] = [66, WIDTH - 52, 22, 26];
  const most = Math.max(...cells.map((cell) => cell.startupMs));
  const x = (ms: number) => Math.round((left + (ms / most) * (right - left)) * 10) / 10;
  const rows = ENGINES.map((engine, i) => {
    const times = cells.filter((cell) => cell.engine === engine).map((cell) => cell.startupMs);
    const [low, middle, high, y] = [Math.min(...times), middleOf(times), Math.max(...times), top + i * rowHeight + 9];
    return {
      label: `${NAME[engine]} ${middle.toFixed(0)} ms, from ${low.toFixed(0)} to ${high.toFixed(0)}`,
      drawn: `<text x="0" y="${y + 4}">${NAME[engine]}</text><rect class="${engine} solid" x="${left}" y="${y - 7}" width="${(x(middle) - left).toFixed(1)}" height="14"/>
<path class="range" d="M${x(low)} ${y}H${x(high)}M${x(low)} ${y - 4}V${y + 4}M${x(high)} ${y - 4}V${y + 4}"/><text class="value" x="${x(high) + 8}" y="${y + 4}">${middle.toFixed(0)} ms</text>`,
    };
  });
  return `<svg viewBox="0 0 ${WIDTH} ${top + rows.length * rowHeight}" role="img" aria-label="Time to start. ${rows.map((row) => row.label).join("; ")}">
<text class="title" x="0" y="11">Time to start</text>
${rows.map((row) => row.drawn).join("\n")}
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

/** The heatmap's steps: a query's block is of the first one its time is under, and the last has no end. */
const STEPS = [0.1, 0.3, 1, 3, 10, 30, Infinity];
const secondsText = (answer: Answer) => (answer.failure === null ? `${(answer.ms / 1000).toFixed(answer.ms < 10_000 ? 2 : 1)} s` : answer.failure);

/** An engine's time for every query, a row a memory limit. */
function heatPanel(cells: readonly Cell[]): string {
  const [left, top, rowHeight] = [44, 40, 20];
  const step = (WIDTH - left) / cells[0]!.answers.length;
  const title = NAME[cells[0]!.engine];
  const ticks = [0, 10, 20, 30, 40].map((query) => `<text x="${(left + (query + 0.5) * step).toFixed(1)}" y="${top - 8}" text-anchor="middle">Q${query}</text>`);
  const names = cells.map((cell, i) => `<text x="0" y="${top + i * rowHeight + 13}">${memoryName(cell.memoryMib)}</text>`);
  const queries = cells[0]!.answers.map(({ query }, q) => {
    const blocks = cells.map((cell, i) => {
      const answer = cell.answers[q]!;
      const look = answer.failure === null ? `heat-${STEPS.findIndex((most) => answer.ms / 1000 < most)}` : "missing";
      return `<rect class="${look}" x="${(left + q * step + 0.4).toFixed(1)}" y="${top + i * rowHeight}" width="${(step - 0.8).toFixed(1)}" height="${rowHeight - 1.5}"/>`;
    });
    return `<g><title>${title}, ${query}: ${cells.map((cell) => `${secondsText(cell.answers[q]!)} with ${memoryName(cell.memoryMib)}`).join(", ")}</title>${blocks.join("")}</g>`;
  });
  return `<svg viewBox="0 0 ${WIDTH} ${top + cells.length * rowHeight}" role="img" aria-label="${title}: the time of every query, by memory. The table below has the numbers.">
<text class="title" x="0" y="11">${title}</text>
${[...ticks, ...names, ...queries].join("\n")}
</svg>`;
}

/** What the heatmap's steps stand for. */
const heatScale = `<svg viewBox="0 0 ${WIDTH} 140" role="img" aria-label="The steps of time">
<text class="title" x="0" y="11">Time of a query</text>
${STEPS.map((most, i) => `<rect class="heat-${i}" x="0" y="${22 + i * 17}" width="24" height="14"/><text x="32" y="${33 + i * 17}">${i === 0 ? `Under ${most} s` : most === Infinity ? `${STEPS[i - 1]} s or more` : `${STEPS[i - 1]} to ${most} s`}</text>`).join("\n")}
</svg>`;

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

/** How many times as fast as `other` an engine is, on the geometric mean over the queries both answered. Like ClickBench, it adds 10 ms to each time, so that the shortest queries do not decide it. */
function timesAsFast(one: Cell, other: Cell, of: (answer: Answer) => number): { readonly times: number; readonly queries: number } {
  const ratios = one.answers.flatMap((answer, i) => {
    const against = other.answers[i]!;
    return answer.failure === null && against.failure === null ? [Math.log((of(against) + 10) / (of(answer) + 10))] : [];
  });
  return { times: Math.exp(ratios.reduce((sum, ratio) => sum + ratio, 0) / ratios.length), queries: ratios.length };
}

/**
 * ClickBench's cold score of each engine at one configuration. A query's ratio is its first try, plus the time to
 * start, over the fastest engine's; a query without an answer counts as twice the engine's slowest, and as 600 s at
 * least. The score is the geometric mean of the ratios.
 */
function coldScores(cells: readonly Cell[], startup: "with startup" | "without startup"): number[] {
  const times = cells.map((cell) => cell.answers.map((answer) => (answer.failure === null ? answer.coldMs + (startup === "with startup" ? cell.startupMs : 0) : null)));
  const fastest = times[0]!.map((_, q) => Math.min(...times.map((some) => some[q] ?? Infinity)));
  return times.map((some) => {
    const missing = 2 * Math.max(300_000, ...some.map((ms) => ms ?? 0));
    const ratios = some.flatMap((ms, q) => (fastest[q] === Infinity ? [] : [Math.log(((ms ?? missing) + 10) / (fastest[q]! + 10))]));
    return Math.exp(ratios.reduce((sum, ratio) => sum + ratio, 0) / ratios.length);
  });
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
  const startup = (engine: Engine) => `${middleOf(cells.filter((cell) => cell.engine === engine).map((cell) => cell.startupMs)).toFixed(0)}&nbsp;ms`;
  const wcol = cells.filter((cell) => cell.engine === "wcol");
  const allCores = distinct(cells.map((cell) => cell.cores));
  const totals = cells.flatMap((cell) => cell.seconds ?? []);
  const [least, most] = [Math.min(...totals) * 0.95, Math.max(...totals) * 1.1];
  /** Twice the time is a step up of the same size anywhere. */
  const totalTime: Measure = {
    of: (cell) => cell.seconds,
    text: resultText,
    height: (seconds) => Math.log2(seconds / least) / Math.log2(most / least),
    ticks: Array.from({ length: 12 }, (_, i) => 5 * 2 ** i).filter((seconds) => seconds >= least && seconds <= most),
    tick: (seconds) => `${seconds} s`,
    end: (seconds) => `${seconds.toFixed(0)} s`,
  };

  const byMemory: Axis = { label: "Memory limit, GiB", of: (cell) => cell.memoryMib, ticks: distinct(cells.map((cell) => cell.memoryMib)), tick: (mib) => `${mib / 1024}`, name: memoryName };
  const byCores: Axis = { label: "Cores", of: (cell) => cell.cores, ticks: allCores, tick: String, name: coresName };
  const memoryPanels = allCores.map((cores) => linePanel(coresName(cores), cells.filter((cell) => cell.cores === cores), byMemory, totalTime));
  const corePanels = [2048, 4096].map((mib) => linePanel(memoryName(mib), cells.filter((cell) => cell.memoryMib === mib), byCores, totalTime));

  const failing = cells.filter((cell) => cell.seconds === null);
  const failingLimits = distinct(failing.map((cell) => cell.memoryMib)).reverse();
  const finishedPanels = distinct(failing.map((cell) => cell.cores)).map((cores) =>
    finishedPanel(cores, failingLimits, cells.filter((cell) => cell.cores === cores && failingLimits.includes(cell.memoryMib))),
  );

  /** A row a configuration, with one of the cells' numbers for each engine. */
  const byConfiguration = (text: (cell: Cell) => string) =>
    table(
      ["Cores", "Memory", ...ENGINES.map((engine) => NAME[engine])],
      wcol.map(({ cores, memoryMib }) => [`${cores}`, memoryName(memoryMib), ...ENGINES.map((engine) => text(cellAt(engine, cores, memoryMib)))]),
    );
  const coldRows = wcol.map(({ cores, memoryMib }): Row => ({
    cores,
    memoryMib,
    items: ENGINES.map((engine) => cellAt(engine, cores, memoryMib)).map((cell) => ({ engine: cell.engine, look: lookOf(cell), text: totalText(cell, cell.coldSeconds), value: cell.coldSeconds })),
  }));
  const scoresAt = (cell: Cell, startup: "with startup" | "without startup") => coldScores(ENGINES.map((engine) => cellAt(engine, cell.cores, cell.memoryMib)), startup);
  /** The configurations where an engine's score is the best one. */
  const best = (engine: Engine, startup: "with startup" | "without startup") =>
    wcol.filter((cell) => {
      const scores = scoresAt(cell, startup);
      return scores[ENGINES.indexOf(engine)] === Math.min(...scores);
    });
  const scoredFirst = best("wcol", "with startup").length;
  const clickhouseBest = best("clickhouse", "without startup");
  const coldTotals = cells.flatMap((cell) => cell.coldSeconds ?? []);
  const coldScale: Scale = { range: [Math.min(...coldTotals) * 0.9, Math.max(...coldTotals) * 1.05], ticks: [30, 60, 120, 240], tick: (value) => `${value} s` };
  const coldPanels = [[1, 2], [4, 6]].map((some) => rowsPanel(`${listed(some.map(String))} cores`, coldRows.filter((row) => some.includes(row.cores)), coldScale));
  const coldTotalsAt = ({ cores, memoryMib }: Cell) => ENGINES.flatMap((engine) => cellAt(engine, cores, memoryMib).coldSeconds ?? []);
  const alone = (cell: Cell) => coldTotalsAt(cell).length === 1;
  const [wcolLowest, clickhouseLowest] = (["wcol", "clickhouse"] as const).map((engine) =>
    cells.filter((cell) => cell.engine === engine && cell.coldSeconds !== null && cell.coldSeconds === Math.min(...coldTotalsAt(cell))),
  ) as [Cell[], Cell[]];
  const failuresTable = table(
    ["Cores", "Memory", "Engine", "Queries it did not finish"],
    failing.map((cell) => {
      const missing = cell.answers.filter((answer) => answer.failure !== null);
      const reasons = [...new Set(missing.map((answer) => answer.failure))].map((reason) => `${shortened(missing.filter((answer) => answer.failure === reason).map((answer) => answer.query))} (${reason})`);
      return [`${cell.cores}`, memoryName(cell.memoryMib), NAME[cell.engine], reasons.join("; ")];
    }),
  );

  const TRIES = [{ title: "Hot", of: (answer: Answer) => answer.ms }, { title: "Cold", of: (answer: Answer) => answer.coldMs }] as const;
  const OTHERS = ["duckdb", "clickhouse"] as const;
  const against = (cell: Cell, engine: Engine, of: (answer: Answer) => number) => timesAsFast(cell, cellAt(engine, cell.cores, cell.memoryMib), of);
  const timesText = (times: number) => `${times.toFixed(2)}×`;
  const timesScale: Scale = { range: [0.45, 4.2], ticks: [0.5, 1, 2, 4], tick: (value) => `${value}×`, turn: { at: 1, below: "WCOL slower", above: "WCOL faster" } };
  const timesPanels = TRIES.map(({ title, of }) => {
    const rows = wcol.map((cell): Row => ({
      cores: cell.cores,
      memoryMib: cell.memoryMib,
      items: OTHERS.map((engine) => {
        const { times, queries } = against(cell, engine, of);
        return { engine, look: queries === cell.answers.length ? "solid" : "hollow", text: timesText(times), value: times };
      }),
    }));
    return rowsPanel(title, rows, timesScale);
  });
  const timesTable = table(
    ["Cores", "Memory", ...OTHERS.flatMap((engine) => TRIES.map(({ title }) => `${NAME[engine]}, ${title.toLowerCase()}`))],
    wcol.map((cell) => [
      `${cell.cores}`,
      memoryName(cell.memoryMib),
      ...OTHERS.flatMap((engine) => TRIES.map(({ of }) => against(cell, engine, of)).map(({ times, queries }) => `${timesText(times)}${queries === cell.answers.length ? "" : ` (${queries} queries)`}`)),
    ]),
  );
  const hotAgainst = (engine: Engine) => wcol.map((cell) => ({ memoryMib: cell.memoryMib, times: against(cell, engine, TRIES[0].of).times }));
  const [duckdbTimes, clickhouseTimes] = [hotAgainst("duckdb").map(({ times }) => times), hotAgainst("clickhouse")];
  /** ClickHouse is the faster one from this limit up, and at none below it. */
  const clickhouseFrom = Math.min(...clickhouseTimes.filter(({ times }) => times < 0.995).map(({ memoryMib }) => memoryMib));
  if (Math.min(...duckdbTimes) < 1 || clickhouseTimes.some(({ memoryMib, times }) => memoryMib >= clickhouseFrom && times >= 0.995)) throw new Error("the text beside the times-as-fast chart is no longer true");

  const QUERY_CORES = 4;
  const heat = ENGINES.map((engine) => cells.filter((cell) => cell.engine === engine && cell.cores === QUERY_CORES));
  const heatLimits = heat[0]!.map((cell) => cell.memoryMib);
  const heatTable = table(
    ["Query", ...heat.flat().map((cell) => `${NAME[cell.engine]}, ${memoryName(cell.memoryMib)}`)],
    heat[0]![0]!.answers.map((answer, q) => [answer.query, ...heat.flat().map((cell) => secondsText(cell.answers[q]!))]),
  );
  /** How many queries took more than twice as long with the least memory as with the most. */
  const slowed = heat.map((some) => some[0]!.answers.filter((answer, q) => answer.failure !== null || answer.ms > 2 * some.at(-1)!.answers[q]!.ms).length);

  const inGib = (mib: number) => (mib / 1024).toFixed(1);
  const sizeText = (mib: number) => (mib === 0 ? "none" : `${inGib(mib)} GiB`);
  const [memoryLeast, memoryMost] = [Math.min(...cells.map((cell) => cell.peakMemoryMib)) * 0.9, 9 * 1024];
  const peakMemory: Measure = {
    of: (cell) => cell.peakMemoryMib,
    text: (cell) => sizeText(cell.peakMemoryMib),
    height: (mib) => Math.log2(mib / memoryLeast) / Math.log2(memoryMost / memoryLeast),
    ticks: [256, 512, 1024, 2048, 4096, 8192],
    tick: (mib) => `${mib / 1024}`,
    end: inGib,
    guide: (x, y) => `<path class="cap" d="M${x(256)} ${y(256)}L${x(8192)} ${y(8192)}"/><text x="${x(5793) - 9}" y="${y(5793) + 3.5}" text-anchor="end">The limit</text>`,
  };
  const spillMost = Math.max(...cells.map((cell) => cell.peakSpillMib)) * 1.05;
  const peakSpill: Measure = {
    of: (cell) => cell.peakSpillMib,
    text: (cell) => sizeText(cell.peakSpillMib),
    height: (mib) => mib / spillMost,
    ticks: [0, 1024, 2048, 3072, 4096],
    tick: (mib) => `${mib / 1024}`,
    end: inGib,
  };
  const peakPanels = [1, QUERY_CORES].flatMap((cores) => {
    const here = cells.filter((cell) => cell.cores === cores);
    return [linePanel(`${coresName(cores)}: memory, GiB`, here, byMemory, peakMemory), linePanel(`${coresName(cores)}: on disk, GiB`, here, byMemory, peakSpill)];
  });
  const spillAt = (engine: Engine) => sizeText(cellAt(engine, QUERY_CORES, 4096).peakSpillMib);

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
<p>These numbers are from ${daysOf(cells)}, with an older build of WCOL. We will measure all three again and replace them.</p>
${legend(ENGINES, (engine) => NAME[engine])}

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
${byConfiguration(resultText)}
</details>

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

<h2 id="startup">Startup and cold queries</h2>
<figure>
<div class="panels">
${startupPanel(cells)}
<p>WCOL starts and answers a small query in ${startup("wcol")}, and DuckDB in ${startup("duckdb")}. ClickHouse is a server, and it takes ${startup("clickhouse")} until it answers. That happens once, not for every query.</p>
</div>
<figcaption>The middle time of the ${wcol.length} configurations, with nothing in the file cache. The thin line goes from the shortest to the longest.</figcaption>
</figure>
<figure>
<div class="panels">
${coldPanels.join("\n")}
</div>
<figcaption>Total time for the 43 queries run cold: the first try of each, with the data file not yet in memory. Further left is faster. A hollow mark is an engine that did not finish every query, so it has no total.</figcaption>
</figure>
<p>WCOL had the lowest cold total in ${wcolLowest.length} of the ${wcol.length} configurations. In ${wcolLowest.filter(alone).length} of those it was the only engine to finish every query. ClickHouse had the lowest in ${clickhouseLowest.length}: ${configurations(clickhouseLowest)}.</p>
<p>ClickBench's cold score adds the time to start to the first try of every query, and then counts every query the same. By that score WCOL came first in ${scoredFirst === wcol.length ? "all" : `${scoredFirst} of the`} ${wcol.length} configurations. Without the time to start, ClickHouse would come first in ${clickhouseBest.length} of them, all with ${memoryName(Math.min(...clickhouseBest.map((cell) => cell.memoryMib)))} or more.</p>
<details>
<summary>The numbers in a table</summary>
<p>Time to start:</p>
${byConfiguration((cell) => `${cell.startupMs.toFixed(0)} ms`)}
<p>Total time for the first try, or how many of the 43 queries the engine finished:</p>
${byConfiguration((cell) => totalText(cell, cell.coldSeconds))}
<p>ClickBench's cold score, where 1.00 is the fastest engine at every query:</p>
${byConfiguration((cell) => scoresAt(cell, "with startup")[ENGINES.indexOf(cell.engine)]!.toFixed(2))}
</details>

<h2>More cores</h2>
<figure>
<div class="panels">
${corePanels.join("\n")}
</div>
<figcaption>The same totals by number of cores, with 2 GiB and with 4 GiB. Memory stays the same as cores are added, so each core has less of it.</figcaption>
</figure>
<p>The disk appears to have changed speed partway through these runs, which changes the time of a query that writes to it. Compare the engines at one number of cores, but not one number of cores with another.</p>

<h2>WCOL against DuckDB and ClickHouse</h2>
<figure>
${legend(OTHERS, (engine) => `Against ${NAME[engine]}`)}
<div class="panels">
${timesPanels.join("\n")}
</div>
<figcaption>How many times as fast as the other engine WCOL is, on the geometric mean, where every query counts the same. Like ClickBench, we first add 10 ms to each time. Hot is a query that has run before, and cold is its first try. A hollow mark counts only the queries that both engines finished.</figcaption>
</figure>
<p>Hot, WCOL was ${Math.min(...duckdbTimes).toFixed(1)} to ${Math.max(...duckdbTimes).toFixed(1)} times as fast as DuckDB. With ${memoryName(clickhouseFrom)} or more, ClickHouse was faster than WCOL, up to ${(1 / Math.min(...clickhouseTimes.map(({ times }) => times))).toFixed(1)} times as fast. With less memory WCOL was level with it or faster, up to ${Math.max(...clickhouseTimes.map(({ times }) => times)).toFixed(1)} times as fast.</p>
<p>The times of this build of WCOL leave out opening the file and reading its footer, some 7 to 11&nbsp;ms a query. The other engines' times count it. So for the shortest queries WCOL looks faster here than it is.</p>
<details>
<summary>The numbers in a table</summary>
${timesTable}
</details>

<h2>Every query by memory</h2>
<figure>
<div class="panels">
${[...heat.map(heatPanel), heatScale].join("\n")}
</div>
<figcaption>Each block is a query on ${coresName(QUERY_CORES)}, from Q0 to Q42. The stronger its colour, the longer it took.</figcaption>
</figure>
<p>With ${memoryName(heatLimits[0]!)} instead of ${memoryName(heatLimits.at(-1)!)}, ${slowed[0]} of WCOL's 43 queries took more than twice as long, ${slowed[1]} of DuckDB's and ${slowed[2]} of ClickHouse's.</p>
<details>
<summary>The numbers in a table</summary>
${heatTable}
</details>

<h2>Memory and disk used</h2>
<figure>
<div class="panels">
${peakPanels.join("\n")}
</div>
<figcaption>The most memory, and the most space on disk, that an engine used at one time for any of the queries. Memory is the engine's own, without the file cache. A hollow mark is an engine that did not finish every query.</figcaption>
</figure>
<p>What does not fit in memory is written to disk. On ${coresName(QUERY_CORES)} with 4 GiB, WCOL had at most ${spillAt("wcol")} there at one time, DuckDB ${spillAt("duckdb")} and ClickHouse ${spillAt("clickhouse")}. We set ClickHouse to start writing at half of the memory it was told to use, so it uses less memory and writes sooner.</p>
<details>
<summary>The numbers in a table</summary>
<p>Memory:</p>
${byConfiguration((cell) => sizeText(cell.peakMemoryMib))}
<p>On disk:</p>
${byConfiguration((cell) => sizeText(cell.peakSpillMib))}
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
