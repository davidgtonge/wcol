/** The Benchmarks page's charts, as SVG that benchmarks.css colours. */

import { type Answer, type BenchRun, type Cell, distinct, type Engine, ENGINES, memoryName, middleOf, NAME, threadsName } from "./results.ts";

export const lookOf = (cell: Cell): Look => (cell.finished === cell.answers.length ? "solid" : "hollow");

/** Hollow: the engine did not finish every query, or, against DuckDB, arm64. */
export type Look = "solid" | "hollow";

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

export const legend = (engines: readonly Engine[], name: (engine: Engine) => string) =>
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

/** Exact numbers, shown with `guide` while `hit` is pointed at or tapped: styles alone do it (benchmarks.css). */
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
export type Axis = {
  readonly label: string;
  readonly of: (cell: Cell) => number;
  readonly ticks: readonly number[];
  readonly tick: (value: number) => string;
  readonly name: (value: number) => string;
  /** Lines are dashed past this value. */
  readonly solidTo?: number;
};

/** What a line chart's vertical axis shows. */
export type Measure = {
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
export function linePanel(title: string, cells: readonly Cell[], axis: Axis, measure: Measure): string {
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
      return value === null ? [] : [{ x: x(axis.of(cell)), y: y(value), value, look: lookOf(cell), dashed: axis.of(cell) > (axis.solidTo ?? Infinity) }];
    });
    return { engine, points };
  }).filter((line) => line.points.length > 0);
  const labels = spread(lines.map((line) => line.points.at(-1)!.y), 14);
  /** Names stay above the axis. */
  const lift = Math.max(0, Math.max(...labels) - bottom);
  const marks = lines.map(({ engine, points }, i) => {
    const end = points.at(-1)!;
    const line = (some: typeof points, look: string) => `<path class="${engine} line${look}" d="M${some.map((point) => `${point.x} ${point.y}`).join("L")}"/>`;
    const solid = points.filter((point) => !point.dashed);
    return `${line(solid, "")}${solid.length < points.length ? line(points.slice(solid.length - 1), " dashed") : ""}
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
export type Row = { readonly threads: number; readonly memoryMib: number; readonly items: readonly (Item & { readonly value: number | null })[] };
export type Scale = {
  readonly range: readonly [number, number];
  readonly ticks: readonly number[];
  readonly tick: (value: number) => string;
  /** A value where the meaning turns, and what lies on each side of it. */
  readonly turn?: { readonly at: number; readonly below: string; readonly above: string };
};

/** A row a configuration, its engines' marks along one log scale. An engine without a value is a hollow mark in a column of its own. */
export function rowsPanel(title: string, rows: readonly Row[], { range: [least, most], ticks, tick, turn }: Scale): string {
  const unfinished = rows.some((row) => row.items.some((item) => item.value === null));
  const [left, right, top, rowHeight] = [106, WIDTH - (unfinished ? 58 : 14), unfinished ? 44 : turn ? 34 : 26, 22];
  const x = (value: number) => Math.round((left + (Math.log2(value / least) / Math.log2(most / least)) * (right - left)) * 10) / 10;
  const groups = distinct(rows.map((row) => row.threads));
  const placed = rows.map((row, i) => ({ ...row, name: `${threadsName(row.threads)}, ${memoryName(row.memoryMib)}`, y: top + 12 + i * rowHeight + groups.indexOf(row.threads) * 8 }));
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
export function startupPanel(cells: readonly Cell[]): string {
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
export function finishedPanel(threads: number, limits: readonly number[], cells: readonly Cell[]): string {
  const [left, right, top] = [66, WIDTH - 26, 38];
  const count = cells[0]!.answers.length;
  const step = (right - left) / count;
  const groupHeight = 72;
  const title = threadsName(threads);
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
export const secondsText = (answer: Answer) => (answer.failure === null ? `${(answer.ms / 1000).toFixed(answer.ms < 10_000 ? 2 : 1)} s` : answer.failure);

/** An engine's time for every query, a row a memory limit. */
export function heatPanel(cells: readonly Cell[]): string {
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
export const heatScale = `<svg viewBox="0 0 ${WIDTH} 140" role="img" aria-label="The steps of time">
<text class="title" x="0" y="11">Time of a query</text>
${STEPS.map((most, i) => `<rect class="heat-${i}" x="0" y="${22 + i * 17}" width="24" height="14"/><text x="32" y="${33 + i * 17}">${i === 0 ? `Under ${most} s` : most === Infinity ? `${STEPS[i - 1]} s or more` : `${STEPS[i - 1]} to ${most} s`}</text>`).join("\n")}
</svg>`;

/** Each query's ratio on a log scale, in the colour of the faster engine: a filled dot for x86-64, a hollow one for arm64. */
export function ratioChart(x86: BenchRun, arm: BenchRun): string {
  // Drawn at a phone's width, and scaled up from there.
  const [width, left, top, rowHeight] = [350, 34, 20, 12.5];
  const bottom = top + x86.rows.length * rowHeight;
  const [low, high] = [Math.log(0.025), Math.log(2.3)];
  const x = (ratio: number) => (left + ((Math.log(ratio) - low) / (high - low)) * (width - left)).toFixed(1);
  const grid = [0.05, 0.1, 0.25, 0.5, 1, 2].map(
    (tick) =>
      `<line class="${tick === 1 ? "turn" : "grid"}" x1="${x(tick)}" x2="${x(tick)}" y1="${top}" y2="${bottom}"/><text x="${x(tick)}" y="${top - 7}" text-anchor="middle">${tick}×</text>`,
  );
  const rows = x86.rows.map((row, i) => {
    const y = top + (i + 0.5) * rowHeight;
    const other = arm.rows[i];
    if (other?.query !== row.query) throw new Error(`${row.query} is missing on arm64`);
    const dot = (ratio: number, look: Look) => `<circle class="${ratio < 1 ? "wcol" : "duckdb"} ${look}" cx="${x(ratio)}" cy="${y}" r="3"/>`;
    return `<text x="${left - 8}" y="${y + 3.5}" text-anchor="end">${row.query}</text>${dot(row.ratio, "solid")}${dot(other.ratio, "hollow")}`;
  });
  return `<svg class="chart" viewBox="0 0 ${width} ${bottom + 4}" role="img" aria-label="WCOL's time over DuckDB's for each of the ${x86.rows.length} queries">
${[...grid, ...rows].join("\n")}
</svg>`;
}
