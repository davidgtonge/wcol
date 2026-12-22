/**
 * The matrix's charts (docs/matrix.md), as SVG text, from points (`summary.ts`) and nothing
 * else: no point is interpolated, and a configuration that is incomplete or unmeasured is never
 * joined to a line. Each function takes one machine's points and returns `null` when they
 * cannot support the chart.
 *
 * - A: total hot time against memory, a line per engine series, panels by CPUs.
 * - B: total hot time against CPUs, panels by memory.
 * - C: a heatmap per engine series of each query's hot time by memory, one colour scale for all.
 * - D: WCOL's geometric-mean speedup over each other engine, over the queries both ran.
 * - E: queries completed against memory.
 * - F: startup, total cold, ClickBench's cold score and total hot, by configuration.
 * - G: the engine's peak memory (cgroup anon) and its spill as memory falls.
 */
import type { Engine, Status } from "./schema.ts";
import { hotMs, QUERIES } from "./schema.ts";
import { coldScores, comparable, engineName, ran, speedups, type Point, type Speedup } from "./summary.ts";
import {
  bytes,
  ENGINE_ORDER,
  esc,
  figure,
  linearScale,
  logBounds,
  logScale,
  marker,
  n,
  seconds,
  text,
  type Scale,
} from "./svg.ts";

export type Chart = { readonly name: string; readonly title: string; readonly svg: string };

const WIDTH = 1080;
const GIB = 2 ** 30;

/** How a point's CPUs read: vCPUs, the cores they are on, and the engine's threads. */
export function cpuLabel(point: Pick<Point, "vcpus" | "cores" | "threads">): string {
  const { vcpus, cores, threads } = point;
  const cpus =
    vcpus === null ? "unknown CPUs" : cores === null ? `${vcpus} vCPUs` : cores === vcpus ? `${cores} core${cores === 1 ? "" : "s"}` : `${vcpus} vCPUs on ${cores} cores (SMT)`;
  return threads === null || threads === vcpus ? cpus : `${cpus}, ${threads} threads`;
}

const memoryLabel = (point: Point): string =>
  point.memory_bytes === null ? "no limit" : `${bytes(point.memory_bytes)} ${point.enforced ? "limit" : "budget"}`;

/** What every caption says: the machine, the dates, the data and the method. */
export function captionOf(points: readonly Point[], extra: string): string {
  const first = points[0]!;
  const dates = points.map((point) => point.date.slice(0, 10)).sort();
  const span = dates[0] === dates[dates.length - 1] ? dates[0] : `${dates[0]} to ${dates[dates.length - 1]}`;
  const cpus = [...new Set(points.map((point) => `${point.arch} ${point.cpu_model}`))].sort().join("; ");
  const methods = [...new Set(points.map((point) => point.methodology.notes))].sort();
  return [
    `${first.host}: ${cpus}. ClickBench's 43 queries on ${first.dataset}.parquet, measured ${span} (runs ${[...new Set(points.flatMap((point) => point.runs))].sort().join(", ")}).`,
    extra,
    ...methods,
  ]
    .filter((line) => line.length > 0)
    .join("\n");
}

// ---- Shared: panels of lines on two scales.

type XY = { x: number; y: number | null; filled: boolean; tip: string; note: string };
type Line = { engine: Engine; label: string; points: XY[] };
type Panel = { title: string; lines: Line[] };

type Axis = { label: string; scale: (from: number, to: number) => Scale };

const PANEL_H = 250;
/** Panels to a row: the fewest rows of at most three, filled evenly (four panels are two rows of two). */
const columnsOf = (panels: number) => (panels <= 3 ? Math.max(1, panels) : Math.ceil(panels / Math.ceil(panels / 3)));
/** A panel's width: its share of a row, at most 700. */
const panelWidth = (columns: number) => Math.min(700, Math.floor((WIDTH - 20) / columns));
const PLOT = { left: 58, right: 90, top: 26, bottom: 44 };
const STRIP_H = 30;

/** An engine's series beyond its first (two WCOL commits, say) keep its colour and marker, and
 * are told apart by their line's dashes: the first solid, then dashed, then dotted. */
const DASHES = ["", "6 4", "1.5 3.5"];
function dashesOf(panels: readonly Panel[]): (line: Pick<Line, "engine" | "label">) => string {
  const labels = new Map<Engine, string[]>();
  for (const panel of panels) for (const line of panel.lines) labels.set(line.engine, [...new Set([...(labels.get(line.engine) ?? []), line.label])].sort());
  return (line) => DASHES[Math.min(DASHES.length - 1, labels.get(line.engine)?.indexOf(line.label) ?? 0)] ?? "";
}
const lineStyle = (dashes: string) => (dashes === "" ? "" : ` style="stroke-dasharray:${dashes}"`);

function legendOf(panels: readonly Panel[], extra: readonly { svg: (x: number, y: number) => string; label: string }[]): { svg: string; height: number } {
  const entries = new Map<string, Engine>();
  for (const panel of panels) for (const line of panel.lines) entries.set(line.label, line.engine);
  const dashes = dashesOf(panels);
  const several = (engine: Engine) => [...entries.values()].filter((one) => one === engine).length > 1;
  const items: { svg: (x: number, y: number) => string; label: string; pad?: number }[] = [
    ...[...entries].sort(([a, ea], [b, eb]) => ENGINE_ORDER.indexOf(ea) - ENGINE_ORDER.indexOf(eb) || (a < b ? -1 : 1)).map(([label, engine]) => ({
      // With several series, a stretch of the series' line under its marker.
      svg: (x: number, y: number) =>
        several(engine)
          ? `<path class="e-${engine} line" d="M${n(x - 4)} ${n(y)}L${n(x + 18)} ${n(y)}"${lineStyle(dashes({ engine, label }))}/>` + marker(engine, x + 7, y, true, label)
          : marker(engine, x, y, true, label),
      label,
      pad: several(engine) ? 14 : 0,
    })),
    ...extra,
  ];
  let x = 26;
  let y = 8;
  const parts: string[] = [];
  for (const item of items) {
    const pad = item.pad ?? 0;
    const width = 24 + pad + item.label.length * 6.2;
    if (x + width > WIDTH - 20) {
      x = 26;
      y += 18;
    }
    parts.push(item.svg(x, y), text(x + 10 + pad, y + 4, item.label, { cls: "ink2" }));
    x += width + 14;
  }
  return { svg: parts.join(""), height: y + 16 };
}

function xyPanels(
  panels: readonly Panel[],
  xAxis: Axis,
  yAxis: Axis,
  legendExtra: Parameters<typeof legendOf>[1],
  columns = columnsOf(panels.length),
): { svg: string; height: number } {
  const legend = legendOf(panels, legendExtra);
  const dashes = dashesOf(panels);
  const panelW = panelWidth(columns);
  const strips = Math.max(0, ...panels.map((panel) => panel.lines.filter((line) => line.points.some((point) => point.y === null)).length));
  const panelH = PANEL_H + (strips > 0 ? 16 + strips * STRIP_H : 0);
  const x = xAxis.scale(PLOT.left, panelW - PLOT.right);
  const y = yAxis.scale(PANEL_H - PLOT.bottom, PLOT.top);
  const parts = panels.map((panel, at) => {
    const ox = 10 + (at % columns) * panelW;
    const oy = legend.height + 6 + Math.floor(at / columns) * (panelH + 10);
    const bottom = PANEL_H - PLOT.bottom;
    const grid = [
      ...y.ticks.map((tick) => `<line class="grid" x1="${PLOT.left}" x2="${panelW - PLOT.right}" y1="${n(y.at(tick))}" y2="${n(y.at(tick))}"/>` + text(PLOT.left - 6, y.at(tick) + 4, y.format(tick), { cls: "ink2", size: 10, anchor: "end" })),
      ...x.ticks.map((tick) => `<line class="grid" x1="${n(x.at(tick))}" x2="${n(x.at(tick))}" y1="${PLOT.top}" y2="${bottom}"/>` + text(x.at(tick), bottom + 14, x.format(tick), { cls: "ink2", size: 10, anchor: "middle" })),
      `<line class="axis" x1="${PLOT.left}" x2="${panelW - PLOT.right}" y1="${bottom}" y2="${bottom}"/>`,
      text(PLOT.left, 14, panel.title, { weight: 600, size: 12 }),
      text((PLOT.left + panelW - PLOT.right) / 2, bottom + 30, xAxis.label, { cls: "ink2", size: 10, anchor: "middle" }),
      `<text class="ink2" font-size="10" text-anchor="middle" transform="translate(14 ${n((PLOT.top + bottom) / 2)}) rotate(-90)">${esc(yAxis.label)}</text>`,
    ];
    const ends: { y: number; label: string; engine: Engine }[] = [];
    let strip = 0;
    const marks = panel.lines.map((line) => {
      const sorted = [...line.points].sort((a, b) => a.x - b.x);
      // A segment joins two neighbours that both have a value: never across a gap.
      const segments = sorted.slice(1).flatMap((point, index) => {
        const before = sorted[index]!;
        return before.y === null || point.y === null ? [] : [`M${n(x.at(before.x))} ${n(y.at(before.y))}L${n(x.at(point.x))} ${n(y.at(point.y))}`];
      });
      const drawn = sorted.filter((point) => point.y !== null);
      const last = drawn[drawn.length - 1];
      const shared = panel.lines.filter((other) => other.engine === line.engine).length > 1;
      if (last !== undefined && last.y !== null) ends.push({ y: y.at(last.y), label: shared ? line.label : engineName(line.engine), engine: line.engine });
      const missing = sorted.filter((point) => point.y === null);
      const stripY = bottom + 62 + strip * STRIP_H;
      if (missing.length > 0) strip += 1;
      // An engine's series share a marker, so their off-the-line rows are named.
      const rowName = shared && missing.length > 0 ? text(PLOT.left - 6, stripY + 4, line.label.replace(`${engineName(line.engine)} `, ""), { cls: "ink2", size: 9.5, anchor: "end" }) : "";
      return [
        rowName,
        segments.length > 0 ? `<path class="e-${line.engine} line" d="${segments.join("")}"${lineStyle(dashes(line))}/>` : "",
        ...drawn.map((point) => marker(line.engine, x.at(point.x), y.at(point.y!), point.filled, point.tip)),
        ...missing.map((point) => marker(line.engine, x.at(point.x), stripY, point.filled, point.tip) + text(x.at(point.x), stripY + 15, point.note, { cls: "ink2", size: 9.5, anchor: "middle" })),
      ].join("");
    });
    // Direct labels at the lines' last points, pushed apart where they would touch.
    ends.sort((a, b) => a.y - b.y);
    for (let index = 1; index < ends.length; index++) ends[index]!.y = Math.max(ends[index]!.y, ends[index - 1]!.y + 12);
    const labels = ends.map((end) => text(panelW - PLOT.right + 8, end.y + 4, end.label, { size: 10 }));
    const stripLabel = strip > 0 ? text(PLOT.left, bottom + 46, "Off the line, as not every query ran (or was measured):", { cls: "ink2", size: 9.5 }) : "";
    return `<g transform="translate(${ox} ${oy})">${grid.join("")}${marks.join("")}${labels.join("")}${stripLabel}</g>`;
  });
  const rows = Math.ceil(panels.length / columns);
  return { svg: legend.svg + parts.join(""), height: legend.height + 6 + rows * (panelH + 10) };
}

const filledHollow = [
  { svg: (x: number, y: number) => `<circle class="ink2" cx="${n(x)}" cy="${n(y)}" r="4"/>`, label: "filled: hard cgroup limit" },
  {
    svg: (x: number, y: number) => `<circle cx="${n(x)}" cy="${n(y)}" r="3.5" style="fill:none;stroke:#888;stroke-width:1.5"/>`,
    label: "hollow: engine budget only, not enforced",
  },
];

const compactBytes = (value: number) => (value >= GIB ? `${value / GIB}G` : `${value / 2 ** 20}M`);
const memoryAxis = (points: readonly Point[]): Axis => {
  const values = points.map((point) => point.memory_bytes!);
  const lo = Math.min(...values);
  const hi = Math.max(...values);
  return { label: "memory, log scale (M: MiB, G: GiB)", scale: (from, to) => logScale(Math.min(lo / 1.5, hi / 4), Math.max(hi * 1.5, lo * 4), from, to, 2, compactBytes) };
};

/** Whether some series has points at two or more memories: a memory axis has something to show. */
const spansMemory = (points: readonly Point[]) =>
  [...groupBy(points, (point) => `${point.series}|${point.vcpus}`).values()].some((group) => new Set(group.map((point) => point.memory_bytes)).size >= 2);

const timeAxis = (totals: readonly number[], label: string): Axis => {
  const [lo, hi] = totals.length > 0 ? logBounds(totals) : [1, 100];
  return { label, scale: (from, to) => logScale(lo, hi, from, to, 10, (value) => `${value} s`) };
};

const groupBy = <T>(items: readonly T[], key: (item: T) => string): Map<string, T[]> => {
  const groups = new Map<string, T[]>();
  for (const item of items) groups.set(key(item), [...(groups.get(key(item)) ?? []), item]);
  return groups;
};

const cpuKey = (point: Point) => `${point.arch} · ${cpuLabel(point)}`;
/** Points by CPU configuration (`cpuKey`), the fewest CPUs first. */
export function byCpu(points: readonly Point[]): [string, Point[]][] {
  const order = (point: Point) => [point.arch, ...[point.vcpus, point.cores, point.threads].map((count) => String(count ?? 0).padStart(4, "0"))].join("|");
  return [...groupBy(points, cpuKey)].sort(([, a], [, b]) => (order(a[0]!) < order(b[0]!) ? -1 : 1));
}
const linesOf = (points: readonly Point[], xy: (point: Point) => XY): Line[] =>
  [...groupBy(points, (point) => point.series)].map(([, series]) => ({ engine: series[0]!.engine, label: series[0]!.label, points: series.map(xy) }));
const incompleteNote = (point: Point) => `${point.ran}/${QUERIES} ran`;
const tipOf = (point: Point, value: string) =>
  `${point.label}, ${cpuLabel(point)}, ${memoryLabel(point)}: ${value}; ${point.ran}/${QUERIES} queries ran` +
  (point.disturbed > 0 ? `, ${point.disturbed} disturbed` : "");

// ---- A: total time against memory.

export function chartA(points: readonly Point[]): Chart | null {
  const usable = points.filter((point) => point.memory_bytes !== null && point.vcpus !== null);
  if (!spansMemory(usable)) return null;
  const panels = byCpu(usable).map(([title, group]) => ({
    title,
    lines: linesOf(group, (point) => ({
      x: point.memory_bytes!,
      y: point.complete && point.hot_total_ms !== null ? point.hot_total_ms / 1000 : null,
      filled: point.enforced,
      tip: tipOf(point, point.hot_total_ms === null ? "no time" : `total hot ${seconds(point.hot_total_ms)}`),
      note: incompleteNote(point),
    })),
  }));
  const totals = usable.filter((point) => point.complete && point.hot_total_ms !== null).map((point) => point.hot_total_ms! / 1000);
  const body = xyPanels(panels, memoryAxis(usable), timeAxis(totals, "total hot time, 43 queries (log)"), filledHollow);
  return {
    name: "A-time-vs-memory",
    title: "A. Total time against memory",
    svg: figure(
      WIDTH,
      body.height,
      { title: "A. Total time against memory", subtitle: "Lower is faster. A line joins only configurations where all 43 queries ran; the rest sit below the axis with how many did." },
      body.svg,
      captionOf(usable, "Total hot time: the sum over the 43 queries of each one's fastest hot try."),
    ),
  };
}

// ---- B: total time against CPUs.

export function chartB(points: readonly Point[]): Chart | null {
  const usable = points.filter((point) => point.vcpus !== null && point.memory_bytes !== null);
  const counts = (group: readonly Point[]) => new Set(group.map((point) => point.vcpus)).size;
  const memoryOrder = ([, a]: [string, Point[]], [, b]: [string, Point[]]) => a[0]!.arch.localeCompare(b[0]!.arch) || a[0]!.memory_bytes! - b[0]!.memory_bytes!;
  // The three memories measured at the most CPU counts (the larger memory first on a tie), a row
  // of panels in memory order.
  const panelsOf = [...groupBy(usable, (point) => `${point.arch} · ${memoryLabel(point)}`)]
    .filter(([, group]) => counts(group) >= 2)
    .sort((a, b) => counts(b[1]) - counts(a[1]) || memoryOrder(b, a))
    .slice(0, 3)
    .sort(memoryOrder);
  if (panelsOf.length === 0) return null;
  const shown = panelsOf.flatMap(([, group]) => group);
  const vcpus = [...new Set(shown.map((point) => point.vcpus!))].sort((a, b) => a - b);
  const panels = panelsOf.map(([title, group]) => ({
    title,
    lines: linesOf(group, (point) => ({
      x: point.vcpus!,
      y: point.complete && point.hot_total_ms !== null ? point.hot_total_ms / 1000 : null,
      filled: point.enforced,
      tip: tipOf(point, point.hot_total_ms === null ? "no time" : `total hot ${seconds(point.hot_total_ms)}`),
      note: incompleteNote(point),
    })),
  }));
  const totals = shown.filter((point) => point.complete && point.hot_total_ms !== null).map((point) => point.hot_total_ms! / 1000);
  const cpuAxis: Axis = {
    label: "vCPUs the engine may use (log scale)",
    // Ticks at the CPU counts measured, not at powers of two (6 cores is a configuration).
    scale: (from, to) => ({ ...logScale(vcpus[0]! / 1.4, vcpus[vcpus.length - 1]! * 1.4, from, to, 2, String), ticks: vcpus }),
  };
  const body = xyPanels(panels, cpuAxis, timeAxis(totals, "total hot time, 43 queries (log)"), filledHollow);
  return {
    name: "B-time-vs-cpus",
    title: "B. Total time against CPUs",
    svg: figure(
      WIDTH,
      body.height,
      { title: "B. Total time against CPUs", subtitle: "Lower is faster; a line that falls by half as CPUs double scales perfectly. A panel for each of the three memories measured at the most CPU counts; incomplete configurations sit below the axis." },
      body.svg,
      captionOf(shown, "Up to 6 physical cores each run one engine thread a core, on distinct cores; 12 vCPUs use both SMT threads of 6 cores."),
    ),
  };
}

// ---- C: heatmaps of each query's time by memory, per engine.

/** A failed query's mark in a heatmap cell. */
const FAILURE_MARK: Readonly<Partial<Record<Status, string>>> = {
  planning_refusal: "R",
  out_of_memory: "M",
  timeout: "T",
  unsupported: "U",
  execution_failure: "F",
  not_run: "–",
};

export function chartC(points: readonly Point[]): Chart | null {
  const usable = points.filter((point) => point.memory_bytes !== null && point.vcpus !== null);
  if (!spansMemory(usable)) return null;
  // One CPU configuration, the one measured at the most memories (then the most CPUs): a heatmap
  // a query a row reads only at one; chart A has every configuration's totals.
  const ranked = [...groupBy(usable, cpuKey)].sort(
    ([, a], [, b]) => new Set(b.map((point) => point.memory_bytes)).size - new Set(a.map((point) => point.memory_bytes)).size || b[0]!.vcpus! - a[0]!.vcpus!,
  );
  const [cpu, chosen] = ranked[0]!;
  const series = [...groupBy(chosen, (point) => point.series)].sort(
    ([, a], [, b]) => ENGINE_ORDER.indexOf(a[0]!.engine) - ENGINE_ORDER.indexOf(b[0]!.engine) || (a[0]!.label < b[0]!.label ? -1 : 1),
  );
  const columns = [...new Set(chosen.map((point) => point.memory_bytes!))].sort((a, b) => a - b);
  const times = chosen.flatMap((point) => point.records.filter(ran).map(hotMs)).filter((ms): ms is number => ms !== null && ms > 0);
  if (times.length === 0) return null;
  const lo = Math.min(...times);
  const hi = Math.max(...times);
  const bins = 7;
  const bin = (ms: number) => (hi === lo ? 3 : Math.min(bins - 1, Math.floor(((Math.log(Math.max(ms, lo)) - Math.log(lo)) / (Math.log(hi) - Math.log(lo))) * bins)));
  const labelW = 30;
  const cellH = 11;
  const gap = 24;
  const cellW = Math.min(46, Math.floor((WIDTH - 40 - series.length * (labelW + gap)) / Math.max(1, series.length * columns.length)));
  const blockW = labelW + columns.length * cellW;
  const top = 34;
  const blocks = series.map(([, group], at) => {
    const left = 20 + at * (blockW + gap);
    const parts = [
      text(left, 12, group[0]!.label, { weight: 600, size: 12 }),
      ...columns.map((memory, column) => text(left + labelW + column * cellW + cellW / 2, 28, compactBytes(memory), { cls: "ink2", size: 9.5, anchor: "middle" })),
    ];
    for (let query = 0; query < QUERIES; query++) {
      const y = top + query * cellH;
      parts.push(text(left + labelW - 4, y + cellH - 2.5, `Q${query}`, { cls: "ink2", size: 8, anchor: "end" }));
      columns.forEach((memory, column) => {
        const record = group.find((point) => point.memory_bytes === memory)?.records.find((one) => one.query === query);
        if (record === undefined) return;
        const x = left + labelW + column * cellW;
        const ms = ran(record) ? hotMs(record) : null;
        const tip = `<title>${esc(`${group[0]!.label}, Q${query}, ${bytes(memory)}: ${ms === null ? record.status.replaceAll("_", " ") : `${seconds(ms)} hot`}${record.status === "incorrect_answer" ? ", answer differs from DuckDB's" : ""}`)}</title>`;
        const cls = ms === null ? "cell-none" : `s${bin(ms) + 1}`;
        parts.push(`<rect class="${cls}" x="${n(x + 0.5)}" y="${n(y + 0.5)}" width="${n(cellW - 1)}" height="${n(cellH - 1)}" rx="1.5">${tip}</rect>`);
        const mark = ms === null ? (FAILURE_MARK[record.status] ?? "?") : record.status === "incorrect_answer" ? "≠" : "";
        if (mark) parts.push(text(x + cellW / 2, y + cellH - 2.5, mark, { cls: ms === null ? "cell-ink-none" : bin(ms) < 3 ? "cell-ink-dark" : "cell-ink-light", size: 8, anchor: "middle" }));
      });
    }
    return parts.join("");
  });
  const scaleTop = top + QUERIES * cellH + 14;
  const edges = Array.from({ length: bins + 1 }, (_, step) => Math.exp(Math.log(lo) + ((Math.log(hi) - Math.log(lo)) * step) / bins));
  const scale = [
    text(20, scaleTop + 12, "hot time:", { cls: "ink2", size: 10 }),
    ...Array.from({ length: bins }, (_, step) => {
      const x = 80 + step * 74;
      return `<rect class="s${step + 1}" x="${x}" y="${scaleTop + 2}" width="70" height="12" rx="2"/>` + text(x + 35, scaleTop + 27, `${seconds(edges[step]!)}–${seconds(edges[step + 1]!)}`, { cls: "ink2", size: 9, anchor: "middle" });
    }),
    text(80 + bins * 74 + 10, scaleTop + 12, "R refused · M out of memory · T timeout · F failed · U unsupported · ≠ answer differs", { cls: "ink2", size: 9.5 }),
  ];
  return {
    name: "C-heatmap",
    title: "C. Each query's time by memory, per engine",
    svg: figure(
      WIDTH,
      scaleTop + 36,
      {
        title: "C. Each query's time by memory, per engine",
        subtitle: `${cpu}: each query's fastest hot try at each memory, darker slower, on one scale for every engine; a lettered grey cell did not run, and says why. Blank: not measured.`,
      },
      blocks.join("") + scale.join(""),
      captionOf(chosen, "Memory is a hard cgroup limit where the record says so, else the engine's own budget."),
    ),
  };
}

// ---- D: WCOL's speedup over the others.

export function chartD(points: readonly Point[]): Chart | null {
  const metrics = (["hot", "cold"] as const).map((metric) => ({ metric, rows: speedups(points, metric) })).filter((one) => one.rows.length > 0);
  if (metrics.length === 0) return null;
  const configKey = (speedup: Speedup) => `${speedup.wcol.label} · ${speedup.wcol.arch} ${speedup.wcol.cpu_model} · ${cpuLabel(speedup.wcol)} · ${memoryLabel(speedup.wcol)}`;
  const parts: string[] = [];
  let top = 0;
  const all = metrics.flatMap((one) => one.rows.map((row) => row.geomean));
  const [lo, hi] = logBounds([...all, 1], 2.5);
  const labelW = 470;
  const x = logScale(lo, hi, labelW, WIDTH - 60, 10, (value) => `${value}×`);
  const legend = legendOf(
    [{ title: "", lines: [...new Set(metrics.flatMap((one) => one.rows.map((row) => row.other.engine)))].map((engine) => ({ engine, label: `against ${engineName(engine)}`, points: [] })) }],
    [
      { svg: (cx, cy) => `<circle class="ink2" cx="${n(cx)}" cy="${n(cy)}" r="4"/>`, label: "filled: the full workload, all 43 queries" },
      { svg: (cx, cy) => `<circle cx="${n(cx)}" cy="${n(cy)}" r="3.5" style="fill:none;stroke:#888;stroke-width:1.5"/>`, label: "hollow: only the queries both ran (n)" },
    ],
  );
  parts.push(legend.svg);
  top = legend.height + 8;
  for (const { metric, rows } of metrics) {
    // By machine, then CPUs, then memory, smallest first.
    const order = ({ wcol }: Speedup) => [wcol.label, wcol.arch, wcol.cpu_model, String(wcol.vcpus ?? 0).padStart(4, "0"), String(wcol.memory_bytes ?? 0).padStart(16, "0")].join(" ");
    const groups = [...groupBy(rows, configKey)].sort(([, a], [, b]) => (order(a[0]!) < order(b[0]!) ? -1 : 1));
    parts.push(text(20, top + 14, metric === "hot" ? "Hot: each query's fastest hot try" : "Cold: each query's first try, its page cache emptied", { weight: 600, size: 12 }));
    top += 24;
    const rowH = 32;
    const bottom = top + groups.length * rowH;
    parts.push(
      ...x.ticks.map((tick) => `<line class="${tick === 1 ? "ref" : "grid"}" x1="${n(x.at(tick))}" x2="${n(x.at(tick))}" y1="${top}" y2="${bottom}"/>` + text(x.at(tick), bottom + 14, x.format(tick), { cls: "ink2", size: 10, anchor: "middle" })),
      text(x.at(1) - 6, bottom + 28, "← other engine faster", { cls: "ink2", size: 10, anchor: "end" }),
      text(x.at(1) + 6, bottom + 28, "WCOL faster →", { cls: "ink2", size: 10 }),
    );
    groups.forEach(([label, group], at) => {
      const y = top + at * rowH + rowH / 2;
      parts.push(`<line class="grid" x1="${labelW}" x2="${WIDTH - 60}" y1="${n(y)}" y2="${n(y)}"/>`);
      parts.push(text(labelW - 10, y + 4, label.length > 84 ? `${label.slice(0, 83)}…` : label, { cls: "ink2", size: 10, anchor: "end" }));
      // Value labels above the line, or below where the one above would overlap its neighbour;
      // where both would, moved right of the nearer one.
      const laneEnds = [-Infinity, -Infinity];
      for (const speedup of [...group].sort((a, b) => a.geomean - b.geomean)) {
        const tip = `${speedup.wcol.label} against ${speedup.other.label}: ${speedup.geomean.toFixed(2)}× over ${speedup.queries} queries${speedup.full ? " (full workload)" : " (common queries only)"}`;
        const value = `${speedup.geomean.toFixed(2)}×${speedup.full ? "" : ` n=${speedup.queries}`}`;
        const free = laneEnds.findIndex((end) => x.at(speedup.geomean) + 7 >= end + 4);
        const lane = free === -1 ? laneEnds.indexOf(Math.min(...laneEnds)) : free;
        const start = Math.max(x.at(speedup.geomean) + 7, laneEnds[lane]! + 4);
        laneEnds[lane] = start + value.length * 5.6;
        parts.push(marker(speedup.other.engine, x.at(speedup.geomean), y, speedup.full, tip));
        parts.push(text(start, lane === 0 ? y - 5 : y + 12, value, { size: 9.5 }));
      }
    });
    top = bottom + 40;
  }
  const used = [...new Set(metrics.flatMap((one) => one.rows.flatMap((row) => [row.wcol, row.other])))];
  return {
    name: "D-speedup",
    title: "D. WCOL's speedup over each engine",
    svg: figure(
      WIDTH,
      top,
      { title: "D. WCOL's speedup over each engine", subtitle: "The geometric mean over the queries both engines ran of their time over WCOL's, each plus 10 ms as ClickBench adds; right of 1× WCOL is faster. Only engines measured on the same machine and configuration are compared." },
      parts.join(""),
      captionOf(used, "Filled: both engines ran all 43 queries. Hollow: a common subset of n queries, so not the whole workload."),
    ),
  };
}

// ---- E: queries completed against memory.

export function chartE(points: readonly Point[]): Chart | null {
  const usable = points.filter((point) => point.memory_bytes !== null && point.vcpus !== null);
  if (!spansMemory(usable)) return null;
  const panels = byCpu(usable).map(([title, group]) => ({
    title,
    lines: linesOf(group, (point) => ({
      x: point.memory_bytes!,
      y: point.measured === QUERIES ? point.ok : null,
      filled: point.enforced,
      tip: tipOf(point, `${point.verified} answers verified`),
      note: `${point.measured}/${QUERIES} measured`,
    })),
  }));
  const countAxis: Axis = { label: "queries completed (of 43)", scale: (from, to) => linearScale(0, QUERIES, from, to, [0, 10, 20, 30, 43], String) };
  const body = xyPanels(panels, memoryAxis(usable), countAxis, filledHollow);
  return {
    name: "E-queries-vs-memory",
    title: "E. Queries completed against memory",
    svg: figure(
      WIDTH,
      body.height,
      { title: "E. Queries completed against memory", subtitle: "A query counts when it ran within the limits and its answer was not found wrong; a refusal, an out-of-memory stop, a timeout or a wrong answer does not." },
      body.svg,
      captionOf(usable, "Answers are checked against DuckDB's reference answers where one exists; imported DuckDB answers were not checked."),
    ),
  };
}

// ---- F: startup, cold and hot, by configuration.

export function chartF(points: readonly Point[]): Chart | null {
  const usable = points.filter((point) => point.methodology.timing === "clickbench");
  if (usable.length === 0) return null;
  const groups: Point[][] = [];
  for (const point of usable) {
    const group = groups.find((one) => comparable(one[0]!, point));
    if (group) group.push(point);
    else groups.push([point]);
  }
  const rows = groups.flatMap((group) => {
    const scores = coldScores(group);
    return group
      .sort((a, b) => ENGINE_ORDER.indexOf(a.engine) - ENGINE_ORDER.indexOf(b.engine))
      .map((point) => ({ point, group: `${point.arch} · ${cpuLabel(point)} · ${memoryLabel(point)}`, score: point.cold_total_ms === null ? null : (scores.get(point) ?? null) }));
  });
  const metrics: { label: string; value: (row: (typeof rows)[number]) => number | null; format: (value: number) => string; note: (row: (typeof rows)[number]) => string }[] = [
    { label: "Startup, s", value: (row) => (row.point.startup_ms === null ? null : row.point.startup_ms / 1000), format: (v) => v.toFixed(3), note: () => "" },
    { label: "Total cold, s", value: (row) => (row.point.cold_total_ms === null ? null : row.point.cold_total_ms / 1000), format: (v) => v.toFixed(1), note: (row) => (row.point.ran < QUERIES ? ` (${row.point.ran}/43)` : "") },
    { label: "ClickBench cold score", value: (row) => row.score, format: (v) => v.toFixed(2), note: () => "" },
    { label: "Total hot, s", value: (row) => (row.point.hot_total_ms === null ? null : row.point.hot_total_ms / 1000), format: (v) => v.toFixed(1), note: (row) => (row.point.ran < QUERIES ? ` (${row.point.ran}/43)` : "") },
  ];
  const labelW = 300;
  const panelW = (WIDTH - labelW - 30) / metrics.length;
  const rowH = 20;
  const parts: string[] = [];
  let y = 26;
  let previous = "";
  const placed = rows.map((row) => {
    if (row.group !== previous) {
      y += previous === "" ? 0 : 10;
      parts.push(text(20, y + 14, row.group, { weight: 600, size: 11 }));
      y += 20;
      previous = row.group;
    }
    const at = y;
    y += rowH;
    parts.push(text(labelW - 8, at + 14, row.point.label, { cls: "ink2", size: 10, anchor: "end" }));
    return { row, at };
  });
  metrics.forEach((metric, index) => {
    const left = labelW + index * panelW;
    const values = rows.map(metric.value).filter((value): value is number => value !== null);
    const top = Math.max(1e-9, ...values);
    parts.push(text(left + 4, 14, metric.label, { weight: 600, size: 11 }));
    parts.push(`<line class="axis" x1="${n(left + 4)}" x2="${n(left + 4)}" y1="20" y2="${n(y)}"/>`);
    for (const { row, at } of placed) {
      const value = metric.value(row);
      if (value === null) {
        parts.push(text(left + 8, at + 14, "not measured", { cls: "ink2", size: 9.5 }));
        continue;
      }
      const width = Math.max(1, (value / top) * (panelW - 70));
      parts.push(`<rect class="e-${row.point.engine} bar" x="${n(left + 4)}" y="${n(at + 4)}" width="${n(width)}" height="12" rx="2"><title>${esc(`${row.point.label}: ${metric.label} ${metric.format(value)}`)}</title></rect>`);
      parts.push(text(left + 8 + width, at + 14, `${metric.format(value)}${metric.note(row)}`, { size: 9.5 }));
    }
  });
  return {
    name: "F-startup-cold-hot",
    title: "F. Startup, cold and hot",
    svg: figure(
      WIDTH,
      y + 6,
      { title: "F. Startup, cold and hot", subtitle: "ClickBench's measures by configuration: startup, the sum of the cold tries, ClickBench's cold score among the engines measured together (1 is the best), and the sum of the hot times. Lower is better for all four." },
      parts.join(""),
      captionOf(usable, "Cold score: per query, (cold + startup + 10 ms) over the fastest engine's, a missing time counting as twice the engine's slowest (at least 300 s); then the geometric mean. A total over fewer than 43 queries says how many."),
    ),
  };
}

// ---- G: peak memory and spill as memory falls.

export function chartG(points: readonly Point[]): Chart | null {
  const measured = points.filter((point) => point.memory_bytes !== null && point.vcpus !== null && (point.peak_anon_bytes !== null || point.spill_peak_bytes !== null));
  if (!spansMemory(measured)) return null;
  const panels: Panel[] = [];
  const peakPoints = measured.filter((point) => point.peak_anon_bytes !== null);
  const spillPoints = measured.filter((point) => point.spill_peak_bytes !== null);
  for (const [title, group] of byCpu(measured)) {
    const peaks = group.filter((point) => point.peak_anon_bytes !== null);
    if (peaks.length > 0)
      panels.push({
        title: `${title}: peak memory`,
        lines: linesOf(peaks, (point) => ({
          x: point.memory_bytes!,
          y: point.measured === QUERIES ? point.peak_anon_bytes! / GIB : null,
          filled: point.enforced,
          tip: tipOf(point, `peak anon ${bytes(point.peak_anon_bytes!)}`),
          note: `${point.measured}/${QUERIES} measured`,
        })),
      });
    const spills = group.filter((point) => point.spill_peak_bytes !== null);
    if (spills.length > 0)
      panels.push({
        title: `${title}: peak spill`,
        lines: linesOf(spills, (point) => ({
          x: point.memory_bytes!,
          y: point.measured === QUERIES ? point.spill_peak_bytes! / GIB : null,
          filled: point.enforced,
          tip: tipOf(point, `peak spill ${bytes(point.spill_peak_bytes!)}`),
          note: `${point.measured}/${QUERIES} measured`,
        })),
      });
  }
  const top = Math.max(0.001, ...peakPoints.map((point) => point.peak_anon_bytes! / GIB), ...spillPoints.map((point) => point.spill_peak_bytes! / GIB));
  const step = top > 20 ? 10 : top > 8 ? 4 : top > 2 ? 1 : top > 0.5 ? 0.25 : 0.05;
  const ticks = Array.from({ length: Math.floor(top / step) + 2 }, (_, index) => Math.round(index * step * 100) / 100);
  const gibAxis: Axis = { label: "GiB, the most any one query held", scale: (from, to) => linearScale(0, ticks[ticks.length - 1]!, from, to, ticks, (value) => `${value}`) };
  // Each CPU configuration's peak memory and peak spill side by side, a row each.
  const body = xyPanels(panels, memoryAxis(measured), gibAxis, filledHollow, peakPoints.length > 0 && spillPoints.length > 0 ? 2 : undefined);
  return {
    name: "G-memory-and-spill",
    title: "G. Peak memory and spill as memory falls",
    svg: figure(
      WIDTH,
      body.height,
      { title: "G. Peak memory and spill as memory falls", subtitle: "Peak memory: the most anonymous memory (heap, not page cache) any one query's processes held in their cgroup. Peak spill: the largest any one query's spill directory grew. Each against the memory the engine was given." },
      body.svg,
      captionOf(measured, "Page cache is charged to the engine's cgroup and counted in its limit, but not in this peak. Memory is sampled every 50 ms and the spill directory every second, so a peak shorter than that can be missed."),
    ),
  };
}

export const CHARTS = [chartA, chartB, chartC, chartD, chartE, chartF, chartG] as const;
