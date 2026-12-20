/**
 * The matrix's charts (docs/matrix.md), as SVG text, from points (`summary.ts`) and nothing
 * else: no point is interpolated, and a configuration that is incomplete or unmeasured is never
 * joined to a line. Each function takes one machine's points and returns `null` when they
 * cannot support the chart.
 *
 * - A: total hot time against memory, a line per engine series, panels by CPUs.
 * - B: total hot time against CPUs, panels by memory.
 * - C: a heatmap per engine series of CPUs by memory, one colour scale for all.
 * - D: WCOL's geometric-mean speedup over each other engine, over the queries both ran.
 * - E: queries completed against memory.
 * - F: startup, total cold, ClickBench's cold score and total hot, by configuration.
 * - G: the engine's peak memory (cgroup anon) and its spill as memory falls.
 */
import type { Engine } from "./schema.ts";
import { QUERIES } from "./schema.ts";
import { coldScores, comparable, engineName, speedups, type Point, type Speedup } from "./summary.ts";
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
/** A panel's width: three to a row, or wider when there are fewer. */
const panelWidth = (panels: number) => Math.min(520, Math.floor((WIDTH - 20) / Math.max(1, Math.min(3, panels))));
const PLOT = { left: 58, right: 90, top: 26, bottom: 44 };
const STRIP_H = 30;

function legendOf(panels: readonly Panel[], extra: readonly { svg: (x: number, y: number) => string; label: string }[]): { svg: string; height: number } {
  const entries = new Map<string, Engine>();
  for (const panel of panels) for (const line of panel.lines) entries.set(line.label, line.engine);
  const items = [
    ...[...entries].sort(([a, ea], [b, eb]) => ENGINE_ORDER.indexOf(ea) - ENGINE_ORDER.indexOf(eb) || (a < b ? -1 : 1)).map(([label, engine]) => ({
      svg: (x: number, y: number) => marker(engine, x, y, true, label),
      label,
    })),
    ...extra,
  ];
  let x = 26;
  let y = 8;
  const parts: string[] = [];
  for (const item of items) {
    const width = 24 + item.label.length * 6.2;
    if (x + width > WIDTH - 20) {
      x = 26;
      y += 18;
    }
    parts.push(item.svg(x, y), text(x + 10, y + 4, item.label, { cls: "ink2" }));
    x += width + 14;
  }
  return { svg: parts.join(""), height: y + 16 };
}

function xyPanels(panels: readonly Panel[], xAxis: Axis, yAxis: Axis, legendExtra: Parameters<typeof legendOf>[1]): { svg: string; height: number } {
  const legend = legendOf(panels, legendExtra);
  const columns = Math.min(3, panels.length);
  const panelW = panelWidth(panels.length);
  const strips = Math.max(0, ...panels.map((panel) => panel.lines.filter((line) => line.points.some((point) => point.y === null)).length));
  const panelH = PANEL_H + strips * STRIP_H;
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
      const stripY = bottom + 44 + strip * STRIP_H;
      if (missing.length > 0) strip += 1;
      return [
        segments.length > 0 ? `<path class="e-${line.engine} line" d="${segments.join("")}"/>` : "",
        ...drawn.map((point) => marker(line.engine, x.at(point.x), y.at(point.y!), point.filled, point.tip)),
        ...missing.map((point) => marker(line.engine, x.at(point.x), stripY, point.filled, point.tip) + text(x.at(point.x), stripY + 15, point.note, { cls: "ink2", size: 9.5, anchor: "middle" })),
      ].join("");
    });
    // Direct labels at the lines' last points, pushed apart where they would touch.
    ends.sort((a, b) => a.y - b.y);
    for (let index = 1; index < ends.length; index++) ends[index]!.y = Math.max(ends[index]!.y, ends[index - 1]!.y + 12);
    const labels = ends.map((end) => text(panelW - PLOT.right + 8, end.y + 4, end.label, { size: 10 }));
    const stripLabel = strip > 0 ? text(PLOT.left - 10, bottom + 48, "not all ran:", { cls: "ink2", size: 9.5, anchor: "end" }) : "";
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
const linesOf = (points: readonly Point[], xy: (point: Point) => XY): Line[] =>
  [...groupBy(points, (point) => point.series)].map(([, series]) => ({ engine: series[0]!.engine, label: series[0]!.label, points: series.map(xy) }));
const incompleteNote = (point: Point) => `${point.ran}/${QUERIES}`;
const tipOf = (point: Point, value: string) =>
  `${point.label}, ${cpuLabel(point)}, ${memoryLabel(point)}: ${value}; ${point.ran}/${QUERIES} queries ran` +
  (point.disturbed > 0 ? `, ${point.disturbed} disturbed` : "");

// ---- A: total time against memory.

export function chartA(points: readonly Point[]): Chart | null {
  const usable = points.filter((point) => point.memory_bytes !== null && point.vcpus !== null);
  if (!spansMemory(usable)) return null;
  const panels = [...groupBy(usable, cpuKey)].sort(([a], [b]) => (a < b ? -1 : 1)).map(([title, group]) => ({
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
  const byMemory = groupBy(usable, (point) => `${point.arch} · ${memoryLabel(point)}`);
  const preferred = [1, 4, 16].map((gib) => gib * GIB);
  const spread = [...byMemory].filter(([, group]) => new Set(group.map((point) => point.vcpus)).size >= 2);
  const chosen = spread.filter(([, group]) => preferred.includes(group[0]!.memory_bytes!));
  const panelsOf = (chosen.length > 0 ? chosen : spread).slice(0, 6);
  if (panelsOf.length === 0) return null;
  const shown = panelsOf.flatMap(([, group]) => group);
  const vcpus = shown.map((point) => point.vcpus!);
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
    scale: (from, to) => logScale(Math.min(...vcpus) / 1.4, Math.max(...vcpus) * 1.4, from, to, 2, (value) => String(value)),
  };
  const body = xyPanels(panels, cpuAxis, timeAxis(totals, "total hot time, 43 queries (log)"), filledHollow);
  return {
    name: "B-time-vs-cpus",
    title: "B. Total time against CPUs",
    svg: figure(
      WIDTH,
      body.height,
      { title: "B. Total time against CPUs", subtitle: "Lower is faster; a line that falls by half as CPUs double scales perfectly. Incomplete configurations sit below the axis." },
      body.svg,
      captionOf(shown, "Up to 6 physical cores each run one engine thread a core, on distinct cores; 12 vCPUs use both SMT threads of 6 cores."),
    ),
  };
}

// ---- C: heatmaps of CPUs by memory.

export function chartC(points: readonly Point[]): Chart | null {
  const usable = points.filter((point) => point.memory_bytes !== null && point.vcpus !== null);
  const series = [...groupBy(usable, (point) => point.series)].sort(
    ([, a], [, b]) => ENGINE_ORDER.indexOf(a[0]!.engine) - ENGINE_ORDER.indexOf(b[0]!.engine) || (a[0]!.label < b[0]!.label ? -1 : 1),
  );
  const rows = [...new Set(usable.map(cpuKey))].sort((a, b) => {
    const at = (key: string) => usable.find((point) => cpuKey(point) === key)!;
    return at(a).arch.localeCompare(at(b).arch) || at(a).vcpus! - at(b).vcpus! || (a < b ? -1 : 1);
  });
  const columns = [...new Set(usable.map((point) => point.memory_bytes!))].sort((a, b) => a - b);
  if (!spansMemory(usable)) return null;
  const totals = usable.filter((point) => point.complete && point.hot_total_ms !== null).map((point) => point.hot_total_ms!);
  const [lo, hi] = totals.length > 0 ? [Math.min(...totals), Math.max(...totals)] : [1, 2];
  const bins = 7;
  const bin = (ms: number) => (hi === lo ? 3 : Math.min(bins - 1, Math.floor(((Math.log(ms) - Math.log(lo)) / (Math.log(hi) - Math.log(lo))) * bins)));
  const cellW = Math.min(72, Math.floor((WIDTH - 60 - 190) / Math.max(1, columns.length)));
  const cellH = 26;
  const rowLabelW = 190;
  const panelH = 34 + rows.length * cellH + 34;
  const cards = series.map(([, group], at) => {
    const top = at * (panelH + 10);
    const head = text(20, top + 16, `${group[0]!.label}`, { weight: 600, size: 12 });
    const header = columns.map((memory, column) => text(20 + rowLabelW + column * cellW + cellW / 2, top + 30, bytes(memory), { cls: "ink2", size: 10, anchor: "middle" }));
    const cells = rows.flatMap((row, rowAt) => {
      const y = top + 36 + rowAt * cellH;
      const label = text(20 + rowLabelW - 8, y + cellH / 2 + 4, row, { cls: "ink2", size: 10, anchor: "end" });
      return [
        label,
        ...columns.map((memory, column) => {
          const point = group.find((one) => cpuKey(one) === row && one.memory_bytes === memory);
          if (point === undefined) return "";
          const x = 20 + rowLabelW + column * cellW;
          const tip = `<title>${esc(tipOf(point, point.hot_total_ms === null ? "no time" : `total hot ${seconds(point.hot_total_ms)}`))}</title>`;
          const rect = (cls: string) => `<rect class="${cls}" x="${n(x + 1)}" y="${n(y + 1)}" width="${cellW - 2}" height="${cellH - 2}" rx="3">${tip}</rect>`;
          if (!point.complete || point.hot_total_ms === null) {
            return rect("cell-none") + text(x + cellW / 2, y + cellH / 2 + 4, `${point.ran}/${QUERIES}`, { size: 10, anchor: "middle" });
          }
          const step = bin(point.hot_total_ms);
          const ink = step >= 3 ? "cell-ink-light" : "cell-ink-dark";
          const label = point.hot_total_ms / 1000 >= 100 ? `${Math.round(point.hot_total_ms / 1000)}` : (point.hot_total_ms / 1000).toFixed(1);
          return rect(`s${step + 1}`) + text(x + cellW / 2, y + cellH / 2 + 4, `${label}${point.enforced ? "" : "*"}`, { cls: ink, size: 10, anchor: "middle" });
        }),
      ];
    });
    return head + header.join("") + cells.join("");
  });
  const scaleTop = series.length * (panelH + 10);
  const edges = Array.from({ length: bins + 1 }, (_, step) => Math.exp(Math.log(lo) + ((Math.log(hi) - Math.log(lo)) * step) / bins));
  const scale = [
    text(20, scaleTop + 14, "total hot time, seconds:", { cls: "ink2", size: 10 }),
    ...Array.from({ length: bins }, (_, step) => {
      const x = 160 + step * 64;
      return `<rect class="s${step + 1}" x="${x}" y="${scaleTop + 4}" width="60" height="14" rx="2"/>` + text(x + 30, scaleTop + 30, `${(edges[step]! / 1000).toFixed(0)}–${(edges[step + 1]! / 1000).toFixed(0)}`, { cls: "ink2", size: 9.5, anchor: "middle" });
    }),
    `<rect class="cell-none" x="${160 + bins * 64 + 16}" y="${scaleTop + 4}" width="60" height="14" rx="2"/>`,
    text(160 + bins * 64 + 46, scaleTop + 30, "k/43: incomplete", { cls: "ink2", size: 9.5, anchor: "middle" }),
  ];
  return {
    name: "C-heatmap",
    title: "C. CPUs by memory, per engine",
    svg: figure(
      WIDTH,
      scaleTop + 40,
      { title: "C. CPUs by memory, per engine", subtitle: "Each cell is the total hot time in seconds where all 43 queries ran (darker is slower, one scale for every engine), or how many ran; blank where not measured." },
      cards.join("") + scale.join(""),
      captionOf(usable, "* marks a configuration whose memory was the engine's own budget, not a hard cgroup limit."),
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
    const groups = [...groupBy(rows, configKey)].sort(([a], [b]) => (a < b ? -1 : 1));
    parts.push(text(20, top + 14, metric === "hot" ? "Hot: each query's fastest hot try" : "Cold: each query's first try, its page cache emptied", { weight: 600, size: 12 }));
    top += 24;
    const bottom = top + groups.length * 22;
    parts.push(
      ...x.ticks.map((tick) => `<line class="${tick === 1 ? "ref" : "grid"}" x1="${n(x.at(tick))}" x2="${n(x.at(tick))}" y1="${top}" y2="${bottom}"/>` + text(x.at(tick), bottom + 14, x.format(tick), { cls: "ink2", size: 10, anchor: "middle" })),
      text(x.at(1) - 6, bottom + 28, "← other engine faster", { cls: "ink2", size: 10, anchor: "end" }),
      text(x.at(1) + 6, bottom + 28, "WCOL faster →", { cls: "ink2", size: 10 }),
    );
    groups.forEach(([label, group], at) => {
      const y = top + at * 22 + 11;
      parts.push(`<line class="grid" x1="${labelW}" x2="${WIDTH - 60}" y1="${n(y)}" y2="${n(y)}"/>`);
      parts.push(text(labelW - 10, y + 4, label.length > 84 ? `${label.slice(0, 83)}…` : label, { cls: "ink2", size: 10, anchor: "end" }));
      for (const speedup of group.sort((a, b) => ENGINE_ORDER.indexOf(a.other.engine) - ENGINE_ORDER.indexOf(b.other.engine))) {
        const tip = `${speedup.wcol.label} against ${speedup.other.label}: ${speedup.geomean.toFixed(2)}× over ${speedup.queries} queries${speedup.full ? " (full workload)" : " (common queries only)"}`;
        parts.push(marker(speedup.other.engine, x.at(speedup.geomean), y, speedup.full, tip));
        parts.push(text(x.at(speedup.geomean) + 8, y - 4, `${speedup.geomean.toFixed(2)}×${speedup.full ? "" : ` n=${speedup.queries}`}`, { size: 9.5 }));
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
  const panels = [...groupBy(usable, cpuKey)].sort(([a], [b]) => (a < b ? -1 : 1)).map(([title, group]) => ({
    title,
    lines: linesOf(group, (point) => ({ x: point.memory_bytes!, y: point.ok, filled: point.enforced, tip: tipOf(point, `${point.verified} answers verified`), note: "" })),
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
  for (const [title, group] of [...groupBy(measured, cpuKey)].sort(([a], [b]) => (a < b ? -1 : 1))) {
    const peaks = group.filter((point) => point.peak_anon_bytes !== null);
    if (peaks.length > 0)
      panels.push({
        title: `${title}: peak memory`,
        lines: linesOf(peaks, (point) => ({ x: point.memory_bytes!, y: point.peak_anon_bytes! / GIB, filled: point.enforced, tip: tipOf(point, `peak anon ${bytes(point.peak_anon_bytes!)}`), note: "" })),
      });
    const spills = group.filter((point) => point.spill_peak_bytes !== null);
    if (spills.length > 0)
      panels.push({
        title: `${title}: peak spill`,
        lines: linesOf(spills, (point) => ({ x: point.memory_bytes!, y: point.spill_peak_bytes! / GIB, filled: point.enforced, tip: tipOf(point, `peak spill ${bytes(point.spill_peak_bytes!)}`), note: "" })),
      });
  }
  const top = Math.max(0.001, ...peakPoints.map((point) => point.peak_anon_bytes! / GIB), ...spillPoints.map((point) => point.spill_peak_bytes! / GIB));
  const step = top > 20 ? 10 : top > 8 ? 4 : top > 2 ? 1 : top > 0.5 ? 0.25 : 0.05;
  const ticks = Array.from({ length: Math.floor(top / step) + 2 }, (_, index) => Math.round(index * step * 100) / 100);
  const gibAxis: Axis = { label: "GiB, the most any one query held", scale: (from, to) => linearScale(0, ticks[ticks.length - 1]!, from, to, ticks, (value) => `${value}`) };
  const body = xyPanels(panels, memoryAxis(measured), gibAxis, filledHollow);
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
