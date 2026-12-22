import fs from "node:fs";
import path from "node:path";

export type BenchRow = {
  query: string;
  wcol_ms: number;
  duckdb_ms: number;
  ratio: number;
  answer: string;
  spilled: number;
};

export type BenchRun = {
  file: string;
  commit: string;
  date: string;
  run: string;
  arch: string;
  machine: string;
  cpu: string;
  threads: number;
  budget_gib: number;
  duckdb: string;
  rows: BenchRow[];
  geoMean: number;
  geoMeanNoMeta: number;
  wcolTotal: number;
  duckTotal: number;
  wcolFaster: number;
};

export type ComparisonRow = {
  date: string;
  machine: string;
  threads: number;
  budget_gib: number;
  commit: string;
  duckdb: string;
  query: string;
  wcol_ms: number;
  duck_ms: number;
  source: string;
  wcol_result: string;
  duck_result: string;
};

export type ClickHouseLabSummary = {
  arch: string;
  cpu: string;
  commit: string;
  run: string;
  clickhouseTotal: number;
  wcolTotal: number;
  duckTotal: number;
  wcolVsChGeo: number;
  duckVsChGeo: number;
  wcolFasterThanCh: number;
  count: number;
  /** The five queries where WCOL took the most times ClickHouse's time, largest first. */
  largestDeficits: { query: string; ratio: number }[];
};

export type CloudflareAthenaSummary = {
  mode: "cold" | "hot";
  commit: string;
  date: string;
  completed: number;
  failedQueries: string[];
  wcolTotal: number;
  athenaTotal: number;
  geoMean: number;
  wcolFaster: number;
  serverTotal?: number;
  serverGeoMean?: number;
  serverFaster?: number;
};

export type WasmSizeEntry = {
  label: string;
  sublabel: string;
  rawBytes: number;
  gzipBytes: number;
  gzipBudget: number | null;
  commit: string;
  run: string;
  date: string;
};

function parseCsvLine(line: string): string[] {
  const out: string[] = [];
  let cur = "";
  let q = false;
  for (let i = 0; i < line.length; i++) {
    const c = line[i]!;
    if (q) {
      if (c === '"') {
        if (line[i + 1] === '"') {
          cur += '"';
          i++;
        } else q = false;
      } else cur += c;
    } else if (c === '"') q = true;
    else if (c === ",") {
      out.push(cur);
      cur = "";
    } else cur += c;
  }
  out.push(cur);
  return out;
}

function parseCsv(csvPath: string): { header: string[]; rows: string[][] } {
  const text = fs.readFileSync(csvPath, "utf8").replace(/\r\n/g, "\n").trim();
  const lines = text.split("\n");
  const header = parseCsvLine(lines[0]!);
  const rows = lines.slice(1).filter(Boolean).map(parseCsvLine);
  return { header, rows };
}

export function geomean(vals: number[]): number {
  const pos = vals.filter((x) => Number.isFinite(x) && x > 0);
  return Math.exp(pos.reduce((s, r) => s + Math.log(r), 0) / pos.length);
}

function extractCpu(machine: string): string {
  const parts = machine.split(",").map((s) => s.trim());
  return parts.length >= 2 ? parts[1]! : machine;
}

function escapeXml(s: string): string {
  return s
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

/** Load a `ci-full-hits-*.csv`, splitting rows cleanly by architecture (x86-64, arm64). */
export function loadCiFullHitsByArch(csvPath: string): BenchRun[] {
  const { header, rows } = parseCsv(csvPath);
  const idx = (name: string) => {
    const i = header.indexOf(name);
    if (i < 0) throw new Error(`column ${name} missing in ${csvPath}`);
    return i;
  };
  const grouped = new Map<string, { meta: Partial<BenchRun>; rows: BenchRow[] }>();
  for (const cols of rows) {
    const arch = cols[idx("arch")]!;
    let entry = grouped.get(arch);
    if (!entry) {
      const machine = cols[idx("machine")]!;
      entry = {
        meta: {
          file: path.basename(csvPath),
          date: cols[idx("date")]!,
          commit: cols[idx("commit")]!,
          run: cols[idx("run")]!,
          arch,
          machine,
          cpu: extractCpu(machine),
          threads: Number(cols[idx("threads")]),
          budget_gib: Number(cols[idx("budget_gib")]),
          duckdb: cols[idx("duckdb")]!,
        },
        rows: [],
      };
      grouped.set(arch, entry);
    }
    entry.rows.push({
      query: cols[idx("query")]!,
      wcol_ms: Number(cols[idx("wcol_ms")]),
      duckdb_ms: Number(cols[idx("duckdb_ms")]),
      ratio: Number(cols[idx("ratio_plus_10ms")]),
      answer: cols[idx("wcol_answer")]!,
      spilled: Number(cols[idx("wcol_spilled_bytes")] || 0),
    });
  }
  return [...grouped.values()].map(({ meta, rows: archRows }) => {
    const ratios = archRows.map((r) => r.ratio);
    const noMeta = archRows.filter((r) => r.query !== "Q0" && r.query !== "Q6").map((r) => r.ratio);
    return {
      ...(meta as BenchRun),
      rows: archRows,
      geoMean: geomean(ratios),
      geoMeanNoMeta: geomean(noMeta),
      wcolTotal: archRows.reduce((s, r) => s + r.wcol_ms, 0) / 1000,
      duckTotal: archRows.reduce((s, r) => s + r.duckdb_ms, 0) / 1000,
      wcolFaster: archRows.filter((r) => r.ratio < 1).length,
    };
  });
}

export function loadAllCiRuns(resultsDir: string): { latestFile: string; latest: { x86: BenchRun; arm: BenchRun | null }; history: BenchRun[] } {
  const files = fs
    .readdirSync(resultsDir)
    .filter((f) => /^ci-full-hits-[a-f0-9]+\.csv$/.test(f))
    .map((f) => path.join(resultsDir, f));
  if (files.length === 0) throw new Error("no ci-full-hits-*.csv in docs/results");
  const all = files.flatMap((f) => loadCiFullHitsByArch(f));
  // GitHub run ids grow with time, so they order runs without a hand-kept list.
  all.sort((a, b) => a.date.localeCompare(b.date) || Number(a.run) - Number(b.run));
  const latestX86 = [...all].reverse().find((r) => r.arch === "x86-64");
  if (!latestX86) throw new Error("no x86-64 CI run found");
  const latestArm = all.find((r) => r.file === latestX86.file && r.arch === "arm64") ?? null;
  return { latestFile: latestX86.file, latest: { x86: latestX86, arm: latestArm }, history: all };
}

export function loadDuckdbComparisons(csvPath: string): ComparisonRow[] {
  const { header, rows } = parseCsv(csvPath);
  const idx = (name: string) => header.indexOf(name);
  return rows.map((c) => ({
    date: c[idx("date")]!,
    machine: c[idx("machine")]!,
    threads: Number(c[idx("threads")]),
    budget_gib: Number(c[idx("budget_gib")]),
    commit: c[idx("wcol_commit")]!,
    duckdb: c[idx("duckdb")]!,
    query: c[idx("query")]!,
    wcol_ms: Number(c[idx("wcol_ms")]),
    duck_ms: Number(c[idx("duckdb_ms")]),
    source: c[idx("source")]!,
    wcol_result: c[idx("wcol_result")]!,
    duck_result: c[idx("duckdb_result")]!,
  }));
}

/** Run B: core-count scaling on GCP c4n-standard-48-lssd, 8 GiB, 33 queries. */
export function scalingFromComparisons(rows: ComparisonRow[]): { threads: number; wcol: number; duck: number; queries: number }[] {
  const scale = rows.filter(
    (r) => r.source.includes("c4n-a2a-scale") && r.wcol_result === "match" && r.duck_result === "ok",
  );
  const byThreads = new Map<number, { wcol: number; duck: number; queries: number }>();
  for (const r of scale) {
    const cur = byThreads.get(r.threads) ?? { wcol: 0, duck: 0, queries: 0 };
    cur.wcol += r.wcol_ms;
    cur.duck += r.duck_ms;
    cur.queries += 1;
    byThreads.set(r.threads, cur);
  }
  return [...byThreads.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([threads, v]) => ({ threads, wcol: v.wcol / 1000, duck: v.duck / 1000, queries: v.queries }));
}

/** Run C: memory budget sweep at 16 cores (strict intersection of queries completed by both engines at all budgets). */
export function memorySweepFromComparisons(rows: ComparisonRow[]): {
  points: { budgetGib: number; wcol: number; duck: number }[];
  commonQueries: number;
  q33WcolAt2GiB: number | null;
  q32At2GiB: { wcol: number; duck: number } | null;
  refusedAt2GiB: string[];
} {
  const mem = rows.filter((r) => r.threads === 16 && r.source.includes("c4n-budgets"));
  const budgets = [...new Set(mem.map((r) => r.budget_gib))].sort((a, b) => a - b);
  const okByBudget = new Map<number, Set<string>>();
  for (const b of budgets) {
    okByBudget.set(
      b,
      new Set(
        mem
          .filter((r) => r.budget_gib === b && r.wcol_result === "match" && r.duck_result === "ok" && Number.isFinite(r.wcol_ms) && Number.isFinite(r.duck_ms))
          .map((r) => r.query),
      ),
    );
  }
  const first = okByBudget.get(budgets[0]!) ?? new Set<string>();
  const common = new Set([...first].filter((q) => budgets.every((b) => okByBudget.get(b)?.has(q))));

  const points = budgets.map((budgetGib) => {
    const sub = mem.filter((r) => r.budget_gib === budgetGib && common.has(r.query));
    return {
      budgetGib,
      wcol: sub.reduce((s, r) => s + r.wcol_ms, 0) / 1000,
      duck: sub.reduce((s, r) => s + r.duck_ms, 0) / 1000,
    };
  });

  const q33 = mem.find((r) => r.budget_gib === 2 && r.query === "Q33");
  const q32 = mem.find((r) => r.budget_gib === 2 && r.query === "Q32");
  const refusedAt2GiB = mem
    .filter((r) => r.budget_gib === 2 && r.wcol_result.startsWith("refused"))
    .map((r) => r.query);

  return {
    points,
    commonQueries: common.size,
    q33WcolAt2GiB: q33 && Number.isFinite(q33.wcol_ms) ? q33.wcol_ms / 1000 : null,
    q32At2GiB: q32 ? { wcol: q32.wcol_ms / 1000, duck: q32.duck_ms / 1000 } : null,
    refusedAt2GiB,
  };
}

export function loadClickHouseLab(csvPath: string): ClickHouseLabSummary[] {
  const { header, rows } = parseCsv(csvPath);
  const idx = (name: string) => header.indexOf(name);
  const byArch = new Map<string, string[][]>();
  for (const r of rows) {
    const arch = r[idx("arch")]!;
    const list = byArch.get(arch) ?? [];
    list.push(r);
    byArch.set(arch, list);
  }
  return [...byArch.entries()].map(([arch, list]) => {
    const ch = list.map((r) => Number(r[idx("clickhouse_ms")]));
    const wc = list.map((r) => Number(r[idx("wcol_ms")]));
    const dk = list.map((r) => Number(r[idx("duckdb_ms")]));
    const wcolVsCh = list.map((r) => Number(r[idx("wcol_over_clickhouse_plus_10ms")]));
    const duckVsCh = list.map((r) => Number(r[idx("duckdb_over_clickhouse_plus_10ms")]));
    return {
      arch,
      cpu: extractCpu(list[0]![idx("machine")]!),
      commit: list[0]![idx("commit")]!,
      run: list[0]![idx("run")]!,
      clickhouseTotal: ch.reduce((s, x) => s + x, 0) / 1000,
      wcolTotal: wc.reduce((s, x) => s + x, 0) / 1000,
      duckTotal: dk.reduce((s, x) => s + x, 0) / 1000,
      wcolVsChGeo: geomean(wcolVsCh),
      duckVsChGeo: geomean(duckVsCh),
      wcolFasterThanCh: wcolVsCh.filter((x) => x < 1).length,
      count: list.length,
      largestDeficits: list
        .map((r, i) => ({ query: r[idx("query")]!, ratio: wcolVsCh[i]! }))
        .sort((a, b) => b.ratio - a.ratio)
        .slice(0, 5),
    };
  });
}

export function loadCloudflareAthena(csvPath: string, mode: "cold" | "hot"): CloudflareAthenaSummary {
  const { header, rows } = parseCsv(csvPath);
  const idx = (name: string) => header.indexOf(name);
  const timeCol = mode === "cold" ? "best_s" : "hot_s";
  const ratioCol = mode === "cold" ? "ratio" : "hot_ratio";
  const okRows: string[][] = [];
  const failedQueries: string[] = [];
  for (const r of rows) {
    const val = Number(r[idx(timeCol)]);
    if (r[idx(timeCol)] && Number.isFinite(val) && val > 0) okRows.push(r);
    else failedQueries.push(r[idx("query")]!);
  }
  const wcolTotal = okRows.reduce((s, r) => s + Number(r[idx(timeCol)]), 0);
  const athenaTotal = okRows.reduce((s, r) => s + Number(r[idx("athena_hot_s")]), 0);
  const ratios = okRows.map((r) => Number(r[idx(ratioCol)]));
  const out: CloudflareAthenaSummary = {
    mode,
    commit: mode === "cold" ? rows[0]![idx("commit")]! : rows[0]![idx("build")]!.split(" ")[0]!,
    date: rows[0]![idx("date")]!,
    completed: okRows.length,
    failedQueries,
    wcolTotal,
    athenaTotal,
    geoMean: geomean(ratios),
    wcolFaster: ratios.filter((x) => x < 1).length,
  };
  if (mode === "hot") {
    const serverTotals = okRows.map((r) => Number(r[idx("server_hot_s")]));
    const serverRatios = okRows.map((r) => Number(r[idx("server_ratio")]));
    out.serverTotal = serverTotals.reduce((s, x) => s + x, 0);
    out.serverGeoMean = geomean(serverRatios);
    out.serverFaster = serverRatios.filter((x) => x < 1).length;
  }
  return out;
}

export type FeatureMatrix = { commit: string; run: string; queries: number; answered: number };

/** How many of the randomized queries WCOL answers, all as DuckDB does (`docs/results/feature-matrix.csv`). */
export function featureMatrix(csvPath: string): FeatureMatrix {
  const { header, rows } = parseCsv(csvPath);
  const col = (name: string) => rows[0]![header.indexOf(name)]!;
  return { commit: col("commit"), run: col("run"), queries: Number(col("queries")), answered: Number(col("answered")) };
}

/** Wasm sizes as CI's `npm run build` printed them (`docs/results/wasm-sizes.csv`). */
export function wasmSizeData(csvPath: string): WasmSizeEntry[] {
  const { header, rows } = parseCsv(csvPath);
  const col = (r: string[], name: string) => r[header.indexOf(name)] ?? "";
  return rows.map((r) => {
    const node = col(r, "artifact") === "wcol_node.wasm";
    const ceiling = col(r, "gzip_ceiling");
    return {
      label: col(r, "artifact"),
      sublabel: node ? "scanner, reducer (default Snappy build)" : "planner + finaliser",
      rawBytes: Number(col(r, "raw_bytes")),
      gzipBytes: Number(col(r, "gzip_bytes")),
      gzipBudget: ceiling ? Number(ceiling) : null,
      commit: col(r, "commit"),
      run: col(r, "run"),
      date: col(r, "date"),
    };
  });
}

// ============================================================================
// Publication-grade SVG charts
// ============================================================================

/** Memory budget sweep: line + point plot with direct labels & 2 GiB annotation. */
export function memoryBudgetSvg(
  sweep: ReturnType<typeof memorySweepFromComparisons>,
): string {
  const W = 760;
  const H = 340;
  const pad = { l: 58, r: 34, t: 74, b: 64 };
  const cw = W - pad.l - pad.r;
  const ch = H - pad.t - pad.b;
  const yMax = 32;
  const yPos = (s: number) => pad.t + ch - (s / yMax) * ch;
  // Equal categorical spacing on log-doubling budgets (2, 8, 16, 32, 64 GiB)
  const xs = sweep.points.map((_, i) => pad.l + 44 + (i * (cw - 88)) / (sweep.points.length - 1));

  const gridLines = [0, 5, 10, 15, 20, 25, 30]
    .map((v) => {
      const yy = yPos(v);
      return `<line x1="${pad.l}" x2="${W - pad.r}" y1="${yy.toFixed(1)}" y2="${yy.toFixed(1)}" stroke="${v === 0 ? "#9b9387" : "#e3ddd2"}" stroke-width="${v === 0 ? 1.2 : 1}"/>
  <text class="tick" x="${pad.l - 10}" y="${(yy + 3.5).toFixed(1)}" text-anchor="end">${v} s</text>`;
    })
    .join("\n  ");

  const duckPath = sweep.points
    .map((p, i) => `${i === 0 ? "M" : "L"}${xs[i]!.toFixed(1)} ${yPos(p.duck).toFixed(1)}`)
    .join(" ");
  const wcolPath = sweep.points
    .map((p, i) => `${i === 0 ? "M" : "L"}${xs[i]!.toFixed(1)} ${yPos(p.wcol).toFixed(1)}`)
    .join(" ");

  const xTicks = sweep.points
    .map((p, i) => {
      const x = xs[i]!;
      return `<line x1="${x.toFixed(1)}" x2="${x.toFixed(1)}" y1="${pad.t + ch}" y2="${pad.t + ch + 5}" stroke="#9b9387" stroke-width="1"/>
  <text class="xtick" x="${x.toFixed(1)}" y="${pad.t + ch + 21}" text-anchor="middle">${p.budgetGib} GiB</text>`;
    })
    .join("\n  ");

  const wcolPts = sweep.points
    .map((p, i) => {
      const x = xs[i]!;
      const y = yPos(p.wcol);
      // Place WCOL label above line at 8..64 (where WCOL > DuckDB) and below line at 2 GiB (where WCOL < DuckDB)
      const dy = i === 0 ? 17 : -11;
      return `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="4.2" fill="#3d5a80" stroke="#f7f5f0" stroke-width="1.5"/>
  <text class="val-wcol" x="${x.toFixed(1)}" y="${(y + dy).toFixed(1)}" text-anchor="middle">${p.wcol.toFixed(1)} s</text>`;
    })
    .join("\n  ");

  const duckPts = sweep.points
    .map((p, i) => {
      const x = xs[i]!;
      const y = yPos(p.duck);
      const dy = i === 0 ? -11 : 17;
      return `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="4.2" fill="#9c6644" stroke="#f7f5f0" stroke-width="1.5"/>
  <text class="val-duck" x="${x.toFixed(1)}" y="${(y + dy).toFixed(1)}" text-anchor="middle">${p.duck.toFixed(1)} s</text>`;
    })
    .join("\n  ");

  // Highlight vertical band at 2 GiB
  const x2 = xs[0]!;
  // Place callout cleanly in open upper-right quadrant (above 16..64 GiB curves)
  const calloutX = 290;
  const calloutY = pad.t + 8;
  const calloutW = 430;
  const calloutH = 54;

  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="Total time by memory budget for 29 ClickBench queries at 16 cores">
  <style>
    text { font-family: ui-monospace, "SF Mono", Menlo, Consolas, monospace; }
    .bg { fill: #f7f5f0; stroke: #d8d2c8; stroke-width: 1; }
    .title { font-family: system-ui, -apple-system, sans-serif; font-size: 13.5px; font-weight: 600; fill: #1a1a1a; }
    .sub { font-size: 9px; fill: #5a564e; }
    .tick { font-size: 9.5px; fill: #5a564e; }
    .xtick { font-size: 10px; font-weight: 600; fill: #1a1a1a; }
    .val-wcol { font-size: 9.5px; font-weight: 700; fill: #2c4563; }
    .val-duck { font-size: 9.5px; font-weight: 700; fill: #855232; }
    .note { font-size: 8.8px; fill: #5a564e; }
    .leg { font-size: 10px; font-weight: 600; fill: #1a1a1a; }
  </style>
  <rect class="bg" x="0.5" y="0.5" width="${W - 1}" height="${H - 1}" rx="3"/>
  <text class="title" x="20" y="27">Total execution time vs memory budget (${sweep.commonQueries} ClickBench queries, 16 cores)</text>
  <text class="sub" x="20" y="43">Full hits (100M rows) · GCP c4n-standard-48-lssd (Xeon 8581C, NVMe) · WCOL a2a62a3 vs DuckDB 1.3.2 · Lower is better</text>

  <!-- Legend -->
  <line x1="20" y1="59" x2="40" y2="59" stroke="#3d5a80" stroke-width="2.4"/>
  <circle cx="30" cy="59" r="3.2" fill="#3d5a80"/>
  <text class="leg" x="46" y="62.5">WCOL (a2a62a3)</text>
  <line x1="176" y1="59" x2="196" y2="59" stroke="#9c6644" stroke-width="2.4"/>
  <circle cx="186" cy="59" r="3.2" fill="#9c6644"/>
  <text class="leg" x="202" y="62.5">DuckDB 1.3.2</text>

  <!-- Subtle pressure zone at 2 GiB -->
  <rect x="${(x2 - 28).toFixed(1)}" y="${pad.t}" width="56" height="${ch}" fill="#efe9de" opacity="0.7"/>

  ${gridLines}
  ${xTicks}

  <path d="${duckPath}" fill="none" stroke="#9c6644" stroke-width="2.2" stroke-linejoin="round"/>
  <path d="${wcolPath}" fill="none" stroke="#3d5a80" stroke-width="2.4" stroke-linejoin="round"/>

  ${duckPts}
  ${wcolPts}

  <!-- Subtle leader from 2 GiB DuckDB peak to callout box -->
  <line x1="${(x2 + 12).toFixed(1)}" y1="${yPos(27.7).toFixed(1)}" x2="${calloutX}" y2="${(calloutY + 18).toFixed(1)}" stroke="#c5beb1" stroke-width="1" stroke-dasharray="3 2"/>

  <!-- Callout box cleanly placed in open upper-right whitespace -->
  <rect x="${calloutX}" y="${calloutY}" width="${calloutW}" height="${calloutH}" rx="2" fill="#fdfcf9" stroke="#d8d2c8" stroke-width="1"/>
  <text class="note" x="${calloutX + 12}" y="${calloutY + 16}" style="fill:#1a1a1a;font-weight:700">At 2 GiB (tight memory):</text>
  <text class="note" x="${calloutX + 12}" y="${calloutY + 31}">· WCOL stays flat (10.2 s vs 10.0 s at 8 GiB); Q33 finishes in ${sweep.q33WcolAt2GiB?.toFixed(1) ?? "13.6"} s</text>
  <text class="note" x="${calloutX + 12}" y="${calloutY + 45}">· DuckDB 1.3.2 spikes to 27.7 s (Q32: ${sweep.q32At2GiB?.duck.toFixed(1) ?? "19.9"} s) &amp; OOMs on Q33</text>

  <text class="note" x="20" y="${H - 12}">Preliminary lab run (2026-12-15, pre-2.0.1). Q24–Q26 refused by a2a62a3 at 2 GiB (fixed in fb9ece7; excluded for both engines).</text>
</svg>`;
}

/** Dual-panel Core Scaling SVG: Left = total wall time (s), Right = speedup relative to 2 cores vs linear ideal. */
export function coreScalingSvg(
  points: { threads: number; wcol: number; duck: number; queries: number }[],
): string {
  const W = 760;
  const H = 358;
  const top = 96;
  const bot = 54;
  const ch = H - top - bot;

  // Left panel: Total time (s)
  const lp = { l: 54, r: 382 };
  const lw = lp.r - lp.l;
  const yMaxL = 80;
  const yL = (s: number) => top + ch - (s / yMaxL) * ch;
  const groupW = lw / points.length;
  const barW = 24;

  const leftGrid = [0, 20, 40, 60, 80]
    .map((v) => {
      const yy = yL(v);
      return `<line x1="${lp.l}" x2="${lp.r}" y1="${yy.toFixed(1)}" y2="${yy.toFixed(1)}" stroke="${v === 0 ? "#9b9387" : "#e3ddd2"}" stroke-width="${v === 0 ? 1.2 : 1}"/>
  <text class="tick" x="${lp.l - 8}" y="${(yy + 3.5).toFixed(1)}" text-anchor="end">${v} s</text>`;
    })
    .join("\n  ");

  const leftBars = points
    .map((p, i) => {
      const cx = lp.l + groupW * i + groupW / 2;
      const hw = top + ch - yL(p.wcol);
      const hd = top + ch - yL(p.duck);
      return `<rect x="${(cx - barW - 2).toFixed(1)}" y="${yL(p.wcol).toFixed(1)}" width="${barW}" height="${hw.toFixed(1)}" fill="#3d5a80" rx="1"/>
  <text class="val-wcol" x="${(cx - barW / 2 - 2).toFixed(1)}" y="${(yL(p.wcol) - 5).toFixed(1)}" text-anchor="middle">${p.wcol.toFixed(1)}</text>
  <rect x="${(cx + 2).toFixed(1)}" y="${yL(p.duck).toFixed(1)}" width="${barW}" height="${hd.toFixed(1)}" fill="#9c6644" rx="1"/>
  <text class="val-duck" x="${(cx + barW / 2 + 2).toFixed(1)}" y="${(yL(p.duck) - 5).toFixed(1)}" text-anchor="middle">${p.duck.toFixed(1)}</text>
  <text class="xtick" x="${cx.toFixed(1)}" y="${top + ch + 18}" text-anchor="middle">${p.threads}c</text>`;
    })
    .join("\n  ");

  // Right panel: Speedup vs 2 cores (extra right margin for direct end labels)
  const rp = { l: 444, r: 676 };
  const rw = rp.r - rp.l;
  const base = points[0]!;
  const yMaxR = 8.4;
  const yR = (s: number) => top + ch - (s / yMaxR) * ch;
  const xR = (threads: number) => rp.l + 16 + ((threads - 2) / 14) * (rw - 28);

  const rightGrid = [1, 2, 4, 6, 8]
    .map((v) => {
      const yy = yR(v);
      return `<line x1="${rp.l}" x2="${rp.r}" y1="${yy.toFixed(1)}" y2="${yy.toFixed(1)}" stroke="${v === 1 ? "#9b9387" : "#e3ddd2"}" stroke-width="${v === 1 ? 1.2 : 1}"/>
  <text class="tick" x="${rp.l - 8}" y="${(yy + 3.5).toFixed(1)}" text-anchor="end">${v}×</text>`;
    })
    .join("\n  ");

  const idealPath = `M${xR(2).toFixed(1)} ${yR(1).toFixed(1)} L${xR(16).toFixed(1)} ${yR(8).toFixed(1)}`;
  const wcolSpd = points.map((p) => ({ threads: p.threads, s: base.wcol / p.wcol }));
  const duckSpd = points.map((p) => ({ threads: p.threads, s: base.duck / p.duck }));

  const wcolSpdPath = wcolSpd
    .map((p, i) => `${i === 0 ? "M" : "L"}${xR(p.threads).toFixed(1)} ${yR(p.s).toFixed(1)}`)
    .join(" ");
  const duckSpdPath = duckSpd
    .map((p, i) => `${i === 0 ? "M" : "L"}${xR(p.threads).toFixed(1)} ${yR(p.s).toFixed(1)}`)
    .join(" ");

  const rightTicks = points
    .map((p) => `<text class="xtick" x="${xR(p.threads).toFixed(1)}" y="${top + ch + 18}" text-anchor="middle">${p.threads}c</text>`)
    .join("\n  ");

  const rightDots = [
    ...duckSpd.map((p, i) => {
      const x = xR(p.threads);
      const y = yR(p.s);
      const lbl = i === duckSpd.length - 1 ? `<text class="val-duck" x="${(x + 9).toFixed(1)}" y="${(y + 3).toFixed(1)}">${p.s.toFixed(1)}× DuckDB</text>` : "";
      return `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="3.8" fill="#9c6644" stroke="#f7f5f0" stroke-width="1.3"/>${lbl}`;
    }),
    ...wcolSpd.map((p, i) => {
      const x = xR(p.threads);
      const y = yR(p.s);
      const lbl = i === wcolSpd.length - 1 ? `<text class="val-wcol" x="${(x + 9).toFixed(1)}" y="${(y + 3).toFixed(1)}">${p.s.toFixed(1)}× WCOL</text>` : "";
      return `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="3.8" fill="#3d5a80" stroke="#f7f5f0" stroke-width="1.3"/>${lbl}`;
    }),
  ].join("\n  ");

  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="Core-count scaling from 2 to 16 cores on 33 ClickBench queries">
  <style>
    text { font-family: ui-monospace, "SF Mono", Menlo, Consolas, monospace; }
    .bg { fill: #f7f5f0; stroke: #d8d2c8; stroke-width: 1; }
    .title { font-family: system-ui, -apple-system, sans-serif; font-size: 13.5px; font-weight: 600; fill: #1a1a1a; }
    .panel { font-size: 9.5px; font-weight: 700; fill: #5a564e; letter-spacing: 0.04em; }
    .sub { font-size: 9px; fill: #5a564e; }
    .tick { font-size: 9.5px; fill: #5a564e; }
    .xtick { font-size: 10px; font-weight: 600; fill: #1a1a1a; }
    .val-wcol { font-size: 9px; font-weight: 700; fill: #2c4563; }
    .val-duck { font-size: 9px; font-weight: 700; fill: #855232; }
    .note { font-size: 8.8px; fill: #5a564e; }
    .leg { font-size: 10px; font-weight: 600; fill: #1a1a1a; }
  </style>
  <rect class="bg" x="0.5" y="0.5" width="${W - 1}" height="${H - 1}" rx="3"/>
  <text class="title" x="20" y="27">Core-count scaling: 2 to 16 cores (${base.queries} ClickBench queries, 8 GiB budget)</text>
  <text class="sub" x="20" y="43">Full hits (100M rows) · GCP c4n-standard-48-lssd (Xeon 8581C) · WCOL a2a62a3 vs DuckDB 1.3.2 · median of 2 rounds (best of 3)</text>

  <!-- Legend (cleanly separated from panel headers) -->
  <rect x="20" y="54" width="10" height="10" fill="#3d5a80" rx="1"/>
  <text class="leg" x="36" y="62.5">WCOL (a2a62a3)</text>
  <rect x="158" y="54" width="10" height="10" fill="#9c6644" rx="1"/>
  <text class="leg" x="174" y="62.5">DuckDB 1.3.2</text>
  <line x1="286" y1="59" x2="306" y2="59" stroke="#8a8275" stroke-width="1.3" stroke-dasharray="4 3"/>
  <text class="sub" x="312" y="62.5">ideal linear speedup</text>

  <!-- Panel headers -->
  <text class="panel" x="${lp.l}" y="${top - 12}">A. TOTAL WALL TIME (LOWER IS BETTER)</text>
  <text class="panel" x="${rp.l}" y="${top - 12}">B. SPEEDUP VS 2 CORES (HIGHER IS BETTER)</text>

  ${leftGrid}
  ${leftBars}

  ${rightGrid}
  <path d="${idealPath}" fill="none" stroke="#8a8275" stroke-width="1.2" stroke-dasharray="4 3"/>
  <text class="sub" x="${(xR(16) + 9).toFixed(1)}" y="${(yR(8) + 3).toFixed(1)}">8.0× linear</text>
  <path d="${duckSpdPath}" fill="none" stroke="#9c6644" stroke-width="2.1"/>
  <path d="${wcolSpdPath}" fill="none" stroke="#3d5a80" stroke-width="2.2"/>
  ${rightDots}
  ${rightTicks}

  <text class="note" x="20" y="${H - 12}">Preliminary lab run (2026-12-15, pre-batch hot path &amp; pre-DuckDB 2.0.1). Single-core full hits not yet measured.</text>
</svg>`;
}

/** 43-query ClickBench ratio profile on log scale (CI, x86-64 and arm64 vs DuckDB 2.0.1). */
export function ciRatioProfileSvg(x86: BenchRun, arm: BenchRun | null): string {
  const W = 760;
  const rowH = 15.5;
  const top = 86;
  const bot = 44;
  const H = top + x86.rows.length * rowH + bot;
  const padL = 56;
  const padR = 156;
  const plotW = W - padL - padR;

  // Log scale from 0.025x to 2.0x so Q17 (0.04x) has comfortable left breathing room
  const minR = 0.025;
  const maxR = 2.0;
  const logMin = Math.log(minR);
  const logMax = Math.log(maxR);
  const xPos = (r: number) => {
    const clamped = Math.max(minR, Math.min(maxR, r));
    return padL + ((Math.log(clamped) - logMin) / (logMax - logMin)) * plotW;
  };
  const x1 = xPos(1.0);

  const ticks = [0.05, 0.1, 0.25, 0.5, 1.0, 1.5, 2.0];
  const grid = ticks
    .map((t) => {
      const x = xPos(t);
      const isOne = t === 1.0;
      return `<line x1="${x.toFixed(1)}" x2="${x.toFixed(1)}" y1="${top - 6}" y2="${top + x86.rows.length * rowH + 2}" stroke="${isOne ? "#1a1a1a" : "#e3ddd2"}" stroke-width="${isOne ? 1.3 : 1}" ${isOne ? "" : 'stroke-dasharray="2 2"'}/>
  <text class="${isOne ? "tick-bold" : "tick"}" x="${x.toFixed(1)}" y="${top - 12}" text-anchor="middle">${t}×</text>`;
    })
    .join("\n  ");

  const armMap = new Map((arm?.rows ?? []).map((r) => [r.query, r]));

  const rowsSvg = x86.rows
    .map((r, i) => {
      const cy = top + i * rowH + rowH / 2;
      const xw = xPos(r.ratio);
      const armRow = armMap.get(r.query);
      const xa = armRow ? xPos(armRow.ratio) : null;
      const faster = r.ratio < 1.0;
      const barX = Math.min(xw, x1);
      const barW = Math.abs(xw - x1);
      const col = faster ? "#3d5a80" : "#9c6644";
      const stripe = i % 2 === 1 ? `<rect x="${padL}" y="${(top + i * rowH).toFixed(1)}" width="${plotW}" height="${rowH}" fill="#f1ede4" opacity="0.55"/>` : "";
      const note =
        r.query === "Q0" || r.query === "Q6"
          ? " footer"
          : r.query === "Q17"
            ? " unord. LIMIT"
            : r.query === "Q28"
              ? " regex"
              : "";
      return `${stripe}
  <text class="qname" x="${padL - 8}" y="${(cy + 3).toFixed(1)}" text-anchor="end">${r.query}</text>
  <line x1="${barX.toFixed(1)}" x2="${(barX + barW).toFixed(1)}" y1="${cy.toFixed(1)}" y2="${cy.toFixed(1)}" stroke="${col}" stroke-width="2.4" opacity="0.85"/>
  <circle cx="${xw.toFixed(1)}" cy="${cy.toFixed(1)}" r="3.1" fill="${col}"/>
  ${xa !== null ? `<circle cx="${xa.toFixed(1)}" cy="${cy.toFixed(1)}" r="3.1" fill="#f7f5f0" stroke="${armRow!.ratio < 1 ? "#3d5a80" : "#9c6644"}" stroke-width="1.4"/>` : ""}
  <text class="rval" x="${W - padR + 14}" y="${(cy + 3).toFixed(1)}">${r.ratio.toFixed(2)}×${armRow ? ` / ${armRow.ratio.toFixed(2)}×` : ""}<tspan fill="#7a746a">${note}</tspan></text>`;
    })
    .join("\n  ");

  const xGeo = xPos(x86.geoMean);

  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="Per-query time ratio of WCOL vs DuckDB 2.0.1 across all 43 ClickBench queries">
  <style>
    text { font-family: ui-monospace, "SF Mono", Menlo, Consolas, monospace; }
    .bg { fill: #f7f5f0; stroke: #d8d2c8; stroke-width: 1; }
    .title { font-family: system-ui, -apple-system, sans-serif; font-size: 13.5px; font-weight: 600; fill: #1a1a1a; }
    .sub { font-size: 9px; fill: #5a564e; }
    .tick { font-size: 9px; fill: #5a564e; }
    .tick-bold { font-size: 9.5px; font-weight: 700; fill: #1a1a1a; }
    .qname { font-size: 9px; font-weight: 600; fill: #33302b; }
    .rval { font-size: 8.5px; fill: #33302b; }
    .leg { font-size: 9.5px; font-weight: 600; fill: #1a1a1a; }
  </style>
  <rect class="bg" x="0.5" y="0.5" width="${W - 1}" height="${H - 1}" rx="3"/>
  <text class="title" x="20" y="26">All 43 ClickBench queries: WCOL / DuckDB 2.0.1 time ratio (log scale, +10 ms shift)</text>
  <text class="sub" x="20" y="42">CI commit ${x86.commit} (run ${x86.run}) · 4 threads, 12 GiB · Left of 1.0× = WCOL faster · Right = DuckDB faster</text>

  <!-- Legend -->
  <circle cx="26" cy="57" r="3.4" fill="#3d5a80"/>
  <text class="leg" x="35" y="60.5">x86-64 (${escapeXml(x86.cpu)}, geomean ${x86.geoMean.toFixed(3)}×)</text>
  ${arm ? `<circle cx="318" cy="57" r="3.4" fill="#f7f5f0" stroke="#3d5a80" stroke-width="1.5"/>
  <text class="leg" x="328" y="60.5">arm64 (${escapeXml(arm.cpu)}, geomean ${arm.geoMean.toFixed(3)}×)</text>` : ""}
  <text class="sub" x="${W - padR + 14}" y="${top - 12}">x86 / arm</text>

  ${grid}
  <!-- Geometric mean guide -->
  <line x1="${xGeo.toFixed(1)}" x2="${xGeo.toFixed(1)}" y1="${top - 4}" y2="${top + x86.rows.length * rowH + 2}" stroke="#3d5a80" stroke-width="1.1" stroke-dasharray="4 3"/>

  ${rowsSvg}

  <text class="sub" x="20" y="${H - 15}">42/43 answers verified against DuckDB oracle; Q17 (unordered LIMIT 10) timed only. Dashed blue line: x86-64 geomean (${x86.geoMean.toFixed(3)}×).</text>
</svg>`;
}

/** WASM binary size breakdown with CI budget caps (SI KB matching build-split-wasm.mjs). */
export function wasmSizeSvg(entries: WasmSizeEntry[]): string {
  const W = 760;
  const rowH = 38;
  const top = 66;
  const bot = 36;
  const H = top + entries.length * rowH + bot;
  const padL = 216;
  const padR = 136;
  const barAreaW = W - padL - padR;
  const maxKb = 1200;
  const xPos = (bytes: number) => padL + ((bytes / 1000) / maxKb) * barAreaW;

  const grid = [0, 300, 600, 900, 1200]
    .map((kb) => {
      const x = padL + (kb / maxKb) * barAreaW;
      return `<line x1="${x.toFixed(1)}" x2="${x.toFixed(1)}" y1="${top - 6}" y2="${top + entries.length * rowH - 4}" stroke="${kb === 0 ? "#9b9387" : "#e3ddd2"}" stroke-width="1"/>
  <text class="tick" x="${x.toFixed(1)}" y="${top - 11}" text-anchor="middle">${kb} KB</text>`;
    })
    .join("\n  ");

  const rows = entries
    .map((e, i) => {
      const y = top + i * rowH;
      const bw = xPos(e.gzipBytes) - padL;
      const gzKb = (e.gzipBytes / 1000).toFixed(0);
      const rawMb = (e.rawBytes / 1_000_000).toFixed(2);
      const isCoord = e.gzipBudget === null;
      const budgetMark =
        e.gzipBudget !== null
          ? `<line x1="${xPos(e.gzipBudget).toFixed(1)}" x2="${xPos(e.gzipBudget).toFixed(1)}" y1="${y + 2}" y2="${y + 24}" stroke="#9c6644" stroke-width="1.6" stroke-dasharray="3 2"/>`
          : "";
      return `<text class="lbl" x="${padL - 10}" y="${y + 12}" text-anchor="end">${escapeXml(e.label)}</text>
  <text class="sub" x="${padL - 10}" y="${y + 24}" text-anchor="end">${escapeXml(e.sublabel)}</text>
  <rect x="${padL}" y="${y + 4}" width="${bw.toFixed(1)}" height="18" rx="1.5" fill="${isCoord ? "#6b7d93" : "#3d5a80"}"/>
  ${budgetMark}
  <text class="val" x="${W - padR + 10}" y="${y + 16}">${gzKb} KB gz <tspan fill="#7a746a">(${rawMb} MB)</tspan></text>`;
    })
    .join("\n  ");

  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="WASM binary size breakdown in gzipped kilobytes and raw megabytes">
  <style>
    text { font-family: ui-monospace, "SF Mono", Menlo, Consolas, monospace; }
    .bg { fill: #f7f5f0; stroke: #d8d2c8; stroke-width: 1; }
    .title { font-family: system-ui, -apple-system, sans-serif; font-size: 13.5px; font-weight: 600; fill: #1a1a1a; }
    .sub { font-size: 8.5px; fill: #6c665c; }
    .tick { font-size: 9px; fill: #5a564e; }
    .lbl { font-size: 9.5px; font-weight: 600; fill: #1a1a1a; }
    .val { font-size: 9.5px; font-weight: 600; fill: #1a1a1a; }
  </style>
  <rect class="bg" x="0.5" y="0.5" width="${W - 1}" height="${H - 1}" rx="3"/>
  <text class="title" x="20" y="26">WebAssembly module sizes (gzipped KB, with CI size budgets)</text>
  <text class="sub" x="20" y="41">CI build at ${escapeXml(entries[0]?.commit ?? "")} (${escapeXml(entries[0]?.date ?? "")}) · Dashed marker: gzip ceiling enforced by build-split-wasm.mjs</text>
  ${grid}
  ${rows}
  <text class="sub" x="20" y="${H - 12}">Node Wasm omits the SQL planner (CI-checked); Coordinator Wasm omits the scanner. Combined browser payload: ${(entries.reduce((t, e) => t + e.gzipBytes, 0) / 1_000_000).toFixed(2)} MB gz.</text>
</svg>`;
}

/** Side-by-side 43-query CI table (x86-64 and arm64 in one clean table). */
export function renderCiComparisonTable(x86: BenchRun, arm: BenchRun | null): string {
  const armMap = new Map((arm?.rows ?? []).map((r) => [r.query, r]));
  const head = `<table class="bench-table">
<thead>
  <tr>
    <th>Query</th>
    <th class="num">x86 WCOL</th>
    <th class="num">x86 DuckDB</th>
    <th class="num">x86 Ratio</th>
    ${arm ? '<th class="num">arm WCOL</th><th class="num">arm DuckDB</th><th class="num">arm Ratio</th>' : ""}
    <th>Oracle</th>
  </tr>
</thead>
<tbody>`;
  const rows = x86.rows
    .map((r) => {
      const a = armMap.get(r.query);
      const xCls = r.ratio < 0.995 ? "win" : r.ratio > 1.005 ? "loss" : "";
      const aCls = a ? (a.ratio < 0.995 ? "win" : a.ratio > 1.005 ? "loss" : "") : "";
      return `<tr>
    <td>${r.query}</td>
    <td class="num">${r.wcol_ms.toFixed(1)}</td>
    <td class="num">${r.duckdb_ms.toFixed(1)}</td>
    <td class="num ${xCls}">${r.ratio.toFixed(3)}</td>
    ${a ? `<td class="num">${a.wcol_ms.toFixed(1)}</td><td class="num">${a.duckdb_ms.toFixed(1)}</td><td class="num ${aCls}">${a.ratio.toFixed(3)}</td>` : ""}
    <td>${r.answer}</td>
  </tr>`;
    })
    .join("\n");
  return `${head}\n${rows}\n</tbody></table>`;
}
